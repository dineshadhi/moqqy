//! moqqy's test client for the [MoQ interop runner]: it runs the runner's
//! test cases against a relay and prints TAP version 14.
//!
//! ```text
//! moqqy-test-client --relay moqt://relay.example:443 [--test NAME] [--list]
//!                   [--tls-disable-verify] [--verbose] [--backend quinn|quiche]
//! ```
//!
//! `RELAY_URL`, `TESTCASE`, `TLS_DISABLE_VERIFY=1`, `VERBOSE=1` and
//! `MOQQY_BACKEND` do the same from the environment, as the runner's Docker images expect. Exit
//! status: 0 when every test run passed, 1 when one failed, 127 when the
//! named test is not one this client knows.
//!
//! [MoQ interop runner]: https://github.com/englishm/moq-interop-runner

mod tests;

use moqqy::quic::Backend;
use std::process::ExitCode;
use std::time::Instant;
use tests::{Ctx, Outcome, TESTS};

struct Args {
    relay: String,
    test: Option<String>,
    list: bool,
    verbose: bool,
    skip_verify: bool,
    backend: Option<Backend>,
}

fn env_flag(name: &str) -> bool {
    std::env::var(name).is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

fn args() -> Result<Args, String> {
    let mut a = Args {
        relay: std::env::var("RELAY_URL").unwrap_or_else(|_| "https://localhost:4443".into()),
        test: std::env::var("TESTCASE").ok().filter(|t| !t.is_empty()),
        list: false,
        verbose: env_flag("VERBOSE"),
        skip_verify: env_flag("TLS_DISABLE_VERIFY"),
        backend: None,
    };
    if let Ok(name) = std::env::var("MOQQY_BACKEND") {
        a.backend = Some(backend(&name)?);
    }
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut value = |f: &str| it.next().ok_or(format!("{f} needs a value"));
        match flag.as_str() {
            "-r" | "--relay" => a.relay = value(&flag)?,
            "-t" | "--test" => a.test = Some(value(&flag)?),
            "-l" | "--list" => a.list = true,
            "-v" | "--verbose" => a.verbose = true,
            "--tls-disable-verify" => a.skip_verify = true,
            "--backend" => {
                let name = value(&flag)?;
                a.backend = Some(backend(&name)?);
            }
            "-h" | "--help" => {
                println!(
                    "usage: moqqy-test-client [-r URL] [-t TEST] [-l] [-v] [--tls-disable-verify] [--backend quinn|quiche]"
                );
                std::process::exit(0);
            }
            f => return Err(format!("unknown option {f}")),
        }
    }
    Ok(a)
}

fn backend(name: &str) -> Result<Backend, String> {
    Backend::all()
        .into_iter()
        .find(|b| b.name() == name)
        .ok_or(format!("backend {name} is not built in"))
}

fn yaml_str(s: &str) -> String {
    format!("{s:?}")
}

fn main() -> ExitCode {
    let a = match args() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("moqqy-test-client: {e}");
            return ExitCode::from(2);
        }
    };
    if a.list {
        for t in TESTS {
            println!("{}", t.name);
        }
        return ExitCode::SUCCESS;
    }
    let chosen: Vec<_> = match &a.test {
        Some(name) => match TESTS.iter().find(|t| t.name == name) {
            Some(t) => vec![t],
            None => {
                eprintln!("moqqy-test-client: unknown test {name}");
                return ExitCode::from(127);
            }
        },
        None => TESTS.iter().collect(),
    };

    println!("TAP version 14");
    println!("# moqqy-test-client v{}", env!("CARGO_PKG_VERSION"));
    println!("# Relay: {}", a.relay);
    println!("# Draft: draft-18");
    println!("1..{}", chosen.len());
    let ctx = Ctx {
        relay: a.relay.clone(),
        skip_verify: a.skip_verify,
        verbose: a.verbose,
        backend: a.backend,
    };
    let mut failed = false;
    for (i, t) in chosen.iter().enumerate() {
        let started = Instant::now();
        let report = (t.run)(&ctx);
        let ms = started.elapsed().as_millis();
        let n = i + 1;
        match &report.outcome {
            Outcome::Pass => println!("ok {n} - {}", t.name),
            Outcome::Fail(_) => {
                failed = true;
                println!("not ok {n} - {}", t.name)
            }
        }
        println!("  ---");
        println!("  duration_ms: {ms}");
        if let Outcome::Fail(m) = &report.outcome {
            println!("  message: {}", yaml_str(m));
        }
        if !report.sessions.is_empty() {
            println!("  sessions:");
            for (role, transport) in &report.sessions {
                println!("    {role}:");
                println!("      moqt_version: \"moqt-18\"");
                println!("      transport: \"{transport}\"");
            }
        }
        println!("  ...");
    }
    if failed {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}
