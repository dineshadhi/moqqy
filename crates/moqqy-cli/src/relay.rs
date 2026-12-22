//! `moqqy relay`: a Media over QUIC relay on one UDP port.
//!
//! Publishers announce namespaces with PUBLISH_NAMESPACE and subscribers
//! SUBSCRIBE to tracks in them; clients may use raw QUIC (`moqt://`) or
//! WebTransport (`https://`) on the same port. See `moqqy::relay` for how
//! tracks are routed and fanned out.
//!
//! ```text
//! moqqy relay --listen 0.0.0.0:4443 --cert cert.pem --key key.pem
//! moqqy relay --listen 127.0.0.1:4443          # throwaway certificate
//! ```
//!
//! With no `--cert` and `--key`, the relay makes a throwaway CA and a
//! certificate for `localhost` and 127.0.0.1, and writes the CA to
//! `moqqy-relay-ca.pem` (or `--ca-out`) for clients to trust. The relay
//! accepts every client; put it behind your own access control if it is
//! reachable from the internet.

use moqqy::io::{Server, ServerOptions};
use moqqy::quic::Backend;
use moqqy::relay::RelayEvent;
use moqqy::session::SessionEvent;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use std::net::SocketAddr;
use std::process::ExitCode;
use std::time::{Duration, Instant};

/// Run a MoQ relay for raw QUIC and WebTransport on one UDP port.
#[derive(clap::Args)]
pub struct Relay {
    /// UDP address to listen on.
    #[arg(long, default_value = "127.0.0.1:4443")]
    listen: SocketAddr,
    /// PEM certificate chain. Without --cert and --key the relay makes a
    /// throwaway CA and certificate for localhost.
    #[arg(long, requires = "key")]
    cert: Option<String>,
    /// PEM private key for --cert.
    #[arg(long, requires = "cert")]
    key: Option<String>,
    /// Where to write the throwaway CA for clients to trust.
    #[arg(long, default_value = "moqqy-relay-ca.pem")]
    ca_out: String,
    /// QUIC implementation compiled into this binary.
    #[arg(long, value_parser = backend)]
    backend: Option<Backend>,
    /// Stop after this many seconds.
    #[arg(long)]
    seconds: Option<u64>,
    /// Log only startup and errors.
    #[arg(long)]
    quiet: bool,
}

fn backend(name: &str) -> Result<Backend, String> {
    Backend::all()
        .into_iter()
        .find(|b| b.name() == name)
        .ok_or_else(|| format!("backend {name} is not built in"))
}

fn fail(msg: &str) -> ! {
    eprintln!("moqqy relay: {msg}");
    std::process::exit(2)
}

impl Relay {
    pub fn run(self) -> ExitCode {
        serve(self);
        ExitCode::SUCCESS
    }
}

fn serve(a: Relay) {
    let (chain, key) = match (&a.cert, &a.key) {
        (Some(c), Some(k)) => (
            CertificateDer::pem_file_iter(c)
                .and_then(|i| i.collect::<Result<Vec<_>, _>>())
                .unwrap_or_else(|e| fail(&format!("--cert {c}: {e}"))),
            PrivateKeyDer::from_pem_file(k).unwrap_or_else(|e| fail(&format!("--key {k}: {e}"))),
        ),
        _ => throwaway_certificate(&a.ca_out),
    };
    let mut options = ServerOptions::new(chain, key);
    options.backend = a.backend;
    let mut server = Server::bind(a.listen, options)
        .unwrap_or_else(|e| fail(&format!("bind {}: {e}", a.listen)));
    eprintln!(
        "moqqy relay listening on {} (raw QUIC and WebTransport)",
        server.local_addr().unwrap()
    );

    let mut relay = moqqy::relay::Relay::new();
    let stop_at = a.seconds.map(|s| Instant::now() + Duration::from_secs(s));
    while stop_at.is_none_or(|t| Instant::now() < t) {
        // Server::poll drives QUIC and session timers internally. The
        // relay owns a separate deadline for subscribers waiting for a
        // publisher. Bound the sleep by it and check it after every event
        // so continuous traffic cannot starve an unrelated subscriber.
        let wait = relay
            .poll_timeout()
            .map_or(Duration::from_millis(100), |t| {
                t.saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(100))
            });
        let polled = match server.poll(wait) {
            Ok(p) => p,
            Err(e) => fail(&format!("socket: {e}")),
        };
        if let Some((id, event)) = polled {
            if !relay.handle(&mut server, id, &event) {
                if let SessionEvent::Requested { path, .. } = event {
                    if !a.quiet {
                        eprintln!("{id:?} connected over WebTransport at {path}");
                    }
                    if let Some((s, ep)) = server.session(id) {
                        s.accept(ep).ok();
                    }
                }
            } else if let SessionEvent::Closed { reason } = &event {
                // The relay handles every Closed; it is logged here.
                if !a.quiet {
                    eprintln!("{id:?} left: {reason}");
                }
            }
        }
        relay.handle_timeout(&mut server, Instant::now());
        while let Some(e) = relay.poll_event() {
            if !a.quiet {
                log(&e);
            }
        }
        server.flush().ok();
    }
    server.shutdown(0, "relay stopping").ok();
}

fn log(e: &RelayEvent) {
    let text = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
    match e {
        RelayEvent::Announced { session, namespace } => {
            eprintln!("{session:?} announced {namespace}")
        }
        RelayEvent::Withdrawn { session, namespace } => {
            eprintln!("{session:?} withdrew {namespace}")
        }
        RelayEvent::TrackOpened {
            namespace,
            name,
            publisher,
        } => eprintln!("track {namespace}/{} opened from {publisher:?}", text(name)),
        RelayEvent::TrackClosed {
            namespace,
            name,
            reason,
        } => eprintln!("track {namespace}/{} closed: {reason}", text(name)),
        RelayEvent::Subscribed {
            session,
            namespace,
            name,
        } => eprintln!("{session:?} subscribed to {namespace}/{}", text(name)),
        RelayEvent::Refused {
            session,
            namespace,
            name,
            code,
            reason,
        } => eprintln!(
            "{session:?} refused {namespace}/{}: {code:#x} {reason}",
            text(name)
        ),
    }
}

/// A throwaway CA and a certificate for `localhost` and 127.0.0.1 signed by
/// it. The CA is written to `ca_path` as PEM.
fn throwaway_certificate(ca_path: &str) -> (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>) {
    use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair};
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "moqqy-relay throwaway CA");
    let ca = CertifiedIssuer::self_signed(ca_params, KeyPair::generate().unwrap()).unwrap();
    let leaf_key = KeyPair::generate().unwrap();
    let mut leaf_params =
        CertificateParams::new(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    leaf_params
        .distinguished_name
        .push(DnType::CommonName, "localhost");
    let leaf = leaf_params.signed_by(&leaf_key, &ca).unwrap();
    std::fs::write(ca_path, ca.pem()).unwrap_or_else(|e| fail(&format!("write {ca_path}: {e}")));
    eprintln!("no --cert given: wrote a throwaway CA to {ca_path}; pass it to clients with --ca");
    (
        vec![leaf.der().clone()],
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(leaf_key.serialize_der())),
    )
}
