//! A MoQT client on the blocking [`moqqy::io::Client`]. As `pub` it publishes
//! the time every second, through any draft-18 relay; as `sub` it subscribes
//! and prints it, from a relay or straight from the `server` example.
//! `tokio_client` is the same program on tokio.
//!
//! ```text
//! cargo run --example client -- pub https://relay.example/<token>
//! cargo run --example client -- sub https://relay.example/<token>
//! cargo run --example client -- sub moqt://localhost:4443/ --ca moqqy-server-ca.pem
//! ```
//!
//! `https://` uses WebTransport, `moqt://` uses raw QUIC. Add
//! `--backend quiche` (with that feature built) to use quiche instead of quinn,
//! `--namespace` to pick the namespace (default `moqqy/clock`, track `now`),
//! `--seconds N` to stop after N seconds, and `--ca file.pem` to trust a
//! server's own CA, such as the one the `server` example writes.

use moqqy::coding::{Kvps, TrackNamespace};
use moqqy::io::{Client, ClientOptions};
use moqqy::message::SubscriptionFilter;
use moqqy::pubsub::{Publisher, PublisherEvent, Subscriber, SubscriberEvent};
use moqqy::quic::Backend;
use moqqy::session::SessionEvent;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

struct Args {
    role: String,
    url: String,
    backend: Option<Backend>,
    namespace: String,
    seconds: Option<u64>,
    ca: Option<String>,
}

fn args() -> Args {
    let mut it = std::env::args().skip(1);
    let usage =
        "usage: client (pub|sub) <url> [--backend quinn|quiche] [--namespace ns] [--seconds n] [--ca pem]";
    let role = it.next().expect(usage);
    let url = it.next().expect(usage);
    let mut a = Args {
        role,
        url,
        backend: None,
        namespace: "moqqy/clock".into(),
        seconds: None,
        ca: None,
    };
    while let Some(flag) = it.next() {
        let v = it.next().expect(usage);
        match flag.as_str() {
            "--backend" => {
                a.backend = Some(
                    Backend::all()
                        .into_iter()
                        .find(|b| b.name() == v)
                        .unwrap_or_else(|| panic!("backend {v} is not built in")),
                )
            }
            "--namespace" => a.namespace = v,
            "--seconds" => a.seconds = Some(v.parse().expect("--seconds takes a number")),
            "--ca" => a.ca = Some(v),
            _ => panic!("{usage}"),
        }
    }
    a
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn main() {
    let a = args();
    let extra_roots = match &a.ca {
        Some(path) => {
            use rustls_pki_types::{pem::PemObject, CertificateDer};
            CertificateDer::pem_file_iter(path)
                .expect("read --ca")
                .collect::<Result<Vec<_>, _>>()
                .expect("parse --ca")
        }
        None => Vec::new(),
    };
    let options = ClientOptions {
        backend: a.backend,
        extra_roots,
        ..Default::default()
    };
    let mut c = Client::connect(&a.url, options, Duration::from_secs(10)).expect("connect");
    let ns = TrackNamespace::from_path(&a.namespace);
    let stop_at = a.seconds.map(|s| Instant::now() + Duration::from_secs(s));
    let result = match a.role.as_str() {
        "pub" => publish(&mut c, ns, stop_at),
        "sub" => subscribe(&mut c, ns, stop_at),
        r => panic!("role {r}: use pub or sub"),
    };
    let _ = c.close(0, "bye");
    if let Err(e) = result {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}

fn done(stop_at: Option<Instant>) -> bool {
    stop_at.is_some_and(|t| Instant::now() >= t)
}

fn publish(c: &mut Client, ns: TrackNamespace, stop_at: Option<Instant>) -> Result<(), String> {
    let mut clock = Publisher::new(ns);
    clock.add_track("now", 0);
    let (s, ep) = c.session();
    clock.announce(s, ep).map_err(|e| e.to_string())?;
    let mut last_tick = 0;
    while !done(stop_at) {
        if let Some(e) = c
            .poll(Duration::from_millis(100))
            .map_err(|e| e.to_string())?
        {
            let id = c.id();
            match clock.handle(c, id, &e) {
                Some(PublisherEvent::Announced { .. }) => eprintln!("namespace published"),
                Some(PublisherEvent::AnnounceRefused { code, reason, .. }) => {
                    return Err(format!("refused: {code:#x} {reason}"))
                }
                Some(PublisherEvent::Subscribed { request_id, .. }) => {
                    eprintln!("subscriber {request_id} joined")
                }
                Some(PublisherEvent::Unsubscribed { request_id, .. }) => {
                    eprintln!("subscriber {request_id} left")
                }
                _ => {}
            }
            if let SessionEvent::Closed { reason } = e {
                return Err(format!("closed: {reason}"));
            }
        }
        let now = unix_now();
        if now == last_tick {
            continue;
        }
        last_tick = now;
        // One group per minute, numbered by the minute so numbers keep
        // rising if the clock restarts; one object per second.
        if clock.position(b"now").is_none_or(|at| at.group != now / 60) {
            clock
                .start_group(c, b"now", now / 60)
                .map_err(|e| e.to_string())?;
        }
        let text = format!(
            "{:02}:{:02}:{:02} UTC",
            now / 3600 % 24,
            now / 60 % 60,
            now % 60
        );
        clock
            .write(c, b"now", false, Kvps::new(), text.clone())
            .map_err(|e| e.to_string())?;
        if clock.subscribers(b"now") > 0 {
            println!("{text}");
        }
    }
    clock.end_track(c, b"now");
    c.poll(Duration::from_millis(200)).ok();
    Ok(())
}

fn subscribe(c: &mut Client, ns: TrackNamespace, stop_at: Option<Instant>) -> Result<(), String> {
    let mut sub = Subscriber::new();
    let (s, ep) = c.session();
    let rid = sub
        .subscribe(s, ep, ns, "now", SubscriptionFilter::LargestObject)
        .map_err(|e| e.to_string())?;
    let mut count = 0;
    while !done(stop_at) {
        let Some(e) = c
            .poll(Duration::from_millis(200))
            .map_err(|e| e.to_string())?
        else {
            continue;
        };
        if let SessionEvent::Closed { reason } = &e {
            return Err(format!("closed: {reason}"));
        }
        match sub.handle(c.id(), &e) {
            Some(SubscriberEvent::Started { largest, .. }) => {
                eprintln!("subscribed, publisher at {largest:?}")
            }
            Some(SubscriberEvent::Refused { code, reason, .. }) => {
                return Err(format!("refused: {code:#x} {reason}"))
            }
            Some(SubscriberEvent::Object {
                group,
                object,
                payload,
                ..
            }) => {
                count += 1;
                println!(
                    "group {group} object {object}: {}",
                    String::from_utf8_lossy(&payload)
                );
            }
            Some(SubscriberEvent::Ended { reason, .. }) => {
                eprintln!("publisher finished: {reason}");
                break;
            }
            None => {}
        }
    }
    let (s, ep) = c.session();
    sub.unsubscribe(s, ep, rid).ok();
    if count == 0 {
        return Err("no objects arrived".into());
    }
    eprintln!("{count} objects");
    Ok(())
}
