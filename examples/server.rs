//! A MoQT server on the blocking [`moqqy::io::Server`] that serves the time
//! straight to subscribers, with no relay in between, using
//! [`moqqy::pubsub::Publisher`]. Clients over raw QUIC and WebTransport share
//! one UDP port. `tokio_server` is the same program on tokio.
//!
//! ```text
//! cargo run --example server -- --listen 127.0.0.1:4443
//! cargo run --example client -- sub moqt://localhost:4443/ --ca moqqy-server-ca.pem
//! cargo run --example client -- sub https://localhost:4443/ --ca moqqy-server-ca.pem
//! ```
//!
//! With no `--cert` and `--key` (PEM files), the server makes a throwaway
//! CA and a `localhost` certificate, and writes the CA to
//! `moqqy-server-ca.pem` for clients to trust. The namespace is
//! `moqqy/clock` (the client example's default) and the track is `now`.
//! Add `--backend quiche` to use quiche, and `--seconds N` to stop after N
//! seconds.

use moqqy::coding::{Kvps, TrackNamespace};
use moqqy::io::{Server, ServerOptions};
use moqqy::message::request_error;
use moqqy::pubsub::{Publisher, PublisherEvent};
use moqqy::quic::Backend;
use moqqy::session::SessionEvent;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use std::net::SocketAddr;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const USAGE: &str = "usage: server [--listen addr:port] [--cert cert.pem --key key.pem] \
                     [--backend quinn|quiche] [--seconds n]";

fn main() {
    let mut listen: SocketAddr = "127.0.0.1:4443".parse().unwrap();
    let (mut cert, mut key, mut backend, mut seconds) = (None, None, None, None);
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let v = it.next().expect(USAGE);
        match flag.as_str() {
            "--listen" => listen = v.parse().expect("--listen takes addr:port"),
            "--cert" => cert = Some(v),
            "--key" => key = Some(v),
            "--backend" => {
                backend = Some(
                    Backend::all()
                        .into_iter()
                        .find(|b| b.name() == v)
                        .unwrap_or_else(|| panic!("backend {v} is not built in")),
                )
            }
            "--seconds" => seconds = Some(v.parse::<u64>().expect("--seconds takes a number")),
            _ => panic!("{USAGE}"),
        }
    }
    let (chain, key) = match (cert, key) {
        (Some(c), Some(k)) => (
            CertificateDer::pem_file_iter(&c)
                .expect("read --cert")
                .collect::<Result<Vec<_>, _>>()
                .expect("parse --cert"),
            PrivateKeyDer::from_pem_file(&k).expect("read --key"),
        ),
        (None, None) => throwaway_certificate("moqqy-server-ca.pem"),
        _ => panic!("give both --cert and --key, or neither"),
    };

    let mut options = ServerOptions::new(chain, key);
    options.backend = backend;
    let mut server = Server::bind(listen, options).expect("bind");
    eprintln!("listening on {}", server.local_addr().unwrap());

    let mut clock = Publisher::new(TrackNamespace::from_path("moqqy/clock"));
    clock.add_track("now", 0);
    let stop_at = seconds.map(|s| Instant::now() + Duration::from_secs(s));
    let mut last_tick = 0;
    while stop_at.is_none_or(|t| Instant::now() < t) {
        if let Some((id, event)) = server.poll(Duration::from_millis(100)).expect("socket") {
            match clock.handle(&mut server, id, &event) {
                Some(PublisherEvent::Subscribed { .. }) => eprintln!("{id:?} subscribed"),
                Some(e) => eprintln!("{id:?}: {e:?}"),
                None => match event {
                    SessionEvent::Requested { path, .. } => {
                        eprintln!("{id:?} asked for {path}");
                        if let Some((s, ep)) = server.session(id) {
                            s.accept(ep).ok();
                        }
                    }
                    SessionEvent::Ready { .. } => eprintln!("{id:?} is ready"),
                    SessionEvent::SubscribeRequested { request_id, .. } => {
                        // Not this publisher's namespace.
                        if let Some((s, ep)) = server.session(id) {
                            s.reject_request(
                                ep,
                                request_id,
                                request_error::DOES_NOT_EXIST,
                                "only moqqy/clock is here",
                            )
                            .ok();
                        }
                    }
                    SessionEvent::Closed { reason } => eprintln!("{id:?} left: {reason}"),
                    _ => {}
                },
            }
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        if now == last_tick {
            continue;
        }
        last_tick = now;
        // A group per second, so each new subscriber starts on a fresh
        // object; the group number is the time, so it keeps rising.
        let text = format!(
            "{:02}:{:02}:{:02} UTC",
            now / 3600 % 24,
            now / 60 % 60,
            now % 60
        );
        if clock.start_group(&mut server, b"now", now).is_ok() {
            clock
                .write(&mut server, b"now", false, Kvps::new(), text)
                .expect("the track exists");
        }
        server.flush().ok();
    }
    server.shutdown(0, "server stopping").ok();
}

/// A throwaway CA and a `localhost` certificate signed by it. The CA is
/// written to `ca_path` as PEM.
fn throwaway_certificate(ca_path: &str) -> (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>) {
    use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair};
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "moqqy example CA");
    let ca = CertifiedIssuer::self_signed(ca_params, KeyPair::generate().unwrap()).unwrap();
    let leaf_key = KeyPair::generate().unwrap();
    let mut leaf_params =
        CertificateParams::new(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    leaf_params
        .distinguished_name
        .push(DnType::CommonName, "localhost");
    let leaf = leaf_params.signed_by(&leaf_key, &ca).unwrap();
    std::fs::write(ca_path, ca.pem()).expect("write the CA file");
    eprintln!("wrote {ca_path}; pass it to clients with --ca");
    (
        vec![leaf.der().clone()],
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(leaf_key.serialize_der())),
    )
}
