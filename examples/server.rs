//! A clock served straight from a MoQT server, with no relay in between.
//! Clients over raw QUIC and WebTransport share one UDP port.
//!
//! ```text
//! cargo run --example server -- --listen 127.0.0.1:4443
//! cargo run --example clock -- sub moqt://localhost:4443/ --ca moqqy-server-ca.pem
//! cargo run --example clock -- sub https://localhost:4443/ --ca moqqy-server-ca.pem
//! ```
//!
//! With no `--cert` and `--key` (PEM files), the server makes a throwaway
//! CA and a `localhost` certificate, and writes the CA to
//! `moqqy-server-ca.pem` for clients to trust. Any namespace works; the
//! track is `now`. Add `--backend quiche` to use quiche, and `--seconds N`
//! to stop after N seconds.

use moqqy::coding::Kvps;
use moqqy::data::SubgroupHeader;
use moqqy::io::{Server, ServerOptions, SessionId};
use moqqy::message::request_error;
use moqqy::quic::Backend;
use moqqy::session::SessionEvent;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use std::collections::BTreeMap;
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

    // Subscriptions per session: request id -> track alias.
    let mut subs: BTreeMap<SessionId, BTreeMap<u64, u64>> = BTreeMap::new();
    let mut next_alias = 1;
    let stop_at = seconds.map(|s| Instant::now() + Duration::from_secs(s));
    let mut last_tick = 0;
    while stop_at.is_none_or(|t| Instant::now() < t) {
        if let Some((id, event)) = server.poll(Duration::from_millis(100)).expect("socket") {
            let Some((s, ep)) = server.session(id) else {
                // The last event of a session that has gone.
                if let SessionEvent::Closed { reason } = event {
                    eprintln!("{id:?} left: {reason}");
                    subs.remove(&id);
                }
                continue;
            };
            match event {
                SessionEvent::Requested { path, .. } => {
                    eprintln!("{id:?} asked for {path}");
                    s.accept(ep).ok();
                }
                SessionEvent::Ready { .. } => eprintln!("{id:?} is ready"),
                SessionEvent::SubscribeRequested {
                    request_id, name, ..
                } if name == b"now" => {
                    s.accept_subscribe(ep, request_id, next_alias, None, Kvps::new())
                        .ok();
                    subs.entry(id).or_default().insert(request_id, next_alias);
                    next_alias += 1;
                }
                SessionEvent::SubscribeRequested { request_id, .. } => {
                    s.reject_request(ep, request_id, request_error::DOES_NOT_EXIST, "only 'now'")
                        .ok();
                }
                SessionEvent::Unsubscribed { request_id } => {
                    if let Some(m) = subs.get_mut(&id) {
                        m.remove(&request_id);
                    }
                }
                _ => {}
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
        // A group per second, so each object reaches new subscribers whole.
        let text = format!(
            "{:02}:{:02}:{:02} UTC",
            now / 3600 % 24,
            now / 60 % 60,
            now % 60
        );
        for (&id, m) in &subs {
            let Some((s, ep)) = server.session(id) else {
                continue;
            };
            for &alias in m.values() {
                if let Ok(st) = s.open_subgroup(ep, &SubgroupHeader::new(alias, now, 0, 0)) {
                    s.write_object(ep, st, 0, &Kvps::new(), text.as_bytes())
                        .ok();
                    s.close_subgroup(ep, st).ok();
                }
            }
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
