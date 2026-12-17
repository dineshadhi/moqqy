//! Shared helpers for the integration tests.
#![allow(dead_code)]

use moqqy::quic::loopback::Loopback;
use moqqy::quic::{Backend, ClientConfig, ConnectionHandle, Endpoint, Event, ServerConfig};
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use std::net::SocketAddr;

pub struct TestPki {
    pub ca: CertificateDer<'static>,
    pub chain: Vec<CertificateDer<'static>>,
    pub key: PrivateKeyDer<'static>,
}

/// A throwaway CA and a `localhost` certificate signed by it.
pub fn pki() -> TestPki {
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "moqqy test CA");
    let ca = CertifiedIssuer::self_signed(ca_params, ca_key).unwrap();
    let leaf_key = KeyPair::generate().unwrap();
    // The leaf needs its own subject, or BoringSSL takes it for self-signed.
    let mut leaf_params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    leaf_params
        .distinguished_name
        .push(DnType::CommonName, "localhost");
    let leaf = leaf_params.signed_by(&leaf_key, &ca).unwrap();
    TestPki {
        ca: ca.der().clone(),
        chain: vec![leaf.der().clone()],
        key: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(leaf_key.serialize_der())),
    }
}

pub const CLIENT_ADDR: &str = "127.0.0.1:40000";
pub const SERVER_ADDR: &str = "127.0.0.1:4433";

pub fn addr(s: &str) -> SocketAddr {
    s.parse().unwrap()
}

/// A client and server joined in memory, connection started but not run.
pub fn pair(
    cb: Backend,
    sb: Backend,
    client_alpn: &[&[u8]],
    server_alpn: &[&[u8]],
) -> (Loopback, ConnectionHandle) {
    let pki = pki();
    let client = Endpoint::client(
        cb,
        addr(CLIENT_ADDR),
        ClientConfig::with_roots(
            client_alpn.iter().map(|p| p.to_vec()).collect(),
            vec![pki.ca],
        ),
    )
    .unwrap();
    let server = Endpoint::server(
        sb,
        addr(SERVER_ADDR),
        ServerConfig::new(
            server_alpn.iter().map(|p| p.to_vec()).collect(),
            pki.chain,
            pki.key,
        ),
    )
    .unwrap();
    let mut lo = Loopback::new(client, addr(CLIENT_ADDR), server, addr(SERVER_ADDR));
    let now = lo.now;
    let ch = lo.a.connect(now, addr(SERVER_ADDR), "localhost").unwrap();
    (lo, ch)
}

/// Every (client, server) backend combination compiled in.
pub fn backend_pairs() -> Vec<(Backend, Backend)> {
    let mut v = Vec::new();
    for c in Backend::all() {
        for s in Backend::all() {
            v.push((c, s));
        }
    }
    v
}

/// Runs the loopback until `done` says so, collecting events from both
/// sides. Panics if it takes too many steps.
pub fn run_until(
    lo: &mut Loopback,
    client_events: &mut Vec<(ConnectionHandle, Event)>,
    server_events: &mut Vec<(ConnectionHandle, Event)>,
    mut done: impl FnMut(
        &mut Loopback,
        &[(ConnectionHandle, Event)],
        &[(ConnectionHandle, Event)],
    ) -> bool,
) {
    let started = std::time::Instant::now();
    for _ in 0..100_000 {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(8),
            "loopback ran too long: client {client_events:?} server {server_events:?}"
        );
        while let Some(e) = lo.a.poll_event() {
            client_events.push(e);
        }
        while let Some(e) = lo.b.poll_event() {
            server_events.push(e);
        }
        if done(lo, client_events, server_events) {
            return;
        }
        if !lo.step() {
            while let Some(e) = lo.a.poll_event() {
                client_events.push(e);
            }
            while let Some(e) = lo.b.poll_event() {
                server_events.push(e);
            }
            assert!(
                done(lo, client_events, server_events),
                "loopback went idle first: client {client_events:?} server {server_events:?}"
            );
            return;
        }
    }
    panic!("loopback did not finish: client {client_events:?} server {server_events:?}");
}
