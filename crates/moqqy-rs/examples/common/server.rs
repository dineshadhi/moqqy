use moqqy::io::ServerOptions;
use moqqy::quic::Backend;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use std::net::SocketAddr;

pub fn options(usage: &str) -> (SocketAddr, ServerOptions, Option<u64>) {
    let mut listen: SocketAddr = "127.0.0.1:4443".parse().unwrap();
    let (mut cert, mut key, mut backend, mut seconds) = (None, None, None, None);
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let v = it.next().expect(usage);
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
            _ => panic!("{usage}"),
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
    (listen, options, seconds)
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
