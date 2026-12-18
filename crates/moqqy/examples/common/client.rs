use moqqy::io::ClientOptions;
use moqqy::quic::Backend;
use std::time::{SystemTime, UNIX_EPOCH};

pub struct Args {
    pub role: String,
    pub url: String,
    backend: Option<Backend>,
    pub namespace: String,
    pub seconds: Option<u64>,
    ca: Option<String>,
}

pub fn args(usage: &str) -> Args {
    let mut it = std::env::args().skip(1);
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

pub fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

impl Args {
    pub fn options(&self) -> ClientOptions {
        let extra_roots = match &self.ca {
            Some(path) => {
                use rustls_pki_types::{pem::PemObject, CertificateDer};
                CertificateDer::pem_file_iter(path)
                    .expect("read --ca")
                    .collect::<Result<Vec<_>, _>>()
                    .expect("parse --ca")
            }
            None => Vec::new(),
        };
        ClientOptions {
            backend: self.backend,
            extra_roots,
            ..Default::default()
        }
    }
}
