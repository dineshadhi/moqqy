#![forbid(unsafe_code)]

mod stream;

use clap::{Args, Parser, Subcommand};
use moqqy::coding::{check_full_track_name, TrackNamespace, MAX_NAMESPACE_FIELDS};
use moqqy::io::ClientOptions;
use moqqy::quic::Backend;
use moqqy::tokio::Client;
use rustls_pki_types::{pem::PemObject, CertificateDer};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Parser)]
#[command(
    name = "moqqy",
    version,
    about = "Stream files or FFmpeg pipes through a MoQ relay"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Announce a track, wait for a subscriber, then publish input bytes.
    #[command(visible_alias = "pub")]
    Publish {
        #[command(flatten)]
        connection: Connection,
        /// Input file or - for standard input (default).
        #[arg(short, long)]
        input: Option<PathBuf>,
        /// Maximum payload bytes per object.
        #[arg(long, default_value_t = 32768, value_parser = clap::value_parser!(u32).range(1..=262144))]
        chunk_size: u32,
        /// Maximum input rate in bytes per second. Lower it for slower links.
        #[arg(long, default_value_t = 4194304, value_parser = clap::value_parser!(u32).range(1..))]
        rate: u32,
        /// MoQ publisher priority, from 0 (highest) to 255.
        #[arg(long, default_value_t = 128)]
        priority: u8,
        /// Time to keep driving QUIC after sending the final object.
        #[arg(long, default_value_t = 1000, value_parser = clap::value_parser!(u64).range(1..=60000))]
        drain_ms: u64,
    },
    /// Receive a complete byte stream from a moqqy publisher.
    #[command(visible_alias = "sub")]
    Subscribe {
        #[command(flatten)]
        connection: Connection,
        /// Create a new output file or use - for standard output (default).
        #[arg(short, long)]
        output: Option<PathBuf>,
        /// Relay rendezvous timeout when the publisher has not announced yet.
        #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u64).range(0..=30))]
        wait_seconds: u64,
    },
}

#[derive(Args)]
struct Connection {
    /// Relay URL, moqt:// for raw QUIC or https:// for WebTransport.
    url: String,
    /// Slash-separated track namespace.
    #[arg(short, long, default_value = "moqqy/media")]
    namespace: String,
    /// Track name inside the namespace.
    #[arg(short, long, default_value = "stream", value_parser = clap::builder::NonEmptyStringValueParser::new())]
    track: String,
    /// QUIC implementation compiled into this binary.
    #[arg(long, value_parser = backend)]
    backend: Option<Backend>,
    /// Trust certificates from this PEM file in addition to Web PKI roots.
    #[arg(long)]
    ca: Option<PathBuf>,
    /// Override DNS with IP:port, retaining the URL host for TLS.
    #[arg(long)]
    remote: Option<SocketAddr>,
    /// Maximum time in seconds to establish the session.
    #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..=3600))]
    connect_timeout: u64,
    /// Maximum seconds without media while waiting for a peer or input.
    #[arg(long, default_value_t = 30, value_parser = clap::value_parser!(u64).range(1..=86400))]
    idle_timeout: u64,
}

fn backend(name: &str) -> std::result::Result<Backend, String> {
    Backend::all()
        .into_iter()
        .find(|b| b.name() == name)
        .ok_or_else(|| format!("backend {name} is unavailable in this build"))
}

impl Connection {
    fn namespace(&self) -> TrackNamespace {
        TrackNamespace::from_path(&self.namespace)
    }

    async fn connect(&self) -> Result<Client> {
        let namespace = self.namespace();
        if !(1..=MAX_NAMESPACE_FIELDS).contains(&namespace.0.len()) {
            return Err(
                format!("namespace must contain 1 to {MAX_NAMESPACE_FIELDS} components").into(),
            );
        }
        check_full_track_name(&namespace, self.track.as_bytes())?;
        let mut options = ClientOptions {
            backend: self.backend,
            remote: self.remote,
            ..Default::default()
        };
        if let Some(path) = &self.ca {
            options.extra_roots =
                CertificateDer::pem_file_iter(path)?.collect::<std::result::Result<_, _>>()?;
            if options.extra_roots.is_empty() {
                return Err("CA file contains no certificates".into());
            }
        }
        Ok(Client::connect(
            &self.url,
            options,
            Duration::from_secs(self.connect_timeout),
        )
        .await?)
    }
}

async fn run(command: Command) -> Result<()> {
    match command {
        Command::Publish {
            connection,
            input,
            chunk_size,
            rate,
            priority,
            drain_ms,
        } => {
            let reader: Box<dyn std::io::Read + Send> =
                match input.filter(|path| path.as_os_str() != "-") {
                    Some(path) => Box::new(std::fs::File::open(path)?),
                    None => Box::new(std::io::stdin()),
                };
            stream::publish(
                &connection,
                reader,
                chunk_size as usize,
                rate,
                priority,
                Duration::from_millis(drain_ms),
            )
            .await
        }
        Command::Subscribe {
            connection,
            output,
            wait_seconds,
        } => {
            let output = output.filter(|path| path.as_os_str() != "-");
            stream::subscribe(&connection, output, wait_seconds).await
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run(Cli::parse().command).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("moqqy: {error}");
            ExitCode::FAILURE
        }
    }
}
