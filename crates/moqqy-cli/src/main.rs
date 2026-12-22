//! `moqqy`: publish and subscribe to byte streams over MoQ, and run a relay.

#![forbid(unsafe_code)]

mod client;
mod relay;

use clap::{Parser, Subcommand};
use std::process::ExitCode;

#[derive(Parser)]
#[command(
    name = "moqqy",
    version,
    about = "Stream files or FFmpeg pipes through a MoQ relay, or run one"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Publish a byte stream.
    #[command(visible_alias = "pub")]
    Publish(client::Publish),
    /// Subscribe to a byte stream.
    #[command(visible_alias = "sub")]
    Subscribe(client::Subscribe),
    /// Run a relay for raw QUIC and WebTransport on one UDP port.
    Relay(relay::Relay),
}

fn main() -> ExitCode {
    let command = Cli::parse().command;
    if let Command::Relay(relay) = command {
        return relay.run();
    }
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("moqqy: {error}");
            return ExitCode::FAILURE;
        }
    };
    runtime.block_on(async {
        match command {
            Command::Publish(args) => args.run().await,
            Command::Subscribe(args) => args.run().await,
            Command::Relay(_) => unreachable!(),
        }
    })
}
