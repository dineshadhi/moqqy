#![forbid(unsafe_code)]

use clap::{Parser, Subcommand};
use moqqy_service::{Publish, Subscribe};
use std::process::ExitCode;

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
    /// Publish a byte stream.
    #[command(visible_alias = "pub")]
    Publish(Publish),
    /// Subscribe to a byte stream.
    #[command(visible_alias = "sub")]
    Subscribe(Subscribe),
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match Cli::parse().command {
        Command::Publish(args) => args.run().await,
        Command::Subscribe(args) => args.run().await,
    }
}
