use clap::Parser;
use moqqy_service::Publish;
use std::process::ExitCode;

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    Publish::parse().run().await
}
