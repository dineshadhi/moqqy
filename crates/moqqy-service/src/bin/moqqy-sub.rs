use clap::Parser;
use moqqy_service::Subscribe;
use std::process::ExitCode;

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    Subscribe::parse().run().await
}
