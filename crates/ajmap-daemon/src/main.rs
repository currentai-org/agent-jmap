use clap::Parser;
use std::process::ExitCode;
use tracing_subscriber::EnvFilter;

use ajmap_daemon::cli::{run, Cli};

#[tokio::main]
async fn main() -> ExitCode {
    // Always log diagnostics to stderr so stdout remains 100% clean for `mcp` and `acp-proxy`.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    match run(cli).await {
        Ok(code) => ExitCode::from((code & 0xff) as u8),
        Err(err) => {
            eprintln!("ajmapd error: {err}");
            ExitCode::FAILURE
        }
    }
}
