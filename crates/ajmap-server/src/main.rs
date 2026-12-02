//! Standalone `ajmap-server` binary.

use ajmap_server::{build_router, AppState, ServerConfig, StaticAccountSpec};
use clap::Parser;
use std::net::SocketAddr;
use std::path::PathBuf;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "ajmap-server",
    version,
    about = "Reference multi-tenant Agent-JMAP v1 sync server"
)]
struct Cli {
    /// Socket address to listen on.
    #[arg(long, env = "AJMAP_BIND", default_value = "127.0.0.1:8787")]
    bind: SocketAddr,

    /// Optional public base URL advertised in /.well-known/jmap-agents.
    #[arg(long, env = "AJMAP_BASE_URL")]
    base_url: Option<String>,

    /// Path to SQLite database file.
    #[arg(long, env = "AJMAP_DB", default_value = "./ajmap.db")]
    db: PathBuf,

    /// Directory for content-addressed SHA-256 blobs.
    #[arg(long, env = "AJMAP_BLOBS", default_value = "./ajmap-blobs")]
    blobs: PathBuf,

    /// Static bearer tokens formatted as `token=accountId[:username]` (repeatable).
    #[arg(long = "token", env = "AJMAP_TOKENS", value_delimiter = ',')]
    tokens: Vec<String>,

    /// Optional HS256 JWT signing secret for stateless JWT auth.
    #[arg(long, env = "AJMAP_JWT_SECRET")]
    jwt_secret: Option<String>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    let mut config = ServerConfig {
        bind_addr: cli.bind,
        base_url: cli.base_url,
        sqlite_path: cli.db,
        blob_dir: cli.blobs,
        jwt_hs256_secret: cli.jwt_secret,
        ..ServerConfig::default()
    };

    for entry in cli.tokens {
        if let Some((tok, rest)) = entry.split_once('=') {
            let (account_id, username) = match rest.split_once(':') {
                Some((acc, user)) => (acc.to_string(), user.to_string()),
                None => (rest.to_string(), rest.to_string()),
            };
            config
                .static_tokens
                .insert(tok.to_string(), StaticAccountSpec::new(account_id, username));
        }
    }

    if config.static_tokens.is_empty() && config.jwt_hs256_secret.is_none() {
        tracing::warn!(
            "No --token or --jwt-secret configured; registering default dev token 'dev-token' -> account 'acc_dev'"
        );
        config.static_tokens.insert(
            "dev-token".to_string(),
            StaticAccountSpec::new("acc_dev", "dev@local"),
        );
    }

    let state = AppState::from_config(config)?;
    let app = build_router(state);

    let listener = tokio::net::TcpListener::bind(cli.bind).await?;
    tracing::info!("ajmap-server listening on http://{}", listener.local_addr()?);
    axum::serve(listener, app).await?;
    Ok(())
}
