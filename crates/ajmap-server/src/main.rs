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
    #[arg(long, env = "AJMAP_DB", default_value = ".ajmap/ajmap.db")]
    db: PathBuf,

    /// Directory for content-addressed SHA-256 blobs.
    #[arg(long, env = "AJMAP_BLOBS", default_value = ".ajmap/blobs")]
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
    if let Some(parent) = cli.db.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    std::fs::create_dir_all(&cli.blobs)?;

    let mut config = ServerConfig {
        bind_addr: cli.bind,
        base_url: cli.base_url,
        sqlite_path: cli.db.clone(),
        blob_dir: cli.blobs.clone(),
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

    let mut using_dev_token = false;
    if config.static_tokens.is_empty() && config.jwt_hs256_secret.is_none() {
        using_dev_token = true;
        config.static_tokens.insert(
            "dev-token".to_string(),
            StaticAccountSpec::new("acc_dev", "dev@local"),
        );
    }

    let state = AppState::from_config(config)?;
    let app = build_router(state);

    let listener = tokio::net::TcpListener::bind(cli.bind).await?;
    let addr = listener.local_addr()?;

    println!();
    println!("┌──────────────────────────────────────────────────────────────────────┐");
    println!("│  agent-jmap — RFC 8620 JMAP for Agents Sync Server (v1)              │");
    println!("├──────────────────────────────────────────────────────────────────────┤");
    println!("│  Session Discovery:  http://{addr}/.well-known/jmap-agents{:<12} │", "");
    println!("│  Batched JMAP API:   http://{addr}/jmap{:<31} │", "");
    println!("│  Realtime SSE Push:  http://{addr}/jmap/events{:<24} │", "");
    println!("│  Database:           {:<47} │", cli.db.display());
    println!("│  Blob Store:         {:<47} │", cli.blobs.display());
    if using_dev_token {
        println!("├──────────────────────────────────────────────────────────────────────┤");
        println!("│  Dev Token:          dev-token  (account: acc_dev)                   │");
    }
    println!("├──────────────────────────────────────────────────────────────────────┤");
    println!("│  Zero-fork quick connects:                                           │");
    println!("│    MCP:       ajmapd mcp --server http://{addr} --token dev-token    │");
    println!("│    Watch:     ajmapd watch --server http://{addr} --workspace .      │");
    println!("│    ACP Proxy: ajmapd acp-proxy --server http://{addr} -- opencode acp│");
    println!("└──────────────────────────────────────────────────────────────────────┘");
    println!();

    axum::serve(listener, app).await?;
    Ok(())
}
