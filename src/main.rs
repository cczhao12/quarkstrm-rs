use clap::Parser;
use quarkstrm::server::{AppState, Options, build_router, run_background};
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Parser, Debug)]
#[command(name = "quarkstrm")]
struct Cli {
    #[arg(long, default_value_t = env_int("QSTRM_PORT", 28090) as u16)]
    port: u16,
    #[arg(long, default_value = "data", env = "QSTRM_DATA")]
    data: PathBuf,
    #[arg(long = "strm", default_value = "strm", env = "QSTRM_STRM_DIR")]
    strm: PathBuf,
}

fn env_int(key: &str, def: i64) -> i64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(def)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("quarkstrm=info".parse()?),
        )
        .init();
    let cli = Cli::try_parse_from(normalized_args())
        .unwrap_or_else(|_| Cli::parse_from(normalized_args()));
    let version = option_env!("QSTRM_VERSION").unwrap_or(env!("CARGO_PKG_VERSION"));
    let abs_data = std::path::absolute(&cli.data)?;
    let abs_strm = std::path::absolute(&cli.strm)?;
    let state = AppState::new(Options {
        data_dir: abs_data,
        strm_dir: abs_strm,
        version: version.to_string(),
        quark_endpoints: Default::default(),
        disable_auto_sync: false,
    })?;
    let state = Arc::new(state);
    run_background(state.clone());
    let app = build_router(state);
    let addr = std::net::SocketAddr::from(([0, 0, 0, 0], cli.port));
    tracing::info!(version, "QuarkStrm 已启动");
    tracing::info!(url = %format!("http://localhost:{addr}"), "管理界面");
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

// 兼容 Go 版单横线参数：-port / -data / -strm
fn normalized_args() -> Vec<String> {
    std::env::args()
        .map(|a| match a.as_str() {
            "-port" => "--port".into(),
            "-data" => "--data".into(),
            "-strm" => "--strm".into(),
            _ => a,
        })
        .collect()
}
