use binance_grid_bot::{
    auth::{AdminAuth, MetricsAuth, TrustedProxies},
    config::{AppConfig, ServerConfig},
    db::{
        read_active_listen_addr, read_saved_server_config, ActiveListenGuard, Database,
        DatabaseProcessLock,
    },
    lifecycle::ShutdownSignals,
    runtime::TradingRuntime,
    server::create_managed_router,
    snapshots::run_hourly_snapshots,
};
use clap::{Parser, Subcommand};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tracing::{error, info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[derive(Parser)]
#[command(
    name = "binance-grid-bot",
    version,
    about = "High-performance Binance Futures Grid Trading Bot API and SQLite Storage"
)]
struct CliArgs {
    /// Path to SQLite database file
    #[arg(short, long, default_value = "data/bot.db")]
    db: PathBuf,
    /// API server host (defaults to the saved setting, or 127.0.0.1 for a new database)
    #[arg(long)]
    host: Option<String>,
    /// API server port
    #[arg(short, long)]
    port: Option<u16>,
    /// Administrator password for the web console (prefer the ADMIN_PASSWORD environment variable)
    #[arg(long)]
    admin_password: Option<String>,
    /// Read-only bearer token for GET /api/metrics (prefer the METRICS_TOKEN environment variable)
    #[arg(long)]
    metrics_token: Option<String>,
    /// Comma-separated proxy IPs or CIDRs trusted for X-Real-IP login rate limiting (or TRUSTED_PROXIES)
    #[arg(long)]
    trusted_proxies: Option<String>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand, Debug)]
enum Command {
    Backtest(Box<binance_grid_bot::strategy::backtest::BacktestArgs>),
    /// Initialize an empty legacy paper subledger without depositing shared funds.
    #[command(
        long_about = "Initialize a legacy paper subledger with an empty position and a 10000 accounting baseline. This does not add funds to the shared paper account. Historical positions and balances are NOT restored. Only paper trading is affected.\n\nStop the bot before running this command, including any older version that does not honor the process lock. Use a database file with a single hard link. The strategy remains paused after restart; resume it manually after reviewing the new baseline. Existing paper snapshots and scopes without historical paper trades are rejected."
    )]
    MigrateLegacyPaper {
        /// Path to an existing SQLite database file
        #[arg(long)]
        db: PathBuf,
        /// Exact uppercase trading pair, e.g. BTCUSDT
        #[arg(long)]
        symbol: String,
        /// Type INITIALIZE-EMPTY-PAPER-ACCOUNT to confirm the empty starting state
        #[arg(long)]
        confirm: String,
    },
    /// Probe the HTTP server health endpoint and exit non-zero on failure.
    Healthcheck {
        #[arg(long)]
        url: Option<String>,
    },
    /// Create a consistent online SQLite backup file.
    Backup {
        /// Destination file path for the SQLite backup
        #[arg(short, long)]
        output: PathBuf,
    },
}

fn load_saved_config(db: &Database) -> anyhow::Result<AppConfig> {
    let loaded = db.load_config()?;
    let mut config = loaded.clone().unwrap_or_default();
    config.ensure_pair_list()?;
    if loaded.as_ref() != Some(&config) {
        db.save_config(&config)?;
    }
    Ok(config)
}

fn resolve_healthcheck_url(args: &CliArgs, url: Option<&str>) -> anyhow::Result<String> {
    if let Some(url) = url {
        return Ok(url.to_owned());
    }
    let mut server = read_active_listen_addr(&args.db)
        .map(|addr| ServerConfig {
            host: addr.ip().to_string(),
            port: addr.port(),
        })
        .or_else(|| read_saved_server_config(&args.db))
        .unwrap_or_default();
    if let Some(host) = &args.host {
        server.host.clone_from(host);
    }
    server.port = args.port.unwrap_or(server.port);
    let mut addr = server.socket_addr()?;
    if addr.ip().is_unspecified() {
        let v4 = std::net::IpAddr::from(std::net::Ipv4Addr::LOCALHOST);
        let v6 = std::net::IpAddr::from(std::net::Ipv6Addr::LOCALHOST);
        addr.set_ip(if addr.is_ipv4() { v4 } else { v6 });
    }
    Ok(format!("http://{addr}/readyz"))
}

async fn run_healthcheck(url: &str) -> anyhow::Result<()> {
    const MAX_BODY: usize = 8 * 1024;
    let parsed =
        reqwest::Url::parse(url).map_err(|_| anyhow::anyhow!("Invalid healthcheck URL"))?;
    anyhow::ensure!(
        matches!(parsed.scheme(), "http" | "https"),
        "Healthcheck URL must use http or https"
    );
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let mut resp = client
        .get(parsed)
        .send()
        .await
        .map_err(reqwest::Error::without_url)?;
    let status = resp.status();
    anyhow::ensure!(status.is_success(), "Healthcheck failed: HTTP {status}");
    let too_big = resp.content_length().is_some_and(|n| n > MAX_BODY as u64);
    anyhow::ensure!(!too_big, "Healthcheck body exceeded {MAX_BODY} bytes");
    let mut total = 0usize;
    while let Some(chunk) = resp.chunk().await.map_err(reqwest::Error::without_url)? {
        total = total.saturating_add(chunk.len());
        anyhow::ensure!(total <= MAX_BODY, "Healthcheck body exceeded {MAX_BODY}");
    }
    Ok(())
}

fn run_migrate_legacy_paper(db: &Path, symbol: &str, confirm: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        confirm == "INITIALIZE-EMPTY-PAPER-ACCOUNT",
        "Confirmation must be exactly INITIALIZE-EMPTY-PAPER-ACCOUNT"
    );
    binance_grid_bot::config::validate_symbol(symbol).map_err(|_| {
        anyhow::anyhow!("Trading pair must contain 3–32 uppercase ASCII letters or digits")
    })?;
    #[cfg(not(unix))]
    anyhow::bail!("Offline paper migration requires Unix process locking");
    #[cfg(unix)]
    {
        let metadata = std::fs::symlink_metadata(db)
            .map_err(|e| anyhow::anyhow!("Cannot inspect existing database {:?}: {}", db, e))?;
        anyhow::ensure!(
            metadata.file_type().is_file(),
            "Migration requires an existing regular database file, not a symlink"
        );
        let _process_lock = DatabaseProcessLock::acquire(db)?;
        Database::open(db)?.initialize_legacy_paper_account(symbol)?;
        println!("Initialized paper subledger for {} with an empty position and a 10000 accounting baseline; no funds were added to the shared paper account. Historical positions and balances were not restored. Restart the bot and manually resume the paused strategy after reviewing the baseline.", symbol);
        Ok(())
    }
}

fn resolve_admin_auth(cli_password: Option<String>) -> anyhow::Result<Option<Arc<AdminAuth>>> {
    let cli_supplied = cli_password.filter(|p| !p.is_empty());
    if cli_supplied.is_some() {
        warn!(
            "--admin-password was supplied on the command line and may be visible in process listings; \
             prefer the ADMIN_PASSWORD environment variable"
        );
    }
    let env_pw = || {
        std::env::var("ADMIN_PASSWORD")
            .ok()
            .filter(|p| !p.is_empty())
    };
    cli_supplied
        .or_else(env_pw)
        .map(|pw| AdminAuth::from_password(&pw).map(Arc::new))
        .transpose()
}

fn resolve_metrics_auth(cli_token: Option<String>) -> anyhow::Result<Option<Arc<MetricsAuth>>> {
    let cli_supplied = cli_token.filter(|t| !t.is_empty());
    if cli_supplied.is_some() {
        warn!(
            "--metrics-token was supplied on the command line and may be visible in process listings; \
             prefer the METRICS_TOKEN environment variable"
        );
    }
    let env_tok = || {
        std::env::var("METRICS_TOKEN")
            .ok()
            .filter(|t| !t.is_empty())
    };
    cli_supplied
        .or_else(env_tok)
        .map(|tok| MetricsAuth::from_token(&tok).map(Arc::new))
        .transpose()
}

fn resolve_trusted_proxies(cli_spec: Option<String>) -> anyhow::Result<Option<TrustedProxies>> {
    let cli_supplied = cli_spec.filter(|s| !s.trim().is_empty());
    let env_spec = || {
        std::env::var("TRUSTED_PROXIES")
            .ok()
            .filter(|s| !s.trim().is_empty())
    };
    cli_supplied
        .or_else(env_spec)
        .map(|spec| TrustedProxies::parse(&spec))
        .transpose()
        .map(|opt| opt.filter(|p| !p.is_empty()))
}

fn init_tracing() {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "binance_grid_bot=info".into()),
        )
        .with(tracing_subscriber::fmt::layer().with_writer(std::io::stderr))
        .init();
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let location = info
            .location()
            .map(|l| format!("{}:{}:{}", l.file(), l.line(), l.column()))
            .unwrap_or_else(|| "<unknown>".to_string());
        let payload = info
            .payload()
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| info.payload().downcast_ref::<String>().map(String::as_str))
            .unwrap_or("<non-string panic>");
        error!(location = %location, payload = %payload, "Unhandled panic");
        default_hook(info);
    }));
}

fn log_startup_summary(db_path: &Path, strategies: &[AppConfig], auth_enabled: bool) {
    info!(
        "Binance Futures Grid Bot — SQLite {:?}, {} trading pair(s)",
        db_path,
        strategies.len()
    );
    if auth_enabled {
        info!("Admin authentication: enabled (password from startup configuration)");
    } else {
        warn!(
            "Admin authentication: DISABLED (no --admin-password or ADMIN_PASSWORD); \
             the console and trading APIs are open to anyone who can reach this port"
        );
    }
    for strategy in strategies {
        info!(
            "{}: interval {}, amount {}, window {} buy / {} sell, mode {}",
            strategy.exchange.symbol,
            strategy.grid.grid_interval,
            strategy.grid.order_amount_usdc,
            strategy.grid.buy_window,
            strategy.grid.sell_window,
            strategy.exchange.trading_mode().as_str()
        );
    }
}

async fn start_runtime_until_ready<F>(
    config: &AppConfig,
    db: Arc<Database>,
    admin_auth: Option<Arc<AdminAuth>>,
    mut signal: Pin<&mut F>,
) -> anyhow::Result<TradingRuntime>
where
    F: Future<Output = anyhow::Result<&'static str>>,
{
    let (startup_stop, startup_stop_rx) = watch::channel(false);
    let startup = TradingRuntime::start_interruptible(config, db, startup_stop_rx, admin_auth);
    tokio::pin!(startup);
    tokio::select! {
        biased;
        reason = &mut signal => {
            let _ = startup_stop.send(true);
            let reason = match reason {
                Ok(reason) => format!("Startup interrupted by {reason}"),
                Err(error) => format!("Shutdown signal failed during startup: {error:#}"),
            };
            match startup.await {
                Ok(mut runtime) => {
                    runtime.shutdown(Duration::from_secs(30)).await
                        .map_err(|error| error.context(reason.clone()))?;
                    Err(anyhow::anyhow!(reason))
                }
                Err(error) => Err(error.context(reason)),
            }
        }
        result = &mut startup => result,
    }
}

type WebServer = (
    watch::Sender<bool>,
    tokio::task::JoinHandle<std::io::Result<()>>,
);

fn spawn_web_server(listener: tokio::net::TcpListener, app: axum::Router) -> WebServer {
    let (web_stop, mut web_stop_rx) = watch::channel(false);
    let web_task = tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .with_graceful_shutdown(async move {
            while !*web_stop_rx.borrow_and_update() {
                if web_stop_rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
    });
    (web_stop, web_task)
}

async fn supervise_and_shutdown<F>(
    mut runtime: TradingRuntime,
    mut snapshot_task: tokio::task::JoinHandle<()>,
    web_stop: watch::Sender<bool>,
    mut web_task: tokio::task::JoinHandle<std::io::Result<()>>,
    mut signal: Pin<&mut F>,
) -> anyhow::Result<()>
where
    F: Future<Output = anyhow::Result<&'static str>>,
{
    let handle = runtime.handle();
    let reason = {
        let running = runtime.run();
        tokio::pin!(running);
        let (reason, finished) = tokio::select! {
            biased;
            reason = &mut signal => (reason.map(str::to_string), false),
            result = &mut web_task => (Err(anyhow::anyhow!("Web server stopped: {:?}", result)), false),
            snap_res = &mut snapshot_task => (Err(anyhow::anyhow!("Snapshot worker stopped unexpectedly: {:?}", snap_res)), false),
            message = &mut running => (Err(anyhow::anyhow!(message)), true),
        };
        // This gate also covers a pair being prepared or rebuilt by the active command.
        handle.request_shutdown();
        let _ = web_stop.send(true);
        // The active removal owns its target; other existing engines can stop now.
        handle.start_early_shutdown(Duration::from_secs(30)).await;
        if !finished {
            // DB workers cannot be canceled safely. Wait without a deadline for the
            // command to publish its outcome before cleaning up the final engine set.
            running.await;
        }
        reason
    };
    info!("Stopping bot: {:?}", reason);
    snapshot_task.abort();
    let cleanup = runtime.shutdown(Duration::from_secs(30)).await;
    if let Err(error) = &cleanup {
        error!("Shutdown cleanup incomplete: {}", error);
    }
    let _ = web_stop.send(true);
    if !web_task.is_finished()
        && tokio::time::timeout(Duration::from_secs(5), &mut web_task)
            .await
            .is_err()
    {
        web_task.abort();
        let _ = web_task.await;
    }
    cleanup?;
    reason?;
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();
    let args = CliArgs::parse();
    if let Some(cmd) = &args.command {
        return match cmd {
            Command::Backtest(bt) => binance_grid_bot::strategy::backtest::run_cli(bt).await,
            Command::Healthcheck { url } => {
                run_healthcheck(&resolve_healthcheck_url(&args, url.as_deref())?).await
            }
            Command::Backup { output } => {
                let db = Database::open(&args.db)?;
                db.backup_to_file(output)?;
                info!("SQLite backup written to {:?}", output);
                Ok(())
            }
            Command::MigrateLegacyPaper {
                db,
                symbol,
                confirm,
            } => run_migrate_legacy_paper(db, symbol, confirm),
        };
    }
    let mut signals = ShutdownSignals::register().await?;
    let signal = signals.wait();
    tokio::pin!(signal);
    let admin_auth = resolve_admin_auth(args.admin_password)?;
    let metrics_auth = resolve_metrics_auth(args.metrics_token)?;
    let trusted_proxies = resolve_trusted_proxies(args.trusted_proxies)?;
    let _process_lock = DatabaseProcessLock::acquire(&args.db)?;
    let db = Arc::new(Database::open(&args.db)?);
    db.clear_all_sessions()
        .map_err(|error| error.context("Failed to clear persisted login sessions"))?;
    let mut config = load_saved_config(&db)?;
    // These options only select the listening address for this process (e.g. recovery).
    config.server.host = args.host.unwrap_or(config.server.host);
    config.server.port = args.port.unwrap_or(config.server.port);
    let strategies = config.strategy_configs()?;
    log_startup_summary(&args.db, &strategies, admin_auth.is_some());
    if metrics_auth.is_some() {
        info!("Metrics authentication: dedicated read-only scrape token enabled");
    }
    if let Some(proxies) = &trusted_proxies {
        info!(
            "Trusted login proxies configured ({} rule(s))",
            proxies.len()
        );
    }
    let addr = config.server.socket_addr()?;
    // Bind before starting any engine, including initialization-time reconciliation.
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let _listen_guard = ActiveListenGuard::record(Path::new(db.path()), listener.local_addr()?)?;
    let runtime = start_runtime_until_ready(&config, db, admin_auth, signal.as_mut()).await?;
    let handle = runtime.handle();
    if let Some(metrics_auth) = metrics_auth {
        handle.set_metrics_auth(metrics_auth);
    }
    if let Some(proxies) = trusted_proxies {
        handle.set_trusted_proxies(proxies);
    }
    let snapshot_task = tokio::spawn(run_hourly_snapshots(runtime.handle()));
    let app = create_managed_router(handle);
    info!(
        "API server running at http://{} (local: http://127.0.0.1:{})",
        addr, config.server.port
    );
    let (web_stop, web_task) = spawn_web_server(listener, app);
    supervise_and_shutdown(runtime, snapshot_task, web_stop, web_task, signal.as_mut()).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use binance_grid_bot::types::TradingMode;
    use rust_decimal_macros::dec;

    #[test]
    fn startup_preserves_saved_settings_and_upgrades_single_pair() {
        let db = Database::open(":memory:").unwrap();
        let mut saved = AppConfig::default();
        saved.exchange.symbol = "BTCUSDT".into();
        saved.exchange.api_key = "saved-key".into();
        saved.grid.grid_interval = dec!(10);
        saved.server.host = "0.0.0.0".into();
        db.save_config(&saved).unwrap();
        let config = load_saved_config(&db).unwrap();
        let strategies = config.strategy_configs().unwrap();
        let s = &strategies[0];
        assert_eq!((strategies.len(), s.grid.grid_interval), (1, dec!(10)));
        assert_eq!(s.exchange.symbol, "BTCUSDT");
        assert_eq!(s.exchange.api_key, "saved-key");
        assert_eq!(config.server.host, "0.0.0.0");
        assert_eq!(config, load_saved_config(&db).unwrap());
    }

    #[test]
    fn fresh_database_uses_defaults_without_credentials() {
        let db = Database::open(":memory:").unwrap();
        let config = load_saved_config(&db).unwrap();
        config.validate().unwrap();
        assert_eq!(config.server.host, "127.0.0.1");
        assert_eq!(load_saved_config(&db).unwrap().server.host, "127.0.0.1");
        assert_eq!(config.pairs.len(), 1);
        let strategy = &config.strategy_configs().unwrap()[0];
        assert_eq!(strategy.exchange.trading_mode(), TradingMode::Paper);
        assert!(strategy.exchange.api_key.is_empty() && strategy.exchange.api_secret.is_empty());
    }

    #[test]
    fn file_and_strategy_cli_options_are_no_longer_supported() {
        let opts =
            "--config --symbol --interval --amount --live --testnet --buy-window --sell-window";
        for opt in opts.split_whitespace() {
            assert!(CliArgs::try_parse_from(["bot", opt, "value"]).is_err());
        }
        let cli = CliArgs::try_parse_from([
            "bot",
            "--metrics-token",
            "0123456789abcdef",
            "--trusted-proxies",
            "127.0.0.1,172.16.0.0/12",
        ])
        .unwrap();
        let metrics = resolve_metrics_auth(cli.metrics_token).unwrap().unwrap();
        assert!(metrics.verify("0123456789abcdef"));
        let proxies = resolve_trusted_proxies(cli.trusted_proxies)
            .unwrap()
            .unwrap();
        assert!(proxies.contains("172.18.0.2".parse().unwrap()));
    }

    #[tokio::test]
    async fn healthcheck_command_resolves_bind_addresses_and_verifies_http_status() {
        use axum::{http::StatusCode, routing::get, Router};
        let check = |db: &str, extra: &str, addr: &str| {
            let cmd = format!("bot --db {db} {extra} healthcheck");
            let cli = CliArgs::try_parse_from(cmd.split_whitespace()).unwrap();
            let is_hc = matches!(cli.command, Some(Command::Healthcheck { url: None }));
            assert!(is_hc);
            let got = resolve_healthcheck_url(&cli, None).unwrap();
            assert_eq!(got, format!("http://{addr}/readyz"));
        };
        let mem = Path::new(":memory:");
        let mem_guard = ActiveListenGuard::record(mem, "0.0.0.0:9999".parse().unwrap()).unwrap();
        assert_eq!(read_active_listen_addr(mem), None);
        check(":memory:", "", "127.0.0.1:8080");
        drop(mem_guard);
        assert!(!mem.exists() && !Path::new(":memory:-listen").exists());
        check("no-such-hc.db", "", "127.0.0.1:8080");
        check("no-such-hc.db", "--host 0.0.0.0 -p 9090", "127.0.0.1:9090");
        check("no-such-hc.db", "--host [::] --port 9091", "[::1]:9091");
        struct TempDir(PathBuf);
        impl Drop for TempDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let dir = TempDir(std::env::temp_dir().join(format!("hc-{}", uuid::Uuid::new_v4())));
        std::fs::create_dir_all(&dir.0).unwrap();
        let dbf = dir.0.join("bot.db");
        let mut saved = AppConfig::default();
        saved.server.host = "[::]".into();
        saved.server.port = 9123;
        Database::open(&dbf).unwrap().save_config(&saved).unwrap();
        let db_str = dbf.to_str().unwrap();
        check(db_str, "", "[::1]:9123");
        let guard = ActiveListenGuard::record(&dbf, "0.0.0.0:8080".parse().unwrap()).unwrap();
        check(db_str, "", "127.0.0.1:8080");
        drop(guard);
        check(db_str, "", "[::1]:9123");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(read_saved_server_config(&dbf).unwrap().port, 9123);
            std::fs::set_permissions(&dbf, std::fs::Permissions::from_mode(0o644)).unwrap();
            assert_eq!(read_saved_server_config(&dbf), None);
            check(db_str, "", "127.0.0.1:8080");
            std::fs::set_permissions(&dbf, std::fs::Permissions::from_mode(0o600)).unwrap();
            let stale = dir.0.canonicalize().unwrap().join("bot.db-listen");
            std::fs::write(&stale, b"127.0.0.1:7777").unwrap();
            std::fs::set_permissions(&stale, std::fs::Permissions::from_mode(0o600)).unwrap();
            assert_eq!(read_active_listen_addr(&dbf), None);
            check(db_str, "", "[::1]:9123");
            assert!(DatabaseProcessLock::acquire(&dbf).unwrap().is_some() && !stale.exists());
        }
        let app = Router::new()
            .route("/ok", get(|| async { "ok" }))
            .route("/big", get(|| async { "x".repeat(8 * 1024 + 1) }))
            .route("/fail", get(|| async { StatusCode::SERVICE_UNAVAILABLE }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        run_healthcheck(&format!("http://{addr}/ok")).await.unwrap();
        for path in ["big", "fail"] {
            let bad = format!("http://{addr}/{path}");
            assert!(run_healthcheck(&bad).await.is_err());
        }
        server.abort();
    }
}
