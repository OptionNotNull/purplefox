mod client;
mod collector;
mod db;
mod fills;
mod lookup;
mod replay;
mod server;
mod util;

pub mod pb {
    tonic::include_proto!("purplefox.v1");
}

use std::path::PathBuf;
use std::time::Duration;

use anyhow::Result;
use clap::{Args, Parser, Subcommand};
use tokio::sync::watch;
use tonic::codec::CompressionEncoding;

use client::{cents, n2, opt_cents, opt_time, print_book, print_json, table, time};

#[derive(Parser)]
#[command(
    name = "purplefox",
    version,
    about = "Polymarket 5m / 15m Up/Down recorder and query CLI"
)]
struct Cli {
    /// Market timeframe: 5m or 15m (a server records/serves one; the client must match its server)
    #[arg(long, env = "PURPLEFOX_TF", default_value = "5m", global = true)]
    tf: String,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Args, Clone)]
struct Remote {
    /// Server address, e.g. localhost:8000 or https://fox.example.com
    /// [default: from ~/.purplefox.json, else localhost:8000]
    #[arg(long, env = "PURPLEFOX_HOST", global = true)]
    host: Option<String>,
    /// Bearer token (must match the server's PURPLEFOX_TOKEN)
    #[arg(long, env = "PURPLEFOX_TOKEN", hide_env_values = true, global = true)]
    token: Option<String>,
    /// Print JSON instead of a table
    #[arg(long, global = true)]
    json: bool,
}

#[derive(Args, Clone)]
struct Range {
    /// Coin: btc, eth, sol, xrp
    coin: Option<String>,
    /// Start: unix ts, RFC3339, or relative like 10m / 2h / 1d
    #[arg(long, alias = "since")]
    from: Option<String>,
    /// End (default now)
    #[arg(long)]
    to: Option<String>,
    /// up or down
    #[arg(long)]
    outcome: Option<String>,
    #[arg(long, short = 'n')]
    limit: Option<i64>,
}

impl Range {
    fn pb(&self) -> pb::RangeRequest {
        pb::RangeRequest {
            coin: self.coin.clone(),
            outcome: self.outcome.clone(),
            from: self.from.clone(),
            to: self.to.clone(),
            limit: self.limit,
        }
    }
}

#[derive(Args, Clone)]
struct DbArgs {
    #[arg(
        long,
        env = "PURPLEFOX_CH_URL",
        default_value = "http://localhost:8123"
    )]
    ch_url: String,
    #[arg(long, env = "PURPLEFOX_CH_USER", default_value = "purplefox")]
    ch_user: String,
    #[arg(
        long,
        env = "PURPLEFOX_CH_PASSWORD",
        default_value = "",
        hide_env_values = true
    )]
    ch_password: String,
    #[arg(long, env = "PURPLEFOX_CH_DB", default_value = "purplefox")]
    ch_db: String,
}

impl DbArgs {
    fn cfg(&self) -> db::DbConfig {
        db::DbConfig {
            url: self.ch_url.clone(),
            user: self.ch_user.clone(),
            password: self.ch_password.clone(),
            database: self.ch_db.clone(),
        }
    }
}

#[derive(Subcommand)]
enum Cmd {
    /// Collector + gRPC API in one process (local dev)
    Serve {
        #[command(flatten)]
        collect: CollectArgs,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Collector only: Polymarket websocket -> ClickHouse
    Collect(CollectArgs),
    /// gRPC API only (stateless; run several behind a proxy)
    Api {
        #[command(flatten)]
        db: DbArgs,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// On-chain fills: Polymarket exchange OrderFilled logs on Polygon -> ClickHouse (backfills from the first market)
    Fills(FillsArgs),
    /// Apply pending ClickHouse migrations and exit
    Migrate(DbArgs),
    /// Collector state, row counts, recent connection events
    Status(Remote),
    /// Markets (rounds) recorded
    Markets {
        #[command(flatten)]
        remote: Remote,
        #[command(flatten)]
        range: Range,
    },
    /// Trades, newest first
    Trades {
        #[command(flatten)]
        remote: Remote,
        #[command(flatten)]
        range: Range,
    },
    /// Order book level changes, newest first
    Changes {
        #[command(flatten)]
        remote: Remote,
        #[command(flatten)]
        range: Range,
    },
    /// Order book for a coin, reconstructed at a point in time
    Book {
        #[command(flatten)]
        remote: Remote,
        coin: String,
        /// Time (default now): unix ts, RFC3339, or relative like 2m
        #[arg(long)]
        at: Option<String>,
        #[arg(long, default_value_t = 10)]
        depth: u32,
    },
    /// OHLC candles from trades
    Ohlc {
        #[command(flatten)]
        remote: Remote,
        #[command(flatten)]
        range: Range,
        #[arg(long, short, default_value = "1m")]
        interval: String,
    },
    /// Storage, activity per coin, event rate, collection gaps and a per-round summary
    Stats {
        #[command(flatten)]
        remote: Remote,
        #[command(flatten)]
        range: Range,
        /// Report silences (no book changes at all) at least this long, in seconds
        #[arg(long, default_value_t = 5)]
        min_gap: u32,
    },
    /// Rounds (5m slots) with a per-coin summary and a winner proxy, newest first
    Rounds {
        #[command(flatten)]
        remote: Remote,
        #[command(flatten)]
        range: Range,
    },
    /// Replay a round as downsampled Up-book frames + trades (prints a summary; --json for every chunk)
    Replay {
        #[command(flatten)]
        remote: Remote,
        /// Round start: unix seconds, RFC3339 or relative like 10m (rounded down to the 5m slot)
        round: String,
        /// Coins (comma separated, default all)
        #[arg(long, value_delimiter = ',')]
        coins: Vec<String>,
        /// Seek: start at this time (unix ms or RFC3339)
        #[arg(long)]
        from: Option<String>,
        #[arg(long, default_value_t = 100)]
        step_ms: u32,
        #[arg(long, default_value_t = 12)]
        depth: u32,
    },
    /// Mirror server data into local Parquet files (incremental), for replay / ML
    Pull {
        #[command(flatten)]
        remote: Remote,
        #[arg(long, short, default_value = "purplefox-data")]
        out: PathBuf,
        /// Also pull raw websocket JSON
        #[arg(long)]
        raw: bool,
        /// Only these tables (comma separated)
        #[arg(long, value_delimiter = ',')]
        tables: Vec<String>,
    },
}

#[derive(Args, Clone)]
struct CollectArgs {
    #[command(flatten)]
    db: DbArgs,
    #[arg(
        long,
        env = "PURPLEFOX_COINS",
        value_delimiter = ',',
        default_value = "btc,eth,sol,xrp"
    )]
    coins: Vec<String>,
    /// Delete book snapshots/changes older than N days (0 = keep forever)
    #[arg(long, env = "PURPLEFOX_BOOK_RETAIN_DAYS", default_value_t = 0)]
    book_retain_days: u32,
    /// Delete raw websocket JSON older than N days (0 = don't store raw at all)
    #[arg(long, env = "PURPLEFOX_RAW_RETAIN_DAYS", default_value_t = 7)]
    raw_retain_days: u32,
    /// Only the process holding this lock writes. A new collector connects and buffers,
    /// then takes over when the old one exits (zero-gap deploys).
    #[arg(
        long,
        env = "PURPLEFOX_LOCK",
        default_value = "purplefox-collector.lock"
    )]
    lock: PathBuf,
    /// Written once upstream is connected (for container health checks)
    #[arg(long, env = "PURPLEFOX_READY_FILE")]
    ready_file: Option<PathBuf>,
}

#[derive(Args, Clone)]
struct FillsArgs {
    #[command(flatten)]
    db: DbArgs,
    /// Polygon JSON-RPC endpoints, tried in order (comma separated)
    #[arg(
        long,
        env = "PURPLEFOX_POLYGON_RPC",
        value_delimiter = ',',
        default_value = "https://polygon-bor-rpc.publicnode.com,https://polygon.drpc.org",
        hide_env_values = true
    )]
    rpc: Vec<String>,
    #[arg(
        long,
        env = "PURPLEFOX_COINS",
        value_delimiter = ',',
        default_value = "btc,eth,sol,xrp"
    )]
    coins: Vec<String>,
    /// Only read blocks this deep (Polygon reorg safety)
    #[arg(long, env = "PURPLEFOX_FILLS_CONFIRMATIONS", default_value_t = 128)]
    confirmations: u64,
    /// Blocks per eth_getLogs call
    #[arg(long, env = "PURPLEFOX_FILLS_CHUNK", default_value_t = 50)]
    chunk: u64,
    /// Seconds between polls once caught up
    #[arg(long, default_value_t = 30)]
    poll: u64,
}

#[derive(Args, Clone)]
struct ApiOpts {
    #[arg(long, env = "PURPLEFOX_BIND", default_value = "127.0.0.1:8000")]
    bind: std::net::SocketAddr,
    /// API bearer token; if unset the API is open (only safe on localhost)
    #[arg(long, env = "PURPLEFOX_TOKEN", hide_env_values = true)]
    token: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    // Several deps pull in rustls; pick one crypto provider explicitly.
    let _ = rustls::crypto::ring::default_provider().install_default();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    util::set_timeframe(&cli.tf)?;
    match cli.cmd {
        Cmd::Serve { collect: c, api: a } => {
            let stop = stop_signal();
            let cfg = c.db.cfg();
            // Either half failing stops the process.
            tokio::try_join!(run_collect(c, stop.clone()), run_api(cfg, a, stop))?;
            Ok(())
        }
        Cmd::Collect(c) => run_collect(c, stop_signal()).await,
        Cmd::Api { db, api } => run_api(db.cfg(), api, stop_signal()).await,
        Cmd::Fills(f) => {
            let cfg = f.db.cfg();
            tracing::info!("schema v{}", migrate_wait(&cfg).await?);
            let conf = fills::Config {
                rpcs: f.rpc,
                coins: f.coins,
                confirmations: f.confirmations,
                chunk: f.chunk,
                poll: Duration::from_secs(f.poll),
            };
            fills::run(db::client(&cfg), conf, stop_signal()).await
        }
        Cmd::Migrate(d) => {
            println!("schema at v{}", db::migrate(&d.cfg()).await?);
            Ok(())
        }
        cmd => query(cmd).await,
    }
}

/// Resolves on SIGINT/SIGTERM; clone it to share one signal between tasks.
fn stop_signal() -> watch::Receiver<bool> {
    let (tx, rx) = watch::channel(false);
    tokio::spawn(async move {
        let ctrl_c = tokio::signal::ctrl_c();
        #[cfg(unix)]
        {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
            tokio::select! { _ = ctrl_c => {}, _ = term.recv() => {} }
        }
        #[cfg(not(unix))]
        let _ = ctrl_c.await;
        let _ = tx.send(true);
    });
    rx
}

async fn stopped(mut rx: watch::Receiver<bool>) {
    let _ = rx.wait_for(|v| *v).await;
}

/// Apply migrations, retrying while ClickHouse starts up.
async fn migrate_wait(cfg: &db::DbConfig) -> Result<u32> {
    let mut tries = 0;
    loop {
        match db::migrate(cfg).await {
            Ok(v) => return Ok(v),
            Err(e) if tries < 30 => {
                tries += 1;
                tracing::warn!("ClickHouse not ready ({e:#}), retrying");
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
            Err(e) => return Err(e),
        }
    }
}

async fn run_collect(a: CollectArgs, stop: watch::Receiver<bool>) -> Result<()> {
    let cfg = a.db.cfg();
    tracing::info!("schema v{}", migrate_wait(&cfg).await?);
    let ch = db::client(&cfg);
    db::set_retention(&ch, a.book_retain_days, a.raw_retain_days).await?;
    if let Some(f) = &a.ready_file {
        let _ = std::fs::remove_file(f);
    }

    // Connect upstream right away; events queue in the channel until we hold the lock.
    let (tx, rx) = tokio::sync::mpsc::channel(1_000_000);
    let collector = tokio::spawn(collector::run(
        a.coins.clone(),
        a.raw_retain_days > 0,
        tx,
        a.ready_file.clone(),
    ));

    let path = a.lock.clone();
    let lock = tokio::task::spawn_blocking(move || -> std::io::Result<std::fs::File> {
        let f = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)?;
        f.lock()?;
        Ok(f)
    });
    tracing::info!("waiting for collector lock {}", a.lock.display());
    let lock = tokio::select! {
        r = lock => r??,
        _ = stopped(stop.clone()) => {
            collector.abort();
            return Ok(());
        }
    };
    // Whatever the previous collector already stored is dropped from our buffer.
    let cutoff = db::max_recv(&ch).await?;
    tracing::info!(
        "collector lock acquired; writing events received after {}",
        util::fmt_ms(cutoff)
    );

    let writer = tokio::spawn(async move {
        let r = db::run_writer(ch, rx, cutoff).await;
        if let Err(e) = &r {
            // Without a writer nothing is stored; exit so docker restarts us.
            tracing::error!("writer stopped: {e:#}");
            std::process::exit(1);
        }
        r
    });

    stopped(stop).await;
    tracing::info!("stopping collector, flushing writes");
    collector.abort();
    let _ = collector.await; // drops the last sender, so the writer drains and returns
    match tokio::time::timeout(Duration::from_secs(15), writer).await {
        Ok(Ok(Err(e))) => tracing::error!("final flush failed: {e:#}"),
        Err(_) => tracing::error!("final flush timed out"),
        _ => tracing::info!("flushed"),
    }
    drop(lock); // released only after the final flush
    Ok(())
}

async fn run_api(cfg: db::DbConfig, a: ApiOpts, stop: watch::Receiver<bool>) -> Result<()> {
    if a.token.is_none() {
        tracing::warn!("PURPLEFOX_TOKEN not set: API has no auth");
    }
    let svc = server::Svc {
        ch: db::client(&cfg),
    };
    let grpc = tonic::service::interceptor::InterceptedService::new(
        pb::purplefox_server::PurplefoxServer::new(svc)
            .send_compressed(CompressionEncoding::Zstd)
            .accept_compressed(CompressionEncoding::Zstd)
            .max_encoding_message_size(256 << 20),
        server::auth(a.token),
    );
    tracing::info!("gRPC listening on {}", a.bind);
    tonic::transport::Server::builder()
        .add_service(grpc)
        .serve_with_shutdown(a.bind, stopped(stop))
        .await?;
    Ok(())
}

/// `btc-updown-5m-1795890300` -> `btc 18:25` (round start, UTC).
fn round_label(slug: &str) -> String {
    let start = slug.rsplit('-').next().and_then(|t| t.parse::<i64>().ok());
    let coin = slug.split('-').next().unwrap_or(slug);
    match start {
        Some(t) => format!("{coin} {}", &time(t * 1000)[11..16]),
        None => slug.to_string(),
    }
}

fn mb(b: u64) -> String {
    format!("{:.1}", b as f64 / 1e6)
}

fn print_stats(v: &pb::StatsReply) {
    let span_h = (v.to - v.from) as f64 / 3.6e6;
    println!(
        "window       {} .. {} ({span_h:.1}h)",
        time(v.from),
        time(v.to)
    );
    println!(
        "book changes {:.0}/s last minute, {:.0}/s average, {}/s peak",
        v.changes_per_sec_1m, v.changes_per_sec_avg, v.changes_peak_per_sec
    );

    println!("\nSTORAGE (whole database)");
    let total: u64 = v.tables.iter().map(|t| t.compressed_bytes).sum();
    table(
        &["table", "rows", "disk MB", "raw MB", "ratio"],
        v.tables
            .iter()
            .map(|t| {
                vec![
                    t.table.clone(),
                    t.rows.to_string(),
                    mb(t.compressed_bytes),
                    mb(t.uncompressed_bytes),
                    format!(
                        "{:.1}x",
                        t.uncompressed_bytes as f64 / t.compressed_bytes.max(1) as f64
                    ),
                ]
            })
            .chain(std::iter::once(vec![
                "total".into(),
                String::new(),
                mb(total),
                String::new(),
                String::new(),
            ]))
            .collect(),
    );

    println!("\nACTIVITY BY COIN (in window)");
    table(
        &["coin", "book changes", "snapshots", "trades", "volume $"],
        v.coins
            .iter()
            .map(|c| {
                vec![
                    c.coin.clone(),
                    c.changes.to_string(),
                    c.snapshots.to_string(),
                    c.trades.to_string(),
                    n2(c.volume),
                ]
            })
            .collect(),
    );

    println!("\nGAPS (no book changes for any coin)");
    if v.gaps.is_empty() {
        println!("none");
    } else {
        table(
            &["from", "to", "seconds"],
            v.gaps
                .iter()
                .map(|g| {
                    vec![
                        time(g.from),
                        time(g.to),
                        format!("{:.0}", (g.to - g.from) as f64 / 1000.0),
                    ]
                })
                .collect(),
        );
    }

    println!("\nROUNDS");
    table(
        &[
            "round",
            "trades",
            "volume $",
            "up open",
            "up close",
            "book changes",
        ],
        v.rounds
            .iter()
            .map(|r| {
                vec![
                    round_label(&r.slug),
                    r.trades.to_string(),
                    n2(r.volume),
                    opt_cents(r.up_open),
                    opt_cents(r.up_close),
                    r.changes.to_string(),
                ]
            })
            .collect(),
    );
}

/// Let `purplefox ... | head` end quietly: restore the default SIGPIPE action (Rust ignores it, so
/// println! panics on a closed pipe). Only for CLI queries; servers keep ignoring SIGPIPE.
fn exit_on_broken_pipe() {
    #[cfg(unix)]
    // SAFETY: called once at startup before any output; SIG_DFL is a valid handler.
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }
}

async fn query(cmd: Cmd) -> Result<()> {
    exit_on_broken_pipe();
    let r = match &cmd {
        Cmd::Status(r) => r.clone(),
        Cmd::Markets { remote, .. }
        | Cmd::Trades { remote, .. }
        | Cmd::Changes { remote, .. }
        | Cmd::Book { remote, .. }
        | Cmd::Ohlc { remote, .. }
        | Cmd::Stats { remote, .. }
        | Cmd::Rounds { remote, .. }
        | Cmd::Replay { remote, .. }
        | Cmd::Pull { remote, .. } => remote.clone(),
        _ => unreachable!(),
    };
    // Flags and env win; ~/.purplefox.json fills in the rest.
    let file = client::Config::load()?;
    let host = r
        .host
        .clone()
        .or(file.host)
        .unwrap_or_else(|| "localhost:8000".into());
    let token = r.token.clone().or(file.token);
    let mut cl = client::connect(&host, token.as_deref()).await?;
    match cmd {
        Cmd::Status(_) => {
            let v = cl.status(pb::StatusRequest {}).await?.into_inner();
            if r.json {
                return print_json(&v);
            }
            println!("upstream     {}", v.upstream);
            println!("round        {}", opt_time(v.round_start.map(|t| t * 1000)));
            println!("last event   {}", opt_time(v.last_event));
            println!(
                "db           v{}  {:.1} MB  markets={} trades={} changes={} snapshots={} raw={}",
                v.schema_version,
                v.db_bytes as f64 / 1e6,
                v.n_markets,
                v.n_trades,
                v.n_book_changes,
                v.n_snapshots,
                v.n_raw_events
            );
            println!();
            table(
                &["time", "state", "detail"],
                v.recent_connections
                    .iter()
                    .map(|c| vec![time(c.ts), c.state.clone(), c.detail.clone()])
                    .collect(),
            );
        }
        Cmd::Markets { range, .. } => {
            let v = cl.markets(range.pb()).await?.into_inner();
            if r.json {
                return print_json(&v.markets);
            }
            table(
                &["coin", "start", "slug", "title"],
                v.markets
                    .iter()
                    .map(|m| {
                        vec![
                            m.coin.clone(),
                            time(m.round_start * 1000),
                            m.slug.clone(),
                            m.title.clone(),
                        ]
                    })
                    .collect(),
            );
        }
        Cmd::Trades { range, .. } => {
            let v = cl.trades(range.pb()).await?.into_inner();
            if r.json {
                return print_json(&v.trades);
            }
            table(
                &["time", "coin", "outcome", "side", "price", "shares"],
                v.trades
                    .iter()
                    .map(|t| {
                        vec![
                            time(t.ts),
                            t.coin.clone(),
                            t.outcome.clone(),
                            t.side.clone(),
                            cents(t.price),
                            n2(t.size),
                        ]
                    })
                    .collect(),
            );
        }
        Cmd::Changes { range, .. } => {
            let v = cl.changes(range.pb()).await?.into_inner();
            if r.json {
                return print_json(&v.changes);
            }
            table(
                &[
                    "time", "coin", "outcome", "side", "price", "shares", "best bid", "best ask",
                ],
                v.changes
                    .iter()
                    .map(|c| {
                        vec![
                            time(c.ts),
                            c.coin.clone(),
                            c.outcome.clone(),
                            c.side.clone(),
                            cents(c.price),
                            n2(c.size),
                            opt_cents(c.best_bid),
                            opt_cents(c.best_ask),
                        ]
                    })
                    .collect(),
            );
        }
        Cmd::Book {
            coin, at, depth, ..
        } => {
            let v = cl
                .book(pb::BookRequest { coin, at, depth })
                .await?
                .into_inner();
            if r.json {
                return print_json(&v);
            }
            println!(
                "{}  @ {}",
                v.market.as_ref().map_or("", |m| m.title.as_str()),
                time(v.at)
            );
            print_book("UP", &v.up.unwrap_or_default());
            print_book("DOWN", &v.down.unwrap_or_default());
        }
        Cmd::Ohlc {
            range, interval, ..
        } => {
            let v = cl
                .ohlc(pb::OhlcRequest {
                    range: Some(range.pb()),
                    interval,
                })
                .await?
                .into_inner();
            if r.json {
                return print_json(&v.candles);
            }
            table(
                &[
                    "round", "time", "open", "high", "low", "close", "volume $", "trades",
                ],
                v.candles
                    .iter()
                    .map(|c| {
                        vec![
                            round_label(&c.slug),
                            time(c.ts),
                            cents(c.open),
                            cents(c.high),
                            cents(c.low),
                            cents(c.close),
                            n2(c.volume),
                            c.trades.to_string(),
                        ]
                    })
                    .collect(),
            );
        }
        Cmd::Stats { range, min_gap, .. } => {
            let v = cl
                .stats(pb::StatsRequest {
                    range: Some(range.pb()),
                    min_gap_secs: min_gap,
                })
                .await?
                .into_inner();
            if r.json {
                return print_json(&v);
            }
            print_stats(&v);
        }
        Cmd::Rounds { range, .. } => {
            let v = cl
                .rounds(pb::RoundsRequest {
                    from: range.from.clone(),
                    to: range.to.clone(),
                    coin: range.coin.clone(),
                    limit: range.limit,
                })
                .await?
                .into_inner();
            if r.json {
                return print_json(&v.rounds);
            }
            let mut rows = Vec::new();
            for rd in &v.rounds {
                for c in &rd.coins {
                    rows.push(vec![
                        time(rd.round_start * 1000),
                        c.coin.clone(),
                        c.result
                            .clone()
                            .unwrap_or_else(|| if rd.ended { "?".into() } else { "live".into() }),
                        opt_cents(c.up_open),
                        opt_cents(c.up_close),
                        c.trades.to_string(),
                        n2(c.volume),
                    ]);
                }
            }
            table(
                &[
                    "round", "coin", "result", "up open", "up close", "trades", "volume $",
                ],
                rows,
            );
        }
        Cmd::Replay {
            round,
            coins,
            from,
            step_ms,
            depth,
            ..
        } => {
            let at = util::parse_time(&round)?;
            let round_start = (at / 1000) - (at / 1000).rem_euclid(util::round_secs() as i64);
            let from_ms = from.as_deref().map(util::parse_time).transpose()?;
            let t = std::time::Instant::now();
            let mut stream = cl
                .replay(pb::ReplayRequest {
                    round_start,
                    coins,
                    from_ms,
                    to_ms: None,
                    step_ms,
                    depth,
                    chunk_ms: 0,
                })
                .await?
                .into_inner();
            let (mut chunks, mut bytes, mut trades) = (0u64, 0usize, 0usize);
            let mut first_chunk = None;
            let mut per_coin: std::collections::BTreeMap<
                String,
                (usize, Option<pb::Frame>, Option<pb::Frame>),
            > = Default::default();
            while let Some(c) = stream.message().await? {
                if first_chunk.is_none() {
                    first_chunk = Some(t.elapsed());
                }
                if r.json {
                    println!("{}", serde_json::to_string(&c)?);
                }
                chunks += 1;
                bytes += prost::Message::encoded_len(&c);
                trades += c.trades.len();
                for f in c.frames {
                    let e = per_coin.entry(f.coin.clone()).or_default();
                    e.0 += 1;
                    if e.1.is_none() {
                        e.1 = Some(f.clone());
                    }
                    e.2 = Some(f);
                }
            }
            if r.json {
                return Ok(());
            }
            let best = |f: &Option<pb::Frame>| {
                f.as_ref().map_or("-".into(), |f| {
                    format!(
                        "{} / {}",
                        f.bids.first().map_or("-".into(), |l| cents(l.price)),
                        f.asks.first().map_or("-".into(), |l| cents(l.price))
                    )
                })
            };
            println!(
                "round {}  chunks {chunks}  trades {trades}  {:.2} MB (uncompressed)  first chunk {:.2}s  total {:.2}s",
                time(round_start * 1000),
                bytes as f64 / 1e6,
                first_chunk.unwrap_or_default().as_secs_f64(),
                t.elapsed().as_secs_f64()
            );
            table(
                &["coin", "frames", "first bid/ask", "last bid/ask"],
                per_coin
                    .iter()
                    .map(|(c, (n, a, b))| vec![c.clone(), n.to_string(), best(a), best(b)])
                    .collect(),
            );
        }
        Cmd::Pull {
            out, raw, tables, ..
        } => client::pull(&mut cl, &out, raw, &tables).await?,
        _ => unreachable!(),
    }
    Ok(())
}
