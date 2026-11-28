mod client;
mod collector;
mod db;
mod lookup;
mod server;
mod util;

pub mod pb {
    tonic::include_proto!("purplefox.v1");
}

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use anyhow::Result;
use clap::{Args, Parser, Subcommand};
use tonic::codec::CompressionEncoding;

use client::{cents, n2, opt_cents, opt_time, print_book, print_json, table, time};

#[derive(Parser)]
#[command(
    name = "purplefox",
    version,
    about = "Polymarket 5m Up/Down recorder and query CLI"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Args, Clone)]
struct Remote {
    /// Server address, e.g. localhost:8000 or https://fox.example.com
    #[arg(
        long,
        env = "PURPLEFOX_HOST",
        default_value = "localhost:8000",
        global = true
    )]
    host: String,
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
    /// Run the collector + gRPC server (on the VPS)
    Serve(ServeArgs),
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

#[derive(Args)]
struct ServeArgs {
    #[command(flatten)]
    db: DbArgs,
    #[arg(long, env = "PURPLEFOX_BIND", default_value = "127.0.0.1:8000")]
    bind: std::net::SocketAddr,
    /// API bearer token; if unset the API is open (only safe on localhost)
    #[arg(long, env = "PURPLEFOX_TOKEN", hide_env_values = true)]
    token: Option<String>,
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
    match Cli::parse().cmd {
        Cmd::Serve(a) => serve(a).await,
        Cmd::Migrate(d) => {
            println!("schema at v{}", db::migrate(&d.cfg()).await?);
            Ok(())
        }
        cmd => query(cmd).await,
    }
}

async fn serve(a: ServeArgs) -> Result<()> {
    let cfg = a.db.cfg();
    // ClickHouse may still be starting (docker compose); retry for a while.
    let mut tries = 0;
    let version = loop {
        match db::migrate(&cfg).await {
            Ok(v) => break v,
            Err(e) if tries < 30 => {
                tries += 1;
                tracing::warn!("ClickHouse not ready ({e:#}), retrying");
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            }
            Err(e) => return Err(e),
        }
    };
    tracing::info!("schema v{version}");
    let ch = db::client(&cfg);
    db::set_retention(&ch, a.book_retain_days, a.raw_retain_days).await?;
    if a.token.is_none() {
        tracing::warn!("PURPLEFOX_TOKEN not set: API has no auth");
    }

    let status: collector::SharedStatus = Arc::new(Mutex::new(collector::Status::default()));
    let (tx, rx) = tokio::sync::mpsc::channel(100_000);
    let writer = tokio::spawn({
        let ch = ch.clone();
        async move {
            let r = db::run_writer(ch, rx).await;
            if let Err(e) = &r {
                // Without a writer nothing is stored; exit so systemd/docker restarts us.
                tracing::error!("writer stopped: {e:#}");
                std::process::exit(1);
            }
            r
        }
    });
    tx.send(collector::Ev::Conn {
        state: "startup",
        detail: env!("CARGO_PKG_VERSION").into(),
    })
    .await?;
    let collector = tokio::spawn(collector::run(
        a.coins.clone(),
        a.raw_retain_days > 0,
        tx,
        status.clone(),
    ));

    let svc = server::Svc { ch, status };
    let grpc = tonic::service::interceptor::InterceptedService::new(
        pb::purplefox_server::PurplefoxServer::new(svc)
            .send_compressed(CompressionEncoding::Zstd)
            .accept_compressed(CompressionEncoding::Zstd)
            .max_encoding_message_size(256 << 20),
        server::auth(a.token),
    );
    tracing::info!("gRPC listening on {} coins={:?}", a.bind, a.coins);
    tonic::transport::Server::builder()
        .add_service(grpc)
        .serve_with_shutdown(a.bind, shutdown())
        .await?;

    // Stop the collector (drops the sender) and let the writer flush what it has.
    tracing::info!("shutting down, flushing writes");
    collector.abort();
    let _ = collector.await;
    match tokio::time::timeout(std::time::Duration::from_secs(10), writer).await {
        Ok(Ok(Err(e))) => tracing::error!("final flush failed: {e:#}"),
        Err(_) => tracing::error!("final flush timed out"),
        _ => {}
    }
    Ok(())
}

async fn shutdown() {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut term =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
        tokio::select! { _ = ctrl_c => {}, _ = term.recv() => {} }
    }
    #[cfg(not(unix))]
    let _ = ctrl_c.await;
}

async fn query(cmd: Cmd) -> Result<()> {
    let r = match &cmd {
        Cmd::Status(r) => r.clone(),
        Cmd::Markets { remote, .. }
        | Cmd::Trades { remote, .. }
        | Cmd::Changes { remote, .. }
        | Cmd::Book { remote, .. }
        | Cmd::Ohlc { remote, .. }
        | Cmd::Pull { remote, .. } => remote.clone(),
        _ => unreachable!(),
    };
    let mut cl = client::connect(&r.host, r.token.as_deref()).await?;
    match cmd {
        Cmd::Status(_) => {
            let v = cl.status(pb::StatusRequest {}).await?.into_inner();
            if r.json {
                return print_json(&v);
            }
            println!("upstream     {}", v.upstream);
            println!("round        {}", opt_time(v.round_start.map(|t| t * 1000)));
            println!("last event   {}", opt_time(v.last_event));
            println!("events       {}", v.events_total);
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
                &["time", "open", "high", "low", "close", "volume $", "trades"],
                v.candles
                    .iter()
                    .map(|c| {
                        vec![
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
        Cmd::Pull {
            out, raw, tables, ..
        } => client::pull(&mut cl, &out, raw, &tables).await?,
        _ => unreachable!(),
    }
    Ok(())
}
