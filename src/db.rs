//! ClickHouse storage: connection, migrations, batched writer, read queries, export.
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clickhouse::{Client, Row};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::collector::Ev;
use crate::util::{now_ms, price_f, price_key, round_secs};

/// Ordered migrations. Append only; never edit one that has shipped.
const MIGRATIONS: &[(&str, &str)] = &[
    ("0001_init", include_str!("../migrations/0001_init.sql")),
    (
        "0002_book_changes_compression",
        include_str!("../migrations/0002_book_changes_compression.sql"),
    ),
    ("0003_fills", include_str!("../migrations/0003_fills.sql")),
];

#[derive(Clone, Debug)]
pub struct DbConfig {
    pub url: String,
    pub user: String,
    pub password: String,
    pub database: String,
}

pub fn client(cfg: &DbConfig) -> Client {
    Client::default()
        .with_url(&cfg.url)
        .with_user(&cfg.user)
        .with_password(&cfg.password)
        .with_database(&cfg.database)
}

/// Split a migration file into statements (`;` at end of line).
fn statements(sql: &str) -> Vec<String> {
    let body: String = sql
        .lines()
        .filter(|l| !l.trim_start().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    body.split(";\n")
        .map(|s| s.trim().trim_end_matches(';').trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

pub async fn schema_version(c: &Client) -> Result<u32> {
    Ok(
        c.query("SELECT toUInt32(max(version)) FROM schema_migrations")
            .fetch_one::<u32>()
            .await
            .unwrap_or(0),
    )
}

/// Create the database if needed and apply pending migrations.
/// ClickHouse DDL isn't transactional: a migration that fails halfway must be
/// cleaned up by hand before retrying.
pub async fn migrate(cfg: &DbConfig) -> Result<u32> {
    let root = client(&DbConfig {
        database: "default".into(),
        ..cfg.clone()
    });
    root.query(&format!("CREATE DATABASE IF NOT EXISTS `{}`", cfg.database))
        .execute()
        .await
        .context("connect to ClickHouse")?;
    let c = client(cfg);
    c.query(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
            version UInt32, name String, applied DateTime DEFAULT now()
        ) ENGINE = MergeTree ORDER BY version",
    )
    .execute()
    .await?;
    let cur = schema_version(&c).await? as usize;
    if cur > MIGRATIONS.len() {
        bail!(
            "database schema v{cur} is newer than this binary (v{})",
            MIGRATIONS.len()
        );
    }
    for (i, (name, sql)) in MIGRATIONS.iter().enumerate().skip(cur) {
        let v = (i + 1) as u32;
        tracing::info!("applying migration {v} {name}");
        for st in statements(sql) {
            c.query(&st)
                .execute()
                .await
                .with_context(|| format!("migration {name}: {st}"))?;
        }
        c.query("INSERT INTO schema_migrations (version, name) VALUES (?, ?)")
            .bind(v)
            .bind(*name)
            .execute()
            .await?;
    }
    Ok(MIGRATIONS.len() as u32)
}

/// Apply retention (TTL) to the time-series tables. 0 = keep forever.
pub async fn set_retention(c: &Client, book_days: u32, raw_days: u32) -> Result<()> {
    for t in ["book_snapshots", "book_changes"] {
        let sql = if book_days == 0 {
            format!("ALTER TABLE {t} REMOVE TTL")
        } else {
            format!("ALTER TABLE {t} MODIFY TTL toDateTime(recv) + INTERVAL {book_days} DAY")
        };
        if let Err(e) = c.query(&sql).execute().await {
            // REMOVE TTL errors when there is no TTL; that's fine.
            tracing::debug!("{sql}: {e}");
        }
    }
    if raw_days > 0 {
        c.query(&format!(
            "ALTER TABLE raw_events MODIFY TTL toDateTime(recv) + INTERVAL {raw_days} DAY"
        ))
        .execute()
        .await?;
    }
    Ok(())
}

// ---------------------------------------------------------------- rows

#[derive(Debug, Row, Serialize, Deserialize, Clone)]
pub struct MarketRow {
    pub coin: String,
    pub slug: String,
    pub title: String,
    pub condition_id: String,
    pub round_start: u32,
    pub round_end: u32,
    pub up_token: String,
    pub down_token: String,
}

#[derive(Debug, Row, Serialize, Deserialize)]
pub struct SnapshotRow {
    pub seq: u64,
    pub coin: String,
    pub slug: String,
    pub outcome: String,
    pub ts: i64,
    pub recv: i64,
    pub hash: String,
    pub bid_price: Vec<f64>,
    pub bid_size: Vec<f64>,
    pub ask_price: Vec<f64>,
    pub ask_size: Vec<f64>,
}

#[derive(Debug, Row, Serialize, Deserialize)]
pub struct ChangeRow {
    pub seq: u64,
    pub coin: String,
    pub slug: String,
    pub outcome: String,
    pub side: String,
    pub price: f64,
    pub size: f64,
    pub best_bid: Option<f64>,
    pub best_ask: Option<f64>,
    pub hash: String,
    pub ts: i64,
    pub recv: i64,
}

#[derive(Debug, Row, Serialize, Deserialize)]
pub struct TradeRow {
    pub seq: u64,
    pub coin: String,
    pub slug: String,
    pub outcome: String,
    pub taker_side: String,
    pub price: f64,
    pub size: f64,
    pub fee_rate_bps: Option<i64>,
    pub ts: i64,
    pub recv: i64,
}

#[derive(Debug, Row, Serialize, Deserialize)]
pub struct ConnRow {
    pub ts: i64,
    pub state: String,
    pub detail: String,
}

#[derive(Debug, Row, Serialize, Deserialize)]
pub struct RawRow {
    pub recv: i64,
    pub event_type: String,
    pub json: String,
}

// ---------------------------------------------------------------- writer

#[derive(Default)]
struct Batch {
    markets: Vec<MarketRow>,
    snapshots: Vec<SnapshotRow>,
    changes: Vec<ChangeRow>,
    trades: Vec<TradeRow>,
    conns: Vec<ConnRow>,
    raw: Vec<RawRow>,
}

pub(crate) async fn insert_all<T>(c: &Client, table: &str, rows: &mut Vec<T>) -> Result<()>
where
    T: Row + Serialize + for<'a> Row<Value<'a> = T>,
{
    if rows.is_empty() {
        return Ok(());
    }
    let mut ins = c.insert::<T>(table).await?;
    for r in rows.iter() {
        ins.write(r).await?;
    }
    ins.end().await?;
    rows.clear();
    Ok(())
}

impl Batch {
    fn len(&self) -> usize {
        self.markets.len()
            + self.snapshots.len()
            + self.changes.len()
            + self.trades.len()
            + self.conns.len()
            + self.raw.len()
    }

    /// Each table is cleared only after its insert succeeds, so a failure retries the rest.
    async fn flush(&mut self, c: &Client) -> Result<()> {
        insert_all(c, "markets", &mut self.markets).await?;
        insert_all(c, "book_snapshots", &mut self.snapshots).await?;
        insert_all(c, "book_changes", &mut self.changes).await?;
        insert_all(c, "trades", &mut self.trades).await?;
        insert_all(c, "connections", &mut self.conns).await?;
        insert_all(c, "raw_events", &mut self.raw).await?;
        Ok(())
    }
}

struct Writer {
    seq: u64,
    /// Handover: drop changes/trades/raw received at or before this (the previous
    /// collector stored them). Snapshots are always kept; they only reset book state.
    cutoff: i64,
    dropped: u64,
    /// token -> (coin, slug, outcome)
    tokens: HashMap<String, (String, String, &'static str)>,
}

impl Writer {
    fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    fn stale(&mut self, recv: i64) -> bool {
        let s = recv <= self.cutoff;
        self.dropped += s as u64;
        s
    }

    fn apply(&mut self, b: &mut Batch, ev: Ev) {
        match ev {
            Ev::Raw { recv_ms, .. } if self.stale(recv_ms) => {}
            Ev::Change(ref e) if self.stale(e.recv_ms) => {}
            Ev::Trade(ref e) if self.stale(e.recv_ms) => {}
            Ev::Round(ms) => {
                for m in ms {
                    self.tokens
                        .insert(m.up_token.clone(), (m.coin.clone(), m.slug.clone(), "up"));
                    self.tokens.insert(
                        m.down_token.clone(),
                        (m.coin.clone(), m.slug.clone(), "down"),
                    );
                    b.markets.push(MarketRow {
                        round_end: (m.round_start + round_secs()) as u32,
                        round_start: m.round_start as u32,
                        coin: m.coin,
                        slug: m.slug,
                        title: m.title,
                        condition_id: m.condition_id,
                        up_token: m.up_token,
                        down_token: m.down_token,
                    });
                }
            }
            Ev::Conn { state, detail } => b.conns.push(ConnRow {
                ts: now_ms(),
                state: state.into(),
                detail,
            }),
            Ev::Raw {
                recv_ms,
                event_type,
                json,
            } => b.raw.push(RawRow {
                recv: recv_ms,
                event_type,
                json,
            }),
            Ev::Book(e) => {
                let Some((coin, slug, outcome)) = self.tokens.get(&e.asset_id).cloned() else {
                    return;
                };
                let (bid_price, bid_size) = e.bids.into_iter().unzip();
                let (ask_price, ask_size) = e.asks.into_iter().unzip();
                b.snapshots.push(SnapshotRow {
                    seq: self.next_seq(),
                    coin,
                    slug,
                    outcome: outcome.into(),
                    ts: e.ts_ms,
                    recv: e.recv_ms,
                    hash: e.hash.unwrap_or_default(),
                    bid_price,
                    bid_size,
                    ask_price,
                    ask_size,
                });
            }
            Ev::Change(e) => {
                let Some((coin, slug, outcome)) = self.tokens.get(&e.asset_id).cloned() else {
                    return;
                };
                b.changes.push(ChangeRow {
                    seq: self.next_seq(),
                    coin,
                    slug,
                    outcome: outcome.into(),
                    side: e.side.into(),
                    price: e.price,
                    size: e.size,
                    best_bid: e.best_bid,
                    best_ask: e.best_ask,
                    hash: String::new(), // not stored (see migration 0002); raw_events keeps it
                    ts: e.ts_ms,
                    recv: e.recv_ms,
                });
            }
            Ev::Trade(e) => {
                let Some((coin, slug, outcome)) = self.tokens.get(&e.asset_id).cloned() else {
                    return;
                };
                b.trades.push(TradeRow {
                    seq: self.next_seq(),
                    coin,
                    slug,
                    outcome: outcome.into(),
                    taker_side: e.side.into(),
                    price: e.price,
                    size: e.size,
                    fee_rate_bps: e.fee_rate_bps,
                    ts: e.ts_ms,
                    recv: e.recv_ms,
                });
            }
        }
    }
}

/// Max buffered rows while ClickHouse is unreachable before raw/changes are dropped.
const MAX_BUFFER: usize = 2_000_000;

/// Writer loop: buffers events and flushes every 500ms (or at 50k rows).
/// If ClickHouse is down it keeps buffering and retries on the next tick.
pub async fn run_writer(c: Client, mut rx: mpsc::Receiver<Ev>, cutoff: i64) -> Result<()> {
    let seq: u64 = c
        .query(
            "SELECT toUInt64(greatest(
                ifNull((SELECT max(seq) FROM book_snapshots), 0),
                ifNull((SELECT max(seq) FROM book_changes), 0),
                ifNull((SELECT max(seq) FROM trades), 0)))",
        )
        .fetch_one()
        .await
        .context("read max seq")?;
    tracing::info!("writer started at seq {seq}");
    let mut w = Writer {
        seq,
        cutoff,
        dropped: 0,
        tokens: HashMap::new(),
    };
    let mut reported = false;
    let mut b = Batch::default();
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    let mut failing = false;
    loop {
        tokio::select! {
            ev = rx.recv() => match ev {
                Some(ev) => {
                    w.apply(&mut b, ev);
                    if b.len() < 50_000 { continue; }
                }
                None => return b.flush(&c).await, // shutdown: final flush
            },
            _ = tick.tick() => {}
        }
        if b.len() == 0 {
            continue;
        }
        if !reported && w.dropped > 0 {
            tracing::info!(
                "handover: dropped {} events the previous collector already stored",
                w.dropped
            );
            reported = true;
        }
        match b.flush(&c).await {
            Ok(()) if failing => {
                tracing::info!("ClickHouse writes recovered");
                failing = false;
            }
            Ok(()) => {}
            Err(e) => {
                if !failing {
                    tracing::error!("ClickHouse write failed, buffering: {e:#}");
                    failing = true;
                }
                if b.len() > MAX_BUFFER {
                    tracing::error!(
                        "buffer over {MAX_BUFFER} rows, dropping raw events and book changes"
                    );
                    b.raw.clear();
                    b.changes.clear();
                }
            }
        }
    }
}

/// Latest stored event time (ms) across changes, trades and raw; 0 if empty.
pub async fn max_recv(c: &Client) -> Result<i64> {
    Ok(c.query(
        // Scalar subqueries are Nullable in ClickHouse, hence ifNull.
        "SELECT toInt64(greatest(
            ifNull((SELECT toUnixTimestamp64Milli(max(recv)) FROM book_changes), 0),
            ifNull((SELECT toUnixTimestamp64Milli(max(recv)) FROM trades), 0),
            ifNull((SELECT toUnixTimestamp64Milli(max(recv)) FROM raw_events), 0)))",
    )
    .fetch_one()
    .await?)
}

// ---------------------------------------------------------------- queries

/// Common filter for range queries. Times are unix ms.
#[derive(Debug, Clone)]
pub struct Filter {
    pub coin: Option<String>,
    pub outcome: Option<String>,
    pub from: i64,
    pub to: i64,
    pub limit: u64,
}

impl Filter {
    /// WHERE clause; binds go in order: from, to, [coin], [outcome].
    fn clause(&self, time_col: &str) -> String {
        let mut w = format!(
            "{time_col} >= fromUnixTimestamp64Milli(toInt64(?)) AND {time_col} < fromUnixTimestamp64Milli(toInt64(?))"
        );
        if self.coin.is_some() {
            w += " AND coin = ?";
        }
        if self.outcome.is_some() {
            w += " AND outcome = ?";
        }
        w
    }

    fn bind(&self, mut q: clickhouse::query::Query) -> clickhouse::query::Query {
        q = q.bind(self.from).bind(self.to);
        if let Some(c) = &self.coin {
            q = q.bind(c);
        }
        if let Some(o) = &self.outcome {
            q = q.bind(o);
        }
        q
    }
}

pub async fn markets(c: &Client, f: &Filter) -> Result<Vec<MarketRow>> {
    let mut sql = String::from(
        "SELECT ?fields FROM markets FINAL
         WHERE toInt64(toUnixTimestamp(round_end)) * 1000 > ? AND toInt64(toUnixTimestamp(round_start)) * 1000 < ?",
    );
    if f.coin.is_some() {
        sql += " AND coin = ?";
    }
    sql += " ORDER BY round_start DESC, coin LIMIT ?";
    let mut q = c.query(&sql).bind(f.from).bind(f.to);
    if let Some(coin) = &f.coin {
        q = q.bind(coin);
    }
    Ok(q.bind(f.limit).fetch_all().await?)
}

pub async fn trades(c: &Client, f: &Filter) -> Result<Vec<TradeRow>> {
    let sql = format!(
        "SELECT ?fields FROM trades WHERE {} ORDER BY ts DESC, seq DESC LIMIT ?",
        f.clause("ts")
    );
    Ok(f.bind(c.query(&sql)).bind(f.limit).fetch_all().await?)
}

pub async fn changes(c: &Client, f: &Filter) -> Result<Vec<ChangeRow>> {
    let sql = format!(
        "SELECT ?fields FROM book_changes WHERE {} ORDER BY seq DESC LIMIT ?",
        f.clause("recv")
    );
    Ok(f.bind(c.query(&sql)).bind(f.limit).fetch_all().await?)
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct Book {
    /// (price, size), best first
    pub bids: Vec<(f64, f64)>,
    pub asks: Vec<(f64, f64)>,
}

#[derive(Row, Deserialize)]
struct LevelChange {
    side: String,
    price: f64,
    size: f64,
}

/// Apply level changes on top of a snapshot and return the top `depth` levels.
fn build_book(snap: Option<&SnapshotRow>, changes: &[LevelChange], depth: usize) -> Book {
    let mut bids: BTreeMap<i64, f64> = BTreeMap::new();
    let mut asks: BTreeMap<i64, f64> = BTreeMap::new();
    if let Some(s) = snap {
        bids.extend(
            s.bid_price
                .iter()
                .zip(&s.bid_size)
                .map(|(p, z)| (price_key(*p), *z)),
        );
        asks.extend(
            s.ask_price
                .iter()
                .zip(&s.ask_size)
                .map(|(p, z)| (price_key(*p), *z)),
        );
    }
    for r in changes {
        let m = if r.side == "bid" {
            &mut bids
        } else {
            &mut asks
        };
        m.insert(price_key(r.price), r.size);
    }
    bids.retain(|_, s| *s > 0.0);
    asks.retain(|_, s| *s > 0.0);
    Book {
        bids: bids
            .iter()
            .rev()
            .take(depth)
            .map(|(&p, &s)| (price_f(p), s))
            .collect(),
        asks: asks
            .iter()
            .take(depth)
            .map(|(&p, &s)| (price_f(p), s))
            .collect(),
    }
}

/// Rebuild one outcome's book as of `at` (recv ms): latest snapshot + later changes.
async fn book_side(c: &Client, slug: &str, outcome: &str, at: i64, depth: usize) -> Result<Book> {
    let snap: Option<SnapshotRow> = c
        .query(
            "SELECT ?fields FROM book_snapshots
             WHERE slug = ? AND outcome = ? AND recv <= fromUnixTimestamp64Milli(toInt64(?))
             ORDER BY seq DESC LIMIT 1",
        )
        .bind(slug)
        .bind(outcome)
        .bind(at)
        .fetch_optional()
        .await?;
    let after = snap.as_ref().map_or(0, |s| s.seq);
    let changes: Vec<LevelChange> = c
        .query(
            "SELECT side, price, size FROM book_changes
             WHERE slug = ? AND outcome = ? AND seq > ? AND recv <= fromUnixTimestamp64Milli(toInt64(?))
             ORDER BY seq",
        )
        .bind(slug)
        .bind(outcome)
        .bind(after)
        .bind(at)
        .fetch_all()
        .await?;
    Ok(build_book(snap.as_ref(), &changes, depth))
}

pub async fn book(
    c: &Client,
    coin: &str,
    at: i64,
    depth: usize,
) -> Result<Option<(MarketRow, Book, Book)>> {
    let m: Option<MarketRow> = c
        .query(
            "SELECT ?fields FROM markets FINAL WHERE coin = ?
             AND toInt64(toUnixTimestamp(round_start)) * 1000 <= ? AND toInt64(toUnixTimestamp(round_end)) * 1000 > ?
             LIMIT 1",
        )
        .bind(coin)
        .bind(at)
        .bind(at)
        .fetch_optional()
        .await?;
    let Some(m) = m else { return Ok(None) };
    let up = book_side(c, &m.slug, "up", at, depth).await?;
    let down = book_side(c, &m.slug, "down", at, depth).await?;
    Ok(Some((m, up, down)))
}

#[derive(Debug, Row, Deserialize, PartialEq)]
pub struct Candle {
    pub slug: String,
    pub ts: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub trades: u64,
}

/// Candles per market (round): each round's Up and Down are separate instruments, so
/// buckets never mix trades from two rounds. Ordered by round, then time.
pub async fn ohlc(c: &Client, f: &Filter, interval_secs: u64) -> Result<Vec<Candle>> {
    // Inner query aggregates; outer renames `bucket` to `ts` (avoids alias clash with trades.ts).
    let sql = format!(
        "SELECT slug, bucket AS ts, open, high, low, close, volume, trades FROM (
           SELECT slug, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL {interval_secs} SECOND), 3)) AS bucket,
                  argMin(price, seq) AS open, max(price) AS high, min(price) AS low,
                  argMax(price, seq) AS close, sum(price * size) AS volume, count() AS trades
           FROM trades WHERE {} GROUP BY slug, bucket
         ) ORDER BY slug, ts",
        f.clause("ts")
    );
    Ok(f.bind(c.query(&sql)).fetch_all().await?)
}

// ---------------------------------------------------------------- stats

#[derive(Debug, Row, Deserialize)]
pub struct TableSize {
    pub table: String,
    pub rows: u64,
    pub compressed: u64,
    pub uncompressed: u64,
}

/// On-disk size per table (active parts only).
pub async fn table_sizes(c: &Client) -> Result<Vec<TableSize>> {
    Ok(c.query(
        "SELECT table, sum(rows) AS rows, sum(data_compressed_bytes) AS compressed,
                sum(data_uncompressed_bytes) AS uncompressed
         FROM system.parts WHERE active AND database = currentDatabase()
         GROUP BY table ORDER BY compressed DESC",
    )
    .fetch_all()
    .await?)
}

#[derive(Debug, Default)]
pub struct CoinStats {
    pub coin: String,
    pub changes: u64,
    pub snapshots: u64,
    pub trades: u64,
    pub volume: f64,
}

#[derive(Row, Deserialize)]
struct CoinCount {
    coin: String,
    n: u64,
    volume: f64,
}

/// Activity per coin over [from, to) by receive time.
pub async fn coin_stats(c: &Client, from: i64, to: i64) -> Result<Vec<CoinStats>> {
    let w = "recv >= fromUnixTimestamp64Milli(toInt64(?)) AND recv < fromUnixTimestamp64Milli(toInt64(?))";
    let q = |table: &str, vol: &str| {
        format!(
            "SELECT coin, count() AS n, toFloat64({vol}) AS volume FROM {table} WHERE {w} GROUP BY coin"
        )
    };
    let get = |sql: String| async move {
        c.query(&sql)
            .bind(from)
            .bind(to)
            .fetch_all::<CoinCount>()
            .await
    };
    let mut by: BTreeMap<String, CoinStats> = BTreeMap::new();
    let mut entry = |coin: String| {
        let e = by.entry(coin.clone()).or_default();
        e.coin = coin;
    };
    let changes = get(q("book_changes", "0")).await?;
    let snaps = get(q("book_snapshots", "0")).await?;
    let trades = get(q("trades", "sum(price * size)")).await?;
    for r in changes.iter().chain(&snaps).chain(&trades) {
        entry(r.coin.clone());
    }
    for r in changes {
        by.get_mut(&r.coin).unwrap().changes = r.n;
    }
    for r in snaps {
        by.get_mut(&r.coin).unwrap().snapshots = r.n;
    }
    for r in trades {
        let e = by.get_mut(&r.coin).unwrap();
        e.trades = r.n;
        e.volume = r.volume;
    }
    Ok(by.into_values().collect())
}

#[derive(Row, Deserialize)]
struct SecondCount {
    sec: i64,
    n: u64,
}

/// Seconds in [from, to) that had book changes, as (unix second, events).
/// One row per active second, so a day is at most 86,400 rows.
async fn active_seconds(c: &Client, from: i64, to: i64) -> Result<Vec<SecondCount>> {
    Ok(c.query(
        "SELECT toInt64(toUnixTimestamp(recv)) AS sec, count() AS n FROM book_changes
         WHERE recv >= fromUnixTimestamp64Milli(toInt64(?)) AND recv < fromUnixTimestamp64Milli(toInt64(?))
         GROUP BY sec ORDER BY sec",
    )
    .bind(from)
    .bind(to)
    .fetch_all()
    .await?)
}

#[derive(Debug, PartialEq)]
pub struct Gap {
    pub from: i64, // unix ms, last event before the gap
    pub to: i64,   // unix ms, first event after it
}

/// Stretches of at least `min_secs` with no book changes at all (every coin silent).
/// BTC alone updates many times a second, so a multi-second silence means we missed data.
fn find_gaps(secs: &[i64], from_ms: i64, to_ms: i64, min_secs: i64) -> Vec<Gap> {
    let mut out = Vec::new();
    let mut prev = from_ms / 1000 - 1; // count a silent start as a gap too
    for &s in secs.iter().chain(std::iter::once(&(to_ms / 1000))) {
        if s - prev > min_secs {
            out.push(Gap {
                from: (prev + 1) * 1000,
                to: s * 1000,
            });
        }
        prev = s;
    }
    out
}

#[derive(Debug, Row, Deserialize)]
pub struct RoundStats {
    pub slug: String,
    pub coin: String,
    pub round_start: u32,
    pub trades: u64,
    pub volume: f64,
    pub up_open: Option<f64>,
    pub up_close: Option<f64>,
    pub changes: u64,
}

/// Per-round summary for markets overlapping [from, to).
pub async fn round_stats(c: &Client, f: &Filter) -> Result<Vec<RoundStats>> {
    let mut sql = String::from(
        "SELECT m.slug AS slug, m.coin AS coin, m.round_start AS round_start,
                ifNull(t.trades, 0) AS trades, ifNull(t.volume, 0) AS volume, t.up_open, t.up_close,
                ifNull(ch.changes, 0) AS changes
         FROM (SELECT slug, coin, toUInt32(round_start) AS round_start FROM markets FINAL
               WHERE toInt64(toUnixTimestamp(round_end)) * 1000 > ? AND toInt64(toUnixTimestamp(round_start)) * 1000 < ?",
    );
    if f.coin.is_some() {
        sql += " AND coin = ?";
    }
    sql += ") AS m
         LEFT JOIN (SELECT slug, count() AS trades, sum(price * size) AS volume,
                           argMinIf(price, seq, outcome = 'up') AS up_open0, countIf(outcome = 'up') AS up_n,
                           if(up_n > 0, up_open0, NULL) AS up_open,
                           if(up_n > 0, argMaxIf(price, seq, outcome = 'up'), NULL) AS up_close
                    FROM trades GROUP BY slug) AS t ON t.slug = m.slug
         LEFT JOIN (SELECT slug, count() AS changes FROM book_changes GROUP BY slug) AS ch ON ch.slug = m.slug
         ORDER BY m.round_start DESC, m.coin LIMIT ?
         SETTINGS join_use_nulls = 1";
    let mut q = c.query(&sql).bind(f.from).bind(f.to);
    if let Some(coin) = &f.coin {
        q = q.bind(coin);
    }
    Ok(q.bind(f.limit).fetch_all().await?)
}

pub struct Stats {
    pub tables: Vec<TableSize>,
    pub coins: Vec<CoinStats>,
    /// Book changes in the last 60s / per second over the window.
    pub rate_1m: f64,
    pub rate_avg: f64,
    pub peak_per_sec: u64,
    pub gaps: Vec<Gap>,
    pub rounds: Vec<RoundStats>,
}

pub async fn stats(c: &Client, f: &Filter, min_gap_secs: i64) -> Result<Stats> {
    let secs = active_seconds(c, f.from, f.to).await?;
    let now_s = now_ms() / 1000;
    let last_min: u64 = secs
        .iter()
        .filter(|s| s.sec >= now_s - 60)
        .map(|s| s.n)
        .sum();
    let total: u64 = secs.iter().map(|s| s.n).sum();
    // Average over the span we actually cover (from the first event), not the whole window.
    let span = secs
        .first()
        .map_or(1, |s| ((f.to.min(now_ms()) / 1000) - s.sec).max(1));
    let first = secs.first().map_or(f.from, |s| s.sec * 1000);
    let gaps = find_gaps(
        &secs.iter().map(|s| s.sec).collect::<Vec<_>>(),
        first,
        f.to.min(now_ms()),
        min_gap_secs,
    );
    Ok(Stats {
        tables: table_sizes(c).await?,
        coins: coin_stats(c, f.from, f.to).await?,
        rate_1m: last_min as f64 / 60.0,
        rate_avg: total as f64 / span as f64,
        peak_per_sec: secs.iter().map(|s| s.n).max().unwrap_or(0),
        gaps,
        rounds: round_stats(c, f).await?,
    })
}

pub async fn connections(c: &Client, limit: u64) -> Result<Vec<ConnRow>> {
    Ok(
        c.query("SELECT ?fields FROM connections ORDER BY ts DESC LIMIT ?")
            .bind(limit)
            .fetch_all()
            .await?,
    )
}

/// Collector view for `status`, derived from what it has stored.
pub struct CollectorStatus {
    pub upstream: String,
    pub round_start: Option<i64>,
    pub markets: Vec<String>,
    pub last_event: Option<i64>,
}

pub async fn collector_status(c: &Client) -> Result<CollectorStatus> {
    let last: Option<ConnRow> = c
        // A round's connection "closed" is routine (the next round is already connected); skip it.
        .query("SELECT ?fields FROM connections WHERE state != 'closed' ORDER BY ts DESC LIMIT 1")
        .fetch_optional()
        .await?;
    let now = now_ms() / 1000;
    let cur: Vec<MarketRow> = c
        .query(
            "SELECT ?fields FROM markets FINAL
             WHERE toInt64(toUnixTimestamp(round_start)) <= ? AND toInt64(toUnixTimestamp(round_end)) > ?
             ORDER BY coin",
        )
        .bind(now)
        .bind(now)
        .fetch_all()
        .await?;
    let latest = max_recv(c).await.context("max recv")?;
    Ok(CollectorStatus {
        upstream: last.map_or("unknown".into(), |l| format!("{} ({})", l.state, l.detail)),
        round_start: cur.first().map(|m| m.round_start as i64),
        markets: cur.into_iter().map(|m| m.slug).collect(),
        last_event: (latest > 0).then_some(latest),
    })
}

#[derive(Debug, Row, Deserialize, Default)]
pub struct Counts {
    pub markets: u64,
    pub snapshots: u64,
    pub book_changes: u64,
    pub trades: u64,
    pub raw_events: u64,
    pub bytes: u64,
}

pub async fn counts(c: &Client) -> Result<Counts> {
    Ok(c.query(
        "SELECT
            sumIf(rows, table = 'markets') AS markets,
            sumIf(rows, table = 'book_snapshots') AS snapshots,
            sumIf(rows, table = 'book_changes') AS book_changes,
            sumIf(rows, table = 'trades') AS trades,
            sumIf(rows, table = 'raw_events') AS raw_events,
            sum(bytes_on_disk) AS bytes
         FROM system.parts WHERE active AND database = currentDatabase()",
    )
    .fetch_one()
    .await?)
}

// ---------------------------------------------------------------- export (pull)

/// Tables `pull` exports, with the column used to bucket rows into UTC days.
pub const EXPORT_TABLES: &[(&str, &str)] = &[
    ("markets", "round_start"),
    ("book_snapshots", "recv"),
    ("book_changes", "recv"),
    ("trades", "recv"),
    ("connections", "ts"),
    ("fills", "block_ts"),
    ("raw_events", "recv"),
];

pub fn day_col(table: &str) -> Option<&'static str> {
    EXPORT_TABLES
        .iter()
        .find(|(t, _)| *t == table)
        .map(|(_, c)| *c)
}

#[derive(Debug, Row, Deserialize)]
pub struct DayCount {
    pub day: String,
    pub hour: Option<u8>,
    pub rows: u64,
}

/// Tables whose rows belong to a market: hourly export groups them by the round's start hour, which follows the
/// primary key (via `slug`) instead of scanning every row's time.
fn by_round(table: &str) -> bool {
    matches!(
        table,
        "book_snapshots" | "book_changes" | "trades" | "fills"
    )
}

/// Settings for long reads on the small vps-1 ClickHouse (~700 MiB total): small blocks and Parquet row groups
/// (the default row group can buffer 512 MiB), one encoding thread, and cancel when the client hangs up (otherwise
/// an abandoned export keeps the single CPU busy until it finishes).
fn export_settings(q: clickhouse::query::Query) -> clickhouse::query::Query {
    q.with_setting("optimize_read_in_order", "1")
        .with_setting("max_block_size", "8192")
        .with_setting("output_format_parquet_row_group_size", "50000")
        .with_setting("output_format_parquet_row_group_size_bytes", "16777216")
        .with_setting("output_format_parquet_parallel_encoding", "0")
        .with_setting("cancel_http_readonly_queries_on_client_close", "1")
}

/// Row counts per UTC day, or per UTC hour when `hourly` (see `by_round`), from `since` (unix seconds) on.
pub async fn export_days(
    c: &Client,
    table: &str,
    hourly: bool,
    since: Option<i64>,
) -> Result<Vec<DayCount>> {
    let col = day_col(table).context("unknown table")?;
    let fin = if matches!(table, "markets" | "fills") {
        " FINAL"
    } else {
        ""
    };
    if !hourly {
        return Ok(c
            .query(&format!(
                "SELECT toString(toDate({col})) AS day, CAST(NULL AS Nullable(UInt8)) AS hour, count() AS rows
                 FROM {table}{fin} GROUP BY day ORDER BY day"
            ))
            .fetch_all()
            .await?);
    }
    let since = since.unwrap_or(0);
    // Fills of an hour's rounds are complete once the fetcher is past their end (+ last round, + 10 min margin).
    let ready = if table == "fills" {
        format!(
            "WHERE m.h + INTERVAL {} SECOND <= (SELECT max(ts) FROM fills_cursor FINAL)",
            3600 + round_secs() + 600
        )
    } else {
        String::new()
    };
    let sql = if by_round(table) {
        format!(
            "SELECT toString(toDate(m.h)) AS day, toNullable(toHour(m.h)) AS hour, sum(t.n) AS rows
             FROM (SELECT slug, count() AS n FROM {table}{fin}
                   WHERE slug IN (SELECT slug FROM markets FINAL WHERE round_start >= toDateTime(?))
                   GROUP BY slug) AS t
             INNER JOIN (SELECT slug, toStartOfHour(round_start) AS h FROM markets FINAL
                         WHERE round_start >= toDateTime(?)) AS m ON t.slug = m.slug
             {ready} GROUP BY m.h ORDER BY m.h"
        )
    } else {
        format!(
            "SELECT toString(toDate(h)) AS day, toNullable(toHour(h)) AS hour, count() AS rows
             FROM (SELECT toStartOfHour({col}) AS h FROM {table}{fin} WHERE {col} >= toDateTime(?))
             GROUP BY h ORDER BY h"
        )
    };
    let mut q = c.query(&sql).bind(since);
    if by_round(table) {
        q = q.bind(since); // markets appear twice
    }
    Ok(q.fetch_all().await?)
}

/// Stream one table-day (or one hour of it, see `export_days`) as Parquet bytes in each table's storage (primary
/// key) order, so ClickHouse streams instead of sorting (a sorted day blows the 300 MiB per-query cap on vps-1).
/// Replay order is the global `seq`: sort by it locally after loading.
pub fn export_day(
    c: &Client,
    table: &str,
    day: &str,
    hour: Option<u32>,
) -> Result<clickhouse::query::BytesCursor> {
    let col = day_col(table).context("unknown table")?;
    if day.len() != 10 || !day.bytes().all(|b| b.is_ascii_digit() || b == b'-') {
        bail!("bad day {day}");
    }
    if hour.is_some_and(|h| h > 23) {
        bail!("hour must be 0..23");
    }
    let (fin, order) = match table {
        "markets" => (" FINAL", "coin, round_start, slug"),
        "book_snapshots" | "book_changes" => ("", "coin, slug, outcome, seq"),
        "trades" => ("", "coin, ts, seq"),
        // Small (thousands of rows per round): sorting on the fly is cheap and gives chain order.
        "fills" => (" FINAL", "block_number, log_index"),
        _ => ("", col),
    };
    // `fills.inserted` is only the dedup version: not part of the published table.
    let cols = if table == "fills" {
        "* EXCEPT inserted"
    } else {
        "*"
    };
    let sql = match hour {
        None => {
            format!(
                "SELECT {cols} FROM {table}{fin} WHERE toDate({col}) = toDate(?) ORDER BY {order}"
            )
        }
        Some(_) if by_round(table) => format!(
            "SELECT {cols} FROM {table}{fin} WHERE slug IN (
               SELECT slug FROM markets FINAL WHERE toStartOfHour(round_start) = toDateTime(?)
             ) ORDER BY {order}"
        ),
        Some(_) => format!(
            "SELECT * FROM {table}{fin} WHERE toStartOfHour({col}) = toDateTime(?) ORDER BY {order}"
        ),
    };
    let q = match hour {
        None => c.query(&sql).bind(day),
        Some(h) => c.query(&sql).bind(format!("{day} {h:02}:00:00")),
    };
    let mut q = export_settings(q);
    if table == "fills" {
        // ClickHouse's Parquet writer can emit the blocks of a sorted result out of order when they are small
        // (seen on 25.8 with max_block_size 8192): an hour of fills (~150k rows) fits one block.
        q = q.with_setting("max_block_size", "1048576");
    }
    Ok(q.fetch_bytes("Parquet")?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_statements() {
        let s = statements(
            "-- c\nCREATE TABLE a (x Int8)\nENGINE = Log;\n\nCREATE TABLE b (y Int8) ENGINE = Log;\n",
        );
        assert_eq!(s.len(), 2);
        assert!(s[0].starts_with("CREATE TABLE a"));
        assert_eq!(statements(MIGRATIONS[0].1).len(), 6);
        assert_eq!(statements(MIGRATIONS[2].1).len(), 2);
    }

    #[test]
    fn gaps_between_active_seconds() {
        // active at 100,101,102, silent 103..=109, active 110; window ends at 112.
        let g = find_gaps(&[100, 101, 102, 110], 100_000, 112_000, 5);
        assert_eq!(
            g,
            vec![Gap {
                from: 103_000,
                to: 110_000
            }]
        );
        assert!(find_gaps(&[100, 101, 102, 110], 100_000, 112_000, 8).is_empty());
        // silent tail up to the end of the window counts
        assert_eq!(
            find_gaps(&[100], 100_000, 110_000, 5),
            vec![Gap {
                from: 101_000,
                to: 110_000
            }]
        );
    }

    #[test]
    fn book_from_snapshot_and_changes() {
        let snap = SnapshotRow {
            seq: 1,
            coin: "btc".into(),
            slug: "s".into(),
            outcome: "up".into(),
            ts: 0,
            recv: 0,
            hash: String::new(),
            bid_price: vec![0.48, 0.47],
            bid_size: vec![10.0, 5.0],
            ask_price: vec![0.52],
            ask_size: vec![8.0],
        };
        let ch = |side: &str, price, size| LevelChange {
            side: side.into(),
            price,
            size,
        };
        let b = build_book(
            Some(&snap),
            &[
                ch("bid", 0.49, 3.0),
                ch("bid", 0.48, 0.0),
                ch("ask", 0.1 + 0.41, 1.0),
            ],
            10,
        );
        assert_eq!(b.bids, vec![(0.49, 3.0), (0.47, 5.0)]);
        assert_eq!(b.asks, vec![(0.51, 1.0), (0.52, 8.0)]);
        assert_eq!(
            build_book(None, &[ch("bid", 0.5, 1.0)], 10).bids,
            vec![(0.5, 1.0)]
        );
        assert_eq!(build_book(Some(&snap), &[], 1).bids.len(), 1);
    }
}
