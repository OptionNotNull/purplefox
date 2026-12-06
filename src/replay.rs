//! Round replay: per coin, the Up book rebuilt from snapshots + changes (in `seq` order) and sampled every
//! `step` ms of Polymarket time, plus every trade, emitted in chunks of round time.
//!
//! Cost per request is small: one ordered query per coin (~20–110k rows for a 5m round, Up side only), one trades
//! query, and a BTreeMap book per coin in memory. Rows stream through; nothing holds a whole round.
use std::collections::BTreeMap;

use anyhow::{Result, bail};
use clickhouse::query::RowCursor;
use clickhouse::{Client, Row};
use serde::Deserialize;

use crate::db::{Book, MarketRow, TradeRow};
use crate::util::{price_f, price_key};

/// Collector keeps a round's websocket open from 60s before start to 15s after end.
pub const PRE_MS: i64 = 60_000;
pub const POST_MS: i64 = 15_000;

/// One book event for one (slug, outcome): a full snapshot (`kind` 1) or a level change (`kind` 0).
#[derive(Debug, Clone, Row, Deserialize)]
pub struct BookEv {
    pub seq: u64,
    pub ts: i64,
    pub kind: u8,
    pub side: String,
    pub price: f64,
    pub size: f64,
    pub bid_price: Vec<f64>,
    pub bid_size: Vec<f64>,
    pub ask_price: Vec<f64>,
    pub ask_size: Vec<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Frame {
    pub ts: i64,
    pub book: Book,
}

/// Book state plus the frame clock. Feed events in seq order; frames at `t` include every event with ts <= t.
pub struct Sampler {
    bids: BTreeMap<i64, f64>,
    asks: BTreeMap<i64, f64>,
    depth: usize,
    step: i64,
    next_t: i64,
    to: i64,
}

impl Sampler {
    pub fn new(from: i64, to: i64, step: i64, depth: usize) -> Self {
        Self {
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            depth,
            step,
            next_t: from,
            to,
        }
    }

    fn top(&self) -> Book {
        Book {
            bids: self
                .bids
                .iter()
                .rev()
                .take(self.depth)
                .map(|(&p, &s)| (price_f(p), s))
                .collect(),
            asks: self
                .asks
                .iter()
                .take(self.depth)
                .map(|(&p, &s)| (price_f(p), s))
                .collect(),
        }
    }

    /// Emit frames for every pending t < `until` (and < `to`).
    pub fn frames_before(&mut self, until: i64, out: &mut Vec<Frame>) {
        while self.next_t < until.min(self.to) {
            out.push(Frame {
                ts: self.next_t,
                book: self.top(),
            });
            self.next_t += self.step;
        }
    }

    /// Emit frames before this event's time, then apply it.
    pub fn feed(&mut self, ev: &BookEv, out: &mut Vec<Frame>) {
        self.frames_before(ev.ts, out);
        if ev.kind == 1 {
            self.bids.clear();
            self.asks.clear();
            for (p, s) in ev.bid_price.iter().zip(&ev.bid_size) {
                set_level(&mut self.bids, *p, *s);
            }
            for (p, s) in ev.ask_price.iter().zip(&ev.ask_size) {
                set_level(&mut self.asks, *p, *s);
            }
        } else {
            let m = if ev.side == "bid" {
                &mut self.bids
            } else {
                &mut self.asks
            };
            set_level(m, ev.price, ev.size);
        }
    }
}

fn set_level(m: &mut BTreeMap<i64, f64>, price: f64, size: f64) {
    let k = price_key(price);
    if size > 0.0 {
        m.insert(k, size);
    } else {
        m.remove(&k);
    }
}

/// Seq to start from so the book is complete at `from`: the latest snapshot at or before it (0 = from the start).
async fn start_seq(c: &Client, slug: &str, from: i64) -> Result<u64> {
    Ok(c.query(
        "SELECT seq FROM book_snapshots
             WHERE slug = ? AND outcome = 'up' AND ts <= fromUnixTimestamp64Milli(toInt64(?))
             ORDER BY seq DESC LIMIT 1",
    )
    .bind(slug)
    .bind(from)
    .fetch_optional::<u64>()
    .await?
    .unwrap_or(0))
}

/// A cursor with its next row read ahead (None = exhausted).
struct Src {
    cur: RowCursor<BookEv>,
    head: Option<BookEv>,
}

impl Src {
    /// Start the query and read its first row (ClickHouse runs it on the first read).
    async fn open(mut cur: RowCursor<BookEv>) -> Result<Self> {
        let head = cur.next().await?;
        Ok(Self { cur, head })
    }

    async fn pop(&mut self) -> Result<Option<BookEv>> {
        let Some(ev) = self.head.take() else {
            return Ok(None);
        };
        self.head = self.cur.next().await?;
        Ok(Some(ev))
    }
}

/// One coin's replay: snapshots and changes merged by seq, feeding a sampler.
pub struct CoinReplay {
    pub coin: String,
    snaps: Src,
    changes: Src,
    sampler: Sampler,
}

/// Up-side rows of one market from `start` on, in primary-key order (coin, slug, outcome, seq): a narrow range
/// read in order, streamed without a sort. `cols` maps the table to `BookEv`.
fn up_rows(
    c: &Client,
    table: &str,
    cols: &str,
    m: &MarketRow,
    min_seq: u64,
    to: i64,
) -> Result<RowCursor<BookEv>> {
    Ok(c.query(&format!(
        "SELECT seq, toUnixTimestamp64Milli(ts) AS ts, {cols} FROM {table}
         WHERE coin = ? AND slug = ? AND outcome = 'up' AND seq >= ?
           AND {table}.ts < fromUnixTimestamp64Milli(toInt64(?)) -- the column, not the ms alias
         ORDER BY coin, slug, outcome, seq"
    ))
    .bind(&m.coin)
    .bind(&m.slug)
    .bind(min_seq)
    .bind(to)
    .with_setting("optimize_read_in_order", "1")
    .with_setting("max_block_size", "8192")
    .fetch::<BookEv>()?)
}

impl CoinReplay {
    pub async fn open(
        c: &Client,
        m: &MarketRow,
        from: i64,
        to: i64,
        step: i64,
        depth: usize,
    ) -> Result<Self> {
        let start = start_seq(c, &m.slug, from).await?;
        let snaps = up_rows(
            c,
            "book_snapshots",
            "toUInt8(1) AS kind, '' AS side, toFloat64(0) AS price, toFloat64(0) AS size,
             bid_price, bid_size, ask_price, ask_size",
            m,
            start,
            to,
        )?;
        let changes = up_rows(
            c,
            "book_changes",
            "toUInt8(0) AS kind, toString(side) AS side, price, size,
             CAST([] AS Array(Float64)) AS bid_price, CAST([] AS Array(Float64)) AS bid_size,
             CAST([] AS Array(Float64)) AS ask_price, CAST([] AS Array(Float64)) AS ask_size",
            m,
            start + 1,
            to,
        )?;
        let (snaps, changes) = tokio::try_join!(Src::open(snaps), Src::open(changes))?;
        Ok(Self {
            coin: m.coin.clone(),
            snaps,
            changes,
            sampler: Sampler::new(from, to, step, depth),
        })
    }

    /// Frames with ts < `until`.
    pub async fn advance(&mut self, until: i64) -> Result<Vec<Frame>> {
        let mut out = Vec::new();
        loop {
            // Next event in global seq order across both tables.
            let src = match (&self.snaps.head, &self.changes.head) {
                (Some(a), Some(b)) => {
                    if a.seq < b.seq {
                        &mut self.snaps
                    } else {
                        &mut self.changes
                    }
                }
                (Some(_), None) => &mut self.snaps,
                (None, Some(_)) => &mut self.changes,
                (None, None) => break,
            };
            if src.head.as_ref().is_some_and(|e| e.ts >= until) {
                break;
            }
            let ev = src.pop().await?.expect("head checked");
            self.sampler.feed(&ev, &mut out);
        }
        self.sampler.frames_before(until, &mut out);
        Ok(out)
    }
}

/// Trades for the round's markets (both outcomes), in ts order.
pub struct Trades {
    cur: RowCursor<TradeRow>,
    pending: Option<TradeRow>,
    eof: bool,
}

impl Trades {
    pub fn open(c: &Client, slugs: &[String], from: i64, to: i64) -> Result<Self> {
        let cur = c
            .query(
                "SELECT ?fields FROM trades
                 WHERE slug IN ? AND ts >= fromUnixTimestamp64Milli(toInt64(?)) AND ts < fromUnixTimestamp64Milli(toInt64(?))
                 ORDER BY ts, seq",
            )
            .bind(slugs)
            .bind(from)
            .bind(to)
            .fetch::<TradeRow>()?;
        Ok(Self {
            cur,
            pending: None,
            eof: false,
        })
    }

    pub async fn advance(&mut self, until: i64) -> Result<Vec<TradeRow>> {
        let mut out = Vec::new();
        loop {
            let t = match self.pending.take() {
                Some(t) => t,
                None if self.eof => break,
                None => match self.cur.next().await? {
                    Some(t) => t,
                    None => {
                        self.eof = true;
                        break;
                    }
                },
            };
            if t.ts >= until {
                self.pending = Some(t);
                break;
            }
            out.push(t);
        }
        Ok(out)
    }
}

/// Markets of one round, optionally limited to some coins.
pub async fn round_markets(
    c: &Client,
    round_start: i64,
    coins: &[String],
) -> Result<Vec<MarketRow>> {
    let secs = crate::util::round_secs() as i64;
    if round_start <= 0 || round_start % secs != 0 {
        bail!("round_start must be unix seconds, a multiple of {secs}");
    }
    let mut ms: Vec<MarketRow> = c
        .query("SELECT ?fields FROM markets FINAL WHERE round_start = toDateTime(?) ORDER BY coin")
        .bind(round_start)
        .fetch_all()
        .await?;
    if !coins.is_empty() {
        ms.retain(|m| coins.contains(&m.coin));
    }
    Ok(ms)
}

// ---------------------------------------------------------------- rounds

#[derive(Debug, Row, Deserialize)]
pub struct RoundCoinRow {
    pub round_start: u32,
    pub round_end: u32,
    pub coin: String,
    pub slug: String,
    pub trades: u64,
    pub volume: f64,
    pub up_open: Option<f64>,
    pub up_close: Option<f64>,
}

/// Rounds starting in [from, to) (ms), newest first, at most `limit` rounds, with one row per coin.
pub async fn rounds(
    c: &Client,
    from: i64,
    to: i64,
    coin: Option<&str>,
    limit: u64,
) -> Result<Vec<RoundCoinRow>> {
    let coin_cond = if coin.is_some() { " AND coin = ?" } else { "" };
    let sql = format!(
        "SELECT m.round_start AS round_start, m.round_end AS round_end, m.coin AS coin, m.slug AS slug,
                ifNull(t.trades, 0) AS trades, ifNull(t.volume, 0) AS volume, t.up_open AS up_open, t.up_close AS up_close
         FROM (
           SELECT coin, slug, toUInt32(round_start) AS round_start, toUInt32(round_end) AS round_end
           FROM markets FINAL
           WHERE round_start IN (
             SELECT DISTINCT round_start FROM markets FINAL
             WHERE toInt64(toUnixTimestamp(round_start)) * 1000 >= ? AND toInt64(toUnixTimestamp(round_start)) * 1000 < ?{coin_cond}
             ORDER BY round_start DESC LIMIT ?
           ){coin_cond}
         ) AS m
         LEFT JOIN (
           SELECT slug, count() AS trades, sum(price * size) AS volume, countIf(outcome = 'up') AS up_n,
                  if(up_n > 0, argMinIf(price, seq, outcome = 'up'), NULL) AS up_open,
                  if(up_n > 0, argMaxIf(price, seq, outcome = 'up'), NULL) AS up_close
           FROM trades
           WHERE ts >= fromUnixTimestamp64Milli(toInt64(?)) - INTERVAL 2 MINUTE
             AND ts < fromUnixTimestamp64Milli(toInt64(?)) + INTERVAL 10 MINUTE
           GROUP BY slug
         ) AS t ON t.slug = m.slug
         ORDER BY m.round_start DESC, m.coin
         SETTINGS join_use_nulls = 1"
    );
    let mut q = c.query(&sql).bind(from).bind(to);
    if let Some(coin) = coin {
        q = q.bind(coin);
    }
    q = q.bind(limit);
    if let Some(coin) = coin {
        q = q.bind(coin);
    }
    Ok(q.bind(from).bind(to).fetch_all().await?)
}

/// Winner proxy from the last Up trade (not Polymarket's official resolution).
pub fn result_of(up_close: Option<f64>) -> Option<&'static str> {
    match up_close {
        Some(p) if p >= 0.9 => Some("up"),
        Some(p) if p <= 0.1 => Some("down"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn change(ts: i64, side: &str, price: f64, size: f64) -> BookEv {
        BookEv {
            seq: 0,
            ts,
            kind: 0,
            side: side.into(),
            price,
            size,
            bid_price: vec![],
            bid_size: vec![],
            ask_price: vec![],
            ask_size: vec![],
        }
    }

    fn snap(ts: i64, bids: &[(f64, f64)], asks: &[(f64, f64)]) -> BookEv {
        BookEv {
            seq: 0,
            ts,
            kind: 1,
            side: String::new(),
            price: 0.0,
            size: 0.0,
            bid_price: bids.iter().map(|l| l.0).collect(),
            bid_size: bids.iter().map(|l| l.1).collect(),
            ask_price: asks.iter().map(|l| l.0).collect(),
            ask_size: asks.iter().map(|l| l.1).collect(),
        }
    }

    #[test]
    fn samples_book_on_a_fixed_clock() {
        let mut s = Sampler::new(1000, 1400, 100, 2);
        let mut out = Vec::new();
        // Before `from`: applied, no frames.
        s.feed(
            &snap(900, &[(0.48, 10.0), (0.47, 5.0)], &[(0.52, 7.0)]),
            &mut out,
        );
        assert!(out.is_empty());
        // An event exactly at a frame time is included in that frame.
        s.feed(&change(1000, "bid", 0.49, 3.0), &mut out);
        // Removes the 0.52 ask at 1150: frames 1000 and 1100 still have it.
        s.feed(&change(1150, "ask", 0.52, 0.0), &mut out);
        s.frames_before(5000, &mut out);
        assert_eq!(
            out.iter().map(|f| f.ts).collect::<Vec<_>>(),
            vec![1000, 1100, 1200, 1300]
        );
        assert_eq!(out[0].book.bids, vec![(0.49, 3.0), (0.48, 10.0)]); // depth 2, best first
        assert_eq!(out[0].book.asks, vec![(0.52, 7.0)]);
        assert_eq!(out[1].book.asks, vec![(0.52, 7.0)]);
        assert!(out[2].book.asks.is_empty());
    }

    #[test]
    fn snapshot_replaces_book() {
        let mut s = Sampler::new(0, 200, 100, 10);
        let mut out = Vec::new();
        s.feed(&change(0, "bid", 0.40, 1.0), &mut out);
        s.feed(&snap(50, &[(0.30, 2.0)], &[]), &mut out);
        s.frames_before(200, &mut out);
        assert_eq!(out[1].book.bids, vec![(0.30, 2.0)]);
        assert!(out[1].book.asks.is_empty());
    }

    #[test]
    fn result_proxy() {
        assert_eq!(result_of(Some(0.99)), Some("up"));
        assert_eq!(result_of(Some(0.01)), Some("down"));
        assert_eq!(result_of(Some(0.5)), None);
        assert_eq!(result_of(None), None);
    }
}
