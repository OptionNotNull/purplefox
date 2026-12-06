//! On-chain fills: Polymarket exchange `OrderFilled` logs on Polygon -> ClickHouse `fills`.
//!
//! Reads both exchanges that have carried the 5m markets (CTF Exchange V2 until 2026-12-01 for btc/eth, ExchangeV3
//! after that and for sol/xrp from the start) with `eth_getLogs`, keeps logs whose token is in `markets`, and only
//! processes blocks with `confirmations` on top (reorg safety). Progress is kept in `fills_cursor`; a fresh database
//! starts at the first recorded market, so the first run backfills everything. Rows are keyed by (tx, log index),
//! so a rerun over the same blocks is a no-op.
use std::collections::HashMap;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use clickhouse::{Client, Row};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::watch;

use crate::db;

/// Exchanges whose fills can belong to our markets (lowercase). Neg Risk markets are never 5m Up/Down.
pub const EXCHANGES: &[&str] = &[
    "0xe111180000d2663c0091e4f400237545b87b996b", // CTF Exchange V2
    "0xe3333700ca9d93003f00f0f71f8515005f6c00aa", // ExchangeV3 (Polymarket protocol v2)
];

/// keccak256("OrderFilled(bytes32,address,address,uint8,uint256,uint256,uint256,uint256,bytes32,bytes32)"),
/// the same event on both exchanges.
pub const ORDER_FILLED: &str = "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee";

pub struct Config {
    pub rpcs: Vec<String>,
    pub coins: Vec<String>,
    pub confirmations: u64,
    /// Blocks per `eth_getLogs` call (halved automatically when a provider refuses the range).
    pub chunk: u64,
    pub poll: Duration,
}

#[derive(Debug, Row, Serialize, Deserialize, Clone, PartialEq)]
pub struct FillRow {
    pub block_number: u64,
    pub block_ts: i64,
    pub tx_hash: String,
    pub log_index: u32,
    pub exchange: String,
    pub order_hash: String,
    pub maker: String,
    pub taker: String,
    pub side: String,
    pub token_id: String,
    pub maker_amount: f64,
    pub taker_amount: f64,
    pub fee: f64,
    pub coin: String,
    pub slug: String,
    pub outcome: String,
    pub price: f64,
    pub size: f64,
    pub sec: f64,
}

#[derive(Debug, Row, Serialize, Deserialize)]
struct CursorRow {
    id: u8,
    block: u64,
    ts: u32,
}

#[derive(Debug, Row, Deserialize)]
struct TokenRow {
    coin: String,
    slug: String,
    round_start: u32,
    up_token: String,
    down_token: String,
}

/// Market a token belongs to.
#[derive(Debug, Clone)]
pub struct Token {
    pub coin: String,
    pub slug: String,
    pub outcome: &'static str,
    pub round_start: i64,
}

// ---------------------------------------------------------------- RPC

struct Rpc {
    http: reqwest::Client,
    urls: Vec<String>,
    cur: usize,
}

impl Rpc {
    /// One JSON-RPC call. Transport/HTTP errors rotate to the next endpoint and retry with backoff; a JSON-RPC
    /// error reply is returned as `Err` without retrying (the caller decides, e.g. shrink the block range).
    async fn call(&mut self, method: &str, params: Value) -> Result<Value> {
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        let mut wait = Duration::from_secs(1);
        for attempt in 0.. {
            let url = &self.urls[self.cur];
            let res = async {
                let r = self.http.post(url).json(&body).send().await?;
                let status = r.status();
                if !status.is_success() {
                    bail!("HTTP {status}");
                }
                Ok(r.json::<Value>().await?)
            }
            .await;
            match res {
                Ok(v) => {
                    if let Some(e) = v.get("error") {
                        return Err(RpcError(e.to_string()).into());
                    }
                    return v.get("result").cloned().context("no result in RPC reply");
                }
                Err(e) => {
                    tracing::warn!("rpc {url}: {method}: {e:#}");
                    self.cur = (self.cur + 1) % self.urls.len();
                    if attempt >= 8 * self.urls.len() {
                        return Err(e.context(format!("{method}: all RPC endpoints failing")));
                    }
                    if self.cur == 0 {
                        tokio::time::sleep(wait).await;
                        wait = (wait * 2).min(Duration::from_secs(60));
                    }
                }
            }
        }
        unreachable!()
    }

    async fn head(&mut self) -> Result<u64> {
        hex_u64(&self.call("eth_blockNumber", json!([])).await?)
    }

    async fn block_ts(&mut self, b: u64) -> Result<i64> {
        let blk = self
            .call("eth_getBlockByNumber", json!([format!("0x{b:x}"), false]))
            .await?;
        Ok(hex_u64(&blk["timestamp"])? as i64)
    }

    /// First block with timestamp >= `ts` (unix seconds), at or below `head`.
    async fn block_at(&mut self, ts: i64, head: u64) -> Result<u64> {
        // Start from an estimate at ~2 s / block, then widen until [lo, hi] brackets `ts` (block times drift, so
        // the estimate can be off by days), then bisect.
        let est = head.saturating_sub(((self.block_ts(head).await? - ts).max(0) / 2) as u64);
        let (mut lo, mut hi) = (est, head);
        let mut step = 1_000u64;
        while lo > 0 && self.block_ts(lo).await? >= ts {
            hi = lo;
            lo = lo.saturating_sub(step);
            step *= 2;
        }
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.block_ts(mid).await? >= ts {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        Ok(lo)
    }

    async fn logs(&mut self, from: u64, to: u64) -> Result<Vec<Value>> {
        let r = self
            .call(
                "eth_getLogs",
                json!([{
                    "address": EXCHANGES,
                    "topics": [ORDER_FILLED],
                    "fromBlock": format!("0x{from:x}"),
                    "toBlock": format!("0x{to:x}"),
                }]),
            )
            .await?;
        r.as_array()
            .cloned()
            .ok_or_else(|| anyhow!("eth_getLogs: not an array"))
    }
}

#[derive(Debug)]
struct RpcError(String);
impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RPC error {}", self.0)
    }
}
impl std::error::Error for RpcError {}

// ---------------------------------------------------------------- decoding

fn hex_u64(v: &Value) -> Result<u64> {
    let s = v.as_str().context("expected hex string")?;
    Ok(u64::from_str_radix(s.trim_start_matches("0x"), 16)?)
}

/// 32-byte big-endian word -> decimal string.
pub fn word_dec(word: &str) -> Result<String> {
    let mut bytes = [0u8; 32];
    for (i, b) in bytes.iter_mut().enumerate() {
        *b = u8::from_str_radix(word.get(2 * i..2 * i + 2).context("short word")?, 16)?;
    }
    let mut digits = Vec::new();
    while bytes.iter().any(|&b| b != 0) {
        let mut rem = 0u32;
        for b in bytes.iter_mut() {
            let cur = (rem << 8) | *b as u32;
            *b = (cur / 10) as u8;
            rem = cur % 10;
        }
        digits.push(b'0' + rem as u8);
    }
    if digits.is_empty() {
        digits.push(b'0');
    }
    digits.reverse();
    Ok(String::from_utf8(digits)?)
}

/// 32-byte word holding a 6-decimal token amount -> f64 units.
fn word_amount(word: &str) -> Result<f64> {
    if word.len() != 64 || !word[..32].bytes().all(|b| b == b'0') {
        bail!("amount out of range: {word}");
    }
    Ok(u128::from_str_radix(&word[32..], 16)? as f64 / 1e6)
}

fn topic_addr(t: &str) -> String {
    format!("0x{}", &t[t.len() - 40..]).to_lowercase()
}

/// Decode one `OrderFilled` log. `Ok(None)` when its token is not one of ours. Needs the block timestamp (ms):
/// from the log's `blockTimestamp` when the provider includes it, else `block_ts`.
pub fn decode(
    log: &Value,
    tokens: &HashMap<String, Token>,
    block_ts: Option<i64>,
) -> Result<Option<FillRow>> {
    let s = |k: &str| log[k].as_str().with_context(|| format!("log without {k}"));
    let topics: Vec<&str> = log["topics"]
        .as_array()
        .context("log without topics")?
        .iter()
        .filter_map(|t| t.as_str())
        .collect();
    if topics.len() != 4 || topics[0] != ORDER_FILLED {
        bail!("not an OrderFilled log");
    }
    let data = s("data")?.trim_start_matches("0x");
    if data.len() < 64 * 7 {
        bail!("short OrderFilled data");
    }
    let w = |i: usize| &data[64 * i..64 * (i + 1)];
    let token_id = word_dec(w(1))?;
    let Some(tok) = tokens.get(&token_id) else {
        return Ok(None);
    };
    let side = match word_dec(w(0))?.as_str() {
        "0" => "buy",
        "1" => "sell",
        x => bail!("unknown side {x}"),
    };
    let (maker_amount, taker_amount, fee) =
        (word_amount(w(2))?, word_amount(w(3))?, word_amount(w(4))?);
    // BUY: the order gives collateral (maker_amount) for shares (taker_amount); SELL the reverse.
    let (price, size) = if side == "buy" {
        (maker_amount / taker_amount, taker_amount)
    } else {
        (taker_amount / maker_amount, maker_amount)
    };
    if !(size > 0.0 && price.is_finite()) {
        bail!("degenerate fill: maker {maker_amount} taker {taker_amount}");
    }
    let block_ts = match log.get("blockTimestamp").and_then(|v| v.as_str()) {
        Some(_) => hex_u64(&log["blockTimestamp"])? as i64 * 1000,
        None => block_ts.context("no block timestamp")?,
    };
    Ok(Some(FillRow {
        block_number: hex_u64(&log["blockNumber"])?,
        block_ts,
        tx_hash: s("transactionHash")?.to_lowercase(),
        log_index: hex_u64(&log["logIndex"])? as u32,
        exchange: s("address")?.to_lowercase(),
        order_hash: topics[1].to_lowercase(),
        maker: topic_addr(topics[2]),
        taker: topic_addr(topics[3]),
        side: side.into(),
        token_id,
        maker_amount,
        taker_amount,
        fee,
        coin: tok.coin.clone(),
        slug: tok.slug.clone(),
        outcome: tok.outcome.into(),
        price,
        size,
        sec: block_ts as f64 / 1000.0 - tok.round_start as f64,
    }))
}

// ---------------------------------------------------------------- markets map

/// Markets are created and accept orders ~24 h before their round starts, so a fill can belong to a round up to
/// this far after its block.
pub const LEAD: i64 = 24 * 3600 + 600;
/// Fills can trail a round's end (settlement retries); look this far back for the round.
const LAG: i64 = 2 * 3600;

/// Token -> market for rounds starting in [lo, hi] (unix seconds), from `markets`. `hi` is capped at load time,
/// since the collector records a market only ~1 min before it starts.
struct TokenMap {
    lo: i64,
    hi: i64,
    tokens: HashMap<String, Token>,
}

impl TokenMap {
    /// Complete for blocks in [from_ts, to_ts] without help from Gamma.
    fn covers(&self, from_ts: i64, to_ts: i64) -> bool {
        from_ts - LAG >= self.lo && to_ts + LEAD <= self.hi
    }

    async fn load(ch: &Client, from_ts: i64) -> Result<Self> {
        let now = crate::util::now_secs() as i64;
        let (lo, hi) = (from_ts - 3 * LAG, (from_ts + LEAD + 6 * 3600).min(now));
        let rows: Vec<TokenRow> = ch
            .query(
                "SELECT coin, slug, toUInt32(round_start) AS round_start, up_token, down_token FROM markets FINAL
                 WHERE round_start >= toDateTime(?) AND round_start <= toDateTime(?)",
            )
            .bind(lo)
            .bind(hi)
            .fetch_all()
            .await?;
        let mut tokens = HashMap::new();
        for r in rows {
            add_market(
                &mut tokens,
                &r.coin,
                &r.slug,
                r.round_start as i64,
                r.up_token,
                r.down_token,
            );
        }
        Ok(Self { lo, hi, tokens })
    }
}

fn add_market(
    tokens: &mut HashMap<String, Token>,
    coin: &str,
    slug: &str,
    round_start: i64,
    up: String,
    down: String,
) {
    for (id, outcome) in [(up, "up"), (down, "down")] {
        tokens.insert(
            id,
            Token {
                coin: coin.to_string(),
                slug: slug.to_string(),
                outcome,
                round_start,
            },
        );
    }
}

/// Rounds the collector hasn't recorded yet (starting in the next `LEAD`), looked up on Gamma and kept in memory
/// only: `markets` stays the collector's. Needed once the fetcher is within `LEAD` of the chain head.
struct Upcoming {
    http: reqwest::Client,
    coins: Vec<String>,
    markets: HashMap<String, crate::lookup::MarketInfo>,
    refreshed: Option<std::time::Instant>,
}

impl Upcoming {
    async fn refresh(&mut self) {
        if self
            .refreshed
            .is_some_and(|t| t.elapsed() < Duration::from_secs(60))
        {
            return;
        }
        self.refreshed = Some(std::time::Instant::now());
        let now = crate::util::now_secs();
        self.markets
            .retain(|_, m| m.round_start as i64 >= now as i64 - LAG);
        let first = crate::util::round_start(now);
        let mut want = Vec::new();
        for start in (first..=now + LEAD as u64).step_by(crate::util::round_secs() as usize) {
            for c in &self.coins {
                if !self.markets.contains_key(&crate::lookup::slug(c, start)) {
                    want.push((c.clone(), start));
                }
            }
        }
        if want.is_empty() {
            return;
        }
        use futures_util::StreamExt;
        let http = &self.http;
        let found: Vec<_> = futures_util::stream::iter(want.iter())
            .map(|(c, start)| crate::lookup::lookup_one(http, c, *start))
            .buffer_unordered(8)
            .collect()
            .await;
        let (mut ok, mut missing) = (0, 0);
        for r in found {
            match r {
                Ok(m) => {
                    ok += 1;
                    self.markets.insert(m.slug.clone(), m);
                }
                Err(_) => missing += 1, // the furthest rounds may not be created yet
            }
        }
        tracing::debug!("fills: upcoming markets +{ok} ({missing} not found yet)");
    }

    fn add_to(&self, tokens: &mut HashMap<String, Token>) {
        for m in self.markets.values() {
            if !tokens.contains_key(&m.up_token) {
                add_market(
                    tokens,
                    &m.coin,
                    &m.slug,
                    m.round_start as i64,
                    m.up_token.clone(),
                    m.down_token.clone(),
                );
            }
        }
    }
}

// ---------------------------------------------------------------- run

async fn cursor(ch: &Client) -> Result<Option<u64>> {
    let v: Vec<u64> = ch
        .query("SELECT block FROM fills_cursor FINAL WHERE id = 1")
        .fetch_all()
        .await?;
    Ok(v.first().copied())
}

async fn first_market(ch: &Client) -> Result<Option<i64>> {
    let v: Vec<u32> = ch
        .query("SELECT toUInt32(min(round_start)) FROM markets HAVING count() > 0")
        .fetch_all()
        .await?;
    Ok(v.first().map(|&t| t as i64))
}

/// Fetch, decode and store the logs of blocks [from, to]. Returns the fills stored and the time of block `to`.
async fn process(
    rpc: &mut Rpc,
    ch: &Client,
    map: &mut Option<TokenMap>,
    upcoming: &mut Upcoming,
    from: u64,
    to: u64,
) -> Result<(usize, i64)> {
    let logs = rpc.logs(from, to).await?;
    let mut ts_cache: HashMap<u64, i64> = HashMap::new();
    // Range time bounds, for the markets map (one block lookup each end unless the logs carry timestamps).
    let from_ts = rpc.block_ts(from).await?;
    let to_ts = rpc.block_ts(to).await?;
    // Near the head, rounds up to a day ahead aren't in `markets` yet: reload it each time (new rounds) and add
    // the upcoming ones from Gamma.
    let live = to_ts + LEAD > crate::util::now_secs() as i64 - 600;
    if live || !map.as_ref().is_some_and(|m| m.covers(from_ts, to_ts)) {
        *map = Some(TokenMap::load(ch, from_ts).await?);
    }
    let mut live_tokens;
    let tokens = if live {
        upcoming.refresh().await;
        live_tokens = map.as_ref().unwrap().tokens.clone();
        upcoming.add_to(&mut live_tokens);
        &live_tokens
    } else {
        &map.as_ref().unwrap().tokens
    };
    let mut rows = Vec::new();
    for log in &logs {
        let bn = hex_u64(&log["blockNumber"])?;
        let bts = if log.get("blockTimestamp").is_some() {
            None
        } else {
            if let std::collections::hash_map::Entry::Vacant(e) = ts_cache.entry(bn) {
                e.insert(rpc.block_ts(bn).await? * 1000);
            }
            ts_cache.get(&bn).copied()
        };
        match decode(log, tokens, bts) {
            Ok(Some(r)) => rows.push(r),
            Ok(None) => {}
            Err(e) => tracing::warn!("block {bn}: skipping log: {e:#}"),
        }
    }
    let n = rows.len();
    db::insert_all(ch, "fills", &mut rows).await?;
    Ok((n, to_ts))
}

pub async fn run(ch: Client, cfg: Config, mut stop: watch::Receiver<bool>) -> Result<()> {
    if cfg.rpcs.is_empty() {
        bail!("no Polygon RPC endpoints");
    }
    let mut rpc = Rpc {
        http: reqwest::Client::builder()
            .timeout(Duration::from_secs(60))
            .user_agent("purplefox")
            .build()?,
        urls: cfg.rpcs.clone(),
        cur: 0,
    };
    let mut map: Option<TokenMap> = None;
    let mut upcoming = Upcoming {
        http: crate::lookup::client(),
        coins: cfg.coins.clone(),
        markets: HashMap::new(),
        refreshed: None,
    };
    let mut chunk = cfg.chunk.max(1);
    let mut next = match cursor(&ch).await? {
        Some(b) => b + 1,
        None => loop {
            if let Some(t) = first_market(&ch).await? {
                let head = rpc.head().await?;
                // Its market opened ~a day before the round: start there to get its pre-open fills too.
                let b = rpc.block_at(t - LEAD, head).await?;
                tracing::info!(
                    "fills: no cursor yet, starting at block {b} (a day before the first market, {t})"
                );
                break b;
            }
            tracing::info!("fills: no markets recorded yet, waiting");
            tokio::select! {
                _ = stop.wait_for(|v| *v) => return Ok(()),
                _ = tokio::time::sleep(cfg.poll) => {}
            }
        },
    };
    let mut last_log = std::time::Instant::now();
    let (mut stored, mut blocks) = (0usize, 0u64);
    loop {
        if *stop.borrow() {
            return Ok(());
        }
        let safe = rpc.head().await?.saturating_sub(cfg.confirmations);
        if next > safe {
            tokio::select! {
                _ = stop.wait_for(|v| *v) => return Ok(()),
                _ = tokio::time::sleep(cfg.poll) => {}
            }
            continue;
        }
        let to = (next + chunk - 1).min(safe);
        match process(&mut rpc, &ch, &mut map, &mut upcoming, next, to).await {
            Ok((n, to_ts)) => {
                let mut ins = ch.insert::<CursorRow>("fills_cursor").await?;
                ins.write(&CursorRow {
                    id: 1,
                    block: to,
                    ts: to_ts as u32,
                })
                .await?;
                ins.end().await?;
                stored += n;
                blocks += to - next + 1;
                next = to + 1;
                if chunk < cfg.chunk {
                    chunk = (chunk * 2).min(cfg.chunk);
                }
                if last_log.elapsed() > Duration::from_secs(300) {
                    tracing::info!(
                        "fills: at block {to} ({} behind), {stored} fills in {blocks} blocks since last report",
                        safe.saturating_sub(to)
                    );
                    (stored, blocks, last_log) = (0, 0, std::time::Instant::now());
                }
            }
            Err(e) if e.downcast_ref::<RpcError>().is_some() && chunk > 1 => {
                chunk = (chunk / 2).max(1);
                tracing::warn!("fills: {e:#}; retrying with {chunk} blocks per call");
            }
            Err(e) => {
                tracing::warn!("fills: blocks {next}..{to}: {e:#}; retrying");
                tokio::select! {
                    _ = stop.wait_for(|v| *v) => return Ok(()),
                    _ = tokio::time::sleep(cfg.poll) => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_words() {
        assert_eq!(word_dec(&"0".repeat(64)).unwrap(), "0");
        assert_eq!(
            word_dec(&format!("{}2710", "0".repeat(60))).unwrap(),
            "10000"
        );
        // 2^255
        assert_eq!(
            word_dec(&format!("8{}", "0".repeat(63))).unwrap(),
            "57896044618658097711785492504343953926634992332820282019728792003956564819968"
        );
    }

    const DOWN: &str =
        "626565574035270346725601104729636198457473235244747728326572928034674835457";

    fn tokens() -> HashMap<String, Token> {
        let mut t = HashMap::new();
        t.insert(
            DOWN.to_string(),
            Token {
                coin: "btc".into(),
                slug: "btc-updown-5m-1796565900".into(),
                outcome: "down",
                round_start: 1796565900,
            },
        );
        t
    }

    /// A real ExchangeV3 log (12-06 btc 14:05 round): a resting BUY of 0.01 down shares for 0.0022 pUSD.
    fn real_log() -> Value {
        json!({
            "address": "0xe3333700ca9d93003f00f0f71f8515005f6c00aa",
            "topics": [ORDER_FILLED,
                "0xb42299593b6f0e925d534112788020572a5957965b86115aeb0b548e67a55e1e",
                "0x000000000000000000000000bc1fc906a4f56c242a720a7b9a8e2c4a92d8723f",
                "0x000000000000000000000000F6AB262D360C85F98782B84A04DB35C6E18D3579"],
            "data": "0x000000000000000000000000000000000000000000000000000000000000000001629fa0cf69ac5d816c60932ae164d16e00000000000000000000000000000100000000000000000000000000000000000000000000000000000000000008980000000000000000000000000000000000000000000000000000000000002710000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000",
            "blockNumber": "0x5e01d74",
            "blockTimestamp": "0x6b156c05",
            "transactionHash": "0xE7F6F71E",
            "logIndex": "0x35",
        })
    }

    #[test]
    fn decodes_real_log() {
        let r = decode(&real_log(), &tokens(), None).unwrap().unwrap();
        assert_eq!(r.token_id, DOWN);
        assert_eq!((r.side.as_str(), r.outcome.as_str()), ("buy", "down"));
        assert_eq!(r.maker, "0xbc1fc906a4f56c242a720a7b9a8e2c4a92d8723f");
        assert_eq!(r.taker, "0xf6ab262d360c85f98782b84a04db35c6e18d3579");
        assert_eq!(r.tx_hash, "0xe7f6f71e");
        assert_eq!((r.block_number, r.log_index), (98573684, 53));
        assert!((r.price - 0.22).abs() < 1e-9 && (r.size - 0.01).abs() < 1e-9 && r.fee == 0.0);
        assert_eq!(r.block_ts, 0x6b156c05 * 1000);
        assert_eq!(r.sec, (0x6b156c05_i64 - 1796565900) as f64);
        // not our token: skipped
        assert!(
            decode(&real_log(), &HashMap::new(), None)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn sell_and_block_ts_fallback() {
        let mut log = real_log();
        let data = log["data"].as_str().unwrap().to_string();
        // side = SELL: the order gives 0.0022 shares for 0.01 pUSD
        log["data"] = json!(format!("0x{:064x}{}", 1, &data[66..]));
        log.as_object_mut().unwrap().remove("blockTimestamp");
        assert!(decode(&log, &tokens(), None).is_err());
        let r = decode(&log, &tokens(), Some(5_000)).unwrap().unwrap();
        assert_eq!(r.side, "sell");
        assert!((r.size - 0.0022).abs() < 1e-12 && (r.price - 0.01 / 0.0022).abs() < 1e-9);
        assert_eq!(r.block_ts, 5_000);
    }
}
