//! Upstream Polymarket CLOB market websocket -> parsed events for the DB writer.
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Result, anyhow};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::lookup::{self, MarketInfo};
use crate::util::{ROUND_SECS, now_ms, now_secs, num, round_start, round4};

/// Open the next round's connection this many seconds before it starts.
const LEAD_SECS: u64 = 60;
/// Keep a round's connection this many seconds after it ends (late trades, settlement).
const TAIL_SECS: u64 = 15;

const WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";

/// Everything the writer persists.
#[derive(Debug)]
pub enum Ev {
    Round(Vec<MarketInfo>),
    Conn {
        state: &'static str,
        detail: String,
    },
    Raw {
        recv_ms: i64,
        event_type: String,
        json: String,
    },
    Book(BookEv),
    Change(ChangeEv),
    Trade(TradeEv),
}

#[derive(Debug)]
pub struct BookEv {
    pub asset_id: String,
    pub ts_ms: i64,
    pub recv_ms: i64,
    pub hash: Option<String>,
    /// (price, size)
    pub bids: Vec<(f64, f64)>,
    pub asks: Vec<(f64, f64)>,
}

#[derive(Debug)]
pub struct ChangeEv {
    pub asset_id: String,
    pub ts_ms: i64,
    pub recv_ms: i64,
    pub side: &'static str, // "bid" | "ask"
    pub price: f64,
    pub size: f64,
    pub best_bid: Option<f64>,
    pub best_ask: Option<f64>,
    pub hash: Option<String>,
}

#[derive(Debug)]
pub struct TradeEv {
    pub asset_id: String,
    pub ts_ms: i64,
    pub recv_ms: i64,
    pub side: &'static str, // taker side: "buy" | "sell"
    pub price: f64,
    pub size: f64,
    pub fee_rate_bps: Option<i64>,
}

// ---- raw upstream shapes ----

#[derive(Deserialize)]
struct RawLevel {
    price: String,
    size: String,
}

#[derive(Deserialize)]
struct RawBook {
    asset_id: String,
    #[serde(default, alias = "buys")]
    bids: Vec<RawLevel>,
    #[serde(default, alias = "sells")]
    asks: Vec<RawLevel>,
    #[serde(default)]
    timestamp: Option<String>,
    #[serde(default)]
    hash: Option<String>,
}

#[derive(Deserialize)]
struct RawChange {
    asset_id: String,
    price: String,
    size: String,
    side: String,
    #[serde(default)]
    hash: Option<String>,
    #[serde(default)]
    best_bid: Option<String>,
    #[serde(default)]
    best_ask: Option<String>,
}

#[derive(Deserialize)]
struct RawChanges {
    price_changes: Vec<RawChange>,
    #[serde(default)]
    timestamp: Option<String>,
}

#[derive(Deserialize)]
struct RawTrade {
    asset_id: String,
    price: String,
    size: String,
    #[serde(default)]
    side: String,
    #[serde(default)]
    timestamp: Option<String>,
    #[serde(default)]
    fee_rate_bps: Option<String>,
}

fn ts(s: &Option<String>, recv: i64) -> i64 {
    s.as_deref()
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(recv)
}

fn levels(v: &[RawLevel]) -> Vec<(f64, f64)> {
    v.iter()
        .map(|l| (round4(num(&l.price)), num(&l.size)))
        .collect()
}

fn opt_price(s: &Option<String>) -> Option<f64> {
    s.as_deref()
        .filter(|s| !s.is_empty())
        .map(|s| round4(num(s)))
}

/// Parse one upstream event object into zero or more structured events.
pub fn parse_event(ev: &Value, recv_ms: i64) -> Vec<Ev> {
    let et = ev.get("event_type").and_then(Value::as_str).unwrap_or("");
    let v = ev.clone();
    match et {
        "book" => serde_json::from_value::<RawBook>(v)
            .map(|b| {
                vec![Ev::Book(BookEv {
                    ts_ms: ts(&b.timestamp, recv_ms),
                    recv_ms,
                    bids: levels(&b.bids),
                    asks: levels(&b.asks),
                    hash: b.hash,
                    asset_id: b.asset_id,
                })]
            })
            .unwrap_or_default(),
        "price_change" => serde_json::from_value::<RawChanges>(v)
            .map(|pc| {
                let t = ts(&pc.timestamp, recv_ms);
                pc.price_changes
                    .into_iter()
                    .map(|c| {
                        Ev::Change(ChangeEv {
                            ts_ms: t,
                            recv_ms,
                            side: if c.side.eq_ignore_ascii_case("BUY") {
                                "bid"
                            } else {
                                "ask"
                            },
                            price: round4(num(&c.price)),
                            size: num(&c.size),
                            best_bid: opt_price(&c.best_bid),
                            best_ask: opt_price(&c.best_ask),
                            hash: c.hash,
                            asset_id: c.asset_id,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default(),
        "last_trade_price" => serde_json::from_value::<RawTrade>(v)
            .map(|t| {
                vec![Ev::Trade(TradeEv {
                    ts_ms: ts(&t.timestamp, recv_ms),
                    recv_ms,
                    side: if t.side.eq_ignore_ascii_case("SELL") {
                        "sell"
                    } else {
                        "buy"
                    },
                    price: round4(num(&t.price)),
                    size: num(&t.size),
                    fee_rate_bps: t.fee_rate_bps.as_deref().and_then(|s| s.parse().ok()),
                    asset_id: t.asset_id,
                })]
            })
            .unwrap_or_default(),
        _ => vec![],
    }
}

#[derive(Clone)]
struct Ctx {
    tx: mpsc::Sender<Ev>,
    raw: bool,
    /// Touched once the first session is connected (container readiness probe).
    ready_file: Option<PathBuf>,
    ready: Arc<AtomicBool>,
}

impl Ctx {
    async fn send(&self, ev: Ev) {
        // Writer gone means shutdown; nothing useful to do.
        let _ = self.tx.send(ev).await;
    }

    async fn conn(&self, state: &'static str, detail: String) {
        self.send(Ev::Conn { state, detail }).await;
    }

    fn mark_ready(&self) {
        if !self.ready.swap(true, Ordering::Relaxed)
            && let Some(f) = &self.ready_file
            && let Err(e) = std::fs::write(f, b"ready")
        {
            tracing::warn!("write {}: {e}", f.display());
        }
    }

    async fn handle_text(&self, t: &str) {
        let recv = now_ms();
        let Ok(v) = serde_json::from_str::<Value>(t) else {
            tracing::debug!("non-json upstream msg: {}", &t[..t.len().min(200)]);
            return;
        };
        let items = match v {
            Value::Array(a) => a,
            o @ Value::Object(_) => vec![o],
            _ => return,
        };
        for item in items {
            if self.raw {
                let et = item
                    .get("event_type")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
                    .to_string();
                self.send(Ev::Raw {
                    recv_ms: recv,
                    event_type: et,
                    json: item.to_string(),
                })
                .await;
            }
            for e in parse_event(&item, recv) {
                self.send(e).await;
            }
        }
    }
}

/// One websocket connection for one round's tokens, until `deadline` (unix secs) or error.
async fn session(ctx: &Ctx, round: u64, tokens: &[String], deadline: u64) -> Result<()> {
    let (ws, _) = connect_async(WS_URL).await?;
    let (mut tx, mut rx) = ws.split();
    let sub = serde_json::json!({ "assets_ids": tokens, "type": "market" });
    tx.send(Message::Text(sub.to_string().into())).await?;
    ctx.conn("connected", format!("round {round}")).await;
    ctx.mark_ready();
    tracing::info!("round {round}: connected, {} tokens", tokens.len());

    let mut ping = tokio::time::interval(Duration::from_secs(10));
    ping.tick().await;
    let end = tokio::time::sleep(Duration::from_secs(deadline.saturating_sub(now_secs())));
    tokio::pin!(end);
    loop {
        tokio::select! {
            _ = &mut end => return Ok(()),
            _ = ping.tick() => tx.send(Message::Text("PING".into())).await?,
            msg = tokio::time::timeout(Duration::from_secs(30), rx.next()) => {
                match msg.map_err(|_| anyhow!("upstream idle timeout"))? {
                    None => return Err(anyhow!("upstream closed")),
                    Some(Err(e)) => return Err(e.into()),
                    Some(Ok(Message::Text(t))) if t.as_str() != "PONG" => ctx.handle_text(&t).await,
                    Some(Ok(Message::Close(_))) => return Err(anyhow!("upstream sent close")),
                    Some(Ok(_)) => {}
                }
            }
        }
    }
}

/// Keep one round's connection up (reconnecting on errors) from now until round end + TAIL_SECS.
async fn round_task(ctx: Ctx, round: u64, tokens: Vec<String>) {
    let deadline = round + ROUND_SECS + TAIL_SECS;
    let mut backoff = Duration::from_secs(1);
    while now_secs() < deadline {
        match session(&ctx, round, &tokens, deadline).await {
            Ok(()) => break,
            Err(e) => {
                tracing::warn!("round {round}: upstream error: {e:#}; reconnecting in {backoff:?}");
                ctx.conn("down", format!("round {round}: {e:#}")).await;
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(10));
            }
        }
    }
    ctx.conn("closed", format!("round {round}")).await;
    tracing::info!("round {round}: closed");
}

/// Collector: each round gets its own connection, opened LEAD_SECS before the round starts
/// and closed TAIL_SECS after it ends, so consecutive rounds overlap and there is no gap.
/// Dropping/aborting this future stops every round connection.
pub async fn run(coins: Vec<String>, raw: bool, tx: mpsc::Sender<Ev>, ready_file: Option<PathBuf>) {
    let ctx = Ctx {
        tx,
        raw,
        ready_file,
        ready: Arc::new(AtomicBool::new(false)),
    };
    ctx.conn("startup", env!("CARGO_PKG_VERSION").into()).await;
    let http = lookup::client();
    let mut tasks = tokio::task::JoinSet::new();
    let mut next = round_start(now_secs());
    loop {
        // Don't spawn rounds that are already over (e.g. after a long lookup outage).
        if next + ROUND_SECS <= now_secs() {
            next = round_start(now_secs());
        }
        match lookup::lookup_round(&http, &coins, next).await {
            Ok(markets) => {
                tracing::info!(
                    "round {next}: {}",
                    markets
                        .iter()
                        .map(|m| m.slug.as_str())
                        .collect::<Vec<_>>()
                        .join(" ")
                );
                let tokens = markets
                    .iter()
                    .flat_map(|m| [m.up_token.clone(), m.down_token.clone()])
                    .collect();
                ctx.send(Ev::Round(markets)).await;
                tasks.spawn(round_task(ctx.clone(), next, tokens));
            }
            Err(e) => {
                tracing::error!("round {next}: lookup failed, skipping: {e:#}");
                ctx.conn("down", format!("round {next}: lookup: {e:#}"))
                    .await;
            }
        }
        while tasks.try_join_next().is_some() {}
        next += ROUND_SECS;
        let wake = next.saturating_sub(LEAD_SECS);
        tokio::time::sleep(Duration::from_secs(wake.saturating_sub(now_secs()))).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_book_change_trade() {
        let b = json!({"event_type":"book","asset_id":"A","timestamp":"1000","hash":"h",
            "bids":[{"price":"0.48","size":"10"}],"asks":[{"price":"0.52","size":"5"}]});
        match &parse_event(&b, 9)[..] {
            [Ev::Book(b)] => {
                assert_eq!(b.ts_ms, 1000);
                assert_eq!(b.bids, vec![(0.48, 10.0)]);
                assert_eq!(b.asks, vec![(0.52, 5.0)]);
            }
            o => panic!("{o:?}"),
        }
        let c = json!({"event_type":"price_change","timestamp":"2000","price_changes":[
            {"asset_id":"A","price":"0.5","size":"0","side":"BUY","best_bid":"0.48","best_ask":"0.52"},
            {"asset_id":"B","price":"0.5","size":"3","side":"SELL"}]});
        let evs = parse_event(&c, 9);
        assert_eq!(evs.len(), 2);
        let Ev::Change(c0) = &evs[0] else { panic!() };
        assert_eq!(
            (c0.side, c0.price, c0.size, c0.best_bid),
            ("bid", 0.5, 0.0, Some(0.48))
        );
        let t = json!({"event_type":"last_trade_price","asset_id":"A","price":"0.51",
            "size":"7","side":"SELL","timestamp":"3000","fee_rate_bps":"0"});
        let Ev::Trade(t) = &parse_event(&t, 9)[0] else {
            panic!()
        };
        assert_eq!(
            (t.side, t.price, t.size, t.ts_ms),
            ("sell", 0.51, 7.0, 3000)
        );
        assert!(parse_event(&json!({"event_type":"tick_size_change"}), 9).is_empty());
    }
}
