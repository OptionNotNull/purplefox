//! Gamma API lookup of the 5-minute Up/Down markets for a round.
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use serde::Deserialize;

use crate::util::{now_secs, round_secs, tf};

const UA: &str = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0 Safari/537.36";

#[derive(Debug, Clone)]
pub struct MarketInfo {
    pub coin: String,
    pub slug: String,
    pub title: String,
    pub condition_id: String,
    pub round_start: u64,
    pub up_token: String,
    pub down_token: String,
}

#[derive(Deserialize)]
struct Event {
    title: String,
    markets: Vec<GMarket>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GMarket {
    clob_token_ids: String,
    outcomes: String,
    #[serde(default)]
    condition_id: String,
}

pub fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .user_agent(UA)
        .timeout(Duration::from_secs(10))
        .build()
        .expect("http client")
}

pub fn slug(coin: &str, start: u64) -> String {
    format!("{coin}-updown-{}-{start}", tf())
}

pub async fn lookup_one(http: &reqwest::Client, coin: &str, start: u64) -> Result<MarketInfo> {
    let slug = slug(coin, start);
    let url = format!("https://gamma-api.polymarket.com/events?slug={slug}");
    let events: Vec<Event> = http
        .get(&url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let ev = events
        .into_iter()
        .next()
        .ok_or_else(|| anyhow!("no event for {slug}"))?;
    let gm = ev.markets.first().context("event has no markets")?;
    let ids: Vec<String> = serde_json::from_str(&gm.clob_token_ids)?;
    let outcomes: Vec<String> = serde_json::from_str(&gm.outcomes)?;
    let (mut up, mut down) = (String::new(), String::new());
    for (id, o) in ids.into_iter().zip(outcomes) {
        match o.to_ascii_lowercase().as_str() {
            "up" => up = id,
            "down" => down = id,
            other => return Err(anyhow!("unexpected outcome {other}")),
        }
    }
    if up.is_empty() || down.is_empty() {
        return Err(anyhow!("missing token ids for {slug}"));
    }
    Ok(MarketInfo {
        coin: coin.to_string(),
        slug,
        title: ev.title,
        condition_id: gm.condition_id.clone(),
        round_start: start,
        up_token: up,
        down_token: down,
    })
}

/// Look up all coins for the round starting at `start`, retrying with backoff
/// (the market may not exist yet right at the boundary). Coins that still fail
/// when the round ends are skipped; errors only if none were found.
pub async fn lookup_round(
    http: &reqwest::Client,
    coins: &[String],
    start: u64,
) -> Result<Vec<MarketInfo>> {
    let mut delay = Duration::from_millis(500);
    loop {
        let results =
            futures_util::future::join_all(coins.iter().map(|c| lookup_one(http, c, start))).await;
        let mut out = Vec::new();
        let mut err = None;
        for r in results {
            match r {
                Ok(m) => out.push(m),
                Err(e) => err = Some(e),
            }
        }
        let Some(e) = err else { return Ok(out) };
        // Give up on missing coins after 60s into the round; keep what we have.
        if now_secs() >= start + 60 && !out.is_empty() {
            tracing::warn!("round {start}: continuing with {} coins: {e:#}", out.len());
            return Ok(out);
        }
        if now_secs() >= start + round_secs() {
            return Err(e.context("round ended before lookup succeeded"));
        }
        tracing::warn!("lookup round {start} failed: {e:#}; retry in {delay:?}");
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(10));
    }
}
