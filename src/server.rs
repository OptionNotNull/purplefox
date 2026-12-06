//! gRPC service over ClickHouse (internal API for the purplefox CLI).
use std::pin::Pin;

use clickhouse::Client;
use tokio_stream::Stream;
use tonic::{Request, Response, Status, metadata::MetadataValue};

use crate::db::{self, Filter};
use crate::pb::{self, purplefox_server::Purplefox};
use crate::replay;
use crate::util::{now_ms, parse_time};

pub struct Svc {
    pub ch: Client,
}

const HOUR: i64 = 3_600_000;

fn internal(e: anyhow::Error) -> Status {
    tracing::error!("{e:#}");
    Status::internal(format!("{e:#}"))
}

fn time_arg(s: &Option<String>) -> Result<Option<i64>, Status> {
    s.as_deref()
        .map(parse_time)
        .transpose()
        .map_err(|e| Status::invalid_argument(e.to_string()))
}

fn filter(
    r: &pb::RangeRequest,
    span: i64,
    default_limit: u64,
    max_limit: u64,
) -> Result<Filter, Status> {
    let to = time_arg(&r.to)?.unwrap_or_else(|| now_ms() + 1);
    let from = time_arg(&r.from)?.unwrap_or(to - span);
    if let Some(o) = &r.outcome
        && o != "up"
        && o != "down"
    {
        return Err(Status::invalid_argument("outcome must be up or down"));
    }
    Ok(Filter {
        coin: r.coin.as_ref().map(|c| c.to_ascii_lowercase()),
        outcome: r.outcome.clone(),
        from,
        to,
        limit: r
            .limit
            .map_or(default_limit, |l| l.max(1) as u64)
            .min(max_limit),
    })
}

fn market_pb(m: db::MarketRow) -> pb::Market {
    pb::Market {
        condition_id: m.condition_id,
        coin: m.coin,
        slug: m.slug,
        title: m.title,
        round_start: m.round_start as i64,
        round_end: m.round_end as i64,
        up_token: m.up_token,
        down_token: m.down_token,
    }
}

fn trade_pb(t: db::TradeRow) -> pb::Trade {
    pb::Trade {
        seq: t.seq,
        coin: t.coin,
        slug: t.slug,
        outcome: t.outcome,
        side: t.taker_side,
        price: t.price,
        size: t.size,
        ts: t.ts,
    }
}

fn frame_pb(coin: &str, f: replay::Frame) -> pb::Frame {
    let b = book_pb(f.book);
    pb::Frame {
        coin: coin.to_string(),
        ts: f.ts,
        bids: b.bids,
        asks: b.asks,
    }
}

fn book_pb(b: db::Book) -> pb::Book {
    let lv = |v: Vec<(f64, f64)>| {
        v.into_iter()
            .map(|(price, size)| pb::Level { price, size })
            .collect()
    };
    pb::Book {
        bids: lv(b.bids),
        asks: lv(b.asks),
    }
}

type Res<T> = Result<Response<T>, Status>;

#[tonic::async_trait]
impl Purplefox for Svc {
    async fn status(&self, _: Request<pb::StatusRequest>) -> Res<pb::StatusReply> {
        let s = db::collector_status(&self.ch).await.map_err(internal)?;
        let counts = db::counts(&self.ch).await.map_err(internal)?;
        let conns = db::connections(&self.ch, 10).await.map_err(internal)?;
        Ok(Response::new(pb::StatusReply {
            upstream: s.upstream,
            round_start: s.round_start,
            markets: s.markets,
            last_event: s.last_event,
            schema_version: db::schema_version(&self.ch).await.map_err(internal)?,
            db_bytes: counts.bytes,
            n_markets: counts.markets,
            n_snapshots: counts.snapshots,
            n_book_changes: counts.book_changes,
            n_trades: counts.trades,
            n_raw_events: counts.raw_events,
            recent_connections: conns
                .into_iter()
                .map(|c| pb::ConnEvent {
                    ts: c.ts,
                    state: c.state,
                    detail: c.detail,
                })
                .collect(),
            server_time: now_ms(),
        }))
    }

    async fn markets(&self, r: Request<pb::RangeRequest>) -> Res<pb::MarketsReply> {
        let f = filter(r.get_ref(), 24 * HOUR, 50, 10_000)?;
        let rows = db::markets(&self.ch, &f).await.map_err(internal)?;
        Ok(Response::new(pb::MarketsReply {
            markets: rows.into_iter().map(market_pb).collect(),
        }))
    }

    async fn trades(&self, r: Request<pb::RangeRequest>) -> Res<pb::TradesReply> {
        let f = filter(r.get_ref(), HOUR, 100, 100_000)?;
        let rows = db::trades(&self.ch, &f).await.map_err(internal)?;
        Ok(Response::new(pb::TradesReply {
            trades: rows
                .into_iter()
                .map(|t| pb::Trade {
                    seq: t.seq,
                    coin: t.coin,
                    slug: t.slug,
                    outcome: t.outcome,
                    side: t.taker_side,
                    price: t.price,
                    size: t.size,
                    ts: t.ts,
                })
                .collect(),
        }))
    }

    async fn changes(&self, r: Request<pb::RangeRequest>) -> Res<pb::ChangesReply> {
        let f = filter(r.get_ref(), HOUR, 100, 100_000)?;
        let rows = db::changes(&self.ch, &f).await.map_err(internal)?;
        Ok(Response::new(pb::ChangesReply {
            changes: rows
                .into_iter()
                .map(|c| pb::Change {
                    seq: c.seq,
                    coin: c.coin,
                    slug: c.slug,
                    outcome: c.outcome,
                    side: c.side,
                    price: c.price,
                    size: c.size,
                    best_bid: c.best_bid,
                    best_ask: c.best_ask,
                    ts: c.recv,
                })
                .collect(),
        }))
    }

    async fn book(&self, r: Request<pb::BookRequest>) -> Res<pb::BookReply> {
        let r = r.into_inner();
        let at = time_arg(&r.at)?.unwrap_or_else(now_ms);
        let depth = if r.depth == 0 { 10 } else { r.depth.min(500) } as usize;
        let coin = r.coin.to_ascii_lowercase();
        match db::book(&self.ch, &coin, at, depth)
            .await
            .map_err(internal)?
        {
            None => Err(Status::not_found(format!("no {coin} market at that time"))),
            Some((m, up, down)) => Ok(Response::new(pb::BookReply {
                market: Some(market_pb(m)),
                at,
                up: Some(book_pb(up)),
                down: Some(book_pb(down)),
            })),
        }
    }

    async fn ohlc(&self, r: Request<pb::OhlcRequest>) -> Res<pb::OhlcReply> {
        let r = r.into_inner();
        let range = r.range.unwrap_or_default();
        if range.coin.is_none() {
            return Err(Status::invalid_argument("coin is required"));
        }
        let mut f = filter(&range, HOUR, 0, 0)?;
        f.outcome.get_or_insert_with(|| "up".into());
        let iv = if r.interval.is_empty() {
            "1m"
        } else {
            &r.interval
        };
        let secs = humantime::parse_duration(iv)
            .map_err(|e| Status::invalid_argument(format!("interval: {e}")))?
            .as_secs();
        if secs == 0 {
            return Err(Status::invalid_argument("interval must be >= 1s"));
        }
        let rows = db::ohlc(&self.ch, &f, secs).await.map_err(internal)?;
        Ok(Response::new(pb::OhlcReply {
            candles: rows
                .into_iter()
                .map(|c| pb::Candle {
                    slug: c.slug,
                    ts: c.ts,
                    open: c.open,
                    high: c.high,
                    low: c.low,
                    close: c.close,
                    volume: c.volume,
                    trades: c.trades,
                })
                .collect(),
        }))
    }

    async fn stats(&self, r: Request<pb::StatsRequest>) -> Res<pb::StatsReply> {
        let r = r.into_inner();
        let f = filter(&r.range.unwrap_or_default(), HOUR, 200, 5000)?;
        let min_gap = if r.min_gap_secs == 0 {
            5
        } else {
            r.min_gap_secs as i64
        };
        let s = db::stats(&self.ch, &f, min_gap).await.map_err(internal)?;
        Ok(Response::new(pb::StatsReply {
            from: f.from,
            to: f.to,
            tables: s
                .tables
                .into_iter()
                .map(|t| pb::TableSize {
                    table: t.table,
                    rows: t.rows,
                    compressed_bytes: t.compressed,
                    uncompressed_bytes: t.uncompressed,
                })
                .collect(),
            coins: s
                .coins
                .into_iter()
                .map(|c| pb::CoinStats {
                    coin: c.coin,
                    changes: c.changes,
                    snapshots: c.snapshots,
                    trades: c.trades,
                    volume: c.volume,
                })
                .collect(),
            changes_per_sec_1m: s.rate_1m,
            changes_per_sec_avg: s.rate_avg,
            changes_peak_per_sec: s.peak_per_sec,
            gaps: s
                .gaps
                .into_iter()
                .map(|g| pb::Gap {
                    from: g.from,
                    to: g.to,
                })
                .collect(),
            rounds: s
                .rounds
                .into_iter()
                .map(|r| pb::RoundStats {
                    slug: r.slug,
                    coin: r.coin,
                    round_start: r.round_start as i64,
                    trades: r.trades,
                    volume: r.volume,
                    up_open: r.up_open,
                    up_close: r.up_close,
                    changes: r.changes,
                })
                .collect(),
        }))
    }

    async fn export_days(&self, r: Request<pb::ExportDaysRequest>) -> Res<pb::ExportDaysReply> {
        let r = r.into_inner();
        let t = r.table;
        if db::day_col(&t).is_none() {
            return Err(Status::not_found(format!("unknown table {t}")));
        }
        let days = db::export_days(&self.ch, &t, r.hourly, r.since)
            .await
            .map_err(internal)?;
        Ok(Response::new(pb::ExportDaysReply {
            days: days
                .into_iter()
                .map(|d| pb::DayCount {
                    day: d.day,
                    rows: d.rows,
                    hour: d.hour.map(u32::from),
                })
                .collect(),
        }))
    }

    type ExportDayStream = Pin<Box<dyn Stream<Item = Result<pb::ExportChunk, Status>> + Send>>;

    async fn export_day(&self, r: Request<pb::ExportDayRequest>) -> Res<Self::ExportDayStream> {
        let r = r.into_inner();
        let mut cur = db::export_day(&self.ch, &r.table, &r.day, r.hour)
            .map_err(|e| Status::invalid_argument(format!("{e:#}")))?;
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        tokio::spawn(async move {
            loop {
                let item = match cur.next().await {
                    Ok(Some(b)) => Ok(pb::ExportChunk { data: b.to_vec() }),
                    Ok(None) => return,
                    Err(e) => Err(Status::internal(e.to_string())),
                };
                let stop = item.is_err();
                if tx.send(item).await.is_err() || stop {
                    return;
                }
            }
        });
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        )))
    }

    async fn rounds(&self, r: Request<pb::RoundsRequest>) -> Res<pb::RoundsReply> {
        let r = r.into_inner();
        let range = pb::RangeRequest {
            from: r.from,
            to: r.to,
            ..Default::default()
        };
        let f = filter(&range, 24 * HOUR, 0, 0)?;
        let limit = r.limit.map_or(100, |l| l.clamp(1, 2000)) as u64;
        let coin = r.coin.map(|c| c.to_ascii_lowercase());
        let rows = replay::rounds(&self.ch, f.from, f.to, coin.as_deref(), limit)
            .await
            .map_err(internal)?;
        let now = now_ms();
        let mut rounds: Vec<pb::Round> = Vec::new();
        for row in rows {
            let start = row.round_start as i64;
            if rounds.last().is_none_or(|x| x.round_start != start) {
                rounds.push(pb::Round {
                    round_start: start,
                    round_end: row.round_end as i64,
                    ended: row.round_end as i64 * 1000 + replay::POST_MS < now,
                    coins: vec![],
                });
            }
            rounds.last_mut().unwrap().coins.push(pb::RoundCoin {
                result: replay::result_of(row.up_close).map(String::from),
                coin: row.coin,
                slug: row.slug,
                up_open: row.up_open,
                up_close: row.up_close,
                volume: row.volume,
                trades: row.trades,
            });
        }
        Ok(Response::new(pb::RoundsReply { rounds }))
    }

    type ReplayStream = Pin<Box<dyn Stream<Item = Result<pb::ReplayChunk, Status>> + Send>>;

    async fn replay(&self, r: Request<pb::ReplayRequest>) -> Res<Self::ReplayStream> {
        let r = r.into_inner();
        let step = if r.step_ms == 0 {
            100
        } else {
            r.step_ms as i64
        };
        let depth = if r.depth == 0 { 12 } else { r.depth as usize };
        let chunk = if r.chunk_ms == 0 {
            2000
        } else {
            r.chunk_ms as i64
        };
        if step < 20 {
            return Err(Status::invalid_argument("step_ms must be >= 20"));
        }
        if depth > 50 {
            return Err(Status::invalid_argument("depth must be <= 50"));
        }
        if !(step..=60_000).contains(&chunk) {
            return Err(Status::invalid_argument(
                "chunk_ms must be in step_ms..=60000",
            ));
        }
        let coins: Vec<String> = r.coins.iter().map(|c| c.to_ascii_lowercase()).collect();
        let markets = replay::round_markets(&self.ch, r.round_start, &coins)
            .await
            .map_err(|e| Status::invalid_argument(format!("{e:#}")))?;
        if markets.is_empty() {
            return Err(Status::not_found(format!(
                "no recorded markets for round {}",
                r.round_start
            )));
        }
        let start = r.round_start * 1000;
        let end = start + crate::util::round_secs() as i64 * 1000;
        let to = r.to_ms.unwrap_or(end).min(end + replay::POST_MS);
        let from = r.from_ms.unwrap_or(start);
        if from < start - replay::PRE_MS || from >= to {
            return Err(Status::invalid_argument(
                "from_ms must be in round_start - 60s .. to_ms",
            ));
        }
        let ch = self.ch.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tokio::spawn(async move {
            let run = async {
                // Open every coin's query at once: each sorts its rows before the first one arrives.
                let mut coins = futures_util::future::try_join_all(
                    markets
                        .iter()
                        .map(|m| replay::CoinReplay::open(&ch, m, from, to, step, depth)),
                )
                .await?;
                let slugs: Vec<String> = markets.iter().map(|m| m.slug.clone()).collect();
                let mut trades = replay::Trades::open(&ch, &slugs, from, to)?;
                let mut t0 = from;
                while t0 < to {
                    let t1 = (t0 + chunk).min(to);
                    let mut frames = Vec::new();
                    for c in &mut coins {
                        for f in c.advance(t1).await? {
                            frames.push(frame_pb(&c.coin, f));
                        }
                    }
                    frames.sort_by(|a, b| (a.ts, &a.coin).cmp(&(b.ts, &b.coin)));
                    let trades = trades
                        .advance(t1)
                        .await?
                        .into_iter()
                        .map(trade_pb)
                        .collect();
                    let msg = pb::ReplayChunk {
                        from: t0,
                        to: t1,
                        frames,
                        trades,
                    };
                    if tx.send(Ok(msg)).await.is_err() {
                        return Ok(()); // client went away
                    }
                    t0 = t1;
                }
                anyhow::Ok(())
            };
            if let Err(e) = run.await {
                tracing::error!("replay: {e:#}");
                let _ = tx.send(Err(Status::internal(format!("{e:#}")))).await;
            }
        });
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        )))
    }
}

/// Bearer-token check. If no token is configured, everything is allowed.
pub fn auth(token: Option<String>) -> impl Fn(Request<()>) -> Result<Request<()>, Status> + Clone {
    let expected: Option<MetadataValue<_>> =
        token.map(|t| format!("Bearer {t}").parse().expect("token is ascii"));
    move |req: Request<()>| match &expected {
        None => Ok(req),
        Some(want) if req.metadata().get("authorization") == Some(want) => Ok(req),
        Some(_) => Err(Status::unauthenticated("missing or bad token")),
    }
}
