//! gRPC service over ClickHouse (internal API for the purplefox CLI).
use std::pin::Pin;

use clickhouse::Client;
use tokio_stream::Stream;
use tonic::{Request, Response, Status, metadata::MetadataValue};

use crate::db::{self, Filter};
use crate::pb::{self, purplefox_server::Purplefox};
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
        let t = r.into_inner().table;
        if db::day_col(&t).is_none() {
            return Err(Status::not_found(format!("unknown table {t}")));
        }
        let days = db::export_days(&self.ch, &t).await.map_err(internal)?;
        Ok(Response::new(pb::ExportDaysReply {
            days: days
                .into_iter()
                .map(|d| pb::DayCount {
                    day: d.day,
                    rows: d.rows,
                })
                .collect(),
        }))
    }

    type ExportDayStream = Pin<Box<dyn Stream<Item = Result<pb::ExportChunk, Status>> + Send>>;

    async fn export_day(&self, r: Request<pb::ExportDayRequest>) -> Res<Self::ExportDayStream> {
        let r = r.into_inner();
        let mut cur = db::export_day(&self.ch, &r.table, &r.day)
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
