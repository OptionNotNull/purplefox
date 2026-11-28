# purplefox

Records every order-book change and trade from Polymarket's 5-minute crypto Up/Down
markets (BTC, ETH, SOL, XRP) into ClickHouse, 24/7. A gRPC API serves the `purplefox`
CLI, which can query the data or mirror it into local Parquet files for replay and ML.

```
Polymarket WS ──► collector ──► batched writer ──► ClickHouse
                                                     ▲
              purplefox CLI ◄──── gRPC (zstd, token) ┘
```

## Run

```sh
cp .env.example .env            # set PURPLEFOX_CH_PASSWORD and PURPLEFOX_TOKEN
docker compose up -d --build    # ClickHouse + purplefox serve on 127.0.0.1:8000
```

Dev (server from source): `docker compose up -d clickhouse`, then
`PURPLEFOX_CH_PASSWORD=... cargo run -- serve`.

## CLI

```sh
export PURPLEFOX_HOST=localhost:8000   # or https://fox.example.com behind a TLS proxy
export PURPLEFOX_TOKEN=...

purplefox status
purplefox markets btc
purplefox trades btc --since 10m -n 50
purplefox changes eth --outcome up
purplefox book btc --at 2m --depth 10         # book rebuilt as of 2 minutes ago
purplefox ohlc sol -i 30s --since 1h
purplefox pull -o purplefox-data [--raw] [--tables trades,book_changes]
```

Times accept unix s/ms, RFC3339, or relative (`10m`, `2h`, `1d`). Add `--json` for JSON output.

`pull` writes `purplefox-data/<table>/<YYYY-MM-DD>.parquet` and only re-downloads days
whose row count changed (tracked in `manifest.json`). Read with pandas/polars/DuckDB, e.g.
`duckdb -c "select * from 'purplefox-data/book_changes/*.parquet' order by seq"`.

## Data model (ClickHouse)

| table | one row per |
|---|---|
| `markets` | coin × 5-minute round (slug, Up/Down token ids) |
| `book_snapshots` | full `book` event, levels as parallel arrays |
| `book_changes` | one `price_change` level update (`size` = new total, 0 = removed) |
| `trades` | `last_trade_price` event (`taker_side`) |
| `connections` | upstream connect / disconnect / rollover |
| `raw_events` | every websocket message as JSON (TTL `PURPLEFOX_RAW_RETAIN_DAYS`, default 7) |

- `seq` is one global counter across snapshots, changes and trades: replay = `ORDER BY seq`.
  To rebuild a book at time T, take the latest snapshot before T, then apply the changes after it.
- `ts` is Polymarket's timestamp and `recv` is when we received it. Both are ms, UTC.
- Prices are 0..1, rounded to 4 decimal places.
- Polymarket sends `best_bid=0` / `best_ask=1` when that side of the book is empty.

Migrations live in `migrations/NNNN_name.sql` and are applied on `serve` (or
`purplefox migrate`). Only add new files; never edit one that has shipped.

## Config (env)

| var | default |
|---|---|
| `PURPLEFOX_CH_URL` / `_USER` / `_PASSWORD` / `_DB` | `http://localhost:8123` / `purplefox` / – / `purplefox` |
| `PURPLEFOX_BIND` | `127.0.0.1:8000` |
| `PURPLEFOX_TOKEN` | unset = no auth (warns) |
| `PURPLEFOX_COINS` | `btc,eth,sol,xrp` |
| `PURPLEFOX_BOOK_RETAIN_DAYS` | `0` (keep forever) |
| `PURPLEFOX_RAW_RETAIN_DAYS` | `7` (`0` = don't store raw) |

## Develop

```sh
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt
```

The proto file is `proto/purplefox.proto`. It is compiled by `protox` (pure Rust), so you don't need `protoc`.
