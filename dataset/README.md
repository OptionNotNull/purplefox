---
pretty_name: Polymarket 5m Up/Down order books and trades
tags:
  - finance
  - polymarket
  - prediction-markets
  - order-book
  - time-series
size_categories:
  - 100M<n<1B
configs:
  - config_name: book_changes
    data_files: "data/book_changes/*/*.parquet"
  - config_name: book_snapshots
    data_files: "data/book_snapshots/*/*.parquet"
  - config_name: trades
    data_files: "data/trades/*/*.parquet"
    default: true
  - config_name: markets
    data_files: "data/markets/*/*.parquet"
  - config_name: connections
    data_files: "data/connections/*/*.parquet"
---

# Polymarket 5m Up/Down: order books and trades

Tick-level order book and trade data for Polymarket's 5-minute "Up or Down" crypto markets (BTC, ETH, SOL, XRP),
recorded continuously from Polymarket's public market websocket by
[purplefox](https://github.com/OptionNotNull/purplefox). A new UTC day is added every night, around 00:30 UTC.

Each round is one market: will the coin's price be higher at the end of the 5 minutes than at the start? Each market
has two tokens, `up` and `down`, priced 0..1. Recording starts about 60 s before the round opens and stops about 15 s
after it ends.

## Layout

```
data/<table>/<YYYY-MM-DD>/<HH>.parquet      UTC
```

For `book_changes`, `book_snapshots` and `trades`, a file holds **every row of the rounds that start in that hour**,
including the pre-open minute and the seconds after close. Rounds are never split across files, so a file may hold rows
whose time falls in the next hour (or the next day for the 23:55 round). `markets` is bucketed by `round_start`,
`connections` by `ts`.

```python
from datasets import load_dataset
trades = load_dataset("estradax/polymarket-5m-updown", "trades", split="train")
```

or, for one day with any Parquet reader:

```python
import polars as pl
df = pl.read_parquet("hf://datasets/estradax/polymarket-5m-updown/data/book_changes/2026-12-02/*.parquet")
```

## Read this before using the data

- **Replay order is `seq`**, a global counter shared by `book_snapshots`, `book_changes` and `trades`. Files are stored
  in primary-key order, not `seq` order: concatenate the three tables for a round and sort by `seq` to replay it.
- **`best_bid = 0` / `best_ask = 1` mean that side of the book is empty**, not a real price (Polymarket's convention).
- In `book_changes`, `size` is the **new total size at that price level**; `size = 0` removes the level.
- `ts` is Polymarket's event time, `recv` is when the collector received it. Both are UTC with millisecond precision.
- Prices are probabilities in 0..1. Sizes are in shares; `price * size` is in USDC.
- `hash` in `book_changes` is empty (dropped to save space). `book_snapshots.hash` is Polymarket's book hash.
- Gaps: `connections` logs every websocket connect/close/error, so collection gaps can be found there.

## Tables

### `markets`: one row per round
| column | type | |
|---|---|---|
| coin | string | `btc`, `eth`, `sol`, `xrp` |
| slug | string | market id, e.g. `btc-updown-5m-1796315400` (the number is the round start, unix seconds) |
| title | string | market title |
| condition_id | string | Polymarket condition id |
| round_start, round_end | datetime (s, UTC) | the 5-minute window |
| up_token, down_token | string | CLOB token ids of the two outcomes |
| inserted | datetime (ms, UTC) | when the collector recorded the market |

### `book_snapshots`: full book, sent on subscribe and when Polymarket resends it
| column | type | |
|---|---|---|
| seq | uint64 | global replay order |
| coin, slug | string | see `markets` |
| outcome | string | `up` or `down` |
| ts, recv | datetime (ms, UTC) | event time / receive time |
| hash | string | Polymarket book hash |
| bid_price, bid_size, ask_price, ask_size | list of float64 | levels, parallel arrays |

### `book_changes`: one row per changed price level
| column | type | |
|---|---|---|
| seq | uint64 | global replay order |
| coin, slug | string | |
| outcome | string | `up` or `down` |
| side | string | `bid` or `ask` |
| price | float64 | level price |
| size | float64 | new size at that level (0 = removed) |
| best_bid, best_ask | float64, nullable | top of book after the change (0 / 1 = empty side) |
| hash | string | empty |
| ts, recv | datetime (ms, UTC) | |

### `trades`: last-trade-price events
| column | type | |
|---|---|---|
| seq | uint64 | global replay order |
| coin, slug | string | |
| outcome | string | `up` or `down` |
| taker_side | string | `buy` or `sell` |
| price, size | float64 | |
| fee_rate_bps | int64, nullable | |
| ts, recv | datetime (ms, UTC) | |

### `connections`: collector websocket log
| column | type | |
|---|---|---|
| ts | datetime (ms, UTC) | |
| state | string | `connected`, `closed`, `down`, ... |
| detail | string | round and error message, if any |

## Caveats

This is a raw recording of a public feed. It is provided as is, with no guarantee of completeness or accuracy. The
data comes from Polymarket; check [Polymarket's terms](https://polymarket.com/tos) before redistributing it further.
