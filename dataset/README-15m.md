---
pretty_name: Polymarket 15m Up/Down order books, trades and on-chain fills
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
  - config_name: fills
    data_files: "data/fills/*/*.parquet"
---

# Polymarket 15m Up/Down: order books, trades and on-chain fills

Companion of [polymarket-5m-updown](https://huggingface.co/datasets/estradax/polymarket-5m-updown), with the same
layout and columns, for the 15-minute rounds. Tick-level order book and trade data for Polymarket's 15-minute
"Up or Down" crypto markets (BTC, ETH, SOL, XRP),
recorded continuously from Polymarket's public market websocket by
[purplefox](https://github.com/OptionNotNull/purplefox). A new UTC day is added every night, around 01:30 UTC.

Each round is one market: will the coin's price be higher at the end of the 15 minutes than at the start? Each market
has two tokens, `up` and `down`, priced 0..1. Recording starts about 60 s before the round opens and stops about 15 s
after it ends.

## Layout

```
data/<table>/<YYYY-MM-DD>/<HH>.parquet      UTC
```

For `book_changes`, `book_snapshots`, `trades` and `fills`, a file holds **every row of the rounds that start in that hour**,
including the pre-open minute and the seconds after close. Rounds are never split across files, so a file may hold rows
whose time falls in the next hour (or the next day for the 23:45 round). `markets` is bucketed by `round_start`,
`connections` by `ts`.

```python
from datasets import load_dataset
trades = load_dataset("estradax/polymarket-15m-updown", "trades", split="train")
```

or, for one day with any Parquet reader:

```python
import polars as pl
df = pl.read_parquet("hf://datasets/estradax/polymarket-15m-updown/data/book_changes/2026-12-08/*.parquet")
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
| slug | string | market id, e.g. `btc-updown-15m-1796315400` (the number is the round start, unix seconds) |
| title | string | market title |
| condition_id | string | Polymarket condition id |
| round_start, round_end | datetime (s, UTC) | the 15-minute window |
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

### `fills`: on-chain trades (Polygon `OrderFilled` logs)
One row per `OrderFilled` event emitted by Polymarket's exchange for a token of a recorded round: who traded, as
maker or taker, at what price. Read from Polygon itself, so unlike `trades` it covers the whole life of the market,
including the ~24 h before the round when the market already accepts orders (`sec` down to about -86400).

| column | type | |
|---|---|---|
| block_number | uint64 | Polygon block |
| block_ts | datetime (ms, UTC) | block time (second precision) |
| tx_hash, log_index | string, uint32 | the log's identity (unique) |
| exchange | string | contract that emitted the log (see below) |
| order_hash | string | the filled order |
| maker | string | owner of that order (a Polymarket proxy / deposit wallet, not an EOA) |
| taker | string | counterparty as emitted; equals `exchange` on the taker order's own row (see below) |
| side | string | `buy` or `sell`, for the order in `order_hash` |
| token_id | string | outcome token traded (decimal) |
| maker_amount, taker_amount | float64 | amounts the order gave / got, in units (raw / 1e6) |
| fee | float64 | fee charged on this fill, in collateral units |
| coin, slug, outcome | string | the round and `up` / `down`, as in `markets` |
| price | float64 | collateral per share: `maker_amount / taker_amount` for a buy, `taker_amount / maker_amount` for a sell |
| size | float64 | shares: `taker_amount` for a buy, `maker_amount` for a sell |
| sec | float64 | `block_ts` minus round start, in seconds |

Files are sorted by (`block_number`, `log_index`) and bucketed by the round's start hour like the other market tables.

- **Source.** Event `OrderFilled(bytes32 indexed orderHash, address indexed maker, address indexed taker, uint8 side,
  uint256 tokenId, uint256 makerAmountFilled, uint256 takerAmountFilled, uint256 fee, bytes32 builder,
  bytes32 metadata)` (topic0 `0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee`), from
  `0xe111180000d2663c0091e4f400237545b87b996b` (CTF Exchange V2) and `0xe3333700ca9d93003f00f0f71f8515005f6c00aa`
  (ExchangeV3), the two exchanges that have carried the Up/Down markets; the `exchange` column says which. Only blocks with 128 confirmations are read.
- **One match, several rows.** When a taker order matches resting orders, the exchange logs one row per resting
  (maker) order, with `taker` = the taker's wallet, plus one row for the taker's own order, with `maker` = the taker's
  wallet and `taker` = the exchange contract. Every share is therefore counted twice: `sum(size)` over all rows is 2x
  the traded volume. Use `taker == exchange` rows for taker flow (one per match) and the others for maker flow. A buy of
  `up` can match a buy of `down` (the exchange mints the pair), so the rows of one match can be on both outcomes.
- **Fees.** Only taker-order rows (`taker == exchange`) pay; makers pay 0. In this data the fee is
  `0.05 * price * (1 - price) * size`, in collateral (pUSD).
- **`fills` vs `trades`.** `trades` is the websocket's last-trade feed while the collector is connected (from 60 s
  before the round); `fills` is the settled on-chain record over the market's whole life. Expect taker-row volume to
  be a bit above `trades` volume, mostly from pre-open trading.
- Coverage starts with the dataset. A day's fills are published once the fetcher has passed its last round.

## Caveats

This is a raw recording of a public feed. It is provided as is, with no guarantee of completeness or accuracy. The
data comes from Polymarket; check [Polymarket's terms](https://polymarket.com/tos) before redistributing it further.
