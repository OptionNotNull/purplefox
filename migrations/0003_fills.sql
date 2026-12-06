-- On-chain fills: one row per Polymarket exchange `OrderFilled` log (Polygon) whose token belongs to a recorded
-- market. Written by `purplefox fills`; reruns are idempotent (ReplacingMergeTree on the log's identity).
-- Amounts are the raw 6-decimal integers / 1e6. `side` is the side of the order named by `order_hash` / `maker`.

CREATE TABLE fills (
    block_number UInt64,
    block_ts     DateTime64(3, 'UTC'),
    tx_hash      String,
    log_index    UInt32,
    exchange     LowCardinality(String),
    order_hash   String,
    maker        String,
    taker        String,
    side         LowCardinality(String),
    token_id     String,
    maker_amount Float64,
    taker_amount Float64,
    fee          Float64,
    coin         LowCardinality(String),
    slug         String,
    outcome      LowCardinality(String),
    price        Float64,
    size         Float64,
    sec          Float64,
    inserted     DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(inserted)
ORDER BY (coin, slug, tx_hash, log_index);

-- Last Polygon block `purplefox fills` has fully processed (single row, id = 1) and its time: export only offers
-- fills hours whose rounds ended well before it, so a day is never published half-fetched.
CREATE TABLE fills_cursor (
    id      UInt8,
    block   UInt64,
    ts      DateTime('UTC'),
    updated DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(updated)
ORDER BY id;
