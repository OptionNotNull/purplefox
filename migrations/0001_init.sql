-- Initial schema. Times are DateTime64(3) UTC; prices are 0..1 rounded to 4dp.
-- `seq` is a global monotonic order across snapshots/changes/trades: replay by ORDER BY seq.
-- Statements are separated by `;` at end of line.

CREATE TABLE markets (
    coin         LowCardinality(String),
    slug         String,
    title        String,
    condition_id String,
    round_start  DateTime('UTC'),
    round_end    DateTime('UTC'),
    up_token     String,
    down_token   String,
    inserted     DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(inserted)
ORDER BY (coin, round_start, slug);

CREATE TABLE book_snapshots (
    seq       UInt64,
    coin      LowCardinality(String),
    slug      String,
    outcome   LowCardinality(String),
    ts        DateTime64(3, 'UTC'),
    recv      DateTime64(3, 'UTC'),
    hash      String,
    bid_price Array(Float64),
    bid_size  Array(Float64),
    ask_price Array(Float64),
    ask_size  Array(Float64)
) ENGINE = MergeTree
PARTITION BY toYYYYMM(recv)
ORDER BY (coin, slug, outcome, seq);

CREATE TABLE book_changes (
    seq      UInt64,
    coin     LowCardinality(String),
    slug     String,
    outcome  LowCardinality(String),
    side     LowCardinality(String),
    price    Float64,
    size     Float64,
    best_bid Nullable(Float64),
    best_ask Nullable(Float64),
    hash     String,
    ts       DateTime64(3, 'UTC'),
    recv     DateTime64(3, 'UTC')
) ENGINE = MergeTree
PARTITION BY toYYYYMM(recv)
ORDER BY (coin, slug, outcome, seq);

CREATE TABLE trades (
    seq          UInt64,
    coin         LowCardinality(String),
    slug         String,
    outcome      LowCardinality(String),
    taker_side   LowCardinality(String),
    price        Float64,
    size         Float64,
    fee_rate_bps Nullable(Int64),
    ts           DateTime64(3, 'UTC'),
    recv         DateTime64(3, 'UTC')
) ENGINE = MergeTree
PARTITION BY toYYYYMM(recv)
ORDER BY (coin, ts, seq);

CREATE TABLE connections (
    ts     DateTime64(3, 'UTC'),
    state  LowCardinality(String),
    detail String
) ENGINE = MergeTree
ORDER BY ts;

CREATE TABLE raw_events (
    recv       DateTime64(3, 'UTC'),
    event_type LowCardinality(String),
    json       String CODEC(ZSTD(3))
) ENGINE = MergeTree
PARTITION BY toDate(recv)
ORDER BY recv
TTL toDateTime(recv) + INTERVAL 7 DAY;
