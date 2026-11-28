-- book_changes was ~57 bytes/row on disk, 2/3 of it the random 40-hex `hash` (Polymarket's book hash: not needed for
-- replay or ML; raw_events still has it). New rows leave it empty and old ones are blanked. The column stays so an
-- older collector can keep inserting during a rolling deploy. Delta/ZSTD codecs shrink the rest; old parts are
-- rewritten on merge.

ALTER TABLE book_changes
    MODIFY COLUMN seq  UInt64 CODEC(Delta, ZSTD(1)),
    MODIFY COLUMN ts   DateTime64(3, 'UTC') CODEC(Delta, ZSTD(1)),
    MODIFY COLUMN recv DateTime64(3, 'UTC') CODEC(Delta, ZSTD(1)),
    MODIFY COLUMN price    Float64 CODEC(ZSTD(1)),
    MODIFY COLUMN size     Float64 CODEC(ZSTD(1)),
    MODIFY COLUMN best_bid Nullable(Float64) CODEC(ZSTD(1)),
    MODIFY COLUMN best_ask Nullable(Float64) CODEC(ZSTD(1));

ALTER TABLE book_changes UPDATE hash = '' WHERE hash != '';
