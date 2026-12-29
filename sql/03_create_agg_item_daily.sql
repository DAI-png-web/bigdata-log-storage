CREATE TABLE IF NOT EXISTS bigdata.agg_item_daily
(
    event_date Date CODEC(Delta, ZSTD(3)),
    item_id UInt64 CODEC(ZSTD(3)),
    category_id UInt64 CODEC(ZSTD(3)),
    pv UInt64,
    fav UInt64,
    cart UInt64,
    buy UInt64,
    total UInt64,
    batch_id LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_date)
ORDER BY (event_date, item_id)
SETTINGS index_granularity = 8192;