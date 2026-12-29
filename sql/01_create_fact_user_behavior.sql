CREATE TABLE IF NOT EXISTS bigdata.fact_user_behavior
(
    event_id UInt64 CODEC(Delta, ZSTD(3)),
    user_id UInt64 CODEC(ZSTD(3)),
    item_id UInt64 CODEC(ZSTD(3)),
    category_id UInt64 CODEC(ZSTD(3)),
    behavior_type LowCardinality(String),
    event_time DateTime64(6, 'Asia/Shanghai') CODEC(DoubleDelta, ZSTD(3)),
    event_date Date CODEC(Delta, ZSTD(3)),
    batch_id LowCardinality(String),
    source_row UInt64 CODEC(Delta, ZSTD(3))
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_date)
ORDER BY (event_date, item_id, user_id, event_time)
SETTINGS index_granularity = 8192;