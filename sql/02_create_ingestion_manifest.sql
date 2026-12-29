CREATE TABLE IF NOT EXISTS bigdata.ingestion_manifest
(
    batch_id String CODEC(ZSTD(3)),
    object_bucket LowCardinality(String),
    object_key String CODEC(ZSTD(3)),
    row_count UInt64,
    sha256 String CODEC(ZSTD(3)),
    imported_rows UInt64,
    imported_at DateTime('Asia/Shanghai') DEFAULT now(),
    status LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(imported_at)
ORDER BY (batch_id, imported_at)
SETTINGS index_granularity = 8192;