# ClickHouse 表结构说明

## 1. 角色定位

ClickHouse 是本项目的列式分析主存储，负责保存清洗后的用户行为明细、
导入批次关系以及按日期和商品生成的聚合数据。

第 5 天完成了从 MinIO 对象存储到 ClickHouse 主存储的数据导入，
建立了原始对象、数据批次、结构表明细和聚合表之间的关系。

## 2. 表清单

| 表名 | 作用 |
|---|---|
| bigdata.fact_user_behavior | 保存 250 万条行为明细 |
| bigdata.ingestion_manifest | 保存 MinIO 对象与导入批次关系 |
| bigdata.agg_item_daily | 按日期和商品保存聚合统计 |

## 3. fact_user_behavior 明细表

### 字段结构

| 字段 | 类型 | 说明 |
|---|---|---|
| event_id | UInt64 | 按事件时间排序后的单调递增编号 |
| user_id | UInt64 | 用户编号 |
| item_id | UInt64 | 商品编号 |
| category_id | UInt64 | 类目编号 |
| behavior_type | LowCardinality(String) | pv、fav、cart、buy |
| event_time | DateTime64(6, Asia/Shanghai) | 北京时间事件时间 |
| event_date | Date | 日期分区字段 |
| batch_id | LowCardinality(String) | 导入批次编号 |
| source_row | UInt64 | 原始输入文件中的来源行号 |

### 引擎与分区排序

- 引擎：MergeTree；
- 分区键：toYYYYMMDD(event_date)；
- 排序键：(event_date, item_id, user_id, event_time)；
- 索引粒度：8192。

### 设计理由

- 按天分区可以形成 9 个日期分区，查询某一天时只扫描对应分区；
- 不使用 event_id 作为分区键，因为它是高基数字段，会产生大量小分区；
- 排序键围绕日期、商品和用户设计，匹配主要统计查询；
- event_id 是单调事件编号，但不承担唯一主键约束。

### 压缩设计

- event_id、event_date、source_row：Delta + ZSTD；
- event_time：DoubleDelta + ZSTD；
- 普通数值列：ZSTD；
- behavior_type 和 batch_id 使用 LowCardinality 字典编码。

## 4. ingestion_manifest 批次表

用于记录 MinIO 对象和 ClickHouse 导入批次之间的关系。

| 字段 | 说明 |
|---|---|
| batch_id | 批次编号 |
| object_bucket | MinIO Bucket，值为 lake-zone |
| object_key | MinIO 中的 Parquet 对象 Key |
| row_count | 对象中的数据总数 |
| sha256 | Parquet 文件内容摘要 |
| imported_rows | ClickHouse 实际导入行数 |
| imported_at | 导入时间 |
| status | 导入状态 |

逻辑关系：

MinIO 的 lake-zone Parquet 对象通过 batch_id、object_key 和 sha256
与 ClickHouse 明细表建立追溯关系。

## 5. agg_item_daily 聚合表

聚合表按 event_date 和 item_id 分组，保存：

- pv；
- fav；
- cart；
- buy；
- total；
- category_id；
- batch_id。

该表由 fact_user_behavior 聚合生成，用于加速商品统计和热点商品查询。
它不是任意复制明细，而是明细数据的派生统计结果。

## 6. MinIO 到 ClickHouse 导入过程

导入脚本使用 ClickHouse s3() 表函数直接读取 MinIO 中的 Parquet：

MinIO lake-zone Parquet
→ ClickHouse s3() 表函数
→ INSERT INTO bigdata.fact_user_behavior

导入源对象：

lake-zone/taobao/dt=2017-11-25_2017-12-03/batch=taobao_1of40_v2/taobao_clean.parquet

## 7. 实际验证结果

| 指标 | 结果 |
|---|---:|
| fact_user_behavior 行数 | 2,502,423 |
| 分区数量 | 9 |
| agg_item_daily 行数 | 1,671,239 |
| MinIO Parquet 导入耗时 | 2,213.80 ms |
| 聚合表生成耗时 | 837.78 ms |
| 每日行数校验 | 与 Day 3 一致 |
| 行为分布校验 | 与 Day 3 一致 |
| ingestion_manifest | 已记录 batch_id、object_key、sha256 |

压缩与存储结果：

| 表 | 未压缩字节 | 压缩后字节 | 压缩比 |
|---|---:|---:|---:|
| fact_user_behavior | 130,146,114 | 48,012,842 | 约 2.71 倍 |
| agg_item_daily | 72,939,001 | 11,591,549 | 约 6.29 倍 |

单次查询记录：

| 查询 | 耗时 |
|---|---:|
| 每日行数统计 | 18.23 ms |
| 行为分布统计 | 179.67 ms |
| Top 20 商品查询 | 71.09 ms |

以上耗时是单次功能验证结果，正式并发压测在第 7 天完成。

## 8. 证据文件

- docs/evidence/day05/day05_import_log.txt
- docs/evidence/day05/daily_counts_clickhouse.csv
- docs/evidence/day05/behavior_counts_clickhouse.csv
- docs/evidence/day05/top20_items_clickhouse.csv
- docs/evidence/day05/ingestion_manifest.csv
- docs/evidence/day05/table_storage.csv
- docs/evidence/day05/query_metrics.csv
- docs/evidence/day05/fact_user_behavior_schema.csv

## 9. 当前实验边界

当前 ClickHouse 运行在单机 Docker 容器中，用于验证列式存储、日期分区、
排序键、压缩、批量导入和与 MinIO 的逻辑关系。

该实验不等同于生产环境多节点 ClickHouse 集群，当前不包含分布式分片、
副本高可用和生产级监控告警。