# MinIO 对象存储目录规划与操作说明

## 1. 环境目标

使用 MinIO 作为混合存储架构中的对象存储层，用于保存：

- 原始日志样本；
- 清洗后的 Parquet 归档文件；
- 数据探查和导入清单；
- 大体积页面 JSON。

MinIO 不负责高并发统计聚合和热点缓存，这部分分别由 ClickHouse 和 Redis 承担。

## 2. 存储桶规划

| Bucket | 用途 | 访问策略 |
|---|---|---|
| raw-zone | 保存原始日志样本，保留数据原始状态 | 私有 |
| lake-zone | 保存清洗后的 Parquet 和批次清单 | 私有 |
| payload-zone | 保存与事件关联的大 JSON 对象 | 私有 |

## 3. 对象路径规划

`dt` 表示日期分区，`batch` 表示数据批次，`event_id` 对应 ClickHouse
中的事件编号。对象存储没有真实文件夹，以下目录结构通过对象 Key 前缀模拟。

```text
raw-zone/taobao/dt=2017-11-25/batch=taobao_1of40_v2/userbehavior_sample_1000.csv

lake-zone/taobao/dt=2017-11-25_2017-12-03/batch=taobao_1of40_v2/taobao_clean.parquet

lake-zone/taobao/_manifests/batch=taobao_1of40_v2/data_profile.json

payload-zone/taobao/dt=2017-11-25/event_id=1.json