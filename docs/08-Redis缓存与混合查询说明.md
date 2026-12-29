# Redis 缓存与混合查询说明

## 1. 第 6 天目标

在 ClickHouse 主存储前增加 Redis 缓存层和排行榜，解决热点商品反复查询
ClickHouse 的延迟和负载问题，并实现缓存失效后的回填、重建和降级。

三个核心功能：

1. 商品统计缓存查询；
2. 热门商品排行榜；
3. 缓存清空后的重建。

## 2. 在整体架构中的位置

客户端或压测脚本
→ FastAPI
→ Redis 缓存
→ 未命中时查询 ClickHouse agg_item_daily
→ 回填 Redis
→ 返回结果

Redis 使用主从结构：

- redis-master：127.0.0.1:16379，负责缓存和排行榜写入；
- redis-replica：127.0.0.1:16380，负责异步复制和只读检查。

## 3. Redis Key 设计

| Key | 类型 | 作用 | TTL |
|---|---|---|---:|
| cache:item:{event_date}:{item_id} | String/JSON | 商品统计缓存 | 300 秒 |
| rank:items:{event_date} | ZSet | 当天热门商品排行 | 600 秒 |
| miss:item:{event_date}:{item_id} | String | 不存在商品的负缓存 | 30 秒 |

示例：

- cache:item:2017-12-03:2279428
- rank:items:2017-12-03
- miss:item:2017-12-03:999999999999

## 4. 商品统计查询流程

接口：

GET /items/{item_id}/stats?event_date=2017-12-03

流程：

1. 先查询 Redis 的 cache:item 键；
2. 命中时直接返回 JSON，并标记 cache_hit=true、source=redis；
3. 未命中时查询 ClickHouse bigdata.agg_item_daily；
4. 查询到数据后使用 SETEX 回填 Redis，TTL 为 300 秒；
5. 返回结果并标记 cache_hit=false、source=clickhouse；
6. 如果商品不存在，写入 miss:item 负缓存，TTL 为 30 秒；
7. Redis 不可用时直接查询 ClickHouse，并标记 source=clickhouse_fallback。

## 5. 排行榜流程

接口：

GET /rankings/items?event_date=2017-12-03&limit=10

Redis ZSet 结构：

- member：item_id；
- score：该商品当天行为总数 total。

流程：

1. 先读取 rank:items:{event_date} 的前 N 名；
2. ZSet 有数据时直接返回；
3. ZSet 为空时从 ClickHouse 的 agg_item_daily 查询 Top1000；
4. 使用 ZADD 重建排行榜并设置 600 秒 TTL；
5. 如果 Redis 不可用，直接查询 ClickHouse 返回降级结果。

重建接口：

POST /cache/rebuild?event_date=2017-12-03&size=1000

## 6. FastAPI 接口

| 接口 | 方法 | 功能 |
|---|---|---|
| / | GET | 本地接口首页 |
| /health | GET | 检查 ClickHouse 和 Redis 主从 |
| /items/{item_id}/stats | GET | 商品统计缓存查询 |
| /rankings/items | GET | 热门商品排行 |
| /cache/rebuild | POST | 从 ClickHouse 重建排行榜 |
| /cache/items/{item_id} | DELETE | 删除指定商品缓存 |
| /cache/ranking | DELETE | 删除指定日期排行榜 |

## 7. 实际验证结果

验证日期：2017-12-03

热点商品：2279428

### 服务健康检查

- ClickHouse：正常；
- Redis 主节点：正常；
- Redis 从节点：正常；
- connected_slaves：1；
- master_link_status：up。

### 排行榜重建

- 从 ClickHouse 重建 Top1000；
- 耗时：118.196 ms；
- Redis 命中后排行榜首商品：2279428；
- 首商品 total：108。

### 商品缓存查询

第一次查询：

- cache_hit=false；
- source=clickhouse；
- elapsed_ms=13.226；
- 数据写入 Redis，TTL=300 秒。

第二次查询：

- cache_hit=true；
- source=redis；
- elapsed_ms=1.32。

### 排行榜删除后重建

删除 rank:items:2017-12-03 后重新查询：

- source=clickhouse_rebuilt；
- elapsed_ms=113.065；
- 自动重新写入 Redis ZSet。

### Redis 主从复制

从节点检查结果：

- redis_replica_available=true；
- item_cache_present=true；
- 从节点读到商品统计缓存；
- 从节点排行榜前三名为 2279428、812879、1535294。

### 负缓存排查

查询不存在的商品 999999999999：

- 第一次 source=clickhouse；
- 第二次 source=redis_negative_cache；
- 验证不会持续穿透 ClickHouse。

### 当前项目 Redis Key

脚本扫描到三个项目相关 Key：

- cache:item:...
- rank:items:...
- miss:item:...

## 8. 故障降级设计

Redis 访问逻辑包含异常分支：

- Redis 连接失败或读取超时时捕获 RedisError；
- 直接查询 ClickHouse agg_item_daily；
- 返回 source=clickhouse_fallback；
- 不写入缓存，等待 Redis 恢复。

第 7 天将进行多并发压测，第 8 天将实际停止 Redis 主节点，
验证降级延迟、错误率和主从复制恢复过程。

## 9. 证据文件

- docs/evidence/day06/day06_demo_log.txt
- docs/evidence/day06/day06_summary.json
- docs/evidence/day06/item_stats_miss.json
- docs/evidence/day06/item_stats_hit.json
- docs/evidence/day06/cache_ttl.json
- docs/evidence/day06/ranking_redis_hit.json
- docs/evidence/day06/ranking_rebuilt_from_clickhouse.json
- docs/evidence/day06/replica_snapshot.json
- docs/evidence/day06/missing_item_first.json
- docs/evidence/day06/missing_item_second.json
- docs/evidence/day06/redis_keys.txt

## 10. 当前实验边界

当前 Redis 运行在单机 Docker Compose 主从结构中，
用于验证 cache-aside、TTL、排行榜、回填、重建、负缓存和降级逻辑。

它不是生产级 Redis Cluster，不包含自动故障转移和跨机分片。