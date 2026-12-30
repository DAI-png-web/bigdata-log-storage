# Day 8 故障演练协议时间线

## 1. 本地时间线（UTC+08:00）

| 时间 | 事件 |
|---|---|
| 2026-12-30 14:41:46 | 开始正常基线采集 |
| 2026-12-30 14:43:19 | 发起停止 Redis 主节点命令 |
| 2026-12-30 14:43:24 | `bigdata-redis-master` 停止，故障窗口开始 |
| 2026-12-30 14:43:20（Redis 日志 UTC 06:43:20） | 主节点收到 SIGTERM、完成 AOF fsync 与最终 RDB 保存并退出 |
| 2026-12-30 14:43:20 之后 | 从节点记录 `Connection with master lost`，进入重连循环 |
| 2026-12-30 14:43:24 ～ 14:47:31 | 采集健康检查、商品降级、排行降级、主从故障日志 |
| 2026-12-30 14:47:31 | 发起启动 Redis 主节点命令 |
| 2026-12-30 14:47:34（Redis 日志 UTC 06:47:34） | Redis 主节点重新启动并加载 AOF |
| 2026-12-30 14:47:36（Redis 日志 UTC 06:47:36） | 从节点发起部分重同步请求 |
| 2026-12-30 14:47:41（Redis 日志 UTC 06:47:41） | 主从完成 Full resync |
| 2026-12-30 14:47:43 | API 健康检查恢复，主从 `master_link_status:up` |

故障保持时间约 4 分 12 秒；主节点重启后约 12 秒内完成从节点重连和全量同步。

## 2. 关键协议日志摘录

### 2.1 主节点退出

```text
1:signal-handler Received SIGTERM scheduling shutdown...
1:M User requested shutdown...
1:M 1 of 1 replicas are in sync when shutting down.
1:M Calling fsync() on the AOF file.
1:M Saving the final RDB snapshot before exiting.
1:M DB saved on disk
1:M Redis is now ready to exit, bye bye...
```

### 2.2 从节点断线

```text
1:S Connection with master lost.
1:S Reconnecting to MASTER redis-master:6379
1:S MASTER <-> REPLICA sync started
1:S Connecting to MASTER redis-master:6379
```

故障中 `INFO replication` 摘录：

```text
role:slave
master_host:redis-master
master_port:6379
master_link_status:down
master_last_io_seconds_ago:-1
slave_read_repl_offset:23380
master_link_down_since_seconds:38
```

### 2.3 主节点恢复与重同步

主节点：

```text
Redis is starting
Server initialized
DB loaded from append only file
Ready to accept connections tcp
Replica 172.19.0.5:6379 asks for synchronization
Partial resynchronization not accepted: Replication ID mismatch
Replication backlog created
Starting BGSAVE for SYNC
Diskless rdb transfer
Streamed RDB transfer with replica ... succeeded
Synchronization with replica ... succeeded
```

从节点：

```text
Trying a partial resynchronization
Full resync from master
MASTER <-> REPLICA sync: receiving streamed RDB from master with EOF to disk
MASTER <-> REPLICA sync: Flushing old data
MASTER <-> REPLICA sync: Loading DB in memory
MASTER <-> REPLICA sync: Finished with success
```

恢复后主从偏移量：

```text
master_repl_offset:15
slave_read_repl_offset:15
slave_repl_offset:15
master_link_status:up
connected_slaves:1
```

## 3. 协议对应关系

1. 从节点持续向主节点请求同步；
2. 主节点重启后产生新的 Replication ID，旧的复制历史无法匹配；
3. 从节点尝试部分重同步被拒绝；
4. 主节点执行 BGSAVE，并通过 diskless RDB stream 向从节点发送完整快照；
5. 从节点清空旧数据、加载 RDB 并返回同步成功；
6. 恢复后主节点继续通过复制命令流传播后续写入。

本次实验展示的是 Redis 主从复制协议行为，不是 Raft 共识算法；实验中没有自动选主，故障期间由应用层主动降级到 ClickHouse。
