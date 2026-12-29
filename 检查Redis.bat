@echo off
cd /d D:\bigdata-log-storage

echo ===== Redis 主节点 =====
docker compose exec -T redis-master redis-cli INFO replication

echo.
echo ===== Redis 从节点 =====
docker compose exec -T redis-replica redis-cli INFO replication

echo.
echo ===== 主从同步测试 =====
docker compose exec -T redis-master redis-cli SET test:key hello
docker compose exec -T redis-replica redis-cli GET test:key

pause