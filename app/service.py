from __future__ import annotations

import json
import logging
import os
import threading
import time
from datetime import date
from typing import Any

import clickhouse_connect
import redis
from redis.backoff import NoBackoff
from redis.exceptions import RedisError
from redis.retry import Retry

logger = logging.getLogger(__name__)

CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", "8123"))
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "admin")
CLICKHOUSE_PASSWORD = os.getenv(
    "CLICKHOUSE_PASSWORD",
    "clickhouse123",
)

REDIS_MASTER_HOST = os.getenv(
    "REDIS_MASTER_HOST",
    "127.0.0.1",
)
REDIS_MASTER_PORT = int(
    os.getenv("REDIS_MASTER_PORT", "16379")
)
REDIS_REPLICA_HOST = os.getenv(
    "REDIS_REPLICA_HOST",
    "127.0.0.1",
)
REDIS_REPLICA_PORT = int(
    os.getenv("REDIS_REPLICA_PORT", "16380")
)

CACHE_TTL_SECONDS = 300
RANK_TTL_SECONDS = 600
MISS_TTL_SECONDS = 30
RANK_SIZE = 1000

_thread_local = threading.local()

_redis = redis.Redis(
    host=REDIS_MASTER_HOST,
    port=REDIS_MASTER_PORT,
    decode_responses=True,
    socket_connect_timeout=0.5,
    socket_timeout=1.0,
    retry=Retry(NoBackoff(), 0),
)

_redis_replica = redis.Redis(
    host=REDIS_REPLICA_HOST,
    port=REDIS_REPLICA_PORT,
    decode_responses=True,
    socket_connect_timeout=0.5,
    socket_timeout=1.0,
    retry=Retry(NoBackoff(), 0),
)


def _get_clickhouse_client():
    client = getattr(
        _thread_local,
        "clickhouse_client",
        None,
    )

    if client is None:
        client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST,
            port=CLICKHOUSE_PORT,
            username=CLICKHOUSE_USER,
            password=CLICKHOUSE_PASSWORD,
        )
        _thread_local.clickhouse_client = client

    return client


def normalize_event_date(value: str) -> str:
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError("event_date must use YYYY-MM-DD format") from exc
    return parsed.isoformat()


def item_cache_key(event_date: str, item_id: int) -> str:
    return f"cache:item:{event_date}:{int(item_id)}"


def item_miss_key(event_date: str, item_id: int) -> str:
    return f"miss:item:{event_date}:{int(item_id)}"


def ranking_key(event_date: str) -> str:
    return f"rank:items:{event_date}"


def _elapsed_ms(start: float) -> float:
    return round((time.perf_counter() - start) * 1000, 3)


def _query_item_clickhouse(event_date: str, item_id: int) -> dict[str, Any] | None:
    sql = f"""
    SELECT
        event_date,
        item_id,
        category_id,
        pv,
        fav,
        cart,
        buy,
        total
    FROM bigdata.agg_item_daily
    WHERE event_date = toDate('{event_date}')
      AND item_id = {int(item_id)}
    LIMIT 1
    """

    result = _get_clickhouse_client().query(sql)

    if not result.result_rows:
        return None

    row = dict(zip(result.column_names, result.result_rows[0]))

    return {
        "event_date": str(row["event_date"]),
        "item_id": int(row["item_id"]),
        "category_id": int(row["category_id"]),
        "pv": int(row["pv"]),
        "fav": int(row["fav"]),
        "cart": int(row["cart"]),
        "buy": int(row["buy"]),
        "total": int(row["total"]),
    }


def get_item_stats(event_date: str, item_id: int) -> dict[str, Any]:
    start = time.perf_counter()
    event_date = normalize_event_date(event_date)
    item_id = int(item_id)

    cache_key = item_cache_key(event_date, item_id)
    miss_key = item_miss_key(event_date, item_id)

    redis_available = True

    try:
        raw = _redis.get(cache_key)

        if raw is not None:
            try:
                data = json.loads(raw)
                return {
                    "found": True,
                    "event_date": event_date,
                    "cache_hit": True,
                    "source": "redis",
                    "redis_available": True,
                    "elapsed_ms": _elapsed_ms(start),
                    "data": data,
                }
            except json.JSONDecodeError:
                _redis.delete(cache_key)

        if _redis.exists(miss_key):
            return {
                "found": False,
                "event_date": event_date,
                "cache_hit": True,
                "source": "redis_negative_cache",
                "redis_available": True,
                "elapsed_ms": _elapsed_ms(start),
                "data": None,
            }

    except RedisError as exc:
        redis_available = False
        logger.warning("Redis read failed, falling back to ClickHouse: %s", exc)

    data = _query_item_clickhouse(event_date, item_id)

    if data is None:
        if redis_available:
            try:
                _redis.setex(miss_key, MISS_TTL_SECONDS, "1")
            except RedisError as exc:
                redis_available = False
                logger.warning("Failed to write negative cache: %s", exc)

        return {
            "found": False,
            "event_date": event_date,
            "cache_hit": False,
            "source": (
                "clickhouse_fallback"
                if not redis_available
                else "clickhouse"
            ),
            "redis_available": redis_available,
            "elapsed_ms": _elapsed_ms(start),
            "data": None,
        }

    if redis_available:
        try:
            _redis.setex(
                cache_key,
                CACHE_TTL_SECONDS,
                json.dumps(data, ensure_ascii=False),
            )
        except RedisError as exc:
            redis_available = False
            logger.warning("Failed to fill item cache: %s", exc)

    return {
        "found": True,
        "event_date": event_date,
        "cache_hit": False,
        "source": (
            "clickhouse_fallback"
            if not redis_available
            else "clickhouse"
        ),
        "redis_available": redis_available,
        "elapsed_ms": _elapsed_ms(start),
        "data": data,
    }


def _query_ranking_clickhouse(
    event_date: str,
    limit: int,
) -> list[tuple[int, int]]:
    sql = f"""
    SELECT
        item_id,
        sum(total) AS event_count
    FROM bigdata.agg_item_daily
    WHERE event_date = toDate('{event_date}')
    GROUP BY item_id
    ORDER BY event_count DESC
    LIMIT {int(limit)}
    """

    result = _get_clickhouse_client().query(sql)

    return [
        (int(row[0]), int(row[1]))
        for row in result.result_rows
    ]


def _replace_ranking(
    key: str,
    rows: list[tuple[int, int]],
) -> None:
    pipe = _redis.pipeline()
    pipe.delete(key)

    if rows:
        mapping = {
            str(item_id): float(total)
            for item_id, total in rows
        }
        pipe.zadd(key, mapping)
        pipe.expire(key, RANK_TTL_SECONDS)

    pipe.execute()


def _format_ranking(
    event_date: str,
    rows: list[tuple[Any, Any]],
    limit: int,
) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []

    for index, (item_id, score) in enumerate(rows[:limit], start=1):
        items.append(
            {
                "rank": index,
                "item_id": int(item_id),
                "total": int(float(score)),
            }
        )

    return items


def get_item_ranking(event_date: str, limit: int = 10) -> dict[str, Any]:
    start = time.perf_counter()
    event_date = normalize_event_date(event_date)
    limit = max(1, min(int(limit), 100))
    key = ranking_key(event_date)

    redis_available = True

    try:
        cached = _redis.zrevrange(key, 0, limit - 1, withscores=True)

        if cached:
            return {
                "event_date": event_date,
                "limit": limit,
                "cache_hit": True,
                "source": "redis",
                "redis_available": True,
                "elapsed_ms": _elapsed_ms(start),
                "items": _format_ranking(event_date, cached, limit),
            }

    except RedisError as exc:
        redis_available = False
        logger.warning("Redis ranking read failed: %s", exc)

    fetch_limit = RANK_SIZE if redis_available else limit
    rows = _query_ranking_clickhouse(event_date, fetch_limit)

    if redis_available:
        try:
            _replace_ranking(key, rows)
        except RedisError as exc:
            redis_available = False
            logger.warning("Failed to rebuild Redis ranking: %s", exc)

    return {
        "event_date": event_date,
        "limit": limit,
        "cache_hit": False,
        "source": (
            "clickhouse_rebuilt"
            if redis_available
            else "clickhouse_fallback"
        ),
        "redis_available": redis_available,
        "elapsed_ms": _elapsed_ms(start),
        "items": _format_ranking(event_date, rows, limit),
    }


def rebuild_ranking(
    event_date: str,
    size: int = RANK_SIZE,
) -> dict[str, Any]:
    start = time.perf_counter()
    event_date = normalize_event_date(event_date)
    size = max(1, min(int(size), RANK_SIZE))

    rows = _query_ranking_clickhouse(event_date, size)
    _replace_ranking(ranking_key(event_date), rows)

    return {
        "event_date": event_date,
        "requested_size": size,
        "rebuilt_count": len(rows),
        "source": "clickhouse",
        "redis_available": True,
        "elapsed_ms": _elapsed_ms(start),
    }


def clear_item_cache(event_date: str, item_id: int) -> int:
    event_date = normalize_event_date(event_date)
    keys = [
        item_cache_key(event_date, item_id),
        item_miss_key(event_date, item_id),
    ]
    return int(_redis.delete(*keys))


def clear_ranking_cache(event_date: str) -> int:
    event_date = normalize_event_date(event_date)
    return int(_redis.delete(ranking_key(event_date)))


def get_cache_ttl_info(event_date: str, item_id: int) -> dict[str, Any]:
    event_date = normalize_event_date(event_date)

    return {
        "item_cache_ttl_seconds": int(
            _redis.ttl(item_cache_key(event_date, item_id))
        ),
        "missing_cache_ttl_seconds": int(
            _redis.ttl(item_miss_key(event_date, item_id))
        ),
        "ranking_ttl_seconds": int(
            _redis.ttl(ranking_key(event_date))
        ),
    }


def get_replica_snapshot(
    event_date: str,
    item_id: int,
    limit: int = 3,
) -> dict[str, Any]:
    event_date = normalize_event_date(event_date)

    try:
        raw_item = _redis_replica.get(
            item_cache_key(event_date, item_id)
        )
        rank_rows = _redis_replica.zrevrange(
            ranking_key(event_date),
            0,
            limit - 1,
            withscores=True,
        )

        return {
            "redis_replica_available": True,
            "item_cache_present": raw_item is not None,
            "item_cache_data": (
                json.loads(raw_item) if raw_item is not None else None
            ),
            "rank_entries": [
                {
                    "item_id": int(item_id_value),
                    "total": int(float(score)),
                }
                for item_id_value, score in rank_rows
            ],
        }

    except RedisError as exc:
        return {
            "redis_replica_available": False,
            "error": str(exc),
        }


def wait_for_redis_replication(
    timeout_ms: int = 2000,
) -> dict[str, Any]:
    acknowledged = int(
        _redis.execute_command(
            "WAIT",
            1,
            int(timeout_ms),
        )
    )

    return {
        "requested_replicas": 1,
        "timeout_ms": int(timeout_ms),
        "acknowledged_replicas": acknowledged,
        "replication_ok": acknowledged >= 1,
    }


def list_project_redis_keys() -> list[str]:
    keys: set[str] = set()

    for pattern in [
        "cache:item:*",
        "miss:item:*",
        "rank:items:*",
    ]:
        for key in _redis.scan_iter(match=pattern, count=100):
            keys.add(key)

    return sorted(keys)


def health_status() -> dict[str, Any]:
    clickhouse_ok = False
    redis_master_ok = False
    redis_replica_ok = False
    connected_slaves: int | None = None
    replica_link_status: str | None = None

    try:
        value = (
            _get_clickhouse_client()
            .query("SELECT 1")
            .result_rows[0][0]
        )
        clickhouse_ok = int(value) == 1
    except Exception as exc:
        logger.warning("ClickHouse health check failed: %s", exc)

    try:
        redis_master_ok = bool(_redis.ping())
        replication = _redis.info("replication")
        connected_slaves = int(replication.get("connected_slaves", 0))
    except Exception as exc:
        logger.warning("Redis master health check failed: %s", exc)

    try:
        redis_replica_ok = bool(_redis_replica.ping())
        replica_info = _redis_replica.info("replication")
        replica_link_status = str(
            replica_info.get("master_link_status", "unknown")
        )
    except Exception as exc:
        logger.warning("Redis replica health check failed: %s", exc)

    return {
        "clickhouse_ok": clickhouse_ok,
        "redis_master_ok": redis_master_ok,
        "redis_replica_ok": redis_replica_ok,
        "connected_slaves": connected_slaves,
        "replica_link_status": replica_link_status,
    }
