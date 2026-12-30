from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from app.service import (  # noqa: E402
    clear_item_cache,
    clear_ranking_cache,
    get_cache_ttl_info,
    get_item_ranking,
    get_item_stats,
    get_replica_snapshot,
    health_status,
    list_project_redis_keys,
    rebuild_ranking,
    wait_for_redis_replication,
)

EVIDENCE_DIR = PROJECT_ROOT / "docs" / "evidence" / "day06"
LOG_PATH = EVIDENCE_DIR / "day06_demo_log.txt"

EVENT_DATE = "2017-12-03"
HOT_ITEM_ID = 2279428
MISSING_ITEM_ID = 999999999999

LOG_LINES: list[str] = []


def log(message: str) -> None:
    print(message)
    LOG_LINES.append(message)


def save_json(name: str, payload: Any) -> None:
    path = EVIDENCE_DIR / name
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    log(f"Evidence JSON: {path}")


def main() -> None:
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)

    log("=== Day 6 Redis cache and hybrid query demo ===")
    log(f"Event date: {EVENT_DATE}")
    log(f"Hot item: {HOT_ITEM_ID}")

    health = health_status()
    log(f"Health: {health}")

    if not all(
        [
            health["clickhouse_ok"],
            health["redis_master_ok"],
            health["redis_replica_ok"],
        ]
    ):
        raise RuntimeError(f"Service health check failed: {health}")

    clear_ranking_cache(EVENT_DATE)
    rebuild_result = rebuild_ranking(EVENT_DATE, 1000)
    log(
        "Ranking rebuild: "
        f"count={rebuild_result['rebuilt_count']} "
        f"elapsed_ms={rebuild_result['elapsed_ms']}"
    )

    ranking_hit = get_item_ranking(EVENT_DATE, 10)
    save_json("ranking_redis_hit.json", ranking_hit)

    top_item = ranking_hit["items"][0]
    log(
        f"Top item from Redis: "
        f"item_id={top_item['item_id']} total={top_item['total']}"
    )

    if top_item["item_id"] != HOT_ITEM_ID:
        raise RuntimeError(
            f"Unexpected top item: {top_item['item_id']} != {HOT_ITEM_ID}"
        )

    if ranking_hit["source"] != "redis" or not ranking_hit["cache_hit"]:
        raise RuntimeError(f"Ranking did not hit Redis: {ranking_hit}")

    clear_item_cache(EVENT_DATE, HOT_ITEM_ID)

    item_miss = get_item_stats(EVENT_DATE, HOT_ITEM_ID)
    item_hit = get_item_stats(EVENT_DATE, HOT_ITEM_ID)

    save_json("item_stats_miss.json", item_miss)
    save_json("item_stats_hit.json", item_hit)

    if not item_miss["found"] or item_miss["cache_hit"]:
        raise RuntimeError(f"First item query should miss cache: {item_miss}")

    if item_hit["source"] != "redis" or not item_hit["cache_hit"]:
        raise RuntimeError(f"Second item query should hit Redis: {item_hit}")

    log(
        "Item stats flow: "
        f"first_source={item_miss['source']} "
        f"first_ms={item_miss['elapsed_ms']} | "
        f"second_source={item_hit['source']} "
        f"second_ms={item_hit['elapsed_ms']}"
    )

    ttl_info = get_cache_ttl_info(EVENT_DATE, HOT_ITEM_ID)
    save_json("cache_ttl.json", ttl_info)
    log(f"TTL info: {ttl_info}")

    wait_result = wait_for_redis_replication(timeout_ms=2000)
    save_json("replica_wait.json", wait_result)

    if not wait_result["replication_ok"]:
        raise RuntimeError(
            f"Redis replica did not acknowledge replication: {wait_result}"
        )

    log(f"Replica WAIT result: {wait_result}")

    replica_snapshot = get_replica_snapshot(
        EVENT_DATE,
        HOT_ITEM_ID,
        limit=3,
    )
    save_json("replica_snapshot.json", replica_snapshot)

    log(f"Replica snapshot: {replica_snapshot}")

    if not replica_snapshot.get("redis_replica_available"):
        raise RuntimeError("Redis replica is unavailable")

    if not replica_snapshot.get("item_cache_present"):
        raise RuntimeError("Item cache was not replicated to Redis replica")

    clear_ranking_cache(EVENT_DATE)

    ranking_rebuilt = get_item_ranking(EVENT_DATE, 10)
    save_json("ranking_rebuilt_from_clickhouse.json", ranking_rebuilt)

    if ranking_rebuilt["source"] != "clickhouse_rebuilt":
        raise RuntimeError(
            f"Ranking should rebuild from ClickHouse: {ranking_rebuilt}"
        )

    log(
        "Ranking after cache deletion: "
        f"source={ranking_rebuilt['source']} "
        f"elapsed_ms={ranking_rebuilt['elapsed_ms']}"
    )

    clear_item_cache(EVENT_DATE, MISSING_ITEM_ID)

    missing_first = get_item_stats(EVENT_DATE, MISSING_ITEM_ID)
    missing_second = get_item_stats(EVENT_DATE, MISSING_ITEM_ID)

    save_json("missing_item_first.json", missing_first)
    save_json("missing_item_second.json", missing_second)

  

    if missing_first["source"] != "clickhouse":
        raise RuntimeError(
            f"Missing item first query should hit ClickHouse: {missing_first}"
        )

    if missing_second["source"] != "redis_negative_cache":
        raise RuntimeError(
            "Missing item second query should hit negative cache: "
            f"{missing_second}"
        )

    log(
        "Negative cache flow: "
        f"first_source={missing_first['source']} "
        f"second_source={missing_second['source']}"
    )

    redis_keys = list_project_redis_keys()
    (EVIDENCE_DIR / "redis_keys.txt").write_text(
        "\n".join(redis_keys) + "\n",
        encoding="utf-8",
    )
    log(f"Redis project keys: {len(redis_keys)}")

    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "event_date": EVENT_DATE,
        "hot_item_id": HOT_ITEM_ID,
        "health": health,
        "ranking_rebuild": rebuild_result,
        "ranking_hit": ranking_hit,
        "item_miss": item_miss,
        "item_hit": item_hit,
        "ttl_info": ttl_info,
        "replica_wait": wait_result,
        "replica_snapshot": replica_snapshot,
        "ranking_rebuilt": ranking_rebuilt,
        "missing_first": missing_first,
        "missing_second": missing_second,
        "redis_key_count": len(redis_keys),
    }

    save_json("day06_summary.json", summary)
    log("All Day 6 checks passed.")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        log(f"ERROR: {exc}")
        raise
    finally:
        EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
        LOG_PATH.write_text(
            "\n".join(LOG_LINES) + "\n",
            encoding="utf-8",
        )
        print(f"Evidence log: {LOG_PATH}")
