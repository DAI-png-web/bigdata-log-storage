from __future__ import annotations

import asyncio
import csv
import json
import os
import platform
import statistics
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import httpx
import numpy as np

PROJECT_ROOT = Path(__file__).resolve().parent.parent
EVIDENCE_DIR = PROJECT_ROOT / "docs" / "evidence" / "day07"

RAW_LOG_PATH = EVIDENCE_DIR / "raw_requests.jsonl"
SUMMARY_CSV_PATH = EVIDENCE_DIR / "benchmark_summary.csv"
SUMMARY_JSON_PATH = EVIDENCE_DIR / "benchmark_summary.json"
RUN_LOG_PATH = EVIDENCE_DIR / "benchmark_run_log.txt"

BASE_URL = "http://127.0.0.1:8010"
EVENT_DATE = "2017-12-03"
HOT_ITEM_ID = 2279428

CONCURRENCY_LEVELS = [1, 10, 50, 100]
REQUESTS_PER_CASE = 1000
SCENARIOS = ["item_hot", "ranking_hot", "mixed"]

SCENARIO_LABELS = {
    "item_hot": "商品统计-热缓存",
    "ranking_hot": "热门排行-热缓存",
    "mixed": "混合负载-70/30",
}

LOG_LINES: list[str] = []
ALL_RECORDS: list[dict] = []
SUMMARIES: list[dict] = []


def log(message: str) -> None:
    print(message)
    LOG_LINES.append(message)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def item_url() -> str:
    return (
        f"{BASE_URL}/items/{HOT_ITEM_ID}/stats"
        f"?event_date={EVENT_DATE}"
    )


def ranking_url() -> str:
    return (
        f"{BASE_URL}/rankings/items"
        f"?event_date={EVENT_DATE}&limit=10"
    )


def operation_url(operation: str) -> str:
    if operation == "item_stats":
        return item_url()

    if operation == "ranking":
        return ranking_url()

    raise ValueError(f"Unknown operation: {operation}")


def build_specs(test_scenario: str) -> list[dict]:
    specs: list[dict] = []

    for index in range(REQUESTS_PER_CASE):
        if test_scenario == "item_hot":
            operation = "item_stats"
        elif test_scenario == "ranking_hot":
            operation = "ranking"
        elif test_scenario == "mixed":
            operation = "item_stats" if index % 10 < 7 else "ranking"
        else:
            raise ValueError(f"Unknown scenario: {test_scenario}")

        specs.append(
            {
                "test_scenario": test_scenario,
                "operation": operation,
                "request_index": index,
            }
        )

    return specs


async def execute_request(
    client: httpx.AsyncClient,
    concurrency: int,
    spec: dict,
) -> dict:
    url = operation_url(spec["operation"])
    started_at = utc_now()
    started = time.perf_counter()

    status_code = 0
    ok = False
    error = ""
    cache_hit = None
    source = None

    try:
        response = await client.get(url)
        status_code = response.status_code
        ok = 200 <= status_code < 300

        try:
            payload = response.json()
        except Exception:
            payload = None

        if isinstance(payload, dict):
            if isinstance(payload.get("cache_hit"), bool):
                cache_hit = payload["cache_hit"]
            source = payload.get("source")

        if not ok:
            error = response.text[:300]

    except Exception as exc:
        error = repr(exc)

    elapsed_ms = (time.perf_counter() - started) * 1000

    return {
        "run_id": str(uuid.uuid4())[:8],
        "started_at": started_at,
        "test_scenario": spec["test_scenario"],
        "concurrency": int(concurrency),
        "operation": spec["operation"],
        "request_index": int(spec["request_index"]),
        "status_code": int(status_code),
        "latency_ms": round(elapsed_ms, 4),
        "ok": bool(ok),
        "cache_hit": cache_hit,
        "source": source,
        "error": error,
    }


async def run_case(
    client: httpx.AsyncClient,
    test_scenario: str,
    concurrency: int,
) -> tuple[list[dict], float]:
    specs = build_specs(test_scenario)
    semaphore = asyncio.Semaphore(concurrency)

    async def limited_request(spec: dict) -> dict:
        async with semaphore:
            return await execute_request(client, concurrency, spec)

    started = time.perf_counter()
    records = await asyncio.gather(
        *(limited_request(spec) for spec in specs)
    )
    wall_seconds = time.perf_counter() - started

    return list(records), wall_seconds


def summarize_case(
    records: list[dict],
    wall_seconds: float,
    test_scenario: str,
    concurrency: int,
) -> dict:
    latencies = [float(item["latency_ms"]) for item in records]
    success_count = sum(1 for item in records if item["ok"])
    error_count = len(records) - success_count

    p50, p95, p99 = np.percentile(
        latencies,
        [50, 95, 99],
    )

    cache_values = [
        item["cache_hit"]
        for item in records
        if isinstance(item["cache_hit"], bool)
    ]

    cache_hit_rate = 0.0
    if cache_values:
        cache_hit_rate = (
            sum(1 for value in cache_values if value)
            / len(cache_values)
            * 100
        )

    throughput = len(records) / wall_seconds if wall_seconds > 0 else 0.0

    return {
        "test_scenario": test_scenario,
        "scenario_label": SCENARIO_LABELS[test_scenario],
        "concurrency": int(concurrency),
        "request_count": len(records),
        "success_count": int(success_count),
        "error_count": int(error_count),
        "error_rate_pct": round(error_count / len(records) * 100, 4),
        "wall_seconds": round(wall_seconds, 4),
        "throughput_rps": round(throughput, 3),
        "min_ms": round(float(min(latencies)), 4),
        "avg_ms": round(float(statistics.fmean(latencies)), 4),
        "p50_ms": round(float(p50), 4),
        "p95_ms": round(float(p95), 4),
        "p99_ms": round(float(p99), 4),
        "max_ms": round(float(max(latencies)), 4),
        "cache_hit_rate_pct": round(cache_hit_rate, 4),
    }


def write_outputs() -> None:
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)

    with RAW_LOG_PATH.open("w", encoding="utf-8") as file:
        for record in ALL_RECORDS:
            file.write(
                json.dumps(record, ensure_ascii=False) + "\n"
            )

    fieldnames = [
        "场景",
        "并发数",
        "请求总数",
        "成功数",
        "失败数",
        "错误率%",
        "总耗时_s",
        "吞吐量_req_s",
        "最小延迟_ms",
        "平均延迟_ms",
        "P50_ms",
        "P95_ms",
        "P99_ms",
        "最大延迟_ms",
        "缓存命中率%",
    ]

    with SUMMARY_CSV_PATH.open(
        "w",
        newline="",
        encoding="utf-8-sig",
    ) as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()

        for item in SUMMARIES:
            writer.writerow(
                {
                    "场景": item["scenario_label"],
                    "并发数": item["concurrency"],
                    "请求总数": item["request_count"],
                    "成功数": item["success_count"],
                    "失败数": item["error_count"],
                    "错误率%": item["error_rate_pct"],
                    "总耗时_s": item["wall_seconds"],
                    "吞吐量_req_s": item["throughput_rps"],
                    "最小延迟_ms": item["min_ms"],
                    "平均延迟_ms": item["avg_ms"],
                    "P50_ms": item["p50_ms"],
                    "P95_ms": item["p95_ms"],
                    "P99_ms": item["p99_ms"],
                    "最大延迟_ms": item["max_ms"],
                    "缓存命中率%": item["cache_hit_rate_pct"],
                }
            )

    SUMMARY_JSON_PATH.write_text(
        json.dumps(
            {
                "base_url": BASE_URL,
                "event_date": EVENT_DATE,
                "hot_item_id": HOT_ITEM_ID,
                "concurrency_levels": CONCURRENCY_LEVELS,
                "requests_per_case": REQUESTS_PER_CASE,
                "summary": SUMMARIES,
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )


async def warm_up(client: httpx.AsyncClient) -> dict:
    health_response = await client.get(f"{BASE_URL}/health")
    health_response.raise_for_status()
    health = health_response.json()

    if not all(
        [
            health.get("clickhouse_ok"),
            health.get("redis_master_ok"),
            health.get("redis_replica_ok"),
        ]
    ):
        raise RuntimeError(f"Service health check failed: {health}")

    if health.get("replica_link_status") != "up":
        raise RuntimeError(f"Redis replication is not up: {health}")

    rebuild_response = await client.post(
        f"{BASE_URL}/cache/rebuild"
        f"?event_date={EVENT_DATE}&size=1000"
    )
    rebuild_response.raise_for_status()

    await client.get(item_url())
    await client.get(ranking_url())

    return {
        "health": health,
        "ranking_rebuild": rebuild_response.json(),
    }


async def async_main() -> None:
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)

    log("=== Day 7 concurrent benchmark ===")
    log(f"Started at: {utc_now()}")
    log(f"Base URL: {BASE_URL}")
    log(f"Event date: {EVENT_DATE}")
    log(f"Hot item: {HOT_ITEM_ID}")
    log(f"Concurrency levels: {CONCURRENCY_LEVELS}")
    log(f"Requests per case: {REQUESTS_PER_CASE}")
    log(f"Scenarios: {SCENARIOS}")
    log(f"Python: {platform.python_version()}")
    log(f"Platform: {platform.platform()}")
    log(f"CPU count: {os.cpu_count()}")

    limits = httpx.Limits(
        max_connections=max(CONCURRENCY_LEVELS) * 2,
        max_keepalive_connections=max(CONCURRENCY_LEVELS),
    )
    timeout = httpx.Timeout(30.0)

    async with httpx.AsyncClient(
        limits=limits,
        timeout=timeout,
        trust_env=False,
    ) as client:
        warmup_result = await warm_up(client)
        log(f"Warmup health: {warmup_result['health']}")
        log(f"Warmup rebuild: {warmup_result['ranking_rebuild']}")

        for concurrency in CONCURRENCY_LEVELS:
            for test_scenario in SCENARIOS:
                log("")
                log(
                    f"Running scenario={test_scenario} "
                    f"concurrency={concurrency}"
                )

                # Refresh TTLs before every case so the benchmark
                # exercises the intended warm-cache path.
                await client.get(item_url())
                await client.get(ranking_url())

                records, wall_seconds = await run_case(
                    client,
                    test_scenario,
                    concurrency,
                )

                summary = summarize_case(
                    records,
                    wall_seconds,
                    test_scenario,
                    concurrency,
                )

                ALL_RECORDS.extend(records)
                SUMMARIES.append(summary)

                log(
                    f"Result: throughput={summary['throughput_rps']} req/s, "
                    f"P50={summary['p50_ms']} ms, "
                    f"P95={summary['p95_ms']} ms, "
                    f"P99={summary['p99_ms']} ms, "
                    f"error_rate={summary['error_rate_pct']}%, "
                    f"cache_hit_rate={summary['cache_hit_rate_pct']}%"
                )

    log("")
    log(f"Total requests recorded: {len(ALL_RECORDS)}")
    log("Benchmark completed.")


def main() -> None:
    started = time.perf_counter()

    try:
        asyncio.run(async_main())
    except Exception as exc:
        log(f"ERROR: {exc}")
        raise
    finally:
        elapsed = time.perf_counter() - started
        log(f"Total benchmark elapsed: {elapsed:.3f} s")
        write_outputs()

        RUN_LOG_PATH.write_text(
            "\n".join(LOG_LINES) + "\n",
            encoding="utf-8",
        )

        print(f"Raw requests: {RAW_LOG_PATH}")
        print(f"Summary CSV: {SUMMARY_CSV_PATH}")
        print(f"Summary JSON: {SUMMARY_JSON_PATH}")
        print(f"Run log: {RUN_LOG_PATH}")


if __name__ == "__main__":
    main()