from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import time
from pathlib import Path

import clickhouse_connect

PROJECT_ROOT = Path(__file__).resolve().parent.parent

SQL_DIR = PROJECT_ROOT / "sql"
PROFILE_PATH = PROJECT_ROOT / "docs" / "evidence" / "day03" / "data_profile.json"
DAY3_DAILY_PATH = PROJECT_ROOT / "docs" / "evidence" / "day03" / "daily_counts.csv"
DAY3_BEHAVIOR_PATH = PROJECT_ROOT / "docs" / "evidence" / "day03" / "behavior_counts.csv"
PARQUET_LOCAL = PROJECT_ROOT / "data" / "processed" / "taobao_clean.parquet"

EVIDENCE_DIR = PROJECT_ROOT / "docs" / "evidence" / "day05"
LOG_PATH = EVIDENCE_DIR / "day05_import_log.txt"

CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", "8123"))
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "admin")
CLICKHOUSE_PASSWORD = os.getenv(
    "CLICKHOUSE_PASSWORD",
    "clickhouse123",
)

MINIO_ENDPOINT = os.getenv(
    "MINIO_ENDPOINT",
    "http://minio:9000",
)
MINIO_ACCESS_KEY = os.getenv(
    "MINIO_ACCESS_KEY",
    "minioadmin",
)
MINIO_SECRET_KEY = os.getenv(
    "MINIO_SECRET_KEY",
    "minioadmin123",
)

LAKE_KEY = (
    "taobao/dt=2017-11-25_2017-12-03/batch=taobao_1of40_v2/"
    "taobao_clean.parquet"
)
S3_URL = f"{MINIO_ENDPOINT}/lake-zone/{LAKE_KEY}"
S3_SOURCE = (
    f"s3('{S3_URL}', "
    f"'{MINIO_ACCESS_KEY}', "
    f"'{MINIO_SECRET_KEY}', "
    f"'Parquet')"
)

SQL_FILES = [
    SQL_DIR / "01_create_fact_user_behavior.sql",
    SQL_DIR / "02_create_ingestion_manifest.sql",
    SQL_DIR / "03_create_agg_item_daily.sql",
]

LOG_LINES: list[str] = []


def log(message: str) -> None:
    print(message)
    LOG_LINES.append(message)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()

    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def scalar(client, sql: str):
    return client.query(sql).result_rows[0][0]


def save_result(result, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("w", newline="", encoding="utf-8-sig") as file:
        writer = csv.writer(file)
        writer.writerow(result.column_names)
        writer.writerows(result.result_rows)


def read_expected_counts(path: Path) -> dict[str, int]:
    counts: dict[str, int] = {}

    with path.open("r", newline="", encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)

        for row in reader:
            counts[str(row[reader.fieldnames[0]])] = int(
                row[reader.fieldnames[1]]
            )

    return counts


def timed_query(client, name: str, sql: str):
    start = time.perf_counter()
    result = client.query(sql)
    elapsed_ms = (time.perf_counter() - start) * 1000

    return result, {
        "query_name": name,
        "elapsed_ms": round(elapsed_ms, 3),
        "rows_returned": len(result.result_rows),
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Day 5 ClickHouse modeling and MinIO Parquet import"
    )
    parser.add_argument(
        "--reload",
        action="store_true",
        help="Truncate the three Day 5 tables before importing again",
    )
    args = parser.parse_args()

    for required in [
        PROFILE_PATH,
        DAY3_DAILY_PATH,
        DAY3_BEHAVIOR_PATH,
        PARQUET_LOCAL,
        *SQL_FILES,
    ]:
        if not required.exists():
            raise FileNotFoundError(f"Required file not found: {required}")

    profile = json.loads(PROFILE_PATH.read_text(encoding="utf-8"))
    expected_rows = int(profile["output_rows"])
    batch_id = str(profile["batch_id"])
    parquet_sha256 = sha256_file(PARQUET_LOCAL)

    expected_daily = read_expected_counts(DAY3_DAILY_PATH)
    expected_behavior = read_expected_counts(DAY3_BEHAVIOR_PATH)

    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)

    log(f"Expected rows: {expected_rows}")
    log(f"Batch ID: {batch_id}")
    log(f"Parquet SHA256: {parquet_sha256}")
    log(f"MinIO source: {S3_URL}")

    client = clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
    )

    query_metrics: list[dict[str, object]] = []
    import_metric: dict[str, object] | None = None
    agg_metric: dict[str, object] | None = None

    try:
        client.command("CREATE DATABASE IF NOT EXISTS bigdata")
        log("Database ready: bigdata")

        for sql_file in SQL_FILES:
            sql = sql_file.read_text(encoding="utf-8").strip()
            sql = sql.rstrip(";")
            client.command(sql)
            log(f"DDL executed: {sql_file.name}")

        if args.reload:
            for table in [
                "agg_item_daily",
                "ingestion_manifest",
                "fact_user_behavior",
            ]:
                client.command(
                    f"TRUNCATE TABLE IF EXISTS bigdata.{table}"
                )
                log(f"Table truncated: bigdata.{table}")

        fact_count = int(
            scalar(client, "SELECT count() FROM bigdata.fact_user_behavior")
        )
        log(f"Fact rows before import: {fact_count}")

        if fact_count == 0:
            null_source_fields = int(
                scalar(
                    client,
                    f"""
                    SELECT countIf(
                        event_id IS NULL
                        OR user_id IS NULL
                        OR item_id IS NULL
                        OR category_id IS NULL
                        OR behavior_type IS NULL
                        OR event_time IS NULL
                        OR event_date IS NULL
                        OR batch_id IS NULL
                        OR source_row IS NULL
                    )
                    FROM {S3_SOURCE}
                    """,
                )
            )

            if null_source_fields > 0:
                raise RuntimeError(
                    "MinIO Parquet contains rows with NULL required fields: "
                    f"{null_source_fields}"
                )

            log("Source null-field validation: 0 rows")

            import_sql = f"""
            INSERT INTO bigdata.fact_user_behavior
            (
                event_id,
                user_id,
                item_id,
                category_id,
                behavior_type,
                event_time,
                event_date,
                batch_id,
                source_row
            )
            SELECT
                toUInt64(assumeNotNull(event_id)),
                toUInt64(assumeNotNull(user_id)),
                toUInt64(assumeNotNull(item_id)),
                toUInt64(assumeNotNull(category_id)),
                assumeNotNull(behavior_type),
                assumeNotNull(
                    parseDateTime64BestEffort(
                        formatDateTime(
                            toDateTime64(event_time, 6),
                            '%Y-%m-%d %H:%i:%s.%f'
                        ),
                        6,
                        'Asia/Shanghai'
                    )
                ),
                toDate(assumeNotNull(event_date)),
                assumeNotNull(batch_id),
                toUInt64(assumeNotNull(source_row))
            FROM s3(
                '{S3_URL}',
                '{MINIO_ACCESS_KEY}',
                '{MINIO_SECRET_KEY}',
                'Parquet'
            )
            WHERE event_id IS NOT NULL
              AND user_id IS NOT NULL
              AND item_id IS NOT NULL
              AND category_id IS NOT NULL
              AND behavior_type IS NOT NULL
              AND event_time IS NOT NULL
              AND event_date IS NOT NULL
              AND batch_id IS NOT NULL
              AND source_row IS NOT NULL
            """

            start = time.perf_counter()
            client.command(import_sql)
            elapsed_ms = (time.perf_counter() - start) * 1000

            import_metric = {
                "query_name": "import_from_minio_s3",
                "elapsed_ms": round(elapsed_ms, 3),
                "rows_returned": 0,
            }
            query_metrics.append(import_metric)
            log(
                f"Imported from MinIO in {elapsed_ms:.2f} ms"
            )
        elif fact_count != expected_rows:
            raise RuntimeError(
                "Fact table is not empty and row count is unexpected. "
                f"Current={fact_count}, expected={expected_rows}. "
                "Use --reload to rebuild Day 5 tables."
            )
        else:
            log("Fact table already contains the expected rows. Import skipped.")

        fact_count = int(
            scalar(client, "SELECT count() FROM bigdata.fact_user_behavior")
        )

        if fact_count != expected_rows:
            raise RuntimeError(
                f"Fact row count mismatch: {fact_count} != {expected_rows}"
            )

        if import_metric is not None:
            import_metric["rows_returned"] = fact_count

        log(f"Fact rows after import: {fact_count}")

        manifest_count = int(
            scalar(
                client,
                f"""
                SELECT count()
                FROM bigdata.ingestion_manifest
                WHERE batch_id = '{batch_id}'
                """,
            )
        )

        if manifest_count == 0:
            client.insert(
                table="ingestion_manifest",
                database="bigdata",
                data=[
                    (
                        batch_id,
                        "lake-zone",
                        LAKE_KEY,
                        expected_rows,
                        parquet_sha256,
                        fact_count,
                        "success",
                    )
                ],
                column_names=[
                    "batch_id",
                    "object_bucket",
                    "object_key",
                    "row_count",
                    "sha256",
                    "imported_rows",
                    "status",
                ],
            )
            log("Manifest row inserted.")
        else:
            log("Manifest row already exists.")

        agg_count = int(
            scalar(client, "SELECT count() FROM bigdata.agg_item_daily")
        )

        multi_category_item_count = int(
            scalar(
                client,
                """
                SELECT count()
                FROM
                (
                    SELECT item_id
                    FROM bigdata.fact_user_behavior
                    GROUP BY item_id
                    HAVING uniqExact(category_id) > 1
                )
                """,
            )
        )

        if multi_category_item_count > 0:
            raise RuntimeError(
                "Items with multiple category_id values found: "
                f"{multi_category_item_count}"
            )

        log(
            "Category consistency check: 0 items with multiple categories"
        )

        if agg_count == 0 or args.reload:
            agg_sql = """
            INSERT INTO bigdata.agg_item_daily
            (
                event_date,
                item_id,
                category_id,
                pv,
                fav,
                cart,
                buy,
                total,
                batch_id
            )
            SELECT
                event_date,
                item_id,
                min(category_id) AS category_id,
                countIf(behavior_type = 'pv') AS pv,
                countIf(behavior_type = 'fav') AS fav,
                countIf(behavior_type = 'cart') AS cart,
                countIf(behavior_type = 'buy') AS buy,
                count() AS total,
                min(batch_id) AS batch_id
            FROM bigdata.fact_user_behavior
            GROUP BY event_date, item_id
            """

            start = time.perf_counter()
            client.command(agg_sql)
            elapsed_ms = (time.perf_counter() - start) * 1000

            agg_metric = {
                "query_name": "build_agg_item_daily",
                "elapsed_ms": round(elapsed_ms, 3),
                "rows_returned": 0,
            }
            query_metrics.append(agg_metric)
            log(
                f"agg_item_daily built in {elapsed_ms:.2f} ms"
            )
        else:
            log("agg_item_daily already has rows. Build skipped.")

        daily_result, daily_metric = timed_query(
            client,
            "daily_counts",
            """
            SELECT event_date, count() AS event_count
            FROM bigdata.fact_user_behavior
            GROUP BY event_date
            ORDER BY event_date
            """,
        )
        query_metrics.append(daily_metric)
        save_result(daily_result, EVIDENCE_DIR / "daily_counts_clickhouse.csv")

        actual_daily = {
            str(row[0]): int(row[1]) for row in daily_result.result_rows
        }

        if actual_daily != expected_daily:
            raise RuntimeError(
                f"Daily counts mismatch. Expected={expected_daily}, "
                f"actual={actual_daily}"
            )

        log("Daily counts match Day 3 evidence.")

        behavior_result, behavior_metric = timed_query(
            client,
            "behavior_counts",
            """
            SELECT behavior_type, count() AS event_count
            FROM bigdata.fact_user_behavior
            GROUP BY behavior_type
            ORDER BY behavior_type
            """,
        )
        query_metrics.append(behavior_metric)
        save_result(
            behavior_result,
            EVIDENCE_DIR / "behavior_counts_clickhouse.csv",
        )

        actual_behavior = {
            str(row[0]): int(row[1]) for row in behavior_result.result_rows
        }

        if actual_behavior != expected_behavior:
            raise RuntimeError(
                f"Behavior counts mismatch. Expected={expected_behavior}, "
                f"actual={actual_behavior}"
            )

        log("Behavior counts match Day 3 evidence.")

        top20_result, top20_metric = timed_query(
            client,
            "top20_items",
            """
            SELECT
                item_id,
                sum(total) AS event_count
            FROM bigdata.agg_item_daily
            GROUP BY item_id
            ORDER BY event_count DESC
            LIMIT 20
            """,
        )
        query_metrics.append(top20_metric)
        save_result(top20_result, EVIDENCE_DIR / "top20_items_clickhouse.csv")

        partition_count = int(
            scalar(
                client,
                """
                SELECT uniqExact(partition)
                FROM system.parts
                WHERE database = 'bigdata'
                  AND table = 'fact_user_behavior'
                  AND active = 1
                """,
            )
        )
        log(f"Fact partition count: {partition_count}")

        storage_result, storage_metric = timed_query(
            client,
            "table_storage",
            """
            SELECT
                table,
                sum(rows) AS rows,
                sum(bytes_on_disk) AS compressed_bytes,
                sum(data_uncompressed_bytes) AS uncompressed_bytes
            FROM system.parts
            WHERE database = 'bigdata'
              AND active = 1
            GROUP BY table
            ORDER BY table
            """,
        )
        query_metrics.append(storage_metric)
        save_result(storage_result, EVIDENCE_DIR / "table_storage.csv")

        manifest_result, manifest_metric = timed_query(
            client,
            "manifest_rows",
            """
            SELECT
                batch_id,
                object_bucket,
                object_key,
                row_count,
                sha256,
                imported_rows,
                imported_at,
                status
            FROM bigdata.ingestion_manifest
            ORDER BY imported_at DESC
            """,
        )
        query_metrics.append(manifest_metric)
        save_result(manifest_result, EVIDENCE_DIR / "ingestion_manifest.csv")

        describe_result, describe_metric = timed_query(
            client,
            "describe_fact",
            "DESCRIBE TABLE bigdata.fact_user_behavior",
        )
        query_metrics.append(describe_metric)
        save_result(
            describe_result,
            EVIDENCE_DIR / "fact_user_behavior_schema.csv",
        )

        agg_count = int(
            scalar(client, "SELECT count() FROM bigdata.agg_item_daily")
        )

        if agg_metric is not None:
            agg_metric["rows_returned"] = agg_count

        with (EVIDENCE_DIR / "query_metrics.csv").open(
            "w",
            newline="",
            encoding="utf-8-sig",
        ) as file:
            writer = csv.DictWriter(
                file,
                fieldnames=[
                    "query_name",
                    "elapsed_ms",
                    "rows_returned",
                ],
            )
            writer.writeheader()
            writer.writerows(query_metrics)

        log(f"agg_item_daily rows: {agg_count}")
        log("All Day 5 verification checks passed.")

    except Exception as exc:
        log(f"ERROR: {exc}")
        raise
    finally:
        client.close()

        LOG_PATH.write_text(
            "\n".join(LOG_LINES) + "\n",
            encoding="utf-8",
        )
        print(f"Evidence log: {LOG_PATH}")


if __name__ == "__main__":
    main()
