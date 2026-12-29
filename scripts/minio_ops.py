from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import tempfile
import urllib.error
import urllib.request
from datetime import timedelta
from pathlib import Path

from minio import Minio

PROJECT_ROOT = Path(__file__).resolve().parent.parent
EVIDENCE_DIR = PROJECT_ROOT / "docs" / "evidence" / "day04"

RAW_SOURCE = PROJECT_ROOT / "data" / "raw" / "taobao" / "UserBehavior.csv"
RAW_SAMPLE = PROJECT_ROOT / "data" / "processed" / "userbehavior_sample_1000.csv"
PARQUET_PATH = PROJECT_ROOT / "data" / "processed" / "taobao_clean.parquet"
PROFILE_PATH = (
    PROJECT_ROOT
    / "docs"
    / "evidence"
    / "day03"
    / "data_profile.json"
)

ENDPOINT = os.getenv("MINIO_ENDPOINT", "127.0.0.1:9000")
ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin123")
SECURE = os.getenv("MINIO_SECURE", "false").lower() == "true"

BUCKET_RAW = "raw-zone"
BUCKET_LAKE = "lake-zone"
BUCKET_PAYLOAD = "payload-zone"

RAW_KEY = (
    "taobao/dt=2017-11-25/batch=taobao_1of40_v2/"
    "userbehavior_sample_1000.csv"
)
LAKE_KEY = (
    "taobao/dt=2017-11-25_2017-12-03/batch=taobao_1of40_v2/"
    "taobao_clean.parquet"
)
PROFILE_KEY = (
    "taobao/_manifests/batch=taobao_1of40_v2/data_profile.json"
)
PAYLOAD_KEY = "taobao/dt=2017-11-25/event_id=1.json"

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


def create_client() -> Minio:
    return Minio(
        ENDPOINT,
        access_key=ACCESS_KEY,
        secret_key=SECRET_KEY,
        secure=SECURE,
    )


def ensure_buckets(client: Minio) -> None:
    for bucket in (BUCKET_RAW, BUCKET_LAKE, BUCKET_PAYLOAD):
        if client.bucket_exists(bucket):
            log(f"Bucket exists: {bucket}")
        else:
            client.make_bucket(bucket)
            log(f"Bucket created: {bucket}")


def ensure_raw_sample() -> None:
    if RAW_SAMPLE.exists():
        log(f"Raw sample exists: {RAW_SAMPLE}")
        return

    if not RAW_SOURCE.exists():
        raise FileNotFoundError(f"Raw file not found: {RAW_SOURCE}")

    RAW_SAMPLE.parent.mkdir(parents=True, exist_ok=True)

    with RAW_SOURCE.open("r", encoding="utf-8-sig", errors="ignore") as src:
        with RAW_SAMPLE.open("w", encoding="utf-8", newline="") as dst:
            for _, line in zip(range(1000), src):
                dst.write(line)

    log(f"Raw sample created: {RAW_SAMPLE}")


def make_large_payload() -> bytes:
    payload = {
        "payload_type": "page_snapshot",
        "event_id": 1,
        "item_id": 812879,
        "note": "synthetic large value for storage experiment",
        "content": "x" * 65536,
    }

    return json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")


def stat_and_log(client: Minio, bucket: str, key: str) -> None:
    obj = client.stat_object(bucket, key)

    log(f"OBJECT bucket={bucket} key={key}")
    log(f"  size={obj.size}")
    log(f"  etag={obj.etag}")
    log(f"  content_type={obj.content_type}")
    log(f"  metadata={dict(obj.metadata or {})}")


def upload_objects(client: Minio) -> None:
    for path in (RAW_SAMPLE, PARQUET_PATH, PROFILE_PATH):
        if not path.exists():
            raise FileNotFoundError(f"Required file not found: {path}")

    raw_hash = sha256_file(RAW_SAMPLE)
    parquet_hash = sha256_file(PARQUET_PATH)

    client.fput_object(
        BUCKET_RAW,
        RAW_KEY,
        str(RAW_SAMPLE),
        content_type="text/csv",
        metadata={
            "source": "tianchi-649-raw-sample",
            "rows": "1000",
            "sha256": raw_hash,
        },
    )
    log(f"Uploaded: {BUCKET_RAW}/{RAW_KEY}")

    client.fput_object(
        BUCKET_LAKE,
        LAKE_KEY,
        str(PARQUET_PATH),
        content_type="application/vnd.apache.parquet",
        metadata={
            "source": "tianchi-649",
            "batch-id": "taobao_1of40_v2",
            "compression": "zstd",
            "rows": "2502423",
            "sha256": parquet_hash,
        },
        part_size=5 * 1024 * 1024,
        num_parallel_uploads=3,
    )
    log(f"Uploaded with multipart-capable client: {BUCKET_LAKE}/{LAKE_KEY}")

    client.fput_object(
        BUCKET_LAKE,
        PROFILE_KEY,
        str(PROFILE_PATH),
        content_type="application/json",
        metadata={
            "source": "day03-data-profile",
            "batch-id": "taobao_1of40_v2",
        },
    )
    log(f"Uploaded: {BUCKET_LAKE}/{PROFILE_KEY}")

    payload_bytes = make_large_payload()

    client.put_object(
        BUCKET_PAYLOAD,
        PAYLOAD_KEY,
        io.BytesIO(payload_bytes),
        length=len(payload_bytes),
        content_type="application/json",
        metadata={
            "payload-type": "page-snapshot",
            "event-id": "1",
            "synthetic": "true",
        },
    )
    log(
        f"Uploaded large value: {BUCKET_PAYLOAD}/{PAYLOAD_KEY} "
        f"({len(payload_bytes)} bytes)"
    )


def list_objects(client: Minio) -> None:
    for bucket in (BUCKET_RAW, BUCKET_LAKE, BUCKET_PAYLOAD):
        log(f"Listing bucket: {bucket}")

        count = 0
        for obj in client.list_objects(bucket, recursive=True):
            count += 1
            log(
                f"  {obj.object_name} "
                f"size={obj.size} etag={obj.etag}"
            )

        log(f"Object count in {bucket}: {count}")


def verify_objects(client: Minio) -> None:
    stat_and_log(client, BUCKET_RAW, RAW_KEY)
    stat_and_log(client, BUCKET_LAKE, LAKE_KEY)
    stat_and_log(client, BUCKET_LAKE, PROFILE_KEY)
    stat_and_log(client, BUCKET_PAYLOAD, PAYLOAD_KEY)

    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    anonymous_url = (
        f"http://{ENDPOINT}/{BUCKET_RAW}/{RAW_KEY}"
    )

    try:
        with opener.open(anonymous_url, timeout=10) as response:
            log(
                "Anonymous access unexpectedly succeeded: "
                f"HTTP {response.status}"
            )
    except urllib.error.HTTPError as exc:
        log(f"Anonymous access HTTP status: {exc.code} (expected 403)")
    except Exception as exc:
        log(f"Anonymous access check error: {exc}")

    presigned_url = client.presigned_get_object(
        BUCKET_RAW,
        RAW_KEY,
        expires=timedelta(minutes=10),
    )

    with opener.open(presigned_url, timeout=10) as response:
        data = response.read()
        log(
            f"Presigned GET status: {response.status}, "
            f"bytes={len(data)}"
        )

    request = urllib.request.Request(
        presigned_url,
        headers={"Range": "bytes=0-1023"},
    )

    with opener.open(request, timeout=10) as response:
        partial = response.read()
        log(
            f"Range GET status: {response.status}, "
            f"bytes={len(partial)}"
        )

    with tempfile.TemporaryDirectory() as temp_dir:
        downloaded = Path(temp_dir) / "downloaded.parquet"

        client.fget_object(
            BUCKET_LAKE,
            LAKE_KEY,
            str(downloaded),
        )

        source_hash = sha256_file(PARQUET_PATH)
        downloaded_hash = sha256_file(downloaded)
        matched = source_hash == downloaded_hash

        log(f"Source Parquet SHA256: {source_hash}")
        log(f"Downloaded Parquet SHA256: {downloaded_hash}")
        log(f"Download verification: {'MATCH' if matched else 'MISMATCH'}")

        if not matched:
            raise RuntimeError("Downloaded Parquet hash does not match source")


def write_evidence_log() -> None:
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    output = EVIDENCE_DIR / "minio_ops_log.txt"

    output.write_text(
        "\n".join(LOG_LINES) + "\n",
        encoding="utf-8",
    )

    print(f"Evidence log: {output}")


def run_demo() -> None:
    log(f"MinIO endpoint: {ENDPOINT}")
    log(f"Project root: {PROJECT_ROOT}")

    ensure_raw_sample()

    client = create_client()

    ensure_buckets(client)
    upload_objects(client)
    list_objects(client)
    verify_objects(client)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="MinIO Day 4 object storage operations"
    )
    parser.add_argument(
        "command",
        nargs="?",
        default="demo",
        choices=["demo"],
    )
    parser.parse_args()

    try:
        run_demo()
        log("Day 4 MinIO demo completed successfully.")
    except Exception as exc:
        log(f"ERROR: {exc}")
        raise
    finally:
        write_evidence_log()


if __name__ == "__main__":
    main()