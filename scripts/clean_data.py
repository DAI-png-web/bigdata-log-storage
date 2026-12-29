from __future__ import annotations

import argparse
import gzip
import json
from pathlib import Path

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_INPUT = PROJECT_ROOT / "data" / "raw" / "taobao" / "UserBehavior.csv"
DEFAULT_OUTPUT = PROJECT_ROOT / "data" / "processed" / "taobao_clean.parquet"
EVIDENCE_DIR = PROJECT_ROOT / "docs" / "evidence" / "day03"

SOURCE_COLUMNS = [
    "user_id",
    "item_id",
    "category_id",
    "behavior_type",
    "timestamp",
]

NUMERIC_COLUMNS = [
    "user_id",
    "item_id",
    "category_id",
    "timestamp",
]

VALID_BEHAVIORS = {"pv", "fav", "cart", "buy"}
CHUNK_SIZE = 500_000

VALID_TIME_START = pd.Timestamp("2017-11-25 00:00:00")
VALID_TIME_END_EXCLUSIVE = pd.Timestamp("2017-12-04 00:00:00")


def detect_header(path: Path) -> bool:
    if path.name.lower().endswith(".gz"):
        opener = gzip.open
    else:
        opener = open

    with opener(path, "rt", encoding="utf-8-sig", errors="ignore") as file:
        first_line = file.readline().strip().lower()

    return "user_id" in first_line and "item_id" in first_line


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Sample and clean Tianchi Taobao UserBehavior data"
    )
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--take-every", type=int, default=40)
    args = parser.parse_args()

    input_path: Path = args.input
    output_path: Path = args.output

    if not input_path.exists():
        raise FileNotFoundError(f"Input file not found: {input_path}")

    if args.take_every < 1:
        raise ValueError("--take-every must be greater than or equal to 1")

    has_header = detect_header(input_path)

    read_kwargs = {
        "chunksize": CHUNK_SIZE,
        "encoding": "utf-8-sig",
        "low_memory": False,
    }

    if has_header:
        read_kwargs["header"] = 0
    else:
        read_kwargs["header"] = None
        read_kwargs["names"] = SOURCE_COLUMNS

    sampled_parts = []
    raw_rows = 0

    print(f"Reading: {input_path}")
    print(f"Header detected: {has_header}")
    print(f"Sampling rule: keep every {args.take_every}th data row")

    reader = pd.read_csv(input_path, **read_kwargs)

    for chunk in reader:
        chunk.columns = [str(col).strip().lower() for col in chunk.columns]

        missing_columns = [
            column for column in SOURCE_COLUMNS if column not in chunk.columns
        ]
        if missing_columns:
            raise ValueError(f"Missing columns: {missing_columns}")

        chunk = chunk[SOURCE_COLUMNS].copy()
        chunk_rows = len(chunk)

        positions = np.arange(
            raw_rows + 1,
            raw_rows + chunk_rows + 1,
            dtype=np.int64,
        )

        mask = (positions % args.take_every) == 0

        if mask.any():
            sampled_chunk = chunk.loc[mask].copy()
            sampled_chunk["source_row"] = positions[mask]
            sampled_parts.append(sampled_chunk)

        raw_rows += chunk_rows

    if not sampled_parts:
        raise RuntimeError("No rows were sampled. Check the input file.")

    sampled = pd.concat(sampled_parts, ignore_index=True)
    sampled_rows = len(sampled)

    for column in NUMERIC_COLUMNS:
        sampled[column] = pd.to_numeric(sampled[column], errors="coerce")

    sampled["behavior_type"] = (
        sampled["behavior_type"]
        .astype("string")
        .str.strip()
        .str.lower()
        .fillna("")
    )

    invalid_mask = (
        sampled["user_id"].isna()
        | sampled["item_id"].isna()
        | sampled["category_id"].isna()
        | sampled["timestamp"].isna()
        | (sampled["user_id"] <= 0)
        | (sampled["item_id"] <= 0)
        | (sampled["category_id"] < 0)
        | (sampled["timestamp"] <= 0)
        | ~sampled["behavior_type"].isin(VALID_BEHAVIORS)
    )

    invalid_removed = int(invalid_mask.sum())
    cleaned = sampled.loc[~invalid_mask].copy()

    for column in NUMERIC_COLUMNS:
        cleaned[column] = cleaned[column].astype("int64")

    before_deduplication = len(cleaned)
    cleaned = cleaned.drop_duplicates(
        subset=SOURCE_COLUMNS,
        keep="first",
    )
    duplicate_removed = before_deduplication - len(cleaned)

    cleaned = cleaned.sort_values(
        [
            "timestamp",
            "user_id",
            "item_id",
            "category_id",
            "behavior_type",
        ],
        kind="mergesort",
    ).reset_index(drop=True)

    event_time = (
        pd.to_datetime(
            cleaned["timestamp"],
            unit="s",
            utc=True,
            errors="coerce",
        )
        .dt.tz_convert("Asia/Shanghai")
        .dt.tz_localize(None)
    )

    valid_time_mask = (
        event_time.notna()
        & (event_time >= VALID_TIME_START)
        & (event_time < VALID_TIME_END_EXCLUSIVE)
    )

    out_of_range_removed = int((~valid_time_mask).sum())

    cleaned = cleaned.loc[valid_time_mask].reset_index(drop=True)
    event_time = event_time.loc[valid_time_mask].reset_index(drop=True)

    if cleaned.empty:
        raise RuntimeError("No valid rows remain after cleaning.")

    batch_id = f"taobao_1of{args.take_every}_v2"

    output = pd.DataFrame(
        {
            "event_id": np.arange(1, len(cleaned) + 1, dtype=np.int64),
            "user_id": cleaned["user_id"],
            "item_id": cleaned["item_id"],
            "category_id": cleaned["category_id"],
            "behavior_type": cleaned["behavior_type"].astype(str),
            "event_time": event_time,
            "event_date": event_time.dt.date,
            "batch_id": batch_id,
            "source_row": cleaned["source_row"].astype("int64"),
        }
    )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)

    output.to_parquet(
        output_path,
        index=False,
        compression="zstd",
    )

    behavior_counts = (
        output["behavior_type"]
        .value_counts()
        .rename_axis("behavior_type")
        .reset_index(name="count")
    )

    behavior_counts.to_csv(
        EVIDENCE_DIR / "behavior_counts.csv",
        index=False,
        encoding="utf-8-sig",
    )

    daily_counts = (
        output.assign(event_date=output["event_date"].astype(str))
        .groupby("event_date")
        .size()
        .reset_index(name="count")
    )

    daily_counts.to_csv(
        EVIDENCE_DIR / "daily_counts.csv",
        index=False,
        encoding="utf-8-sig",
    )

    item_counts = output["item_id"].value_counts()
    user_counts = output["user_id"].value_counts()

    top_items = (
        item_counts.head(100)
        .rename_axis("item_id")
        .reset_index(name="count")
    )

    top_items.to_csv(
        EVIDENCE_DIR / "top100_items.csv",
        index=False,
        encoding="utf-8-sig",
    )

    output.head(100).to_csv(
        EVIDENCE_DIR / "taobao_clean_sample.csv",
        index=False,
        encoding="utf-8-sig",
    )

    stats = {
        "source": "Tianchi Dataset 649 - Taobao UserBehavior",
        "input_file": str(input_path),
        "raw_rows": int(raw_rows),
        "sampling_rule": f"keep every {args.take_every}th data row",
        "sampled_rows": int(sampled_rows),
        "invalid_rows_removed": int(invalid_removed),
        "duplicates_removed": int(duplicate_removed),
        "out_of_range_timestamps_removed": int(out_of_range_removed),
        "valid_time_range": "2017-11-25 00:00:00 to 2017-12-03 23:59:59",
        "event_timezone": "Asia/Shanghai",
        "output_rows": int(len(output)),
        "unique_users": int(output["user_id"].nunique()),
        "unique_items": int(output["item_id"].nunique()),
        "unique_categories": int(output["category_id"].nunique()),
        "min_event_time": output["event_time"].min().isoformat(),
        "max_event_time": output["event_time"].max().isoformat(),
        "top20_item_share": round(
            float(item_counts.head(20).sum() / len(output)),
            6,
        ),
        "top20_user_share": round(
            float(user_counts.head(20).sum() / len(output)),
            6,
        ),
        "output_file": str(output_path),
        "output_size_mb": round(
            output_path.stat().st_size / 1024 / 1024,
            2,
        ),
        "parquet_compression": "zstd",
        "batch_id": batch_id,
    }

    profile_path = EVIDENCE_DIR / "data_profile.json"

    profile_path.write_text(
        json.dumps(
            stats,
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )

    print("\nCleaning completed.")
    print(f"Raw rows: {raw_rows}")
    print(f"Sampled rows: {sampled_rows}")
    print(f"Invalid rows removed: {invalid_removed}")
    print(f"Duplicate rows removed: {duplicate_removed}")
    print(f"Out-of-range timestamps removed: {out_of_range_removed}")
    print(f"Final rows: {len(output)}")
    print(f"Unique users: {stats['unique_users']}")
    print(f"Unique items: {stats['unique_items']}")
    print(f"Time range: {stats['min_event_time']} -> {stats['max_event_time']}")
    print(f"Top 20 item share: {stats['top20_item_share']:.2%}")
    print(f"Output file: {output_path}")
    print(f"Output size: {stats['output_size_mb']} MB")
    print(f"Profile: {profile_path}")

    if len(output) < 1_000_000:
        print("WARNING: output has fewer than 1,000,000 rows.")


if __name__ == "__main__":
    main()