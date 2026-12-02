#!/usr/bin/env python3
"""Prepare a deterministic, event-time ordered weekly replay input."""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

import duckdb


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--expected-sha256", required=True)
    parser.add_argument("--chunk-size", type=int, default=10000)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if not args.source.is_file():
        raise FileNotFoundError(args.source)
    if args.chunk_size <= 0:
        raise ValueError("chunk size must be positive")
    if args.output_dir.exists():
        raise FileExistsError(f"refusing existing output directory: {args.output_dir}")
    start = datetime.fromisoformat(args.start)
    end = datetime.fromisoformat(args.end)
    if start >= end:
        raise ValueError("start must be before end")

    actual_sha = sha256_file(args.source)
    if actual_sha.lower() != args.expected_sha256.lower():
        raise ValueError(f"source SHA-256 mismatch: {actual_sha}")

    args.output_dir.mkdir(parents=True)
    connection = duckdb.connect()
    source_sql = str(args.source)
    summary = connection.execute(
        """
        SELECT
            COUNT(*) AS row_count,
            MIN(event_datetime) AS min_event_datetime,
            MAX(event_datetime) AS max_event_datetime,
            COUNT(DISTINCT trip_id) AS distinct_trip_ids,
            SUM(event_datetime IS NULL) AS null_event_datetime,
            SUM(request_datetime IS NULL) AS null_request_datetime
        FROM read_parquet(?)
        WHERE event_datetime >= CAST(? AS TIMESTAMP)
          AND event_datetime < CAST(? AS TIMESTAMP)
        """,
        [source_sql, args.start, args.end],
    ).fetchone()
    row_count, min_event, max_event, distinct_ids, null_event, null_request = summary
    if row_count == 0:
        raise ValueError("selected period has no events")
    if row_count != distinct_ids or null_event or null_request:
        raise ValueError("subset uniqueness/null gate failed")

    query = connection.execute(
        """
        SELECT trip_id, pickup_zone_id, event_datetime, request_datetime
        FROM read_parquet(?)
        WHERE event_datetime >= CAST(? AS TIMESTAMP)
          AND event_datetime < CAST(? AS TIMESTAMP)
        ORDER BY event_datetime ASC, trip_id ASC
        """,
        [source_sql, args.start, args.end],
    )

    chunk_no = 0
    written = 0
    previous_key: tuple[datetime, int] | None = None
    while True:
        rows = query.fetchmany(args.chunk_size)
        if not rows:
            break
        output = args.output_dir / f"events-{chunk_no:05d}.tsv"
        with output.open("x", encoding="utf-8", newline="") as stream:
            for trip_id, zone, event_time, request_time in rows:
                key = (event_time, trip_id)
                if previous_key is not None and key < previous_key:
                    raise ValueError("ordering gate failed")
                previous_key = key
                stream.write(
                    f"{trip_id}\t{zone}\t{event_time.isoformat(sep=' ')}\t{request_time.isoformat(sep=' ')}\n"
                )
                written += 1
        chunk_no += 1

    if written != row_count:
        raise ValueError(f"written rows {written} != query rows {row_count}")
    manifest = {
        "source_parquet": str(args.source),
        "source_sha256": actual_sha,
        "period": f"{start.date()}..{(end - timedelta(days=1)).date()}",
        "start_event_datetime": args.start,
        "end_event_datetime": args.end,
        "clock_column": "event_datetime",
        "tie_break_column": "trip_id",
        "ordering": ["event_datetime ASC", "trip_id ASC"],
        "row_count": written,
        "distinct_trip_ids": distinct_ids,
        "min_event_datetime": str(min_event),
        "max_event_datetime": str(max_event),
        "null_event_datetime": int(null_event),
        "null_request_datetime": int(null_request),
        "chunk_size": args.chunk_size,
        "chunk_count": chunk_no,
    }
    (args.output_dir / "subset-manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
    )
    checksum_lines = []
    for path in sorted(args.output_dir.iterdir()):
        if path.name == "checksums.sha256":
            continue
        checksum_lines.append(f"{sha256_file(path)}  {path.name}")
    (args.output_dir / "checksums.sha256").write_text(
        "\n".join(checksum_lines) + "\n", encoding="utf-8"
    )
    print(json.dumps(manifest, sort_keys=True))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise
