#!/usr/bin/env python3
"""Replay ordered TSV events into an isolated database target."""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

IDENTIFIER = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
FORBIDDEN = {"trips", "trips_hourly"}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", choices=("tidb", "postgres"), required=True)
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--target-table", required=True)
    parser.add_argument("--compression", type=int, choices=(650, 1300, 1950), required=True)
    parser.add_argument("--max-events", type=int)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--precreated-target", action="store_true")
    return parser.parse_args()


def validate_target(name: str) -> None:
    if not IDENTIFIER.fullmatch(name) or name in FORBIDDEN or name.startswith("trips_"):
        raise ValueError(f"unsafe or forbidden target table: {name}")


def parse_row(line: str) -> tuple[int, int, datetime, datetime]:
    fields = line.rstrip("\n").split("\t")
    if len(fields) != 4:
        raise ValueError(f"expected four TSV fields, got {len(fields)}")
    return int(fields[0]), int(fields[1]), datetime.fromisoformat(fields[2]), datetime.fromisoformat(fields[3])


def run_command(command: list[str], *, stdin=None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(command, stdin=stdin, text=True, capture_output=True, check=True)


def create_target(engine: str, table: str) -> None:
    sql = (
        f"CREATE TABLE htap_experiment.{table} ("
        "trip_id BIGINT PRIMARY KEY, "
        "pickup_zone_id INT NOT NULL, "
        "event_datetime TIMESTAMP NOT NULL, "
        "request_datetime TIMESTAMP NOT NULL)"
    )
    if engine == "tidb":
        run_command(["mysql", "--batch", "--raw", "-h", "127.0.0.1", "-P", "4400", "-u", "root", "htap_experiment", "-e", sql])
    else:
        run_command(["docker", "exec", "-i", "skripsi-postgres", "psql", "-X", "-v", "ON_ERROR_STOP=1", "-U", "skripsi", "-d", "htap_experiment", "-c", sql])


def target_exists(engine: str, table: str) -> bool:
    sql = f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='htap_experiment' AND table_name='{table}'"
    if engine == "tidb":
        result = run_command(["mysql", "--batch", "--skip-column-names", "-h", "127.0.0.1", "-P", "4400", "-u", "root", "htap_experiment", "-e", sql])
    else:
        result = run_command(["docker", "exec", "-i", "skripsi-postgres", "psql", "-X", "-At", "-U", "skripsi", "-d", "htap_experiment", "-c", sql])
    return result.stdout.strip() != "0"


def load_file(engine: str, table: str, path: Path) -> None:
    if engine == "tidb":
        sql = (
            f"LOAD DATA LOCAL INFILE '{path}' INTO TABLE htap_experiment.{table} "
            "FIELDS TERMINATED BY '\\t' LINES TERMINATED BY '\\n' "
            "(trip_id, pickup_zone_id, event_datetime, request_datetime)"
        )
        run_command(["mysql", "--local-infile=1", "--batch", "--raw", "-h", "127.0.0.1", "-P", "4400", "-u", "root", "htap_experiment", "-e", sql])
    else:
        copy_sql = f"\\copy htap_experiment.{table} (trip_id, pickup_zone_id, event_datetime, request_datetime) FROM STDIN WITH (FORMAT text, DELIMITER E'\\t')"
        with path.open("rb") as stream:
            subprocess.run(["docker", "exec", "-i", "skripsi-postgres", "psql", "-X", "-v", "ON_ERROR_STOP=1", "-U", "skripsi", "-d", "htap_experiment", "-c", copy_sql], stdin=stream, text=False, capture_output=True, check=True)


def iter_batches(input_dir: Path):
    for path in sorted(input_dir.glob("events-*.tsv")):
        with path.open("r", encoding="utf-8") as stream:
            rows = []
            for line in stream:
                rows.append((line, parse_row(line)))
            if rows:
                yield path, rows


def main() -> int:
    args = parse_args()
    validate_target(args.target_table)
    if not args.input_dir.is_dir():
        raise FileNotFoundError(args.input_dir)
    if args.run_dir.exists() and any(args.run_dir.iterdir()):
        args.run_dir.mkdir(parents=True, exist_ok=True)
    else:
        args.run_dir.mkdir(parents=True, exist_ok=True)
    raw_dir = args.run_dir / "raw"
    raw_dir.mkdir(exist_ok=True)
    frontier_path = raw_dir / "replay-frontier.jsonl"
    if frontier_path.exists():
        raise FileExistsError(frontier_path)

    total = 0
    first_event: datetime | None = None
    previous_key: tuple[datetime, int] | None = None
    wall_start = time.monotonic()
    status = "success"
    try:
        if not args.dry_run:
            if args.precreated_target:
                if not target_exists(args.engine, args.target_table):
                    raise RuntimeError(f"precreated target missing: {args.target_table}")
            else:
                if target_exists(args.engine, args.target_table):
                    raise RuntimeError(f"target already exists: {args.target_table}")
                create_target(args.engine, args.target_table)
        with frontier_path.open("x", encoding="utf-8") as frontier:
            for path, rows in iter_batches(args.input_dir):
                if args.max_events is not None and total >= args.max_events:
                    break
                selected = rows if args.max_events is None else rows[: args.max_events - total]
                if not selected:
                    break
                first_event = first_event or selected[0][1][2]
                for _, row in selected:
                    trip_id, _, event_time, _ = row
                    key = (event_time, trip_id)
                    if previous_key is not None and key < previous_key:
                        raise ValueError("input order is not monotonic")
                    previous_key = key
                last_event = selected[-1][1][2]
                committed_at_utc = None
                planned_elapsed = (last_event - first_event).total_seconds() / args.compression
                if not args.dry_run:
                    delay = planned_elapsed - (time.monotonic() - wall_start)
                    if delay > 0:
                        time.sleep(delay)
                    load_file(args.engine, args.target_table, Path(path))
                    committed_at_utc = datetime.now(timezone.utc).isoformat()
                actual_elapsed = time.monotonic() - wall_start
                total += len(selected)
                frontier.write(json.dumps({
                    "batch_file": path.name,
                    "committed_rows": total,
                    "committed_at_utc": committed_at_utc,
                    "frontier_event_datetime": last_event.isoformat(sep=" "),
                    "planned_elapsed_seconds": planned_elapsed,
                    "actual_elapsed_seconds": actual_elapsed,
                    "replay_lag_seconds": actual_elapsed - planned_elapsed,
                    "dry_run": args.dry_run,
                }, sort_keys=True) + "\n")
                frontier.flush()
                if args.max_events is not None and total >= args.max_events:
                    break
        (args.run_dir / "STATUS.md").write_text(f"status={status}\nrows={total}\n", encoding="utf-8")
        print(json.dumps({"status": status, "rows": total, "target_table": args.target_table, "dry_run": args.dry_run}))
        return 0
    except Exception as exc:
        status = "failed"
        (args.run_dir / "STATUS.md").write_text(f"status={status}\nrows={total}\nerror={exc}\n", encoding="utf-8")
        raise


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise
