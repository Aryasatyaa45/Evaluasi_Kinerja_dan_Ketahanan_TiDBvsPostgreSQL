#!/usr/bin/env python3
"""Run concurrent read queries against an isolated replay target."""
from __future__ import annotations

import argparse
import json
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", choices=("tidb", "postgres"), required=True)
    parser.add_argument("--target-table", required=True)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--duration", type=float, default=75.0)
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--timeout", type=float, default=30.0)
    return parser.parse_args()


def sql_for(engine: str, table: str) -> str:
    bucket = "DATE_FORMAT(event_datetime, '%Y-%m-%d %H:00:00')" if engine == "tidb" else "to_char(date_trunc('hour', event_datetime), 'YYYY-MM-DD HH24:00:00')"
    return (
        f"SELECT pickup_zone_id, {bucket} AS event_hour, COUNT(*) AS trip_count, "
        "MIN(request_datetime) AS earliest_request_datetime "
        f"FROM public.{table} GROUP BY pickup_zone_id, event_hour ORDER BY pickup_zone_id, event_hour"
    )


def query(engine: str, sql: str, timeout: float) -> tuple[str, str]:
    if engine == "tidb":
        command = ["mysql", "--batch", "--raw", "--skip-column-names", "-h", "127.0.0.1", "-P", "4400", "-u", "root", "fhvhv", "-e", "SET SESSION tidb_allow_tiflash_cop=ON; SET SESSION tidb_isolation_read_engines='tiflash'; " + sql]
    else:
        command = ["docker", "exec", "-i", "skripsi-postgres", "psql", "-X", "-At", "-F", "|", "-v", "ON_ERROR_STOP=1", "-U", "skripsi", "-d", "fhvhv", "-c", sql]
    result = subprocess.run(command, capture_output=True, text=True, timeout=timeout, check=True)
    return result.stdout, result.stderr


def last_frontier(path: Path, received_at: datetime) -> str | None:
    if not path.exists():
        return None
    try:
        records = [
            json.loads(line)
            for line in path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        eligible = []
        for record in records:
            committed_at = record.get("committed_at_utc")
            if not committed_at:
                continue
            committed_time = datetime.fromisoformat(
                committed_at.replace("Z", "+00:00")
            )
            if committed_time <= received_at:
                eligible.append(record)
        return eligible[-1]["frontier_event_datetime"] if eligible else None
    except (OSError, json.JSONDecodeError, KeyError, TypeError, ValueError):
        return None


def worker(args: argparse.Namespace, client_id: int, sql: str) -> dict[str, int]:
    output = args.run_dir / "raw" / f"query-client-{client_id:02d}.jsonl"
    frontier = args.run_dir / "raw" / "replay-frontier.jsonl"
    output.parent.mkdir(parents=True, exist_ok=True)
    start = time.monotonic()
    query_id = 0
    successes = 0
    failures = 0
    with output.open("x", encoding="utf-8") as stream:
        while time.monotonic() - start < args.duration:
            scheduled = start + query_id * args.interval
            delay = scheduled - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            sent = datetime.now(timezone.utc)
            event: dict[str, object] = {
                "client_id": client_id,
                "query_id": query_id,
                "sent_at_utc": sent.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            }
            try:
                stdout, _ = query(args.engine, sql, args.timeout)
                received = datetime.now(timezone.utc)
                rows = [line for line in stdout.splitlines() if line]
                request_values = []
                for line in rows:
                    fields = line.split("\t" if args.engine == "tidb" else "|")
                    if fields and fields[-1]:
                        request_values.append(fields[-1])
                earliest = min(request_values) if request_values else None
                event.update({
                    "received_at_utc": received.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
                    "latency_ms": round((received - sent).total_seconds() * 1000, 3),
                    "status": "success",
                    "rows_returned": len(rows),
                    "earliest_request_datetime_in_result": earliest,
                    "replay_frontier_event_datetime": last_frontier(frontier, received),
                })
                if earliest and event["replay_frontier_event_datetime"]:
                    event["staleness_effective_seconds"] = round((datetime.fromisoformat(event["replay_frontier_event_datetime"]) - datetime.fromisoformat(earliest)).total_seconds(), 3)
                successes += 1
            except subprocess.CalledProcessError as exc:
                event.update({"received_at_utc": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"), "status": "error", "error_type": "database", "error_message": (exc.stderr or str(exc))[:4000]})
                failures += 1
            except subprocess.TimeoutExpired as exc:
                event.update({"received_at_utc": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"), "status": "error", "error_type": "timeout", "error_message": str(exc)})
                failures += 1
            except (OSError, ValueError, TypeError) as exc:
                event.update({"received_at_utc": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"), "status": "error", "error_type": "client", "error_message": str(exc)})
                failures += 1
            stream.write(json.dumps(event, sort_keys=True) + "\n")
            stream.flush()
            query_id += 1
    return {"client_id": client_id, "successes": successes, "failures": failures}


def main() -> int:
    args = parse_args()
    if args.clients <= 0 or args.interval <= 0 or args.duration <= 0:
        raise ValueError("clients, interval, and duration must be positive")
    args.run_dir.mkdir(parents=True, exist_ok=True)
    (args.run_dir / "raw").mkdir(exist_ok=True)
    sql = sql_for(args.engine, args.target_table)
    (args.run_dir / "query.sql").write_text(sql + "\n", encoding="utf-8")
    with ThreadPoolExecutor(max_workers=args.clients) as pool:
        results = list(pool.map(lambda client: worker(args, client, sql), range(1, args.clients + 1)))
    summary = {"clients": results, "engine": args.engine, "duration_seconds": args.duration, "interval_seconds": args.interval}
    (args.run_dir / "query-summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())