"""Periksa replika probe dan jalur baca TiFlash sebelum uji mingguan."""

from __future__ import annotations

import subprocess
import time
from datetime import datetime, timezone

MYSQL = ['mysql', '--batch', '--skip-column-names', '-h', '127.0.0.1',
         '-P', '4400', '-u', 'root']
REPLICA_SQL = ('SELECT CONCAT(REPLICA_COUNT, ":", AVAILABLE, ":", PROGRESS) '
               'FROM information_schema.tiflash_replica WHERE '
               'TABLE_SCHEMA="htap_probe" AND TABLE_NAME="weekly_probe"')
QUERY = ("SET SESSION tidb_allow_tiflash_cop=ON; "
         "SET SESSION tidb_isolation_read_engines='tiflash'; "
         "SELECT /*+ READ_FROM_STORAGE(TIFLASH[weekly_probe]) */ "
         "COUNT(*) FROM htap_probe.weekly_probe")


def run_sql(statement: str, timeout: int = 90) -> str:
    """Jalankan SQL dan tampilkan galat spesifik bila gagal."""
    result = subprocess.run(MYSQL + ['-e', statement], text=True,
                            capture_output=True, check=True, timeout=timeout)
    return result.stdout.strip()


def main() -> None:
    """Tunggu replika siap lalu uji jalur TiFlash tiga kali."""
    deadline = time.monotonic() + 300
    state = ''
    while time.monotonic() < deadline:
        state = run_sql(REPLICA_SQL)
        print(datetime.now(timezone.utc).isoformat(), 'replica', state, flush=True)
        if state == '1:1:1':
            break
        time.sleep(5)
    if state != '1:1:1':
        raise RuntimeError(f'replica not ready: {state}')
    for attempt in range(1, 4):
        result = run_sql(QUERY)
        if result != '5':
            raise RuntimeError(f'forced read {attempt} returned {result!r}')
        print('forced_read', attempt, result, flush=True)
    explain = run_sql(QUERY.replace('SELECT /*+', 'EXPLAIN ANALYZE SELECT /*+'))
    if 'tiflash' not in explain.lower():
        raise RuntimeError(f'EXPLAIN did not show TiFlash: {explain}')
    print('EXPLAIN_TIFLASH_PASS', explain, flush=True)


if __name__ == '__main__':
    main()
