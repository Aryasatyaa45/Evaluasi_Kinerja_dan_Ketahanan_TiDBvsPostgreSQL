"""Baca sembilan snapshot akhir per DBMS secara bergantian dan bandingkan."""

from __future__ import annotations

import os
import secrets
import subprocess
import sys
import time
from pathlib import Path


AUDIT = Path('/path/to/experiment-root/artifacts/audits/weekly-result-equivalence-20261114')
SCRIPT = AUDIT / 'audit_weekly_results.py'
COMPOSE = ['docker', 'compose', '-p', 'weeklyaudit', '-f', str(AUDIT / 'compose.yaml')]


def run(command: list[str], environment: dict[str, str], timeout: int = 120) -> None:
    """Jalankan perintah dengan batas waktu dan teruskan status kegagalan."""
    subprocess.run(command, env=environment, check=True, timeout=timeout)


def wait_ready(command: list[str], environment: dict[str], description: str) -> None:
    """Tunggu batas empat menit untuk layanan snapshot terisolasi."""
    deadline = time.monotonic() + 240
    while time.monotonic() < deadline:
        result = subprocess.run(command, env=environment, capture_output=True,
                                text=True, timeout=15)
        if result.returncode == 0 and result.stdout.strip() == '1':
            print(f'{description}_READY', flush=True)
            return
        time.sleep(3)
    raise TimeoutError(f'{description} tidak siap dalam empat menit.')


def main() -> None:
    """Jalankan PostgreSQL lalu TiDB/TiKV; hentikan container walau gagal."""
    existing = subprocess.run(['docker', 'ps', '-a', '--format', '{{.Names}}'],
                              capture_output=True, text=True, check=True)
    if existing.stdout.strip():
        raise RuntimeError('Container lain masih ada; audit terisolasi dibatalkan.')
    if not (AUDIT / 'work/tidb/tikv').is_dir() or not (AUDIT / 'work/tidb/pd').is_dir():
        raise FileNotFoundError('Snapshot TiDB belum lengkap.')
    # PostgreSQL uid 999 mode 700; stat sebagai user biasa justru PermissionError.
    run(['sudo', '-n', 'test', '-f', str(AUDIT / 'work/postgres/PG_VERSION')],
        os.environ.copy())
    environment = os.environ.copy()
    environment['AUDIT_DB_DATA'] = str(AUDIT / 'work')
    environment['AUDIT_DB_LOGS'] = str(AUDIT / 'work/logs')
    environment['POSTGRES_PASSWORD'] = secrets.token_urlsafe(36)

    run([sys.executable, str(SCRIPT), 'manifest'], environment)
    try:
        run(COMPOSE + ['up', '-d', 'postgres'], environment, 180)
        wait_ready(['docker', 'exec', '-i', '--user', 'postgres',
                    'weeklyaudit-postgres-1', 'psql', '-XAt', '-U', 'skripsi',
                    '-d', 'fhvhv', '-c', 'SELECT 1'], environment, 'POSTGRES')
        run([sys.executable, '-u', str(SCRIPT), 'postgres'], environment, 1800)
        run(COMPOSE + ['down'], environment, 180)

        run(COMPOSE + ['up', '-d', 'pd0', 'tikv', 'tidb'], environment, 180)
        wait_ready(['mysql', '--batch', '--raw', '--skip-column-names',
                    '-h', '127.0.0.1', '-P', '4440', '-u', 'root',
                    '-e', 'SELECT 1'], environment, 'TIDB')
        run([sys.executable, '-u', str(SCRIPT), 'tidb'], environment, 1800)
        run(COMPOSE + ['down'], environment, 180)
    finally:
        run(COMPOSE + ['down'], environment, 180)
    run([sys.executable, '-u', str(SCRIPT), 'compare'], environment)
    print('WEEKLY_SNAPSHOT_AUDIT_COMPLETED_NO_REPLAY', flush=True)


if __name__ == '__main__':
    main()

