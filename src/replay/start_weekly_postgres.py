"""Nyalakan PostgreSQL baru setelah data TiDB disimpan dan dibersihkan."""

from __future__ import annotations

import os
import secrets
import subprocess
from pathlib import Path

ROOT = Path('/path/to/experiment-root')
COMPOSE = ROOT / 'compose/postgres.formal-daily.compose.yaml'


def main() -> None:
    """Cegah tumpang tindih DBMS dan buat sandi hanya dalam proses startup."""
    container = subprocess.run(['docker', 'ps', '-a', '--format', '{{.Names}}'],
                               capture_output=True, text=True, check=True, timeout=30)
    if container.stdout.strip():
        raise RuntimeError('Other container still exists; refusing PostgreSQL start')
    if (ROOT / 'artifacts/runs').exists() and list((ROOT / 'artifacts/runs').iterdir()):
        raise RuntimeError('TiDB run inventory not cleaned')
    if (ROOT / 'data/postgres').exists():
        raise RuntimeError('PostgreSQL data directory already exists; refusing reuse')
    if not COMPOSE.is_file():
        raise FileNotFoundError(COMPOSE)
    environment = os.environ.copy()
    environment['POSTGRES_PASSWORD'] = secrets.token_urlsafe(36)
    subprocess.run(['docker', 'compose', '-f', str(COMPOSE), 'up', '-d'],
                   env=environment, check=True, timeout=180)
    print('POSTGRES_CONTAINER_CREATED; password not printed or saved', flush=True)


if __name__ == '__main__':
    main()

