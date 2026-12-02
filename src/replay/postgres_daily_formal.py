"""Jalankan sel PostgreSQL harian secara berurutan dengan validasi hasil."""
from __future__ import annotations

import argparse
import hashlib
import json
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path('/path/to/experiment-root')
BASE = ROOT / 'artifacts/sessions/postgres-daily-formal-20261109'
INPUT = ROOT / 'artifacts/replay-inputs/20250101_event_datetime'
SESSION = ROOT / 'artifacts/sessions/postgres-daily-formal-20261109'
CELLS = ((1440, 1, 75), (1440, 4, 75), (1440, 8, 75),
         (288, 1, 390), (288, 4, 390), (288, 8, 390),
         (60, 1, 1530), (60, 4, 1530), (60, 8, 1530))



def record(message: str) -> None:
    """Cetak status bertimestamp agar dapat dipantau dengan tail."""
    print(f'{datetime.now(timezone.utc).isoformat()} {message}', flush=True)


def sql(statement: str, *, timeout: int = 120) -> str:
    """Jalankan SQL PostgreSQL melalui Unix socket dengan pemeriksaan error."""
    cmd = ['docker','exec','skripsi-postgres','psql','-X','-At',
           '-v','ON_ERROR_STOP=1','-U','skripsi','-d','fhvhv','-c',statement]
    return subprocess.run(cmd, text=True, capture_output=True,
                          check=True, timeout=timeout).stdout.strip()



def snapshot(path: Path) -> None:
    """Simpan resource dan status container, termasuk kode keluar pemeriksaan."""
    commands = (['date', '-u'], ['free', '-h'], ['df', '-h', '/'],
                ['docker', 'stats', '--no-stream'],
                ['docker', 'ps', '--format', '{{.Names}} {{.Status}}'])
    with path.open('w', encoding='utf-8') as output:
        for command in commands:
            result = subprocess.run(command, text=True, capture_output=True,
                                    timeout=45)
            output.write(f'$ {command!r} (exit={result.returncode})\n'
                         + result.stdout + result.stderr + '\n')


def preflight() -> None:
    """Periksa input, integritas dan layanan sebelum menjalankan matriks."""
    SESSION.mkdir(parents=True, exist_ok=True)
    if len(list(INPUT.glob('events-*.tsv'))) != 67:
        raise RuntimeError('Input harian bukan 67 TSV')
    with (SESSION / 'input-checksums.log').open('w') as output:
        result = subprocess.run(['sha256sum', '-c', 'checksums.sha256'],
                                cwd=INPUT, stdout=output, stderr=subprocess.STDOUT,
                                timeout=90)
    if result.returncode:
        raise RuntimeError('Checksum input gagal; lihat input-checksums.log')
    running = set(subprocess.check_output(['docker','ps','--format',
                                           '{{.Names}}'], text=True).splitlines())
    if running != {'skripsi-postgres'}:
        raise RuntimeError(f'Stack tidak eksklusif/sehat: {running}')
    if not sql('SHOW server_version').startswith('16.'):
        raise RuntimeError('Versi PostgreSQL bukan 16')
    record('PREFLIGHT_PASS input=67 checksum=OK stack=PostgreSQL16')



def run_cell(compression: int, clients: int, duration: int, *, pilot: bool = False) -> None:
    """Buat target PostgreSQL baru dan jalankan replay/query overlap."""
    stamp = datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')
    label = 'pilot' if pilot else 'formal'
    target = f'{label}_pg_daily_c{compression}_k{clients}_{stamp}'
    directory = ROOT / 'artifacts/runs' / f'{stamp}_postgres_daily_{label}_c{compression}_k{clients}'
    directory.mkdir(exist_ok=False)
    metadata = {'target': target, 'compression': compression, 'clients': clients,
                'duration_seconds': duration, 'timeout_seconds': 30,
                'input': str(INPUT), 'started_at_utc': datetime.now(timezone.utc).isoformat()}
    for label, name in (('runner_sha256', 'replay_daily_postgres_v2.py'),
                        ('query_sha256', 'query_daily_postgres_v2.py')):
        metadata[label] = hashlib.sha256((BASE / name).read_bytes()).hexdigest()
    (directory / 'cell-config.json').write_text(json.dumps(metadata, indent=2) + '\n')
    record(f'START c={compression} k={clients} run={directory}')
    snapshot(directory / 'resources-before.txt')
    sql(f'CREATE TABLE public.{target} (trip_id BIGINT PRIMARY KEY, '
        'pickup_zone_id INT NOT NULL, event_datetime TIMESTAMP NOT NULL, '
        'request_datetime TIMESTAMP NOT NULL)')
    query_cmd = ['python3', str(BASE / 'query_daily_postgres_v2.py'), '--engine', 'postgres',
                 '--target-table', target, '--run-dir', str(directory),
                 '--clients', str(clients), '--duration', str(duration),
                 '--interval', '1', '--timeout', '30']
    replay_cmd = ['python3', str(BASE / 'replay_daily_postgres_v2.py'),
                  '--engine', 'postgres', '--input-dir', str(INPUT), '--run-dir', str(directory),
                  '--target-table', target, '--compression', str(compression)]
    with (directory / 'query-process.log').open('w') as query_log, \
         (directory / 'replay-process.log').open('w') as replay_log:
        query = subprocess.Popen(query_cmd, stdout=query_log, stderr=subprocess.STDOUT)
        time.sleep(0.3)
        replay = subprocess.Popen(replay_cmd, stdout=replay_log,
                                  stderr=subprocess.STDOUT)
        try:
            replay_code = replay.wait(timeout=duration + 180)
            query_code = query.wait(timeout=duration + 90)
        except subprocess.TimeoutExpired:
            for child in (query, replay):
                if child.poll() is None:
                    child.terminate()
            raise
    if replay_code or query_code:
        raise RuntimeError(f'PROCESS_FAILED replay={replay_code} query={query_code} run={directory}')
    if (directory / 'STATUS.md').read_text().strip() != 'status=success\nrows=663563':
        raise RuntimeError(f'REPLAY_INVALID {directory}')
    summary = json.loads((directory / 'query-summary.json').read_text())
    successes = sum(item['successes'] for item in summary['clients'])
    failures = sum(item['failures'] for item in summary['clients'])
    events = [json.loads(line) for file in sorted((directory / 'raw').glob('query-client-*.jsonl'))
              for line in file.read_text().splitlines() if line.strip()]
    frontiers = [json.loads(line) for line in
                 (directory / 'raw/replay-frontier.jsonl').read_text().splitlines() if line.strip()]
    profile = sql(f'SELECT COUNT(*), COUNT(DISTINCT trip_id), MIN(event_datetime), '
                  f'MAX(event_datetime) FROM public.{target}', timeout=120)
    overlap = sum(e.get('replay_frontier_event_datetime') is not None and
                  e['received_at_utc'].replace('Z', '+00:00') < frontiers[-1]['committed_at_utc']
                  for e in events if e['status'] == 'success')
    latencies = [e['latency_ms'] for e in events if e['status'] == 'success']
    metrics = {'target': target, 'successes': successes, 'failures': failures,
               'profile': profile,
               'overlap_successes': overlap,
               'frontier_final': frontiers[-1],
               'latency_median_ms': statistics.median(latencies) if latencies else None,
               'completed_at_utc': datetime.now(timezone.utc).isoformat()}
    valid = (len(events) == successes + failures and failures == 0 and successes > 0
             and overlap > 0
             and profile == '663563|663563|2025-01-01 00:00:00|2025-01-01 23:59:59'
             and frontiers[-1]['committed_rows'] == 663563 and len(frontiers) == 67)
    metrics['classification'] = 'PASS' if valid else 'VALID_DEGRADED' if failures and profile == '663563|663563|2025-01-01 00:00:00|2025-01-01 23:59:59' else 'INVALID_PROTOCOL'
    (directory / 'validation-summary.json').write_text(json.dumps(metrics, indent=2) + '\n')
    snapshot(directory / 'resources-after.txt')
    with (directory / 'checksums.sha256').open('w') as output:
        files = [directory / name for name in ('cell-config.json', 'STATUS.md',
                 'query-summary.json', 'validation-summary.json')]
        files += sorted((directory / 'raw').glob('*.jsonl'))
        for file in files:
            output.write(f'{hashlib.sha256(file.read_bytes()).hexdigest()}  {file.relative_to(directory)}\n')
    record(f'{metrics["classification"]} c={compression} k={clients} '
           f'success={successes} error={failures} overlap={overlap} run={directory}')
    if not valid:
        raise RuntimeError(f'Validation failed: {directory}')


def main() -> int:
    """Jalankan pilot atau matriks satu per satu dengan validasi setiap sel."""
    parser = argparse.ArgumentParser()
    parser.add_argument('--pilot', action='store_true')
    parser.add_argument('--matrix', action='store_true')
    args = parser.parse_args()
    if args.pilot == args.matrix:
        parser.error('pilih tepat satu: --pilot atau --matrix')
    preflight()
    if args.matrix and sql("SELECT count(*) FROM information_schema.tables WHERE table_schema='public' AND table_name LIKE 'formal_pg_daily_%'") != '0':
        raise RuntimeError('Target formal PostgreSQL sudah ada; matrix tidak boleh diulang')
    for compression, clients, duration in (((1440, 8, 75),) if args.pilot else CELLS):
        run_cell(compression, clients, duration, pilot=args.pilot)
    record('PILOT_PASS' if args.pilot else 'ALL_NINE_POSTGRES_DAILY_CELLS_PASS')
    return 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        record(f'STOP_ERROR {type(error).__name__}: {error}')
        raise SystemExit(1)

