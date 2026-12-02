"""Jalankan sel PostgreSQL mingguan secara berurutan dengan validasi hasil."""
from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path('/path/to/experiment-root')
BASE = ROOT / 'artifacts/sessions/weekly-postgres-20261114'
INPUT = ROOT / 'artifacts/replay-inputs/20250101_20250107_event_datetime'
SESSION = BASE
CELLS = ((650, 1, 1200), (650, 4, 1200), (650, 8, 1200),
         (1300, 1, 1200), (1300, 4, 1200), (1300, 8, 1200),
         (1950, 1, 1200), (1950, 4, 1200), (1950, 8, 1200))
EXPECTED_ROWS = 4235197
EXPECTED_CHUNKS = 424
EXPECTED_PROFILE = ('4235197|4235197|2025-01-01 00:00:00|'
                    '2025-01-07 23:59:59')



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
    manifest = json.loads((INPUT / 'subset-manifest.json').read_text())
    if (len(list(INPUT.glob('events-*.tsv'))) != EXPECTED_CHUNKS or
            manifest['row_count'] != EXPECTED_ROWS or
            manifest['period'] != '2025-01-01..2025-01-07'):
        raise RuntimeError('Input mingguan bukan 424 TSV / 4235197 baris')
    with (SESSION / 'input-checksums.log').open('w') as output:
        result = subprocess.run(['sha256sum', '-c', 'checksums.sha256'],
                                cwd=INPUT, stdout=output, stderr=subprocess.STDOUT,
                                timeout=630)
    if result.returncode:
        raise RuntimeError('Checksum input gagal; lihat input-checksums.log')
    running = set(subprocess.check_output(['docker','ps','--format',
                                           '{{.Names}}'], text=True).splitlines())
    if running != {'skripsi-postgres'}:
        raise RuntimeError(f'Stack tidak eksklusif/sehat: {running}')
    if not sql('SHOW server_version').startswith('16.'):
        raise RuntimeError('Versi PostgreSQL bukan 16')
    record('PREFLIGHT_PASS input=424 checksum=OK stack=PostgreSQL16')



def run_cell(compression: int, clients: int, duration: int) -> None:
    """Buat target PostgreSQL baru dan jalankan replay/query overlap."""
    stamp = datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')
    target = f'formal_pg_week_c{compression}_k{clients}_{stamp}'
    directory = ROOT / 'artifacts/runs' / f'{stamp}_postgres_week_c{compression}_k{clients}'
    directory.mkdir(exist_ok=False)
    metadata = {'target': target, 'compression': compression, 'clients': clients,
                'duration_seconds': duration, 'timeout_seconds': 120,
                'input': str(INPUT), 'started_at_utc': datetime.now(timezone.utc).isoformat()}
    for label, name in (('runner_sha256', 'replay_week_postgres.py'),
                        ('query_sha256', 'query_week_postgres.py')):
        metadata[label] = hashlib.sha256((BASE / name).read_bytes()).hexdigest()
    (directory / 'cell-config.json').write_text(json.dumps(metadata, indent=2) + '\n')
    record(f'START c={compression} k={clients} run={directory}')
    snapshot(directory / 'resources-before.txt')
    sql(f'CREATE TABLE public.{target} (trip_id BIGINT PRIMARY KEY, '
        'pickup_zone_id INT NOT NULL, event_datetime TIMESTAMP NOT NULL, '
        'request_datetime TIMESTAMP NOT NULL)')
    query_cmd = ['python3', str(BASE / 'query_week_postgres.py'), '--engine', 'postgres',
                 '--target-table', target, '--run-dir', str(directory),
                 '--clients', str(clients), '--duration', str(duration),
                 '--interval', '1', '--timeout', '120']
    replay_cmd = ['python3', str(BASE / 'replay_week_postgres.py'),
                  '--engine', 'postgres', '--input-dir', str(INPUT), '--run-dir', str(directory),
                  '--target-table', target, '--compression', str(compression)]
    with (directory / 'query-process.log').open('w') as query_log, \
         (directory / 'replay-process.log').open('w') as replay_log:
        query = subprocess.Popen(query_cmd, stdout=query_log, stderr=subprocess.STDOUT)
        time.sleep(0.3)
        replay = subprocess.Popen(replay_cmd, stdout=replay_log,
                                  stderr=subprocess.STDOUT)
        try:
            replay_code = replay.wait(timeout=duration + 900)
            query_code = query.wait(timeout=duration + 180)
        except subprocess.TimeoutExpired:
            for child in (query, replay):
                if child.poll() is None:
                    child.terminate()
            raise
    if replay_code or query_code:
        raise RuntimeError(f'PROCESS_FAILED replay={replay_code} query={query_code} run={directory}')
    if (directory / 'STATUS.md').read_text().strip() != f'status=success\nrows={EXPECTED_ROWS}':
        raise RuntimeError(f'REPLAY_INVALID {directory}')
    summary = json.loads((directory / 'query-summary.json').read_text())
    successes = sum(item['successes'] for item in summary['clients'])
    failures = sum(item['failures'] for item in summary['clients'])
    events = [json.loads(line) for file in sorted((directory / 'raw').glob('query-client-*.jsonl'))
              for line in file.read_text().splitlines() if line.strip()]
    frontiers = [json.loads(line) for line in
                 (directory / 'raw/replay-frontier.jsonl').read_text().splitlines() if line.strip()]
    profile = sql(f'SELECT COUNT(*), COUNT(DISTINCT trip_id), MIN(event_datetime), '
                  f'MAX(event_datetime) FROM public.{target}', timeout=360)
    overlap = sum(e.get('replay_frontier_event_datetime') is not None and
                  datetime.fromisoformat(e['received_at_utc'].replace('Z', '+00:00')) < datetime.fromisoformat(frontiers[-1]['committed_at_utc'].replace('Z', '+00:00'))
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
              and profile == EXPECTED_PROFILE
              and frontiers[-1]['committed_rows'] == EXPECTED_ROWS and len(frontiers) == EXPECTED_CHUNKS)
    valid_data = (profile == EXPECTED_PROFILE
                  and frontiers[-1]['committed_rows'] == EXPECTED_ROWS
                  and len(frontiers) == EXPECTED_CHUNKS and len(events) == successes + failures)
    metrics['classification'] = ('PASS' if valid else
                                 'VALID_DEGRADED' if valid_data else 'INVALID_PROTOCOL')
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
    if metrics['classification'] == 'INVALID_PROTOCOL':
        raise RuntimeError(f'Invalid protocol; preserve run: {directory}')


def pre_cell_resource_gate() -> None:
    """Cegah sel baru bila ruang disk, RAM, atau container tidak aman."""
    disk = shutil.disk_usage(ROOT)
    mem = next(int(line.split()[1]) for line in Path('/proc/meminfo').read_text().splitlines()
               if line.startswith('MemAvailable:')) * 1024
    names = set(subprocess.check_output(['docker', 'ps', '--format', '{{.Names}}'],
                                        text=True).splitlines())
    if disk.free < 40 * 1024**3 or mem < 2 * 1024**3 or names != {'skripsi-postgres'}:
        raise RuntimeError(f'RESOURCE_STOP disk={disk.free} mem={mem} containers={names}')
    record(f'RESOURCE_PASS disk_free_gib={disk.free / 1024**3:.1f} '
           f'mem_available_gib={mem / 1024**3:.1f}')


def main() -> int:
    """Jalankan sembilan sel mingguan PostgreSQL tanpa restart terencana antarsel."""
    parser = argparse.ArgumentParser()
    parser.add_argument('--phase', choices=('pilot', 'remaining'), required=True)
    args = parser.parse_args()
    pilot_runs = list((ROOT / 'artifacts/runs').glob('*_postgres_week_c650_k1'))
    if args.phase == 'pilot':
        if list((ROOT / 'artifacts/runs').iterdir()) or (SESSION / 'matrix.started').exists():
            raise RuntimeError('Experiment already started; do not repeat pilot')
    elif (len(list((ROOT / 'artifacts/runs').iterdir())) != 1 or
          len(pilot_runs) != 1 or
          not (pilot_runs[0] / 'validation-summary.json').exists() or
          json.loads((pilot_runs[0] / 'validation-summary.json').read_text())['classification'] != 'PASS' or
          not (SESSION / 'matrix.started').exists() or
          (SESSION / 'matrix.remaining.started').exists()):
        raise RuntimeError('Pilot gate failed or remaining phase already started')
    preflight()
    if args.phase == 'pilot':
        if sql("SELECT count(*) FROM information_schema.tables WHERE table_schema='public' "
               "AND table_name LIKE 'formal_pg_week_%'") != '0':
            raise RuntimeError('Weekly target already exists')
    marker = SESSION / ('matrix.started' if args.phase == 'pilot' else 'matrix.remaining.started')
    marker.write_text(datetime.now(timezone.utc).isoformat() + '\n')
    cells = CELLS[:1] if args.phase == 'pilot' else CELLS[1:]
    for compression, clients, duration in cells:
        pre_cell_resource_gate()
        run_cell(compression, clients, duration)
        if args.phase == 'pilot':
            runs = list((ROOT / 'artifacts/runs').glob('*_postgres_week_c650_k1'))
            if len(runs) != 1 or json.loads((runs[0] / 'validation-summary.json').read_text())['classification'] != 'PASS':
                raise RuntimeError('PILOT_NOT_PASS; retain run and stop')
    record('PILOT_PASS' if args.phase == 'pilot' else 'ALL_NINE_POSTGRES_WEEK_CELLS_RECORDED')
    return 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        record(f'STOP_ERROR {type(error).__name__}: {error}')
        raise SystemExit(1)

