"""Jalankan sel TiDB mingguan secara berurutan dengan gate replika dan waktu."""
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
BASE = ROOT / 'artifacts/sessions/weekly-tidb-20261113'
INPUT = ROOT / 'artifacts/replay-inputs/20250101_20250107_event_datetime'
SESSION = BASE
CELLS = ((650, 1, 1200), (650, 4, 1200), (650, 8, 1200),
         (1300, 1, 1200), (1300, 4, 1200), (1300, 8, 1200),
         (1950, 1, 1200), (1950, 4, 1200), (1950, 8, 1200))
EXPECTED_ROWS = 4235197
EXPECTED_CHUNKS = 424
EXPECTED_PROFILE = ('4235197\t4235197\t2025-01-01 00:00:00\t'
                    '2025-01-07 23:59:59')
MYSQL = ['mysql', '--batch', '--skip-column-names', '-h', '127.0.0.1',
         '-P', '4400', '-u', 'root']


def record(message: str) -> None:
    """Cetak status bertimestamp agar dapat dipantau dengan tail."""
    print(f'{datetime.now(timezone.utc).isoformat()} {message}', flush=True)


def sql(statement: str, *, timeout: int = 60) -> str:
    """Jalankan SQL pada TiDB pinned dan kembalikan hasilnya."""
    result = subprocess.run(MYSQL + ['-e', statement], text=True,
                            capture_output=True, check=True, timeout=timeout)
    return result.stdout.strip()


def restart_counts() -> dict[str, int]:
    """Baca jumlah restart untuk mendeteksi penyalaan ulang otomatis saat sel."""
    names = ('tidbhtap-pd0-1', 'tidbhtap-tikv-1',
             'tidbhtap-tidb-1', 'tidbhtap-tiflash-1')
    result = subprocess.run(['docker', 'inspect', '--format', '{{.RestartCount}}',
                             *names], capture_output=True, text=True,
                            check=True, timeout=30)
    return dict(zip(names, map(int, result.stdout.splitlines()), strict=True))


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
                                timeout=600)
    if result.returncode:
        raise RuntimeError('Checksum input gagal; lihat input-checksums.log')
    expected = {'tidbhtap-pd0-1', 'tidbhtap-tikv-1',
                'tidbhtap-tidb-1', 'tidbhtap-tiflash-1'}
    running = set(subprocess.check_output(['docker', 'ps', '--format',
                                           '{{.Names}}'], text=True).splitlines())
    if running != expected:
        raise RuntimeError(f'Stack tidak eksklusif/sehat: {running}')
    if 'TiDB-v8.5.2' not in sql('SELECT VERSION()'):
        raise RuntimeError('Versi TiDB tidak cocok')
    disk = shutil.disk_usage(ROOT)
    mem = next(int(line.split()[1]) for line in Path('/proc/meminfo').read_text().splitlines() if line.startswith('MemAvailable:')) * 1024
    if disk.free < 40 * 1024**3 or mem < 2 * 1024**3:
        raise RuntimeError(f'Resource gate failed free_disk={disk.free} available_mem={mem}')
    record('PREFLIGHT_PASS input=424 checksum=OK stack=TiDB-v8.5.2')


def run_cell(compression: int, clients: int, duration: int) -> None:
    """Buat target baru, tunggu TiFlash, lalu jalankan replay/query overlap."""
    stamp = datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')
    target = f'formal_tidb_week_c{compression}_k{clients}_{stamp}'
    directory = ROOT / 'artifacts/runs' / f'{stamp}_tidb_week_c{compression}_k{clients}'
    directory.mkdir(exist_ok=False)
    metadata = {'target': target, 'compression': compression, 'clients': clients,
                'duration_seconds': duration, 'timeout_seconds': 120,
                'input': str(INPUT), 'started_at_utc': datetime.now(timezone.utc).isoformat()}
    for label, name in (('runner_sha256', 'replay_week_tidb.py'),
                        ('query_sha256', 'query_week_tidb.py')):
        metadata[label] = hashlib.sha256((BASE / name).read_bytes()).hexdigest()
    (directory / 'cell-config.json').write_text(json.dumps(metadata, indent=2) + '\n')
    record(f'START c={compression} k={clients} run={directory}')
    snapshot(directory / 'resources-before.txt')
    restarts_before = restart_counts()
    sql(f'CREATE TABLE htap_experiment.{target} (trip_id BIGINT PRIMARY KEY, '
        'pickup_zone_id INT NOT NULL, event_datetime TIMESTAMP NOT NULL, '
        'request_datetime TIMESTAMP NOT NULL)')
    sql(f'ALTER TABLE htap_experiment.{target} SET TIFLASH REPLICA 1')
    for attempt in range(1, 61):
        replica = sql('SELECT CONCAT(REPLICA_COUNT, ":", AVAILABLE, ":", PROGRESS) '
                      'FROM information_schema.tiflash_replica WHERE '
                      f'TABLE_SCHEMA="htap_experiment" AND TABLE_NAME="{target}"')
        with (directory / 'replica-readiness.log').open('a') as output:
            output.write(f'{datetime.now(timezone.utc).isoformat()} {replica}\n')
        if replica == '1:1:1':
            break
        time.sleep(2)
    else:
        raise RuntimeError(f'REPLICA_NOT_READY {target}: {replica}')
    query_cmd = ['python3', str(BASE / 'query_week_tidb.py'), '--engine', 'tidb',
                 '--target-table', target, '--run-dir', str(directory),
                 '--clients', str(clients), '--duration', str(duration),
                 '--interval', '1', '--timeout', '120']
    replay_cmd = ['python3', str(BASE / 'replay_week_tidb.py'),
                  '--engine', 'tidb', '--input-dir', str(INPUT), '--run-dir', str(directory),
                  '--target-table', target, '--compression', str(compression), '--precreated-target']
    with (directory / 'query-process.log').open('w') as query_log, \
         (directory / 'replay-process.log').open('w') as replay_log:
        query = subprocess.Popen(query_cmd, stdout=query_log, stderr=subprocess.STDOUT)
        time.sleep(0.3)
        replay = subprocess.Popen(replay_cmd, stdout=replay_log,
                                  stderr=subprocess.STDOUT)
        try:
            replay_code = replay.wait(timeout=duration + 600)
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
    profile = sql('SET SESSION tidb_isolation_read_engines="tikv"; '
                  f'SELECT COUNT(*), COUNT(DISTINCT trip_id), MIN(event_datetime), '
                  f'MAX(event_datetime) FROM htap_experiment.{target}', timeout=360)
    replica_end = sql('SELECT CONCAT(REPLICA_COUNT, ":", AVAILABLE, ":", PROGRESS) '
                      'FROM information_schema.tiflash_replica WHERE '
                      f'TABLE_SCHEMA="htap_experiment" AND TABLE_NAME="{target}"')
    final_commit = datetime.fromisoformat(frontiers[-1]['committed_at_utc'])
    overlap = sum(e.get('replay_frontier_event_datetime') is not None and
                  datetime.fromisoformat(e['received_at_utc'].replace('Z', '+00:00')) < final_commit
                  for e in events if e['status'] == 'success')
    latencies = [e['latency_ms'] for e in events if e['status'] == 'success']
    restarts_after = restart_counts()
    metrics = {'target': target, 'successes': successes, 'failures': failures,
                'profile': profile, 'replica_end': replica_end,
                'restarts_before': restarts_before, 'restarts_after': restarts_after,
               'overlap_successes': overlap,
               'frontier_final': frontiers[-1],
               'latency_median_ms': statistics.median(latencies) if latencies else None,
               'completed_at_utc': datetime.now(timezone.utc).isoformat()}
    valid = (len(events) == successes + failures and failures == 0 and successes > 0
             and overlap > 0 and replica_end == '1:1:1'
              and profile == EXPECTED_PROFILE
              and frontiers[-1]['committed_rows'] == EXPECTED_ROWS and len(frontiers) == EXPECTED_CHUNKS)
    clean_restart = restarts_before == restarts_after
    metrics['classification'] = ('PASS' if valid and clean_restart else 'VALID_DEGRADED' if profile == EXPECTED_PROFILE and frontiers[-1]['committed_rows'] == EXPECTED_ROWS and len(events) == successes + failures else 'INVALID_PROTOCOL')
    (directory / 'validation-summary.json').write_text(json.dumps(metrics, indent=2) + '\n')
    snapshot(directory / 'resources-after.txt')
    with (directory / 'checksums.sha256').open('w') as output:
        files = [directory / name for name in ('cell-config.json', 'STATUS.md',
                 'query-summary.json', 'validation-summary.json', 'replica-readiness.log')]
        files += sorted((directory / 'raw').glob('*.jsonl'))
        for file in files:
            output.write(f'{hashlib.sha256(file.read_bytes()).hexdigest()}  {file.relative_to(directory)}\n')
    record(f'{metrics["classification"]} c={compression} k={clients} '
           f'success={successes} error={failures} overlap={overlap} run={directory}')
    if metrics['classification'] == 'INVALID_PROTOCOL':
        raise RuntimeError(f'Invalid protocol; preserve run: {directory}')
    if not clean_restart:
        raise RuntimeError(f'UNPLANNED_RESTART preserve run: {directory}')


def retire_replica(target: str, directory: Path) -> None:
    """Nonaktifkan hanya replika TiFlash setelah hasil lengkap tersimpan."""
    if not (directory / 'validation-summary.json').exists():
        raise RuntimeError(f'Validation missing: {directory}')
    sql(f'ALTER TABLE htap_experiment.{target} SET TIFLASH REPLICA 0')
    remaining = sql('SELECT COUNT(*) FROM information_schema.tiflash_replica '
                    f'WHERE TABLE_SCHEMA="htap_experiment" AND TABLE_NAME="{target}"')
    note = directory / 'replica-retired.log'
    note.write_text(f'{datetime.now(timezone.utc).isoformat()} target={target} metadata_rows={remaining}\n')
    with (directory / 'checksums.sha256').open('a') as output:
        output.write(f'{hashlib.sha256(note.read_bytes()).hexdigest()}  {note.name}\n')
    if remaining != '0':
        raise RuntimeError(f'Replica cleanup pending: {target}')
    record(f'REPLICA_RETIRED target={target} rowstore=PRESERVED')


def pre_cell_resource_gate() -> None:
    """Berhenti sebelum sel baru bila disk, RAM, atau container tidak sehat."""
    disk = shutil.disk_usage(ROOT)
    mem = next(int(line.split()[1]) for line in Path('/proc/meminfo').read_text().splitlines()
               if line.startswith('MemAvailable:')) * 1024
    if disk.free < 40 * 1024**3 or mem < 2 * 1024**3:
        raise RuntimeError(f'RESOURCE_STOP disk_free={disk.free} mem_available={mem}')
    names = set(subprocess.check_output(['docker', 'ps', '--format', '{{.Names}}'],
                                         text=True).splitlines())
    if names != {'tidbhtap-pd0-1', 'tidbhtap-tikv-1',
                 'tidbhtap-tidb-1', 'tidbhtap-tiflash-1'}:
        raise RuntimeError(f'CONTAINER_STOP {names}')
    print(f'{datetime.now(timezone.utc).isoformat()} RESOURCE_PASS '
          f'disk_free_gib={disk.free / 1024**3:.1f} mem_available_gib={mem / 1024**3:.1f}',
          flush=True)


def forced_probe_ready() -> bool:
    """Buktikan replika kecil siap melayani kueri TiFlash, bukan hanya metadata."""
    state = sql('SELECT CONCAT(REPLICA_COUNT, ":", AVAILABLE, ":", PROGRESS) '
                'FROM information_schema.tiflash_replica WHERE '
                 'TABLE_SCHEMA="htap_probe" AND TABLE_NAME="weekly_probe"')
    if state != '1:1:1':
        return False
    query = ("SET SESSION tidb_allow_tiflash_cop=ON; "
             "SET SESSION tidb_isolation_read_engines='tiflash'; "
              "SELECT /*+ READ_FROM_STORAGE(TIFLASH[weekly_probe]) */ "
              "COUNT(*) FROM htap_probe.weekly_probe")
    return sql(query, timeout=60) == '5'


def main() -> int:
    """Jalankan sembilan sel TiDB mingguan tanpa restart terencana antarsel."""
    parser = argparse.ArgumentParser()
    parser.add_argument('--phase', choices=('pilot', 'remaining'), required=True)
    args = parser.parse_args()
    pilot_runs = list((ROOT / 'artifacts/runs').glob('*_tidb_week_c650_k1'))
    if args.phase == 'pilot':
        if list((ROOT / 'artifacts/runs').iterdir()) or (SESSION / 'matrix.started').exists():
            raise RuntimeError('Experiment already started; do not repeat pilot')
    elif (len(list((ROOT / 'artifacts/runs').iterdir())) != 1 or
          len(pilot_runs) != 1 or
          not (pilot_runs[0] / 'validation-summary.json').exists() or
          json.loads((pilot_runs[0] / 'validation-summary.json').read_text())['classification'] != 'PASS' or
          not (pilot_runs[0] / 'replica-retired.log').exists() or
          not (SESSION / 'matrix.started').exists() or
          (SESSION / 'matrix.remaining.started').exists()):
        raise RuntimeError('Pilot gate failed or remaining phase already started')
    preflight()
    if not forced_probe_ready():
        raise RuntimeError('TiFlash forced-read probe not ready before first cell')
    marker = SESSION / ('matrix.started' if args.phase == 'pilot' else 'matrix.remaining.started')
    marker.write_text(datetime.now(timezone.utc).isoformat() + '\n')
    cells = CELLS[:1] if args.phase == 'pilot' else CELLS[1:]
    for compression, clients, duration in cells:
        pre_cell_resource_gate()
        if not forced_probe_ready():
            raise RuntimeError(f'TiFlash probe not ready before c={compression} k={clients}')
        run_cell(compression, clients, duration)
        runs = sorted((ROOT / 'artifacts/runs').glob(
            f'*_tidb_week_c{compression}_k{clients}'))
        if len(runs) != 1:
            raise RuntimeError(f'Ambiguous run: c={compression} k={clients}')
        target = json.loads((runs[0] / 'validation-summary.json').read_text())['target']
        retire_replica(target, runs[0])
        if args.phase == 'pilot' and json.loads((runs[0] / 'validation-summary.json').read_text())['classification'] != 'PASS':
            raise RuntimeError(f'PILOT_NOT_PASS preserve run: {runs[0]}')
    record('PILOT_PASS' if args.phase == 'pilot' else 'ALL_NINE_TIDB_WEEK_CELLS_RECORDED')
    return 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        record(f'STOP_ERROR {type(error).__name__}: {error}')
        raise SystemExit(1)

