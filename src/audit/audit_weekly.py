"""Audit baca-saja hasil sembilan sel TiDB mingguan."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

ROOT = Path('/path/to/experiment-root')
RUNS = ROOT / 'artifacts/runs'
EXPECTED = {(c, k) for c in (650, 1300, 1950) for k in (1, 4, 8)}


def main() -> None:
    """Pastikan identitas, checksum, status dan total semua sel sesuai."""
    folders = sorted(RUNS.glob('*_tidb_week_c*_k*'))
    if len(folders) != 9:
        raise RuntimeError(f'Expected 9 weekly runs, found {len(folders)}')
    seen: set[tuple[int, int]] = set()
    totals = {'successes': 0, 'failures': 0, 'overlap_successes': 0}
    for folder in folders:
        config = json.loads((folder / 'cell-config.json').read_text())
        summary = json.loads((folder / 'validation-summary.json').read_text())
        cell = (config['compression'], config['clients'])
        if cell not in EXPECTED or cell in seen:
            raise RuntimeError(f'Duplicate/unexpected cell: {folder}')
        seen.add(cell)
        status = (folder / 'STATUS.md').read_text().strip()
        result = subprocess.run(['sha256sum', '-c', 'checksums.sha256'],
                                cwd=folder, capture_output=True, text=True,
                                timeout=45)
        checked = len(result.stdout.splitlines())
        if (status != 'status=success\nrows=4235197' or
                summary['classification'] != 'PASS' or
                summary['failures'] != 0 or
                summary['restarts_before'] != summary['restarts_after'] or
                summary['replica_end'] != '1:1:1' or
                checked < 6 or result.returncode != 0):
            raise RuntimeError(f'Run gate failed: {folder}\n{result.stderr}')
        for key in totals:
            totals[key] += summary[key]
        print(f'c={cell[0]} k={cell[1]} success={summary["successes"]} '
              f'overlap={summary["overlap_successes"]} '
              f'median_ms={summary["latency_median_ms"]:.3f} '
              f'lag_s={summary["frontier_final"]["replay_lag_seconds"]:.3f} '
              f'checksums={checked} PASS')
    if seen != EXPECTED:
        raise RuntimeError(f'Missing cells: {EXPECTED - seen}')
    print('TOTALS', json.dumps(totals, sort_keys=True))
    print('AUDIT_NINE_WEEKLY_TIDB_PASS')


if __name__ == '__main__':
    main()

