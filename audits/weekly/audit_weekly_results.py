"""Audit hasil akhir sembilan pasangan target mingguan pada snapshot terisolasi."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
from pathlib import Path


AUDIT = Path('/path/to/experiment-root/artifacts/audits/weekly-result-equivalence-20261114')
RUNS = AUDIT / 'output/target-metadata/artifacts/runs'
EXPECTED_CELLS = {(c, k) for c in (650, 1300, 1950) for k in (1, 4, 8)}
EXPECTED_TRIPS = 4_235_197
NAME = re.compile(r'_c(650|1300|1950)_k(1|4|8)(?:_|$)')
IDENTIFIER = re.compile(r'^[a-z][a-z0-9_]*$')


def make_manifest() -> None:
    """Petakan target TiDB/PostgreSQL dari ringkasan validasi yang dibackup."""
    pairs: dict[tuple[int, int], dict[str, int | str]] = {}
    for path in sorted(RUNS.glob('*/validation-summary.json')):
        matched = NAME.search(path.parent.name)
        if matched is None:
            continue
        engine = 'tidb' if '_tidb_week_' in path.parent.name else 'postgres'
        record = json.loads(path.read_text(encoding='utf-8'))
        key = (int(matched[1]), int(matched[2]))
        if (record['classification'] != 'PASS' or record['failures'] != 0 or
                record['profile'].replace('\t', '|').split('|') != [
                    str(EXPECTED_TRIPS), str(EXPECTED_TRIPS),
                    '2025-01-01 00:00:00', '2025-01-07 23:59:59']):
            raise ValueError(f'Validasi sumber gagal: {path}')
        target = record['target']
        if not IDENTIFIER.fullmatch(target):
            raise ValueError(f'Target tidak valid: {target}')
        pair = pairs.setdefault(key, {'c': key[0], 'k': key[1]})
        if engine in pair:
            raise ValueError(f'Duplikasi target {engine}: {key}')
        pair[engine] = target
    if set(pairs) != EXPECTED_CELLS or any(set(item) != {'c', 'k', 'tidb', 'postgres'}
                                            for item in pairs.values()):
        raise ValueError(f'Pasangan tidak lengkap: {len(pairs)}')
    output = AUDIT / 'output/weekly-manifest.json'
    output.write_text(json.dumps([pairs[key] for key in sorted(pairs)], indent=2) + '\n',
                      encoding='utf-8')
    print('MANIFEST_NINE_PAIRS_PASS', flush=True)


def command_for(engine: str, table: str) -> list[str]:
    """Buat kueri zona-jam yang sepadan dan jalur baca eksplisit."""
    if not IDENTIFIER.fullmatch(table):
        raise ValueError(f'Nama tabel tidak valid: {table}')
    if engine == 'tidb':
        query = ("SET SESSION tidb_isolation_read_engines='tikv'; "
                 "SELECT pickup_zone_id, "
                 "DATE_FORMAT(event_datetime,'%Y-%m-%d %H:00:00'), "
                 "COUNT(*), MIN(request_datetime) "
                 f"FROM htap_experiment.{table} GROUP BY pickup_zone_id, 2 ORDER BY 1,2")
        return ['mysql', '--batch', '--raw', '--skip-column-names', '-h', '127.0.0.1',
                '-P', '4440', '-u', 'root', '-e', query]
    if engine == 'postgres':
        query = ("SELECT pickup_zone_id, "
                 "to_char(date_trunc('hour',event_datetime),'YYYY-MM-DD HH24:MI:SS'), "
                 "COUNT(*), MIN(request_datetime) "
                 f"FROM public.{table} GROUP BY pickup_zone_id, 2 ORDER BY 1,2")
        return ['docker', 'exec', '-i', '--user', 'postgres', 'weeklyaudit-postgres-1',
                'psql', '-X', '-At', '-F', '|', '-v', 'ON_ERROR_STOP=1',
                '-U', 'skripsi', '-d', 'fhvhv', '-c', query]
    raise ValueError(f'Engine tidak valid: {engine}')


def digest_result(engine: str, table: str) -> dict[str, int | str]:
    """Hash setiap baris hasil kanonis tanpa menyimpan jutaan baris di disk."""
    digest = hashlib.sha256()
    rows = total = 0
    separator = '\t' if engine == 'tidb' else '|'
    with subprocess.Popen(command_for(engine, table), stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, text=True, encoding='utf-8') as process:
        assert process.stdout is not None and process.stderr is not None
        for line in process.stdout:
            fields = line.rstrip('\r\n').split(separator)
            if (len(fields) != 4 or not fields[0].isdecimal() or
                    not fields[2].isdecimal() or len(fields[1]) != 19 or len(fields[3]) != 19):
                process.kill()
                raise ValueError(f'Format keluaran {engine} tidak sesuai: {fields[:4]}')
            digest.update(('\t'.join(fields) + '\n').encode('utf-8'))
            rows += 1
            total += int(fields[2])
        error = process.stderr.read().strip()
        status = process.wait()
    if status != 0 or total != EXPECTED_TRIPS or rows == 0:
        raise RuntimeError(f'Hasil {engine}/{table} tidak valid: rows={rows}, '
                           f'total={total}, exit={status}, error={error[:400]}')
    return {'table': table, 'rows': rows, 'sha256': digest.hexdigest(),
            'trip_count_sum': total, 'engine_read': 'tikv' if engine == 'tidb' else 'postgres'}


def audit_engine(engine: str) -> None:
    """Jalankan agregasi hasil akhir untuk semua sembilan target satu DBMS."""
    manifest = json.loads((AUDIT / 'output/weekly-manifest.json').read_text(encoding='utf-8'))
    output = AUDIT / f'output/weekly-{engine}.json'
    if output.exists():
        raise FileExistsError(f'Hasil audit sudah ada, tidak ditimpa: {output}')
    results = {}
    for item in manifest:
        key = f"{item['c']}:{item['k']}"
        results[key] = digest_result(engine, item[engine])
        print(engine, key, results[key]['rows'], results[key]['sha256'], flush=True)
        output.write_text(json.dumps(results, indent=2, sort_keys=True) + '\n',
                          encoding='utf-8')
    if len(results) != 9:
        raise ValueError('Audit sel belum lengkap.')
    print(f'{engine.upper()}_NINE_QUERY_RESULTS_OK', flush=True)


def compare() -> None:
    """Bandingkan hash, jumlah baris, dan total perjalanan sembilan pasangan."""
    output = AUDIT / 'output/weekly-comparison.json'
    if output.exists():
        raise FileExistsError(output)
    tidb = json.loads((AUDIT / 'output/weekly-tidb.json').read_text(encoding='utf-8'))
    postgres = json.loads((AUDIT / 'output/weekly-postgres.json').read_text(encoding='utf-8'))
    if len(tidb) != 9 or set(tidb) != set(postgres):
        raise ValueError('Kunci pasangan tidak lengkap.')
    pairs = {}
    for key in sorted(tidb):
        equal = all(tidb[key][field] == postgres[key][field]
                    for field in ('rows', 'sha256', 'trip_count_sum'))
        pairs[key] = {'equal': equal, 'tidb': tidb[key], 'postgres': postgres[key]}
        print(key, 'MATCH' if equal else 'DIFFER', flush=True)
    output.write_text(json.dumps({'matches': sum(p['equal'] for p in pairs.values()),
                                  'pairs': pairs, 'scope': 'weekly_final_state'},
                                 indent=2, sort_keys=True) + '\n', encoding='utf-8')
    print(f'WEEKLY_FINAL_COMPARISON {sum(p["equal"] for p in pairs.values())}/9', flush=True)


def main() -> None:
    """Terima fase eksplisit agar audit tidak otomatis memulai database lain."""
    parser = argparse.ArgumentParser()
    parser.add_argument('phase', choices=('manifest', 'postgres', 'tidb', 'compare'))
    phase = parser.parse_args().phase
    if phase == 'manifest':
        make_manifest()
    elif phase == 'compare':
        compare()
    else:
        audit_engine(phase)


if __name__ == '__main__':
    main()

