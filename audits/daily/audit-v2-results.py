"""Audit hasil agregasi akhir dari target eksperimen v2 yang dipulihkan."""

import argparse
import hashlib
import json
import re
import subprocess
from pathlib import Path


IDENTIFIER = re.compile(r"^[a-zA-Z_][a-zA-Z_0-9]*$")


def audited_query(engine: str, table: str, phase: str) -> str:
    """Buat kueri agregasi sesuai DBMS dan jalur baca audit.

    Args:
        engine: Nama DBMS, ``tidb`` atau ``postgres``.
        table: Nama target sel yang tervalidasi.
        phase: ``daily`` atau ``monthly``.

    Returns:
        SQL agregasi kanonis yang diurutkan menurut zona dan jam.

    Raises:
        ValueError: Jika parameter tidak termasuk nilai yang diizinkan.
    """
    if engine not in ("tidb", "postgres") or phase not in ("daily", "monthly"):
        raise ValueError("engine/phase tidak dikenal")
    if not IDENTIFIER.fullmatch(table):
        raise ValueError("nama tabel tidak valid")
    if engine == "postgres":
        return (
            "SELECT pickup_zone_id, "
            "to_char(date_trunc('hour',event_datetime),'YYYY-MM-DD HH24:MI:SS'), "
            "COUNT(*), MIN(request_datetime) "
            f"FROM public.{table} GROUP BY pickup_zone_id, 2 ORDER BY 1,2"
        )
    hint = f"/*+ READ_FROM_STORAGE(TIFLASH[{table}]) */ " if phase == "daily" else ""
    return (
        f"SELECT {hint}pickup_zone_id, "
        "DATE_FORMAT(event_datetime,'%Y-%m-%d %H:00:00'), "
        "COUNT(*), MIN(request_datetime) "
        f"FROM htap_experiment.{table} GROUP BY pickup_zone_id, 2 ORDER BY 1,2"
    )


def audit_command(engine: str, table: str, phase: str) -> list[str]:
    """Susun proses klien SQL untuk snapshot terisolasi.

    Args:
        engine: Nama DBMS.
        table: Nama target sel.
        phase: Cakupan data.

    Returns:
        Argumen proses klien SQL.

    Raises:
        ValueError: Jika konfigurasi kueri tidak valid.
    """
    sql = audited_query(engine, table, phase)
    if engine == "tidb":
        route = "tiflash" if phase == "daily" else "tikv"
        prefix = f"SET SESSION tidb_isolation_read_engines='{route}'; "
        return ["mysql", "--batch", "--raw", "--skip-column-names", "-h", "127.0.0.1", "-P", "4440", "-u", "root", "-e", prefix + sql]
    return [
        "docker", "exec", "-i", "--user", "postgres", "v2audit-postgres-1",
        "psql", "-X", "-At", "-F", "|", "-v", "ON_ERROR_STOP=1",
        "-U", "skripsi", "-d", "fhvhv", "-c", sql,
    ]


def digest_result(command: list[str], engine: str) -> tuple[int, str, int]:
    """Hash setiap baris agregasi tanpa menyimpan hasil berukuran besar.

    Args:
        command: Proses klien SQL.
        engine: DBMS untuk menentukan pemisah hasil.

    Returns:
        Jumlah baris, SHA-256 hasil, dan jumlah perjalanan dalam agregasi.

    Raises:
        ValueError: Jika format hasil SQL tidak sesuai.
        RuntimeError: Jika klien DBMS mengembalikan kesalahan.
    """
    digest = hashlib.sha256()
    rows = 0
    total = 0
    separator = "\t" if engine == "tidb" else "|"
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
        assert process.stdout is not None
        assert process.stderr is not None
        for line in process.stdout:
            fields = line.rstrip("\r\n").split(separator)
            if len(fields) != 4:
                process.kill()
                raise ValueError(f"Format hasil tidak sesuai: {len(fields)} kolom")
            zone, hour, count, earliest = fields
            if not zone.isdecimal() or not count.isdecimal() or len(hour) != 19 or len(earliest) != 19:
                process.kill()
                raise ValueError("Nilai agregasi tidak sesuai format yang diharapkan")
            digest.update(("\t".join(fields) + "\n").encode("utf-8"))
            total += int(count)
            rows += 1
        error = process.stderr.read().strip()
        status = process.wait()
    if status != 0:
        raise RuntimeError(f"Kueri gagal ({status}): {error[:500]}")
    return rows, digest.hexdigest(), total


def main() -> None:
    """Proses manifest target dan simpan ringkasan hash audit.

    Args:
        Tidak ada. Argumen dibaca melalui CLI.

    Returns:
        Tidak ada.

    Raises:
        ValueError: Jika manifest atau hasil tidak valid.
        RuntimeError: Jika proses kueri gagal.
    """
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", required=True, choices=("tidb", "postgres"))
    parser.add_argument("--phase", required=True, choices=("daily", "monthly"))
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    results = {}
    for item in manifest:
        key = f"{item['c']}:{item['k']}"
        if key in results:
            raise ValueError(f"Sel duplikat: {key}")
        table = item[args.engine]
        rows, sha256, total = digest_result(audit_command(args.engine, table, args.phase), args.engine)
        expected = 663563 if args.phase == "daily" else 20405666
        if total != expected:
            raise ValueError(f"Total perjalanan {key}: {total} != {expected}")
        results[key] = {"table": table, "rows": rows, "sha256": sha256, "trip_count_sum": total}
        print(args.engine, args.phase, key, rows, sha256, flush=True)
        args.output.write_text(json.dumps(results, indent=2, sort_keys=True) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
