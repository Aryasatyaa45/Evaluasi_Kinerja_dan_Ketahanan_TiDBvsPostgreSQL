"""Bandingkan checksum agregasi TiDB dan PostgreSQL per pasangan sel."""

import argparse
import json
from pathlib import Path


def compare(phase: str, folder: Path) -> dict[str, object]:
    """Bandingkan hasil kueri pada dua snapshot akhir yang telah dipulihkan.

    Args:
        phase: Cakupan ``daily`` atau ``monthly``.
        folder: Direktori berisi dua hasil audit DBMS.

    Returns:
        Rekap checksum dan selisih untuk sembilan pasangan.

    Raises:
        ValueError: Jika data fase, pasangan, atau nilai ringkasan tidak sesuai.
    """
    if phase not in ("daily", "monthly") or not folder.is_dir():
        raise ValueError("fase atau direktori audit tidak valid")
    tidb = json.loads((folder / f"{phase}-tidb.json").read_text(encoding="utf-8"))
    postgres = json.loads((folder / f"{phase}-postgres.json").read_text(encoding="utf-8"))
    if set(tidb) != set(postgres) or len(tidb) != 9:
        raise ValueError("Hasil audit tidak mencakup sembilan pasangan yang sama")
    pairs = {}
    for key in sorted(tidb):
        left = tidb[key]
        right = postgres[key]
        equal = all(left[field] == right[field] for field in ("rows", "sha256", "trip_count_sum"))
        pairs[key] = {"equal": equal, "tidb": left, "postgres": right}
        print(phase, key, "MATCH" if equal else "DIFFER", left["rows"], right["rows"], flush=True)
    return {"phase": phase, "matches": sum(item["equal"] for item in pairs.values()), "pairs": pairs}


def main() -> None:
    """Cetak dan simpan ringkasan pembandingan.

    Args:
        Tidak ada. Parameter dibaca dari CLI.

    Returns:
        Tidak ada.

    Raises:
        ValueError: Jika pembandingan tidak lengkap.
    """
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", choices=("daily", "monthly"), required=True)
    parser.add_argument("--folder", type=Path, required=True)
    args = parser.parse_args()
    result = compare(args.phase, args.folder)
    (args.folder / f"{args.phase}-comparison.json").write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    print("COMPARISON", args.phase, result["matches"], "/ 9", flush=True)


if __name__ == "__main__":
    main()
