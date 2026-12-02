"""Bangun pemetaan target dari ringkasan run bulanan yang dicadangkan."""

import json
import re
from pathlib import Path


ROOT = Path("/path/to/experiment-root/artifacts/audits/v2-result-equivalence-20261110")
RUNS = ROOT / "output" / "monthly-targets" / "artifacts" / "runs"
PATTERN = re.compile(r"_c(2880|5760|8640)_k(1|4|8)(?:_|$)")


def main() -> None:
    """Periksa klasifikasi dan keluarkan sembilan pasangan target.

    Args:
        Tidak ada.

    Returns:
        Tidak ada.

    Raises:
        ValueError: Jika pasangan sel atau profil tidak lengkap.
    """
    pairs: dict[tuple[int, int], dict[str, int | str]] = {}
    for file in sorted(RUNS.glob("*/validation-summary.json")):
        match = PATTERN.search(file.parent.name)
        if match is None:
            continue
        engine = "tidb" if "tidb_" in file.parent.name else "postgres"
        record = json.loads(file.read_text(encoding="utf-8"))
        profile = record["profile"].replace("|", "\t").split("\t")
        if profile[:2] != ["20405666", "20405666"]:
            raise ValueError(f"Profil run tidak valid: {file}")
        key = (int(match[1]), int(match[2]))
        pair = pairs.setdefault(key, {"c": key[0], "k": key[1]})
        if engine in pair:
            raise ValueError(f"Run duplikat: {file}")
        pair[engine] = record["target"]
    if len(pairs) != 9 or any(set(pair) != {"c", "k", "tidb", "postgres"} for pair in pairs.values()):
        raise ValueError(f"Manifest belum mencakup sembilan pasangan: {len(pairs)}")
    output = ROOT / "monthly-manifest.json"
    output.write_text(json.dumps([pairs[key] for key in sorted(pairs)], indent=2) + "\n", encoding="utf-8")
    print("MONTHLY_TARGET_PAIRS", len(pairs), flush=True)


if __name__ == "__main__":
    main()

