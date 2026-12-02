#!/usr/bin/env bash
set -euo pipefail

AUDIT=/path/to/experiment-root/artifacts/audits/v2-result-equivalence-20261110
MONTH="$AUDIT/work/monthly"
TIDB_ARCHIVE="$AUDIT/input/tidb-bulanan-no-restart-20261110.tar.gz"
PG_ARCHIVE="$AUDIT/input/postgres-bulanan-no-restart-20261110.tar.gz"
printf '%s  %s\n' \
  '8c370a55d9a4e4c40baf69992e8ec9c51e784dd815a62eafcbd916655041f0e1' "$TIDB_ARCHIVE" \
  '5ace0a8c404ddc2a15280a157b49fe440dfec05dd17eb11c9b5d117a8cc2a335' "$PG_ARCHIVE" | sha256sum -c
mkdir -p "$MONTH/tidb" "$MONTH/postgres" "$MONTH/logs/tidb" "$AUDIT/output/monthly-targets"

# Hanya salinan data dan ringkasan target; arsip asli di Q: tetap utuh.
tar -xzf "$TIDB_ARCHIVE" --no-same-owner --strip-components=3 \
  -C "$MONTH/tidb" compose/tidb-htap-pinned/data/
tar -xzf "$PG_ARCHIVE" --no-same-owner --strip-components=2 \
  -C "$MONTH/postgres" data/postgres/
for archive in "$TIDB_ARCHIVE" "$PG_ARCHIVE"; do
  tar -xzf "$archive" --no-same-owner -C "$AUDIT/output/monthly-targets" \
    --wildcards 'artifacts/runs/*/validation-summary.json' 'artifacts/runs/*/query.sql'
done
sudo chown -R 999:999 "$MONTH/postgres"
test -f "$MONTH/postgres/PG_VERSION"
test -d "$MONTH/tidb/tikv"
test -d "$MONTH/tidb/pd"
printf 'MONTHLY_SNAPSHOTS_EXTRACTED\n'

