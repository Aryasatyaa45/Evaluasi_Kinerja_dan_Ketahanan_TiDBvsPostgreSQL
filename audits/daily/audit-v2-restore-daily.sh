#!/usr/bin/env bash
set -euo pipefail

AUDIT=/path/to/experiment-root/artifacts/audits/v2-result-equivalence-20261110
DAILY="$AUDIT/work/daily"
printf '%s  %s\n' \
  'd8810b9c81a75a2f18c5292e0b1683ceaad4b303e761d42822a12c416a6564cd' "$AUDIT/input/physical-db-snapshot-stopped.tar.gz" \
  '40d31897bdf12de48356712e105eaa1cf384df986e9871923ed3b01c60a9ed8e' "$AUDIT/input/postgres-data-snapshot-stopped.tar.gz" | sha256sum -c
mkdir -p "$DAILY/tidb" "$DAILY/postgres" "$DAILY/logs/tidb" "$AUDIT/output"

tar -xzf "$AUDIT/input/physical-db-snapshot-stopped.tar.gz" \
  --no-same-owner --strip-components=1 -C "$DAILY/tidb" data/
tar -xzf "$AUDIT/input/postgres-data-snapshot-stopped.tar.gz" \
  --no-same-owner --strip-components=2 -C "$DAILY/postgres" data/postgres/
sudo chown -R 999:999 "$DAILY/postgres"
test -f "$DAILY/postgres/PG_VERSION"
test -d "$DAILY/tidb/tikv"
test -d "$DAILY/tidb/pd"
printf 'DAILY_SNAPSHOTS_EXTRACTED\n'

