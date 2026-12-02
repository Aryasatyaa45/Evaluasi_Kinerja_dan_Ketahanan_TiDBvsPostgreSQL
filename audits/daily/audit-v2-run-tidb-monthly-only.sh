#!/usr/bin/env bash
set -euo pipefail

AUDIT=/path/to/experiment-root/artifacts/audits/v2-result-equivalence-20261110
export AUDIT_DB_DATA="$AUDIT/work/monthly"
export AUDIT_DB_LOGS="$AUDIT/work/monthly/logs"
export POSTGRES_PASSWORD=not_used_for_existing_snapshot
COMPOSE=(docker compose -p v2audit -f "$AUDIT/compose.yaml")
trap '"${COMPOSE[@]}" down >/dev/null 2>&1 || true' EXIT

mysql --batch --raw --skip-column-names -h 127.0.0.1 -P 4440 -u root -e 'SELECT 1' | grep -qx '1'
test -f "$AUDIT/output/monthly-postgres.json"
python3 "$AUDIT/audit-v2-results.py" --engine tidb --phase monthly \
  --manifest "$AUDIT/monthly-manifest.json" --output "$AUDIT/output/monthly-tidb.json"

"${COMPOSE[@]}" down
trap - EXIT
printf 'MONTHLY_ROWSTORE_QUERY_AUDIT_COMPLETED\n'

