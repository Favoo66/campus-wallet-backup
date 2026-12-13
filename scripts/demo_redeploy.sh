#!/usr/bin/env bash
# B8 / A7 evidence and live demo: redeploy the whole stack from the git checkout, data must survive.
#   snapshot BEFORE -> docker compose down (volumes kept) -> up --build -> snapshot AFTER -> compare
#   + an old receipt backup is downloaded and its sha256 checked against the catalogue
#   + MinIO bucket is private (anonymous request refused) and .env is not tracked by git
# Usage: ./scripts/demo_redeploy.sh | tee evidence/final/b8_redeploy_run2.log
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a
API=${API_URL:-http://localhost:8000}
DC="docker compose --profile cluster"
TMP=$(mktemp -d)

q() { $DC exec -T yb1 bin/ysqlsh -h yb1 -U yugabyte -d yugabyte -At -c "$1"; }
snapshot() {
  q "SELECT 'accounts='||count(*)||' total_balance='||coalesce(sum(balance),0) FROM accounts WHERE run_id='$RUN_ID'"
  q "SELECT 'transfers='||count(*) FROM transfers WHERE run_id='$RUN_ID'"
  q "SELECT 'ledger_entries='||count(*)||' net='||coalesce(sum(CASE WHEN direction='CREDIT' THEN amount ELSE -amount END),0) FROM ledger_entries"
  q "SELECT 'files='||count(*)||' with_backup='||count(backup_key) FROM files WHERE run_id='$RUN_ID'"
  q "SELECT 'backup_jobs_verified='||count(*) FROM backup_jobs WHERE status='VERIFIED'"
}
wait_health() {
  local i
  for ((i=0; i<240; i+=3)); do
    if curl -s -m 3 "$API/health" | grep -q '"ok"'; then echo "$i"; return 0; fi
    sleep 3
  done
  echo "not healthy after 240"; return 1
}

echo "=== B8 redeploy | $(date -u +%FT%TZ) | commit $(git rev-parse --short HEAD) | RUN_ID=$RUN_ID ==="
echo "--- git working tree (empty = deployed code is exactly the committed code):"
git status --short -- app tests scripts Dockerfile docker-compose.yml requirements.txt
echo "--- snapshot BEFORE"
snapshot | tee "$TMP/before.txt"
RECEIPT=$(q "SELECT file_id||' '||sha256 FROM files WHERE run_id='$RUN_ID' AND file_kind='RECEIPT' AND backup_key IS NOT NULL ORDER BY created_at LIMIT 1")
echo "oldest backed-up receipt: $RECEIPT"

echo; echo "--- docker compose down (named volumes are kept: no -v)"
$DC down 2>&1 | tail -3
echo "volumes still present:"
docker volume ls --format '{{.Name}}' | grep -E 'yb[123]-data|minio-data'

echo; echo "--- docker compose up -d --build"
START=$SECONDS
$DC up -d --build 2>&1 | tail -3
echo "API healthy after $(wait_health) s (measured $((SECONDS-START)) s incl. build)"
curl -s "$API/health"; echo

echo; echo "--- snapshot AFTER"
snapshot | tee "$TMP/after.txt"
if diff "$TMP/before.txt" "$TMP/after.txt" >/dev/null; then echo "RESULT: snapshots IDENTICAL -> data survived the redeploy"; else echo "RESULT: snapshots DIFFER:"; diff "$TMP/before.txt" "$TMP/after.txt" || true; fi

FILE_ID=${RECEIPT%% *}; SHA=${RECEIPT##* }
curl -s -o "$TMP/receipt.json" "$API/files/$FILE_ID/download/backup"
GOT=$(shasum -a 256 "$TMP/receipt.json" | cut -d' ' -f1)
echo "old receipt backup sha256 catalogue=$SHA downloaded=$GOT -> $([ "$SHA" = "$GOT" ] && echo MATCH || echo MISMATCH)"

echo; echo "--- security checks"
echo "anonymous GET on bucket (expect 403): HTTP $(curl -s -o /dev/null -w '%{http_code}' "${S3_ENDPOINT_URL:-http://localhost:9000}/$S3_BUCKET/")"
echo ".env tracked by git (expect 0): $(git ls-files .env | wc -l | tr -d ' ')"
echo ".gitignore contains .env: $(grep -qx '.env' .gitignore && echo yes || echo no)"
rm -rf "$TMP"
