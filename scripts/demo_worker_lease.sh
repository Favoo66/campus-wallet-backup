#!/usr/bin/env bash
# B5 / A6 evidence and live demo: backup-worker lease recovery.
#   Part 1: worker-1 is KILLED mid-job -> lease expires -> worker-2 reclaims (attempts=2) -> VERIFIED
#   Part 2: worker-1 is FROZEN mid-job (docker pause) -> worker-2 reclaims -> worker-1 wakes up and
#           its late completion is rejected by "WHERE worker_id=%s AND status='RUNNING'" (app/worker.py)
# Usage: ./scripts/demo_worker_lease.sh | tee evidence/final/b5_lease_run2.log
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a
API=${API_URL:-http://localhost:8000}
DC="docker compose --profile cluster"
TMP=$(mktemp -d)
T0=$SECONDS

q() { $DC exec -T yb1 bin/ysqlsh -h yb1 -U yugabyte -d yugabyte -At -c "$1"; }
job() {
  q "SELECT status||' worker='||coalesce(worker_id,'-')||' attempts='||attempts||' lease_until='||coalesce(to_char(lease_until,'HH24:MI:SS'),'-')||' now='||to_char(now(),'HH24:MI:SS') FROM backup_jobs WHERE file_id='$1'"
}
upload() {  # name -> file_id
  echo "lease demo $1 $(date -u +%FT%TZ) $RANDOM" > "$TMP/$1.txt"
  curl -s -X POST "$API/files?owner_name=lease-demo" -H "X-Admin-Token: $ADMIN_TOKEN" -F "file=@$TMP/$1.txt" \
    | python3 -c "import sys,json; print(json.load(sys.stdin)['file_id'])"
}
say() { echo "  [t+$((SECONDS-T0))s] $*"; }
wait_state() {  # file_id regex max_seconds: prints every change of the job row until it matches
  local last="" cur i
  for ((i=0; i<$3; i++)); do
    cur=$(job "$1")
    if [ "$cur" != "$last" ]; then say "$cur"; last=$cur; fi
    if echo "$cur" | grep -qE "$2"; then return 0; fi
    sleep 1
  done
  say "TIMEOUT waiting for: $2"; return 1
}

echo "=== B5 worker lease recovery | $(date -u +%FT%TZ) | commit $(git rev-parse --short HEAD) | LEASE_SECONDS=${LEASE_SECONDS:-15} ==="
echo "--- setup: both workers slowed down with WORKER_DELAY_SECONDS=12, only worker-1 running"
WORKER_DELAY_SECONDS=12 $DC up -d backup-worker-1 backup-worker-2 >/dev/null 2>&1
$DC stop backup-worker-2 >/dev/null 2>&1
sleep 3

echo; echo "=== PART 1: worker-1 crashes (SIGKILL) in the middle of a job ==="
F1=$(upload crash); T0=$SECONDS; echo "uploaded file_id=$F1"
wait_state "$F1" "RUNNING worker=worker-1" 30
$DC kill backup-worker-1 >/dev/null 2>&1; say "EVENT: docker compose kill backup-worker-1 (crash)"
$DC start backup-worker-2 >/dev/null 2>&1; say "EVENT: backup-worker-2 started"
wait_state "$F1" "VERIFIED" 90

echo; echo "=== PART 2: worker-1 freezes (docker pause) mid-job and wakes up after worker-2 took over ==="
$DC stop backup-worker-2 >/dev/null 2>&1
$DC start backup-worker-1 >/dev/null 2>&1
sleep 3
F2=$(upload pause); T0=$SECONDS; echo "uploaded file_id=$F2"
wait_state "$F2" "RUNNING worker=worker-1" 30
$DC pause backup-worker-1 >/dev/null 2>&1; say "EVENT: docker compose pause backup-worker-1 (frozen, still thinks it owns the job)"
$DC start backup-worker-2 >/dev/null 2>&1; say "EVENT: backup-worker-2 started"
wait_state "$F2" "worker=worker-2" 60
$DC unpause backup-worker-1 >/dev/null 2>&1; say "EVENT: docker compose unpause backup-worker-1 (stale worker wakes up)"
wait_state "$F2" "VERIFIED" 60
sleep 5
echo "--- backup-worker-1 log (expect: completion ignored because another worker owns job):"
$DC logs --no-log-prefix --since 5m backup-worker-1 | grep -E "ignored|$F2" | tail -5 || true
echo "--- backup-worker-2 log:"
$DC logs --no-log-prefix --since 5m backup-worker-2 | grep -E "$F1|$F2" | tail -5 || true

echo; echo "--- restore normal settings from .env (WORKER_DELAY_SECONDS=${WORKER_DELAY_SECONDS:-0}), both workers up"
$DC up -d backup-worker-1 backup-worker-2 >/dev/null 2>&1
q "SELECT 'backup_jobs '||status||': '||count(*) FROM backup_jobs GROUP BY status ORDER BY status"
rm -rf "$TMP"
