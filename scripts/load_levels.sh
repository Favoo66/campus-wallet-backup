#!/usr/bin/env bash
# B9 / A8: load test at three concurrency levels against one hot sender/receiver pair.
# Runs scripts/load_transfers.py inside the api container (it has httpx installed).
# Usage: ./scripts/load_levels.sh | tee evidence/final/b9_load_run2.log
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a
API=${API_URL:-http://localhost:8000}
REQUESTS=${REQUESTS:-200}
DC="docker compose --profile cluster"

mk() {  # name balance -> account_id
  curl -s -X POST "$API/accounts" -H "X-Admin-Token: $ADMIN_TOKEN" -H "Content-Type: application/json" \
       -d "{\"owner_name\":\"$1-$(date +%s)-$RANDOM\",\"initial_balance\":\"$2\"}" \
    | python3 -c "import sys,json; print(json.load(sys.stdin)['account_id'])"
}

echo "=== B9 load test | $(date -u +%FT%TZ) | commit $(git rev-parse --short HEAD) | $REQUESTS transfers of 1.00 per level ==="
echo "host: $(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -m), $(sysctl -n hw.ncpu 2>/dev/null || echo '?') CPUs; 3 YugabyteDB nodes + MinIO + api + 2 workers on one Docker host"
SENDER=$(mk LoadSender 100000); RECEIVER=$(mk LoadReceiver 0)
echo "sender=$SENDER receiver=$RECEIVER"
for c in 1 5 10; do
  echo "--- CONCURRENCY=$c"
  $DC exec -T -e SENDER_ID="$SENDER" -e RECEIVER_ID="$RECEIVER" -e REQUEST_COUNT="$REQUESTS" -e CONCURRENCY="$c" \
      api python scripts/load_transfers.py
done
echo "--- check: receiver balance must equal the number of successful transfers"
curl -s "$API/accounts" | python3 -c "
import sys, json
for a in json.load(sys.stdin):
    if a['account_id'] in ('$SENDER', '$RECEIVER'):
        print(a['owner_name'], a['balance'])"
