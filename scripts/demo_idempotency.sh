#!/usr/bin/env bash
# B3 evidence: idempotent retry + last-balance race.
# Usage: ./scripts/demo_idempotency.sh | tee evidence/final/b3_idempotency_v2.log
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a
API=${API_URL:-http://localhost:8000}
TS=$(date +%H%M%S)
TMP=$(mktemp -d)

json()    { python3 -c "import sys,json; print(json.load(sys.stdin)$1)"; }
balance() { curl -s "$API/accounts" | python3 -c "import sys,json; print(next(a['balance'] for a in json.load(sys.stdin) if a['account_id']=='$1'))"; }
new_account() {   # name balance -> account_id
  curl -s -X POST "$API/accounts" -H "X-Admin-Token: $ADMIN_TOKEN" -H "Content-Type: application/json" \
       -d "{\"owner_name\":\"$1-$TS\",\"initial_balance\":\"$2\"}" | json "['account_id']"
}
transfer() {      # from to amount key outfile -> prints HTTP code, body goes to outfile
  curl -s -o "$5" -w "%{http_code}" -X POST "$API/transfers" \
       -H "X-Admin-Token: $ADMIN_TOKEN" -H "Content-Type: application/json" -H "Idempotency-Key: $4" \
       -d "{\"from_account\":\"$1\",\"to_account\":\"$2\",\"amount\":\"$3\"}"
}

echo "=== B3 | $(date -u +%FT%TZ) | commit $(git rev-parse --short HEAD) | RUN_ID=$RUN_ID ==="
ALICE=$(new_account Alice 1000); BOB=$(new_account Bob 100)
echo "Alice $ALICE balance=$(balance "$ALICE")"
echo "Bob   $BOB balance=$(balance "$BOB")"

KEY="idem-$TS"
echo; echo "--- 1) first request, Idempotency-Key=$KEY, amount 25.00"
C1=$(transfer "$ALICE" "$BOB" 25.00 "$KEY" "$TMP/t1.json"); T1=$(json "['transfer_id']" < "$TMP/t1.json")
echo "HTTP $C1  transfer_id=$T1"
echo "--- 2) retry with the SAME key"
C2=$(transfer "$ALICE" "$BOB" 25.00 "$KEY" "$TMP/t2.json"); T2=$(json "['transfer_id']" < "$TMP/t2.json")
echo "HTTP $C2  transfer_id=$T2"
[ "$T1" = "$T2" ] && echo "RESULT: same transfer_id -> idempotent OK" || echo "RESULT: DIFFERENT transfer_id -> FAIL"
echo "Alice balance=$(balance "$ALICE") (expect 975.00)"
echo "Bob   balance=$(balance "$BOB") (expect 125.00)"
echo "ledger entries for $T1: $(curl -s "$API/ledger/$T1" | python3 -c 'import sys,json; print(len(json.load(sys.stdin)))') (expect 2)"

echo; echo "--- 3) race: Poor has 100.00, two PARALLEL transfers of 80.00 (different keys)"
POOR=$(new_account Poor 100); R1=$(new_account Rec1 0); R2=$(new_account Rec2 0)
transfer "$POOR" "$R1" 80.00 "race1-$TS" "$TMP/r1.json" > "$TMP/r1.code" &
transfer "$POOR" "$R2" 80.00 "race2-$TS" "$TMP/r2.json" > "$TMP/r2.code" &
wait
echo "request A -> HTTP $(cat "$TMP/r1.code") $(cat "$TMP/r1.json" | head -c 120)"
echo "request B -> HTTP $(cat "$TMP/r2.code") $(cat "$TMP/r2.json" | head -c 120)"
echo "Poor balance=$(balance "$POOR") (expect 20.00, never negative)"
rm -rf "$TMP"
