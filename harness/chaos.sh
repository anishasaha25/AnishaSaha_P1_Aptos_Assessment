#!/usr/bin/env bash
# Chaos tests against the running stack (run from anywhere; needs docker + curl on the host).
#
#   harness/chaos.sh kill-during-load   seed, start the 5,000-checkout load, kill -9 app1 mid-run,
#                                       restart it, then wait for every hold to resolve and check invariants
#   harness/chaos.sh kill-payment-provider  kill -9 the payment provider mid-sale, restart it; every
#                                       UNKNOWN payment must reconcile and the money must still add up
#   harness/chaos.sh crash-mid-saga     the brief's example: app1 dies after the payment succeeded
#                                       but before allocation; app2 finishes the saga
set -euo pipefail
cd "$(dirname "$0")/.."
H="docker compose run --rm -T harness python"
MODE="${1:-kill-during-load}"

kill_during_load() {
  docker compose up -d --wait --no-recreate app1 app2 >/dev/null 2>&1
  $H seed.py
  echo ">>> starting load"
  $H load.py --shoppers "${SHOPPERS:-5000}" --run chaos > harness/out/chaos_load.log 2>&1 &
  LOAD_PID=$!
  # Kill once the sale is under way (enough orders exist), so the kill always lands mid-run.
  until [ "$(docker compose exec -T postgres psql -U inventory -Atc 'SELECT count(*) FROM orders')" -ge "${KILL_AT_ORDERS:-100}" ]; do
    sleep 0.1
  done
  echo ">>> kill -9 app1 mid-run ($(date +%T), $(docker compose exec -T postgres psql -U inventory -Atc 'SELECT count(*) FROM orders') orders so far)"
  docker compose kill -s SIGKILL app1
  sleep "${RESTART_AFTER:-15}"
  echo ">>> restarting app1 ($(date +%T))"
  docker compose start app1
  wait "$LOAD_PID" || true
  cat harness/out/chaos_load.log
  $H replay.py --keys 500
  echo ">>> waiting for every hold and saga to resolve (abandoned carts expire after RESERVATION_TTL_S)"
  $H check_invariants.py --wait-drain "${DRAIN_WAIT:-400}"
}

kill_payment_provider() {
  docker compose up -d --wait --no-recreate app1 app2 payment-mock >/dev/null 2>&1
  $H seed.py
  echo ">>> starting load"
  $H load.py --shoppers "${SHOPPERS:-5000}" --run chaos-payment > harness/out/chaos_payment_load.log 2>&1 &
  LOAD_PID=$!
  until [ "$(docker compose exec -T postgres psql -U inventory -Atc 'SELECT count(*) FROM orders')" -ge "${KILL_AT_ORDERS:-100}" ]; do
    sleep 0.1
  done
  echo ">>> kill -9 payment-mock mid-run ($(date +%T), $(docker compose exec -T postgres psql -U inventory -Atc 'SELECT count(*) FROM orders') orders so far)"
  docker compose kill -s SIGKILL payment-mock
  sleep "${RESTART_AFTER:-10}"
  echo ">>> restarting payment-mock ($(date +%T)); it replays its journal"
  docker compose start payment-mock
  wait "$LOAD_PID" || true
  cat harness/out/chaos_payment_load.log
  $H replay.py --keys 500
  echo ">>> waiting for every UNKNOWN payment to be reconciled and every hold to resolve"
  $H check_invariants.py --wait-drain "${DRAIN_WAIT:-400}"
}

crash_mid_saga() {
  docker compose up -d --wait --no-recreate app1 app2 >/dev/null 2>&1
  local key="crash-demo-$(date +%s)"
  local sku="CRASH-$(date +%s)"
  $H -c "from common import add_stock, db; add_stock(db(), {}, {'$sku': 2500}, [('$sku', 'W3', 3, 0)])"
  # The provider will charge immediately but answer only after 1.5 s: app1 is killed in between.
  curl -sf -XPOST localhost:9000/admin/config -H 'content-type: application/json' -d '{"slow_delay_s": 1.5}' >/dev/null
  curl -sf -XPOST localhost:9000/admin/script -H 'content-type: application/json' -d '{"outcomes": ["slow_charge"]}' >/dev/null
  local body="{\"lines\":[{\"sku\":\"$sku\",\"qty\":1}],\"customer\":{\"x_km\":50,\"y_km\":50}}"

  echo ">>> checkout on app1 (key $key)"
  curl -s -m 10 -XPOST localhost:8081/checkout -H "Idempotency-Key: $key" -H 'content-type: application/json' \
       -d "$body" >/dev/null 2>&1 &
  sleep 0.7
  echo ">>> kill -9 app1 while the payment is in flight"
  docker compose kill -s SIGKILL app1
  echo ">>> client retries the same key on app2 (waits for app2's resumer to take over the expired lease)"
  local start=$(date +%s)
  local resp
  resp=$(curl -s -m 60 -XPOST localhost:8082/checkout -H "Idempotency-Key: $key" -H 'content-type: application/json' -d "$body")
  echo "    answer after $(( $(date +%s) - start ))s: $resp"
  local order_id
  order_id=$(echo "$resp" | python3 -c 'import json,sys; print(json.load(sys.stdin)["order_id"])')
  echo ">>> saga log for $order_id:"
  curl -s "localhost:8082/orders/$order_id" | python3 -c "$(cat <<'PY'
import json, sys
o = json.load(sys.stdin)
print("    final status:", o["status"])
for e in o["events"]:
    print("    %s  %-5s %-22s -> %-22s %s" % (e["at"][11:23], e["replica"], e["from_state"],
                                            e["to_state"], e["detail"] or ""))
PY
)"
  curl -sf -XPOST localhost:9000/admin/config -H 'content-type: application/json' -d '{"slow_delay_s": 1.0}' >/dev/null
  docker compose start app1 >/dev/null
  echo ">>> app1 restarted"
}

case "$MODE" in
  kill-during-load) kill_during_load ;;
  kill-payment-provider) kill_payment_provider ;;
  crash-mid-saga) crash_mid_saga ;;
  *) echo "usage: $0 [kill-during-load|kill-payment-provider|crash-mid-saga]"; exit 2 ;;
esac
