#!/usr/bin/env bash
# Full harness run against the running stack (`docker compose up -d` first).
# Exits non-zero if any check fails.
set -euo pipefail
cd "$(dirname "$0")/.."
H="docker compose run --rm -T harness python"

echo "=== 1. seed the flash-sale dataset ==="
$H seed.py
echo; echo "=== 2. last-unit race, one shopper per replica ==="
$H race.py --rounds 50
echo; echo "=== 3. flash sale: ${SHOPPERS:-5000} concurrent checkouts (+500 abandoned carts) ==="
$H load.py --shoppers "${SHOPPERS:-5000}" --run main
echo; echo "=== 4. replay 500 idempotency keys ==="
$H replay.py --keys 500
echo; echo "=== 5. allocation quality vs greedy ==="
$H allocation_bench.py
echo; echo "=== 6. invariants (waits for abandoned carts to expire) ==="
$H check_invariants.py --wait-drain "${DRAIN_WAIT:-400}"
