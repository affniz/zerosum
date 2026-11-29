#!/bin/sh
# Hot-account contention probe: runs the load test against 2 wallets while sampling what
# Postgres backends are waiting on, and counts MultiXacts created during the run.
#
#   make up && sh scripts/hot_row_probe.sh
#
# Expected on the current code: 0 MultiXacts, waits dominated by Lock:transactionid /
# Lock:tuple (plain row-lock queueing). See docs/DESIGN.md, "Lock ordering and MultiXacts".
set -eu

psql() { docker compose exec -T db psql -U ledger -d ledger -tA -c "$1"; }
next_mxid() { psql "checkpoint" >/dev/null; psql "select next_multixact_id from pg_control_checkpoint()"; }

out=$(mktemp -d)
before=$(next_mxid)
uv run python scripts/loadtest.py --accounts 2 --concurrency 32 --duration 12 > "$out/load.txt" 2>&1 &
load_pid=$!
sleep 5
for _ in $(seq 1 25); do
    psql "select coalesce(wait_event_type || ':' || wait_event, 'CPU')
            from pg_stat_activity
           where datname = 'ledger' and state = 'active' and pid <> pg_backend_pid()" >> "$out/waits.txt"
    sleep 0.2
done
wait "$load_pid"
after=$(next_mxid)

grep -E '^\|' "$out/load.txt"
echo
echo "MultiXacts created during run: $((after - before))"
echo "Wait events (sampled backends):"
sort "$out/waits.txt" | uniq -c | sort -rn | head -6
rm -rf "$out"
