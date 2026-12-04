#!/usr/bin/env bash
# The single proof run for the definition of done: fresh stack, flash load through nginx,
# kill -9 of one replica in the middle of it, then every check. Prints one PASS/FAIL row
# per item, writes harness/out/run_summary.md and exits 1 on any FAIL.
#
#   bash harness/run_all.sh          real TTL (300 s), 5,000 checkouts, replica down 20 s
#   FAST=1 bash harness/run_all.sh   TTL 20 s, 1,000 checkouts, replica down 8 s
#
# N counts shoppers: 70% express checkout, 20% reserve then checkout, 10% reserve and
# abandon (the abandoned ones all start in the first ~3 s). In full mode the abandoned holds expire after 300 s, so the run takes ~6 min.
#
# Then the hot-SKU benchmark (1 vs 8 shards, ~1 min; reseeds before every run) and the
# invariant checker once more, on the 8-shard data the benchmark leaves.
#
# This script runs on the host and needs only Docker (compose v2), make and bash. It drives
# compose; every Python step runs in a one-off `harness` container on the compose network,
# so no request goes through Docker's host port forwarding.
#
# Overrides: N, CONCURRENCY, SEED, DOWN_S, KILL_AFTER_ORDERS, KILL_AFTER_HELD, KILL_AT_S.
# WARNING: it starts with `docker compose down -v`, which deletes the database.
set -u -o pipefail

# The folder name contains spaces and "&": every path stays quoted.
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT" || exit 1
# "${HARNESS_PY[@]}" harness/<script> ...: -T because there is no terminal; --progress quiet keeps
# compose's own "Container ... Created" lines out of the logs and the report.
HARNESS_PY=(docker compose --progress quiet --profile harness run --rm -T harness python)
OUT="$ROOT/harness/out"
LOGS="$OUT/logs"
SUMMARY="$OUT/run_summary.md"
RESULTS="harness/out/results.jsonl"  # relative: the same file on the host and in the container

SEED="${SEED:-42}"
CONCURRENCY="${CONCURRENCY:-300}"
KILL_SERVICE=app1
QUIET_LIMIT_S=360
# The kill comes as soon as this many orders AND this many HELD reservations exist (T+10 s
# at the latest, which then fails row 4): the flash stock sells out within seconds, and a
# kill after that would find no checkout saga and no hold in progress to interrupt.
KILL_AFTER_ORDERS="${KILL_AFTER_ORDERS:-150}"
KILL_AFTER_HELD="${KILL_AFTER_HELD:-50}"
KILL_AT_S="${KILL_AT_S:-10}"
if [ "${FAST:-0}" = "1" ]; then
    MODE=fast; TTL=20; N="${N:-1000}"; DOWN_S="${DOWN_S:-8}"
else
    MODE=full; TTL=300; N="${N:-5000}"; DOWN_S="${DOWN_S:-20}"
fi

# The stack runs as `make up` would: no test switches, no forced PSP outcome.
unset TEST_MODE CRASH_AT DB_POOL_SIZE FORCE_OUTCOME
export RESERVATION_TTL_S="$TTL" SEED

mkdir -p "$LOGS"
rm -f "$LOGS"/*.log "$OUT/results.jsonl" "$OUT/load_stats.json"  # the committed summary stays until replaced

step() { echo; echo "== $(date '+%H:%M:%S') $*"; }
die() { echo "run_all: $*" >&2; exit 1; }

# Docker Compose: `cgroup:` needs 2.15 (Compose docs), the global `--progress quiet` flag
# came later (about 2.20, from the release notes; not tested). Tested on v5.8.1. Checked
# both by version and by trying the flag, so the message is right even if 2.20 is not.
MIN_COMPOSE=2.20.0
check_compose() {
    local version major minor patch min_major min_minor min_patch
    version="$(docker compose version --short 2>/dev/null)" ||
        die "'docker compose' (Compose v2 plugin) not found; install Docker Compose >= $MIN_COMPOSE"
    version="${version#v}"
    IFS=. read -r major minor patch <<<"${version%%[-+]*}"
    IFS=. read -r min_major min_minor min_patch <<<"$MIN_COMPOSE"
    if (( major < min_major || (major == min_major && (minor < min_minor ||
            (minor == min_minor && ${patch:-0} < min_patch))) )); then
        die "Docker Compose $version is too old: the harness needs >= $MIN_COMPOSE (tested on 5.8.1)"
    fi
    docker compose --progress quiet version >/dev/null 2>&1 ||
        die "Docker Compose $version does not support '--progress quiet'; please update Compose"
}
check_compose
# run <log name> <command...>: show the output and keep it.
run() { local name="$1"; shift; "$@" 2>&1 | tee "$LOGS/$name.log"; }

LOAD_PID=""
interrupted() {
    [ -n "$LOAD_PID" ] && kill "$LOAD_PID" 2>/dev/null
    docker compose start "$KILL_SERVICE" >/dev/null 2>&1
    exit 130
}
trap interrupted INT TERM

step "reset the stack ($MODE mode, RESERVATION_TTL_S=$TTL)"
run reset docker compose down -v || die "docker compose down failed"
run up docker compose up -d --build --wait || die "the stack did not start"
run build docker compose --profile harness build harness || die "the harness image did not build"

step "seed the flash scenario, reset the mock PSP (random outcomes, seed $SEED)"
run seed "${HARNESS_PY[@]}" harness/datagen.py --scenario flash --seed "$SEED" || die "seeding failed"

step "load: $N shoppers, concurrency $CONCURRENCY (in the background)"
"${HARNESS_PY[@]}" harness/load_checkout.py --n "$N" --concurrency "$CONCURRENCY" --seed "$SEED" \
    >"$LOGS/load.log" 2>&1 &
LOAD_PID=$!

step "kill $KILL_SERVICE at $KILL_AFTER_ORDERS orders and $KILL_AFTER_HELD HELD reservations, down $DOWN_S s"
run trigger "${HARNESS_PY[@]}" harness/invariant_checker.py --wait-orders "$KILL_AFTER_ORDERS" \
    --wait-held "$KILL_AFTER_HELD" --timeout "$KILL_AT_S"
run chaos bash "$ROOT/harness/chaos_kill.sh" "$KILL_SERVICE" "$DOWN_S"
CHAOS_RC=$?
# KILL_EPOCH: just before the kill (recovery time is counted from here).
# DEAD_EPOCH: the container is confirmed dead (was the load still running then?).
KILL_EPOCH="$(sed -n 's/.*epoch=\([0-9.]*\) killing.*/\1/p' "$LOGS/chaos.log" | head -1)"
DEAD_EPOCH="$(sed -n 's/.*epoch=\([0-9.]*\) .* is exited.*/\1/p' "$LOGS/chaos.log" | head -1)"

step "wait for the load to finish"
wait "$LOAD_PID"
LOAD_PID=""
cat "$LOGS/load.log"
[ -n "$KILL_EPOCH" ] && [ -n "$DEAD_EPOCH" ] || die "the replica was not killed, see $LOGS/chaos.log"
run midrun "${HARNESS_PY[@]}" harness/load_checkout.py --kill-report "$DEAD_EPOCH"

step "wait until nothing is reserved and no saga is open (limit $QUIET_LIMIT_S s from the kill)"
run quiet "${HARNESS_PY[@]}" harness/invariant_checker.py --wait-quiet "$QUIET_LIMIT_S" --since "$KILL_EPOCH" \
    --killed "$KILL_SERVICE" --results "$RESULTS" --ttl "$TTL"

# Every app log line of the proof run, kept (gitignored) before anything reseeds the data.
# app1 was restarted, not recreated, so its log still holds the lines from before the kill.
docker compose logs --no-log-prefix app1 app2 >"$LOGS/app.log" 2>/dev/null
step "false OUT_OF_STOCK candidates (all 5 attempts lost a race)"
run oos "${HARNESS_PY[@]}" harness/load_checkout.py --oos-report "harness/out/logs/app.log"

step "invariants, safety stock and charge reconciliation"
run invariants "${HARNESS_PY[@]}" harness/invariant_checker.py --results "$RESULTS"

step "idempotency replay"
run idem "${HARNESS_PY[@]}" harness/idem_replay.py --seed "$SEED"

step "allocation explanation API"
run explain "${HARNESS_PY[@]}" harness/invariant_checker.py --explain-sample 100 --seed "$SEED"

# Not a PASS/FAIL row: anything the replicas themselves logged as an error.
grep '"level": "ERROR"' "$LOGS/app.log" >"$LOGS/app_errors_raw.log"
sed -n 's/.*"event": "\([^"]*\)".*/\1/p' "$LOGS/app_errors_raw.log" | sort | uniq -c >"$LOGS/app_errors.log"

step "allocation benchmark against the greedy baseline (on freshly seeded flash stock)"
run reseed "${HARNESS_PY[@]}" harness/datagen.py --scenario flash --seed "$SEED" || die "re-seeding failed"
run alloc "${HARNESS_PY[@]}" harness/alloc_bench.py --seed "$SEED"

step "hot-SKU benchmark: 1 vs 8 shards (reseeds the hot-sku scenario before every run)"
# Through make: that target is the one place that hands the benchmark its container ids.
# The committed report goes first, so a failed bench can never leave old numbers behind.
rm -f "$OUT/hot_sku.md"
run hot_sku make -s --no-print-directory hot-sku-bench SEED="$SEED"
HOT_RC=$?

step "invariants again, on the sharded hot-SKU data the benchmark left"
run hot_invariants "${HARNESS_PY[@]}" harness/invariant_checker.py
HOT_CHECK_RC=$?

# ---------------------------------------------------------------- the verdict

# get <tag> <log name>: sets RESULT and DETAIL from that step's SUMMARY line.
get() {
    local line
    line="$(grep "^SUMMARY $1 " "$LOGS/$2.log" | tail -1)"
    if [ -z "$line" ]; then
        RESULT=FAIL
        DETAIL="the step gave no result, see harness/out/logs/$2.log"
    else
        line="${line#SUMMARY $1 }"
        RESULT="${line%% *}"
        DETAIL="${line#* }"
    fi
}

FAILED=0
TABLE="| # | Definition of done | Result | Evidence |
|---|---|---|---|"
row() { # row <number> <name> <result> <evidence>
    [ "$3" = FAIL ] && FAILED=1
    TABLE="$TABLE
| $1 | $2 | $3 | $4 |"
}

get dod1 invariants; INVARIANT=$RESULT
row 1 "Stock invariant, per (SKU, node) and per bucket" "$RESULT" "$DETAIL"
get dod2 invariants
row 2 "Safety stock kept; no allocation without stock; PSP charges match orders" "$RESULT" "$DETAIL"
get dod3 idem
row 3 "Idempotent replay: no new orders, same answers" "$RESULT" "$DETAIL"

ROW4=PASS
EVIDENCE=""
for source in quiet:quiet trigger:trigger midrun:midrun dod4:invariants load:load; do
    get "${source%%:*}" "${source##*:}"
    [ "$RESULT" = PASS ] || ROW4=FAIL
    EVIDENCE="$EVIDENCE${EVIDENCE:+; }$DETAIL"
done
[ "$CHAOS_RC" -eq 0 ] || { ROW4=FAIL; EVIDENCE="$EVIDENCE; $KILL_SERVICE did not come back healthy"; }
[ "$INVARIANT" = PASS ] || { ROW4=FAIL; EVIDENCE="$EVIDENCE; stock invariant broken (row 1)"; }
row 4 "kill -9 of $KILL_SERVICE mid-run: recovered within 6 min" "$ROW4" "$EVIDENCE"

get dod5 alloc
row 5 "Split-shipment rate strictly below greedy" "$RESULT" "$DETAIL"

# Row 6 passes when the benchmark completed with the invariant intact (its own PASS, exit 0,
# report written), the re-check of its data passes, and the explanation API passes. The
# size of the gain is evidence, not a pass condition.
ROW6=PASS
get hot_sku hot_sku; HOT_DETAIL=$DETAIL
[ "$RESULT" = PASS ] && [ "$HOT_RC" -eq 0 ] && [ -s "$OUT/hot_sku.md" ] || ROW6=FAIL
if [ "$HOT_CHECK_RC" -eq 0 ]; then HOT_CHECK=PASS; else HOT_CHECK=FAIL; ROW6=FAIL; fi
get explain explain; EXPLAIN_RESULT=$RESULT; EXPLAIN_DETAIL=$DETAIL
[ "$EXPLAIN_RESULT" = PASS ] || ROW6=FAIL
row 6 "Level 3: hot-SKU throughput gain; explanation API" "$ROW6" \
    "hot-SKU 1 vs 8 shards: $HOT_DETAIL; invariant re-check on the 8-shard data $HOT_CHECK. Explanation API $EXPLAIN_RESULT: $EXPLAIN_DETAIL"

if [ "$FAILED" -eq 0 ]; then VERDICT="no FAIL"; else VERDICT="FAIL"; fi
block() { # block <title> <file> : a fenced copy of a log, without the SUMMARY lines
    printf '\n## %s\n\n```\n' "$1"
    grep -v '^SUMMARY ' "$2"
    printf '```\n'
}
{
    echo "# Harness run summary"
    echo
    echo "$MODE mode: $N shoppers, concurrency $CONCURRENCY, seed $SEED, RESERVATION_TTL_S=$TTL."
    echo "Finished $(date -u '+%Y-%m-%dT%H:%M:%SZ'). Verdict: $VERDICT."
    echo
    echo "$TABLE"
    cat "$LOGS/load.log" "$LOGS/oos.log" >"$LOGS/load_and_oos.log"
    block "Load" "$LOGS/load_and_oos.log"
    cat "$LOGS/trigger.log" "$LOGS/chaos.log" >"$LOGS/kill.log"
    block "Replica kill" "$LOGS/kill.log"
    block "Recovery after the kill" "$LOGS/quiet.log"
    block "Invariant checks" "$LOGS/invariants.log"
    block "Idempotency replay" "$LOGS/idem.log"
    echo
    echo "## Allocation benchmark (greedy baseline)"
    echo
    sed -n '/^|/,$p' "$OUT/alloc_bench.md"
    echo
    echo "## Hot-SKU benchmark (1 vs 8 shards)"
    echo
    if [ -s "$OUT/hot_sku.md" ]; then
        sed -n '/^## Medians/,$p' "$OUT/hot_sku.md" | sed 's/^## /### /'
    else
        echo "Not produced: see harness/out/logs/hot_sku.log."
    fi
    printf '\n## ERROR lines in the app logs (count, event)\n\n```\n'
    if [ -s "$LOGS/app_errors.log" ]; then cat "$LOGS/app_errors.log"; else echo "none"; fi
    printf '```\n'
} >"$SUMMARY"

step "result ($MODE mode)"
echo "$TABLE"
echo
grep -v '^SUMMARY ' "$LOGS/load.log"
grep -v '^SUMMARY ' "$LOGS/oos.log"
echo
echo "app ERROR log lines: $(wc -l <"$LOGS/app_errors_raw.log" | tr -d ' ')"
echo "verdict: $VERDICT. Full report: $SUMMARY"
echo "The stack is left running with the hot-sku stock (8 shards); \`make up\` restores the default settings."
exit "$FAILED"
