#!/bin/bash
# tests/e2e/test_container_init.sh — a SIGKILLed postmaster must not leave
# zombie processes, and the node must rejoin by itself
#
# Why: when the postmaster is killed, its children are re-parented to PID 1. If
# PID 1 does not reap them they stay defunct, `kill -0` on the PID in
# postmaster.pid keeps succeeding, `pg_ctl start` refuses ("another server might
# be running"), the single-user crash recovery before pg_rewind fails ("lock file
# postmaster.pid already exists"), and the node sits in the rewind hold. The
# image runs tini as PID 1 to prevent this.
#
# Scenario (default CI_TARGET=replica; CI_TARGET=primary kills the primary's postmaster):
#   precondition: PID 1 is tini, a primary exists, the victim streams WAL, and
#     the killed postmaster really dies (a zombie or a missing PID both count);
#   action:       kill -9 the postmaster of the victim (the PID in postmaster.pid);
#   expected:     no defunct process in the container, no pg-ha.rewind_failed,
#     /health 200, the victim is a running streaming replica again within
#     CI_RECOVERY_TIMEOUT seconds (default 120), the primary accepts a write and
#     the victim replays it, and every node reports running.
#
# The expected result is a FAIL on an image without an init (the image built
# before tini was added) and a PASS on the current image. The step prints the
# image IDs it ran against.
#
# Run against an already running 3-node dev cluster (one docker task at a time).
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"
log_section "TEST: SIGKILLed postmaster leaves no zombies and the node rejoins"
CI_TARGET="${CI_TARGET:-replica}"
CI_RECOVERY_TIMEOUT="${CI_RECOVERY_TIMEOUT:-120}"
PGDATA_DIR=/var/lib/postgresql/data
invalid() {
    TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1))
    log_fail "INVALID: $* (the checks below would not mean anything)"
    print_results
    exit 1
}
count_zombies() { # <container>; prints the number of defunct processes, or "unknown"
    local out
    out=$(docker exec "$1" sh -c 'for f in /proc/[0-9]*/status; do sed -n "s/^State:[[:space:]]*\(.\).*/\1/p" "$f" 2>/dev/null; done' 2>/dev/null) || { echo unknown; return; }
    printf '%s\n' "$out" | grep -c '^Z$'
}
pm_pid() { docker exec "$1" head -n 1 "$PGDATA_DIR/postmaster.pid" 2>/dev/null | tr -d '[:space:]'; }
replica_streaming() { # <container>
    [ "$(docker exec "$1" psql -U "$PG_USER" -d postgres -Atc "select status from pg_stat_wal_receiver" 2>/dev/null | tr -d '[:space:]')" = "streaming" ]
}

# --- Preconditions ---
log_info "images: $(docker inspect --format '{{.Name}} {{.Image}}' "${CONTAINERS[@]}" | tr '\n' ' ')"
wait_for_cluster_ready 120 > /dev/null || invalid "cluster not ready"
PRIMARY_URL=$(get_primary)
[ -n "$PRIMARY_URL" ] || invalid "no primary"
PRIMARY_C=$(node_url_to_container "$PRIMARY_URL")
if [ "$CI_TARGET" = primary ]; then
    VICTIM_URL="$PRIMARY_URL"
else
    VICTIM_URL=$(get_replicas | head -n 1)
fi
[ -n "$VICTIM_URL" ] || invalid "no victim node for CI_TARGET=$CI_TARGET"
VICTIM=$(node_url_to_container "$VICTIM_URL")
log_info "primary=$PRIMARY_C victim=$VICTIM (CI_TARGET=$CI_TARGET)"

PID1_COMM=$(docker exec "$VICTIM" cat /proc/1/comm 2>/dev/null | tr -d '[:space:]')
log_info "PID 1 in $VICTIM: comm=$PID1_COMM cmdline=$(docker exec "$VICTIM" sh -c "tr '\\0' ' ' < /proc/1/cmdline")"
assert_eq "tini" "$PID1_COMM" "PID 1 in $VICTIM is tini"

[ "$(count_zombies "$VICTIM")" = 0 ] || invalid "$VICTIM already has defunct processes before the kill"
if [ "$CI_TARGET" != primary ]; then
    replica_streaming "$VICTIM" || invalid "$VICTIM is not a streaming replica before the kill"
fi
OLD_PM=$(pm_pid "$VICTIM")
[ -n "$OLD_PM" ] || invalid "no postmaster.pid on $VICTIM"
docker exec "$VICTIM" test ! -e "$PGDATA_DIR/pg-ha.rewind_failed" || invalid "pg-ha.rewind_failed already exists on $VICTIM"

# --- Action ---
START=$SECONDS
docker exec "$VICTIM" kill -9 "$OLD_PM"
log_info "sent SIGKILL to postmaster $OLD_PM on $VICTIM"
sleep 1
# The old postmaster must really be gone as a running process: either its PID is
# no longer there (reaped) or it is a zombie.
STATE=$(docker exec "$VICTIM" sh -c "sed -n 's/^State:[[:space:]]*\(.\).*/\1/p' /proc/$OLD_PM/status 2>/dev/null")
case "$STATE" in
    ""|Z) log_pass "postmaster $OLD_PM is dead (state '${STATE:-gone}')" ; TESTS_RUN=$((TESTS_RUN + 1)); TESTS_PASSED=$((TESTS_PASSED + 1)) ;;
    *) invalid "postmaster $OLD_PM is still alive (state $STATE) after SIGKILL" ;;
esac

# --- Recovery ---
recovered=false
while [ $((SECONDS - START)) -lt "$CI_RECOVERY_TIMEOUT" ]; do
    NEW_PM=$(pm_pid "$VICTIM")
    if [ -n "$NEW_PM" ] && [ "$NEW_PM" != "$OLD_PM" ] \
        && [ "$(get_node_state "$VICTIM_URL")" = "running" ] \
        && { { [ "$(http_get_status "$VICTIM_URL/replica")" = "200" ] && replica_streaming "$VICTIM"; } \
             || { [ "$CI_TARGET" = primary ] && [ "$(http_get_status "$VICTIM_URL/primary")" = "200" ]; }; }; then
        recovered=true; break
    fi
    sleep 2
done
ELAPSED=$((SECONDS - START))
if [ "$recovered" = true ]; then
    TESTS_RUN=$((TESTS_RUN + 1)); TESTS_PASSED=$((TESTS_PASSED + 1))
    log_pass "$VICTIM is running again with a new postmaster ($OLD_PM -> $NEW_PM) after ${ELAPSED}s (limit ${CI_RECOVERY_TIMEOUT}s)"
else
    TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1))
    log_fail "$VICTIM did not come back (running replica streaming, or primary for CI_TARGET=primary) within ${CI_RECOVERY_TIMEOUT}s (state: $(get_node_state "$VICTIM_URL"), /health: $(http_get_status "$VICTIM_URL/health"))"
fi

# --- Checks after recovery ---
assert_eq "0" "$(count_zombies "$VICTIM")" "no defunct processes in $VICTIM after recovery"
if docker exec "$VICTIM" test -e "$PGDATA_DIR/pg-ha.rewind_failed"; then
    TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1))
    log_fail "pg-ha.rewind_failed exists on $VICTIM (node is held): $(docker exec "$VICTIM" head -c 300 "$PGDATA_DIR/pg-ha.rewind_failed" 2>/dev/null | head -n 1)"
else
    TESTS_RUN=$((TESTS_RUN + 1)); TESTS_PASSED=$((TESTS_PASSED + 1)); log_pass "no pg-ha.rewind_failed on $VICTIM"
fi
assert_eq "200" "$(http_get_status "$VICTIM_URL/health")" "/health of $VICTIM is 200"
assert_eq "tini" "$(docker exec "$VICTIM" cat /proc/1/comm | tr -d '[:space:]')" "PID 1 in $VICTIM is still tini"

# Cluster health: one primary, all nodes running, a write reaches the victim.
count_cluster() { # sets NPRIM and NRUN
    NPRIM=0; NRUN=0
    for u in "${ALL_NODES[@]}"; do
        [ "$(http_get_status "$u/primary")" = "200" ] && NPRIM=$((NPRIM + 1))
        [ "$(get_node_state "$u")" = "running" ] && NRUN=$((NRUN + 1))
    done
}
for _ in $(seq 1 30); do
    count_cluster
    [ "$NPRIM" = 1 ] && [ "$NRUN" = 3 ] && break
    sleep 2
done
assert_eq "1" "$NPRIM" "exactly one primary"
assert_eq "3" "$NRUN" "all three nodes are running"
CUR_PRIMARY=$(get_primary)
CUR_C=$(node_url_to_container "$CUR_PRIMARY")
MARK="ci_$(date +%s)"
docker exec "$CUR_C" psql -U "$PG_USER" -d postgres -Atc "create table if not exists container_init_check(v text); insert into container_init_check values ('$MARK')" > /dev/null 2>&1
SEEN=0
for _ in $(seq 1 20); do
    SEEN=$(docker exec "$VICTIM" psql -U "$PG_USER" -d postgres -Atc "select count(*) from container_init_check where v='$MARK'" 2>/dev/null | tr -d '[:space:]')
    [ "$SEEN" = 1 ] && break
    sleep 1
done
if [ "$CUR_C" = "$VICTIM" ]; then
    assert_eq "1" "$SEEN" "write on the (new) primary $CUR_C is visible"
else
    assert_eq "1" "$SEEN" "write on primary $CUR_C is replayed on $VICTIM"
fi
for c in "${CONTAINERS[@]}"; do
    assert_eq "0" "$(count_zombies "$c")" "no defunct processes in $c at the end"
done
print_results
