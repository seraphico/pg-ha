#!/bin/bash
# tests/e2e/test_stuck_replay.sh — a standby whose replay is stuck is not
# healthy, publishes no WAL position and is not promoted when the primary dies
#
# Scenario:
#   - S is the replica with the lowest name (it would win a tie by name), H the
#     other replica, P the primary. Default synchronous_mode is async
#     (STUCK_SYNC_MODE=quorum or sync checks the documented no-promotion case).
#   - S's startup process is SIGSTOPped (replay freezes), rows are written on P
#     and S receives them, then S's walreceiver is terminated. S now has
#     receive > replay, no receiver, and replay that cannot move. Checked with
#     psql; if the state is not reached the run is INVALID (a counted failure).
#   - After the stuck bound (max(60 s, 3 x ttl)): S answers /replica 503
#     `replay_stuck`, /node shows state unknown, replay_stuck true and no
#     wal_position, /metrics shows pg_ha_replay_stuck 1, GET /wal answers 503.
#   - P is `docker kill`ed (a real failover). async: H is promoted, S never
#     becomes primary, and every row is on H. quorum or sync: S is H's only
#     voter and refuses /vote, so nobody is promoted (documented); S never
#     becomes primary, every row stays on H, and the cluster has a primary again
#     once S and P return. On an image without the fix S wins the tie by name or
#     promotes at the replay point and loses rows.
#
# Run against an already running 3-node dev cluster (one docker task at a
# time), under its own compose project:
#   E2E_COMPOSE_PROJECT=stuckreplay bash tests/e2e/test_stuck_replay.sh
# Killed or stopped containers and processes are always restored on exit.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"
log_section "TEST: stuck replay is not healthy and is not promoted"

SYNC_MODE="${STUCK_SYNC_MODE:-async}"
# max(60 s, 3 x ttl): the default ttl is 20.
STUCK_BOUND="${STUCK_BOUND:-60}"
ROWS_BASE=500
ROWS_ACKED=2000
S="" ; H="" ; P=""
STARTUP_STOPPED=false
KILLED=()

name_to_url() {
    case "$1" in node1) echo "$NODE1_API" ;; node2) echo "$NODE2_API" ;; node3) echo "$NODE3_API" ;; esac
}
dpsql() { # <node name> <sql>
    docker exec "pg-ha-$1" psql -U "$PG_USER" -d postgres -Atc "$2" 2>/dev/null || echo ""
}
find_primary() {
    local n
    for n in node1 node2 node3; do
        [ "$(http_get_status "$(name_to_url "$n")/primary")" = "200" ] && { echo "$n"; return 0; }
    done
    echo ""
}
# Signal every process whose title starts with the given text (the image has no ps or pgrep).
proc_signal() { # <node> <title prefix> <signal>
    docker exec "pg-ha-$1" bash -c 'n=0; for p in /proc/[0-9]*; do c=$(tr "\0" " " < $p/cmdline 2>/dev/null); case "$c" in "'"$2"'"*) kill -'"$3"' ${p#/proc/} && n=$((n+1));; esac; done; echo $n' 2>/dev/null || echo 0
}
node_json() { # <node> <path>
    http_get "$(name_to_url "$1")$2"
}
reason_of() { # <node> <path>
    node_json "$1" "$2" | jq -r '.reason // empty' 2>/dev/null
}

cleanup() {
    local c
    [ -n "$S" ] && proc_signal "$S" "postgres: startup" CONT > /dev/null 2>&1 || true
    for c in ${KILLED[@]+"${KILLED[@]}"}; do docker start "$c" > /dev/null 2>&1 || true; done
    wait_for_cluster_ready 240 > /dev/null 2>&1 || log_warn "Cluster not fully ready after cleanup"
}
trap cleanup EXIT

setup_scenario() {
    wait_for_cluster_ready 120 || return 1
    local n replicas=()
    set_sync_mode "$SYNC_MODE" || return 1
    P=$(find_primary)
    assert_not_empty "$P" "Primary exists" || return 1
    for n in node1 node2 node3; do
        [ "$n" != "$P" ] && replicas+=("$n")
    done
    S="${replicas[0]}"; H="${replicas[1]}"
    log_info "primary P=$P, stuck standby S=$S (lowest name), healthy standby H=$H, synchronous_mode=$SYNC_MODE"
    SCENARIO_SINCE=$(date -u +%FT%TZ)
    dpsql "$P" "drop table if exists stuck_rows; create table stuck_rows(id serial primary key, v text)" > /dev/null
    dpsql "$P" "insert into stuck_rows(v) select 'base' from generate_series(1,$ROWS_BASE)" > /dev/null
    local i
    for i in $(seq 1 30); do
        [ "$(dpsql "$S" 'select count(*) from stuck_rows')" = "$ROWS_BASE" ] && [ "$(dpsql "$H" 'select count(*) from stuck_rows')" = "$ROWS_BASE" ] && break
        sleep 2
    done
    assert_eq "$ROWS_BASE" "$(dpsql "$S" 'select count(*) from stuck_rows')" "$S has the base rows" || return 1
    assert_eq "$ROWS_BASE" "$(dpsql "$H" 'select count(*) from stuck_rows')" "$H has the base rows" || return 1
}

freeze_replay_on_s() {
    local stopped i lsn_gap receivers
    stopped=$(proc_signal "$S" "postgres: startup" STOP | tail -n 1)
    assert_eq "1" "$stopped" "startup process of $S stopped (SIGSTOP)" || return 1
    STARTUP_STOPPED=true
    # Acknowledged rows: S receives them but cannot replay them.
    dpsql "$P" "insert into stuck_rows(v) select repeat('acked',20) from generate_series(1,$ROWS_ACKED)" > /dev/null
    for i in $(seq 1 30); do
        lsn_gap=$(dpsql "$S" "select pg_last_wal_receive_lsn() > pg_last_wal_replay_lsn()")
        [ "$lsn_gap" = "t" ] && break
        sleep 1
    done
    proc_signal "$S" "postgres: walreceiver" TERM > /dev/null
    sleep 3
    lsn_gap=$(dpsql "$S" "select pg_last_wal_receive_lsn() > pg_last_wal_replay_lsn()")
    receivers=$(dpsql "$S" "select count(*) from pg_stat_wal_receiver")
    log_info "$S: receive > replay: '$lsn_gap', walreceiver rows: '$receivers'"
    TESTS_RUN=$((TESTS_RUN + 1))
    if [ "$lsn_gap" = "t" ] && [ "$receivers" = "0" ]; then
        TESTS_PASSED=$((TESTS_PASSED + 1)); log_pass "precondition: $S received WAL it cannot replay and has no receiver"
    else
        TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "INVALID: $S is not in the stuck state (receive>replay='$lsn_gap', receivers='$receivers')"
        return 1
    fi
}

check_s_not_healthy() {
    local i node metrics wal_code reason
    log_info "waiting up to $((STUCK_BOUND + 90)) s for $S to report replay_stuck"
    for i in $(seq 1 $(((STUCK_BOUND + 90) / 2))); do
        reason=$(reason_of "$S" /replica)
        [ "$reason" = "replay_stuck" ] && break
        sleep 2
    done
    assert_eq "503" "$(http_get_status "$(name_to_url "$S")/replica")" "$S /replica is 503 while its replay is stuck"
    assert_eq "replay_stuck" "$(reason_of "$S" /replica)" "$S /replica reason is replay_stuck"
    node=$(node_json "$S" /node)
    assert_eq "unknown" "$(echo "$node" | jq -r .state)" "$S is not advertised running"
    assert_eq "true" "$(echo "$node" | jq -r .replay_stuck)" "$S /node reports replay_stuck"
    assert_eq "null" "$(echo "$node" | jq -r .wal_position)" "$S publishes no wal_position"
    metrics=$(http_get "$(name_to_url "$S")/metrics")
    assert_contains "$metrics" "pg_ha_replay_stuck 1" "$S /metrics shows pg_ha_replay_stuck 1"
    wal_code=$(http_get_status "$(name_to_url "$S")/wal")
    assert_eq "503" "$wal_code" "$S GET /wal answers 503"
    assert_contains "$(docker logs --tail 400 "pg-ha-$S" 2>&1)" "replay stuck" "$S logged the stuck replay"
    assert_eq "200" "$(http_get_status "$(name_to_url "$H")/replica")" "$H is still a healthy replica"
}

kill_primary_and_check() {
    local i new="" s_primary rows_h
    KILLED+=("pg-ha-$P")
    docker kill "pg-ha-$P" > /dev/null
    for i in $(seq 1 60); do
        new=$(find_primary)
        [ -n "$new" ] && break
        sleep 2
    done
    if [ "$SYNC_MODE" = "async" ]; then
        log_info "primary after the kill: '${new:-none}' (expected $H; $S is the stuck standby)"
        assert_eq "$H" "$new" "$H, not the stuck $S, became primary"
    else
        log_info "primary after the kill: '${new:-none}' (expected none: $S is the only voter of $H)"
        assert_eq "" "$new" "nobody is promoted while the stuck $S is the only voter of $H"
    fi
    sleep 30
    s_primary=$(http_get_status "$(name_to_url "$S")/primary")
    TESTS_RUN=$((TESTS_RUN + 1))
    if [ "$s_primary" != "200" ] && ! docker logs --since "$SCENARIO_SINCE" "pg-ha-$S" 2>&1 | grep -q "Promoting"; then
        TESTS_PASSED=$((TESTS_PASSED + 1)); log_pass "$S never took the lock or promoted"
    else
        TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "$S was elected or promoted (/primary=$s_primary): the stuck standby won"
    fi
    rows_h=$(dpsql "$H" 'select count(*) from stuck_rows')
    assert_eq "$((ROWS_BASE + ROWS_ACKED))" "$rows_h" "every acknowledged row is on the new primary $H"
}

recover_and_check() {
    local i
    proc_signal "$S" "postgres: startup" CONT > /dev/null 2>&1 || true
    STARTUP_STOPPED=false
    docker start "pg-ha-$P" > /dev/null 2>&1 || true
    KILLED=()
    for i in $(seq 1 90); do
        [ "$(node_json "$S" /node | jq -r .replay_stuck)" = "false" ] && break
        sleep 2
    done
    assert_eq "false" "$(node_json "$S" /node | jq -r .replay_stuck)" "$S replay_stuck clears once replay moves again"
    if [ "$SYNC_MODE" != "async" ]; then
        local back=""
        for i in $(seq 1 90); do
            back=$(find_primary)
            [ -n "$back" ] && break
            sleep 2
        done
        assert_not_empty "$back" "the cluster has a primary again after $S and $P returned"
    fi
}

if setup_scenario && freeze_replay_on_s; then
    check_s_not_healthy
    kill_primary_and_check
    recover_and_check
    log_info "images: $(docker inspect --format '{{.Name}} {{.Image}}' pg-ha-node1 pg-ha-node2 pg-ha-node3 | tr '\n' ' ')"
else
    TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "INVALID: setup failed, the stuck-replay checks were not run"
fi
print_results
