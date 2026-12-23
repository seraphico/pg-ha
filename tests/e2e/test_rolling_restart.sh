#!/bin/bash
# tests/e2e/test_rolling_restart.sh — cluster rolling restart of the nodes that
# have pending_restart (pg-ha-ctl restart --pending, POST /cluster/restart)
#
# Scenario (3-node dev cluster, max_connections as the restart-only parameter;
# PATCH /config takes the value as a string):
#   0. Negative control: in pause mode the plan is refused (409) and nothing
#      restarts.
#   A. Raise 100 -> 120 with a writer running: plan = standbys, then the primary;
#      every node runs 120, nothing is pending, every acknowledged row exists.
#   B. Lower 120 -> 90: the plan restarts the standbys, the primary, then the
#      standbys again; every node runs 90, no overrides remain.
#   C. A standby is stopped during the plan: the plan stops with a message and
#      the later nodes are not restarted; after the node is back the same
#      command finishes the job.
#   D. The coordinating node is killed during the plan: the plan shows
#      interrupted after 30 s; the same command on another node finishes it.
#   E. The same raise and lower for max_worker_processes (8 -> 12 -> 10): every
#      node runs the value and nothing is pending.
#   API probes (GET /cluster, GET /node on every node) before and after.
#
# Run against an already running, freshly created 3-node dev cluster (one
# docker task at a time), under its own compose project:
#   E2E_COMPOSE_PROJECT=rollrestart bash tests/e2e/test_rolling_restart.sh
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"
log_section "TEST: cluster rolling restart of pending_restart nodes"
BASE=100
RAISED=120
LOWERED=90
KILLED=110
LAST=130
P=""
WRITER_PID=""
ACKED=/tmp/rolling-restart-acked.$$
name_to_url() {
    case "$1" in node1) echo "$NODE1_API" ;; node2) echo "$NODE2_API" ;; node3) echo "$NODE3_API" ;; esac
}
dpsql() { # <node> <sql>
    docker exec "pg-ha-$1" psql -X -U "$PG_USER" -d postgres -Atc "$2" 2>/dev/null || echo ""
}
show_mc() { dpsql "$1" "show max_connections"; }
find_primary() {
    local n
    for n in node1 node2 node3; do
        [ "$(http_get_status "$(name_to_url "$n")/primary")" = "200" ] && { echo "$n"; return 0; }
    done
    echo ""
}
wait_for() { # <seconds> <command...>
    local limit="$1" i; shift
    for i in $(seq 1 "$limit"); do "$@" && return 0; sleep 1; done
    return 1
}
mc_is() { [ "$(show_mc "$1")" = "$2" ]; }
patch_mc() { # <value>
    http_patch "$(name_to_url "$P")/config" "{\"postgresql\":{\"parameters\":{\"max_connections\":\"$1\"}}}" > /dev/null
}
post_restart() { # <node> <body> -> "<http status> <body>" on one line
    curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" --max-time 60 -s -w ' %{http_code}' -X POST \
        -H "Content-Type: application/json" -d "$2" "$(name_to_url "$1")/cluster/restart" 2>/dev/null || echo " 000"
}
ctl_restart() { # <node> <args...> -> output, then "rc=<exit code>"
    local n="$1" out rc; shift
    out=$(docker exec "pg-ha-$n" pg-ha-ctl -e "$SCHEME://127.0.0.1:8008" --username admin --password secret restart "$@" 2>&1); rc=$?
    echo "$out"; echo "rc=$rc"
}
plan_state() { # <node>
    http_get "$(name_to_url "$1")/cluster" | jq -r '.restart_plan.state // "none"'
}
plan_is() { [ "$(plan_state "$1")" = "$2" ]; }
plan_ended() { # <node>
    case "$(plan_state "$1")" in done|failed|interrupted) return 0 ;; *) return 1 ;; esac
}
all_pending() {
    local n
    for n in node1 node2 node3; do
        [ "$(http_get "$(name_to_url "$n")/node" | jq -r .pending_restart)" = "true" ] || return 1
    done
}
none_pending() {
    local n
    for n in node1 node2 node3; do
        [ "$(http_get "$(name_to_url "$n")/node" | jq -r .pending_restart)" = "false" ] || return 1
    done
}
probes() { # <label>
    local n json
    for n in node1 node2 node3; do
        json=$(http_get "$(name_to_url "$n")/cluster")
        assert_eq "3" "$(echo "$json" | jq '.members | length')" "$1: $n /cluster lists 3 members"
        json=$(http_get "$(name_to_url "$n")/node")
        assert_not_empty "$(echo "$json" | jq -r '.role // empty')" "$1: $n /node has a role"
        assert_eq "running" "$(echo "$json" | jq -r .state)" "$1: $n is running"
    done
}
writer_start() {
    : > "$ACKED"
    (
        local i=0 prim
        while true; do
            i=$((i + 1))
            prim=$(find_primary)
            if [ -n "$prim" ] && docker exec "pg-ha-$prim" psql -X -q -U "$PG_USER" -d postgres -c "insert into rr_rows values ($i)" > /dev/null 2>&1; then
                echo "$i" >> "$ACKED"
            fi
            sleep 0.2
        done
    ) &
    WRITER_PID=$!
}
writer_stop() {
    [ -n "$WRITER_PID" ] && kill "$WRITER_PID" 2>/dev/null
    wait "$WRITER_PID" 2>/dev/null
    WRITER_PID=""
}
check_acked() { # <label>
    local prim missing
    prim=$(find_primary)
    missing=0
    while read -r id; do
        [ "$(dpsql "$prim" "select count(*) from rr_rows where id = $id")" = "1" ] || missing=$((missing + 1))
    done < "$ACKED"
    assert_eq "0" "$missing" "$1: every acknowledged row ($(wc -l < "$ACKED" | tr -d ' ')) exists on the primary"
}
step_nodes() { # <node> -> "node:phase" list of the plan, in order
    http_get "$(name_to_url "$1")/cluster" | jq -r '[.restart_plan.steps[] | "\(.node):\(.phase)"] | join(" ")'
}
all_run() { # <value> <label>
    local n
    for n in node1 node2 node3; do
        assert_eq "$1" "$(show_mc "$n")" "$2: $n runs max_connections=$1"
    done
}
setup() {
    wait_for_cluster_ready 120 || return 1
    P=$(find_primary)
    assert_not_empty "$P" "primary exists" || return 1
    for n in node1 node2 node3; do
        [ "$(show_mc "$n")" = "$BASE" ] || { log_fail "INVALID: $n does not start at max_connections=$BASE"; return 1; }
    done
    dpsql "$P" "drop table if exists rr_rows; create table rr_rows(id int primary key)" > /dev/null
    probes "before"
}
phase_0() {
    local out
    http_patch "$(name_to_url "$P")/config" '{"pause":true}' > /dev/null
    sleep 3
    out=$(post_restart "$P" '{}')
    assert_contains "$out" "409" "0: the plan is refused in pause mode"
    assert_contains "$out" "pause mode" "0: the refusal says why"
    assert_eq "none" "$(plan_state "$P")" "0: no plan record was written"
    http_patch "$(name_to_url "$P")/config" '{"pause":false}' > /dev/null
    sleep 3
}
phase_a() {
    local out order
    patch_mc "$RAISED"
    wait_for 30 all_pending || { log_fail "INVALID: A: not every node is pending_restart"; return 1; }
    out=$(post_restart "$P" '{"dry_run":true}')
    assert_contains "$out" "200" "A: dry run answers 200"
    assert_eq "$BASE" "$(show_mc "$P")" "A: a dry run restarts nothing"
    out=$(ctl_restart "$P" --pending --dry-run)
    log_info "A: ctl dry run: $out"
    assert_contains "$out" "rc=0" "A: ctl --dry-run exits 0"
    all_run "$BASE" "A dry run"
    assert_eq "none" "$(plan_state "$P")" "A: a dry run leaves no plan record"
    writer_start
    out=$(ctl_restart "$P" --pending)
    log_info "A: ctl restart: $out"
    assert_contains "$out" "rc=0" "A: ctl restart --pending exits 0"
    assert_eq "done" "$(plan_state "$P")" "A: the plan finished"
    order=$(step_nodes "$P")
    assert_contains "$order" "$P:primary" "A: the primary is in the plan"
    assert_eq "$P:primary" "${order##* }" "A: the primary is restarted last"
    writer_stop
    all_run "$RAISED" "A"
    wait_for 30 none_pending || true
    assert_eq "yes" "$(none_pending && echo yes || echo no)" "A: nothing is pending_restart"
    check_acked "A"
}
phase_b() {
    local order primary_pos again out
    P=$(find_primary)
    patch_mc "$LOWERED"
    wait_for 30 all_pending || { log_fail "INVALID: B: not every node is pending_restart"; return 1; }
    writer_start
    out=$(ctl_restart "$P" --pending)
    log_info "B: ctl restart: $out"
    assert_contains "$out" "rc=0" "B: ctl restart --pending exits 0"
    assert_eq "done" "$(plan_state "$P")" "B: the plan finished"
    order=$(step_nodes "$P")
    primary_pos=$(echo "$order" | tr ' ' '\n' | grep -n "primary" | head -1 | cut -d: -f1)
    again=$(echo "$order" | tr ' ' '\n' | grep -c "standby_again" || true)
    assert_eq "3" "$primary_pos" "B: standbys first, the primary third"
    assert_eq "2" "$again" "B: both standbys are restarted again after the primary"
    writer_stop
    all_run "$LOWERED" "B"
    for n in node1 node2 node3; do
        assert_eq "[]" "$(http_get "$(name_to_url "$n")/node" | jq -c .parameter_overrides)" "B: $n has no overrides left"
    done
    check_acked "B"
}
phase_c() {
    local s out
    P=$(find_primary)
    s=""
    for n in node1 node2 node3; do [ "$n" != "$P" ] && s="$n" && break; done
    patch_mc "$KILLED"
    wait_for 30 all_pending || { log_fail "INVALID: C: not every node is pending_restart"; return 1; }
    out=$(post_restart "$P" '{}')
    assert_contains "$out" "202" "C: the plan is accepted"
    # Stop a standby a few seconds into the plan; the plan must not go on
    # without it.
    sleep 5
    docker stop "pg-ha-$s" > /dev/null 2>&1
    wait_for 400 plan_ended "$P" || true
    assert_eq "failed" "$(plan_state "$P")" "C: the plan stopped on the first problem"
    assert_not_empty "$(http_get "$(name_to_url "$P")/cluster" | jq -r '.restart_plan.last_error // empty')" "C: the plan says what went wrong"
    assert_eq "$LOWERED" "$(show_mc "$P")" "C: the primary was not restarted after the problem"
    docker start "pg-ha-$s" > /dev/null 2>&1
    wait_for_cluster_ready 180 || true
    P=$(find_primary)
    out=$(post_restart "$P" '{}')
    assert_contains "$out" "202" "C: the same command is accepted again"
    wait_for 600 plan_ended "$P" || true
    assert_eq "done" "$(plan_state "$P")" "C: the rerun finished the job"
    all_run "$KILLED" "C"
}
phase_d() {
    local c out others
    P=$(find_primary)
    c=""
    for n in node1 node2 node3; do [ "$n" != "$P" ] && c="$n" && break; done
    others=""
    for n in node1 node2 node3; do [ "$n" != "$c" ] && others="$n"; done
    patch_mc "$LAST"
    wait_for 30 all_pending || { log_fail "INVALID: D: not every node is pending_restart"; return 1; }
    out=$(post_restart "$c" '{}')
    assert_contains "$out" "202" "D: the plan is accepted by $c"
    sleep 5
    docker kill "pg-ha-$c" > /dev/null 2>&1
    wait_for 90 plan_is "$others" interrupted || true
    assert_eq "interrupted" "$(plan_state "$others")" "D: the plan shows interrupted after the coordinator died"
    docker start "pg-ha-$c" > /dev/null 2>&1
    wait_for_cluster_ready 180 || true
    P=$(find_primary)
    out=$(post_restart "$P" '{}')
    assert_contains "$out" "202" "D: the same command on another node is accepted"
    wait_for 600 plan_ended "$P" || true
    assert_eq "done" "$(plan_state "$P")" "D: the rerun finished the job"
    all_run "$LAST" "D"
    probes "after"
}
phase_worker() { # <label> <value>
    local out
    P=$(find_primary)
    http_patch "$(name_to_url "$P")/config" "{\"postgresql\":{\"parameters\":{\"max_worker_processes\":\"$2\"}}}" > /dev/null
    wait_for 30 all_pending || { log_fail "INVALID: $1: not every node is pending_restart"; return 1; }
    out=$(post_restart "$P" '{}')
    assert_contains "$out" "202" "$1: the plan is accepted"
    wait_for 900 plan_ended "$P" || true
    assert_eq "done" "$(plan_state "$P")" "$1: the plan finished"
    for n in node1 node2 node3; do
        assert_eq "$2" "$(dpsql "$n" "show max_worker_processes")" "$1: $n runs max_worker_processes=$2"
    done
    wait_for 30 none_pending || true
    assert_eq "yes" "$(none_pending && echo yes || echo no)" "$1: nothing is pending_restart"
}
phase_e() {
    phase_worker "E raise" 12
    phase_worker "E lower" 10
}
if setup; then
    phase_0
    phase_a
    phase_b
    phase_c
    phase_d
    phase_e
else
    TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "INVALID: setup failed, the checks were not run"
fi
writer_stop
rm -f "$ACKED"
log_info "images: $(docker inspect --format '{{.Name}} {{.Image}}' pg-ha-node1 pg-ha-node2 pg-ha-node3 | tr '\n' ' ')"
print_results
