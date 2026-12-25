#!/bin/bash
# tests/e2e/test_insufficient_parameters.sh — a standby that PostgreSQL refuses
# for a parameter lower than the primary's starts with the higher value and
# heals once the primary was restarted with the lower one
#
# Scenario (S = a standby, P = the primary):
#   A. Raise max_connections to 120 in the right order (standbys first, then
#      the primary). Every node runs 120.
#   B. PATCH max_connections back to null and restart S while P still runs 120
#      (the wrong order). pg-ha must start S with 120: POST /restart answers
#      200, SHOW max_connections is 120 on S, S streams and /replica is 200,
#      /node shows parameter_overrides, pending_restart and a next_step, the
#      log has the WARN, and there is no rejoin, no pg_rewind, no hold file.
#      Repeated with the postmaster of S killed (-9), so pg-ha's own start
#      path does it.
#   C. Restart P (now 100). After S replayed the change, POST /restart on S:
#      SHOW is 100, no overrides, pending_restart false, a row written on P
#      arrives on S.
#
# Run against an already running, freshly created 3-node dev cluster (one
# docker task at a time), under its own compose project:
#   E2E_COMPOSE_PROJECT=insufparams bash tests/e2e/test_insufficient_parameters.sh
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"
log_section "TEST: standby refused for insufficient parameters starts and heals"
HIGH=120
LOW=100
S=""; P=""; REPS=()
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
restart_node() { # <node> -> http status
    curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" --max-time 120 -o /dev/null -w '%{http_code}' -X POST "$(name_to_url "$1")/restart" 2>/dev/null || echo 000
}
node_json() { http_get "$(name_to_url "$1")/node"; }
wait_for() { # <seconds> <command...>
    local limit="$1" i; shift
    for i in $(seq 1 "$limit"); do "$@" && return 0; sleep 1; done
    return 1
}
mc_is() { [ "$(show_mc "$1")" = "$2" ]; }
replica_ok() { [ "$(http_get_status "$(name_to_url "$1")/replica")" = "200" ]; }
streaming() { [ "$(dpsql "$1" "select count(*) from pg_stat_wal_receiver where status='streaming'")" = "1" ]; }
logs_of() { docker logs "pg-ha-$1" 2>&1 | sed -E $'s/\x1b\\[[0-9;]*m//g'; }
no_destructive_repair() { # <node> <since>
    local lg
    lg=$(docker logs --since "$2" "pg-ha-$1" 2>&1 | sed -E $'s/\x1b\\[[0-9;]*m//g')
    assert_eq "0" "$(echo "$lg" | grep -cE "triggering rejoin|pg_rewind|postgres --single|rewind_failed" || true)" "$1: no rejoin, pg_rewind, single-user run or hold since $2"
    assert_eq "no" "$(docker exec "pg-ha-$1" sh -c 'test -e /var/lib/postgresql/data/pg-ha.rewind_failed && echo yes || echo no')" "$1: no hold file"
}
patch_mc() { # <json value: "120" or null>
    http_patch "$(name_to_url "$P")/config" "{\"postgresql\":{\"parameters\":{\"max_connections\":$1}}}" > /dev/null
}

phase_a() {
    wait_for_cluster_ready 120 || return 1
    P=$(find_primary)
    assert_not_empty "$P" "primary exists" || return 1
    local n
    for n in node1 node2 node3; do [ "$n" != "$P" ] && REPS+=("$n"); done
    S="${REPS[0]}"
    log_info "primary $P, standbys ${REPS[*]}, victim $S"
    patch_mc "\"$HIGH\""
    sleep 10
    for n in "${REPS[@]}"; do
        assert_eq "200" "$(restart_node "$n")" "A: restart standby $n"
        wait_for 90 replica_ok "$n" || true
    done
    assert_eq "200" "$(restart_node "$P")" "A: restart primary $P last"
    wait_for 90 mc_is "$P" "$HIGH" || true
    for n in node1 node2 node3; do
        assert_eq "$HIGH" "$(show_mc "$n")" "A: $n runs max_connections=$HIGH"
    done
}

phase_b() { # <restart | kill>
    local how="$1" since status
    patch_mc null
    sleep 10
    assert_eq "$HIGH" "$(show_mc "$P")" "B($how): the primary still runs $HIGH"
    since=$(date -u +%FT%TZ)
    if [ "$how" = restart ]; then
        status=$(restart_node "$S")
        assert_eq "200" "$status" "B($how): POST /restart on $S answers 200"
    else
        docker exec "pg-ha-$S" bash -c 'kill -9 $(head -1 /var/lib/postgresql/data/postmaster.pid)' > /dev/null 2>&1 || true
    fi
    wait_for 120 mc_is "$S" "$HIGH" || true
    assert_eq "$HIGH" "$(show_mc "$S")" "B($how): $S runs max_connections=$HIGH, not $LOW"
    wait_for 60 replica_ok "$S" || true
    assert_eq "200" "$(http_get_status "$(name_to_url "$S")/replica")" "B($how): $S /replica is 200"
    wait_for 60 streaming "$S" || true
    assert_eq "1" "$(dpsql "$S" "select count(*) from pg_stat_wal_receiver where status='streaming'")" "B($how): $S is streaming"
    local node
    node=$(node_json "$S")
    assert_eq "true" "$(echo "$node" | jq -r .pending_restart)" "B($how): /node pending_restart is true"
    assert_eq "max_connections" "$(echo "$node" | jq -r '.parameter_overrides[0].name')" "B($how): /node lists max_connections"
    assert_eq "$LOW" "$(echo "$node" | jq -r '.parameter_overrides[0].configured')" "B($how): configured value is $LOW"
    assert_eq "$HIGH" "$(echo "$node" | jq -r '.parameter_overrides[0].running')" "B($how): running value is $HIGH"
    assert_not_empty "$(echo "$node" | jq -r '.next_step // empty')" "B($how): /node has a next_step"
    assert_eq "max_connections" "$(http_get "$(name_to_url "$P")/cluster" | jq -r --arg s "$S" '.members[] | select(.name==$s) | .parameter_overrides[0].name')" "B($how): /cluster shows the override of $S"
    assert_contains "$(http_get "$(name_to_url "$S")/metrics")" "pg_ha_parameter_overrides 1" "B($how): metric counts the override"
    assert_contains "$(docker logs --since "$since" "pg-ha-$S" 2>&1)" "max_connections: configured $LOW, starting with $HIGH" "B($how): WARN names the parameter, configured and used value"
    no_destructive_repair "$S" "$since"
}

phase_c() {
    local since row
    dpsql "$P" "drop table if exists insuf_rows; create table insuf_rows(id int)" > /dev/null
    assert_eq "200" "$(restart_node "$P")" "C: restart primary $P (now $LOW)"
    wait_for 90 mc_is "$P" "$LOW" || true
    assert_eq "$LOW" "$(show_mc "$P")" "C: the primary runs $LOW"
    wait_for 90 replica_ok "$S" || true
    dpsql "$P" "insert into insuf_rows values (1)" > /dev/null
    sleep 5
    since=$(date -u +%FT%TZ)
    assert_eq "200" "$(restart_node "$S")" "C: POST /restart on $S after the primary was lowered"
    wait_for 90 mc_is "$S" "$LOW" || true
    assert_eq "$LOW" "$(show_mc "$S")" "C: $S runs $LOW"
    wait_for 60 replica_ok "$S" || true
    local node
    node=$(node_json "$S")
    assert_eq "[]" "$(echo "$node" | jq -c .parameter_overrides)" "C: no overrides left"
    assert_eq "false" "$(echo "$node" | jq -r .pending_restart)" "C: pending_restart is false"
    assert_eq "null" "$(echo "$node" | jq -r .next_step)" "C: no next_step"
    dpsql "$P" "insert into insuf_rows values (2)" > /dev/null
    wait_for 30 bash -c "[ \"\$(docker exec pg-ha-$S psql -X -U $PG_USER -d postgres -Atc 'select count(*) from insuf_rows' 2>/dev/null)\" = 2 ]" || true
    row=$(dpsql "$S" "select count(*) from insuf_rows")
    assert_eq "2" "$row" "C: rows written on the primary arrive on $S"
    no_destructive_repair "$S" "$since"
}

phase_restore() { # leave every node at $LOW with nothing pending
    local n
    for n in node1 node2 node3; do
        [ "$(show_mc "$n")" = "$LOW" ] && continue
        assert_eq "200" "$(restart_node "$n")" "restore: restart $n at $LOW"
        wait_for 90 mc_is "$n" "$LOW" || true
        [ "$n" = "$P" ] || wait_for 60 replica_ok "$n" || true
    done
    for n in node1 node2 node3; do
        assert_eq "$LOW" "$(show_mc "$n")" "restore: $n runs $LOW"
        assert_eq "false" "$(node_json "$n" | jq -r .pending_restart)" "restore: $n is not pending_restart"
    done
}
if phase_a; then
    phase_b restart
    # Put the standby back at $LOW is not possible while the primary runs $HIGH:
    # the second run (killed postmaster) starts from the override state of the first.
    phase_b kill
    phase_c
    phase_restore
else
    TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "INVALID: phase A failed, the checks were not run"
fi
log_info "images: $(docker inspect --format '{{.Name}} {{.Image}}' pg-ha-node1 pg-ha-node2 pg-ha-node3 | tr '\n' ' ')"
print_results
