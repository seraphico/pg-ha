#!/bin/bash
# tests/e2e/test_membership.sh — adding a node to a running cluster (member add)
# and promoting it to a voting member (member promote, member cancel)
#
# The cluster is healthy and running; new nodes (docker-compose.membership.yml:
# join4..join6, host names node4..node6) start empty, wait to be added and join
# the Raft membership as learners through POST /member.
#
#   3 nodes (default): node4 joins (wrong node id refused first, the right one
#     accepted, repeated add is idempotent, killing the joiner changes nothing,
#     a node whose Raft directory was wiped gets a new id and is refused on its
#     address); node5 joins with the nosync tag (left out of the synchronous
#     set); node6 shows the refusals (a copied Raft directory, every health
#     precondition) and then joins while the Raft leader is killed.
#   5 nodes (MEMB_NODES=5): node6 joins a 5-node cluster.
#
# Promote (MEMB_PART=promote or promote-main, 3 nodes, a fresh cluster each):
#   promote-main   node4 joins as a learner; a learner that is not caught up is
#     refused (SIGSTOP + 200 writes), then promoted once it is caught up: 4
#     voters, the notice even_voter_count, the repeat is already_voter; an old
#     voter is killed and the DCS and a PG primary keep working (3 of 4
#     voters); a full cluster restart keeps the 4 voters; a writer checks
#     that no acknowledged row is lost. This is the part to run on PostgreSQL
#     16 as well.
#   promote        first two checks on the learner before it is promoted: a
#     learner cut off from the network cannot get the PG lock (the others
#     elect a primary), and a learner with the default tags is elected PG
#     primary. Then promote-main, then a promote interrupted half way (the
#     client gives up while the joint configuration is being committed): the
#     state is visible in GET /cluster, the Raft leader is killed, and
#     repeating the promote completes it; in another run DELETE
#     /membership/change rolls it back.
# The interruption has to hit a window of a few milliseconds; the script
# sweeps the client timeout until the joint configuration shows. When it never
# shows, the premise is reported as INVALID (a failure), never as a pass.
#
# Every refusal is preceded by proof that the same request is accepted by the
# gates on the healthy cluster: a request with a wrong node id reaches the
# joiner check on a healthy cluster (409 joiner_mismatch) and stops at the
# refusal while the condition holds. A premise that does not hold (a record
# that never shows, a window that never opened) is reported as INVALID and
# counted as a failure, never as a pass.
#
# Usage (3 nodes, the default compose file):
#   make PG_VERSION=18 up
#   ./tests/e2e/run_tests.sh --no-build --no-setup membership
# 5 nodes (docker-compose.5node.yml, started by hand):
#   MEMB_NODES=5 ./tests/e2e/run_tests.sh --no-build --no-setup membership
# Promote (a fresh 3-node cluster each time; make PG_VERSION=16 up for PG 16):
#   MEMB_PART=promote ./tests/e2e/run_tests.sh --no-build --no-setup membership
#   MEMB_PART=promote-main ./tests/e2e/run_tests.sh --no-build --no-setup membership
#
# The script ends with `docker compose down -v` (base file and the joiners) and
# checks that no container, volume or network of the project is left.
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"
MEMB_NODES="${MEMB_NODES:-3}"
MEMB_PART="${MEMB_PART:-add}"
case "$MEMB_PART" in
    add) ;;
    promote | promote-main) [ "$MEMB_NODES" = 3 ] || { echo "MEMB_PART=$MEMB_PART needs MEMB_NODES=3"; exit 2; } ;;
    *) echo "MEMB_PART must be add, promote or promote-main"; exit 2 ;;
esac
case "$MEMB_NODES" in
    3) CPFX=pg-ha-node; BASE_FILE=docker-compose.yml; NET=pg-ha-net ;;
    5) CPFX=pg-ha5-node; BASE_FILE=docker-compose.5node.yml; NET=pg-ha5-net ;;
    *) echo "MEMB_NODES must be 3 or 5"; exit 2 ;;
esac
STRIP_ANSI=$'s/\033\\[[0-9;]*m//g'
WAIT_TEXT="is not a member; waiting to be added"
PROJECT="${E2E_COMPOSE_PROJECT:-$(docker inspect "${CPFX}1" --format '{{ index .Config.Labels "com.docker.compose.project" }}' 2>/dev/null || true)}"
PROJECT="${PROJECT:-pg-ha}"
IMAGE=$(docker inspect "${CPFX}1" --format '{{.Config.Image}}' 2>/dev/null || true)
BAK_PREFIX=pg-ha-membership-e2e-bak
WR_DIR=""
WR_PID=""

cname() { echo "$CPFX$1"; }                                  # container of node <n>
nurl() { echo "$SCHEME://localhost:$((8007 + $1))"; }     # REST URL of node <n>
npg() { echo $((5431 + $1)); }                             # PostgreSQL port of node <n>
nro() { echo $((6431 + 2 * $1)); }                         # RO proxy port of node <n>
ncode() { curl "${CURL_OPTS[@]}" -m 3 -o /dev/null -w '%{http_code}' "$(nurl "$1")/$2" 2>/dev/null || echo 000; }
running() { [ "$(docker inspect -f '{{.State.Running}}' "$(cname "$1")" 2>/dev/null)" = true ]; }
nlogs() { docker logs "$(cname "$1")" 2>&1 | sed "$STRIP_ANSI"; }
nlog_count() { nlogs "$1" | grep -cF -- "$2"; }
node_id_of() { # last "Raft node identity" log line of node <n>: 16 hex digits
    nlogs "$1" | grep "Raft node identity" | tail -1 | sed -E 's/.*node_id[=":]+([0-9a-f]{16}).*/\1/'
}
node_ip() { docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$(cname "$1")" 2>/dev/null; }
pgq() { # <port> <sql>
    PGCONNECT_TIMEOUT=3 PGPASSWORD="$PG_PASSWORD" psql -X -h localhost -p "$1" -U "$PG_USER" -d postgres -tA -c "$2" 2>/dev/null
}
invalid() {
    TESTS_RUN=$((TESTS_RUN + 1))
    TESTS_FAILED=$((TESTS_FAILED + 1))
    log_fail "INVALID: $*"
}
assert_ne() { # <unexpected> <actual> <message>
    TESTS_RUN=$((TESTS_RUN + 1))
    if [ "$1" != "$2" ]; then
        TESTS_PASSED=$((TESTS_PASSED + 1)); log_pass "$3 (differs from '$1')"
    else
        TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "$3 (both are '$2')"
    fi
}

# ---- compose ----
# The joiners (profile "membership") on top of the base file. <partners> is the
# new node's Raft partner list.
mcompose() {
    (
        cd "$E2E_REPO_ROOT" || exit 1
        MEMBERSHIP_NET="$NET" MEMBERSHIP_CPFX="$CPFX" MEMBERSHIP_IMAGE="$IMAGE" \
            MEMBERSHIP_PARTNERS="${PARTNERS:-node1:2380,node2:2380,node3:2380}" \
            docker compose -p "$PROJECT" -f "$BASE_FILE" -f docker-compose.membership.yml --profile membership "$@"
    )
}
partners_upto() { local i s=""; for i in $(seq 1 "$1"); do s="$s${s:+,}node$i:2380"; done; echo "$s"; }
start_joiner() { # <n> <number of current members listed as partners>
    PARTNERS=$(partners_upto "$2") mcompose up -d --no-build "join$1" > /dev/null 2>&1
}
wait_waiting() { # <n> <timeout>: the joiner logs that it waits to be added
    local deadline=$((SECONDS + $2))
    while [ $SECONDS -lt $deadline ]; do
        [ "$(nlog_count "$1" "$WAIT_TEXT")" != 0 ] && return 0
        sleep 2
    done
    return 1
}
wait_exit() { # <n> <timeout>
    local start=$SECONDS
    while running "$1"; do
        [ $((SECONDS - start)) -ge "$2" ] && return 1
        sleep 1
    done
    return 0
}

# ---- cluster state ----
# One primary and every other base node a replica.
cluster_ready() {
    local n primaries=0 replicas=0
    for n in $(seq 1 "$MEMB_NODES"); do
        running "$n" || return 1
        [ "$(ncode "$n" primary)" = 200 ] && primaries=$((primaries + 1))
        [ "$(ncode "$n" replica)" = 200 ] && replicas=$((replicas + 1))
    done
    [ "$primaries" = 1 ] && [ "$replicas" = $((MEMB_NODES - 1)) ]
}
wait_ready() { # <timeout>
    local start=$SECONDS
    while ! cluster_ready; do
        [ $((SECONDS - start)) -ge "$1" ] && return 1
        sleep 2
    done
}
find_primary() { local n; for n in $(seq 1 6); do [ "$(ncode "$n" primary)" = 200 ] && { echo "$n"; return 0; }; done; return 1; }
# A running base node that answers /node, other than the ones in $EXCLUDE.
live_node() {
    local n
    for n in $(seq 1 "$MEMB_NODES"); do
        case " ${EXCLUDE:-} " in *" $n "*) continue ;; esac
        running "$n" && [ "$(ncode "$n" node)" = 200 ] && { echo "$n"; return 0; }
    done
    return 1
}
# GET /cluster of the Raft leader's view (the one with catch-up numbers); any
# answering node when none has them.
cluster_view() {
    local n j fallback=""
    for n in $(seq 1 6); do
        running "$n" || continue
        j=$(curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 5 "$(nurl "$n")/cluster" 2>/dev/null)
        [ -n "$j" ] || continue
        if printf '%s' "$j" | jq -e '(.membership.nodes // []) | map(select(.caught_up != null)) | length > 0' > /dev/null 2>&1; then
            printf '%s' "$j"; return 0
        fi
        [ -z "$fallback" ] && fallback="$j"
    done
    printf '%s' "$fallback"
}
mem() { cluster_view | jq -r "$1" 2>/dev/null; }          # jq over the membership view
mem_role() { mem ".membership.nodes[] | select(.addr == \"$1\") | .role" | head -1; }
mem_caught_up() { mem ".membership.nodes[] | select(.addr == \"$1\") | .caught_up" | head -1; }
mem_count() { mem "[.membership.nodes[] | select(.addr == \"$1\")] | length"; }
mem_voters() { mem '[.membership.nodes[] | select(.role == "voter")] | length'; }
mem_learners() { mem '[.membership.nodes[] | select(.role == "learner")] | length'; }
# Index of the Raft leader node (from raft_leader and the node addresses), or empty.
raft_leader_node() {
    local v lid addr
    v=$(cluster_view)
    lid=$(printf '%s' "$v" | jq -r '.membership.raft_leader // empty' 2>/dev/null)
    [ -n "$lid" ] || return 1
    addr=$(printf '%s' "$v" | jq -r ".membership.nodes[] | select(.node_id == \"$lid\") | .addr" 2>/dev/null | head -1)
    case "$addr" in node[1-6]:2380) echo "${addr:4:1}" ;; *) return 1 ;; esac
}
# A running replica that is neither the primary nor the Raft leader (empty if none).
quiet_replica() {
    local n p l
    p=$(find_primary) || return 1
    l=$(raft_leader_node) || l=0
    for n in $(seq 1 "$MEMB_NODES"); do
        [ "$n" != "$p" ] && [ "$n" != "$l" ] && running "$n" && { echo "$n"; return 0; }
    done
    return 1
}

# ---- POST /member ----
madd() { # <url> <name> <addr> <node_id>: sets M_CODE (HTTP status) and M_BODY
    local out
    out=$(curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" --max-time 100 -X POST -H 'Content-Type: application/json' \
        -d "{\"name\":\"$2\",\"addr\":\"$3\",\"node_id\":\"$4\"}" -w '\n%{http_code}' "$1/member" 2>/dev/null)
    if [ -z "$out" ]; then M_CODE=000; M_BODY=""; return; fi
    M_CODE=${out##*$'\n'}
    M_BODY=${out%$'\n'*}
}
mj() { printf '%s' "$M_BODY" | jq -r "$1" 2>/dev/null; }
wrong_id() { # a different valid node id
    case "${1: -1}" in 0) echo "${1%?}1" ;; *) echo "${1%?}0" ;; esac
}
# Repeat a request with a wrong node id until the answer is <want>:
# "healthy" = 409 joiner_mismatch (every health gate passed), otherwise the
# member_change_refused reason. Sets POLL_LAST.
poll_probe() { # <node n> <name> <want> <timeout> <interval>
    local url deadline=$((SECONDS + $4)) addr="$2:2380" bad
    url=$(nurl "$1"); bad=$(wrong_id "$PROBE_ID")
    POLL_LAST=""
    while true; do
        madd "$url" "$2" "$addr" "$bad"
        if [ "$M_CODE" = 409 ] && [ "$(mj .code)" = joiner_mismatch ]; then
            POLL_LAST=healthy
        elif [ "$(mj .code)" = member_change_refused ]; then
            POLL_LAST=$(mj .details.reason)
        else
            POLL_LAST="$M_CODE $(mj .code)"
        fi
        [ "$POLL_LAST" = "$3" ] && return 0
        [ $SECONDS -ge $deadline ] && return 1
        sleep "$5"
    done
}
PROBE_ID=""
# <label> <reason> <node n> <name>: the refusal shows, with the healthy answer as control before.
expect_refusal() {
    local label="$1" reason="$2" n="$3" name="$4" timeout="${5:-60}" interval="${6:-1}"
    poll_probe "$n" "$name" "$reason" "$timeout" "$interval"
    local ok=$?
    if [ "$ok" != 0 ]; then
        invalid "$label: the refusal '$reason' never showed (last answer: $POLL_LAST)"
        return 1
    fi
    assert_eq "409" "$M_CODE" "$label: HTTP 409"
    assert_eq "member_change_refused" "$(mj .code)" "$label: code member_change_refused"
    assert_eq "$reason" "$(mj .details.reason)" "$label: details.reason is $reason"
    return 0
}
expect_healthy() { # <label> <node n> <name> [timeout]
    if poll_probe "$2" "$3" healthy "${4:-90}" 2; then
        assert_eq "joiner_mismatch" "$(mj .code)" "$1: control, the same request gets past every health gate (joiner_mismatch)"
    else
        invalid "$1: control, the healthy cluster did not reach the joiner check (last answer: $POLL_LAST)"
        return 1
    fi
}

# ---- writer: an increasing id every 100 ms, acknowledged ids are kept ----
writer_start() {
    WR_DIR=$(mktemp -d)
    : > "$WR_DIR/acked"
    touch "$WR_DIR/run"
    (
        i=0
        while [ -e "$WR_DIR/run" ]; do
            i=$((i + 1))
            until [ ! -e "$WR_DIR/run" ]; do
                done_one=no
                for n in 1 2 3 4 5 6; do
                    if PGCONNECT_TIMEOUT=2 PGPASSWORD="$PG_PASSWORD" psql -X -q -h localhost -p $((5431 + n)) -U "$PG_USER" -d postgres \
                        -v ON_ERROR_STOP=1 -c "insert into memb_w values ($i) on conflict do nothing" > /dev/null 2>&1; then
                        echo "$i" >> "$WR_DIR/acked"; done_one=yes; break
                    fi
                done
                [ "$done_one" = yes ] && break
                sleep 0.2
            done
            sleep 0.1
        done
    ) &
    WR_PID=$!
}
writer_acked() { wc -l < "$WR_DIR/acked" | tr -d ' '; }
writer_stop() { rm -f "$WR_DIR/run"; [ -n "$WR_PID" ] && wait "$WR_PID" 2>/dev/null; WR_PID=""; }
# Every acknowledged id is on the primary.
writer_verify() { # <label>
    local p present missing acked
    p=$(find_primary) || { invalid "$1: no primary to read the writer's rows from"; return 1; }
    present=$(mktemp)
    pgq "$(npg "$p")" "select id from memb_w" | sort > "$present"
    acked=$(sort "$WR_DIR/acked")
    missing=$(comm -23 <(printf '%s\n' "$acked") "$present" | grep -c .)
    assert_eq "0" "$missing" "$1: no acknowledged write lost ($(writer_acked) acknowledged ids)"
    [ "$(writer_acked)" -gt 0 ] || invalid "$1: the writer acknowledged nothing"
    rm -f "$present"
}

# ---- checks on a joined node ----
streams_from_primary() { # <n>: the primary has a streaming walsender for node <n>
    local p ip
    p=$(find_primary) || return 1
    ip=$(node_ip "$1")
    [ -n "$ip" ] || return 1
    [ "$(pgq "$(npg "$p")" "select count(*) from pg_stat_replication where state='streaming' and client_addr='$ip'")" = 1 ]
}
wait_cloned() { # <n> <timeout>: node <n> is a streaming replica with the primary's row count
    local deadline=$((SECONDS + $2)) p
    while [ $SECONDS -lt $deadline ]; do
        p=$(find_primary) || { sleep 3; continue; }
        if [ "$(ncode "$1" replica)" = 200 ] && [ "$(pgq "$(npg "$1")" "select pg_is_in_recovery()")" = t ] && streams_from_primary "$1"; then
            [ "$(pgq "$(npg "$1")" "select count(*) from memb_seed")" = "$(pgq "$(npg "$p")" "select count(*) from memb_seed")" ] && return 0
        fi
        sleep 3
    done
    return 1
}
wait_caught_up() { # <addr> <timeout>
    local deadline=$((SECONDS + $2))
    while [ $SECONDS -lt $deadline ]; do
        [ "$(mem_caught_up "$1")" = true ] && return 0
        sleep 2
    done
    return 1
}
ro_rotation_has() { # <n> <timeout>: connections through the RO proxy of node 1 reach node <n>
    local ip deadline=$((SECONDS + $2)) k seen
    ip=$(node_ip "$1")
    [ -n "$ip" ] || return 1
    while [ $SECONDS -lt $deadline ]; do
        seen=""
        for k in $(seq 1 20); do seen="$seen $(pgq "$(nro 1)" "select inet_server_addr()")"; done
        case "$seen" in *"$ip"*) return 0 ;; esac
        sleep 3
    done
    return 1
}

# ---- preconditions ----
test_preconditions() {
    log_info "Preconditions: $MEMB_NODES nodes up and ready, no joiner left over ..."
    local n
    for tool in jq curl psql docker; do
        command -v "$tool" > /dev/null || { invalid "$tool is needed on the host"; return 1; }
    done
    [ -n "$IMAGE" ] || { invalid "no container ${CPFX}1: start the cluster first"; return 1; }
    for n in $(seq 1 "$MEMB_NODES"); do
        running "$n" || { invalid "$(cname "$n") is not running; start the cluster first"; return 1; }
    done
    wait_ready 120 || { invalid "the cluster is not ready (one primary and $((MEMB_NODES - 1)) replicas)"; return 1; }
    for n in 4 5 6; do
        [ "$MEMB_NODES" = 5 ] && [ "$n" != 6 ] && continue
        if docker inspect "$(cname "$n")" > /dev/null 2>&1 || docker volume inspect "$(cname "$n")-raft" > /dev/null 2>&1; then
            invalid "$(cname "$n") or its volumes exist already: run docker compose down -v and start fresh"
            return 1
        fi
    done
    assert_eq "$MEMB_NODES" "$(mem_voters)" "the cluster starts with $MEMB_NODES voters"
    assert_eq "0" "$(mem_learners)" "the cluster starts with no learner"
    # The reader must be able to fail: a node that is not a member is not listed.
    assert_eq "voter" "$(mem_role node1:2380)" "negative control: the membership reader finds node1 as a voter"
    assert_eq "0" "$(mem_count node9:2380)" "negative control: the membership reader does not find an unknown node"
    local p
    p=$(find_primary) || { invalid "no primary"; return 1; }
    pgq "$(npg "$p")" "create table if not exists memb_seed as select g as id, md5(g::text) as v from generate_series(1, 20000) g" > /dev/null
    pgq "$(npg "$p")" "create table if not exists memb_w (id int primary key)" > /dev/null
    [ "$(pgq "$(npg "$p")" "select count(*) from memb_seed")" = 20000 ] || { invalid "the seed table was not created"; return 1; }
    return 0
}

# ---- a joiner is added and becomes a learner ----
# <n> = node number, <members> = Raft nodes before the add.
join_node() {
    local n="$1" members="$2" t=$([ "$MEMB_NODES" = 5 ] && echo "join 5-node" || echo join) id wrong addr="node$1:2380" url
    log_info "$t: node$n joins a cluster of $members voters"
    assert_eq "0" "$(mem_count "$addr")" "$t: negative control, node$n is not in the membership before the add"
    start_joiner "$n" "$members" || { invalid "$t: could not start node$n"; return 1; }
    wait_waiting "$n" 150 || { invalid "$t: node$n never logged that it waits to be added"; return 1; }
    id=$(node_id_of "$n")
    assert_eq "16" "${#id}" "$t: node_id read from node$n's startup log has 16 hex digits ($id)"
    assert_ne "$(printf '%016x' "$n")" "$id" "$t: node_id is random, not derived from the position"
    url=$(nurl 1)
    PROBE_ID="$id"
    if [ "$4" = wrong-first ]; then
        wrong=$(wrong_id "$id")
        madd "$url" "node$n" "$addr" "$wrong"
        assert_eq "409" "$M_CODE" "wrong id: a wrong --node-id gets 409"
        assert_eq "joiner_mismatch" "$(mj .code)" "wrong id: code joiner_mismatch"
        assert_eq "node_id" "$(mj .details.reason)" "wrong id: details.reason is node_id"
        assert_eq "0" "$(mem_count "$addr")" "wrong id: the refused add changed nothing"
    fi
    madd "$url" "node$n" "$addr" "$id"
    assert_eq "200" "$M_CODE" "$t: add with the right node id gets 200"
    assert_eq "member_added" "$(mj .code)" "$t: code member_added"
    assert_eq "learner" "$(mj .role)" "$t: the new member is a learner"
    assert_eq "$id" "$(mj .node_id)" "$t: the reply carries the joiner's node_id"
    assert_eq "learner" "$(mem_role "$addr")" "$t: /cluster lists node$n as a learner"
    assert_eq "$members" "$(mem_voters)" "$t: still $members voters (a learner does not vote)"
    assert_eq "1" "$(mem_learners)" "$t: $(mem_learners) learner(s)"
    wait_caught_up "$addr" 90 && log_pass "$t: node$n is caught_up" || { TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "$t: node$n never became caught_up"; }
    if wait_cloned "$n" 300; then
        TESTS_RUN=$((TESTS_RUN + 1)); TESTS_PASSED=$((TESTS_PASSED + 1))
        log_pass "$t: node$n cloned from the primary, streams, and has the primary's row count"
    else
        TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1))
        log_fail "$t: node$n did not become a streaming replica with the primary's data"
    fi
    return 0
}

test_a1() { # join with wrong id and repeat
    local p
    log_info "join: node4 joins a healthy 3-node cluster while a writer runs"
    writer_start
    sleep 3
    local before
    before=$(writer_acked)
    join_node 4 3 1 wrong-first || return 1
    ID4=$(node_id_of 4)
    assert_eq "1" "$(mem_count node4:2380)" "join: node4 is listed once"
    if ro_rotation_has 4 120; then
        TESTS_RUN=$((TESTS_RUN + 1)); TESTS_PASSED=$((TESTS_PASSED + 1)); log_pass "join: the RO proxy rotation reaches node4"
    else
        TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "join: the RO proxy rotation never reached node4"
    fi
    [ "$(writer_acked)" -gt "$before" ] && log_pass "join: the writer kept acknowledging writes during the join" \
        || { TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "join: the writer stopped acknowledging"; }
    # repeat: the same add again
    madd "$(nurl 2)" node4 node4:2380 "$ID4"
    assert_eq "200" "$M_CODE" "repeat: a repeated add gets 200"
    assert_eq "already_member" "$(mj .code)" "repeat: code already_member"
    assert_eq "1" "$(mem_count node4:2380)" "repeat: node4 is still listed once"
    p=$(mem_learners)
    assert_eq "1" "$p" "repeat: still one learner"
    return 0
}

test_a2() { # join 5-node
    local p before
    writer_start
    sleep 3
    before=$(writer_acked)
    join_node 6 5 2 plain || return 1
    assert_eq "5" "$(mem_voters)" "join 5-node: 5 voters and 1 learner"
    ro_rotation_has 6 120 && { TESTS_RUN=$((TESTS_RUN + 1)); TESTS_PASSED=$((TESTS_PASSED + 1)); log_pass "join 5-node: the RO proxy rotation reaches node6"; } \
        || { TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "join 5-node: the RO proxy rotation never reached node6"; }
    [ "$(writer_acked)" -gt "$before" ] || invalid "join 5-node: the writer acknowledged nothing during the join"
    writer_stop
    writer_verify "join 5-node"
}

# ---- joiner kill: the joiner is killed after the add ----
test_f5() {
    local p before
    log_info "joiner kill: node4 is killed after the add"
    p=$(find_primary)
    before=$(writer_acked)
    docker kill "$(cname 4)" > /dev/null
    sleep 15
    assert_eq "$p" "$(find_primary)" "joiner kill: the primary is unchanged"
    assert_eq "learner" "$(mem_role node4:2380)" "joiner kill: the learner is still listed while it is down"
    assert_eq "3" "$(mem_voters)" "joiner kill: 3 voters"
    [ "$(writer_acked)" -gt $((before + 20)) ] && log_pass "joiner kill: the writer kept acknowledging ($(writer_acked) ids)" \
        || { TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "joiner kill: the writer stalled while the joiner was down"; }
    cluster_ready && log_pass "joiner kill: the cluster is ready without node4" || { TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "joiner kill: the cluster is not ready"; }
    docker start "$(cname 4)" > /dev/null
    if wait_cloned 4 240; then
        TESTS_RUN=$((TESTS_RUN + 1)); TESTS_PASSED=$((TESTS_PASSED + 1)); log_pass "joiner kill: node4 is a streaming replica again after the restart"
    else
        TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "joiner kill: node4 did not return"
    fi
    assert_eq "$ID4" "$(node_id_of 4)" "joiner kill: node4 kept its node_id"
    writer_stop
    writer_verify "joiner kill"
}

# ---- volumes ----
raft_vol() { echo "$(cname "$1")-raft"; }
vol_sh() { # <raft volume> <backup volume> <command>
    docker run --rm --entrypoint sh -v "$1:/raft" -v "$2:/bak" "$IMAGE" -c "$3" > /dev/null
}

# wiped dir, first half: the Raft directory is wiped, PGDATA kept.
test_i4() {
    local v="$BAK_PREFIX-4" old_waits new_id
    log_info "wiped dir: node4's Raft directory is wiped, its PGDATA kept"
    old_waits=$(nlog_count 4 "$WAIT_TEXT")
    docker stop -t 20 "$(cname 4)" > /dev/null
    docker volume create "$v" > /dev/null
    vol_sh "$(raft_vol 4)" "$v" 'rm -rf /bak/* /bak/.[!.]* 2>/dev/null; cp -a /raft/. /bak/' || { invalid "wiped dir: backup of the Raft volume failed"; docker start "$(cname 4)" > /dev/null; return 1; }
    vol_sh "$(raft_vol 4)" "$v" 'rm -rf /raft/* /raft/.[!.]*' || { invalid "wiped dir: the wipe failed"; return 1; }
    docker start "$(cname 4)" > /dev/null
    local deadline=$((SECONDS + 150)) waiting=no
    while [ $SECONDS -lt $deadline ]; do
        [ "$(nlog_count 4 "$WAIT_TEXT")" -gt "$old_waits" ] && { waiting=yes; break; }
        sleep 2
    done
    assert_eq "yes" "$waiting" "wiped dir: node4 waits to be added again"
    new_id=$(node_id_of 4)
    assert_ne "$ID4" "$new_id" "wiped dir: the node has a new node_id"
    madd "$(nurl 1)" node4 node4:2380 "$new_id"
    assert_eq "409" "$M_CODE" "wiped dir: adding the new id at the old address gets 409"
    assert_eq "member_conflict" "$(mj .code)" "wiped dir: code member_conflict"
    assert_eq "addr_in_use" "$(mj .details.reason)" "wiped dir: details.reason is addr_in_use"
    assert_eq "learner" "$(mem_role node4:2380)" "wiped dir: the old learner entry is unchanged"
    assert_eq "1" "$(mem_count node4:2380)" "wiped dir: still one entry for node4:2380"
    # Negative control: the old Raft directory back, the same node returns.
    docker stop -t 20 "$(cname 4)" > /dev/null
    vol_sh "$(raft_vol 4)" "$v" 'rm -rf /raft/* /raft/.[!.]* 2>/dev/null; cp -a /bak/. /raft/'
    docker start "$(cname 4)" > /dev/null
    if wait_cloned 4 240; then
        TESTS_RUN=$((TESTS_RUN + 1)); TESTS_PASSED=$((TESTS_PASSED + 1)); log_pass "wiped dir: control, with its Raft directory back node4 streams again"
    else
        TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "wiped dir: control, node4 did not return with its old directory"
    fi
    docker volume rm -f "$v" > /dev/null 2>&1
    return 0
}

# ---- nosync: a node with nosync ----
test_a4() {
    log_info "nosync: node5 joins with nosync while the cluster is in quorum mode"
    set_sync_mode quorum || { invalid "nosync: could not set synchronous_mode quorum"; return 1; }
    wait_quorum_settled 150 3 || { invalid "nosync: quorum did not settle"; return 1; }
    local p
    p=$(find_primary) || { invalid "nosync: no primary"; return 1; }
    assert_contains "$(curl "${CURL_OPTS[@]}" -m 5 "$(nurl "$p")/cluster" | jq -c '.sync.voters')" '"node4"' \
        "nosync: control, a learner without nosync (node4) is in the synchronous voters"
    PG_HA_TAG_NOSYNC=true start_joiner 5 4 || { invalid "nosync: could not start node5"; return 1; }
    wait_waiting 5 150 || { invalid "nosync: node5 never waited to be added"; return 1; }
    local id5
    id5=$(node_id_of 5)
    # The gate reads quorum_settled from the primary's member record, which
    # can trail sync.settled of GET /cluster by one HA cycle: retry while the
    # refusal is sync_not_settled, for a bounded time.
    local deadline=$((SECONDS + 30))
    while :; do
        madd "$(nurl 1)" node5 node5:2380 "$id5"
        [ "$M_CODE" = 409 ] && [ "$(mj .details.reason)" = sync_not_settled ] && [ $SECONDS -lt $deadline ] || break
        log_info "nosync: add refused with sync_not_settled, retrying"
        sleep 3
    done
    assert_eq "200" "$M_CODE" "nosync: add of node5 gets 200"
    assert_eq "member_added" "$(mj .code)" "nosync: code member_added"
    if wait_cloned 5 300; then
        TESTS_RUN=$((TESTS_RUN + 1)); TESTS_PASSED=$((TESTS_PASSED + 1)); log_pass "nosync: node5 cloned and streams"
    else
        TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "nosync: node5 did not become a streaming replica"
    fi
    assert_eq "true" "$(curl "${CURL_OPTS[@]}" -m 5 "$(nurl 5)/node" | jq -r '.tags.nosync')" "nosync: /node of node5 reports tags.nosync"
    ro_rotation_has 5 120 && { TESTS_RUN=$((TESTS_RUN + 1)); TESTS_PASSED=$((TESTS_PASSED + 1)); log_pass "nosync: the RO proxy rotation includes node5"; } \
        || { TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "nosync: the RO proxy rotation never reached node5"; }
    local deadline=$((SECONDS + 40)) voters leaked=no
    p=$(find_primary)
    while [ $SECONDS -lt $deadline ]; do
        voters=$(curl "${CURL_OPTS[@]}" -m 5 "$(nurl "$p")/cluster" | jq -c '.sync.voters')
        case "$voters" in *'"node5"'*) leaked=yes; break ;; esac
        sleep 2
    done
    assert_eq "no" "$leaked" "nosync: node5 never appears in the synchronous voters (last: $voters)"
    assert_contains "$voters" '"node4"' "nosync: node4 is still in the synchronous voters"
    set_sync_mode async
    return 0
}

# ---- copied dir: a copied Raft directory ----
test_i3() {
    log_info "copied dir: node6 starts with a copy of node1's Raft directory"
    local id1 c6 src logged
    id1=$(node_id_of 1)
    [ "${#id1}" = 16 ] || { invalid "copied dir: cannot read node1's node_id"; return 1; }
    c6=$(cname 6)
    src=$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/var/lib/pg-ha/raft"}}{{.Name}}{{end}}{{end}}' "$(cname 1)")
    PARTNERS=$(partners_upto 5) mcompose create "join6" > /dev/null 2>&1 || { invalid "copied dir: could not create node6"; return 1; }
    docker run --rm --entrypoint sh -v "$src:/src:ro" -v "$(raft_vol 6):/raft" "$IMAGE" -c 'rm -rf /raft/* /raft/.[!.]* 2>/dev/null; cp -a /src/. /raft/' > /dev/null \
        || { invalid "copied dir: could not copy node1's Raft directory"; return 1; }
    docker start "$c6" > /dev/null
    if ! wait_exit 6 150; then
        invalid "copied dir: node6 is still running 150 s after the start (it should refuse and exit)"
        docker stop -t 10 "$c6" > /dev/null
    fi
    assert_ne "0" "$(docker inspect -f '{{.State.ExitCode}}' "$c6")" "copied dir: node6 exits with a non-zero code"
    logged=$(nlog_count 6 "membership lists node $id1 at ")
    assert_ne "0" "$logged" "copied dir: node6 logs that the membership lists node1's id at another address"
    cluster_ready && log_pass "copied dir: the cluster keeps serving" || { TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "copied dir: the cluster is not ready"; }
    assert_eq "0" "$(mem_count node6:2380)" "copied dir: node6 was not added"
    # Control: an empty Raft directory waits to be added and keeps running.
    docker rm -f "$c6" > /dev/null 2>&1
    docker volume rm -f "$(raft_vol 6)" > /dev/null 2>&1
    start_joiner 6 5 || { invalid "copied dir: could not start node6 with an empty volume"; return 1; }
    if wait_waiting 6 150; then
        sleep 15
        assert_eq "true" "$(docker inspect -f '{{.State.Running}}' "$c6")" "copied dir: control, node6 with an empty Raft directory waits and keeps running"
    else
        invalid "copied dir: control, node6 with an empty Raft directory did not wait to be added"
        return 1
    fi
    ID6=$(node_id_of 6)
    assert_ne "$id1" "$ID6" "copied dir: control, node6 has its own node_id"
    return 0
}

# ---- refusal: the health preconditions ----
test_refusals() {
    log_info "refusal: refusals of the health preconditions, node6 waiting"
    PROBE_ID="$ID6"
    local n r p
    expect_healthy "refusal" 1 node6 120 || return 1

    # voter_offline: a voter is stopped until its member record expires
    r=$(quiet_replica) || { invalid "refusal: no replica to stop"; return 1; }
    log_info "refusal voter_offline: stopping node$r"
    docker stop -t 20 "$(cname "$r")" > /dev/null
    n=$(EXCLUDE="$r" live_node)
    expect_refusal "refusal voter_offline" voter_offline "$n" node6 150 2
    docker start "$(cname "$r")" > /dev/null
    wait_ready 240 || { invalid "refusal: the cluster is not ready after node$r returned"; return 1; }
    expect_healthy "refusal voter_offline" 1 node6 120 || return 1

    # voter_not_caught_up: a voter's process is stopped (SIGSTOP) while writes pile up
    r=$(quiet_replica) || { invalid "refusal: no replica to stop"; return 1; }
    log_info "refusal voter_not_caught_up: SIGSTOP on node$r, 200 writes"
    docker exec "$(cname "$r")" sh -c 'for p in /proc/[0-9]*; do [ "$(cat $p/comm 2>/dev/null)" = pg-ha ] && kill -STOP "${p#/proc/}"; done'
    p=$(find_primary)
    # Four writers in parallel: the writes must finish well before the stopped
    # voter's member record expires (voter_offline is checked first).
    local i w pids=()
    for w in 0 1 2 3; do
        for i in $(seq 1 50); do
            curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 5 -o /dev/null -X PATCH -H 'Content-Type: application/json' \
                -d "{\"maximum_lag_on_failover\": $((1048576 + w * 50 + i))}" "$(nurl "$p")/config"
        done &
        pids+=($!)
    done
    wait "${pids[@]}"
    expect_refusal "refusal voter_not_caught_up" voter_not_caught_up "$p" node6 30 1
    docker exec "$(cname "$r")" sh -c 'for p in /proc/[0-9]*; do [ "$(cat $p/comm 2>/dev/null)" = pg-ha ] && kill -CONT "${p#/proc/}"; done'
    curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 5 -o /dev/null -X PATCH -H 'Content-Type: application/json' -d '{"maximum_lag_on_failover": null}' "$(nurl "$p")/config"
    wait_ready 120 || { invalid "refusal: the cluster is not ready after SIGCONT"; return 1; }
    expect_healthy "refusal voter_not_caught_up" 1 node6 120 || return 1

    # cluster_paused
    p=$(find_primary)
    curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 5 -o /dev/null -X PATCH -H 'Content-Type: application/json' -d '{"pause": true}' "$(nurl "$p")/config"
    expect_refusal "refusal cluster_paused" cluster_paused 1 node6 30 1
    curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 5 -o /dev/null -X PATCH -H 'Content-Type: application/json' -d '{"pause": null}' "$(nurl "$p")/config"
    expect_healthy "refusal cluster_paused" 1 node6 60 || return 1

    # sync_not_settled: the window right after quorum mode is switched on
    log_info "refusal sync_not_settled: switching quorum mode on"
    curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 5 -o /dev/null -X PATCH -H 'Content-Type: application/json' -d '{"synchronous_mode": "quorum"}' "$(nurl "$p")/config"
    expect_refusal "refusal sync_not_settled" sync_not_settled 1 node6 60 0.3
    wait_quorum_settled 150 3 || { invalid "refusal: quorum did not settle"; return 1; }
    expect_healthy "refusal sync_not_settled" 1 node6 60 || return 1
    set_sync_mode async

    # no_primary: the postmaster of the primary is killed; the lock is released for a moment
    p=$(find_primary)
    local pm
    pm=$(docker exec "$(cname "$p")" head -n 1 /var/lib/postgresql/data/postmaster.pid 2>/dev/null | tr -d '[:space:]')
    [ -n "$pm" ] || { invalid "refusal no_primary: no postmaster.pid on node$p"; return 1; }
    log_info "refusal no_primary: kill -9 of the postmaster on node$p"
    docker exec "$(cname "$p")" kill -9 "$pm"
    n=$(EXCLUDE="$p" live_node)
    expect_refusal "refusal no_primary" no_primary "$n" node6 45 0.3
    wait_ready 240 || { invalid "refusal: the cluster is not ready after the primary's postmaster was killed"; return 1; }
    expect_healthy "refusal no_primary" 1 node6 120 || return 1
    return 0
}

# ---- paused joiner and leader kill ----
test_f9_f1() {
    log_info "paused joiner: the joiner is paused"
    local c6 url
    c6=$(cname 6)
    docker pause "$c6" > /dev/null
    madd "$(nurl 1)" node6 node6:2380 "$ID6"
    assert_eq "502" "$M_CODE" "paused joiner: a paused joiner gets 502"
    assert_eq "joiner_unreachable" "$(mj .code)" "paused joiner: code joiner_unreachable"
    assert_eq "0" "$(mem_count node6:2380)" "paused joiner: the membership is unchanged"
    docker unpause "$c6" > /dev/null
    sleep 5

    log_info "leader kill: the Raft leader is killed right after the add is issued"
    local leader caller out="" i code=000 started
    leader=$(raft_leader_node) || { invalid "leader kill: cannot find the Raft leader"; return 1; }
    caller=$(EXCLUDE="$leader" live_node)
    out=$(mktemp)
    ( madd "$(nurl "$caller")" node6 node6:2380 "$ID6"; echo "$M_CODE $(mj .code)" > "$out" ) &
    local bg=$!
    sleep 0.2
    docker kill "$(cname "$leader")" > /dev/null
    assert_eq "false" "$(docker inspect -f '{{.State.Running}}' "$(cname "$leader")")" "leader kill: the Raft leader (node$leader) is down"
    wait "$bg"
    log_info "leader kill: first attempt answered: $(cat "$out")"
    started=$SECONDS
    code=$(cut -d' ' -f1 < "$out")
    while [ "$code" != 200 ] && [ $((SECONDS - started)) -lt 180 ]; do
        sleep 3
        caller=$(EXCLUDE="$leader" live_node) || continue
        madd "$(nurl "$caller")" node6 node6:2380 "$ID6"
        code="$M_CODE"
        log_info "leader kill: rerun: $M_CODE $(mj .code)"
    done
    assert_eq "200" "$code" "leader kill: the add succeeds after at most a few reruns"
    rm -f "$out"
    docker start "$(cname "$leader")" > /dev/null
    wait_ready 300 || invalid "leader kill: the cluster is not ready after node$leader returned"
    assert_eq "1" "$(mem_count node6:2380)" "leader kill: node6 is listed once (no duplicate member)"
    assert_eq "1" "$(mem "[.membership.nodes[] | select(.node_id == \"$ID6\")] | length")" "leader kill: its node_id is listed once"
    assert_eq "3" "$(mem_voters)" "leader kill: 3 voters"
    assert_eq "3" "$(mem_learners)" "leader kill: 3 learners"
    if wait_cloned 6 300; then
        TESTS_RUN=$((TESTS_RUN + 1)); TESTS_PASSED=$((TESTS_PASSED + 1)); log_pass "leader kill: node6 cloned and streams"
    else
        TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "leader kill: node6 did not become a streaming replica"
    fi
    return 0
}

# ---- POST /member/<id>/promote and DELETE /membership/change ----
mreq() { # <method> <url> <path>: sets M_CODE (HTTP status) and M_BODY
    local out
    out=$(curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" --max-time 100 -X "$1" -w '\n%{http_code}' "$2$3" 2>/dev/null)
    if [ -z "$out" ]; then M_CODE=000; M_BODY=""; return; fi
    M_CODE=${out##*$'\n'}
    M_BODY=${out%$'\n'*}
}
mpromote() { mreq POST "$1" "/member/$2/promote"; }   # <url> <node_id>
mcancel() { mreq DELETE "$1" "/membership/change"; }  # <url>
# Repeat a request until it is answered 200, for at most <timeout> seconds.
# Answers that pass by themselves are retried: no answer, 503, and the 409
# refusals of a cluster that is still settling after a failover or a change.
retry_ok() { # <timeout> <command...>
    local deadline=$((SECONDS + $1)) why
    shift
    while true; do
        "$@"
        [ "$M_CODE" = 200 ] && return 0
        why=$(mj .details.reason)
        case "$M_CODE:$why" in
            000: | 503:* | 409:change_in_progress | 409:sync_not_settled | 409:voter_offline | 409:voter_not_caught_up | 409:no_primary) ;;
            *) return 1 ;;
        esac
        [ $SECONDS -ge $deadline ] && return 1
        sleep 3
    done
}
# What the Raft leader's GET /cluster says about node <id>: joint (the
# membership is joint), voter, learner, or none.
promote_state() { # <node_id>
    local l j
    l=$(raft_leader_node) || { echo none; return; }
    j=$(curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 5 "$(nurl "$l")/cluster" 2>/dev/null)
    if [ "$(printf '%s' "$j" | jq -r '.membership.joint' 2>/dev/null)" = true ]; then echo joint; return; fi
    printf '%s' "$j" | jq -r ".membership.nodes[] | select(.node_id == \"$1\") | .role" 2>/dev/null | head -1
}
# Interrupt the promote of learner <node_id> half way: the client gives up
# after <ms> milliseconds, which cancels the request on the Raft leader. Too
# early nothing is written, too late the promote is complete; in between the
# joint configuration is committed and stays. The timeout is swept upwards.
# Returns 0 with the group in the joint configuration (INTR_MS is the client
# timeout that did it), 1 when it never was (still a learner), 2 when the
# promote went through whole.
interrupt_promote() { # <node_id>
    local id="$1" l url ms st round
    l=$(raft_leader_node) || return 1
    url=$(nurl "$l")
    for round in 1 2 3; do
        for ms in $(seq 4 2 200); do
            curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m "0.$(printf '%03d' "$ms")" -o /dev/null -X POST "$url/member/$id/promote" 2>/dev/null
            st=$(promote_state "$id")
            case "$st" in
                joint) INTR_MS=$ms; return 0 ;;
                voter) return 2 ;;
            esac
        done
    done
    return 1
}
net_of() { docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{"\n"}}{{end}}' "$(cname "$1")" 2>/dev/null | head -1; }
pg_exec() { # <n> <sql>: run inside the container (reachable even when the port mapping is gone)
    docker exec -e PGPASSWORD="$PG_PASSWORD" "$(cname "$1")" psql -X -h 127.0.0.1 -U "$PG_USER" -d postgres -tA -c "$2" 2>/dev/null | head -1
}
freeze_procs() { # <n> <comm> <STOP|CONT>
    docker exec "$(cname "$1")" sh -c "for p in /proc/[0-9]*; do [ \"\$(cat \$p/comm 2>/dev/null)\" = $2 ] && kill -$3 \"\${p#/proc/}\"; done" > /dev/null 2>&1
}
# Four writers, 50 config writes each: 200 Raft log entries.
config_writes() { # <url>
    local i w pids=()
    for w in 0 1 2 3; do
        for i in $(seq 1 50); do
            curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 5 -o /dev/null -X PATCH -H 'Content-Type: application/json' \
                -d "{\"maximum_lag_on_failover\": $((1048576 + w * 50 + i))}" "$1/config"
        done &
        pids+=($!)
    done
    wait "${pids[@]}"
    curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 5 -o /dev/null -X PATCH -H 'Content-Type: application/json' -d '{"maximum_lag_on_failover": null}' "$1/config"
}
# Wait until node <n> is the PG primary.
wait_primary_is() { # <n> <timeout>
    local deadline=$((SECONDS + $2))
    while [ $SECONDS -lt $deadline ]; do
        [ "$(ncode "$1" primary)" = 200 ] && return 0
        sleep 2
    done
    return 1
}
# A graceful switchover from the current primary to <n>, then wait for it.
switchover_to() { # <n>
    local p
    p=$(find_primary) || return 1
    [ "$p" = "$1" ] && return 0
    curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 20 -o /dev/null -X POST -H 'Content-Type: application/json' \
        -d "{\"leader\":\"node$p\",\"candidate\":\"node$1\"}" "$(nurl "$p")/switchover" 2>/dev/null
    wait_primary_is "$1" 120 && wait_ready 240
}
pass() { TESTS_RUN=$((TESTS_RUN + 1)); TESTS_PASSED=$((TESTS_PASSED + 1)); log_pass "$1"; }
fail() { TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "$1"; }
# ---- promote: setup ----
test_p_setup() {
    log_info "promote: PostgreSQL $(pgq "$(npg "$(find_primary)")" 'select version()')"
    join_node 4 3 1 plain || return 1
    ID4=$(node_id_of 4)
    assert_eq "3" "$(mem_voters)" "promote: setup, 3 voters and the learner node4"
    return 0
}
# ---- a learner cut off from the network cannot get the PG lock ----
test_learner_partition() {
    local p c4 ip net np deadline contacts rec
    log_info "learner partition: node4 (a learner, default tags) is cut off, then the primary is stopped"
    p=$(find_primary) || { invalid "learner partition: no primary"; return 1; }
    [ "$p" != 4 ] || { invalid "learner partition: node4 is the primary"; return 1; }
    c4=$(cname 4); ip=$(node_ip 4); net=$(net_of 4)
    [ -n "$ip" ] && [ -n "$net" ] || { invalid "learner partition: cannot read node4's address or network"; return 1; }
    assert_eq "t" "$(pg_exec 4 'select pg_is_in_recovery()')" "learner partition: control, node4 is a standby before the cut"
    contacts=$(nlog_count 4 "no contact with the Raft leader")
    docker network disconnect "$net" "$c4" > /dev/null || { invalid "learner partition: network disconnect failed"; return 1; }
    deadline=$((SECONDS + 90))
    while [ "$(nlog_count 4 "no contact with the Raft leader")" -le "$contacts" ] && [ $SECONDS -lt $deadline ]; do sleep 3; done
    if [ "$(nlog_count 4 "no contact with the Raft leader")" -gt "$contacts" ]; then
        pass "learner partition: node4 reports that it lost contact with the Raft leader"
    else
        invalid "learner partition: node4 never reported the loss of contact"
    fi
    docker stop -t 20 "$(cname "$p")" > /dev/null
    deadline=$((SECONDS + 150)); np=""
    while [ $SECONDS -lt $deadline ]; do
        np=$(find_primary) && [ "$np" != "$p" ] && break
        np=""; sleep 3
    done
    if [ -n "$np" ]; then
        assert_ne "4" "$np" "learner partition: the new primary (node$np) is not the cut-off learner"
    else
        invalid "learner partition: the other voters elected no primary in 150 s"
    fi
    sleep 20
    assert_eq "t" "$(pg_exec 4 'select pg_is_in_recovery()')" "learner partition: node4 is still a standby (it did not take the lock)"
    [ -n "$np" ] && assert_eq "f" "$(pgq "$(npg "$np")" 'select pg_is_in_recovery()')" "learner partition: control, the new primary is not in recovery"
    rec=$(nlog_count 4 "Promoting PostgreSQL from standby to primary")
    assert_eq "0" "$rec" "learner partition: node4 never logged a promotion (the same line is logged when it is elected, see learner primary)"
    docker network connect --ip "$ip" --alias node4 "$net" "$c4" > /dev/null || invalid "learner partition: reconnect failed"
    docker start "$(cname "$p")" > /dev/null
    wait_ready 300 || { invalid "learner partition: the cluster is not ready after the cut ended"; return 1; }
    if wait_cloned 4 300; then pass "learner partition: node4 streams again after the cut"; else fail "learner partition: node4 did not return"; fi
    return 0
}
# ---- a learner with the default tags is elected PG primary ----
test_learner_primary() {
    local p n frozen=() np
    log_info "learner primary: the other voters cannot be candidates, the primary is stopped"
    p=$(find_primary) || { invalid "learner primary: no primary"; return 1; }
    [ "$p" != 4 ] || { invalid "learner primary: node4 is the primary already"; return 1; }
    assert_eq "learner" "$(curl "${CURL_OPTS[@]}" -m 5 "$(nurl 4)/node" | jq -r '.raft_role')" "learner primary: node4 is a Raft learner"
    assert_eq "false" "$(curl "${CURL_OPTS[@]}" -m 5 "$(nurl 4)/node" | jq -r '.tags.nofailover // false')" "learner primary: node4 has the default tags (no nofailover)"
    for n in 1 2 3; do
        [ "$n" != "$p" ] || continue
        freeze_procs "$n" postgres STOP
        frozen+=("$n")
    done
    docker stop -t 20 "$(cname "$p")" > /dev/null
    if wait_primary_is 4 150; then
        pass "learner primary: node4, a learner with the default tags, became the PG primary"
    else
        fail "learner primary: node4 did not become the primary in 150 s"
    fi
    assert_eq "f" "$(pgq "$(npg 4)" 'select pg_is_in_recovery()')" "learner primary: node4 accepts writes (not in recovery)"
    assert_ne "0" "$(nlog_count 4 "Promoting PostgreSQL from standby to primary")" "learner primary: node4 logged its promotion (the line the partition check looks for)"
    assert_eq "learner" "$(curl "${CURL_OPTS[@]}" -m 5 "$(nurl 4)/node" | jq -r '.raft_role')" "learner primary: node4 is still a learner while it is the primary"
    pgq "$(npg 4)" 'create table if not exists memb_lp (id int)' > /dev/null
    assert_eq "INSERT 0 1" "$(pgq "$(npg 4)" 'insert into memb_lp values (1)')" "learner primary: a write on node4 succeeds"
    for n in "${frozen[@]}"; do freeze_procs "$n" postgres CONT; done
    docker start "$(cname "$p")" > /dev/null
    np=$(find_primary)
    assert_eq "4" "$np" "learner primary: node4 is still the primary after the others resume"
    # back to a base node as the primary (a graceful switchover)
    sleep 20
    if switchover_to 1; then
        pass "learner primary: switchover back to node1 done, cluster ready"
    else
        invalid "learner primary: could not move the primary back to node1"
        return 1
    fi
    if wait_cloned 4 300; then pass "learner primary: node4 is a streaming replica again"; else fail "learner primary: node4 is not a streaming replica again"; fi
    return 0
}
# ---- main promote ----
test_p_main() {
    local p r l url ok deadline
    log_info "promote: a learner that is not caught up, then the promote, on a writer's load"
    writer_start
    sleep 3
    p=$(find_primary) || { invalid "promote: no primary"; return 1; }
    assert_eq "1" "$(mem_learners)" "promote: control, node4 is a learner before the promote"
    assert_eq "0" "$(mem '.membership.notices | length')" "promote: control, no even_voter_count notice with 3 voters"
    # not caught up: node4's process is stopped while 200 entries are written
    freeze_procs 4 pg-ha STOP
    config_writes "$(nurl "$p")"
    mpromote "$(nurl "$p")" "$ID4"
    assert_eq "409" "$M_CODE" "promote not caught up: HTTP 409"
    assert_eq "member_change_refused" "$(mj .code)" "promote not caught up: code member_change_refused"
    assert_eq "learner_not_caught_up" "$(mj .details.reason)" "promote not caught up: details.reason is learner_not_caught_up"
    assert_eq "true" "$(mj '(.details.lag_entries == null) or (.details.lag_entries > 100)')" "promote not caught up: details.lag_entries is above 100 (or unknown)"
    assert_eq "3" "$(mem_voters)" "promote not caught up: nothing changed, 3 voters"
    freeze_procs 4 pg-ha CONT
    wait_caught_up node4:2380 120 || { invalid "promote: node4 never caught up after SIGCONT"; return 1; }
    # the same request now
    url=$(nurl "$(find_primary)")
    retry_ok 90 mpromote "$url" "$ID4"
    assert_eq "200" "$M_CODE" "promote: control, the same request after the catch-up gets 200"
    assert_eq "member_promoted" "$(mj .code)" "promote: code member_promoted"
    assert_eq "voter" "$(mj .role)" "promote: the node is a voter"
    assert_eq "true" "$(mj '.notices | index("even_voter_count") != null')" "promote: the reply carries the even_voter_count notice"
    assert_eq "4" "$(mem_voters)" "promote: 4 voters"
    assert_eq "0" "$(mem_learners)" "promote: no learner left"
    assert_eq "false" "$(mem '.membership.joint')" "promote: the configuration is not joint"
    assert_eq "true" "$(mem '.membership.notices | index("even_voter_count") != null')" "promote: GET /cluster shows the even_voter_count notice"
    mpromote "$(nurl 2)" "$ID4"
    assert_eq "200" "$M_CODE" "promote repeat: a repeat gets 200"
    assert_eq "already_voter" "$(mj .code)" "promote repeat: code already_voter"
    # the same through pg-ha-ctl (inside a container: the Linux build of the image)
    out=$(docker exec "$(cname 1)" pg-ha-ctl -e "$SCHEME://127.0.0.1:8008" --username admin --password secret member promote node4 2>&1); rc=$?
    assert_eq "0" "$rc" "ctl promote: a repeat by name exits 0"
    assert_eq "true" "$([[ "$out" == *"already"* || "$out" == *"voter"* ]] && echo true || echo false)" "ctl promote: the answer says node4 is a voter ($out)"
    out=$(docker exec "$(cname 1)" pg-ha-ctl -e "$SCHEME://127.0.0.1:8008" --username admin --password secret member promote nosuchnode 2>&1); rc=$?
    assert_eq "2" "$rc" "ctl promote: an unknown name is a usage error (exit 2)"
    out=$(docker exec "$(cname 1)" pg-ha-ctl -e "$SCHEME://127.0.0.1:8008" --username admin --password secret member cancel 2>&1); rc=$?
    assert_eq "1" "$rc" "ctl cancel: without a joint configuration exits 1"
    assert_eq "true" "$([[ "$out" == *no_change* ]] && echo true || echo false)" "ctl cancel: the answer carries the code no_change ($out)"
    r=$(curl "${CURL_OPTS[@]}" -m 5 "$(nurl 4)/node" | jq -r '.raft_role')
    case "$r" in follower | leader) pass "promote: node4 is a Raft $r now" ;; *) fail "promote: node4's raft_role is '$r'" ;; esac
    # an old voter is killed: 3 of 4 voters keep the DCS and a PG primary
    p=$(find_primary); l=$(raft_leader_node) || l=""
    if [ -n "$l" ] && [ "$l" != "$p" ] && [ "$l" -le 3 ]; then r=$l; else r=$(quiet_replica); fi
    [ -n "$r" ] && [ "$r" -le 3 ] || { invalid "promote: no old voter that is not the primary to kill"; return 1; }
    log_info "promote: killing old voter node$r (primary node$p)"
    docker kill "$(cname "$r")" > /dev/null
    sleep 5
    ok=no; deadline=$((SECONDS + 90))
    while [ $SECONDS -lt $deadline ]; do
        if p=$(find_primary) && l=$(raft_leader_node) && [ "$l" != "$r" ]; then ok=yes; break; fi
        sleep 3
    done
    assert_eq "yes" "$ok" "promote one voter down: a PG primary and a Raft leader exist with node$r dead"
    url=$(nurl "$(find_primary)")
    assert_eq "200" "$(curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 10 -o /dev/null -w '%{http_code}' -X PATCH -H 'Content-Type: application/json' -d '{"maximum_lag_on_failover": 1048577}' "$url/config")" "promote one voter down: the DCS takes a write with 3 of 4 voters"
    curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 10 -o /dev/null -X PATCH -H 'Content-Type: application/json' -d '{"maximum_lag_on_failover": null}' "$url/config"
    assert_eq "4" "$(mem_voters)" "promote one voter down: the membership still has 4 voters"
    docker start "$(cname "$r")" > /dev/null
    wait_ready 300 || { invalid "promote: the cluster is not ready after node$r returned"; return 1; }
    # a full cluster restart
    log_info "promote: stopping and starting all four nodes"
    docker stop -t 30 "$(cname 1)" "$(cname 2)" "$(cname 3)" "$(cname 4)" > /dev/null
    docker start "$(cname 1)" "$(cname 2)" "$(cname 3)" "$(cname 4)" > /dev/null
    wait_ready 400 || { invalid "promote: the cluster is not ready after the full restart"; return 1; }
    ok=no; deadline=$((SECONDS + 120))
    while [ $SECONDS -lt $deadline ]; do
        if [ "$(mem_voters)" = 4 ] && [ "$(mem_learners)" = 0 ]; then ok=yes; break; fi
        sleep 3
    done
    assert_eq "yes" "$ok" "promote full restart: 4 voters and no learner after every node restarted (voters $(mem_voters), learners $(mem_learners))"
    assert_eq "false" "$(mem '.membership.joint')" "promote full restart: the configuration is not joint"
    assert_eq "$ID4" "$(node_id_of 4)" "promote full restart: node4 kept its node_id"
    if wait_cloned 4 300; then pass "promote full restart: node4 streams again"; else fail "promote full restart: node4 does not stream"; fi
    return 0
}
test_p_writer_end() {
    [ -n "$WR_DIR" ] || return 0
    writer_stop
    writer_verify "promote"
}
# ---- a promote interrupted half way ----
# <n> = node to promote. Sets JOINT_ID.
reach_joint() {
    local n="$1" id st
    id=$(node_id_of "$n")
    JOINT_ID="$id"
    interrupt_promote "$id"
    st=$?
    case "$st" in
        0) pass "interrupted promote: node$n's promote stopped in the joint configuration (client timeout ${INTR_MS} ms)"; return 0 ;;
        1) invalid "interrupted promote: node$n's promote was never caught in the joint configuration (every timeout left a learner)"; return 1 ;;
        *) invalid "interrupted promote: node$n's promote went through whole before it could be interrupted"; return 1 ;;
    esac
}
test_p_joint_leader() {
    local id leader ok=no deadline survivor v p
    log_info "interrupted promote: node5 joins, its promote is stopped in the joint configuration, the Raft leader is killed"
    join_node 5 4 1 plain || return 1
    # the Raft leader must not be the PG primary: its death would lose async writes
    leader=$(raft_leader_node) || { invalid "interrupted promote: no Raft leader"; return 1; }
    p=$(find_primary) || { invalid "interrupted promote: no primary"; return 1; }
    if [ "$leader" = "$p" ]; then
        switchover_to "$(quiet_replica)" || { invalid "interrupted promote: switchover failed"; return 1; }
    fi
    reach_joint 5 || return 1
    id="$JOINT_ID"
    assert_eq "true" "$(mem '.membership.joint')" "interrupted promote: GET /cluster shows joint: true"
    assert_eq "promote" "$(mem '.membership.change.op')" "interrupted promote: membership.change.op is promote"
    assert_eq "$id" "$(mem '.membership.change.node_id')" "interrupted promote: membership.change names node5's id"
    assert_eq "joint" "$(mem '.membership.change.phase')" "interrupted promote: membership.change.phase is joint"
    # another promote is refused while the configuration is joint
    mpromote "$(nurl 1)" "$ID4"
    assert_eq "409" "$M_CODE" "interrupted promote: another promote is refused while the configuration is joint"
    assert_eq "change_in_progress" "$(mj .details.reason)" "interrupted promote: details.reason is change_in_progress"
    assert_eq "true" "$(mem '.membership.joint')" "interrupted promote: the refused promote left the joint configuration as it was"
    leader=$(raft_leader_node) || { invalid "interrupted promote: no Raft leader"; return 1; }
    log_info "interrupted promote: killing the Raft leader node$leader"
    docker kill "$(cname "$leader")" > /dev/null
    deadline=$((SECONDS + 90))
    while [ $SECONDS -lt $deadline ]; do
        v=$(cluster_view)
        if [ "$(printf '%s' "$v" | jq -r '.membership.joint')" = true ] && [ -n "$(printf '%s' "$v" | jq -r '.membership.raft_leader // empty')" ]; then ok=yes; break; fi
        sleep 2
    done
    assert_eq "yes" "$ok" "interrupted promote: after the leader's death the survivors still show the joint configuration"
    survivor=$(EXCLUDE="$leader" live_node)
    retry_ok 120 mpromote "$(nurl "$survivor")" "$id"
    assert_eq "200" "$M_CODE" "interrupted promote: repeating the promote completes it (answer: $(mj .code))"
    assert_eq "member_promoted" "$(mj .code)" "interrupted promote: code member_promoted"
    assert_eq "false" "$(mem '.membership.joint')" "interrupted promote: the configuration is uniform again"
    assert_eq "5" "$(mem_voters)" "interrupted promote: 5 voters (node$leader is down but still a voter)"
    assert_eq "0" "$(mem_learners)" "interrupted promote: no learner left"
    assert_eq "null" "$(mem '.membership.change')" "interrupted promote: membership.change is null again"
    assert_eq "true" "$(mj '.notices | length == 0')" "interrupted promote: 5 voters is odd, no even_voter_count notice"
    docker start "$(cname "$leader")" > /dev/null
    wait_ready 300 || invalid "interrupted promote: the cluster is not ready after node$leader returned"
    if wait_cloned 5 300; then pass "interrupted promote: node5 streams"; else fail "interrupted promote: node5 does not stream"; fi
    return 0
}
test_p_joint_cancel() {
    local id
    log_info "interrupted promote: node6 joins, its promote is stopped in the joint configuration, then cancelled"
    join_node 6 5 1 plain || return 1
    mcancel "$(nurl 1)"
    assert_eq "404" "$M_CODE" "cancel: control, nothing to cancel without a joint configuration gets 404"
    assert_eq "member_not_found" "$(mj .code)" "cancel: code member_not_found"
    assert_eq "no_change" "$(mj .details.reason)" "cancel: details.reason is no_change"
    reach_joint 6 || return 1
    id="$JOINT_ID"
    assert_eq "true" "$(mem '.membership.joint')" "cancel: GET /cluster shows joint: true"
    mcancel "$(nurl 2)"
    assert_eq "200" "$M_CODE" "cancel: DELETE /membership/change gets 200 (answer: $(mj .code))"
    assert_eq "change_cancelled" "$(mj .code)" "cancel: code change_cancelled"
    assert_eq "learner" "$(mj .role)" "cancel: the node is a learner again"
    assert_eq "false" "$(mem '.membership.joint')" "cancel: the configuration is uniform"
    assert_eq "5" "$(mem_voters)" "cancel: 5 voters"
    assert_eq "learner" "$(mem_role node6:2380)" "cancel: node6 is a learner and still listed"
    assert_eq "1" "$(mem_count node6:2380)" "cancel: node6 is listed once"
    mcancel "$(nurl 3)"
    assert_eq "404" "$M_CODE" "cancel: a second cancel finds nothing (404)"
    wait_caught_up node6:2380 120 || invalid "cancel: node6 is not caught up after the rollback"
    retry_ok 90 mpromote "$(nurl 1)" "$id"
    assert_eq "200" "$M_CODE" "cancel: control, node6 can be promoted after the rollback"
    assert_eq "6" "$(mem_voters)" "cancel: 6 voters after the second promote"
    assert_eq "true" "$(mj '.notices | index("even_voter_count") != null')" "cancel: 6 voters is even, the notice is there"
    return 0
}
# ---- cleanup: everything is removed and nothing is left ----
cleanup_all() {
    log_info "docker compose down -v (cluster and joiners)"
    [ -n "$WR_PID" ] && writer_stop
    [ -n "$WR_DIR" ] && rm -rf "$WR_DIR"
    mcompose down -v --remove-orphans > /dev/null 2>&1
    local n
    for n in 4 5 6; do docker volume rm -f "$BAK_PREFIX-$n" > /dev/null 2>&1; done
    local left
    left=$(docker ps -a --filter "label=com.docker.compose.project=$PROJECT" --format '{{.Names}}' | grep -c .)
    assert_eq "0" "$left" "no container of the project is left"
    left=$(docker volume ls --filter "label=com.docker.compose.project=$PROJECT" --format '{{.Name}}' | grep -c .)
    left=$((left + $(docker volume ls --format '{{.Name}}' | grep -cE "^($CPFX[1-6]-(raft|pgdata)|$BAK_PREFIX-)")))
    assert_eq "0" "$left" "no volume of the project is left"
    left=$(docker network ls --filter "label=com.docker.compose.project=$PROJECT" --format '{{.Name}}' | grep -c .)
    assert_eq "0" "$left" "no network of the project is left"
}

log_section "TEST: member $MEMB_PART ($MEMB_NODES nodes)"
if test_preconditions; then
    case "$MEMB_PART" in
        add)
            if [ "$MEMB_NODES" = 3 ]; then
                test_a1 && test_f5 && test_i4 && test_a4 && test_i3 && test_refusals && test_f9_f1
            else
                test_a2
            fi
            ;;
        promote-main)
            test_p_setup && test_p_main
            test_p_writer_end
            ;;
        promote)
            test_p_setup && test_learner_partition && test_learner_primary && test_p_main && test_p_joint_leader && test_p_joint_cancel
            test_p_writer_end
            ;;
    esac
fi
cleanup_all
print_results
