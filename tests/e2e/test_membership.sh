#!/bin/bash
# tests/e2e/test_membership.sh — adding a node to a running cluster (member add),
# promoting it to a voting member (member promote, member cancel) and removing
# nodes (member remove)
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
# Remove (a fresh 3-node cluster for each part):
#   MEMB_PART=remove-main     node4 is added and promoted (4 voters), node5 joins
#     as a nosync learner, quorum mode, a writer runs. node5 is removed (no wait,
#     the removed id is refused for a new add); it restarts with its old data
#     directory and meets 409 on every RPC (raft_removed, WARN rate limited, no
#     lock, no promotion, the others' Raft leader and the primary unchanged);
#     with a wiped Raft directory it is added again under the same name and
#     address. A voter in V is removed (q relaxed first, 0 acknowledged writes
#     lost); every node restarts and the removed ids are still refused. This is
#     the part to run on PostgreSQL 16 as well.
#   MEMB_PART=remove-refuse   the refusals that a cluster can show reliably
#     (cluster_paused, sync_would_degrade, voter_offline,
#     target_holds_leader_lock), the switchover that lets the lock holder go,
#     and the removal of a stopped voter. The other refusals (switchover_pending,
#     recovery_grant_active, no_primary, voter_not_caught_up, sync_not_settled, cascade_source,
#     target_is_sync_leader, would_leave_no_voters, change_in_progress) are
#     covered by the unit and in-process tests: they need states that a container
#     cluster cannot hold still (a scheduled switchover is not implemented, the
#     rest last for a moment only).
#   MEMB_PART=remove-leader   the Raft leader removes itself: the first call's
#     answer, the time to a new Raft leader and the longest gap between
#     acknowledged writes are measured and printed (RESULT lines); the primary
#     and the timeline stay, no acknowledged write is lost.
#   MEMB_PART=remove-fault    the Raft leader is killed 1, 5 and 9 seconds after
#     a remove was issued; repeating the remove finishes it.
#   MEMB_PART=replace         the procedure of the operations guide ("Replacing
#     nodes online"), step by step through pg-ha-ctl, in quorum mode under a
#     continuous writer. First the read replica recipe: node6 joins as a
#     learner with nosync and nofailover, serves the RO proxy, is never a
#     voter, and is removed again (its volumes are deleted). Then node4, node5
#     and node6 replace node1, node2 and node3: the new node's partner_addrs
#     list every current node, it is added, waited for (Raft and PostgreSQL),
#     promoted, the primary is switched over when the old node holds the lock,
#     and the old node is removed (the Raft leader last). At the end
#     partner_addrs is changed to the current nodes and every node is
#     restarted, one at a time, the primary last. 3 voters, one primary, no
#     acknowledged write lost. MEMB_EXPECT_PG=18 (or 16) checks the major
#     version of the cluster that was started with `make PG_VERSION=...`.
# A removed node's id is in the removed-node record from then on, so a node
# whose data directory is kept cannot be added again; `not_pristine` (a node
# with Raft state and the id asked for) is therefore reached by the in-process
# tests only: the removed-node check comes before the joiner is asked.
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
# Remove (a fresh 3-node cluster for each part):
#   MEMB_PART=remove-main ./tests/e2e/run_tests.sh --no-build --no-setup membership
# Replace all three nodes (make PG_VERSION=16 up and MEMB_EXPECT_PG=16 for PG 16):
#   MEMB_EXPECT_PG=18 MEMB_PART=replace ./tests/e2e/run_tests.sh --no-build --no-setup membership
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
    promote | promote-main | remove-main | remove-refuse | remove-leader | remove-fault | replace)
        [ "$MEMB_NODES" = 3 ] || { echo "MEMB_PART=$MEMB_PART needs MEMB_NODES=3"; exit 2; } ;;
    *) echo "MEMB_PART must be add, promote, promote-main, remove-main, remove-refuse, remove-leader, remove-fault or replace"; exit 2 ;;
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
nrw() { echo $((6430 + 2 * $1)); }                         # RW proxy port of node <n>
ncode() { curl "${CURL_OPTS[@]}" -m 3 -o /dev/null -w '%{http_code}' "$(nurl "$1")/$2" 2>/dev/null || echo 000; }
running() { [ "$(docker inspect -f '{{.State.Running}}' "$(cname "$1")" 2>/dev/null)" = true ]; }
nlogs() { docker logs "$(cname "$1")" 2>&1 | sed "$STRIP_ANSI"; }
nlog_count() { nlogs "$1" | grep -cF -- "$2"; }
# The WARN lines of a removed node about its own refused requests (Raft RPCs
# and forwarded writes); other lines that quote the refusal (an HA loop error
# that carries it) are not counted.
REFUSED_RE='rejected by the peer \(409\): node removed|Forwarded write rejected by the Raft leader at .* \(409\): node removed'
nlog_refused() { nlogs "$1" | grep -E 'WARN' | grep -cE -- "$REFUSED_RE"; }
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
    PARTNERS=${JOIN_PARTNERS:-$(partners_upto "$2")} mcompose up -d --no-build "join$1" > /dev/null 2>&1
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
                        echo "$i $(perl -MTime::HiRes=time -e 'printf "%.3f", time')" >> "$WR_DIR/acked"; done_one=yes; break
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
    acked=$(cut -d' ' -f1 "$WR_DIR/acked" | sort)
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

# <label> <removed nodes...>: 10 RO and 10 RW connections through the proxy of
# every other running node must all succeed. A proxy that keeps a removed node
# in its rotation closes about one connection in three.
proxy_conns_ok() {
    local label="$1" n k bad=0 total=0
    shift
    for n in $(seq 1 "$MEMB_NODES"); do
        case " $* " in *" $n "*) continue ;; esac
        running "$n" || continue
        for k in $(seq 1 10); do
            total=$((total + 2))
            [ "$(pgq "$(nro "$n")" 'select 1')" = 1 ] || { bad=$((bad + 1)); log_info "$label: RO connection $k through node$n failed"; }
            [ "$(pgq "$(nrw "$n")" 'select 1')" = 1 ] || { bad=$((bad + 1)); log_info "$label: RW connection $k through node$n failed"; }
        done
    done
    assert_eq "0" "$bad" "$label: all $total RO and RW connections through the remaining nodes' proxies succeed"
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
    log_info "$t: node$n runs pg-ha $(docker exec "$(cname "$n")" sha256sum /usr/local/bin/pg-ha 2>/dev/null | cut -c1-64)"
    wait_waiting "$n" 150 || { invalid "$t: node$n never logged that it waits to be added"; return 1; }
    id=$(node_id_of "$n")
    assert_eq "16" "${#id}" "$t: node_id read from node$n's startup log has 16 hex digits ($id)"
    assert_ne "$(printf '%016x' "$n")" "$id" "$t: node_id is random, not derived from the position"
    # node1 by default; once it may be gone (rolling replacement), any member.
    if [ -n "${JOIN_PARTNERS:-}" ]; then url=$(nurl "$(live_member)"); else url=$(nurl 1); fi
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
# ---- DELETE /member/<id>?name=<name> (member remove) ----
mremove() { mreq DELETE "$1" "/member/$2?name=$3"; }   # <url> <node_id> <name>
# A node that answers as a cluster member (it has a Raft role and was not
# removed), other than the ones in $EXCLUDE.
live_member() {
    local n
    for n in $(seq 1 6); do
        case " ${EXCLUDE:-} " in *" $n "*) continue ;; esac
        running "$n" || continue
        [ "$(ncode "$n" node)" = 200 ] || continue
        [ "$(curl "${CURL_OPTS[@]}" -m 3 "$(nurl "$n")/node" 2>/dev/null | jq -r '(.raft_role // "") != "" and .raft_removed == false')" = true ] && { echo "$n"; return 0; }
    done
    return 1
}
# Repeat a remove until it is answered 200, for at most <timeout> seconds,
# through a different member each time. 202 (waiting for the synchronous
# state), no answer, 503 and the 409 refusals of a cluster that is settling
# are repeated. Sets M_CODE and M_BODY of the last answer, SAW_202 (how many
# 202 answers came first) and LAST_202_PHASE (the phase the last one showed).
retry_remove() { # <timeout> <node_id> <name>
    local deadline=$((SECONDS + $1)) n
    SAW_202=0; LAST_202_PHASE=""
    while true; do
        if n=$(live_member); then
            mremove "$(nurl "$n")" "$2" "$3"
            [ "$M_CODE" = 200 ] && return 0
            if [ "$M_CODE" = 202 ]; then
                SAW_202=$((SAW_202 + 1)); LAST_202_PHASE=$(mj .change.phase)
            fi
            case "$M_CODE:$(mj .details.reason)" in
                202: | 000: | 503:* | 409:change_in_progress | 409:sync_not_settled | 409:voter_not_caught_up | 409:no_primary) ;;
                # /sync names the old primary until the new one rewrites it
                409:target_is_sync_leader) [ -n "${RETRY_SYNC_LEADER:-}" ] || return 1 ;;
                *) return 1 ;;
            esac
            [ "$M_CODE" = 409 ] && log_info "remove: refused for now ($(mj .details.reason)), repeating"
        fi
        [ $SECONDS -ge $deadline ] && return 1
        sleep 3
    done
}
# How long to watch for something that must NOT happen: two lock ttls (a
# longer window adds nothing: every timer in play is shorter than the ttl).
obs_window() {
    local t
    t=$(ttl_now 2>/dev/null)
    case "$t" in '' | *[!0-9]*) t=15 ;; esac
    echo $((2 * t))
}
now_s() { perl -MTime::HiRes=time -e 'printf "%.3f", time'; }
secs() { awk -v a="$1" -v b="$2" 'BEGIN { printf "%.1f", b - a }'; }
# The longest time between two acknowledged ids that touches [<from>, <to>].
writer_max_gap() { # <from> <to>
    awk -v f="$1" -v t="$2" 'NR > 1 && $2 >= f && prev <= t { g = $2 - prev; if (g > m) m = g } { prev = $2 } END { printf "%.1f", m + 0 }' "$WR_DIR/acked"
}
# One primary and every other node of the list a replica.
nodes_ready() { # <node numbers...>
    local n primaries=0 replicas=0 total=0
    for n in "$@"; do
        running "$n" || return 1
        total=$((total + 1))
        [ "$(ncode "$n" primary)" = 200 ] && primaries=$((primaries + 1))
        [ "$(ncode "$n" replica)" = 200 ] && replicas=$((replicas + 1))
    done
    [ "$primaries" = 1 ] && [ "$replicas" = $((total - 1)) ]
}
wait_nodes_ready() { # <timeout> <node numbers...>
    local t="$1" start=$SECONDS
    shift
    while ! nodes_ready "$@"; do
        [ $((SECONDS - start)) -ge "$t" ] && return 1
        sleep 2
    done
}
# Quorum mode in force with at least <n> names in V and q relaxed.
wait_settled() { # <timeout> <n>
    local deadline=$((SECONDS + $1)) p
    while [ $SECONDS -lt $deadline ]; do
        if p=$(find_primary); then
            [ "$(curl "${CURL_OPTS[@]}" -m 5 "$(nurl "$p")/cluster" 2>/dev/null | jq -r --argjson want "$2" 'if (.sync.kind == "quorum" and .sync.settled == true and ((.sync.voters | length) >= $want)) then "yes" else "no" end' 2>/dev/null)" = yes ] && return 0
        fi
        sleep 2
    done
    return 1
}
wait_voters() { # <n> <timeout>
    local deadline=$((SECONDS + $2))
    while [ $SECONDS -lt $deadline ]; do
        [ "$(mem_voters)" = "$1" ] && return 0
        sleep 2
    done
    return 1
}
sync_voters() { local p; p=$(find_primary) && curl "${CURL_OPTS[@]}" -m 5 "$(nurl "$p")/cluster" 2>/dev/null | jq -c '.sync.voters // []'; }
set_cfg() { # <json patch>: prints the HTTP status
    local p
    p=$(find_primary) || return 1
    curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 10 -o /dev/null -w '%{http_code}' -X PATCH -H 'Content-Type: application/json' -d "$1" "$(nurl "$p")/config" 2>/dev/null
}
ttl_now() { local p; p=$(find_primary) && curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 5 "$(nurl "$p")/config" 2>/dev/null | jq -r '.ttl // 30'; }
ctl_exec() { # <node> <args...>: pg-ha-ctl inside the container of <node>
    local n="$1"
    shift
    docker exec "$(cname "$n")" pg-ha-ctl -e "$SCHEME://127.0.0.1:8008" --username admin --password secret "$@" 2>&1
}
# A node's Raft directory is wiped, its PGDATA kept; it comes back as a new
# node that waits to be added. Sets NEW_ID.
wipe_raft_dir() { # <n>
    local n="$1" old_waits deadline waiting=no
    old_waits=$(nlog_count "$n" "$WAIT_TEXT")
    docker stop -t 20 "$(cname "$n")" > /dev/null
    docker volume create "$BAK_PREFIX-wipe" > /dev/null
    vol_sh "$(raft_vol "$n")" "$BAK_PREFIX-wipe" 'rm -rf /raft/* /raft/.[!.]*' || return 1
    docker start "$(cname "$n")" > /dev/null
    deadline=$((SECONDS + 150))
    while [ $SECONDS -lt $deadline ]; do
        [ "$(nlog_count "$n" "$WAIT_TEXT")" -gt "$old_waits" ] && { waiting=yes; break; }
        sleep 2
    done
    [ "$waiting" = yes ] || return 1
    NEW_ID=$(node_id_of "$n")
}
# A voter in V that is neither the primary nor the Raft leader.
pick_voter_target() { # <candidates...>
    local n p l v
    p=$(find_primary) || return 1
    l=$(raft_leader_node) || l=0
    v=$(sync_voters)
    for n in "$@"; do
        [ "$n" != "$p" ] && [ "$n" != "$l" ] && running "$n" || continue
        case "$v" in *"\"node$n\""*) echo "$n"; return 0 ;; esac
    done
    return 1
}
# A graceful switchover from <old> to <new>, then <old> is a replica again.
switchover_gen() { # <new> <old>
    local deadline=$((SECONDS + 150))
    curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 20 -o /dev/null -X POST -H 'Content-Type: application/json' \
        -d "{\"leader\":\"node$2\",\"candidate\":\"node$1\"}" "$(nurl "$2")/switchover" 2>/dev/null
    wait_primary_is "$1" 120 || return 1
    while [ $SECONDS -lt $deadline ]; do
        [ "$(ncode "$2" replica)" = 200 ] && return 0
        sleep 3
    done
    return 1
}
# <n>: join node <n>, wait until it is caught up and promote it.
join_and_promote() { # <n> <members listed as partners>
    local id
    join_node "$1" "$2" 1 plain || return 1
    id=$(node_id_of "$1")
    wait_caught_up "node$1:2380" 120 || { invalid "node$1 never caught up"; return 1; }
    retry_ok 90 mpromote "$(nurl "$(live_member)")" "$id"
    assert_eq "200" "$M_CODE" "node$1 promoted"
}

# ---- remove-main: a learner, a voter in V, a removed node that comes back ----
test_r_setup() {
    log_info "remove: PostgreSQL $(pgq "$(npg "$(find_primary)")" 'select version()')"
    join_and_promote 4 3 || return 1
    ID4=$(node_id_of 4)
    assert_eq "4" "$(mem_voters)" "remove setup: 4 voters"
    PG_HA_TAG_NOSYNC=true join_node 5 4 1 plain || return 1
    ID5=$(node_id_of 5)
    if ro_rotation_has 5 120; then pass "remove setup: control, the RO proxy rotation reaches node5 before it is removed"; else fail "remove setup: the RO proxy rotation never reached node5"; fi
    set_sync_mode quorum || { invalid "remove setup: could not set quorum mode"; return 1; }
    wait_settled 150 3 || { invalid "remove setup: quorum did not settle with 3 names in V"; return 1; }
    assert_eq "false" "$(sync_voters | jq 'index("node5") != null')" "remove setup: the nosync learner node5 is not in V"
    writer_start
    sleep 5
    return 0
}
test_r_learner() {
    local p l n c5before warn_n deadline locks_before promos_before after peak=0
    local before_n=()
    log_info "remove learner: node5 (a learner outside V) is removed"
    retry_remove 90 "$ID5" node5
    assert_eq "200" "$M_CODE" "remove learner: HTTP 200"
    assert_eq "member_removed" "$(mj .code)" "remove learner: code member_removed"
    assert_eq "learner" "$(mj .role)" "remove learner: the node was a learner"
    assert_eq "0" "$SAW_202" "remove learner: no wait for a node outside V (no 202)"
    assert_eq "0" "$(mem_count node5:2380)" "remove learner: node5 is out of the membership"
    assert_eq "4" "$(mem_voters)" "remove learner: still 4 voters"
    madd_settled "$(nurl 1)" node5 node5:2380 "$ID5"
    assert_eq "409" "$M_CODE" "remove learner: adding the removed id again gets 409"
    assert_eq "member_conflict" "$(mj .code)" "remove learner: code member_conflict"
    assert_eq "node_id_removed" "$(mj .details.reason)" "remove learner: details.reason is node_id_removed (the removed-node record is in force)"
    deadline=$((SECONDS + 60))
    while [ "$(cluster_view | jq '[.members[] | select(.name == "node5")] | length')" != 0 ] && [ $SECONDS -lt $deadline ]; do sleep 2; done
    assert_eq "0" "$(cluster_view | jq '[.members[] | select(.name == "node5")] | length')" "remove learner: the member record of node5 is gone"
    sleep "$(obs_window)"
    if ro_rotation_has 5 6; then fail "remove learner: the RO proxy still sends reads to node5"; else pass "remove learner: the RO proxy rotation no longer reaches node5"; fi
    proxy_conns_ok "remove learner" 5

    log_info "removed learner restarts: node5 comes back with its old data directory"
    local locks_before promos_before
    p=$(find_primary); l=$(raft_leader_node) || l=0
    locks_before=$(nlog_count 5 "Acquired leader lock")
    promos_before=$(nlog_count 5 "Promoting PostgreSQL from standby to primary")
    docker restart -t 20 "$(cname 5)" > /dev/null
    sleep "$(obs_window)"
    # A removed learner sends no Raft RPC (learners do not campaign, and the
    # leader no longer replicates to it), so nothing refuses it: it sees no
    # Raft leader, like a learner cut off from the cluster.
    log_info "removed learner: /node raft_removed=$(curl "${CURL_OPTS[@]}" -m 3 "$(nurl 5)/node" 2>/dev/null | jq -r '.raft_removed'), raft_role=$(curl "${CURL_OPTS[@]}" -m 3 "$(nurl 5)/node" 2>/dev/null | jq -r '.raft_role'), pg_is_in_recovery='$(pg_exec 5 'select pg_is_in_recovery()')'"
    assert_eq "$p" "$(find_primary)" "removed learner: the primary did not change"
    assert_eq "$l" "$(raft_leader_node || echo 0)" "removed learner: the Raft leader did not change"
    assert_eq "0" "$(mem_count node5:2380)" "removed learner: node5 is not back in the membership"
    assert_ne "200" "$(ncode 5 primary)" "removed learner: node5 is not a primary"
    assert_ne "f" "$(pg_exec 5 'select pg_is_in_recovery()')" "removed learner: its PostgreSQL is not writable"
    assert_eq "0" "$(($(nlog_count 5 "Acquired leader lock") - locks_before))" "removed learner: node5 never got the leader lock"
    assert_eq "0" "$(($(nlog_count 5 "Promoting PostgreSQL from standby to primary") - promos_before))" "removed learner: node5 never promoted"

    log_info "wiped dir after remove: node5 gets a new id and is added under the same name and address"
    wipe_raft_dir 5 || { invalid "wiped dir after remove: node5 never waited to be added"; return 1; }
    assert_ne "$ID5" "$NEW_ID" "wiped dir after remove: node5 has a new node_id"
    retry_ok 90 madd "$(nurl 1)" node5 node5:2380 "$NEW_ID"
    assert_eq "200" "$M_CODE" "wiped dir after remove: add under the same name and address gets 200 ($(mj .code))"
    assert_eq "member_added" "$(mj .code)" "wiped dir after remove: code member_added"
    OLD_ID5="$ID5"; ID5="$NEW_ID"
    assert_eq "learner" "$(mem_role node5:2380)" "wiped dir after remove: node5 is a learner again"
    if wait_cloned 5 300; then pass "wiped dir after remove: node5 streams again"; else fail "wiped dir after remove: node5 does not stream"; fi
    return 0
}
test_r_voter() {
    local t id name before t0
    log_info "remove voter: a voter in V (not the primary, not the Raft leader) is removed under load"
    t=$(pick_voter_target 4 3 2 1) || { invalid "remove voter: no voter that is in V and neither primary nor Raft leader"; return 1; }
    id=$(node_id_of "$t"); name="node$t"
    assert_eq "true" "$(sync_voters | jq "index(\"$name\") != null")" "remove voter: control, node$t is in V before the remove"
    before=$(writer_acked)
    t0=$(now_s)
    retry_remove 180 "$id" "$name"
    assert_eq "200" "$M_CODE" "remove voter: finally HTTP 200"
    assert_eq "member_removed" "$(mj .code)" "remove voter: code member_removed"
    assert_eq "voter" "$(mj .role)" "remove voter: the node was a voter"
    log_info "remove voter: $SAW_202 answers 202 before the 200 (the last showed phase '${LAST_202_PHASE:-none}')"
    [ "$SAW_202" = 0 ] || assert_eq "draining" "$LAST_202_PHASE" "remove voter: a 202 reports the phase draining"
    assert_eq "3" "$(mem_voters)" "remove voter: 3 voters"
    assert_eq "0" "$(mem_count "node$t:2380")" "remove voter: node$t is out of the membership"
    assert_eq "false" "$(sync_voters | jq "index(\"$name\") != null")" "remove voter: node$t is not in V (the executor took it out before the Raft change)"
    if wait_settled 120 2; then pass "remove voter: quorum settled with the remaining voters (q relaxed)"; else fail "remove voter: quorum did not settle"; fi
    madd_settled "$(nurl "$(live_member)")" "$name" "node$t:2380" "$id"
    assert_eq "node_id_removed" "$(mj .details.reason)" "remove voter: the removed id cannot be added again"
    mremove "$(nurl "$(live_member)")" "$id" "$name"
    assert_eq "200" "$M_CODE" "remove voter: a repeat gets 200"
    assert_eq "already_removed" "$(mj .code)" "remove voter: a repeat answers already_removed"
    if [ "$(writer_acked)" -gt "$before" ]; then pass "remove voter: the writer kept acknowledging ($(writer_acked) ids)"; else fail "remove voter: the writer stopped"; fi
    sleep "$(obs_window)"
    proxy_conns_ok "remove voter" "$t"
    REMOVED_VOTER="$t"
    log_info "RESULT remove-voter: $SAW_202 waits, longest gap between acknowledged writes $(writer_max_gap "$t0" "$(now_s)") s"
    return 0
}
# The removed voter restarts with its old data directory after the removal
# was finished: it campaigns with its old id and every RPC gets 409.
test_r_removed_voter_restart() {
    local t="$REMOVED_VOTER" p l n deadline warn_n before_n=() after peak=0 locks_before promos_before terms0 terms1
    [ -n "$t" ] || { invalid "removed voter: no removed voter from the previous step"; return 1; }
    log_info "removed voter restarts: node$t comes back with its old data directory"
    p=$(find_primary); l=$(raft_leader_node) || l=0
    for n in 1 2 3 4 5; do [ "$n" != "$t" ] && running "$n" && before_n[$n]=$(nlog_count "$n" "node removed"); done
    warn_n=$(nlog_refused "$t")
    locks_before=$(nlog_count "$t" "Acquired leader lock")
    promos_before=$(nlog_count "$t" "Promoting PostgreSQL from standby to primary")
    terms0=$(curl "${CURL_OPTS[@]}" -s -m 5 "$(nurl "$p")/metrics" 2>/dev/null | grep -E '^pg_ha_raft_term ' | awk '{print $2}')
    docker restart -t 20 "$(cname "$t")" > /dev/null
    deadline=$((SECONDS + 150))
    while [ "$(curl "${CURL_OPTS[@]}" -m 3 "$(nurl "$t")/node" 2>/dev/null | jq -r '.raft_removed')" != true ] && [ $SECONDS -lt $deadline ]; do sleep 3; done
    assert_eq "true" "$(curl "${CURL_OPTS[@]}" -m 3 "$(nurl "$t")/node" 2>/dev/null | jq -r '.raft_removed')" "removed voter: /node of node$t reports raft_removed (its RPCs get 409)"
    OBS=$(obs_window)
    sleep "$OBS"
    assert_eq "true" "$(curl "${CURL_OPTS[@]}" -m 3 "$(nurl "$t")/node" 2>/dev/null | jq -r '.raft_removed')" "removed voter: raft_removed is still true after $OBS s (two lock ttls)"
    assert_eq "$p" "$(find_primary)" "removed voter: the primary did not change"
    assert_eq "$l" "$(raft_leader_node || echo 0)" "removed voter: the Raft leader did not change (its campaigns are refused before they count)"
    terms1=$(curl "${CURL_OPTS[@]}" -s -m 5 "$(nurl "$p")/metrics" 2>/dev/null | grep -E '^pg_ha_raft_term ' | awk '{print $2}')
    [ -n "$terms0" ] && assert_eq "$terms0" "$terms1" "removed voter: the Raft term on the primary is unchanged"
    assert_eq "0" "$(mem_count "node$t:2380")" "removed voter: node$t is not back in the membership"
    assert_ne "200" "$(ncode "$t" primary)" "removed voter: node$t is not a primary"
    assert_ne "f" "$(pg_exec "$t" 'select pg_is_in_recovery()')" "removed voter: its PostgreSQL is not writable"
    log_info "removed voter: pg_is_in_recovery='$(pg_exec "$t" 'select pg_is_in_recovery()')'"
    assert_eq "0" "$(($(nlog_count "$t" "Acquired leader lock") - locks_before))" "removed voter: node$t never got the leader lock"
    assert_eq "0" "$(($(nlog_count "$t" "Promoting PostgreSQL from standby to primary") - promos_before))" "removed voter: node$t never promoted"
    warn_n=$(($(nlog_refused "$t") - warn_n))
    if [ "$warn_n" -ge 1 ] && [ "$warn_n" -le 40 ]; then
        pass "removed voter: node$t logs the refusal $warn_n times in about 2.5 minutes (one per target and 30 s at most)"
    else
        fail "removed voter: node$t's refusal count is $warn_n, expected 1 to 40"
    fi
    for n in 1 2 3 4 5; do
        [ "$n" != "$t" ] && running "$n" && [ -n "${before_n[$n]:-}" ] || continue
        after=$(($(nlog_count "$n" "node removed") - ${before_n[$n]}))
        [ "$after" -gt "$peak" ] && peak=$after
        [ "$after" -le 8 ] || fail "removed voter: node$n logged $after refusals of node$t in about 2.5 minutes (limit: one per 30 s)"
    done
    if [ "$peak" -ge 1 ]; then pass "removed voter: the others log the refusal, at most once per 30 s each (most: $peak)"; else fail "removed voter: no node logged a refusal of node$t"; fi
    out=$(ctl_exec "$t" member remove "$(node_id_of "$t")" --name "node$t"); rc=$?
    case "$out" in *node_removed*) pass "removed voter: a command sent to it answers node_removed" ;; *) fail "removed voter: a command sent to it did not answer node_removed ($out)" ;; esac
    # control: a node nobody removed restarts and keeps working
    n=$(quiet_replica) || n=""
    if [ -n "$n" ] && [ "$n" != "$t" ]; then
        docker restart -t 20 "$(cname "$n")" > /dev/null
        sleep 20
        if wait_ready 240; then pass "removed voter: control, restarting node$n (not removed) leaves the cluster ready"; else fail "removed voter: the cluster is not ready after node$n restarted"; fi
        assert_eq "false" "$(curl "${CURL_OPTS[@]}" -m 3 "$(nurl "$n")/node" 2>/dev/null | jq -r '.raft_removed')" "removed voter: control, node$n does not report raft_removed"
    fi
    docker stop -t 20 "$(cname "$t")" > /dev/null
    return 0
}
test_r_restart_all() {
    local n
    log_info "full restart: every node restarts with removed nodes in the cluster's history"
    writer_stop
    writer_verify "remove"
    local live=()
    for n in 1 2 3 4 5; do [ "$n" != "${REMOVED_VOTER:-0}" ] && live+=("$n"); done
    for n in "${live[@]}"; do docker stop -t 30 "$(cname "$n")" > /dev/null; done
    for n in "${live[@]}"; do docker start "$(cname "$n")" > /dev/null; done
    wait_nodes_ready 400 "${live[@]}" || { invalid "full restart: the cluster is not ready"; return 1; }
    madd_settled "$(nurl "$(live_member)")" node5 node5:2380 "$OLD_ID5"
    assert_eq "node_id_removed" "$(mj .details.reason)" "full restart: the removed id is still refused (the removed-node record survived)"
    assert_eq "3" "$(mem_voters)" "full restart: 3 voters"
    assert_eq "learner" "$(mem_role node5:2380)" "full restart: node5 (new id) is still a learner"
    return 0
}
test_r_main() { test_r_setup && test_r_learner && test_r_voter && test_r_removed_voter_restart && test_r_restart_all; }

# ---- remove-refuse: refusals, the lock holder, an offline voter ----
member_listed() { [ "$(mem_count "node$1:2380")" != 0 ]; }
# madd, repeated while the health gates refuse for a passing reason (the add
# checks them before the conflicts).
madd_settled() { # <url> <name> <addr> <node_id>
    local deadline=$((SECONDS + 60))
    while :; do
        madd "$@"
        case "$M_CODE:$(mj .details.reason)" in
            409:sync_not_settled | 409:voter_not_caught_up | 409:change_in_progress | 503:*) [ $SECONDS -lt $deadline ] || return 0 ;;
            *) return 0 ;;
        esac
        sleep 3
    done
}
test_r_refuse_setup() {
    log_info "remove refusals: PostgreSQL $(pgq "$(npg "$(find_primary)")" 'select version()')"
    join_and_promote 4 3 || return 1
    assert_eq "4" "$(mem_voters)" "remove refusals: 4 voters"
    set_sync_mode quorum || { invalid "remove refusals: could not set quorum mode"; return 1; }
    wait_settled 150 3 || { invalid "remove refusals: quorum did not settle"; return 1; }
    writer_start
    sleep 3
}
# <label> <reason> <target node> [timeout]: the remove is refused with <reason>, nothing changed.
expect_remove_refused() {
    local label="$1" reason="$2" t="$3" id name deadline=$((SECONDS + ${4:-60})) via
    id=$(node_id_of "$t"); name="node$t"
    while true; do
        via=$(live_member) && mremove "$(nurl "$via")" "$id" "$name"
        [ "$M_CODE" = 409 ] && [ "$(mj .details.reason)" = "$reason" ] && break
        [ $SECONDS -ge $deadline ] && { invalid "$label: the refusal '$reason' never showed (last: $M_CODE $(mj .code) $(mj .details.reason))"; return 1; }
        sleep 1
    done
    assert_eq "member_change_refused" "$(mj .code)" "$label: code member_change_refused"
    assert_eq "$reason" "$(mj .details.reason)" "$label: details.reason is $reason"
    assert_eq "1" "$(mem_count "node$t:2380")" "$label: node$t is still listed"
    assert_eq "null" "$(mem '.membership.change')" "$label: no change was started"
}
test_r_refuse() {
    local p t r n id
    p=$(find_primary)
    t=$(quiet_replica) || t=4
    [ "$t" != "$p" ] || t=4
    log_info "remove refusals: target node$t, primary node$p"

    assert_eq "200" "$(set_cfg '{"pause": true}')" "refusal cluster_paused: pause set"
    expect_remove_refused "refusal cluster_paused" cluster_paused "$t"
    set_cfg '{"pause": null}' > /dev/null

    # three synchronous standbys wanted: without the target only two could be
    assert_eq "200" "$(set_cfg '{"synchronous_node_count": 3}')" "refusal sync_would_degrade: synchronous_node_count 3"
    wait_settled 120 3 || log_info "refusal sync_would_degrade: quorum did not settle with n=3 (the gate does not need it)"
    expect_remove_refused "refusal sync_would_degrade" sync_would_degrade "$t" 90
    assert_eq "200" "$(set_cfg '{"synchronous_node_count": 1}')" "refusal sync_would_degrade: synchronous_node_count back to 1"
    log_info "refusals: /config now $(curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 5 "$(nurl "$(find_primary)")/config" 2>/dev/null | jq -c '{synchronous_mode, synchronous_node_count}')"
    wait_settled 120 3 || { invalid "refusals: quorum did not settle again"; return 1; }

    # another voter is stopped until its member record expires
    r=""
    for n in 2 3 4 1; do [ "$n" != "$t" ] && [ "$n" != "$p" ] && { r=$n; break; }; done
    log_info "refusal voter_offline: stopping node$r"
    docker stop -t 20 "$(cname "$r")" > /dev/null
    expect_remove_refused "refusal voter_offline" voter_offline "$t" 150
    docker start "$(cname "$r")" > /dev/null
    wait_nodes_ready 300 1 2 3 4 || { invalid "refusals: the cluster is not ready after node$r returned"; return 1; }
    wait_settled 120 3 || { invalid "refusals: quorum did not settle after node$r returned"; return 1; }

    # sync_not_settled is not probed here: the window after quorum mode is
    # switched on lasts about a second, and a probe that misses it is a real
    # remove. The in-process tests cover it.

    # the lock holder is refused; after a switchover the same node goes
    p=$(find_primary)
    expect_remove_refused "refusal target_holds_leader_lock" target_holds_leader_lock "$p"
    id=$(node_id_of "$p")
    r=""
    for n in 1 2 3 4; do [ "$n" != "$p" ] && running "$n" && { r=$n; break; }; done
    switchover_gen "$r" "$p" || { invalid "refusal target_holds_leader_lock: the switchover to node$r failed"; return 1; }
    assert_eq "$r" "$(find_primary)" "refusal target_holds_leader_lock: node$r holds the lock now"
    wait_settled 150 3 || { invalid "refusals: quorum did not settle after the switchover"; return 1; }
    RETRY_SYNC_LEADER=1 retry_remove 240 "$id" "node$p"
    [ "$M_CODE" = 200 ] || log_info "remove after the switchover: last answer $M_BODY"
    assert_eq "200" "$M_CODE" "remove after the switchover: the old lock holder node$p is removed (HTTP $M_CODE, $(mj .code), reason $(mj .details.reason))"
    wait_voters 3 90 && pass "remove after the switchover: 3 voters" || fail "remove after the switchover: $(mem_voters) voters"
    return 0
}
test_r_offline() {
    local t id p l n
    p=$(find_primary); l=$(raft_leader_node) || l=0
    t=""
    for n in 4 3 2 1; do running "$n" && member_listed "$n" && [ "$n" != "$p" ] && [ "$n" != "$l" ] && { t=$n; break; }; done
    [ -n "$t" ] || { invalid "offline voter: no voter that is neither primary nor Raft leader"; return 1; }
    id=$(node_id_of "$t")
    log_info "offline voter: node$t is stopped, then removed"
    docker stop -t 20 "$(cname "$t")" > /dev/null
    sleep 45
    retry_remove 240 "$id" "node$t"
    assert_eq "200" "$M_CODE" "offline voter: the removal of the stopped node$t gets 200 ($(mj .code), reason $(mj .details.reason))"
    wait_voters 2 90 && pass "offline voter: 2 voters remain" || fail "offline voter: $(mem_voters) voters"
    assert_eq "0" "$(mem_count "node$t:2380")" "offline voter: node$t is out of the membership"
    if wait_settled 150 1; then pass "offline voter: quorum settled with the remaining voter"; else fail "offline voter: quorum did not settle"; fi
    sleep 10
    writer_stop
    writer_verify "remove refusals"
}
test_r_refuse_all() { test_r_refuse_setup && test_r_refuse && test_r_offline; }

# ---- remove-leader: the Raft leader removes itself ----
test_r_leader() {
    local p l n id name t0 t1 t2 first ttl tl0 tl1 gap deadline newl out rc
    log_info "remove leader: PostgreSQL $(pgq "$(npg "$(find_primary)")" 'select version()')"
    join_and_promote 4 3 || return 1
    assert_eq "4" "$(mem_voters)" "remove leader: 4 voters"
    set_sync_mode quorum || { invalid "remove leader: could not set quorum mode"; return 1; }
    wait_settled 150 3 || { invalid "remove leader: quorum did not settle"; return 1; }
    p=$(find_primary); l=$(raft_leader_node) || { invalid "remove leader: no Raft leader"; return 1; }
    if [ "$l" = "$p" ]; then
        n=""
        for r in 1 2 3 4; do [ "$r" != "$p" ] && n=$r && break; done
        switchover_gen "$n" "$p" || { invalid "remove leader: could not move the PG primary off the Raft leader"; return 1; }
        wait_settled 150 3 || { invalid "remove leader: quorum did not settle after the switchover"; return 1; }
        p=$(find_primary); l=$(raft_leader_node) || { invalid "remove leader: no Raft leader"; return 1; }
    fi
    [ "$l" != "$p" ] || { invalid "remove leader: the Raft leader is the PG primary"; return 1; }
    writer_start
    sleep 5
    id=$(node_id_of "$l"); name="node$l"; ttl=$(ttl_now)
    tl0=$(curl "${CURL_OPTS[@]}" -m 3 "$(nurl "$p")/node" | jq -r '.timeline')
    log_info "remove leader: node$l (the Raft leader, id $id) removes itself; the PG primary is node$p, lock ttl $ttl s"
    t0=$(now_s)
    mremove "$(nurl "$l")" "$id" "$name"
    t1=$(now_s)
    first="$M_CODE $(mj .code)"
    log_info "remove leader: the first call answered after $(secs "$t0" "$t1") s: $first"
    case "$M_CODE" in
        202) assert_eq "removal_finishing" "$(mj .code)" "remove leader: the first answer is 202 removal_finishing (not finished)"
             assert_eq "finishing" "$(mj .change.phase)" "remove leader: the answer shows the phase finishing" ;;
        200) fail "remove leader: the first call reported the removal as finished (200 $(mj .code)) before the new leader recorded it" ;;
        *) log_info "remove leader: the first call got no usable answer ($first); the repeat decides" ;;
    esac
    deadline=$((SECONDS + 90)); newl=""
    while [ $SECONDS -lt $deadline ]; do
        newl=$(raft_leader_node) && [ -n "$newl" ] && [ "$newl" != "$l" ] && break
        newl=""; sleep 1
    done
    [ -n "$newl" ] || { invalid "remove leader: no new Raft leader in 90 s"; return 1; }
    t2=$(now_s)
    log_info "remove leader: new Raft leader node$newl after $(secs "$t0" "$t2") s"
    # the repeat, through the CLI against another node: already_removed
    n=$(EXCLUDE="$l" live_member) || { invalid "remove leader: no node to repeat the remove on"; return 1; }
    out=$(ctl_exec "$l" member remove "$id" --name "$name"); rc=$?
    assert_eq "1" "$rc" "remove leader: pg-ha-ctl against the removed leader itself exits 1"
    case "$out" in *node_removed*) pass "remove leader: the removed leader answers node_removed" ;; *) fail "remove leader: the removed leader did not answer node_removed ($out)" ;; esac
    out=$(ctl_exec "$n" member remove "$id" --name "$name" --wait); rc=$?
    assert_eq "0" "$rc" "remove leader: pg-ha-ctl member remove --wait through node$n exits 0 ($out)"
    case "$out" in *"not a member of the cluster any more"*) pass "remove leader: the repeat reports the removal as finished" ;; *) fail "remove leader: the repeat did not report the removal as finished ($out)" ;; esac
    mremove "$(nurl "$n")" "$id" "$name"
    assert_eq "already_removed" "$(mj .code)" "remove leader: a repeat over REST answers already_removed"
    wait_voters 3 60 && pass "remove leader: 3 voters" || fail "remove leader: $(mem_voters) voters"
    assert_eq "0" "$(mem_count "node$l:2380")" "remove leader: node$l is out of the membership"
    madd_settled "$(nurl "$n")" "$name" "node$l:2380" "$id"
    assert_eq "node_id_removed" "$(mj .details.reason)" "remove leader: the old leader's id is in the removed-node record"
    assert_eq "null" "$(EXCLUDE="$l" mem '.membership.change')" "remove leader: the marker is gone (membership.change is null)"
    log_info "remove leader: node$l restarts with its old data directory after the removal was finished"
    local refused_before=0 refused_after=0 k newl2 locks0
    for k in 1 2 3 4; do [ "$k" != "$l" ] && refused_before=$((refused_before + $(nlog_count "$k" "node removed"))); done
    locks0=$(nlog_count "$l" "Acquired leader lock")
    newl2=$(raft_leader_node)
    docker restart -t 20 "$(cname "$l")" > /dev/null
    deadline=$((SECONDS + 150))
    while [ "$(curl "${CURL_OPTS[@]}" -m 3 "$(nurl "$l")/node" 2>/dev/null | jq -r '.raft_removed')" != true ] && [ $SECONDS -lt $deadline ]; do sleep 3; done
    sleep "$(obs_window)"
    for k in 1 2 3 4; do [ "$k" != "$l" ] && refused_after=$((refused_after + $(nlog_count "$k" "node removed"))); done
    # It applied the membership without itself before it stepped down, so it
    # neither campaigns nor is replicated to: it sends no Raft RPC that could
    # be refused. It knows it was removed from its own membership.
    assert_eq "true" "$(curl "${CURL_OPTS[@]}" -m 3 "$(nurl "$l")/node" 2>/dev/null | jq -r '.raft_removed')" "remove leader: the restarted former leader reports raft_removed"
    assert_eq "null" "$(curl "${CURL_OPTS[@]}" -m 3 "$(nurl "$l")/node" 2>/dev/null | jq -r '.raft_role')" "remove leader: the restarted former leader has no Raft role"
    log_info "remove leader: refusals logged by the others while it ran: $((refused_after - refused_before)) (it sends no Raft RPC)"
    out=$(ctl_exec "$l" member remove "$id" --name "$name")
    case "$out" in *node_removed*) pass "remove leader: a command sent to the restarted former leader answers node_removed" ;; *) fail "remove leader: the restarted former leader did not answer node_removed ($out)" ;; esac
    assert_eq "$newl2" "$(raft_leader_node)" "remove leader: the Raft leader is unchanged while the former leader runs"
    assert_eq "0" "$(($(nlog_count "$l" "Acquired leader lock") - locks0))" "remove leader: the restarted former leader never got the leader lock"
    assert_ne "f" "$(pg_exec "$l" 'select pg_is_in_recovery()')" "remove leader: its PostgreSQL is not writable"
    assert_eq "0" "$(mem_count "node$l:2380")" "remove leader: the restarted former leader is not back in the membership"
    sleep 20
    gap=$(writer_max_gap "$t0" "$(now_s)")
    tl1=$(curl "${CURL_OPTS[@]}" -m 3 "$(nurl "$(find_primary)")/node" | jq -r '.timeline')
    assert_eq "$p" "$(find_primary)" "remove leader: the PG primary is unchanged (no demotion)"
    assert_eq "$tl0" "$tl1" "remove leader: the timeline is unchanged"
    log_info "RESULT remove-leader: first call '$first' after $(secs "$t0" "$t1") s; new Raft leader after $(secs "$t0" "$t2") s; longest gap between acknowledged writes $gap s (lock ttl $ttl s)"
    if [ "$(awk -v g="$gap" -v t="$ttl" 'BEGIN { print (g < t) ? "ok" : "bad" }')" = ok ]; then
        pass "remove leader: the longest write gap ($gap s) is below the lock ttl ($ttl s)"
    else
        fail "remove leader: the longest write gap ($gap s) is not below the lock ttl ($ttl s)"
    fi
    writer_stop
    writer_verify "remove leader"
}

# ---- remove-fault: the Raft leader is killed while a remove is in progress ----
# Repeat a remove through nodes other than <exclude>.
retry_remove_ex() { # <timeout> <node_id> <name> <exclude node>
    local deadline=$((SECONDS + $1)) n
    while true; do
        if n=$(EXCLUDE="$4" live_member); then
            mremove "$(nurl "$n")" "$2" "$3"
            [ "$M_CODE" = 200 ] && return 0
            case "$M_CODE:$(mj .details.reason)" in
                202: | 000: | 503:* | 409:change_in_progress | 409:sync_not_settled | 409:voter_not_caught_up | 409:voter_offline | 409:no_primary) ;;
                *) log_info "remove: stopped on $M_BODY"; return 1 ;;
            esac
        fi
        [ $SECONDS -ge $deadline ] && return 1
        sleep 3
    done
}
test_r_fault() {
    local k i p l id name out bg first delays=(1 5 9) targets=(4 5 6) t delay
    log_info "remove fault: PostgreSQL $(pgq "$(npg "$(find_primary)")" 'select version()')"
    for k in 4 5 6; do
        join_and_promote "$k" $((k - 1)) || return 1
        assert_eq "$k" "$(mem_voters)" "remove fault: node$k is a voter ($(mem_voters) voters)"
    done
    set_sync_mode quorum || { invalid "remove fault: could not set quorum mode"; return 1; }
    wait_settled 200 5 || { invalid "remove fault: quorum did not settle"; return 1; }
    writer_start
    sleep 5
    for i in 0 1 2; do
        delay=${delays[$i]}; t=${targets[$i]}
        p=$(find_primary); l=$(raft_leader_node) || { invalid "remove fault: no Raft leader"; return 1; }
        if [ "$l" = "$p" ]; then
            # The Raft leader must not be the PG primary: its death would be a
            # failover, not the interruption under test.
            local other k2
            for k2 in 1 2 3 4 5 6; do [ "$k2" != "$p" ] && [ "$k2" != "$t" ] && member_listed "$k2" && running "$k2" && { other=$k2; break; }; done
            switchover_gen "$other" "$p" || { invalid "remove fault: switchover off the Raft leader failed"; return 1; }
            wait_settled 200 3 || log_info "remove fault: quorum not settled after the switchover"
            p=$(find_primary); l=$(raft_leader_node) || { invalid "remove fault: no Raft leader"; return 1; }
        fi
        if [ "$l" = "$p" ] || [ "$l" = "$t" ]; then
            invalid "remove fault: round $i, the Raft leader is node$l (primary node$p, target node$t)"
            continue
        fi
        id=$(node_id_of "$t"); name="node$t"
        out=$(mktemp)
        ( mremove "$(nurl "$(EXCLUDE="$l" live_member)")" "$id" "$name"; echo "$M_CODE $(mj .code)" > "$out" ) &
        bg=$!
        sleep "$delay"
        docker kill "$(cname "$l")" > /dev/null
        sleep 1
        log_info "remove fault: Raft leader node$l killed $delay s after the call; the change shows as: $(mem '.membership.change.phase // "none"')"
        wait "$bg"
        first=$(cat "$out"); rm -f "$out"
        log_info "remove fault: first call answered: $first"
        # The killed node is a voter: while it is down the gates refuse with
        # voter_offline (every other voter must be up). It comes back, then
        # the remove is repeated from wherever it stopped.
        docker start "$(cname "$l")" > /dev/null
        retry_remove_ex 300 "$id" "$name" "$l"
        assert_eq "200" "$M_CODE" "remove fault: repeating the remove finishes it (node$t, killed leader node$l; $(mj .code))"
        case "$(mj .code)" in member_removed | already_removed) pass "remove fault: the answer is $(mj .code)" ;; *) fail "remove fault: unexpected answer $(mj .code)" ;; esac
        docker stop -t 20 "$(cname "$t")" > /dev/null
        local up=() k3
        for k3 in 1 2 3 4 5 6; do member_listed "$k3" && up+=("$k3"); done
        if ! wait_nodes_ready 400 "${up[@]}"; then
            for k3 in "${up[@]}"; do
                log_info "remove fault: node$k3 running=$(docker inspect -f '{{.State.Running}}' "$(cname "$k3")") primary=$(ncode "$k3" primary) replica=$(ncode "$k3" replica) node=$(curl "${CURL_OPTS[@]}" -m 3 "$(nurl "$k3")/node" 2>/dev/null | jq -c '{role, state, raft_role, raft_removed}')"
                nlogs "$k3" | grep -E 'WARN|ERROR' | tail -5 | sed "s/^/    node$k3: /"
            done
            invalid "remove fault: nodes ${up[*]} are not ready after node$l returned"
            return 1
        fi
        assert_eq "0" "$(mem_count "node$t:2380")" "remove fault: node$t is out of the membership"
        wait_settled 200 3 || log_info "remove fault: quorum is not settled yet"
    done
    writer_stop
    writer_verify "remove fault"
}

# ---- replace: the procedure of the operations guide, "Replacing nodes online" ----
# pg-ha-ctl on a current member (never the nodes in $CTL_EXCLUDE), repeated
# while the cluster settles. Sets CTL_OUT and CTL_RC of the last run.
ctl_retry() { # <timeout> <pg-ha-ctl args...>
    local deadline=$((SECONDS + $1)) via
    shift
    while true; do
        via=$(EXCLUDE="${CTL_EXCLUDE:-}" live_member) || via=""
        if [ -n "$via" ]; then
            CTL_OUT=$(ctl_exec "$via" "$@"); CTL_RC=$?
            [ "$CTL_RC" = 0 ] && return 0
            case "$CTL_OUT" in
                *sync_not_settled* | *change_in_progress* | *no_primary* | *voter_not_caught_up* | *voter_offline* | *raft_unavailable* | *no_raft_leader* | *membership_joint* | *target_is_sync_leader*)
                    log_info "pg-ha-ctl $1 $2: refused for now, repeating" ;;
                *) return 1 ;;
            esac
        fi
        [ $SECONDS -ge "$deadline" ] && return 1
        sleep 3
    done
}
# Step 5: the Raft layer (Caught up in `member list`) and the PostgreSQL layer
# (state running, a small replication lag, /replica 200) of node <n>.
wait_replacement_ready() { # <n> <timeout>
    local n="$1" deadline=$((SECONDS + $2)) via cu=""
    while [ $SECONDS -lt $deadline ]; do
        via=$(raft_leader_node) && cu=$(ctl_exec "$via" member list | awk -v name="node$n" '$1 == name { print $5 }')
        # the primary has no replication lag and answers 503 on /replica
        if [ "$cu" = yes ] && [ "$(ncode "$n" primary)" = 200 ]; then
            return 0
        fi
        if [ "$cu" = yes ] \
            && [ "$(curl "${CURL_OPTS[@]}" -m 3 "$(nurl "$n")/node" 2>/dev/null | jq -r '.state == "running" and .replication_lag_bytes != null and .replication_lag_bytes < 1048576')" = true ] \
            && [ "$(ncode "$n" replica)" = 200 ]; then
            return 0
        fi
        sleep 3
    done
    return 1
}
# Step 7: the switchover command goes to the primary itself (a standby answers
# 409 "This node is not the leader"). Sets CTL_OUT and CTL_RC.
switchover_on_primary() { # <old primary n> <candidate n>
    local deadline=$((SECONDS + 120))
    while true; do
        CTL_OUT=$(ctl_exec "$1" switchover --leader "node$1" --candidate "node$2"); CTL_RC=$?
        [ "$CTL_RC" = 0 ] && return 0
        case "$CTL_OUT" in
            *sync_not_settled* | *change_in_progress* | *no_primary* | *not\ eligible* | *sync*) ;;
            *) return 1 ;;
        esac
        [ $SECONDS -ge "$deadline" ] && return 1
        sleep 3
    done
}
# Steps 2 to 5 for node <n>: the joiner lists the nodes in $JOIN_PARTNERS
# (every current node), is started, its node_id is read from the log, it is
# added through pg-ha-ctl and waited for. Sets NEW_ID.
replace_add() { # <n>
    local n="$1" addr="node$1:2380"
    start_joiner "$n" 3 || { invalid "replace: could not start node$n"; return 1; }
    wait_waiting "$n" 150 || { invalid "replace: node$n never logged that it waits to be added"; return 1; }
    NEW_ID=$(node_id_of "$n")
    assert_eq "16" "${#NEW_ID}" "replace: node_id read from the log of node$n ($NEW_ID)"
    ctl_retry 120 member add --name "node$n" --addr "$addr" --node-id "$NEW_ID"
    assert_eq "0" "$CTL_RC" "replace: pg-ha-ctl member add node$n exits 0 ($CTL_OUT)"
    [ "$CTL_RC" = 0 ] || return 1
    assert_eq "learner" "$(mem_role "$addr")" "replace: node$n is a learner after the add"
    if wait_replacement_ready "$n" 400; then
        pass "replace: node$n has caught up in Raft (Caught up yes) and in PostgreSQL (running, lag under 1 MiB, /replica 200)"
    else
        fail "replace: node$n did not catch up"
        log_info "member list: $(ctl_exec "$(raft_leader_node)" member list | tr '\n' '|')"
        log_info "node$n /node: $(curl "${CURL_OPTS[@]}" -m 3 "$(nurl "$n")/node" 2>&1 | tr -d '\n' | cut -c1-400); /replica: $(ncode "$n" replica)"
        return 1
    fi
}
# The read replica recipe: a learner with nosync and nofailover that serves
# the RO proxy and is never a voter. It is removed again afterwards, its
# volumes are deleted, and node6 starts empty for the replacement.
test_replace_replica() {
    local p
    log_info "replace: PostgreSQL $(pgq "$(npg "$(find_primary)")" 'select version()')"
    if [ -n "${MEMB_EXPECT_PG:-}" ]; then
        assert_eq "$MEMB_EXPECT_PG" "$(pgq "$(npg "$(find_primary)")" 'show server_version_num' | cut -c1-2)" "replace: the cluster runs PostgreSQL $MEMB_EXPECT_PG"
    fi
    set_sync_mode quorum || { invalid "replace: could not set quorum mode"; return 1; }
    wait_settled 150 2 || { invalid "replace: quorum did not settle"; return 1; }
    log_info "read replica: node6 joins as a learner with nosync and nofailover"
    PG_HA_TAG_NOSYNC=true PG_HA_TAG_NOFAILOVER=true replace_add 6 || return 1
    assert_eq "3" "$(mem_voters)" "read replica: still 3 voters, the replica is not promoted"
    assert_eq "learner" "$(mem_role node6:2380)" "read replica: node6 is a learner"
    assert_eq "true" "$(curl "${CURL_OPTS[@]}" -m 3 "$(nurl 6)/node" 2>/dev/null | jq -r '.tags.nosync == true and .tags.nofailover == true')" "read replica: its tags are nosync and nofailover"
    assert_eq "false" "$(sync_voters | jq 'index("node6") != null')" "read replica: node6 is not in the synchronous voter set"
    if ro_rotation_has 6 120; then pass "read replica: the RO proxy rotation reaches node6"; else fail "read replica: the RO proxy rotation never reached node6"; fi
    assert_eq "t" "$(pgq "$(npg 6)" 'select pg_is_in_recovery()')" "read replica: node6 is a standby (read only)"
    assert_eq "20000" "$(pgq "$(npg 6)" 'select count(*) from memb_seed')" "read replica: node6 serves the seed rows"
    p=$(find_primary) || { invalid "read replica: no primary"; return 1; }
    log_info "read replica: removing node6 again (the primary is node$p)"
    CTL_EXCLUDE=6 ctl_retry 300 member remove node6 --wait
    assert_eq "0" "$CTL_RC" "read replica: pg-ha-ctl member remove node6 --wait exits 0 ($CTL_OUT)"
    assert_eq "0" "$(mem_count node6:2380)" "read replica: node6 is out of the membership"
    docker rm -f "$(cname 6)" > /dev/null 2>&1
    docker volume rm "$(cname 6)-raft" "$(cname 6)-pgdata" > /dev/null 2>&1
    [ -z "$(docker volume ls -q --filter "name=^$(cname 6)-")" ] || { invalid "read replica: the volumes of node6 are still there"; return 1; }
    wait_settled 150 2 || { invalid "read replica: quorum did not settle after the removal of node6"; return 1; }
    return 0
}
# The old node to remove next: not the Raft leader while another old node is
# left (the Raft leader goes last); the one left otherwise.
pick_old() { # <old nodes...>
    local l o
    if [ "$#" -gt 1 ]; then
        l=$(raft_leader_node) || l=0
        for o in "$@"; do [ "$o" != "$l" ] && { echo "$o"; return 0; }; done
    fi
    echo "$1"
}
test_replace_roll() {
    local new old p alive=(1 2 3) olds=(1 2 3) keep n first_old out
    first_old=$(node_id_of 1)
    writer_start
    sleep 5
    for new in 4 5 6; do
        log_info "replace: node$new joins (nodes now: ${alive[*]})"
        # steps 2 to 5: the joiner lists every current node
        JOIN_PARTNERS=$(printf 'node%s:2380,' "${alive[@]}"); JOIN_PARTNERS=${JOIN_PARTNERS%,}
        export JOIN_PARTNERS
        replace_add "$new" || { unset JOIN_PARTNERS; return 1; }
        # step 6
        CTL_EXCLUDE="" ctl_retry 120 member promote "node$new"
        assert_eq "0" "$CTL_RC" "replace: pg-ha-ctl member promote node$new exits 0 ($CTL_OUT)"
        alive+=("$new")
        assert_eq "4" "$(mem_voters)" "replace: 4 voters in transit"
        wait_settled 150 3 || { invalid "replace: quorum did not settle with node$new"; return 1; }
        # step 8 starts here: the Raft leader is looked at now, after the
        # membership has settled with the new voter, and the Raft leader goes last
        old=$(pick_old "${olds[@]}")
        log_info "replace: node$old goes"
        # step 7: the old node holds the PG leader lock
        p=$(find_primary) || { invalid "replace: no primary"; return 1; }
        if [ "$p" = "$old" ]; then
            switchover_on_primary "$old" "$new" \
                || { invalid "replace: the switchover to node$new was refused: $CTL_OUT"; return 1; }
            wait_primary_is "$new" 120 || { invalid "replace: node$new did not become the primary"; return 1; }
            [ "$(find_primary)" = "$new" ] || { invalid "replace: the primary is not node$new after the switchover"; return 1; }
            wait_nodes_ready 240 "${alive[@]}" || { invalid "replace: nodes ${alive[*]} are not ready after the switchover"; return 1; }
            wait_settled 150 3 || { invalid "replace: quorum did not settle after the switchover"; return 1; }
        fi
        # step 8
        CTL_EXCLUDE="$old" ctl_retry 400 member remove "node$old" --wait
        assert_eq "0" "$CTL_RC" "replace: pg-ha-ctl member remove node$old --wait exits 0 ($CTL_OUT)"
        wait_voters 3 90 && pass "replace: node$old is gone, 3 voters" || fail "replace: $(mem_voters) voters after the removal of node$old"
        assert_eq "0" "$(mem_count "node$old:2380")" "replace: node$old is out of the membership"
        assert_eq "null" "$(mem '.membership.change')" "replace: Change is none"
        docker stop -t 20 "$(cname "$old")" > /dev/null
        keep=()
        for n in "${alive[@]}"; do [ "$n" != "$old" ] && keep+=("$n"); done
        alive=("${keep[@]}")
        keep=()
        for n in "${olds[@]}"; do [ "$n" != "$old" ] && keep+=("$n"); done
        olds=(${keep[@]+"${keep[@]}"})
        wait_nodes_ready 300 "${alive[@]}" || { invalid "replace: nodes ${alive[*]} are not ready after node$old stopped"; return 1; }
        wait_settled 150 2 || { invalid "replace: quorum did not settle without node$old"; return 1; }
    done
    unset JOIN_PARTNERS
    assert_eq "3" "$(mem_voters)" "replace: 3 voters at the end"
    assert_eq "0" "$(mem_learners)" "replace: no learner at the end"
    for old in 1 2 3; do assert_eq "0" "$(mem_count "node$old:2380")" "replace: node$old is not a member"; done
    p=$(find_primary) || { invalid "replace: no primary at the end"; return 1; }
    case "$p" in 4 | 5 | 6) pass "replace: the primary is node$p, one of the new nodes" ;; *) fail "replace: the primary is node$p, not a new node" ;; esac
    madd_settled "$(nurl "$p")" node1 node1:2380 "$first_old"
    assert_eq "node_id_removed" "$(mj .details.reason)" "replace: the first node's old id is in the removed-node record"
    # step 10: partner_addrs lists the current nodes only; restart node by node,
    # the primary last (after a switchover to a node that was restarted already)
    test_replace_finish "$p" || return 1
    writer_stop
    writer_verify "replace"
    out=$(pgq "$(nro "$(find_primary)")" 'select count(*) from memb_seed')
    assert_eq "20000" "$out" "replace: the RO proxy of the new cluster serves the seed rows"
}
# Step 10 asks for Caught up yes in member list (and a healthy PostgreSQL
# layer) for every new node before a node is restarted.
wait_new_nodes_caught_up() {
    local n
    for n in 4 5 6; do
        wait_replacement_ready "$n" 200 || { invalid "replace: node$n has not caught up before the restart"; return 1; }
    done
}
# The other new nodes: a node never lists itself in partner_addrs (pg-ha refuses to start).
others_of() { # <n>: the partner_addrs of new node <n> after the replacement
    local m out=""
    for m in 4 5 6; do [ "$m" = "$1" ] || out="$out${out:+,}node$m:2380"; done
    echo "$out"
}
restart_with_partners() { # <n>
    PARTNERS="$(others_of "$1")" mcompose up -d --no-build --force-recreate "join$1" > /dev/null 2>&1
}
# A failed readiness wait: the answers of every node and the end of the log of node <n>.
diag_nodes() { # <n> <node numbers...>
    local n="$1" m
    shift
    for m in "$@"; do log_info "diag node$m: running=$(running "$m" && echo yes || echo no) primary=$(ncode "$m" primary) replica=$(ncode "$m" replica) node=$(curl "${CURL_OPTS[@]}" -m 3 "$(nurl "$m")/node" 2>/dev/null | jq -c '{state,role,raft_role,replication_lag_bytes}' 2>/dev/null)"; done
    nlogs "$n" | tail -15 | cut -c1-260 | while IFS= read -r l; do log_info "diag log node$n: $l"; done
}
test_replace_finish() { # <primary>
    local p="$1" n r restarted=() got
    for n in 4 5 6; do
        [ "$n" = "$p" ] && continue
        wait_new_nodes_caught_up || return 1
        log_info "replace: node$n restarts with partner_addrs $(others_of "$n")"
        restart_with_partners "$n" || { invalid "replace: could not restart node$n"; return 1; }
        restarted+=("$n")
        wait_nodes_ready 300 4 5 6 || { diag_nodes "$n" 4 5 6; invalid "replace: the cluster is not ready after node$n restarted"; return 1; }
        wait_settled 150 2 || { invalid "replace: quorum did not settle after node$n restarted"; return 1; }
    done
    r=${restarted[0]}
    switchover_on_primary "$p" "$r" \
        || { invalid "replace: the switchover to node$r was refused: $CTL_OUT"; return 1; }
    wait_primary_is "$r" 120 || { invalid "replace: node$r did not become the primary"; return 1; }
    [ "$(find_primary)" = "$r" ] || { invalid "replace: the primary is not node$r after the switchover"; return 1; }
    wait_nodes_ready 240 4 5 6 || { invalid "replace: nodes are not ready after the switchover"; return 1; }
    wait_new_nodes_caught_up || return 1
    log_info "replace: node$p (the former primary) restarts with partner_addrs $(others_of "$p")"
    restart_with_partners "$p" || { invalid "replace: could not restart node$p"; return 1; }
    wait_nodes_ready 300 4 5 6 || { invalid "replace: the cluster is not ready after node$p restarted"; return 1; }
    wait_settled 150 2 || { invalid "replace: quorum did not settle after node$p restarted"; return 1; }
    for n in 4 5 6; do
        got=$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$(cname "$n")" | sed -n 's/^PG_HA_RAFT_PARTNERS=//p')
        assert_eq "$(others_of "$n")" "$got" "replace: node$n's partner_addrs lists the other current nodes only"
    done
    wait_voters 3 60 && pass "replace: 3 voters after the restarts" || fail "replace: $(mem_voters) voters after the restarts"
    assert_eq "0" "$(mem_learners)" "replace: no learner after the restarts"
}
test_replace() { test_replace_replica && test_replace_roll; }
# ---- cleanup: everything is removed and nothing is left ----
cleanup_all() {
    log_info "docker compose down -v (cluster and joiners)"
    [ -n "$WR_PID" ] && writer_stop
    [ -n "$WR_DIR" ] && rm -rf "$WR_DIR"
    mcompose down -v --remove-orphans > /dev/null 2>&1
    local n
    for n in 4 5 6 wipe; do docker volume rm -f "$BAK_PREFIX-$n" > /dev/null 2>&1; done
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
        remove-main) test_r_main ;;
        remove-refuse) test_r_refuse_all ;;
        remove-leader) test_r_leader ;;
        remove-fault) test_r_fault ;;
        replace) test_replace ;;
        promote)
            test_p_setup && test_learner_partition && test_learner_primary && test_p_main && test_p_joint_leader && test_p_joint_cancel
            test_p_writer_end
            ;;
    esac
fi
cleanup_all
print_results
