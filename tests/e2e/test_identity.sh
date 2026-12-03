#!/bin/bash
# tests/e2e/test_identity.sh — node identity: the first bootstrap and restarts
#
#   (a) a new cluster forms through the identify exchange: every node has a
#       random node_id (not the old position-derived 1..N), distinct from the
#       others, and every node has the same cluster_id in its raft_log.wal;
#   (b) exactly one node bootstrapped the cluster;
#   (c) restarting nodes one by one, and stopping and starting all of them,
#       keeps every node_id and the cluster_id, and bootstraps nothing again.
#
# The identity is read from the first bytes of /var/lib/pg-ha/raft/raft_log.wal
# in each container (Header v2: magic, type 4, length, version 2, node_id as a
# little-endian u64, an Option tag, and the cluster_id there or in the Identity
# record that follows) and from the startup log line "Raft node identity".
#
# Usage (3 nodes, the default compose file):
#   make PG_VERSION=18 up
#   ./tests/e2e/run_tests.sh --no-build --no-setup identity
# 5 nodes (docker-compose.5node.yml, started by hand, REST ports 8008..8012):
#   IDENT_NODES=5 ./tests/e2e/run_tests.sh --no-build --no-setup identity
#
# The cluster must have been started by the image under test from empty
# volumes: the bootstrap counts come from the container logs. Anything that
# means the test did not test what it claims (an old WAL format, a cluster that
# was not started fresh, a restart that did not happen) is reported as INVALID.
# INVALID is counted as a failure, never as a pass (CONVENTIONS section 12).
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

IDENT_NODES="${IDENT_NODES:-3}"
case "$IDENT_NODES" in
    3) CPFX=pg-ha-node ;;
    5) CPFX=pg-ha5-node ;;
    *) echo "IDENT_NODES must be 3 or 5"; exit 2 ;;
esac
NODES=()
for i in $(seq 1 "$IDENT_NODES"); do NODES+=("node$i"); done
RAFT_WAL=/var/lib/pg-ha/raft/raft_log.wal
STRIP_ANSI=$'s/\033\\[[0-9;]*m//g'

ident_c() { echo "$CPFX${1#node}"; }
ident_url() { echo "$SCHEME://localhost:$((8007 + ${1#node}))"; }
ident_code() { curl "${CURL_OPTS[@]}" -m 3 -o /dev/null -w '%{http_code}' "$(ident_url "$1")/$2" 2>/dev/null || echo 000; }

# Counted as a failure; the caller returns because the premise does not hold.
invalid() {
    TESTS_RUN=$((TESTS_RUN + 1))
    TESTS_FAILED=$((TESTS_FAILED + 1))
    log_fail "INVALID: $*"
}

assert_ne() { # <unexpected> <actual> <message>
    TESTS_RUN=$((TESTS_RUN + 1))
    if [ "$1" != "$2" ]; then
        TESTS_PASSED=$((TESTS_PASSED + 1))
        log_pass "$3 (differs from '$1')"
    else
        TESTS_FAILED=$((TESTS_FAILED + 1))
        log_fail "$3 (both are '$2')"
    fi
}

# Bytes of a hex string (2 digits each) in reverse order: little-endian to a number.
le_hex() { echo "$1" | fold -w2 | awk '{a[NR]=$0} END{s=""; for(i=NR;i>=1;i--) s=s a[i]; print s}'; }

# "<node_id> <cluster_id>" (hex; cluster_id is "none" while there is none) from
# the WAL of <container> at <path>, or "INVALID" when it is not a v2 WAL.
wal_identity() { # <container> [path]
    local hex tag node cluster
    hex=$(docker exec "$1" od -An -v -tx1 -N 64 "${2:-$RAFT_WAL}" 2>/dev/null | tr -d ' \n')
    # magic "RA", type 4 (Header), length 13 or 29, format version 2
    case "${hex:0:22}" in
        5241040d00000002000000|5241041d00000002000000) ;;
        *) echo "INVALID"; return ;;
    esac
    node=$(le_hex "${hex:22:16}")
    tag="${hex:38:2}"
    if [ "$tag" = 01 ]; then
        cluster=$(le_hex "${hex:40:32}")
    elif [ "${hex:48:6}" = 524105 ]; then
        # Identity record (type 5, length 16) right after the 24-byte Header
        cluster=$(le_hex "${hex:62:32}")
    else
        cluster=none
    fi
    echo "$node $cluster"
}

logs_of() { docker logs "$(ident_c "$1")" 2>&1 | sed "$STRIP_ANSI"; }
# Number of log lines matching <regex> over all nodes.
count_logs() {
    local n total=0 c
    for n in "${NODES[@]}"; do
        c=$(logs_of "$n" | grep -cE "$1")
        total=$((total + c))
    done
    echo "$total"
}
# node_id of the last "Raft node identity" log line of a node (text or JSON logs).
log_node_id() {
    logs_of "$1" | grep "Raft node identity" | tail -1 \
        | sed -E 's/.*node_id[=":]+([0-9a-f]{16}).*/\1/'
}
identity_lines() { logs_of "$1" | grep -c "Raft node identity"; }

# One primary, every other node 200 on /replica.
cluster_ready() {
    local n primaries=0 replicas=0
    for n in "${NODES[@]}"; do
        [ "$(docker inspect -f '{{.State.Running}}' "$(ident_c "$n")" 2>/dev/null)" = true ] || return 1
        [ "$(ident_code "$n" primary)" = 200 ] && primaries=$((primaries + 1))
        [ "$(ident_code "$n" replica)" = 200 ] && replicas=$((replicas + 1))
    done
    [ "$primaries" = 1 ] && [ "$replicas" = $((IDENT_NODES - 1)) ]
}
wait_ready() { # <timeout seconds>
    local start=$SECONDS
    while ! cluster_ready; do
        [ $((SECONDS - start)) -ge "$1" ] && return 1
        sleep 2
    done
    return 0
}

# Identities by node index (plain arrays: the runner may use bash 3.2).
ID0=() CL0=()   # after the first start
ID1=() CL1=()   # the latest read
START0=()       # "Raft node identity" log lines per node when the test began

# Read the identities of all nodes into <ids array> / <clusters array>.
read_identities() { # ids | clusters target: "0" for ID0/CL0, "1" for ID1/CL1
    local i got
    for i in $(seq 0 $((IDENT_NODES - 1))); do
        got=$(wal_identity "$(ident_c "${NODES[$i]}")")
        if [ "$got" = INVALID ]; then
            eval "ID$1[$i]=INVALID; CL$1[$i]=INVALID"
        else
            eval "ID$1[$i]=${got%% *}; CL$1[$i]=${got#* }"
        fi
    done
}

test_preconditions() {
    log_info "Preconditions: $IDENT_NODES containers up, a ready cluster, WAL format version 2 ..."
    local n
    for n in "${NODES[@]}"; do
        if [ "$(docker inspect -f '{{.State.Running}}' "$(ident_c "$n")" 2>/dev/null)" != true ]; then
            invalid "$(ident_c "$n") is not running; start the cluster first"
            return 1
        fi
    done
    if ! wait_ready 120; then
        invalid "the cluster is not ready (one primary and $((IDENT_NODES - 1)) replicas)"
        return 1
    fi
    read_identities 0
    local i
    for i in $(seq 0 $((IDENT_NODES - 1))); do START0[$i]=$(identity_lines "${NODES[$i]}"); done
    for i in $(seq 0 $((IDENT_NODES - 1))); do
        if [ "${ID0[$i]}" = INVALID ] || [ "${CL0[$i]}" = INVALID ]; then
            invalid "$(ident_c "${NODES[$i]}"): $RAFT_WAL is not a format version 2 WAL (old image, or no WAL)"
            return 1
        fi
    done
    # The reader must be able to fail: a path that does not exist is INVALID.
    assert_eq "INVALID" "$(wal_identity "$(ident_c "${NODES[0]}")" /var/lib/pg-ha/raft/does-not-exist.wal)" \
        "negative control: the WAL reader reports INVALID for a missing file"
    return 0
}

test_identities() {
    log_info "(a) random distinct node ids, one cluster id on every node"
    local i n ids="" clusters="" pos
    for i in $(seq 0 $((IDENT_NODES - 1))); do
        n="${NODES[$i]}"
        ids="$ids ${ID0[$i]}"
        clusters="$clusters ${CL0[$i]}"
        assert_eq "16" "${#ID0[$i]}" "$(ident_c "$n"): node_id has 16 hex digits (${ID0[$i]})"
        assert_ne "0000000000000000" "${ID0[$i]}" "$(ident_c "$n"): node_id is not zero"
        pos=$(printf '%016x' "${n#node}")
        assert_ne "$pos" "${ID0[$i]}" "$(ident_c "$n"): node_id is not the position-derived id"
        assert_eq "32" "${#CL0[$i]}" "$(ident_c "$n"): cluster_id has 32 hex digits (${CL0[$i]})"
    done
    assert_eq "$IDENT_NODES" "$(echo $ids | tr ' ' '\n' | sort -u | wc -l | tr -d ' ')" \
        "all $IDENT_NODES node ids are different"
    assert_eq "1" "$(echo $clusters | tr ' ' '\n' | sort -u | wc -l | tr -d ' ')" \
        "every node has the same cluster_id in its WAL"
    # The startup log reports the same node_id as the WAL (two independent sources).
    for i in $(seq 0 $((IDENT_NODES - 1))); do
        n="${NODES[$i]}"
        assert_eq "${ID0[$i]}" "$(log_node_id "$n")" "$(ident_c "$n"): log line 'Raft node identity' matches the WAL"
    done
}

test_one_bootstrap() {
    log_info "(b) exactly one node bootstrapped the cluster"
    local inits
    inits=$(count_logs "Bootstrapping Raft cluster")
    if [ "$inits" = 0 ]; then
        invalid "no node logged 'Bootstrapping Raft cluster': the cluster was not started fresh from this image, or the logs were rotated"
        return 1
    fi
    assert_eq "1" "$inits" "exactly one node called initialize"
    assert_eq "1" "$(count_logs "Raft cluster bootstrapped with $IDENT_NODES members")" \
        "the bootstrapping node reports all $IDENT_NODES members"
    assert_eq "0" "$(count_logs "Raft first bootstrap refused")" "no node refused the bootstrap"
    # Negative control: the counter sees lines that are there (at least one startup per node).
    local started=no
    [ "$(count_logs "Raft node identity")" -ge "$IDENT_NODES" ] && started=yes
    assert_eq "yes" "$started" "negative control: the log counter finds a 'Raft node identity' line for every node"
}

assert_same_identities() { # <label>
    local i
    read_identities 1
    for i in $(seq 0 $((IDENT_NODES - 1))); do
        assert_eq "${ID0[$i]} ${CL0[$i]}" "${ID1[$i]} ${CL1[$i]}" \
            "$(ident_c "${NODES[$i]}"): node_id and cluster_id unchanged $1"
    done
}

test_restarts() {
    log_info "(c) restarts keep the identities and bootstrap nothing again"
    local n before after
    for n in "${NODES[@]}"; do
        before=$(identity_lines "$n")
        docker restart -t 20 "$(ident_c "$n")" > /dev/null
        if ! wait_ready 150; then
            invalid "the cluster is not ready again after restarting $(ident_c "$n")"
            return 1
        fi
        after=$(identity_lines "$n")
        # The restart must really have happened: a new startup log line.
        assert_eq "$((before + 1))" "$after" "$(ident_c "$n") restarted (new 'Raft node identity' line)"
        assert_same_identities "after restarting $(ident_c "$n")"
    done

    log_info "stopping and starting every node"
    for n in "${NODES[@]}"; do docker stop -t 20 "$(ident_c "$n")" > /dev/null; done
    for n in "${NODES[@]}"; do docker start "$(ident_c "$n")" > /dev/null; done
    if ! wait_ready 180; then
        invalid "the cluster is not ready after starting every node again"
        return 1
    fi
    assert_same_identities "after stopping and starting every node"
    local i
    for i in $(seq 0 $((IDENT_NODES - 1))); do
        # two more startups since the test began: the node's own restart and the full restart
        assert_eq "$((START0[i] + 2))" "$(identity_lines "${NODES[$i]}")" \
            "$(ident_c "${NODES[$i]}") started twice during the test"
    done
    assert_eq "1" "$(count_logs "Bootstrapping Raft cluster")" "restarts did not bootstrap again"
    assert_eq "0" "$(count_logs "Raft first bootstrap refused")" "no node refused anything after the restarts"
    # Negative control: the comparison can fail. A node's identity differs from another node's.
    assert_ne "${ID0[0]}" "${ID0[1]}" \
        "negative control: two nodes do not share a node_id, so 'unchanged' is a real check"
}

log_section "TEST: node identity ($IDENT_NODES nodes)"
if test_preconditions; then
    test_identities
    if test_one_bootstrap; then
        test_restarts
    fi
fi
print_results
