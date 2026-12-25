#!/bin/bash
# tests/e2e/lib.sh — Shared helpers for pg-ha end-to-end tests

# Keep undefined-variable detection, but turn OFF errexit and pipefail. The
# test scripts rely on assertions ACCUMULATING into TESTS_FAILED and the script
# running all the way to print_results (which exits with the failure count). A
# bare failing assertion or a SIGPIPE from `producer | head` must NOT abort the
# script before the summary — that was the old bug (scripts died at the first
# failure with exit 1 or 141 instead of reporting the real failure count).
set +e +o pipefail
set -u

# --- Color output ---
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# --- REST scheme / curl options (REST_TLS=off|tls|mtls, default off) ---
source "$(dirname "${BASH_SOURCE[0]}")/rest_env.sh"
# --- Node configuration ---
NODE1_API="$SCHEME://localhost:8008"
NODE2_API="$SCHEME://localhost:8009"
NODE3_API="$SCHEME://localhost:8010"
ALL_NODES=("$NODE1_API" "$NODE2_API" "$NODE3_API")

NODE1_PG_PORT=5432
NODE2_PG_PORT=5433
NODE3_PG_PORT=5434

NODE1_PROXY_RW=6432
NODE1_PROXY_RO=6433
NODE2_PROXY_RW=6434
NODE2_PROXY_RO=6435
NODE3_PROXY_RW=6436
NODE3_PROXY_RO=6437

CONTAINERS=("pg-ha-node1" "pg-ha-node2" "pg-ha-node3")

PG_PASSWORD="secret"
PG_USER="postgres"
# pg-ha's own per-node files (rewind markers, hold file, history generation,
# accept_timeline_loss override) live here, never in PGDATA.
STATE_DIR=/var/lib/pg-ha/state

# --- Test tracking ---
TESTS_RUN=0
TESTS_PASSED=0
TESTS_FAILED=0
CURRENT_TEST=""

# --- Logging ---
log_info() {
    echo -e "${BLUE}[INFO]${NC} $*"
}

log_pass() {
    echo -e "${GREEN}[PASS]${NC} $*"
}

log_fail() {
    echo -e "${RED}[FAIL]${NC} $*"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $*"
}

log_section() {
    echo ""
    echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo -e "${BLUE}  $*${NC}"
    echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo ""
}

# --- Assertions ---
assert_eq() {
    local expected="$1"
    local actual="$2"
    local msg="${3:-assertion failed}"
    TESTS_RUN=$((TESTS_RUN + 1))
    if [ "$expected" = "$actual" ]; then
        TESTS_PASSED=$((TESTS_PASSED + 1))
        log_pass "$msg (expected='$expected')"
        return 0
    else
        TESTS_FAILED=$((TESTS_FAILED + 1))
        log_fail "$msg (expected='$expected', got='$actual')"
        return 1
    fi
}

assert_contains() {
    local haystack="$1"
    local needle="$2"
    local msg="${3:-assertion failed}"
    TESTS_RUN=$((TESTS_RUN + 1))
    if echo "$haystack" | grep -q "$needle"; then
        TESTS_PASSED=$((TESTS_PASSED + 1))
        log_pass "$msg (contains '$needle')"
        return 0
    else
        TESTS_FAILED=$((TESTS_FAILED + 1))
        log_fail "$msg (does not contain '$needle')"
        return 1
    fi
}

assert_not_empty() {
    local value="$1"
    local msg="${2:-value should not be empty}"
    TESTS_RUN=$((TESTS_RUN + 1))
    if [ -n "$value" ]; then
        TESTS_PASSED=$((TESTS_PASSED + 1))
        log_pass "$msg"
        return 0
    else
        TESTS_FAILED=$((TESTS_FAILED + 1))
        log_fail "$msg (value is empty)"
        return 1
    fi
}

assert_http_status() {
    local url="$1"
    local expected_code="$2"
    local msg="${3:-HTTP status check}"
    local actual_code
    actual_code=$(curl "${CURL_OPTS[@]}" -o /dev/null -w "%{http_code}" "$url" 2>/dev/null || echo "000")
    assert_eq "$expected_code" "$actual_code" "$msg"
}

# --- HTTP helpers ---
# GETs carry REST_AUTH too: health endpoints are open, but GET /config requires
# Basic Auth (returns 401 without it). Sending credentials on every GET is
# harmless for the open endpoints and fixes the /config reads.
http_get() {
    local url="$1"
    curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" --max-time 5 "$url" 2>/dev/null || echo ""
}

http_get_status() {
    local url="$1"
    curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -o /dev/null -w "%{http_code}" --max-time 5 "$url" 2>/dev/null || echo "000"
}

http_post() {
    local url="$1"
    local data="${2:-}"
    if [ -n "$data" ]; then
        curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" --max-time 10 -X POST -H "Content-Type: application/json" -d "$data" "$url" 2>/dev/null || echo ""
    else
        curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" --max-time 10 -X POST "$url" 2>/dev/null || echo ""
    fi
}

http_patch() {
    local url="$1"
    local data="$2"
    curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" --max-time 10 -X PATCH -H "Content-Type: application/json" -d "$data" "$url" 2>/dev/null || echo ""
}

http_put() {
    local url="$1"
    local data="$2"
    curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" --max-time 10 -X PUT -H "Content-Type: application/json" -d "$data" "$url" 2>/dev/null || echo ""
}

# --- Cluster inspection ---
get_primary() {
    # Returns the API URL of the current primary node
    for node in "${ALL_NODES[@]}"; do
        local status
        status=$(http_get_status "$node/primary")
        if [ "$status" = "200" ]; then
            echo "$node"
            return 0
        fi
    done
    echo ""
    return 1
}

get_primary_name() {
    # Returns the name of the current primary node
    local primary_url
    primary_url=$(get_primary)
    if [ -n "$primary_url" ]; then
        local resp
        resp=$(http_get "$primary_url/node")
        echo "$resp" | jq -r '.name // empty' 2>/dev/null || echo ""
    fi
}

get_replicas() {
    # Returns API URLs of replica nodes (one per line)
    for node in "${ALL_NODES[@]}"; do
        local status
        status=$(http_get_status "$node/replica")
        if [ "$status" = "200" ]; then
            echo "$node"
        fi
    done
}

get_node_role() {
    # /node returns the raw role (lowercase snake_case). Not re-cased
    # here, so a regression to "Primary" makes the callers' comparisons fail.
    local node_url="$1"
    local resp
    resp=$(http_get "$node_url/node")
    echo "$resp" | jq -r '.role // empty' 2>/dev/null || echo ""
}

get_node_state() {
    # /node returns the raw state (lowercase). Not re-cased here.
    local node_url="$1"
    local resp
    resp=$(http_get "$node_url/node")
    echo "$resp" | jq -r '.state // empty' 2>/dev/null || echo ""
}

get_node_name() {
    local node_url="$1"
    local resp
    resp=$(http_get "$node_url/node")
    echo "$resp" | jq -r '.name // empty' 2>/dev/null || echo ""
}

node_url_to_container() {
    local url="$1"
    case "$url" in
        *8008*) echo "pg-ha-node1" ;;
        *8009*) echo "pg-ha-node2" ;;
        *8010*) echo "pg-ha-node3" ;;
        *) echo "" ;;
    esac
}

node_url_to_pg_port() {
    local url="$1"
    case "$url" in
        *8008*) echo "$NODE1_PG_PORT" ;;
        *8009*) echo "$NODE2_PG_PORT" ;;
        *8010*) echo "$NODE3_PG_PORT" ;;
        *) echo "" ;;
    esac
}

# --- Wait helpers ---
wait_for_cluster_ready() {
    local timeout="${1:-120}"
    local start=$SECONDS
    log_info "Waiting for cluster to be ready (timeout: ${timeout}s)..."

    while true; do
        local ready=0
        for node in "${ALL_NODES[@]}"; do
            local status
            status=$(http_get_status "$node/node")
            if [ "$status" = "200" ]; then
                ready=$((ready + 1))
            fi
        done

        if [ "$ready" -eq 3 ]; then
            # A primary is not enough: right after bootstrap/failover the two
            # replicas can still be Uninitialized/catching up while a primary
            # already answers. Require a settled cluster — exactly one primary
            # AND two replicas answering /replica=200 — so suites that run after
            # this barrier (quick_test's "2 replicas", failover_ttl's
            # get_replicas, ha_full's replicated reads) don't assert too early.
            local primary replica_count=0
            primary=$(get_primary) || primary=""  # no primary yet: keep polling (set -e)
            local rnode
            for rnode in "${ALL_NODES[@]}"; do
                if [ "$(http_get_status "$rnode/replica")" = "200" ]; then
                    replica_count=$((replica_count + 1))
                fi
            done
            if [ -n "$primary" ] && [ "$replica_count" -eq 2 ]; then
                local elapsed=$((SECONDS - start))
                log_info "Cluster ready in ${elapsed}s (primary: $primary, replicas: $replica_count)"
                return 0
            fi
        fi

        local elapsed=$((SECONDS - start))
        if [ "$elapsed" -ge "$timeout" ]; then
            log_fail "Cluster not ready after ${timeout}s (${ready}/3 nodes responding)"
            return 1
        fi

        sleep 2
    done
}

wait_for_role() {
    # Judge role by the health endpoints' status codes (/primary → 200 when primary,
    # /replica → 200 when replica) rather than the role string.
    # expected_role is "primary" or "replica".
    local node_url="$1"
    local expected_role="$2"
    local timeout="${3:-60}"
    local start=$SECONDS

    local probe
    case "$expected_role" in
        primary|master) probe="$node_url/primary" ;;
        replica)        probe="$node_url/replica" ;;
        *)              probe="$node_url/$expected_role" ;;
    esac

    log_info "Waiting for $(node_url_to_container "$node_url") to become '$expected_role' (timeout: ${timeout}s)..."

    while true; do
        local status
        status=$(http_get_status "$probe")
        if [ "$status" = "200" ]; then
            local elapsed=$((SECONDS - start))
            log_info "Node became '$expected_role' in ${elapsed}s"
            return 0
        fi

        local elapsed=$((SECONDS - start))
        if [ "$elapsed" -ge "$timeout" ]; then
            local role
            role=$(get_node_role "$node_url")
            log_fail "Node did not become '$expected_role' after ${timeout}s (current role: '$role')"
            return 1
        fi

        sleep 1
    done
}

# wait_for_primary / wait_for_new_primary are used as `x=$(wait_for_...)` and
# then tested with `[ -n "$x" ]`, so stdout carries ONLY the primary URL, and
# only on success. Every log line goes to stderr. (Before, the log lines were
# on stdout: a timeout left "[FAIL] No new primary..." in the variable, the
# `-n` check passed, and two false passes were recorded.)
wait_for_primary() {
    # Wait for any node to become primary
    local timeout="${1:-60}"
    local start=$SECONDS

    log_info "Waiting for a primary to appear (timeout: ${timeout}s)..." >&2

    while true; do
        local primary
        primary=$(get_primary) || primary=""  # no primary yet: keep polling (set -e)
        if [ -n "$primary" ]; then
            local elapsed=$((SECONDS - start))
            log_info "Primary found at $primary in ${elapsed}s" >&2
            echo "$primary"
            return 0
        fi

        local elapsed=$((SECONDS - start))
        if [ "$elapsed" -ge "$timeout" ]; then
            log_fail "No primary found after ${timeout}s" >&2
            return 1
        fi

        sleep 1
    done
}

wait_for_new_primary() {
    # Wait for a primary different from the given one
    local old_primary="$1"
    local timeout="${2:-60}"
    local start=$SECONDS

    log_info "Waiting for a new primary (not $old_primary, timeout: ${timeout}s)..." >&2

    while true; do
        local primary
        primary=$(get_primary) || primary=""  # no primary yet: keep polling (set -e)
        if [ -n "$primary" ] && [ "$primary" != "$old_primary" ]; then
            local elapsed=$((SECONDS - start))
            log_info "New primary at $primary in ${elapsed}s" >&2
            echo "$primary"
            return 0
        fi

        local elapsed=$((SECONDS - start))
        if [ "$elapsed" -ge "$timeout" ]; then
            log_fail "No new primary after ${timeout}s" >&2
            return 1
        fi

        sleep 1
    done
}

# --- Synchronous mode / quorum helpers ---
# All of these log to stderr (they may run inside $(...) captures).

get_sync_mode() {
    # async | sync | quorum, as stored in the dynamic config; empty when no
    # primary answers. An unset key is async (the default).
    local primary
    primary=$(get_primary) || true
    [ -n "$primary" ] || { echo ""; return 1; }
    http_get "$primary/config" | jq -r '.synchronous_mode // "async"' 2>/dev/null
}

wait_quorum_settled() {
    # Wait until q is relaxed to |V| - n. After a voter is added
    # (quorum just enabled, or a node rejoined) /sync holds q = |V| for about
    # 20 s, nobody can win a vote then, and a kill or switchover inside that
    # window leaves the cluster without a primary. Signal: the leader's
    # GET /cluster, sync.settled == true (and kind quorum). Because "settled"
    # is also true briefly before a rejoining node is added to V, also wait
    # until V has at least `expected_voters` names (default: nodes answering
    # /node, minus the primary). Usage: wait_quorum_settled [timeout] [expected_voters]
    local timeout="${1:-120}"
    local expected="${2:-}"
    local start=$SECONDS
    log_info "Waiting for quorum to settle (leader /cluster sync.settled, timeout: ${timeout}s)..." >&2
    while true; do
        local primary
        primary=$(get_primary) || true
        if [ -n "$primary" ]; then
            local want="$expected"
            if [ -z "$want" ]; then
                local up=0 node
                for node in "${ALL_NODES[@]}"; do
                    [ "$(http_get_status "$node/node")" = "200" ] && up=$((up + 1))
                done
                want=$((up - 1))
            fi
            local state
            state=$(http_get "$primary/cluster" | jq -r --argjson want "$want" \
                'if (.sync.kind == "quorum" and .sync.settled == true and ((.sync.voters | length) >= $want)) then "settled" else "waiting" end' 2>/dev/null || true)
            if [ "$state" = "settled" ]; then
                log_info "Quorum settled in $((SECONDS - start))s" >&2
                return 0
            fi
        fi
        if [ "$((SECONDS - start))" -ge "$timeout" ]; then
            log_fail "Quorum not settled after ${timeout}s (sync: $(http_get "${primary:-$NODE1_API}/cluster" | jq -c .sync 2>/dev/null))" >&2
            return 1
        fi
        sleep 1
    done
}

wait_quorum_settled_if_quorum() {
    # No-op unless synchronous_mode is quorum. Never fails the caller: a
    # timeout is logged, and the test that follows shows the real symptom.
    [ "$(get_sync_mode)" = "quorum" ] || return 0
    wait_quorum_settled "${1:-120}" || log_warn "Quorum did not settle; continuing" >&2
    return 0
}

set_sync_mode() {
    # PATCH synchronous_mode (async|sync|quorum). For quorum, wait until q is
    # relaxed before returning. Usage: set_sync_mode <mode>
    local mode="$1"
    local primary code
    primary=$(wait_for_primary 60) || return 1
    code=$(curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" --max-time 10 -o /dev/null -w '%{http_code}' \
        -X PATCH -H "Content-Type: application/json" \
        -d "{\"synchronous_mode\":\"$mode\"}" "$primary/config" 2>/dev/null || echo 000)
    if [ "$code" != "200" ]; then
        log_fail "PATCH /config synchronous_mode=$mode returned HTTP $code" >&2
        return 1
    fi
    log_info "synchronous_mode set to $mode" >&2
    if [ "$mode" = "quorum" ]; then
        wait_quorum_settled 120
    fi
}

wait_for_switchover_candidate() {
    # Wait until a node can take a switchover. async: a healthy replica
    # (/replica 200). sync and quorum: the node must also be in /sync, and
    # GET /sync answers 200 only for a healthy replica that is on that list
    # (/replica 200 is true earlier, from a stale published state, and the
    # switchover is then refused with 409 'not a synchronous standby').
    # Usage: wait_for_switchover_candidate <node_url> [timeout]
    local node_url="$1"
    local timeout="${2:-90}"
    local mode
    mode=$(get_sync_mode)
    if [ "$mode" != "sync" ] && [ "$mode" != "quorum" ]; then
        wait_for_role "$node_url" "replica" "$timeout"
        return
    fi
    local start=$SECONDS
    log_info "Waiting for $(node_url_to_container "$node_url") to answer /sync 200 (mode: $mode, timeout: ${timeout}s)..." >&2
    while [ "$((SECONDS - start))" -lt "$timeout" ]; do
        if [ "$(http_get_status "$node_url/sync")" = "200" ]; then
            log_info "Node answers /sync 200 after $((SECONDS - start))s" >&2
            return 0
        fi
        sleep 1
    done
    log_fail "Node did not answer /sync 200 after ${timeout}s" >&2
    return 1
}

# --- Docker helpers ---
docker_pause() {
    local container="$1"
    log_info "Pausing container: $container"
    docker pause "$container"
}

docker_unpause() {
    local container="$1"
    log_info "Unpausing container: $container"
    docker unpause "$container"
}

docker_stop() {
    local container="$1"
    log_info "Stopping container: $container"
    docker stop "$container"
}

docker_start() {
    local container="$1"
    log_info "Starting container: $container"
    docker start "$container"
}

docker_kill() {
    local container="$1"
    log_info "Killing container: $container"
    docker kill "$container"
}

docker_restart() {
    local container="$1"
    log_info "Restarting container: $container"
    docker restart "$container"
}

# --- Network partition simulation ---
# Uses docker network disconnect/connect for true network isolation
docker_disconnect() {
    local container="$1"
    local network="${2:-pg-ha_pg-ha-net}"
    log_info "Disconnecting $container from network $network"
    docker network disconnect "$network" "$container"
}

docker_reconnect() {
    local container="$1"
    local network="${2:-pg-ha_pg-ha-net}"
    log_info "Reconnecting $container to network $network"
    docker network connect "$network" "$container"
}

# --- PostgreSQL helpers ---
pg_query() {
    local port="$1"
    local query="$2"
    PGPASSWORD="$PG_PASSWORD" psql -h localhost -p "$port" -U "$PG_USER" -d postgres -t -A -c "$query" 2>/dev/null || echo ""
}

pg_is_accepting_connections() {
    local port="$1"
    local result
    result=$(pg_query "$port" "SELECT 1" 2>/dev/null)
    [ "$result" = "1" ]
}

pg_is_in_recovery() {
    local port="$1"
    local result
    result=$(pg_query "$port" "SELECT pg_is_in_recovery()")
    echo "$result"
}

# --- Timing ---
measure_failover_time() {
    # Returns the time in seconds between primary kill and new primary election
    local primary_url
    primary_url=$(get_primary)
    if [ -z "$primary_url" ]; then
        echo "-1"
        return 1
    fi

    local container
    container=$(node_url_to_container "$primary_url")

    # Under quorum a kill inside the q = |V| window leaves no primary.
    wait_quorum_settled_if_quorum
    primary_url=$(get_primary)
    if [ -z "$primary_url" ]; then
        echo "-1"
        return 1
    fi
    container=$(node_url_to_container "$primary_url")

    local start=$SECONDS

    # Kill the primary
    docker kill "$container" > /dev/null 2>&1

    # Wait for new primary
    local new_primary
    new_primary=$(wait_for_new_primary "$primary_url" 60)

    # Always restart the node we killed so the cluster is left whole. Otherwise
    # this measurement permanently removes a node, and every suite that runs
    # after it in run_tests.sh fails on "2/3 nodes responding".
    docker start "$container" > /dev/null 2>&1 || true

    if [ -z "$new_primary" ]; then
        echo "-1"
        return 1
    fi

    local elapsed=$((SECONDS - start))
    echo "$elapsed"
}

# --- State directory helpers ---
# A "file absent" check must be able to fail: `docker exec` of a stopped
# container or a wrong path also looks like "absent". So the state is
# yes|no|error (error = the check itself did not run), and every absent
# assertion first runs a positive control: a file created in the same
# directory is seen by the same check, and seen gone after it is removed.
path_state() { # <container> <path> -> yes|no|error
    local out
    out=$(docker exec "$1" sh -c 'if [ -e "$1" ]; then echo yes; else echo no; fi' sh "$2" 2>/dev/null) || { echo error; return 0; }
    echo "${out:-error}"
}
state_file_state() { path_state "$1" "$STATE_DIR/$2"; }
state_check_control() { # <container>: returns 0 when the check can see a file that exists
    local probe="$STATE_DIR/pg-ha.e2e_control_$$"
    docker exec -u postgres "$1" sh -c ': > "$1"' sh "$probe" 2>/dev/null || return 1
    if [ "$(path_state "$1" "$probe")" != yes ]; then
        docker exec -u postgres "$1" rm -f "$probe" 2>/dev/null
        return 1
    fi
    docker exec -u postgres "$1" rm -f "$probe" 2>/dev/null
    [ "$(path_state "$1" "$probe")" = no ]
}
assert_state_file_absent() { # <container> <file name in STATE_DIR> <message>
    local c="$1" name="$2" msg="$3" st
    TESTS_RUN=$((TESTS_RUN + 1))
    if ! state_check_control "$c"; then
        TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "INVALID: $msg (positive control failed: the check cannot see a file in $STATE_DIR of $c)"
        return 1
    fi
    st=$(state_file_state "$c" "$name")
    case "$st" in
        no) TESTS_PASSED=$((TESTS_PASSED + 1)); log_pass "$msg" ;;
        yes) TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "$msg: $STATE_DIR/$name exists on $c: $(docker exec "$c" head -c 300 "$STATE_DIR/$name" 2>/dev/null | head -n 1)"; return 1 ;;
        *) TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "INVALID: $msg (the check did not run on $c)"; return 1 ;;
    esac
}
# --- Topology-aware helpers (3 or 5 nodes), used by the soak test ---
# The older scripts keep their own copies (qrc_* / qsh_*); these are the shared
# versions for new scripts. e2e_set_topology 3|5 selects the compose file, the
# container prefix and the host port scheme (REST 8007+N, PostgreSQL 5431+N,
# RW proxy 6430+2N, RO proxy 6431+2N for nodeN).
E2E_NODE_COUNT=3
E2E_CPFX=pg-ha-node
E2E_COMPOSE_FILE=docker-compose.yml
E2E_NODES=(node1 node2 node3)
E2E_PGDATA=/var/lib/postgresql/data
e2e_set_topology() { # <3|5>
    local i
    case "$1" in
        3) E2E_CPFX=pg-ha-node;  E2E_COMPOSE_FILE=docker-compose.yml ;;
        5) E2E_CPFX=pg-ha5-node; E2E_COMPOSE_FILE=docker-compose.5node.yml ;;
        *) echo "node count must be 3 or 5" >&2; return 2 ;;
    esac
    E2E_NODE_COUNT="$1"
    E2E_NODES=()
    for i in $(seq 1 "$1"); do E2E_NODES+=("node$i"); done
}
e2e_container() { echo "$E2E_CPFX${1#node}"; }
e2e_url() { echo "$SCHEME://localhost:$((8007 + ${1#node}))"; }
e2e_pg_port() { echo $((5431 + ${1#node})); }
e2e_rw_port() { echo $((6430 + 2 * ${1#node})); }
e2e_ro_port() { echo $((6431 + 2 * ${1#node})); }
e2e_now() { perl -MTime::HiRes=time -e 'printf "%.2f\n", time'; }
e2e_iso() { perl -MPOSIX -e 'print strftime("%Y-%m-%dT%H:%M:%SZ", gmtime(int($ARGV[0])))' "$1"; }
e2e_alarm() { # <seconds> <command...>: run with a hard time limit (no coreutils timeout on macOS)
    # The command runs in a child; after <seconds> the child gets SIGKILL and the call returns 137.
    # An alarm inherited through exec is not enough: psql catches SIGALRM and keeps running.
    local secs="$1"; shift
    perl -e '
        my $secs = shift;
        my $pid = fork;
        exit 127 unless defined $pid;
        if (!$pid) { exec @ARGV or exit 127 }
        local $SIG{ALRM} = sub { kill "KILL", $pid; waitpid $pid, 0; exit 137 };
        alarm $secs;
        waitpid $pid, 0;
        exit($? & 127 ? 128 + ($? & 127) : $? >> 8);
    ' "$secs" "$@"
}
e2e_running() { # <node>: container is running and not paused
    [ "$(docker inspect -f '{{.State.Running}} {{.State.Paused}}' "$(e2e_container "$1")" 2>/dev/null)" = "true false" ]
}
e2e_code() { # <node> <path> [max-time]: HTTP status of a REST path, 000 when unreachable
    curl "${CURL_OPTS[@]}" -m "${3:-3}" -o /dev/null -w '%{http_code}' "$(e2e_url "$1")/$2" 2>/dev/null || echo 000
}
e2e_get() { # <node> <path>: body of a REST GET (with credentials)
    curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 5 "$(e2e_url "$1")/$2" 2>/dev/null
}
e2e_pg_state() { # <node>: w = writable primary, r = in recovery, x = no answer
    local out
    out=$(PGPASSWORD="$PG_PASSWORD" PGCONNECT_TIMEOUT=1 e2e_alarm 4 psql -X -h localhost -p "$(e2e_pg_port "$1")" \
        -U "$PG_USER" -d postgres -Atc 'select pg_is_in_recovery()' 2>/dev/null)
    case "$out" in f) echo w ;; t) echo r ;; *) echo x ;; esac
}
e2e_dpsql() { # <node> <sql>: psql inside the node's container (bounded)
    e2e_alarm "${E2E_DPSQL_TIMEOUT:-15}" docker exec "$(e2e_container "$1")" psql -X -U "$PG_USER" -d postgres -Atc "$2" 2>/dev/null
}
e2e_sweep_line() {
    # One look at every node, in parallel so a frozen node costs one timeout,
    # not one per node. Prints: <ts> <n_api200> <n_writable> <api200 names> <writable names>
    # (names comma separated, "-" for none). A node that does not answer counts
    # in neither column, so a frozen or partitioned node is invisible here.
    local d n pids=() api="" pgw="" na=0 nw=0 a w
    d=$(mktemp -d)
    for n in "${E2E_NODES[@]}"; do
        ( echo "$(e2e_code "$n" primary 2) $(e2e_pg_state "$n")" > "$d/$n" ) &
        pids+=("$!")
    done
    wait "${pids[@]}" 2>/dev/null
    for n in "${E2E_NODES[@]}"; do
        read -r a w < "$d/$n" 2>/dev/null || { a=000; w=x; }
        [ "$a" = 200 ] && { na=$((na + 1)); api="$api,$n"; }
        [ "$w" = w ] && { nw=$((nw + 1)); pgw="$pgw,$n"; }
    done
    rm -rf "$d"
    api="${api#,}"; pgw="${pgw#,}"
    echo "$(e2e_now) $na $nw ${api:--} ${pgw:--}"
}
E2E_SAMPLER_PID=""
e2e_sampler_start() { # <logfile> <stopfile> [pause between sweeps, default 0.5]
    local log="$1" stop="$2" gap="${3:-0.5}"
    rm -f "$stop"; : > "$log"
    (
        while [ ! -f "$stop" ]; do
            e2e_sweep_line >> "$log"
            sleep "$gap"
        done
    ) &
    E2E_SAMPLER_PID=$!
}
e2e_sampler_stop() { # <stopfile>
    touch "$1"
    [ -n "$E2E_SAMPLER_PID" ] && wait "$E2E_SAMPLER_PID" 2>/dev/null
    E2E_SAMPLER_PID=""
}
# Ledger writer: one INSERT per connection through the RW proxies (round robin,
# the next proxy after an error), every id that psql returned with exit 0 and an
# empty stderr is appended to <dir>/acked.ids. A commit whose synchronous wait
# was cancelled returns its id with a WARNING and is NOT acknowledged: it goes
# to <dir>/rejected.log with the proxy and the error text.
# Each ack also records inet_server_addr() of the backend that served the insert,
# so a later check can tell which node accepted the write ("-" when PostgreSQL
# reported no address, e.g. a Unix socket).
# Each ack also records when the INSERT was sent, so a reply that a freeze held back can be told
# from a request made after the freeze.
# Files in <dir>: writer.stop (create to stop), acked.ids, acked.times ("<ts> <id> <backend address> <sent ts>"), rejected.log.
e2e_writer_loop() { # <dir> <table>
    local dir="$1" table="$2" i=0 n=${#E2E_NODES[@]} port id rc out addr sent
    while [ ! -f "$dir/writer.stop" ]; do
        port=$(e2e_rw_port "${E2E_NODES[$((i % n))]}")
        sent=$(e2e_now)
        out=$(PGAPPNAME=soak PGPASSWORD="$PG_PASSWORD" PGCONNECT_TIMEOUT=3 e2e_alarm 15 psql -X -v ON_ERROR_STOP=1 \
            -h localhost -p "$port" -U "$PG_USER" -d postgres -qAtc "insert into $table default values returning id, inet_server_addr()" 2>"$dir/writer.err")
        rc=$?
        id="${out%%|*}"; addr="${out#*|}"
        [ "$addr" = "$out" ] && addr=""
        if [ "$rc" = 0 ] && [ ! -s "$dir/writer.err" ] && [ -n "$id" ]; then
            echo "$id" >> "$dir/acked.ids"
            echo "$(e2e_now) $id ${addr:--} $sent" >> "$dir/acked.times"
        else
            echo "$(e2e_now) port=$port rc=$rc id=${id:-none} $(head -c 200 "$dir/writer.err" | tr '\n\t' '  ')" >> "$dir/rejected.log"
            i=$((i + 1))
        fi
        sleep 0.05
    done
}
# Reader: SELECT through the RO proxies, a fresh connection each time.
# <dir>/reads.log gets "<ts> ok|err".
e2e_reader_loop() { # <dir> <table>
    local dir="$1" table="$2" i=0 n=${#E2E_NODES[@]} port
    while [ ! -f "$dir/writer.stop" ]; do
        port=$(e2e_ro_port "${E2E_NODES[$((i % n))]}")
        if PGAPPNAME=soak PGPASSWORD="$PG_PASSWORD" PGCONNECT_TIMEOUT=3 e2e_alarm 15 psql -X -v ON_ERROR_STOP=1 \
            -h localhost -p "$port" -U "$PG_USER" -d postgres -qAtc "select count(*) from $table" > /dev/null 2>&1; then
            echo "$(e2e_now) ok" >> "$dir/reads.log"
        else
            echo "$(e2e_now) err" >> "$dir/reads.log"
            i=$((i + 1))
        fi
        sleep 0.2
    done
}

# --- Test result summary ---
print_results() {
    echo ""
    echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo -e "${BLUE}  TEST RESULTS${NC}"
    echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo ""
    echo -e "  Total:  ${TESTS_RUN}"
    echo -e "  ${GREEN}Passed: ${TESTS_PASSED}${NC}"
    echo -e "  ${RED}Failed: ${TESTS_FAILED}${NC}"
    echo ""

    if [ "$TESTS_FAILED" -eq 0 ]; then
        echo -e "  ${GREEN}✓ All tests passed!${NC}"
    else
        echo -e "  ${RED}✗ Some tests failed.${NC}"
    fi
    echo ""

    return "$TESTS_FAILED"
}
