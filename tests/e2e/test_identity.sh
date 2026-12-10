#!/bin/bash
# tests/e2e/test_identity.sh — node identity: the first bootstrap and restarts
#
#   (a) a new cluster forms through the identify exchange: every node has a
#       random node_id (not the old position-derived 1..N), distinct from the
#       others, and every node has the same cluster_id in its raft_log.wal;
#   (b) exactly one node bootstrapped the cluster;
#   (c) restarting nodes one by one, and stopping and starting all of them,
#       keeps every node_id and the cluster_id, and bootstraps nothing again;
#   (d) refusals and waiting (each with a precondition and a negative control,
#       a normal restart that must pass): a node whose raft volume was wiped
#       does not exit, logs that it waits to be added, records no cluster_id,
#       is not the primary, has no raft_role and runs no initdb, and the other
#       nodes keep serving; a node holding another cluster's WAL exits with
#       the cluster id mismatch; a node holding a copy of another node's raft
#       directory exits because the membership lists that node's address.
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
    decode_identity "$(docker exec "$1" od -An -v -tx1 -N 64 "${2:-$RAFT_WAL}" 2>/dev/null | tr -d ' \n')"
}
# Same for a raft volume while its container is stopped (a throw-away
# container of the node's image reads it).
vol_identity() { # <volume> <image>
    decode_identity "$(docker run --rm --entrypoint od -v "$1:/raft:ro" "$2" -An -v -tx1 -N 64 /raft/raft_log.wal 2>/dev/null | tr -d ' \n')"
}
decode_identity() { # <first 64 bytes of the WAL as hex>
    local hex="$1" tag node cluster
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

# ---- (d) refusals ----
BAK_PREFIX=pg-ha-identity-e2e-bak
raft_volume() { docker inspect -f '{{range .Mounts}}{{if eq .Destination "/var/lib/pg-ha/raft"}}{{.Name}}{{end}}{{end}}' "$(ident_c "$1")"; }
node_image() { docker inspect -f '{{.Config.Image}}' "$(ident_c "$1")"; }
# Run a shell command in a throw-away container of the node image, with the
# raft volume at /raft and the backup volume at /bak.
vol_sh() { # <image> <raft volume> <backup volume> <command>
    docker run --rm --entrypoint sh -v "$2:/raft" -v "$3:/bak" "$1" -c "$4" > /dev/null
}
backup_raft() { # <node>: copy its raft volume (ownership kept) into its backup volume
    local v="$BAK_PREFIX-$1"
    docker volume create "$v" > /dev/null
    vol_sh "$(node_image "$1")" "$(raft_volume "$1")" "$v" 'rm -rf /bak/* /bak/.[!.]* 2>/dev/null; cp -a /raft/. /bak/'
}
restore_raft() { # <node>
    vol_sh "$(node_image "$1")" "$(raft_volume "$1")" "$BAK_PREFIX-$1" 'rm -rf /raft/* /raft/.[!.]* 2>/dev/null; cp -a /bak/. /raft/'
}
# Number of lines of one node's log containing the fixed text.
node_log_count() { logs_of "$1" | grep -cF -- "$2"; }
# A node that is up and answers /replica 200 (never the primary).
pick_replica() {
    local n
    for n in "${NODES[@]}"; do
        [ "$(ident_code "$n" replica)" = 200 ] && { echo "$n"; return 0; }
    done
    return 1
}
wait_exit() { # <node> <timeout seconds>
    local start=$SECONDS
    while [ "$(docker inspect -f '{{.State.Running}}' "$(ident_c "$1")" 2>/dev/null)" = true ]; do
        [ $((SECONDS - start)) -ge "$2" ] && return 1
        sleep 1
    done
    return 0
}
# The other nodes still serve: running, one primary among them, and the
# others replicas (the cluster is ready minus the stopped node).
others_serve() { # <excluded node>
    local n primaries=0 replicas=0 want=$((IDENT_NODES - 2))
    for n in "${NODES[@]}"; do
        [ "$n" = "$1" ] && continue
        [ "$(docker inspect -f '{{.State.Running}}' "$(ident_c "$n")" 2>/dev/null)" = true ] || return 1
        [ "$(ident_code "$n" primary)" = 200 ] && primaries=$((primaries + 1))
        [ "$(ident_code "$n" replica)" = 200 ] && replicas=$((replicas + 1))
    done
    [ "$primaries" = 1 ] && [ "$replicas" = "$want" ]
}
# Stop <victim>, run the <mutate> function (its raft volume is free), start it
# and expect it to exit non-zero with <text> in its log. Then restore its
# original raft volume and start it again: that normal restart must pass.
refusal_case() { # <label> <victim> <mutate function> <fixed log text> [<check function run on the stopped node's volume>]
    local label="$1" victim="$2" mutate="$3" text="$4" check="${5:-}" c code before_lines logged
    c=$(ident_c "$victim")
    log_info "(d) $label: $c"
    # Preconditions: the cluster is healthy, the refusal text is not in the log yet.
    if ! wait_ready 150; then invalid "$label: the cluster is not ready before the case"; return 1; fi
    assert_eq "0" "$(node_log_count "$victim" "$text")" "$label: precondition, the refusal text is not in $c's log yet"
    before_lines=$(identity_lines "$victim")
    docker stop -t 20 "$c" > /dev/null
    # Back up the stopped node's volume (the copy to restore afterwards).
    backup_raft "$victim" || { invalid "$label: cannot back up the raft volume of $c"; docker start "$c" > /dev/null; return 1; }
    if ! "$mutate" "$victim"; then
        invalid "$label: the mutation of the raft volume failed"
        restore_raft "$victim"; docker start "$c" > /dev/null
        return 1
    fi
    docker start "$c" > /dev/null
    if ! wait_exit "$victim" 120; then
        invalid "$label: $c is still running 120 s after the start (it should refuse and exit)"
        docker stop -t 20 "$c" > /dev/null
    fi
    code=$(docker inspect -f '{{.State.ExitCode}}' "$c")
    assert_eq "false" "$(docker inspect -f '{{.State.Running}}' "$c")" "$label: $c exited"
    assert_ne "0" "$code" "$label: $c exit code is not 0"
    # The node really started again before it refused.
    assert_eq "$((before_lines + 1))" "$(identity_lines "$victim")" "$label: $c started once more (new 'Raft node identity' line)"
    logged=$(node_log_count "$victim" "$text")
    # Once as the log line and, for a refusal that ends main with an error, once more as the process error.
    assert_ne "0" "$logged" "$label: $c logged the refusal"
    if [ -n "$check" ]; then "$check" "$victim"; fi
    # The other nodes keep serving without it.
    local deadline=$((SECONDS + 60)) serving=no
    while [ $SECONDS -lt $deadline ]; do
        others_serve "$victim" && { serving=yes; break; }
        sleep 2
    done
    assert_eq "yes" "$serving" "$label: the other nodes keep serving"
    # Negative control: with its own raft volume back, the same node starts and joins.
    restore_raft "$victim"
    docker start "$c" > /dev/null
    if ! wait_ready 180; then invalid "$label: the cluster is not ready after restoring $c"; return 1; fi
    assert_eq "$logged" "$(node_log_count "$victim" "$text")" "$label: negative control, the normal restart added no refusal"
    assert_same_identities "after the $label case"
}
# After the wipe case: the node that refused made a new node_id and adopted no cluster id.
check_wiped_volume() { # <node>
    local got i
    i=$(node_index "$1")
    got=$(vol_identity "$(raft_volume "$1")" "$(node_image "$1")")
    assert_ne "${ID0[$i]}" "${got%% *}" "lost data directory: the new WAL has a new node_id"
    assert_eq "none" "${got#* }" "lost data directory: the node recorded no cluster_id (it adopted nothing)"
}
mutate_wipe() { # <node>
    vol_sh "$(node_image "$1")" "$(raft_volume "$1")" "$BAK_PREFIX-$1" 'rm -rf /raft/* /raft/.[!.]*'
}
# The WAL with the cluster id changed (first byte inverted) and the CRC redone.
mutate_foreign_cluster() { # <node>
    local img vol tmp
    img=$(node_image "$1"); vol=$(raft_volume "$1"); tmp=$(mktemp)
    docker run --rm --entrypoint cat -v "$vol:/raft:ro" "$img" /raft/raft_log.wal > "$tmp" || return 1
    python3 - "$tmp" <<'PY' || return 1
import struct, sys, zlib
path = sys.argv[1]
b = bytearray(open(path, 'rb').read())
def record(off):
    assert b[off:off + 2] == b'RA', 'no record at %d' % off
    rtype, length = b[off + 2], struct.unpack_from('<I', b, off + 3)[0]
    return rtype, off + 7, length
def redo(off):
    rtype, start, length = record(off)
    crc = zlib.crc32(bytes([rtype]) + struct.pack('<I', length) + bytes(b[start:start + length]))
    struct.pack_into('<I', b, start + length, crc)
    return start + length + 4
rtype, start, length = record(0)
assert rtype == 4
if b[start + 12] == 1:            # the Header holds the cluster id
    b[start + 13] ^= 0xFF
    redo(0)
else:                             # an Identity record follows the Header
    nxt = redo(0)
    rtype, start, length = record(nxt)
    assert rtype == 5 and length == 16
    b[start] ^= 0xFF
    redo(nxt)
open(path, 'wb').write(b)
PY
    docker run --rm -i --entrypoint sh -v "$vol:/raft" "$img" -c 'cat > /raft/raft_log.wal' < "$tmp" || return 1
    rm -f "$tmp"
    # Precondition of the case: the volume now holds the same node id and a different cluster id.
    local got
    got=$(vol_identity "$vol" "$img")
    [ "${got%% *}" = "${ID0[$(node_index "$1")]}" ] && [ "${got#* }" != "${CL0[$(node_index "$1")]}" ] && [ "${got#* }" != INVALID ]
}
# Stop <victim>, wipe its raft volume, start it and expect it to wait to be
# added: still running, the waiting text and the command in its log, no cluster
# id, not the primary, no raft_role, no initialization. Then restore its
# original raft volume and start it again: that normal restart must pass.
wait_for_add_case() { # <victim>
    local victim="$1" c wait_text="is not a member; waiting to be added" init_text="Won initialization race"
    local deadline waiting=no node_json
    c=$(ident_c "$victim")
    log_info "(d) lost data directory: $c waits to be added"
    if ! wait_ready 150; then invalid "lost data directory: the cluster is not ready before the case"; return 1; fi
    assert_eq "0" "$(node_log_count "$victim" "$wait_text")" "lost data directory: precondition, the waiting text is not in $c's log yet"
    local before_lines init_before
    before_lines=$(identity_lines "$victim")
    init_before=$(node_log_count "$victim" "$init_text")
    docker stop -t 20 "$c" > /dev/null
    backup_raft "$victim" || { invalid "lost data directory: cannot back up the raft volume of $c"; docker start "$c" > /dev/null; return 1; }
    if ! mutate_wipe "$victim"; then
        invalid "lost data directory: the wipe of the raft volume failed"
        restore_raft "$victim"; docker start "$c" > /dev/null
        return 1
    fi
    docker start "$c" > /dev/null
    deadline=$((SECONDS + 120))
    while [ $SECONDS -lt $deadline ]; do
        [ "$(node_log_count "$victim" "$wait_text")" != 0 ] && { waiting=yes; break; }
        sleep 2
    done
    assert_eq "yes" "$waiting" "lost data directory: $c logged that it waits to be added"
    assert_eq "$((before_lines + 1))" "$(identity_lines "$victim")" "lost data directory: $c started once more (new 'Raft node identity' line)"
    # It keeps running (the old behaviour was an exit with a non-zero code).
    sleep 20
    assert_eq "true" "$(docker inspect -f '{{.State.Running}}' "$c")" "lost data directory: $c is still running 20 s later"
    assert_ne "0" "$(node_log_count "$victim" "pg-ha-ctl member add --name $victim --addr ")" "lost data directory: the log has the member add command with this node's name"
    check_wiped_volume "$victim"
    # The REST API starts after the 30 s readiness wait of the first bootstrap.
    node_json=""
    deadline=$((SECONDS + 60))
    while [ $SECONDS -lt $deadline ]; do
        node_json=$(curl "${CURL_OPTS[@]}" -m 3 -s "$(ident_url "$victim")/node")
        [ -n "$node_json" ] && break
        sleep 2
    done
    assert_contains "$node_json" '"raft_role":null' "lost data directory: /node has raft_role null"
    assert_ne "200" "$(ident_code "$victim" primary)" "lost data directory: $c is not the primary"
    assert_eq "$init_before" "$(node_log_count "$victim" "$init_text")" "lost data directory: $c ran no initialization"
    local serving=no
    deadline=$((SECONDS + 60))
    while [ $SECONDS -lt $deadline ]; do
        others_serve "$victim" && { serving=yes; break; }
        sleep 2
    done
    assert_eq "yes" "$serving" "lost data directory: the other nodes keep serving"
    # Negative control: with its own raft volume back, the same node starts and joins.
    local waits
    waits=$(node_log_count "$victim" "$wait_text")
    docker stop -t 20 "$c" > /dev/null
    restore_raft "$victim"
    docker start "$c" > /dev/null
    if ! wait_ready 180; then invalid "lost data directory: the cluster is not ready after restoring $c"; return 1; fi
    assert_eq "$waits" "$(node_log_count "$victim" "$wait_text")" "lost data directory: negative control, the normal restart added no waiting line"
    assert_same_identities "after the lost data directory case"
}
node_index() { local i; for i in $(seq 0 $((IDENT_NODES - 1))); do [ "${NODES[$i]}" = "$1" ] && echo "$i"; done; }
# Another node's raft directory copied over this node's volume (cp -a keeps the owner).
COPY_SOURCE=""
mutate_copy_of_other_node() { # <node>
    vol_sh "$(node_image "$1")" "$(raft_volume "$1")" "$BAK_PREFIX-$COPY_SOURCE" 'rm -rf /raft/* /raft/.[!.]*; cp -a /bak/. /raft/'
}
test_refusals() {
    log_info "(d) lost data directory (waits to be added), another cluster's WAL, a copied directory"
    if ! command -v python3 > /dev/null; then invalid "python3 is needed on the host to build the foreign-cluster WAL"; return 1; fi
    # Negative control of the helpers: the volume reader sees the identity the running node has.
    local v n
    n=$(pick_replica) || { invalid "no replica to use as the victim"; return 1; }
    docker stop -t 20 "$(ident_c "$n")" > /dev/null
    assert_eq "${ID0[$(node_index "$n")]} ${CL0[$(node_index "$n")]}" "$(vol_identity "$(raft_volume "$n")" "$(node_image "$n")")" \
        "negative control: the volume reader returns the identity the node had"
    docker start "$(ident_c "$n")" > /dev/null
    if ! wait_ready 180; then invalid "the cluster is not ready after the reader check"; return 1; fi

    # 1. data directory lost: the node waits to be added
    n=$(pick_replica) || { invalid "no replica to use as the victim"; return 1; }
    wait_for_add_case "$n" || return 1
    # 2. another cluster's WAL
    n=$(pick_replica) || { invalid "no replica to use as the victim"; return 1; }
    refusal_case "another cluster's raft volume" "$n" mutate_foreign_cluster \
        "refusing to start. Point raft.data_dir at the right directory or rebuild this node" || return 1

    # 3. a copy of another node's raft directory
    n=$(pick_replica) || { invalid "no replica to use as the victim"; return 1; }
    for v in "${NODES[@]}"; do [ "$v" != "$n" ] && { COPY_SOURCE="$v"; break; }; done
    backup_raft "$COPY_SOURCE" || { invalid "cannot back up the source node's raft volume"; return 1; }
    refusal_case "a copy of another node's raft directory" "$n" mutate_copy_of_other_node \
        "membership lists node ${ID0[$(node_index "$COPY_SOURCE")]} at " || return 1
    assert_ne "0" "$(node_log_count "$n" "changing a node's address is not supported yet")" \
        "the copied-directory refusal is the address check"
    return 0
}
cleanup_refusals() { for n in "${NODES[@]}"; do docker volume rm -f "$BAK_PREFIX-$n" > /dev/null 2>&1; done; }

log_section "TEST: node identity ($IDENT_NODES nodes)"
if test_preconditions; then
    test_identities
    if test_one_bootstrap; then
        test_restarts
        test_refusals
        cleanup_refusals
    fi
fi
print_results
