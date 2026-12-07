#!/bin/bash
# tests/e2e/test_soak.sh — long-running soak test with random fault injection.
#
# Runs a writer (ledger of acknowledged ids) and a reader through the proxies and
# a dual-primary sampler, while one random fault at a time hits the cluster and
# the cluster is given a bounded time to recover. At the end every acknowledged
# id is read from the final primary. Meant to be run for hours (overnight) before
# a release; it is NOT part of the default suite (run it by name: `soak`).
#
# Faults (one at a time, drawn from a shuffled bag so a long run covers all of them):
#   kill_primary_pm / kill_replica_pm          kill -9 of the postmaster
#   dockerkill_primary / dockerkill_replica    docker kill, docker start after 5-25 s
#   pause_primary / pause_replica              docker pause longer than the lease
#   sigstop_primary_long / sigstop_replica_long  SIGSTOP of the postmaster longer than the lease
#   sigstop_primary_short                      SIGSTOP shorter than the lease (no failover expected)
#   switchover                                 POST /switchover
#   partition_primary                          docker network disconnect / connect
# Why these: they exercise the hang classes found with a frozen postmaster or
# container: PostgreSQL calls without a timeout blocking the HA loop, proxy
# sessions kept on a vanished backend, a proxy session task spinning on a closed
# channel, no TCP keepalive, and a fence whose `pg_ctl stop` blocks on a frozen
# postmaster.
#
# Verdict:
#   FAIL     an acknowledged id is missing from the final primary; a sample saw two
#            nodes answering /primary 200 or two writable PostgreSQLs; a fault
#            did not recover within its bound; backend connections or idle
#            sessions leak; pg-ha CPU spins; a container was started again outside the faults
#            that restart it (docker kill); the writer stopped acknowledging after a fault or
#            at the end
#   INVALID  a precondition failed (cluster not healthy at the start, a probe that
#            returned nothing, too few samples or acknowledged ids): the checks
#            would not mean anything. INVALID is never a pass.
#   PASS     none of the above.
# Exit code of this script run directly: 0 PASS, 1 FAIL, 2 usage, 3 INVALID. run_tests.sh maps any
# non-zero code to 1, so through the runner read the verdict from the summary. Summary: <results dir>/summary.md and summary.json.
#
# Environment (defaults in brackets):
#   SOAK_DURATION [30m]        how long to inject faults: 90s, 30m, 8h, or plain seconds
#   SOAK_SEED [epoch seconds]  seeds the choice of faults and the pauses; printed so a run can be repeated
#                              (the timing of the cluster itself is not repeatable)
#   SOAK_FAULT_MIN/MAX [30/120] seconds of quiet between a recovered fault and the next one
#   SOAK_NODES [3]             3 (docker-compose.yml) or 5 (docker-compose.5node.yml, started by hand)
#   SYNC_MODE []               async|sync|quorum; empty keeps the cluster's current mode
#   SOAK_FAULTS []             comma-separated subset of the fault names above
#   SOAK_LONG_FREEZE [30]      seconds of a "longer than the lease" freeze (lease = ttl - safety margin = 10 s
#                              with the dev cluster's ttl 15; the lock itself expires after 15 s)
#   SOAK_SHORT_FREEZE [3]      seconds of the short SIGSTOP
#   SOAK_FAILOVER_BOUND [90]   seconds from the fault to a new healthy primary
#   SOAK_SETTLE_BOUND [300]    seconds from the end of the fault to a healthy cluster again
#   SOAK_RES_INTERVAL [30]     seconds between resource samples
#   SOAK_CPU_THRESHOLD [80]    pg-ha CPU percent of one core that counts as busy
#   SOAK_CPU_SPIN_SAMPLES [8]  consecutive busy samples of one node that count as a spin
#   SOAK_CONN_MAX [100]        ceiling for the test's backend connections on the primary
#   SOAK_READER_STALE [120]    the reader fails the run if its last ok read is older than this (seconds) at the end
#   SOAK_WRITE_GAP_MAX [SOAK_FAILOVER_BOUND+60]  longest time without an acknowledged write from the start of a
#                              fault until this long after it ended (seconds)
#   SOAK_WRITER_STALE [60]     the writer fails the run if its last ack is older than this (seconds) at the end
#   SOAK_IDLE_MAX [600]        a test session idle on the primary longer than this (seconds) is a leak
#   SOAK_RESULTS_DIR [/tmp/pg-ha-soak]  never inside the repository
#   SOAK_SELFTEST [0]          1: negative control. Injects a missing id, a second primary, a recovery that
#                              overran its bound, a CPU spin, a connection leak, a container restart, a writer
#                              that stopped acknowledging and a reader outage into a COPY of the recorded
#                              data and requires the checker to FAIL on each; other copies with too little
#                              data must come out INVALID. The real run's verdict is printed separately and
#                              decides the exit code unless a defect was missed (exit 1).
#                              SOAK_DURATION defaults to 3m.
# Usage (--no-teardown is required: without it the runner ends with `docker compose down -v`
# and deletes the cluster and its volumes):
#   make up
#   SOAK_DURATION=8h SYNC_MODE=quorum ./tests/e2e/run_tests.sh --no-build --no-setup --no-teardown soak
#   SOAK_NODES=5 SOAK_DURATION=8h ./tests/e2e/run_tests.sh --no-build --no-setup --no-teardown soak   # 5-node file up first
#   SOAK_SELFTEST=1 ./tests/e2e/run_tests.sh --no-build --no-setup --no-teardown soak
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"

SOAK_SELFTEST="${SOAK_SELFTEST:-0}"
if [ "$SOAK_SELFTEST" = 1 ]; then SOAK_DURATION="${SOAK_DURATION:-3m}"; else SOAK_DURATION="${SOAK_DURATION:-30m}"; fi
SOAK_SEED="${SOAK_SEED:-$(date +%s)}"
SOAK_FAULT_MIN="${SOAK_FAULT_MIN:-30}"
SOAK_FAULT_MAX="${SOAK_FAULT_MAX:-120}"
SOAK_NODES="${SOAK_NODES:-3}"
SOAK_FAULTS="${SOAK_FAULTS:-}"
SOAK_LONG_FREEZE="${SOAK_LONG_FREEZE:-30}"
SOAK_SHORT_FREEZE="${SOAK_SHORT_FREEZE:-3}"
SOAK_FAILOVER_BOUND="${SOAK_FAILOVER_BOUND:-90}"
SOAK_SETTLE_BOUND="${SOAK_SETTLE_BOUND:-300}"
SOAK_RES_INTERVAL="${SOAK_RES_INTERVAL:-30}"
SOAK_CPU_THRESHOLD="${SOAK_CPU_THRESHOLD:-80}"
SOAK_CPU_SPIN_SAMPLES="${SOAK_CPU_SPIN_SAMPLES:-8}"
SOAK_CONN_MAX="${SOAK_CONN_MAX:-100}"
SOAK_IDLE_MAX="${SOAK_IDLE_MAX:-600}"
SOAK_READER_STALE="${SOAK_READER_STALE:-120}"
SOAK_WRITE_GAP_MAX="${SOAK_WRITE_GAP_MAX:-$((SOAK_FAILOVER_BOUND + 60))}"
SOAK_WRITER_STALE="${SOAK_WRITER_STALE:-60}"
SOAK_RESULTS_DIR="${SOAK_RESULTS_DIR:-/tmp/pg-ha-soak}"
SYNC_MODE="${SYNC_MODE:-}"
ALL_FAULTS="kill_primary_pm kill_replica_pm dockerkill_primary dockerkill_replica pause_primary pause_replica sigstop_primary_long sigstop_replica_long sigstop_primary_short switchover partition_primary"

usage_error() { echo "test_soak.sh: $*" >&2; exit 2; }

soak_seconds() { # 90s | 30m | 8h | 120 -> seconds (empty on a bad value)
    [[ "$1" =~ ^[0-9]+[smh]?$ ]] || { echo ""; return; }
    case "$1" in
        *s) echo "${1%s}" ;;
        *m) echo $(( ${1%m} * 60 )) ;;
        *h) echo $(( ${1%h} * 3600 )) ;;
        *) echo "$1" ;;
    esac
}
DURATION_S=$(soak_seconds "$SOAK_DURATION")
case "$DURATION_S" in ""|*[!0-9]*) usage_error "invalid SOAK_DURATION='$SOAK_DURATION' (use 90s, 30m, 8h or seconds)" ;; esac
case "$SOAK_SEED" in ""|*[!0-9]*) usage_error "SOAK_SEED must be a number" ;; esac
case "$SYNC_MODE" in ""|async|sync|quorum) ;; *) usage_error "invalid SYNC_MODE='$SYNC_MODE' (async|sync|quorum)" ;; esac
case "$SOAK_SELFTEST" in 0|1) ;; *) usage_error "SOAK_SELFTEST must be 0 or 1" ;; esac
e2e_set_topology "$SOAK_NODES" || usage_error "SOAK_NODES must be 3 or 5"
[ "$SOAK_FAULT_MIN" -le "$SOAK_FAULT_MAX" ] 2>/dev/null || usage_error "SOAK_FAULT_MIN must be <= SOAK_FAULT_MAX (numbers)"
FAULT_LIST=""
if [ -n "$SOAK_FAULTS" ]; then
    for f in $(echo "$SOAK_FAULTS" | tr ',' ' '); do
        case " $ALL_FAULTS " in *" $f "*) FAULT_LIST="$FAULT_LIST $f" ;; *) usage_error "unknown fault '$f' in SOAK_FAULTS" ;; esac
    done
else
    FAULT_LIST="$ALL_FAULTS"
fi
for tool in docker curl jq psql perl awk; do
    command -v "$tool" > /dev/null 2>&1 || usage_error "missing tool: $tool"
done

case "$SOAK_RESULTS_DIR" in /*) RAW_RESULTS="$SOAK_RESULTS_DIR" ;; *) RAW_RESULTS="$PWD/$SOAK_RESULTS_DIR" ;; esac
case "$RAW_RESULTS" in
    "$E2E_REPO_ROOT"|"$E2E_REPO_ROOT"/*) usage_error "SOAK_RESULTS_DIR must be outside the repository ($E2E_REPO_ROOT)" ;;
esac
mkdir -p "$SOAK_RESULTS_DIR" || usage_error "cannot create SOAK_RESULTS_DIR=$SOAK_RESULTS_DIR"
RESULTS_ABS="$(cd "$SOAK_RESULTS_DIR" && pwd)"
case "$RESULTS_ABS" in
    "$E2E_REPO_ROOT"|"$E2E_REPO_ROOT"/*) usage_error "SOAK_RESULTS_DIR must be outside the repository ($E2E_REPO_ROOT)" ;;
esac
D="$RESULTS_ABS/soak-$(date -u +%Y%m%dT%H%M%SZ)-seed$SOAK_SEED"
mkdir -p "$D" || usage_error "cannot create $D"

WRITER_PID=""; READER_PID=""; RES_PID=""
SOAK_NET=""
SOAK_MODE="async"
SOAK_T_PRIMARY=""; SOAK_NEW_PRIMARY=""; SOAK_FO_ERR=""; SOAK_HEALTHY_T=""
T_START=0

soak_log() { echo "[$(e2e_iso "$(e2e_now)")] $*"; }
soak_elapsed() { awk -v a="$1" -v b="$(e2e_now)" 'BEGIN {printf "%.1f", b - a}'; }
soak_ge() { awk -v a="$1" -v b="$2" 'BEGIN {exit !(a >= b)}'; }
soak_rand() { # <lo> <hi>: sets REPLY. Not for $(...): a subshell would not advance RANDOM.
    REPLY=$(( $1 + RANDOM % ($2 - $1 + 1) ))
}

# ── cluster state ──
soak_primary() { # the only node answering /primary 200, else empty
    local n found="" c=0
    for n in "${E2E_NODES[@]}"; do
        [ "$(e2e_code "$n" primary 2)" = 200 ] || continue
        c=$((c + 1)); found=$n
    done
    [ "$c" = 1 ] && echo "$found"
    return 0
}
soak_replicas() { # nodes answering /replica 200
    local n
    for n in "${E2E_NODES[@]}"; do
        [ "$(e2e_code "$n" replica 2)" = 200 ] && echo "$n"
    done
}
soak_healthy() { # one writable primary, every other node a replica, quorum settled, a write works
    local p n
    for n in "${E2E_NODES[@]}"; do e2e_running "$n" || return 1; done
    p=$(soak_primary)
    [ -n "$p" ] || return 1
    [ "$(e2e_pg_state "$p")" = w ] || return 1
    for n in "${E2E_NODES[@]}"; do
        [ "$n" = "$p" ] && continue
        [ "$(e2e_code "$n" replica 2)" = 200 ] || return 1
    done
    if [ "$SOAK_MODE" = quorum ]; then
        [ "$(e2e_get "$p" cluster | jq -r --argjson want $((E2E_NODE_COUNT - 1)) \
            'if (.sync.kind == "quorum" and .sync.settled == true and ((.sync.voters | length) >= $want)) then "settled" else "waiting" end' 2>/dev/null)" = settled ] || return 1
    fi
    [ -n "$(e2e_dpsql "$p" 'insert into soak_probe default values returning id')" ] || return 1
    return 0
}
soak_wait_healthy() { # <bound seconds>: sets SOAK_HEALTHY_T (seconds waited)
    local bound="$1" t0
    t0=$(e2e_now)
    while :; do
        if soak_healthy; then SOAK_HEALTHY_T=$(soak_elapsed "$t0"); return 0; fi
        SOAK_HEALTHY_T=$(soak_elapsed "$t0")
        soak_ge "$SOAK_HEALTHY_T" "$bound" && return 1
        sleep 2
    done
}

# ── undoing faults ──
soak_pm_pid() { docker exec "$(e2e_container "$1")" head -n 1 "$E2E_PGDATA/postmaster.pid" 2>/dev/null | tr -d '[:space:]'; }
soak_net_ensure() { # <node>: reconnect to the cluster network when it was cut off
    local n="$1" c a ip args=()
    c=$(e2e_container "$n")
    [ -n "$SOAK_NET" ] || return 0
    [ "$(docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null)" = true ] || return 0
    docker network inspect "$SOAK_NET" -f '{{range .Containers}}{{.Name}}{{"\n"}}{{end}}' 2>/dev/null | grep -qx "$c" && return 0
    for a in $(cat "$D/alias.$n" 2>/dev/null); do args+=(--alias "$a"); done
    ip=$(cat "$D/ip.$n" 2>/dev/null)
    [ -n "$ip" ] && args+=(--ip "$ip")
    docker network connect ${args[@]+"${args[@]}"} "$SOAK_NET" "$c" > /dev/null 2>&1
}
soak_release_unpause() { docker unpause "$(e2e_container "$1")" > /dev/null 2>&1; }
soak_release_start() { docker start "$(e2e_container "$1")" > /dev/null 2>&1; }
soak_release_cont() { # <node:pid>
    docker exec "$(e2e_container "${1%%:*}")" kill -CONT "${1##*:}" > /dev/null 2>&1
}
soak_release_reconnect() { soak_net_ensure "$1"; }
soak_restore_all() { # undo whatever a fault left behind (also used on exit)
    local n c
    for n in "${E2E_NODES[@]}"; do
        c=$(e2e_container "$n")
        [ "$(docker inspect -f '{{.State.Paused}}' "$c" 2>/dev/null)" = true ] && docker unpause "$c" > /dev/null 2>&1
        [ "$(docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null)" = true ] || docker start "$c" > /dev/null 2>&1
        docker exec "$c" sh -c "kill -CONT \$(head -n 1 $E2E_PGDATA/postmaster.pid) 2>/dev/null" > /dev/null 2>&1
        soak_net_ensure "$n"
    done
}
soak_cleanup() {
    touch "$D/writer.stop" "$D/res.stop" "$D/sampler.stop"
    local p
    for p in $WRITER_PID $READER_PID $RES_PID $E2E_SAMPLER_PID; do kill "$p" 2>/dev/null; done
    soak_restore_all
}
trap 'soak_cleanup' EXIT
trap 'soak_log "interrupted"; exit 130' INT TERM

soak_invalid() { # <reason>: a precondition failed
    log_fail "INVALID: $* (the checks would not mean anything)"
    {
        echo "# pg-ha soak test: INVALID"
        echo
        echo "Seed $SOAK_SEED, $SOAK_NODES nodes. Reason: $*"
    } > "$D/summary.md"
    jq -n --arg reason "$*" --argjson seed "$SOAK_SEED" '{verdict: "INVALID", seed: $seed, reason: $reason}' > "$D/summary.json"
    log_info "results: $D"
    exit 3
}

# ── failover measurement ──
# Phase A: the old primary stops answering /primary 200. Phase B: exactly one node
# answers /primary 200 and its PostgreSQL is writable. Both happen after the fault.
# An optional release (unpause, start, SIGCONT, reconnect) runs once <release_after>
# seconds have passed; the call returns when phase B is seen and the release is done.
# Sets SOAK_T_PRIMARY (seconds from <t0>), SOAK_NEW_PRIMARY, SOAK_FO_ERR.
soak_wait_failover() { # <old node> <t0> <bound> [release_after release_fn release_arg]
    local old="$1" t0="$2" bound="$3" rel_after="${4:-0}" rel_fn="${5:-}" rel_arg="${6:-}"
    local lost=0 released=0 el p
    [ -z "$rel_fn" ] && released=1
    SOAK_T_PRIMARY=""; SOAK_NEW_PRIMARY=""; SOAK_FO_ERR=""
    while :; do
        el=$(soak_elapsed "$t0")
        if [ "$released" = 0 ] && soak_ge "$el" "$rel_after"; then "$rel_fn" "$rel_arg"; released=1; fi
        if [ "$lost" = 0 ] && [ "$(e2e_code "$old" primary 2)" != 200 ]; then lost=1; fi
        # A primary that releases the lock and wins it again between two polls is a
        # valid recovery; the timeline bump (a promotion happened) proves it.
        if [ "$lost" = 0 ] && [ -n "$SOAK_TL0" ]; then
            p=$(soak_primary)
            if [ -n "$p" ] && [ "$(e2e_get "$p" node | jq -r '.timeline // empty' 2>/dev/null)" -gt "$SOAK_TL0" ] 2>/dev/null; then lost=1; fi
        fi
        if [ "$lost" = 1 ] && [ -z "$SOAK_T_PRIMARY" ]; then
            p=$(soak_primary)
            if [ -n "$p" ] && [ "$(e2e_pg_state "$p")" = w ]; then
                SOAK_T_PRIMARY=$(soak_elapsed "$t0"); SOAK_NEW_PRIMARY=$p
            fi
        fi
        if [ -n "$SOAK_T_PRIMARY" ] && [ "$released" = 1 ]; then return 0; fi
        if soak_ge "$el" "$bound"; then
            [ "$released" = 0 ] && "$rel_fn" "$rel_arg"
            if [ "$lost" = 0 ]; then
                SOAK_FO_ERR="$old still answered /primary 200 ${bound}s after the fault"
            else
                SOAK_FO_ERR="no new healthy primary within ${bound}s"
            fi
            return 1
        fi
        sleep 1
    done
}

# ── faults ──
SOAK_BAG=()
SOAK_TL0=
soak_next_fault() { # sets REPLY: draws from a shuffled bag, refilled when empty
    local i n=0 idx rest=()
    if [ "${#SOAK_BAG[@]}" = 0 ]; then
        for i in $FAULT_LIST; do SOAK_BAG+=("$i"); done
    fi
    idx=$(( RANDOM % ${#SOAK_BAG[@]} ))
    REPLY="${SOAK_BAG[$idx]}"
    for i in "${SOAK_BAG[@]}"; do
        [ "$n" != "$idx" ] && rest+=("$i")
        n=$((n + 1))
    done
    SOAK_BAG=(${rest[@]+"${rest[@]}"})
}
soak_pick_replica() { # sets REPLY to a random replica (empty if none)
    local list=() n
    for n in $(soak_replicas); do list+=("$n"); done
    if [ "${#list[@]}" = 0 ]; then REPLY=""; return; fi
    REPLY="${list[$((RANDOM % ${#list[@]}))]}"
}
soak_kill_pm() { # <node>
    local pid
    pid=$(soak_pm_pid "$1")
    [ -n "$pid" ] || return 1
    docker exec "$(e2e_container "$1")" kill -9 "$pid"
}
soak_sigstop() { # <node>: sets SOAK_STOPPED to node:pid
    local pid
    pid=$(soak_pm_pid "$1")
    SOAK_STOPPED=""
    [ -n "$pid" ] || return 1
    docker exec "$(e2e_container "$1")" kill -STOP "$pid" && SOAK_STOPPED="$1:$pid"
}
soak_switchover_candidate() { # sets REPLY: a replica that can take a switchover now
    local i n
    for i in $(seq 1 30); do
        for n in $(soak_replicas); do
            if [ "$SOAK_MODE" = async ] || [ "$(e2e_code "$n" sync 2)" = 200 ]; then REPLY="$n"; return 0; fi
        done
        sleep 2
    done
    REPLY=""; return 1
}

# Runs one fault and records a row in faults.tsv. Columns:
# idx type target start end failover_expected t_primary t_healthy settle status note
FAULT_IDX=0
SOAK_ABORT=0
soak_fault() { # <type>
    local type="$1" p r t0 status=ok note="" fo=no target="" down cand cnode code
    FAULT_IDX=$((FAULT_IDX + 1))
    # The quiet period must have kept the cluster healthy; if it did not, that is a finding.
    if ! soak_wait_healthy "$SOAK_SETTLE_BOUND"; then
        printf '%s\t%s\t-\t%s\t%s\t-\t-\t-\t-\tFAIL\tcluster not healthy before the fault (after the quiet period)\n' "$FAULT_IDX" "$type" "$(e2e_now)" "$(e2e_now)" >> "$D/faults.tsv"
        SOAK_ABORT=1; return
    fi
    p=$(soak_primary)
    if [ -z "$p" ]; then
        printf '%s\t%s\t-\t%s\t%s\t-\t-\t-\t-\tFAIL\tno single primary before the fault\n' "$FAULT_IDX" "$type" "$(e2e_now)" "$(e2e_now)" >> "$D/faults.tsv"
        SOAK_ABORT=1; return
    fi
    soak_pick_replica; r="$REPLY"
    SOAK_TL0=$(e2e_get "$p" node | jq -r '.timeline // empty' 2>/dev/null)
    case "$type" in
        *replica*) [ -n "$r" ] || { printf '%s\t%s\t-\t%s\t%s\t-\t-\t-\t-\tINVALID\tno replica before the fault\n' "$FAULT_IDX" "$type" "$(e2e_now)" "$(e2e_now)" >> "$D/faults.tsv"; return; } ;;
    esac
    SOAK_T_PRIMARY=""; SOAK_FO_ERR=""
    t0=$(e2e_now)
    soak_log "fault #$FAULT_IDX $type (primary $p${r:+, replica $r})"
    case "$type" in
        kill_primary_pm)
            target=$p; fo=yes
            soak_kill_pm "$p" || { status=INVALID; note="no postmaster pid on $p"; }
            [ "$status" = ok ] && { soak_wait_failover "$p" "$t0" "$SOAK_FAILOVER_BOUND" || { status=FAIL; note="$SOAK_FO_ERR"; }; }
            ;;
        kill_replica_pm)
            target=$r
            soak_kill_pm "$r" || { status=INVALID; note="no postmaster pid on $r"; }
            ;;
        dockerkill_primary)
            target=$p; fo=yes; soak_rand 5 25; down=$REPLY
            docker kill "$(e2e_container "$p")" > /dev/null 2>&1 || { status=INVALID; note="docker kill failed"; }
            [ "$status" = ok ] && { soak_wait_failover "$p" "$t0" "$SOAK_FAILOVER_BOUND" "$down" soak_release_start "$p" || { status=FAIL; note="$SOAK_FO_ERR (down ${down}s)"; }; }
            ;;
        dockerkill_replica)
            target=$r; soak_rand 5 25; down=$REPLY
            docker kill "$(e2e_container "$r")" > /dev/null 2>&1 || { status=INVALID; note="docker kill failed"; }
            sleep "$down"; soak_release_start "$r"
            ;;
        pause_primary)
            target=$p; fo=yes
            docker pause "$(e2e_container "$p")" > /dev/null 2>&1 || { status=INVALID; note="docker pause failed"; }
            [ "$status" = ok ] && { soak_wait_failover "$p" "$t0" "$SOAK_FAILOVER_BOUND" "$SOAK_LONG_FREEZE" soak_release_unpause "$p" || { status=FAIL; note="$SOAK_FO_ERR"; }; }
            ;;
        pause_replica)
            target=$r
            docker pause "$(e2e_container "$r")" > /dev/null 2>&1 || { status=INVALID; note="docker pause failed"; }
            sleep "$SOAK_LONG_FREEZE"; soak_release_unpause "$r"
            ;;
        sigstop_primary_long)
            target=$p; fo=yes
            soak_sigstop "$p" || { status=INVALID; note="SIGSTOP failed on $p"; }
            [ "$status" = ok ] && { soak_wait_failover "$p" "$t0" "$SOAK_FAILOVER_BOUND" "$SOAK_LONG_FREEZE" soak_release_cont "$SOAK_STOPPED" || { status=FAIL; note="$SOAK_FO_ERR"; }; }
            ;;
        sigstop_replica_long)
            target=$r
            soak_sigstop "$r" || { status=INVALID; note="SIGSTOP failed on $r"; }
            sleep "$SOAK_LONG_FREEZE"; [ -n "$SOAK_STOPPED" ] && soak_release_cont "$SOAK_STOPPED"
            ;;
        sigstop_primary_short)
            target=$p
            soak_sigstop "$p" || { status=INVALID; note="SIGSTOP failed on $p"; }
            sleep "$SOAK_SHORT_FREEZE"; [ -n "$SOAK_STOPPED" ] && soak_release_cont "$SOAK_STOPPED"
            ;;
        switchover)
            target=$p; fo=yes
            if soak_switchover_candidate; then
                cnode="$REPLY"
                cand=$(e2e_get "$cnode" node | jq -r '.name // empty' 2>/dev/null)
                code=$(curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 15 -o /dev/null -w '%{http_code}' -X POST \
                    -H 'Content-Type: application/json' -d "{\"candidate\":\"$cand\"}" "$(e2e_url "$p")/switchover" 2>/dev/null)
                if [ "$code" = 202 ] && [ -n "$cand" ]; then
                    soak_wait_failover "$p" "$t0" "$SOAK_FAILOVER_BOUND" || { status=FAIL; note="$SOAK_FO_ERR"; }
                    if [ "$status" = ok ] && [ "$SOAK_NEW_PRIMARY" != "$cnode" ]; then
                        status=FAIL; note="switchover to $cnode ended on $SOAK_NEW_PRIMARY"
                    fi
                else
                    status=INVALID; note="POST /switchover to '$cand' answered HTTP $code"
                fi
            else
                status=INVALID; note="no replica could take a switchover"
            fi
            ;;
        partition_primary)
            target=$p; fo=yes
            docker network disconnect "$SOAK_NET" "$(e2e_container "$p")" > /dev/null 2>&1 || { status=INVALID; note="network disconnect failed"; }
            [ "$status" = ok ] && { soak_wait_failover "$p" "$t0" "$SOAK_FAILOVER_BOUND" "$SOAK_LONG_FREEZE" soak_release_reconnect "$p" || { status=FAIL; note="$SOAK_FO_ERR"; }; }
            ;;
    esac
    [ "$fo" = no ] && SOAK_T_PRIMARY="-"
    [ -n "$SOAK_T_PRIMARY" ] || SOAK_T_PRIMARY="-"
    local settle="-" t_healthy="-"
    if soak_wait_healthy "$SOAK_SETTLE_BOUND"; then
        settle=$SOAK_HEALTHY_T
    else
        [ "$status" = ok ] && { status=FAIL; note="cluster not healthy ${SOAK_SETTLE_BOUND}s after the fault ended"; }
        settle=">$SOAK_SETTLE_BOUND"
        soak_log "fault #$FAULT_IDX: not healthy in time; undoing every fault, waiting once more"
        soak_restore_all
        if soak_wait_healthy "$SOAK_SETTLE_BOUND"; then
            note="$note (healthy only after the faults were undone by hand)"
        else
            note="$note (still not healthy after another ${SOAK_SETTLE_BOUND}s: run aborted)"
            SOAK_ABORT=1
        fi
    fi
    t_healthy=$(awk -v a="$t0" -v b="$(e2e_now)" 'BEGIN {printf "%.1f", b - a}')
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$FAULT_IDX" "$type" "${target:--}" "$t0" "$(e2e_now)" "$fo" \
        "$SOAK_T_PRIMARY" "$t_healthy" "$settle" "$status" "$(echo "$note" | tr '\t\n' '  ')" >> "$D/faults.tsv"
    soak_log "fault #$FAULT_IDX $type on ${target:--}: $status; new primary after ${SOAK_T_PRIMARY}s, healthy ${t_healthy}s after the start (settle ${settle}s) $note"
}

# ── resource sampling ──
# The compose files set no restart policy, so RestartCount never moves; the start time
# of the container (State.StartedAt) is what shows a restart.
soak_res_row() { # <node> <ts>: ts node cpu started conns idle_old
    local n="$1" ts="$2" c cpu started conns="-" idle="-" out
    c=$(e2e_container "$n")
    cpu=$(e2e_alarm 20 docker exec "$c" sh -c 'for d in /proc/[0-9]*; do if [ "$(cat $d/comm 2>/dev/null)" = pg-ha ]; then pid=${d#/proc/}; break; fi; done; [ -n "$pid" ] || exit 1; t() { awk "{print \$14+\$15}" /proc/$pid/stat; }; a=$(t); sleep 2; b=$(t); echo $(( (b - a) * 100 / (2 * $(getconf CLK_TCK)) ))' 2>/dev/null)
    case "$cpu" in ""|*[!0-9]*) cpu="-" ;; esac
    started=$(docker inspect -f '{{.State.StartedAt}}' "$c" 2>/dev/null)
    case "$started" in 20*Z) ;; *) started="-" ;; esac
    if [ "$(e2e_code "$n" primary 2)" = 200 ]; then
        out=$(e2e_dpsql "$n" "select count(*), count(*) filter (where state = 'idle' and now() - state_change > interval '$SOAK_IDLE_MAX seconds') from pg_stat_activity where application_name = 'soak' and pid <> pg_backend_pid()")
        case "$out" in
            [0-9]*"|"[0-9]*) conns="${out%%|*}"; idle="${out##*|}" ;;
        esac
    fi
    echo "$ts $n $cpu $started $conns $idle"
}
soak_res_loop() {
    local ts n pids i
    while [ ! -f "$D/res.stop" ]; do
        ts=$(e2e_now); pids=()
        for n in "${E2E_NODES[@]}"; do
            ( soak_res_row "$n" "$ts" > "$D/res.$n.tmp" ) &
            pids+=("$!")
        done
        wait "${pids[@]}" 2>/dev/null
        for n in "${E2E_NODES[@]}"; do cat "$D/res.$n.tmp" >> "$D/resources.tsv" 2>/dev/null; done
        for i in $(seq 1 "$SOAK_RES_INTERVAL"); do [ -f "$D/res.stop" ] && break; sleep 1; done
    done
}

# ── evaluation ──
# soak_evaluate <dir>: reads acked.ids, final.ids, samples.log, faults.tsv,
# resources.tsv, reads.log and writes checks.tsv (name, PASS|FAIL|INVALID|INFO, detail).
soak_check() { printf '%s\t%s\t%s\n' "$2" "$3" "$4" >> "$1/checks.tsv"; }
soak_evaluate() {
    local dir="$1" n missing samples viol acked nbad rd
    : > "$dir/checks.tsv"
    # Floors first: a run that recorded nothing proves nothing.
    samples=$(wc -l < "$dir/samples.log" | tr -d ' ')
    acked=$(wc -l < "$dir/acked.ids" | tr -d ' ')
    if [ "$samples" -ge 20 ]; then soak_check "$dir" sampler_data PASS "$samples samples of /primary and PostgreSQL writability"
    else soak_check "$dir" sampler_data INVALID "only $samples samples (need >= 20)"; fi
    if [ "$acked" -ge 50 ]; then soak_check "$dir" writer_data PASS "$acked acknowledged ids"
    else soak_check "$dir" writer_data INVALID "only $acked acknowledged ids (need >= 50)"; fi
    # The reader must still work at the end: its last ok read may not be older than
    # SOAK_READER_STALE seconds before its last attempt (a run with an outage at the
    # end, or a reader that broke after the first fault, fails).
    rd=$(awk -v stale="$SOAK_READER_STALE" '
        {last = $1; if ($2 == "ok") {ok++; lastok = $1} else err++}
        END {
            if (ok == 0) {print "FAIL never completed a read through the RO proxy (" err+0 " failed)"; exit}
            gap = last - lastok
            if (gap > stale) printf "FAIL no successful read for the last %.0f s of the run (%d ok, %d failed)\n", gap, ok, err
            else printf "PASS %d reads ok, %d failed (reconnected after each); last ok read %.0f s before the last attempt\n", ok, err, gap
        }' "$dir/reads.log")
    soak_check "$dir" reader "${rd%% *}" "${rd#* }"

    # Every acknowledged id must be on the final primary.
    if [ -f "$dir/final.read_failed" ]; then
        soak_check "$dir" acked_ids INVALID "$(cat "$dir/final.read_failed") (the ledger could not be compared)"
    elif [ ! -f "$dir/final.ids" ]; then
        soak_check "$dir" acked_ids FAIL "no final primary to read the ids from"
    else
        sort "$dir/acked.ids" | uniq > "$dir/acked.sorted"
        sort "$dir/final.ids" | uniq > "$dir/final.sorted"
        comm -23 "$dir/acked.sorted" "$dir/final.sorted" > "$dir/missing.ids"
        missing=$(wc -l < "$dir/missing.ids" | tr -d ' ')
        if [ "$(wc -l < "$dir/final.sorted" | tr -d ' ')" = 0 ] && [ "$acked" -gt 0 ]; then
            soak_check "$dir" acked_ids INVALID "the final primary returned no ids at all (read failed?)"
        elif [ "$missing" = 0 ]; then
            soak_check "$dir" acked_ids PASS "all $(wc -l < "$dir/acked.sorted" | tr -d ' ') acknowledged ids are on the final primary ($(wc -l < "$dir/final.sorted" | tr -d ' ') rows)"
        else
            soak_check "$dir" acked_ids FAIL "$missing acknowledged ids missing on the final primary, first: $(head -n 5 "$dir/missing.ids" | tr '\n' ' ')"
        fi
    fi

    # Dual primary: two nodes on /primary 200, or two writable PostgreSQLs.
    viol=$(awk '$2 > 1 || $3 > 1' "$dir/samples.log" | wc -l | tr -d ' ')
    if [ "$viol" = 0 ]; then
        soak_check "$dir" dual_primary PASS "no sample saw two primaries ($samples samples)"
    else
        soak_check "$dir" dual_primary FAIL "$viol samples with more than one primary; first: $(awk 'FILENAME == ARGV[1] {split($0, f, "\t"); n++; st[n] = f[4] + 0; en[n] = f[5] + 0; ty[n] = f[2]; next} ($2 > 1 || $3 > 1) && c < 5 {c++; w = "outside any fault window"; for (i = 1; i <= n; i++) if ($1 + 0 >= st[i] && $1 + 0 <= en[i]) w = "during fault " ty[i]; printf "[t=%.0f api=%s pg=%s %s] ", $1, $4, $5, w}' "$dir/faults.tsv" "$dir/samples.log")"
    fi

    # Faults: recovered in time, no failed precondition.
    nbad=$(awk -F'\t' -v fb="$SOAK_FAILOVER_BOUND" -v sb="$SOAK_SETTLE_BOUND" '$10 == "FAIL" || ($9 ~ /^[0-9.]+$/ && $9 + 0 > sb) || ($7 ~ /^[0-9.]+$/ && $7 + 0 > fb) {n++} END {print n + 0}' "$dir/faults.tsv")
    local ninv nfaults
    ninv=$(awk -F'\t' '$10 == "INVALID" {n++} END {print n + 0}' "$dir/faults.tsv")
    nfaults=$(wc -l < "$dir/faults.tsv" | tr -d ' ')
    if [ "$nbad" -gt 0 ]; then
        soak_check "$dir" fault_recovery FAIL "$nbad of $nfaults faults did not recover within their bounds (failover ${SOAK_FAILOVER_BOUND}s, settle ${SOAK_SETTLE_BOUND}s): $(awk -F'\t' -v fb="$SOAK_FAILOVER_BOUND" -v sb="$SOAK_SETTLE_BOUND" '$10 == "FAIL" || ($9 ~ /^[0-9.]+$/ && $9 + 0 > sb) || ($7 ~ /^[0-9.]+$/ && $7 + 0 > fb) {printf "#%s %s on %s: %s; ", $1, $2, $3, $11}' "$dir/faults.tsv")"
    elif [ "$nfaults" = 0 ]; then
        soak_check "$dir" fault_recovery INVALID "no fault ran (duration too short?)"
    else
        soak_check "$dir" fault_recovery PASS "$nfaults faults, all recovered within their bounds"
    fi
    if [ "$ninv" -gt 0 ]; then
        soak_check "$dir" fault_preconditions INVALID "$ninv faults could not be injected: $(awk -F'\t' '$10 == "INVALID" {printf "#%s %s: %s; ", $1, $2, $11}' "$dir/faults.tsv")"
    fi

    # Resources. Rows: ts node cpu started conns idle_old ("-" = not measured).
    local ncpu nconn
    ncpu=$(awk '$3 ~ /^[0-9]+$/' "$dir/resources.tsv" | wc -l | tr -d ' ')
    nconn=$(awk '$5 ~ /^[0-9]+$/' "$dir/resources.tsv" | wc -l | tr -d ' ')
    if [ "$ncpu" = 0 ]; then
        soak_check "$dir" cpu_spin INVALID "no CPU sample of pg-ha could be read from the containers"
    else
        local spin
        spin=$(awk -v thr="$SOAK_CPU_THRESHOLD" -v need="$SOAK_CPU_SPIN_SAMPLES" '
            $3 ~ /^[0-9]+$/ && $3 + 0 > thr {s[$2]++; if (s[$2] > m[$2]) m[$2] = s[$2]; next}
            {s[$2] = 0}
            END {for (k in m) if (m[k] >= need) printf "%s(%d samples in a row) ", k, m[k]}' "$dir/resources.tsv")
        if [ -z "$spin" ]; then
            soak_check "$dir" cpu_spin PASS "no node above ${SOAK_CPU_THRESHOLD}% of a core for ${SOAK_CPU_SPIN_SAMPLES} consecutive samples ($ncpu samples; peak $(awk '$3 ~ /^[0-9]+$/ && $3 + 0 > m {m = $3 + 0} END {print m + 0}' "$dir/resources.tsv")%)"
        else
            soak_check "$dir" cpu_spin FAIL "pg-ha above ${SOAK_CPU_THRESHOLD}% for ${SOAK_CPU_SPIN_SAMPLES}+ consecutive samples on: $spin"
        fi
    fi
    if [ "$nconn" = 0 ]; then
        soak_check "$dir" conn_leak INVALID "no connection count could be read from the primary"
    else
        local peak growth idle
        peak=$(awk '$5 ~ /^[0-9]+$/ && $5 + 0 > m {m = $5 + 0} END {print m + 0}' "$dir/resources.tsv")
        idle=$(awk '$6 ~ /^[0-9]+$/ && $6 + 0 > m {m = $6 + 0} END {print m + 0}' "$dir/resources.tsv")
        # Growth: the highest count in the last quarter of the samples against the
        # highest in the first quarter (needs 12 samples).
        growth=$(awk '$5 ~ /^[0-9]+$/ {v[++n] = $5 + 0} END {
            if (n < 12) {print "n/a"; exit}
            q = int(n / 4); f = 0; l = 0
            for (i = 1; i <= q; i++) if (v[i] > f) f = v[i]
            for (i = n - q + 1; i <= n; i++) if (v[i] > l) l = v[i]
            print f " " l}' "$dir/resources.tsv")
        local gmsg="" gbad=0
        if [ "$growth" != "n/a" ]; then
            set -- $growth
            gmsg="; first quarter max $1, last quarter max $2"
            [ "$2" -gt $(( $1 * 2 + 10 )) ] && gbad=1
        else
            gmsg="; growth trend not evaluated (fewer than 12 samples)"
        fi
        if [ "$peak" -gt "$SOAK_CONN_MAX" ]; then
            soak_check "$dir" conn_leak FAIL "$peak test connections on the primary at once (limit $SOAK_CONN_MAX)$gmsg"
        elif [ "$gbad" = 1 ]; then
            soak_check "$dir" conn_leak FAIL "test connections on the primary keep growing$gmsg"
        elif [ "$idle" -gt 0 ]; then
            soak_check "$dir" conn_leak FAIL "$idle test sessions idle on the primary for more than ${SOAK_IDLE_MAX}s (backend kept after the client went away)$gmsg"
        else
            soak_check "$dir" conn_leak PASS "peak $peak test connections on the primary, none idle for more than ${SOAK_IDLE_MAX}s ($nconn samples)$gmsg"
        fi
    fi
    # Container restarts: every change of a container's start time is a restart; the ones
    # a docker kill fault on that node explains (one per such fault) do not count.
    local rs
    rs=$(awk -F'\t' 'FILENAME == ARGV[1] {if ($2 ~ /^dockerkill_/) k[$3]++; next}
        {split($0, r, " ")}
        r[4] != "-" && r[4] != "" {if ((r[2] in last) && last[r[2]] != r[4]) ch[r[2]]++; last[r[2]] = r[4]}
        END {for (x in ch) if (ch[x] > k[x] + 0) printf "%s: %d starts, %d explained by docker kill; ", x, ch[x], k[x] + 0}' "$dir/faults.tsv" "$dir/resources.tsv")
    if [ -z "$rs" ]; then soak_check "$dir" restarts PASS "no container was restarted outside the docker kill faults"
    else soak_check "$dir" restarts FAIL "containers restarted without a fault that explains it (start time changed): $rs"; fi
    # Writer availability: acknowledged writes must resume after every fault and
    # still flow at the end. Gap = longest time without an ack between the start of
    # a fault and SOAK_WRITE_GAP_MAX after its end (capped at the writer's stop time).
    local wend wbad wtail
    wend=$(cat "$dir/writer.end" 2>/dev/null)
    if [ -z "$wend" ] || [ ! -s "$dir/acked.times" ]; then
        soak_check "$dir" writer_available INVALID "no ack timestamps or writer stop time recorded"
    else
        wbad=$(awk -F'\t' -v g="$SOAK_WRITE_GAP_MAX" -v we="$wend" '
            FILENAME == ARGV[1] {n++; st[n] = $4 + 0; w = $5 + g; W[n] = (w > we ? we : w); ty[n] = $2; pv[n] = st[n]; next}
            {
                split($0, a, " "); t = a[1] + 0
                for (j = lo + 1; j <= n && st[j] <= t; j++) {
                    if (t > W[j]) continue
                    gp = t - pv[j]; if (gp > mx[j]) mx[j] = gp
                    pv[j] = t
                }
                while (lo < n && W[lo + 1] < t) lo++
            }
            END {
                for (j = 1; j <= n; j++) {
                    if (st[j] >= we) continue
                    gp = W[j] - pv[j]; if (gp > mx[j]) mx[j] = gp
                    if (mx[j] > g) printf "#%d %s (%.0f s without an ack); ", j, ty[j], mx[j]
                }
            }' "$dir/faults.tsv" "$dir/acked.times")
        wtail=$(awk -v we="$wend" '{t = $1 + 0} END {printf "%.0f", we - t}' "$dir/acked.times")
        if [ -n "$wbad" ]; then
            soak_check "$dir" writer_available FAIL "no acknowledged write for more than ${SOAK_WRITE_GAP_MAX}s around: $wbad"
        elif [ "$wtail" -gt "$SOAK_WRITER_STALE" ]; then
            soak_check "$dir" writer_available FAIL "the last acknowledged write was ${wtail}s before the writer was stopped (limit ${SOAK_WRITER_STALE}s)"
        else
            soak_check "$dir" writer_available PASS "acknowledged writes resumed within ${SOAK_WRITE_GAP_MAX}s after every fault; last ack ${wtail}s before the end"
        fi
    fi
    [ -f "$dir/errors.tsv" ] && soak_check "$dir" errors INFO "ERROR log lines per node per hour since the start of the run (informational, no threshold): $(awk -F'\t' '{printf "%s %s (%s total); ", $1, $3, $2}' "$dir/errors.tsv")"
    return 0
}
soak_verdict() { # <dir>: FAIL > INVALID > PASS
    if awk -F'\t' '$2 == "FAIL" {f = 1} END {exit !f}' "$1/checks.tsv"; then echo FAIL
    elif awk -F'\t' '$2 == "INVALID" {f = 1} END {exit !f}' "$1/checks.tsv"; then echo INVALID
    else echo PASS; fi
}

# ── reporting ──
soak_report() { # <verdict>
    local verdict="$1" ver img mins
    ver=$(e2e_dpsql "$(soak_primary)" 'select version()' 2>/dev/null)
    img=$(docker inspect -f '{{.Image}}' "$(e2e_container node1)" 2>/dev/null | cut -c1-19)
    mins=$(awk -v a="$T_START" -v b="$(e2e_now)" 'BEGIN {printf "%.1f", (b - a) / 60}')
    {
        echo "# pg-ha soak test: $verdict"
        echo
        echo "- Seed: $SOAK_SEED (SOAK_DURATION=$SOAK_DURATION, ran $mins min), nodes: $SOAK_NODES, synchronous_mode: $SOAK_MODE"
        echo "- PostgreSQL: ${ver:-unknown}; image: ${img:-unknown}"
        echo "- Started $(e2e_iso "$T_START"), results in $D"
        echo "- Bounds: failover ${SOAK_FAILOVER_BOUND}s, settle ${SOAK_SETTLE_BOUND}s; freeze ${SOAK_LONG_FREEZE}s (short ${SOAK_SHORT_FREEZE}s)"
        echo "- Writer: $(wc -l < "$D/acked.ids" | tr -d ' ') acknowledged, $(wc -l < "$D/rejected.log" 2>/dev/null | tr -d ' ') rejected or unacknowledged inserts; reader: $(grep -c ' ok$' "$D/reads.log" 2>/dev/null) ok, $(grep -c ' err$' "$D/reads.log" 2>/dev/null) failed"
        echo
        echo "## Checks"
        echo
        echo "| Check | Result | Detail |"
        echo "|---|---|---|"
        awk -F'\t' '{gsub(/\|/, "/", $3); printf "| %s | %s | %s |\n", $1, $2, $3}' "$D/checks.tsv"
        echo
        echo "## Faults"
        echo
        echo "| # | Type | Target | Start (UTC) | Failover expected | New healthy primary after (s) | All nodes healthy after (s) | Settle after the fault ended (s) | Result | Note |"
        echo "|---|---|---|---|---|---|---|---|---|---|"
        local f1 f2 f3 f4 f5 f6 f7 f8 f9 f10 f11
        while IFS=$'\t' read -r f1 f2 f3 f4 f5 f6 f7 f8 f9 f10 f11; do
            [ "$f6" = yes ] || f7="no failover expected"
            echo "| $f1 | $f2 | $f3 | $(e2e_iso "$f4") | $f6 | $f7 | $f8 | $f9 | $f10 | $f11 |"
        done < "$D/faults.tsv"
        echo
        echo "## Time to a new healthy primary, by fault type"
        echo
        echo "| Type | Count | Failed | Mean (s) | Max (s) |"
        echo "|---|---|---|---|---|"
        awk -F'\t' '{c[$2]++; if ($10 != "ok") f[$2]++; if ($7 ~ /^[0-9.]+$/) {s[$2] += $7; k[$2]++; if ($7 + 0 > m[$2]) m[$2] = $7 + 0}}
            END {for (t in c) printf "| %s | %d | %d | %s | %s |\n", t, c[t], f[t], (k[t] ? sprintf("%.1f", s[t] / k[t]) : "-"), (k[t] ? sprintf("%.1f", m[t]) : "-")}' "$D/faults.tsv" | sort
        echo
        echo "Faults that hide a node from the host (container pause, network partition, a frozen postmaster) leave that node out of the dual-primary samples while it is hidden; the sampler sees it again as soon as it answers."
    } > "$D/summary.md"
    jq -n --arg verdict "$verdict" --argjson seed "$SOAK_SEED" --arg duration "$SOAK_DURATION" --arg mode "$SOAK_MODE" \
        --argjson nodes "$SOAK_NODES" --arg pg "${ver:-unknown}" --arg image "${img:-unknown}" --arg dir "$D" --arg started "$(e2e_iso "$T_START")" \
        --argjson acked "$(wc -l < "$D/acked.ids" | tr -d ' ')" \
        --slurpfile checks <(jq -R -s -c 'split("\n") | map(select(length > 0) | split("\t") | {name: .[0], result: .[1], detail: .[2]})' "$D/checks.tsv") \
        --slurpfile faults <(jq -R -s -c 'split("\n") | map(select(length > 0) | split("\t") | {index: .[0], type: .[1], target: .[2], start_epoch: .[3], end_epoch: .[4], failover_expected: (.[5] == "yes"), seconds_to_new_primary: .[6], seconds_to_healthy: .[7], settle_seconds: .[8], result: .[9], note: .[10]})' "$D/faults.tsv") \
        '{verdict: $verdict, seed: $seed, duration: $duration, synchronous_mode: $mode, nodes: $nodes, postgresql: $pg, image: $image, started: $started, results_dir: $dir, acked_ids: $acked, checks: $checks[0], faults: $faults[0]}' > "$D/summary.json"
    echo
    cat "$D/summary.md"
}

# ── selftest: the checker must be able to FAIL (and to say INVALID) ──
# Every case works on a copy of the recorded data with one kind of defect injected.
soak_st_copy() { # <name>: sets REPLY to the new directory
    REPLY="$D/selftest_$1"
    rm -rf "$REPLY"; mkdir -p "$REPLY"
    cp "$D/acked.ids" "$D/acked.times" "$D/writer.end" "$D/final.ids" "$D/samples.log" "$D/faults.tsv" "$D/resources.tsv" "$D/reads.log" "$REPLY/" 2>/dev/null
}
SOAK_ST_MISS=0
soak_st_expect() { # <case> <dir> <check> <FAIL|INVALID> [detail substring]
    local got detail
    got=$(awk -F'\t' -v w="$3" '$1 == w {print $2; exit}' "$2/checks.tsv")
    detail=$(awk -F'\t' -v w="$3" '$1 == w {print $3; exit}' "$2/checks.tsv")
    if [ "$got" = "$4" ] && { [ -z "${5:-}" ] || [[ "$detail" == *"$5"* ]]; }; then
        log_pass "selftest $1: check '$3' answered $4 as injected"
    else
        log_fail "selftest $1: check '$3' answered '${got:-nothing}' (wanted $4${5:+, detail containing '$5'}): the check cannot fail that way"
        SOAK_ST_MISS=$((SOAK_ST_MISS + 1))
    fi
}
soak_selftest() {
    local st now max last c
    SOAK_ST_MISS=0
    [ -f "$D/final.ids" ] || { log_fail "selftest needs the final ids (no final primary was readable)"; return 1; }
    now=$(e2e_now)
    max=$(sort -n "$D/acked.ids" | tail -n 1)
    last=$(tail -n 1 "$D/acked.times" | cut -d' ' -f1)
    log_section "Selftest: the checker is given injected defects"
    # A: several defects at once; each has its own check.
    soak_st_copy all; st="$REPLY"
    echo $(( ${max:-0} + 1000000 )) >> "$st/acked.ids"                                  # an acknowledged id the primary never had
    echo "$now 2 2 node1,node2 node1,node2" >> "$st/samples.log"                          # two primaries at once
    printf '%s\tfake_fault\tnode1\t%s\t%s\tyes\t5.0\t%s\t%s\tok\tinjected overrun\n' 9999 "$now" "$now" \
        $((SOAK_SETTLE_BOUND + 50)) $((SOAK_SETTLE_BOUND + 1)) >> "$st/faults.tsv"         # recovery slower than its bound
    for c in $(seq 1 $((SOAK_CPU_SPIN_SAMPLES + 1))); do
        echo "$now fakenode $((SOAK_CPU_THRESHOLD + 100)) - - -" >> "$st/resources.tsv"    # pg-ha spinning
    done
    echo "$now fakenode - 2026-01-01T00:00:00.1Z $((SOAK_CONN_MAX + 1)) 1" >> "$st/resources.tsv"   # leaked connections ...
    echo "$now fakenode - 2026-01-01T00:05:00.1Z - -" >> "$st/resources.tsv"                      # ... and a container that started again
    echo "$((${now%%.*} + SOAK_READER_STALE + 100)) err" >> "$st/reads.log"                  # the reader stopped working before the end
    soak_evaluate "$st"
    for c in acked_ids dual_primary fault_recovery cpu_spin conn_leak restarts reader; do soak_st_expect all "$st" "$c" FAIL; done
    # B: only a failover that overran its own bound (the settle branch above would hide a broken failover-bound branch).
    soak_st_copy failover; st="$REPLY"
    printf '%s\tfake_fault\tnode1\t%s\t%s\tyes\t%s\t5.0\t5.0\tok\tinjected slow failover\n' 9998 "$now" "$now" \
        $((SOAK_FAILOVER_BOUND + 10)) > "$st/faults.tsv"
    soak_evaluate "$st"; soak_st_expect failover "$st" fault_recovery FAIL
    # C: writes that never resume after a fault (a window without acks, the writer ends long after it).
    soak_st_copy writer_gap; st="$REPLY"
    printf '%s\tfake_fault\tnode1\t%s\t%s\tno\t-\t5.0\t5.0\tok\tinjected write outage\n' 9997 "$last" "$((${last%%.*} + 10))" > "$st/faults.tsv"
    echo $(( ${last%%.*} + SOAK_WRITE_GAP_MAX + 100 )) > "$st/writer.end"
    soak_evaluate "$st"; soak_st_expect writer_gap "$st" writer_available FAIL "around"
    # D: the writer is silent at the end of the run.
    soak_st_copy writer_tail; st="$REPLY"
    : > "$st/faults.tsv"
    echo $(( ${last%%.*} + SOAK_WRITER_STALE + 20 )) > "$st/writer.end"
    soak_evaluate "$st"; soak_st_expect writer_tail "$st" writer_available FAIL "last acknowledged"
    # E: too little data is INVALID, never PASS.
    soak_st_copy invalid; st="$REPLY"
    head -n 3 "$D/samples.log" > "$st/samples.log"
    head -n 3 "$D/acked.ids" > "$st/acked.ids"
    : > "$st/faults.tsv"; : > "$st/resources.tsv"
    soak_evaluate "$st"
    for c in sampler_data writer_data fault_recovery cpu_spin conn_leak; do soak_st_expect invalid "$st" "$c" INVALID; done
    if [ "$(soak_verdict "$st")" = PASS ]; then
        log_fail "selftest invalid: a run with too little data came out PASS"
        SOAK_ST_MISS=$((SOAK_ST_MISS + 1))
    fi
    # F: a failed read of the final ids is INVALID for the ledger and must not hide the other findings.
    soak_st_copy readfail; st="$REPLY"
    rm -f "$st/final.ids"; echo "injected read failure" > "$st/final.read_failed"
    echo "$now 2 2 node1,node2 node1,node2" >> "$st/samples.log"
    soak_evaluate "$st"
    soak_st_expect readfail "$st" acked_ids INVALID
    soak_st_expect readfail "$st" dual_primary FAIL
    return "$SOAK_ST_MISS"
}
# ── start ──
log_section "TEST: soak with random fault injection ($SOAK_NODES nodes)"
log_info "seed=$SOAK_SEED duration=${SOAK_DURATION} (${DURATION_S}s) faults:$FAULT_LIST selftest=$SOAK_SELFTEST"
log_info "repeat with: SOAK_SEED=$SOAK_SEED SOAK_DURATION=$SOAK_DURATION SOAK_NODES=$SOAK_NODES SYNC_MODE=${SYNC_MODE:-<unchanged>}"
log_info "results: $D"
RANDOM=$SOAK_SEED
T_START=$(e2e_now)

for n in "${E2E_NODES[@]}"; do
    docker inspect "$(e2e_container "$n")" > /dev/null 2>&1 || soak_invalid "container $(e2e_container "$n") does not exist (cluster not started; SOAK_NODES=$SOAK_NODES)"
done
# The cluster network, and what a reconnect must restore (aliases, address).
SOAK_NET=$(docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{"\n"}}{{end}}' "$(e2e_container node1)" 2>/dev/null | head -n 1)
[ -n "$SOAK_NET" ] || soak_invalid "cannot find the cluster network of $(e2e_container node1)"
for n in "${E2E_NODES[@]}"; do
    docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{range $v.Aliases}}{{.}} {{end}}{{end}}' "$(e2e_container "$n")" > "$D/alias.$n"
    docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$v.IPAddress}}{{end}}' "$(e2e_container "$n")" > "$D/ip.$n"
done
: > "$D/faults.tsv"; : > "$D/resources.tsv"; : > "$D/acked.ids"; : > "$D/acked.times"; : > "$D/rejected.log"; : > "$D/reads.log"

# Make sure the table exists before the first health probe writes to it.
soak_wait_primary_boot() {
    local i p
    for i in $(seq 1 90); do
        p=$(soak_primary)
        [ -n "$p" ] && [ "$(e2e_pg_state "$p")" = w ] && { echo "$p"; return 0; }
        sleep 2
    done
    return 1
}
BOOT_PRIMARY=$(soak_wait_primary_boot) || soak_invalid "no single writable primary after 180 s"
if [ -n "$SYNC_MODE" ]; then
    code=$(curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 15 -o /dev/null -w '%{http_code}' -X PATCH -H 'Content-Type: application/json' \
        -d "{\"synchronous_mode\":\"$SYNC_MODE\"}" "$(e2e_url "$BOOT_PRIMARY")/config" 2>/dev/null)
    [ "$code" = 200 ] || soak_invalid "PATCH /config synchronous_mode=$SYNC_MODE answered HTTP $code"
fi
SOAK_MODE=$(e2e_get "$BOOT_PRIMARY" config | jq -r '.synchronous_mode // "async"' 2>/dev/null)
case "$SOAK_MODE" in async|sync|quorum) ;; *) soak_invalid "cannot read synchronous_mode from $BOOT_PRIMARY (got '$SOAK_MODE')" ;; esac
[ -z "$SYNC_MODE" ] || [ "$SOAK_MODE" = "$SYNC_MODE" ] || soak_invalid "synchronous_mode is '$SOAK_MODE' after setting '$SYNC_MODE'"
log_info "synchronous_mode=$SOAK_MODE, primary $BOOT_PRIMARY"
e2e_dpsql "$BOOT_PRIMARY" 'create table if not exists soak_ack(id bigserial primary key, t timestamptz default now()); create table if not exists soak_probe(id bigserial primary key, t timestamptz default now())' > /dev/null
[ "$(e2e_dpsql "$BOOT_PRIMARY" "select count(*) from pg_tables where tablename in ('soak_ack','soak_probe')")" = 2 ] || soak_invalid "could not create the soak tables on $BOOT_PRIMARY"
soak_wait_healthy "$SOAK_SETTLE_BOUND" || soak_invalid "cluster not healthy at the start after ${SOAK_SETTLE_BOUND}s"

e2e_sampler_start "$D/samples.log" "$D/sampler.stop" 0.5
( e2e_writer_loop "$D" soak_ack ) & WRITER_PID=$!
( e2e_reader_loop "$D" soak_ack ) & READER_PID=$!
( soak_res_loop ) & RES_PID=$!
# The writer must really work before any fault, or the ledger proves nothing.
for i in $(seq 1 30); do [ "$(wc -l < "$D/acked.ids" | tr -d ' ')" -ge 10 ] && break; sleep 1; done
[ "$(wc -l < "$D/acked.ids" | tr -d ' ')" -ge 10 ] || soak_invalid "the writer acknowledged fewer than 10 rows in 30 s before any fault ($(head -n 2 "$D/rejected.log" | tr '\n' ' '))"
log_pass "precondition: healthy cluster, writer acknowledging rows, sampler running"

# ── fault loop ──
DEADLINE=$((SECONDS + DURATION_S))
soak_rand 5 15; sleep "$REPLY"
while [ "$SECONDS" -lt "$DEADLINE" ] && [ "$SOAK_ABORT" = 0 ]; do
    soak_next_fault; ftype="$REPLY"
    soak_fault "$ftype"
    [ "$SOAK_ABORT" = 0 ] || break
    soak_rand "$SOAK_FAULT_MIN" "$SOAK_FAULT_MAX"; quiet="$REPLY"
    left=$((DEADLINE - SECONDS))
    [ "$left" -gt 0 ] || break
    [ "$quiet" -gt "$left" ] && quiet="$left"
    sleep "$quiet"
done

# ── end: a stable cluster, then the ledger against the final primary ──
log_section "Final check"
soak_restore_all
FINAL_OK=1
soak_wait_healthy "$SOAK_SETTLE_BOUND" || FINAL_OK=0
sleep 5
touch "$D/writer.stop"
e2e_now > "$D/writer.end"
for i in $(seq 1 40); do kill -0 "$WRITER_PID" 2>/dev/null || break; sleep 1; done
kill "$WRITER_PID" "$READER_PID" 2>/dev/null
touch "$D/res.stop"
e2e_sampler_stop "$D/sampler.stop"
kill "$RES_PID" 2>/dev/null
FINAL_PRIMARY=$(soak_primary)
if [ -n "$FINAL_PRIMARY" ]; then
    if ids=$(E2E_DPSQL_TIMEOUT=180 e2e_dpsql "$FINAL_PRIMARY" 'select id from soak_ack'); then
        printf '%s\n' "$ids" | grep -v '^$' > "$D/final.ids"
    else
        # Not soak_invalid here: the failures already recorded must still be evaluated.
        echo "reading the ids from the final primary $FINAL_PRIMARY failed" > "$D/final.read_failed"
    fi
fi
HOURS=$(awk -v a="$T_START" -v b="$(e2e_now)" 'BEGIN {h = (b - a) / 3600; printf "%.4f", (h < 0.0003 ? 0.0003 : h)}')
for n in "${E2E_NODES[@]}"; do
    cnt=$(docker logs --since "${T_START%%.*}" "$(e2e_container "$n")" 2>&1 | grep -cE '(^|[[:space:]])ERROR[[:space:]]')
    printf '%s\t%s\t%s\n' "$n" "$cnt" "$(awk -v c="$cnt" -v h="$HOURS" 'BEGIN {printf "%.1f", c / h}')" >> "$D/errors.tsv"
done
soak_evaluate "$D"
[ "$FINAL_OK" = 1 ] || printf 'final_state\tFAIL\tthe cluster was not healthy %ss after the last fault\n' "$SOAK_SETTLE_BOUND" >> "$D/checks.tsv"
[ "$SOAK_ABORT" = 0 ] || printf 'run_aborted\tFAIL\tthe run stopped early: a fault left the cluster unrecoverable, or no primary before a fault\n' >> "$D/checks.tsv"
VERDICT=$(soak_verdict "$D")
soak_report "$VERDICT"
case "$VERDICT" in
    PASS) log_pass "soak: PASS" ;;
    INVALID) log_fail "soak: INVALID (not a pass)" ;;
    *) log_fail "soak: FAIL" ;;
esac

if [ "$SOAK_SELFTEST" = 1 ]; then
    if soak_selftest; then
        log_pass "selftest: every injected defect was caught; the checks can fail"
    else
        log_fail "selftest: some injected defects were not caught"
        exit 1
    fi
    log_info "verdict of the real (uninjected) run: $VERDICT"
fi
case "$VERDICT" in PASS) exit 0 ;; INVALID) exit 3 ;; *) exit 1 ;; esac
