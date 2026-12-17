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
#   FAIL     an acknowledged id is missing from the final primary (synchronous_mode sync or
#            quorum only: async does not guarantee acknowledged commits, so there the missing
#            ids are reported on their own line, "expected async loss", and are not a failure);
#            a sample saw two nodes answering /primary 200 (always), or two writable
#            PostgreSQLs (except a known limitation hit, below); a fault
#            did not recover within its bound; backend connections or idle
#            sessions leak; pg-ha CPU spins; a container was started again outside the faults
#            that restart it (docker kill); the writer stopped acknowledging after a fault or
#            at the end
#   INVALID  a precondition failed (cluster not healthy at the start, a probe that
#            returned nothing, too few samples or acknowledged ids): the checks
#            would not mean anything. INVALID is never a pass.
#   PASS     none of the above. "PASS (with known-limitation hits: N)" when N windows of two writable
#            PostgreSQLs were classified as the known limitation.
# A second known limitation is a cluster that stays without a primary after a failover (the quorum
# post-failover window: q = |V| until the new primary's state settles, and a lease lost in that window
# leaves nobody able to campaign; docs/invariants.md S6, S7). It is recognised from the API snapshots (below)
# when ALL of these hold on one node's GET /cluster: no member has role primary, sync.quorum >= the number of
# sync.voters, election.leaderless_stuck is true. It is recorded as the INFO check known_limitation_leaderless
# (the snapshot, the node, q, |V| and the `Leader lease expired` / `DCS write timed out` log lines found) and in
# leaderless_limitation.tsv, so it can be told from an unknown failure. The verdict is then LIMITATION (not a
# pass) when the only failed checks are the ones it explains in time: fault_recovery with every unrecovered fault
# being the one during or after which a leaderless snapshot was taken, reader and writer_available only when their
# outage starts at or after the start of that fault, final_state, run_aborted (and acked_ids INVALID because there
# is no final primary). Any failure that starts before the first leaderless fault, or an unrecovered fault with
# no matching leaderless snapshot, still makes the verdict FAIL. The soak stops as before and never runs
# `pg-ha-ctl recover` itself.
# Without a final primary the ledger cannot be compared with it. The acked_ids check is then never FAIL: the ids
# are read (read-only) from the standby with the highest replay LSN and reported as INFO (nothing missing) or
# INVALID (something missing: loss and replication lag cannot be told apart), labelled as that standby's result;
# with no readable standby either it is INVALID.
# Snapshots: GET /cluster, /recovery (as admin) and /wal of every node, plus the `Leader lease expired` /
# `DCS write timed out` lines of its log, are saved as JSON under <results dir>/snapshots/<tag>/<node>.<what>.json
# at the end of the run (tag final), when the run aborts (tag aborted) and before a fault that did not recover is
# undone by hand (tag fault<N>-unhealthy), so a failure can be judged without the cluster.
# Known limitation: with the watchdog off, a frozen primary (docker pause, SIGSTOP of the postmaster) is
# writable for a short time after it resumes, until pg-ha notices the expired lease and fences it. Two
# writable PostgreSQLs in a sample are a "known limitation hit" ONLY when all of these hold, else FAIL:
#   - the watchdog is off (SOAK_WATCHDOG=off);
#   - the latest fault is pause_primary, pause_replica, sigstop_primary_long or sigstop_replica_long, the
#     sample was taken from its resume until SOAK_RESUME_WINDOW seconds after it, exactly two PostgreSQLs
#     were writable, one of them the resumed node, and that node did not answer /primary 200;
#   - no sample in that window had two nodes answering /primary 200;
#   - no write acknowledged in that window was served by the resumed node (the writer records the
#     backend address with every ack; an ack whose backend cannot be matched to a node counts against it).
#     One exception: an INSERT sent before the fault started whose id is on the final primary. The freeze
#     held back only the reply; the commit was made before the freeze and reached the node that won (the
#     writer records when each INSERT was sent). Such an ack after the resume is not counted.
#   LIMITATION  not a pass, not an unknown failure: the cluster stayed without a primary and could not elect one
#            (the documented quorum post-failover window, see below) and nothing else failed.
# Exit code of this script run directly: 0 PASS, 1 FAIL, 2 usage, 3 INVALID, 4 LIMITATION. run_tests.sh maps any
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
#   SOAK_LONG_FREEZE [ttl+15]  seconds of a "longer than the lease" freeze (lease = ttl - safety margin = 15 s
#                              with the dev cluster's ttl 20, so 35 s; 25 s with the product default ttl 30,
#                              so 45 s; the lock itself expires after ttl seconds). The ttl is read from GET /config.
#                              Set it only to override that.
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
#   SOAK_WATCHDOG [off]        off|on: the watchdog mode of the cluster under test (the REST API does not
#                              expose it; the dev cluster runs with it off). Anything but off disables the
#                              known-limitation classification: two writable PostgreSQLs are then always FAIL
#   SOAK_RESUME_WINDOW [5]     seconds after the resume of a frozen node in which two writable PostgreSQLs can
#                              be a known limitation hit. Measured: about 0.5 s (a node resumed, pg-ha saw the
#                              expired lease and stopped PostgreSQL 0.5 s later); the sampler needs up to 4 s
#                              for one sweep when another node is frozen, hence 5 s
#   SOAK_SELFTEST [0]          1: negative control. Injects a missing id, a second primary, a recovery that
#                              overran its bound, a CPU spin, a connection leak, a container restart, a writer
#                              that stopped acknowledging and a reader outage into a COPY of the recorded
#                              data and requires the checker to FAIL on each; other copies with too little
#                              data must come out INVALID. The real run's verdict is printed separately and
#                              decides the exit code unless a defect was missed (exit 1).
#                              SOAK_DURATION defaults to 3m.
# Lease ttl: the dev cluster runs ttl 20 (entrypoint default), the product default is 30. To soak with the
# default, start the cluster with `PG_HA_TTL=30 make up` (docker-compose.yml and docker-compose.5node.yml pass
# PG_HA_TTL to the entrypoint; unset keeps 20). The soak reads the ttl from the cluster and prints it in the summary.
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
SOAK_LONG_FREEZE="${SOAK_LONG_FREEZE:-}"   # empty: ttl + 15, resolved once the cluster is read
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
SOAK_WATCHDOG="${SOAK_WATCHDOG:-off}"
SOAK_RESUME_WINDOW="${SOAK_RESUME_WINDOW:-5}"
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
case "$SOAK_WATCHDOG" in off|on) ;; *) usage_error "invalid SOAK_WATCHDOG='$SOAK_WATCHDOG' (off|on)" ;; esac
[ -z "$SOAK_LONG_FREEZE" ] || [[ "$SOAK_LONG_FREEZE" =~ ^[0-9]+$ ]] || usage_error "SOAK_LONG_FREEZE must be a whole number of seconds"
[[ "$SOAK_RESUME_WINDOW" =~ ^[0-9]+$ ]] || usage_error "SOAK_RESUME_WINDOW must be a whole number of seconds"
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
SOAK_TTL=""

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

# ── API snapshots ──
# soak_snapshot <tag> [since]: GET /cluster, /recovery and /wal of every node as JSON, and the lines of the
# node's log (since the epoch second <since>, default the start of the run) that show a lost lease or a
# DCS write that timed out, under $D/snapshots/<tag>/ (taken.at: the time the snapshot started). An answer that is not JSON is saved as
# {"unavailable": true, ...}: a frozen or stopped node must not stop the others from being saved.
SOAK_LOG_EVIDENCE='Leader lease expired|DCS write timed out'
soak_snapshot() {
    local tag="$1" since="${2:-${T_START%%.*}}" sd="$D/snapshots/$1" n pids=()
    mkdir -p "$sd"
    e2e_now > "$sd/taken.at"
    for n in "${E2E_NODES[@]}"; do
        (
            local ep body
            for ep in cluster recovery wal; do
                body=$(e2e_get "$n" "$ep")
                if [ -n "$body" ] && printf '%s' "$body" | jq -e . > /dev/null 2>&1; then
                    printf '%s' "$body" | jq . > "$sd/$n.$ep.json"
                else
                    jq -n --arg node "$n" --arg ep "$ep" '{unavailable: true, node: $node, endpoint: $ep}' > "$sd/$n.$ep.json"
                fi
            done
            e2e_alarm 60 docker logs --since "$since" "$(e2e_container "$n")" 2>&1 | grep -E "$SOAK_LOG_EVIDENCE" | tail -n 20 \
                | jq -R -s -c --arg node "$n" '{node: $node, lines: (split("\n") | map(select(length > 0)))}' > "$sd/$n.log_evidence.json"
        ) &
        pids+=("$!")
    done
    wait "${pids[@]}" 2>/dev/null
    soak_log "snapshot '$tag' saved in $sd"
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
SOAK_RESUME_T=""   # time at which the last freeze was lifted (taken before the command, so a sample is never "before" it)
soak_release_unpause() { SOAK_RESUME_T=$(e2e_now); docker unpause "$(e2e_container "$1")" > /dev/null 2>&1; }
soak_release_start() { docker start "$(e2e_container "$1")" > /dev/null 2>&1; }
soak_release_cont() { # <node:pid>
    SOAK_RESUME_T=$(e2e_now)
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
        soak_snapshot "fault${FAULT_IDX}-unhealthy"
        SOAK_ABORT=1; return
    fi
    p=$(soak_primary)
    if [ -z "$p" ]; then
        printf '%s\t%s\t-\t%s\t%s\t-\t-\t-\t-\tFAIL\tno single primary before the fault\n' "$FAULT_IDX" "$type" "$(e2e_now)" "$(e2e_now)" >> "$D/faults.tsv"
        soak_snapshot "fault${FAULT_IDX}-unhealthy"
        SOAK_ABORT=1; return
    fi
    soak_pick_replica; r="$REPLY"
    SOAK_TL0=$(e2e_get "$p" node | jq -r '.timeline // empty' 2>/dev/null)
    case "$type" in
        *replica*) [ -n "$r" ] || { printf '%s\t%s\t-\t%s\t%s\t-\t-\t-\t-\tINVALID\tno replica before the fault\n' "$FAULT_IDX" "$type" "$(e2e_now)" "$(e2e_now)" >> "$D/faults.tsv"; return; } ;;
    esac
    SOAK_T_PRIMARY=""; SOAK_FO_ERR=""; SOAK_RESUME_T=""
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
    # Freeze faults: remember when the node resumed (the known-limitation window starts there).
    case "$type" in
        pause_primary|pause_replica|sigstop_primary_long|sigstop_replica_long)
            [ -z "$SOAK_RESUME_T" ] || printf '%s\t%s\t%s\t%s\n' "$FAULT_IDX" "$type" "$target" "$SOAK_RESUME_T" >> "$D/resumes.tsv" ;;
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
        soak_snapshot "fault${FAULT_IDX}-unhealthy" "${t0%%.*}"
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
# Missing ids with the fault each one was acknowledged during (the latest fault that had
# started by the ack time; "after its end" when that fault was already over).
# soak_missing_detail <dir>: reads faults.tsv, acked.times, missing.ids; prints "<n> ids ...".
soak_missing_detail() {
    sort -n "$1/missing.ids" > "$1/missing.sorted"
    awk -v cap=50 '
        FILENAME == ARGV[1] {split($0, f, "\t"); n++; st[n] = f[4] + 0; en[n] = f[5] + 0; lb[n] = "#" f[1] " " f[2]; next}
        FILENAME == ARGV[2] {at[$2] = $1 + 0; next}
        {
            m++; lab = "no fault had started"
            if (!($1 in at)) lab = "ack time unknown"
            else {
                t = at[$1]; j = 0
                for (i = 1; i <= n; i++) if (st[i] <= t) j = i
                if (j) lab = lb[j] (t > en[j] ? " (after its end)" : "")
            }
            by[lab]++
            if (m <= cap) ids = ids (ids == "" ? "" : ", ") $1 " [" lab "]"
        }
        END {
            s = ""; for (k in by) s = s (s == "" ? "" : "; ") k " x" by[k]
            printf "%d ids: %s%s; by fault: %s", m, ids, (m > cap ? ", ... (all in missing.ids)" : ""), s
        }' "$1/faults.tsv" "$1/acked.times" "$1/missing.sorted"
}
# Two writable PostgreSQLs with at most one node answering /primary 200: the known limitation
# (a frozen node writable for a moment after it resumed, watchdog off) or a failure. See the
# header for the rules. soak_scan_overlap <dir> prints one line per finding:
#   FAIL<TAB><time><TAB><reason>
#   KNOWN<TAB><fault index><TAB><type><TAB><node><TAB><first sample><TAB><last sample><TAB><samples><TAB><resume time>
soak_scan_overlap() {
    local dir="$1" f n
    : > "$dir/ipmap.tmp"
    for f in "$dir"/ip.*; do
        [ -f "$f" ] || continue
        n="${f##*/ip.}"
        printf '%s %s\n' "$(tr -d '[:space:]' < "$f")" "$n" >> "$dir/ipmap.tmp"
    done
    touch "$dir/resumes.tsv"
    if [ -f "$dir/final.sorted" ] && [ ! -f "$dir/final.standby" ]; then cp "$dir/final.sorted" "$dir/final.tmp"; else : > "$dir/final.tmp"; fi
    awk -v b="$SOAK_RESUME_WINDOW" -v wd="$SOAK_WATCHDOG" '
        function has(list, x,    a, i, k) { k = split(list, a, ","); for (i = 1; i <= k; i++) if (a[i] == x) return 1; return 0 }
        FILENAME == ARGV[1] {split($0, f, "\t"); n++; st[n] = f[4] + 0; idx[n] = f[1]; ty[n] = f[2]; tg[n] = f[3]; next}
        FILENAME == ARGV[2] {split($0, f, "\t"); res[f[1]] = f[4] + 0; next}
        FILENAME == ARGV[3] {ipn[$1] = $2; nip[$2] = $1; next}
        FILENAME == ARGV[4] {na++; at[na] = $1 + 0; aa[na] = $3; ai[na] = $2; sent[na] = $4; next}
        FILENAME == ARGV[5] {fin[$1] = 1; next}
        $2 > 1 {a2++; a2t[a2] = $1 + 0; next}
        $3 > 1 {k++; ot[k] = $1 + 0; onw[k] = $3 + 0; oapi[k] = $4; opg[k] = $5}
        END {
            for (s = 1; s <= k; s++) {
                t = ot[s]; j = 0
                for (i = 1; i <= n; i++) if (st[i] <= t) j = i
                r = ""
                if (wd != "off") r = "the watchdog is not off"
                else if (!j) r = "no fault had started"
                else if (ty[j] !~ /^(pause_primary|pause_replica|sigstop_primary_long|sigstop_replica_long)$/) r = "latest fault #" idx[j] " " ty[j] " is not a freeze fault"
                else if (!(idx[j] in res)) r = "fault #" idx[j] " " ty[j] " has no recorded resume time"
                else {
                    R = res[idx[j]]
                    if (t < R) r = sprintf("%.1f s before the resume of fault #%s %s", R - t, idx[j], ty[j])
                    else if (t - R > b) r = sprintf("%.1f s after the resume of fault #%s %s (bound %s s)", t - R, idx[j], ty[j], b)
                    else if (onw[s] != 2) r = onw[s] " writable PostgreSQLs (" opg[s] ")"
                    else if (!has(opg[s], tg[j])) r = "the resumed node " tg[j] " is not one of the writable ones (" opg[s] ")"
                    else if (has(oapi[s], tg[j])) r = "the resumed node " tg[j] " answered /primary 200"
                }
                if (r != "") {printf "FAIL\t%.2f\ttwo writable PostgreSQLs (%s), %s\n", t, opg[s], r; bad[j] = 1; continue}
                c[j]++; if (!(j in first)) first[j] = t; last[j] = t
            }
            for (j = 1; j <= n; j++) {
                if (!c[j]) continue
                R = res[idx[j]]; r = ""
                for (i = 1; i <= a2; i++) if (a2t[i] >= R && a2t[i] <= R + b) {r = sprintf("two nodes answered /primary 200 at t=%.2f, inside the window of fault #%s %s", a2t[i], idx[j], ty[j]); break}
                if (r == "") for (i = 1; i <= na; i++) if (at[i] >= R && at[i] <= R + b) {
                    # the reply to an INSERT sent before the fault, committed on the winning side
                    if (aa[i] == nip[tg[j]] && sent[i] != "" && sent[i] + 0 < st[j] && (ai[i] in fin)) continue
                    if (aa[i] == nip[tg[j]]) {r = sprintf("the old primary %s acknowledged a write at t=%.2f, inside the window of fault #%s %s", tg[j], at[i], idx[j], ty[j]); break}
                    if (!(aa[i] in ipn)) {r = sprintf("a write acknowledged at t=%.2f (backend address %s) cannot be matched to a node, inside the window of fault #%s %s", at[i], aa[i], idx[j], ty[j]); break}
                }
                if (r != "") printf "FAIL\t%.2f\ttwo writable PostgreSQLs on %s after the resume, %s\n", first[j], tg[j], r
                else printf "KNOWN\t%s\t%s\t%s\t%.2f\t%.2f\t%d\t%.2f\n", idx[j], ty[j], tg[j], first[j], last[j], c[j], R
            }
        }' "$dir/faults.tsv" "$dir/resumes.tsv" "$dir/ipmap.tmp" "$dir/acked.times" "$dir/final.tmp" "$dir/samples.log"
    rm -f "$dir/ipmap.tmp" "$dir/final.tmp"
}
# A cluster without a primary that cannot elect one (the quorum post-failover window; see the header).
# soak_leaderless_scan <dir> prints one line per snapshot (under <dir>/snapshots/<tag>/) in which a node's
# GET /cluster shows ALL of: no member with role primary, sync.quorum >= the number of sync.voters,
# election.leaderless_stuck true:
#   <tag><TAB><node><TAB><quorum><TAB><voters><TAB><lease expired lines><TAB><DCS write timed out lines><TAB><hint>
# The two counts come from the log lines saved with the snapshot (all nodes).
soak_leaderless_scan() {
    local sd tag f row node lease dcs
    for sd in "$1"/snapshots/*/; do
        [ -d "$sd" ] || continue
        tag=$(basename "$sd"); row=""
        for f in "$sd"*.cluster.json; do
            [ -f "$f" ] || continue
            row=$(jq -r 'if ((.members // [] | map(select(.role == "primary")) | length) == 0
                    and (.sync.quorum != null) and (.sync.quorum >= ((.sync.voters // []) | length))
                    and (.election.leaderless_stuck == true))
                then [.sync.quorum, ((.sync.voters // []) | length), (.election.hint // "-")] | @tsv else empty end' "$f" 2>/dev/null)
            if [ -n "$row" ]; then node=$(basename "$f" .cluster.json); break; fi
        done
        [ -n "$row" ] || continue
        lease=$(cat "$sd"*.log_evidence.json 2>/dev/null | jq -s '[.[].lines[] | select(test("Leader lease expired"))] | length' 2>/dev/null)
        dcs=$(cat "$sd"*.log_evidence.json 2>/dev/null | jq -s '[.[].lines[] | select(test("DCS write timed out"))] | length' 2>/dev/null)
        printf '%s\t%s\t%s\t%s\t%s\n' "$tag" "$node" "$row" "${lease:-0}" "${dcs:-0}" | awk -F'\t' -v OFS='\t' '{print $1, $2, $3, $4, $6, $7, $5}'
    done
}
soak_evaluate() {
    local dir="$1" n missing samples viol acked nbad rd
    : > "$dir/checks.tsv"; : > "$dir/known_limitation.tsv"; : > "$dir/leaderless_limitation.tsv"
    : > "$dir/reader.lastok"; : > "$dir/writer_bad.tsv"; : > "$dir/writer.lastack"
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
    # When the reader's last good read happened (the start of its outage at the end of the run); the verdict needs it.
    awk '$2 == "ok" {t = $1} END {if (t != "") print t}' "$dir/reads.log" > "$dir/reader.lastok"

    # Every acknowledged id must be on the final primary.
    if [ -f "$dir/final.read_failed" ]; then
        soak_check "$dir" acked_ids INVALID "$(cat "$dir/final.read_failed") (the ledger could not be compared)"
    elif [ ! -f "$dir/final.ids" ]; then
        # Nothing to compare with is not a loss: INVALID, as for a failed read.
        soak_check "$dir" acked_ids INVALID "no final primary to read the ids from and no standby could be read (the ledger could not be compared)"
    elif [ -f "$dir/final.standby" ]; then
        # No final primary: a read-only comparison against the standby with the highest replay LSN. It is
        # never a PASS (that is the final-primary guarantee) and never a FAIL: a standby may lag behind
        # commits that only a node that cannot be reached holds.
        local sb sbn sblsn
        sb=$(cat "$dir/final.standby"); sbn="${sb%% *}"; sblsn="${sb#* }"
        sort "$dir/acked.ids" | uniq > "$dir/acked.sorted"
        sort "$dir/final.ids" | uniq > "$dir/final.sorted"
        comm -23 "$dir/acked.sorted" "$dir/final.sorted" > "$dir/missing.ids"
        missing=$(wc -l < "$dir/missing.ids" | tr -d ' ')
        if [ "$(wc -l < "$dir/final.sorted" | tr -d ' ')" = 0 ] && [ "$acked" -gt 0 ]; then
            soak_check "$dir" acked_ids INVALID "no final primary; the most advanced standby $sbn returned no ids at all (read failed?)"
        elif [ "$missing" = 0 ]; then
            soak_check "$dir" acked_ids INFO "no final primary: read-only comparison against the most advanced standby $sbn (highest replay LSN, $sblsn bytes): all $(wc -l < "$dir/acked.sorted" | tr -d ' ') acknowledged ids are there ($(wc -l < "$dir/final.sorted" | tr -d ' ') rows); this is not the final-primary check"
        else
            soak_check "$dir" acked_ids INVALID "no final primary: read-only comparison against the most advanced standby $sbn (highest replay LSN, $sblsn bytes): $missing acknowledged ids are not there; loss and replication lag cannot be told apart without a primary: $(soak_missing_detail "$dir")"
        fi
    else
        sort "$dir/acked.ids" | uniq > "$dir/acked.sorted"
        sort "$dir/final.ids" | uniq > "$dir/final.sorted"
        comm -23 "$dir/acked.sorted" "$dir/final.sorted" > "$dir/missing.ids"
        missing=$(wc -l < "$dir/missing.ids" | tr -d ' ')
        if [ "$(wc -l < "$dir/final.sorted" | tr -d ' ')" = 0 ] && [ "$acked" -gt 0 ]; then
            soak_check "$dir" acked_ids INVALID "the final primary returned no ids at all (read failed?)"
        elif [ "$missing" = 0 ]; then
            soak_check "$dir" acked_ids PASS "all $(wc -l < "$dir/acked.sorted" | tr -d ' ') acknowledged ids are on the final primary ($(wc -l < "$dir/final.sorted" | tr -d ' ') rows)"
        elif [ "$SOAK_MODE" = async ]; then
            # async does not guarantee that an acknowledged commit survives a failover: reported, not a failure.
            soak_check "$dir" acked_ids INFO "$missing acknowledged ids missing on the final primary; not a failure in async mode (see expected_async_loss)"
            soak_check "$dir" expected_async_loss INFO "$(soak_missing_detail "$dir")"
        else
            soak_check "$dir" acked_ids FAIL "$missing acknowledged ids missing on the final primary in $SOAK_MODE mode, which must not lose any: $(soak_missing_detail "$dir")"
        fi
    fi

    # Dual primary: two nodes on /primary 200 is always a failure. Two writable PostgreSQLs are a failure
    # unless they are the known limitation (frozen node writable for a moment after it resumed, watchdog off).
    local apiv scan nfail nknown
    apiv=$(awk '$2 > 1' "$dir/samples.log" | wc -l | tr -d ' ')
    viol=$(awk '$2 > 1 || $3 > 1' "$dir/samples.log" | wc -l | tr -d ' ')
    scan=$(soak_scan_overlap "$dir")
    nfail=$(printf '%s\n' "$scan" | grep -c '^FAIL')
    nknown=$(printf '%s\n' "$scan" | grep -c '^KNOWN')
    printf '%s\n' "$scan" | awk -F'\t' '$1 == "KNOWN"' > "$dir/known_limitation.tsv"
    if [ "$apiv" -gt 0 ] || [ "$nfail" -gt 0 ]; then
        soak_check "$dir" dual_primary FAIL "$viol samples with more than one primary ($apiv with two nodes answering /primary 200); first: $(awk 'FILENAME == ARGV[1] {split($0, f, "\t"); n++; st[n] = f[4] + 0; en[n] = f[5] + 0; ty[n] = f[2]; next} ($2 > 1 || $3 > 1) && c < 5 {c++; w = "outside any fault window"; for (i = 1; i <= n; i++) if ($1 + 0 >= st[i] && $1 + 0 <= en[i]) w = "during fault " ty[i]; printf "[t=%.0f api=%s pg=%s %s] ", $1, $4, $5, w}' "$dir/faults.tsv" "$dir/samples.log")$(printf '%s\n' "$scan" | awk -F'\t' '$1 == "FAIL" && c < 3 {c++; printf " not a known limitation: %s;", $3}')"
    elif [ "$nknown" -gt 0 ]; then
        soak_check "$dir" dual_primary PASS "no sample saw two nodes answering /primary 200; the $viol samples with two writable PostgreSQLs are all known limitation hits (see known_limitation)"
        local kl="" k1 k2 k3 k4 k5 k6 k7 k8
        while IFS=$'\t' read -r k1 k2 k3 k4 k5 k6 k7 k8; do
            kl="$kl#$k2 $k3 on $k4: $k7 samples between $(e2e_iso "$k5") and $(e2e_iso "$k6") (t=$k5..$k6), node resumed at t=$k8; "
        done < "$dir/known_limitation.tsv"
        soak_check "$dir" known_limitation INFO "known limitation hits: $nknown (watchdog off, window ${SOAK_RESUME_WINDOW}s after the resume, no dual /primary 200, no write served by the resumed node): $kl"
    else
        soak_check "$dir" dual_primary PASS "no sample saw two primaries ($samples samples)"
    fi

    # Leaderless known limitation: INFO only, it changes no verdict (see the header).
    soak_leaderless_scan "$dir" > "$dir/leaderless_limitation.tsv"
    if [ -s "$dir/leaderless_limitation.tsv" ]; then
        local ll="" l1 l2 l3 l4 l5 l6 l7
        while IFS=$'\t' read -r l1 l2 l3 l4 l5 l6 l7; do
            ll="${ll}[$l1: $l2 sees no primary, q=$l3 >= |V|=$l4, leaderless_stuck true, hint '$l7'; log lines: $l5 'Leader lease expired', $l6 'DCS write timed out', see snapshots/$l1/] "
        done < "$dir/leaderless_limitation.tsv"
        soak_check "$dir" known_limitation_leaderless INFO "the cluster had no primary and could not elect one (the documented quorum post-failover window, q >= |V|; recover with pg-ha-ctl recover): $ll"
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
        wbad=$(awk -F'\t' -v g="$SOAK_WRITE_GAP_MAX" -v we="$wend" -v bf="$dir/writer_bad.tsv" '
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
                    if (mx[j] > g) {printf "#%d %s (%.0f s without an ack); ", j, ty[j], mx[j]; print st[j] >> bf}
                }
            }' "$dir/faults.tsv" "$dir/acked.times")
        wtail=$(awk -v we="$wend" '{t = $1 + 0} END {printf "%.0f", we - t}' "$dir/acked.times")
        awk '{t = $1} END {print t}' "$dir/acked.times" > "$dir/writer.lastack"   # the verdict needs the start of a tail outage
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
# A leaderless hit excuses a failure only when it covers it in time. soak_leaderless_cover <dir> checks every fault
# row that counts as not recovered (the same rule as the fault_recovery check) and prints F, the start of the
# earliest fault a hit belongs to (the hit's own time when it follows no fault), or "none" when no hit has a time.
# A hit belongs to a fault row when:
#   - fault<N>-unhealthy: the row is #N and the snapshot was taken from the fault's start until
#     SOAK_SNAPSHOT_SLACK seconds after the row's end (its recovery wait);
#   - final or aborted: the row is the last fault that started before the snapshot, and that fault never became
#     healthy within the settle bound (a fault that settled does not explain a cluster found leaderless later).
# Returns 1 when an unrecovered fault row belongs to no hit.
SOAK_SNAPSHOT_SLACK=60
soak_leaderless_cover() { # <dir>
    local dir="$1" tag t
    : > "$dir/leaderless_hits.tmp"
    while IFS=$'\t' read -r tag _; do
        t=$(cat "$dir/snapshots/$tag/taken.at" 2>/dev/null)
        [[ "$t" =~ ^[0-9.]+$ ]] && printf '%s\t%s\n' "$tag" "$t" >> "$dir/leaderless_hits.tmp"
    done < "$dir/leaderless_limitation.tsv"
    awk -F'\t' -v fb="$SOAK_FAILOVER_BOUND" -v sb="$SOAK_SETTLE_BOUND" -v slack="$SOAK_SNAPSHOT_SLACK" '
        FILENAME == ARGV[1] {nh++; ht[nh] = $1; hs[nh] = $2 + 0; next}
        {
            n++; id[n] = $1; st[n] = $4 + 0; en[n] = $5 + 0
            unsettled[n] = !($9 ~ /^[0-9.]+$/ && $9 + 0 <= sb)
            bad[n] = ($10 == "FAIL" || ($9 ~ /^[0-9.]+$/ && $9 + 0 > sb) || ($7 ~ /^[0-9.]+$/ && $7 + 0 > fb))
        }
        END {
            F = ""
            for (h = 1; h <= nh; h++) {
                T = hs[h]; start = T
                if (ht[h] ~ /^fault[0-9]+-unhealthy$/) {
                    x = ht[h]; gsub(/^fault|-unhealthy$/, "", x)
                    for (i = 1; i <= n; i++) if (id[i] == x && T >= st[i] && T <= en[i] + slack) {cov[i] = 1; start = st[i]}
                } else {
                    m = 0
                    for (i = 1; i <= n; i++) if (st[i] <= T) m = i
                    if (m > 0 && unsettled[m]) {cov[m] = 1; start = st[m]}
                }
                if (F == "" || start < F) F = start
            }
            for (i = 1; i <= n; i++) if (bad[i] && !cov[i]) exit 1
            if (F == "") print "none"; else print F
        }' "$dir/leaderless_hits.tmp" "$dir/faults.tsv"
}
# FAIL > INVALID > LIMITATION > PASS. LIMITATION: every failed check is one a classified leaderless hit explains in
# time (see soak_leaderless_cover): the faults that did not recover each belong to a hit; the reader and the writer
# only failed from the start of the earliest such fault onward (a failure that begins before it stays FAIL);
# final_state and run_aborted follow from it. The ledger of such a run may be INVALID (no final primary), except
# when the standby it was read from was missing acknowledged ids. Any other FAIL, or any other INVALID, wins.
soak_verdict() { # <dir>
    local dir="$1" lim=0 c f lastok
    if awk -F'\t' '$2 == "FAIL" {f = 1} END {exit !f}' "$dir/checks.tsv"; then
        [ "$(soak_leaderless_hits "$dir")" -gt 0 ] || { echo FAIL; return; }
        f=$(soak_leaderless_cover "$dir") || { echo FAIL; return; }
        [ "$f" != none ] || { echo FAIL; return; }
        for c in $(awk -F'\t' '$2 == "FAIL" {print $1}' "$dir/checks.tsv"); do
            case "$c" in
                fault_recovery|final_state|run_aborted) ;;
                reader)
                    lastok=$(cat "$dir/reader.lastok" 2>/dev/null)
                    [ -n "$lastok" ] && awk -v a="$lastok" -v f="$f" 'BEGIN {exit !(a + 0 >= f + 0)}' || { echo FAIL; return; } ;;
                writer_available)
                    awk -v f="$f" 'FILENAME == ARGV[1] {if ($1 + 0 < f + 0) bad = 1; next} {la = $1} END {exit (bad || la == "" || la + 0 < f + 0)}' \
                        "$dir/writer_bad.tsv" "$dir/writer.lastack" || { echo FAIL; return; } ;;
                *) echo FAIL; return ;;
            esac
        done
        lim=1
    fi
    if awk -F'\t' -v lim="$lim" '$2 == "INVALID" && !(lim == 1 && $1 == "acked_ids" && $3 !~ /acknowledged ids are not there/) {f = 1} END {exit !f}' "$dir/checks.tsv"; then echo INVALID
    elif [ "$lim" = 1 ]; then echo LIMITATION
    else echo PASS; fi
}
soak_known_hits() { # <dir>: number of known-limitation windows (0 when none)
    local c
    c=$(wc -l < "$1/known_limitation.tsv" 2>/dev/null | tr -d ' ')
    echo "${c:-0}"
}
soak_leaderless_hits() { # <dir>: number of snapshots that show the leaderless known limitation
    local c
    c=$(wc -l < "$1/leaderless_limitation.tsv" 2>/dev/null | tr -d ' ')
    echo "${c:-0}"
}
soak_verdict_text() { # <verdict> <dir>: "PASS (with known-limitation hits: N)" or the bare verdict
    local hits
    hits=$(soak_known_hits "$2")
    if [ "$1" = PASS ] && [ "$hits" -gt 0 ]; then echo "PASS (with known-limitation hits: $hits)"; else echo "$1"; fi
}

# ── reporting ──
soak_report() { # <verdict>
    local verdict="$1" ver img mins
    ver=$(e2e_dpsql "$(soak_primary)" 'select version()' 2>/dev/null)
    img=$(docker inspect -f '{{.Image}}' "$(e2e_container node1)" 2>/dev/null | cut -c1-19)
    mins=$(awk -v a="$T_START" -v b="$(e2e_now)" 'BEGIN {printf "%.1f", (b - a) / 60}')
    {
        echo "# pg-ha soak test: $(soak_verdict_text "$verdict" "$D")"
        echo
        echo "- Seed: $SOAK_SEED (SOAK_DURATION=$SOAK_DURATION, ran $mins min), nodes: $SOAK_NODES, synchronous_mode: $SOAK_MODE"
        echo "- PostgreSQL: ${ver:-unknown}; image: ${img:-unknown}"
        echo "- Started $(e2e_iso "$T_START"), results in $D; lease ttl ${SOAK_TTL:-unknown} s"
        echo "- API snapshots (GET /cluster, /recovery, /wal and lease/DCS log lines of every node): $(find "$D/snapshots" -mindepth 1 -maxdepth 1 -type d 2>/dev/null | sed "s|^$D/||" | sort | tr '\n' ' ')"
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
        --argjson hits "$(soak_known_hits "$D")" --argjson loss "$(if [ "$SOAK_MODE" = async ]; then wc -l < "$D/missing.ids" 2>/dev/null | tr -d ' ' | grep . || echo 0; else echo 0; fi)" \
        --arg watchdog "$SOAK_WATCHDOG" --argjson ttl "${SOAK_TTL:-null}" --argjson leaderless "$(soak_leaderless_hits "$D")" \
        --slurpfile checks <(jq -R -s -c 'split("\n") | map(select(length > 0) | split("\t") | {name: .[0], result: .[1], detail: .[2]})' "$D/checks.tsv") \
        --slurpfile faults <(jq -R -s -c 'split("\n") | map(select(length > 0) | split("\t") | {index: .[0], type: .[1], target: .[2], start_epoch: .[3], end_epoch: .[4], failover_expected: (.[5] == "yes"), seconds_to_new_primary: .[6], seconds_to_healthy: .[7], settle_seconds: .[8], result: .[9], note: .[10]})' "$D/faults.tsv") \
        '{verdict: $verdict, seed: $seed, duration: $duration, synchronous_mode: $mode, nodes: $nodes, postgresql: $pg, image: $image, started: $started, results_dir: $dir, acked_ids: $acked, known_limitation_hits: $hits, expected_async_loss: $loss, leaderless_limitation_snapshots: $leaderless, ttl: $ttl, watchdog: $watchdog, checks: $checks[0], faults: $faults[0]}' > "$D/summary.json"
    echo
    cat "$D/summary.md"
}

# ── selftest: the checker must be able to FAIL (and to say INVALID) ──
# Every case works on a copy of the recorded data with one kind of defect injected.
soak_st_copy() { # <name>: sets REPLY to the new directory
    REPLY="$D/selftest_$1"
    rm -rf "$REPLY"; mkdir -p "$REPLY"
    cp "$D/acked.ids" "$D/acked.times" "$D/writer.end" "$D/final.ids" "$D/samples.log" "$D/faults.tsv" "$D/resources.tsv" "$D/reads.log" "$D/resumes.tsv" "$REPLY/" 2>/dev/null
    cp "$D"/ip.* "$REPLY/" 2>/dev/null
}
SOAK_ST_MISS=0
soak_st_expect() { # <case> <dir> <check> <FAIL|INVALID|PASS|INFO> [detail substring]
    local got detail
    got=$(awk -F'\t' -v w="$3" '$1 == w {print $2; exit}' "$2/checks.tsv")
    detail=$(awk -F'\t' -v w="$3" '$1 == w {print $3; exit}' "$2/checks.tsv")
    if [ "$got" = "$4" ] && { [ -z "${5:-}" ] || [[ "$detail" == *"$5"* ]]; }; then
        log_pass "selftest $1: check '$3' answered $4 as expected"
    else
        log_fail "selftest $1: check '$3' answered '${got:-nothing}' (wanted $4${5:+, detail containing '$5'}): the check cannot fail that way"
        SOAK_ST_MISS=$((SOAK_ST_MISS + 1))
    fi
}
# G: a missing acknowledged id: FAIL in sync and quorum, "expected async loss" (not FAIL) in async.
soak_selftest_modes() {
    local st m now
    now=$(e2e_now)
    for m in sync quorum async; do
        soak_st_copy "loss_$m"; st="$REPLY"
        echo 99999999 >> "$st/acked.ids"; echo "$now 99999999 -" >> "$st/acked.times"
        SOAK_MODE="$m"; soak_evaluate "$st"
        if [ "$m" = async ]; then
            soak_st_expect "loss_$m" "$st" acked_ids INFO
            soak_st_expect "loss_$m" "$st" expected_async_loss INFO "99999999"
        else
            soak_st_expect "loss_$m" "$st" acked_ids FAIL "99999999"
        fi
    done
    # No loss in async: PASS, and no expected_async_loss line.
    soak_st_copy loss_none; st="$REPLY"
    SOAK_MODE=async; soak_evaluate "$st"
    soak_st_expect loss_none "$st" acked_ids PASS
    if awk -F'\t' '$1 == "expected_async_loss" {f = 1} END {exit !f}' "$st/checks.tsv"; then
        log_fail "selftest loss_none: expected_async_loss reported although no id is missing"
        SOAK_ST_MISS=$((SOAK_ST_MISS + 1))
    fi
    SOAK_MODE=quorum
}
# H: two writable PostgreSQLs after a freeze fault. The data is synthetic and far in the future of the
# recorded run: a freeze fault of <type> on node1 starts at F, node1 resumes at F+30, the sample is taken
# <delay> seconds after the resume. Variants change one condition each.
#   soak_st_overlap <case> <type> <delay> <api names> <writable names> <ack backend ip after the resume or -> [extra samples line]
#                   [the ack's send time relative to the fault start, empty: not recorded] [final: the acked id is on the final primary]
soak_st_overlap() {
    local name="$1" type="$2" delay="$3" api="$4" pg="$5" ackip="$6" extra="${7:-}" sentoff="${8:-}" onfinal="${9:-}" st F R n
    soak_st_copy "ovl_$name"; st="$REPLY"
    F=$(awk -v t="$(e2e_now)" 'BEGIN {printf "%.2f", t + 1000}'); R=$(awk -v f="$F" 'BEGIN {printf "%.2f", f + 30}')
    n=0; for ip in 10.9.0.1 10.9.0.2 10.9.0.3; do n=$((n + 1)); echo "$ip" > "$st/ip.node$n"; done
    awk '$2 <= 1 && $3 <= 1' "$D/samples.log" > "$st/samples.log"
    printf '1\t%s\tnode1\t%s\t%s\tyes\t20.0\t60.0\t60.0\tok\tsynthetic\n' "$type" "$F" "$(awk -v f="$F" 'BEGIN {printf "%.2f", f + 60}')" > "$st/faults.tsv"
    printf '1\t%s\tnode1\t%s\n' "$type" "$R" > "$st/resumes.tsv"
    awk -v r="$R" -v d="$delay" -v a="$api" -v p="$pg" 'BEGIN {np = split(p, x, ","); na = (a == "-" ? 0 : split(a, y, ",")); printf "%.2f %d %d %s %s\n", r + d, na, np, a, p}' >> "$st/samples.log"
    [ -z "$extra" ] || awk -v r="$R" -v e="$extra" 'BEGIN {split(e, x, " "); printf "%.2f %s %s %s %s\n", r + x[1], x[2], x[3], x[4], x[5]}' >> "$st/samples.log"
    awk -v r="$R" 'BEGIN {printf "%.2f 99999991 10.9.0.2\n", r + 1}' >> "$st/acked.times"      # served by the new primary
    [ "$ackip" = - ] || awk -v r="$R" -v f="$F" -v ip="$ackip" -v so="$sentoff" 'BEGIN {printf "%.2f 99999992 %s%s\n", r + 2, ip, (so == "" ? "" : sprintf(" %.2f", f + so))}' >> "$st/acked.times"
    if [ "$ackip" != - ] && [ -n "$sentoff" ]; then echo 99999992 >> "$st/acked.ids"; [ "$onfinal" != final ] || echo 99999992 >> "$st/final.ids"; fi
    soak_evaluate "$st"
}
soak_selftest_overlap() {
    local st
    SOAK_WATCHDOG=off; SOAK_MODE=quorum
    # Known limitation: inside the window, node2 the only /primary 200, node1 (the resumed one) accepted no write.
    soak_st_overlap hit pause_primary 0.6 node2 node1,node2 10.9.0.2; st="$REPLY"
    soak_st_expect hit "$st" dual_primary PASS
    soak_st_expect hit "$st" known_limitation INFO "known limitation hits: 1"
    soak_st_overlap hit_sigstop sigstop_primary_long 0.6 node2 node1,node2 -; st="$REPLY"
    soak_st_expect hit_sigstop "$st" known_limitation INFO "sigstop_primary_long"
    [ "$(soak_known_hits "$st")" = 1 ] || { log_fail "selftest hit_sigstop: known-limitation count is not 1"; SOAK_ST_MISS=$((SOAK_ST_MISS + 1)); }
    # Each violated condition is a FAIL.
    soak_st_overlap late pause_primary $((SOAK_RESUME_WINDOW + 3)) node2 node1,node2 10.9.0.2; st="$REPLY"
    soak_st_expect late "$st" dual_primary FAIL "after the resume"
    soak_st_overlap dual_api pause_primary 0.6 node1,node2 node1,node2 10.9.0.2; st="$REPLY"
    soak_st_expect dual_api "$st" dual_primary FAIL "answering /primary 200"
    soak_st_overlap dual_api_window pause_primary 0.6 node2 node1,node2 10.9.0.2 "1.0 2 2 node1,node2 node1,node2"; st="$REPLY"
    soak_st_expect dual_api_window "$st" dual_primary FAIL
    soak_st_overlap old_ack pause_primary 0.6 node2 node1,node2 10.9.0.1; st="$REPLY"
    soak_st_expect old_ack "$st" dual_primary FAIL "acknowledged a write"
    # The reply to an INSERT sent before the freeze, whose id the winner has: the freeze only held the reply back.
    soak_st_overlap inflight_ack pause_primary 0.6 node2 node1,node2 10.9.0.1 "" -0.1 final; st="$REPLY"
    soak_st_expect inflight_ack "$st" dual_primary PASS
    soak_st_expect inflight_ack "$st" acked_ids PASS
    # Sent before the freeze but the id is not on the final primary: still a FAIL (and a lost ack).
    soak_st_overlap inflight_lost pause_primary 0.6 node2 node1,node2 10.9.0.1 "" -0.1; st="$REPLY"
    soak_st_expect inflight_lost "$st" dual_primary FAIL "acknowledged a write"
    soak_st_expect inflight_lost "$st" acked_ids FAIL
    # Sent after the fault started (during the freeze or after the resume): a FAIL even with the id on the final primary.
    soak_st_overlap sent_after pause_primary 0.6 node2 node1,node2 10.9.0.1 "" 31 final; st="$REPLY"
    soak_st_expect sent_after "$st" dual_primary FAIL "acknowledged a write"
    soak_st_overlap unknown_ack pause_primary 0.6 node2 node1,node2 10.8.8.8; st="$REPLY"
    soak_st_expect unknown_ack "$st" dual_primary FAIL "cannot be matched"
    soak_st_overlap three pause_primary 0.6 node2 node1,node2,node3 -; st="$REPLY"
    soak_st_expect three "$st" dual_primary FAIL "3 writable"
    soak_st_overlap resumed_serves pause_primary 0.6 node1 node1,node2 -; st="$REPLY"
    soak_st_expect resumed_serves "$st" dual_primary FAIL "answered /primary 200"
    soak_st_overlap before pause_primary -2 node2 node1,node2 -; st="$REPLY"
    soak_st_expect before "$st" dual_primary FAIL "before the resume"
    # An overlap outside a freeze window: another fault type, or a freeze fault that is not a long freeze.
    soak_st_overlap kill pause_primary 0.6 node2 node1,node2 -; st="$REPLY"
    sed -i.bak 's/pause_primary/kill_primary_pm/' "$st/faults.tsv" "$st/resumes.tsv"; rm -f "$st"/*.bak
    soak_evaluate "$st"; soak_st_expect kill_fault "$st" dual_primary FAIL "not a freeze fault"
    soak_st_overlap short sigstop_primary_short 0.6 node2 node1,node2 -; st="$REPLY"
    soak_st_expect short "$st" dual_primary FAIL "not a freeze fault"
    soak_st_overlap no_fault pause_primary 0.6 node2 node1,node2 -; st="$REPLY"
    : > "$st/faults.tsv"; : > "$st/resumes.tsv"; soak_evaluate "$st"
    soak_st_expect no_fault "$st" dual_primary FAIL "no fault had started"
    # With the watchdog on there is no known limitation.
    SOAK_WATCHDOG=on
    soak_st_overlap watchdog pause_primary 0.6 node2 node1,node2 10.9.0.2; st="$REPLY"
    soak_st_expect watchdog "$st" dual_primary FAIL "watchdog"
    SOAK_WATCHDOG=off
    # The verdict carries the count.
    soak_st_overlap verdict pause_primary 0.6 node2 node1,node2 10.9.0.2; st="$REPLY"
    case "$(soak_verdict_text PASS "$st")" in
        "PASS (with known-limitation hits: 1)") log_pass "selftest verdict: PASS carries the known-limitation count" ;;
        *) log_fail "selftest verdict: '$(soak_verdict_text PASS "$st")'"; SOAK_ST_MISS=$((SOAK_ST_MISS + 1)) ;;
    esac
}
# I: no final primary. The ledger is never FAIL then: INFO (read-only comparison with the most advanced
# standby, nothing missing), INVALID (something missing there, or nothing could be read).
soak_st_absent() { # <case> <dir> <check>: the check must not have been written
    if awk -F'\t' -v w="$3" '$1 == w {f = 1} END {exit !f}' "$2/checks.tsv"; then
        log_fail "selftest $1: check '$3' was written although its conditions do not hold"
        SOAK_ST_MISS=$((SOAK_ST_MISS + 1))
    else
        log_pass "selftest $1: check '$3' is absent as expected"
    fi
}
soak_selftest_noprimary() {
    local st
    SOAK_MODE=quorum
    soak_st_copy np_standby_ok; st="$REPLY"
    echo "node2 123456789" > "$st/final.standby"
    soak_evaluate "$st"
    soak_st_expect np_standby_ok "$st" acked_ids INFO "most advanced standby node2"
    soak_st_copy np_standby_missing; st="$REPLY"
    echo 99999999 >> "$st/acked.ids"; echo "$(e2e_now) 99999999 -" >> "$st/acked.times"
    echo "node2 123456789" > "$st/final.standby"
    soak_evaluate "$st"
    soak_st_expect np_standby_missing "$st" acked_ids INVALID "99999999"
    soak_st_copy np_none; st="$REPLY"
    rm -f "$st/final.ids"
    soak_evaluate "$st"
    soak_st_expect np_none "$st" acked_ids INVALID "no final primary"
    if [ "$(soak_verdict "$st")" = FAIL ]; then
        awk -F'\t' '$1 == "acked_ids" && $2 == "FAIL" {f = 1} END {exit f}' "$st/checks.tsv" || { log_fail "selftest np_none: acked_ids is FAIL without a primary"; SOAK_ST_MISS=$((SOAK_ST_MISS + 1)); }
    fi
}
# J: the leaderless known limitation. <case> <members role of node> <quorum> <voters> <stuck>: one /cluster JSON
# per node in snapshots/final, node1 and node2 with the log evidence.
soak_st_leaderless() {
    local name="$1" role="$2" quorum="$3" voters="$4" stuck="$5" tag="${6:-final}" st sd n
    soak_st_copy "ll_$name"; st="$REPLY"
    sd="$st/snapshots/$tag"; mkdir -p "$sd"
    echo "${SOAK_ST_SNAP:-$(e2e_now)}" > "$sd/taken.at"
    for n in node1 node2 node3; do
        jq -n --arg role "$role" --argjson quorum "$quorum" --argjson voters "$voters" --argjson stuck "$stuck" \
            '{members: [{name: "node1", role: "replica"}, {name: "node2", role: "replica"}, {name: "node3", role: $role}],
              election: {leaderless_stuck: $stuck, hint: (if $stuck then "pg-ha-ctl recover" else null end), stalled: false},
              sync: {kind: "quorum", quorum: $quorum, voters: $voters, settled: null}}' > "$sd/$n.cluster.json"
        echo '{"unavailable": true}' > "$sd/$n.recovery.json"; echo '{"unavailable": true}' > "$sd/$n.wal.json"
    done
    jq -n -c '{node: "node1", lines: ["ERROR Leader lease expired before the lock renewal completed", "WARN DCS write timed out after 5s"]}' > "$sd/node1.log_evidence.json"
    jq -n -c '{node: "node2", lines: []}' > "$sd/node2.log_evidence.json"
    soak_evaluate "$st"
}
soak_selftest_leaderless() {
    local st
    SOAK_MODE=quorum
    # No primary member (node3 is a replica), q = |V| = 2, stuck: the known limitation, INFO, with the log counts.
    soak_st_leaderless hit replica 2 '["node1","node2"]' true; st="$REPLY"
    soak_st_expect leaderless_hit "$st" known_limitation_leaderless INFO "1 'Leader lease expired', 1 'DCS write timed out'"
    [ "$(soak_leaderless_hits "$st")" = 1 ] || { log_fail "selftest leaderless_hit: hit count is not 1"; SOAK_ST_MISS=$((SOAK_ST_MISS + 1)); }
    # q > |V| still counts (q >= |V|).
    soak_st_leaderless over replica 3 '["node1","node2"]' true; st="$REPLY"
    soak_st_expect leaderless_over "$st" known_limitation_leaderless INFO
    # Each condition missing: not the known limitation.
    soak_st_leaderless primary primary 2 '["node1","node2"]' true; st="$REPLY"
    soak_st_absent leaderless_has_primary "$st" known_limitation_leaderless
    soak_st_leaderless quorum_low replica 1 '["node1","node2"]' true; st="$REPLY"
    soak_st_absent leaderless_q_below_voters "$st" known_limitation_leaderless
    soak_st_leaderless not_stuck replica 2 '["node1","node2"]' false; st="$REPLY"
    soak_st_absent leaderless_not_stuck "$st" known_limitation_leaderless
    soak_st_leaderless nullq replica null '["node1","node2"]' true; st="$REPLY"
    soak_st_absent leaderless_null_quorum "$st" known_limitation_leaderless
    # The verdict. The run of fault #77 left the cluster leaderless: its row failed, there is no final primary, the
    # run aborted. Only that: LIMITATION. Anything else that failed too, or no classified hit: FAIL.
    # Synthetic timelines: T0 is in the past, fault #77 (the leaderless one) starts at T0+200 and its snapshot is
    # taken at T0+250; fault #70 (an unrelated failed fault) starts at T0+50. Reads and acks are good until after
    # fault #77 started (reads until T0+220, acks until T0+210), then fail until the writer stops at T0+400.
    local t0 f70 f77
    t0=$(( $(e2e_now | cut -d. -f1) - 2000 ))
    f70="70\tkill_primary_pm\tnode2\t$((t0 + 50)).0\t$((t0 + 60)).0\tyes\t200.0\t210.0\t5.0\tFAIL\tno new healthy primary within 90s"
    f77="77\tpartition_primary\tnode1\t$((t0 + 200)).0\t$((t0 + 260)).0\tyes\t20.0\t400.0\t>300\tFAIL\tcluster not healthy 300s after the fault ended"
    SOAK_ST_T0=$t0; SOAK_ST_SNAP=$((t0 + 250)); SOAK_ST_RD=220; SOAK_ST_WR=210
    # The verdict. The run of fault #77 left the cluster leaderless: its row failed, there is no final primary, the
    # run aborted. Only that: LIMITATION. Anything else that failed too, or no classified hit: FAIL.
    soak_st_limitation limitation fault77-unhealthy "$f77" ok no; st="$REPLY"
    soak_st_verdict limitation "$st" LIMITATION
    soak_st_limitation limitation_final final "$f77" ok no; st="$REPLY"
    soak_st_verdict limitation_final "$st" LIMITATION
    soak_st_limitation other_fail fault77-unhealthy "$f77" ok dual; st="$REPLY"
    soak_st_verdict other_fail "$st" FAIL
    soak_st_limitation other_fault fault77-unhealthy "$f77"'\n78\tkill_primary_pm\tnode2\t'"$((t0 + 300)).0"'\t'"$((t0 + 310)).0"'\tyes\t200.0\t210.0\t5.0\tFAIL\tno new healthy primary within 90s' ok no; st="$REPLY"
    soak_st_verdict other_fault "$st" FAIL
    soak_st_limitation wrong_fault fault12-unhealthy "$f77" ok no; st="$REPLY"
    soak_st_verdict wrong_fault "$st" FAIL
    soak_st_limitation no_hit none "$f77" ok no; st="$REPLY"
    soak_st_verdict no_hit "$st" FAIL
    soak_st_limitation standby_missing fault77-unhealthy "$f77" missing no; st="$REPLY"
    soak_st_verdict standby_missing "$st" INVALID
    # The verdict in time.
    # The leaderless fault alone, reads and writes good until after it started: LIMITATION.
    soak_st_limitation t_after fault77-unhealthy "$f77" ok no; st="$REPLY"
    soak_st_verdict t_outage_only_after "$st" LIMITATION
    # An unrelated failed fault before it, no snapshot of its own: FAIL.
    soak_st_limitation t_earlier fault77-unhealthy "$f70\n$f77" ok no; st="$REPLY"
    soak_st_verdict t_unrelated_earlier_fault "$st" FAIL
    # The reader's last good read is before the leaderless fault started: FAIL.
    SOAK_ST_RD=100; SOAK_ST_WR=210
    soak_st_limitation t_reader fault77-unhealthy "$f77" ok no; st="$REPLY"
    soak_st_expect t_reader_before "$st" reader FAIL
    soak_st_verdict t_reader_outage_before "$st" FAIL
    # The writer's last ack is before it: FAIL.
    SOAK_ST_RD=220; SOAK_ST_WR=150
    soak_st_limitation t_writer fault77-unhealthy "$f77" ok no; st="$REPLY"
    soak_st_expect t_writer_before "$st" writer_available FAIL
    soak_st_verdict t_writer_outage_before "$st" FAIL
    # A final snapshot after a fault that had settled does not explain that fault's failure: FAIL.
    SOAK_ST_RD=220; SOAK_ST_WR=210; SOAK_ST_SNAP=$((t0 + 380))
    soak_st_limitation t_settled final "$f70" ok no; st="$REPLY"
    soak_st_verdict t_final_after_settled_fault "$st" FAIL
    unset SOAK_ST_T0 SOAK_ST_SNAP SOAK_ST_RD SOAK_ST_WR
}
# Builds a leaderless run (a copy of the recorded data): the fault rows <faults>, a snapshot <tag> showing the
# leaderless state (tag none: a snapshot of a cluster with a primary), the ledger from <standby ok|missing>, and
# optionally a second failure (dual: two nodes on /primary 200). final_state and run_aborted are appended as the
# real run does. Sets REPLY.
soak_st_limitation() { # <case> <tag> <fault rows> <ok|missing> <no|dual>
    local st tag="$2" role=replica
    [ "$tag" != none ] || { tag=final; role=primary; }
    soak_st_leaderless "v_$1" "$role" 2 '["node1","node2"]' true "$tag"; st="$REPLY"
    printf "$3\n" > "$st/faults.tsv"
    rm -f "$st/final.ids" "$st/final.standby"
    cp "$D/final.ids" "$st/final.ids"; echo "node2 123456789" > "$st/final.standby"
    if [ "$4" = missing ]; then echo 99999999 >> "$st/acked.ids"; echo "$(e2e_now) 99999999 -" >> "$st/acked.times"; fi
    [ "$5" != dual ] || echo "$(e2e_now) 2 2 node1,node2 node1,node2" >> "$st/samples.log"
    # With SOAK_ST_T0 set, the ack and read timelines are synthetic: acks every second from T0 to T0+SOAK_ST_WR,
    # reads every 5 s, good until T0+SOAK_ST_RD and failing until T0+400, the writer stopping at T0+400.
    if [ -n "${SOAK_ST_T0:-}" ]; then
        awk -v t0="$SOAK_ST_T0" -v e="$SOAK_ST_WR" 'BEGIN {for (i = 0; i <= e; i++) printf "%d %d -\n", t0 + i, i + 1}' > "$st/acked.times"
        awk -v t0="$SOAK_ST_T0" -v e="$SOAK_ST_RD" 'BEGIN {for (i = 0; i <= 400; i += 5) printf "%d %s\n", t0 + i, (i <= e ? "ok" : "err")}' > "$st/reads.log"
        echo $((SOAK_ST_T0 + 400)) > "$st/writer.end"
    fi
    soak_evaluate "$st"
    printf 'final_state\tFAIL\tinjected\n' >> "$st/checks.tsv"
    printf 'run_aborted\tFAIL\tinjected\n' >> "$st/checks.tsv"
    REPLY="$st"
}
soak_st_verdict() { # <case> <dir> <verdict>
    local got
    got=$(soak_verdict "$2")
    if [ "$got" = "$3" ]; then log_pass "selftest verdict_$1: $got as expected"
    else log_fail "selftest verdict_$1: verdict '$got' (wanted $3)"; SOAK_ST_MISS=$((SOAK_ST_MISS + 1)); fi
}
soak_selftest() {
    local st now max last c
    SOAK_ST_MISS=0
    local mode0="$SOAK_MODE" wd0="$SOAK_WATCHDOG"
    SOAK_MODE=quorum   # the cases below that need another mode set it themselves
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
    soak_selftest_modes
    soak_selftest_overlap
    soak_selftest_noprimary
    soak_selftest_leaderless
    SOAK_MODE="$mode0"; SOAK_WATCHDOG="$wd0"
    return "$SOAK_ST_MISS"
}
# ── start ──
# No final primary: read the ledger (read-only) from the standby with the highest replay LSN.
# Writes final.ids and final.standby ("<node> <replay LSN as a byte offset>"); writes final.read_failed
# when that standby cannot be read; writes nothing when no node is a readable standby.
soak_read_standby_ids() {
    local n lsn best="" best_lsn=-1 ids
    for n in "${E2E_NODES[@]}"; do
        lsn=$(e2e_dpsql "$n" "select case when pg_is_in_recovery() then pg_wal_lsn_diff(pg_last_wal_replay_lsn(), '0/0')::numeric(40,0) end")
        [[ "$lsn" =~ ^[0-9]+$ ]] || continue
        if awk -v a="$lsn" -v b="$best_lsn" 'BEGIN {exit !(a + 0 > b + 0)}'; then best="$n"; best_lsn="$lsn"; fi
    done
    [ -n "$best" ] || return 0
    if ids=$(E2E_DPSQL_TIMEOUT=180 e2e_dpsql "$best" 'select id from soak_ack'); then
        printf '%s\n' "$ids" | grep -v '^$' > "$D/final.ids"
        echo "$best $best_lsn" > "$D/final.standby"
    else
        echo "no final primary; reading the ids from the standby $best failed" > "$D/final.read_failed"
    fi
}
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
: > "$D/faults.tsv"; : > "$D/resumes.tsv"; : > "$D/resources.tsv"; : > "$D/acked.ids"; : > "$D/acked.times"; : > "$D/rejected.log"; : > "$D/reads.log"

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
SOAK_TTL=$(e2e_get "$BOOT_PRIMARY" config | jq -r '.ttl // empty' 2>/dev/null)
case "$SOAK_TTL" in ""|*[!0-9]*) soak_invalid "cannot read ttl from GET /config of $BOOT_PRIMARY (got '$SOAK_TTL')" ;; esac
[ -n "$SOAK_LONG_FREEZE" ] || SOAK_LONG_FREEZE=$((SOAK_TTL + 15))
log_info "synchronous_mode=$SOAK_MODE, primary $BOOT_PRIMARY, ttl=${SOAK_TTL}s, long freeze ${SOAK_LONG_FREEZE}s"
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
if [ "$SOAK_ABORT" = 0 ]; then soak_snapshot final; else soak_snapshot aborted; fi
FINAL_PRIMARY=$(soak_primary)
if [ -n "$FINAL_PRIMARY" ]; then
    if ids=$(E2E_DPSQL_TIMEOUT=180 e2e_dpsql "$FINAL_PRIMARY" 'select id from soak_ack'); then
        printf '%s\n' "$ids" | grep -v '^$' > "$D/final.ids"
    else
        # Not soak_invalid here: the failures already recorded must still be evaluated.
        echo "reading the ids from the final primary $FINAL_PRIMARY failed" > "$D/final.read_failed"
    fi
else
    soak_read_standby_ids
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
    PASS) log_pass "soak: $(soak_verdict_text PASS "$D")" ;;
    INVALID) log_fail "soak: INVALID (not a pass)" ;;
    LIMITATION) log_fail "soak: LIMITATION (not a pass): the cluster stayed without a primary, a documented limitation; see known_limitation_leaderless" ;;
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
case "$VERDICT" in PASS) exit 0 ;; INVALID) exit 3 ;; LIMITATION) exit 4 ;; *) exit 1 ;; esac
