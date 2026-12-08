#!/bin/bash
# tests/e2e/test_quorum_recampaign.sh — the former leader re-campaigns in the
# quorum window (invariant S6 (8)).
#
# After a failover under quorum, /sync keeps q >= |V| for about 15 s (docs
# "Known limitation"): no voter can win the vote. A new primary lost in that
# window used to leave the cluster without a primary until `pg-ha-ctl
# recover`. Now the node /sync names as leader, the last writer of the latest
# timeline, may be elected again when every online voter answers and none is
# ahead of it.
#
#   (d) heal: kill the primary P, wait for the new primary X, start P again,
#       then `docker pause` X 8 s after it appeared, for longer than
#       ttl - watchdog.safety_margin (X loses its lease). After the unpause X is
#       primary again with no command: one timeline more, /history has an
#       entry with old_leader == new_leader == X, no acknowledged row of the
#       two writers (on P before the kill, on X from its election) is
#       missing, every standby is a replica, never two /primary 200.
#   (e) a silent voter: as (d), but the third node's pg-ha is SIGSTOPped
#       QRP_SILENT_DELAY (3) s after X is unpaused (its member record stays
#       until the ttl runs out). X elected with no refusal after that record
#       expired is INVALID (the window was missed), not a pass.
#       X refuses while that voter is silent (InsufficientVotes), and
#       is elected only after the record is gone. Then the voter is resumed.
#   (f) the former leader stays away: X stays paused. No other node becomes
#       primary, the standbys answer 503 with leaderless_stuck; after the
#       unpause X heals the cluster as in (d).
#
# Preconditions, checked on X before the pause (otherwise INVALID, retried
# once, two INVALID attempts count as a failure, never as a pass):
#   /cluster sync.kind is quorum, X is not a voter, sync.quorum >= the number
#   of voters (the window is open); and after the unpause X logged the lease
#   expiry fence (the pause really cost it the lock).
#
# Real PostgreSQL only. 3 nodes, the default compose file:
#   make PG_VERSION=18 up
#   SYNC_MODE=quorum ./tests/e2e/run_tests.sh --no-build quorum_recampaign
# QRP_PARTS="d e f" selects the parts (default all); QRP_FREEZE_AFTER (8) and
# QRP_FREEZE_FOR (ttl - safety_margin + 4) set the pause.
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"
QRP_PARTS="${QRP_PARTS:-d e f}"
QRP_FREEZE_AFTER="${QRP_FREEZE_AFTER:-8}"
QRP_SILENT_DELAY="${QRP_SILENT_DELAY:-3}"
NODES=(node1 node2 node3)
CPFX=pg-ha-node
STUCK_REASON='"reason":"leaderless_stuck"'
FENCE_MARKER='Leader lease expired before the lock renewal completed'
RECAMPAIGN_MARKER='Former leader re-campaigning'
TMPD=$(mktemp -d)
SAMPLER_PID=""
QRP_INVALID=""
QRP_STOPPED=""   # node:pid of a SIGSTOPped pg-ha
trap 'qrp_sampler_kill; qrp_resume; qrp_unpause_all; qrp_start_all; rm -rf "$TMPD"' EXIT
qrp_c() { echo "$CPFX${1#node}"; }
qrp_url() { echo "$SCHEME://localhost:$((8007 + ${1#node}))"; }
qrp_psql() { docker exec "$(qrp_c "$1")" psql -U "$PG_USER" -d postgres -Atc "$2" 2>/dev/null; }
qrp_code() { curl "${CURL_OPTS[@]}" -m 3 -o /dev/null -w '%{http_code}' "$(qrp_url "$1")/$2" 2>/dev/null || echo 000; }
qrp_get() { curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 5 "$(qrp_url "$1")/$2" 2>/dev/null; }
qrp_running() { [ "$(docker inspect -f '{{.State.Running}}' "$(qrp_c "$1")" 2>/dev/null)" = true ]; }
qrp_paused() { [ "$(docker inspect -f '{{.State.Paused}}' "$(qrp_c "$1")" 2>/dev/null)" = true ]; }
qrp_now() { perl -MTime::HiRes=time -e 'printf "%.2f\n", time'; }
qrp_check() { # <true|false> <message>
    if [ "$1" = true ]; then assert_eq "ok" "ok" "$2"; else assert_eq "ok" "failed" "$2"; fi
}
qrp_primary() {
    local n
    for n in "${NODES[@]}"; do
        qrp_running "$n" && ! qrp_paused "$n" || continue
        [ "$(qrp_code "$n" primary)" = 200 ] && { echo "$n"; return 0; }
    done
    echo ""
}
qrp_wait_primary() { # <timeout> [exclude...]
    local timeout="$1" start=$SECONDS n skip x
    shift
    while [ $((SECONDS - start)) -lt "$timeout" ]; do
        for n in "${NODES[@]}"; do
            skip=0
            for x in "$@"; do [ "$x" = "$n" ] && skip=1; done
            [ "$skip" = 1 ] && continue
            qrp_running "$n" && ! qrp_paused "$n" || continue
            [ "$(qrp_code "$n" primary)" = 200 ] && { echo "$n"; return 0; }
        done
        sleep 0.4
    done
    echo ""
    return 1
}
qrp_unpause_all() {
    local n
    for n in "${NODES[@]}"; do qrp_paused "$n" && docker unpause "$(qrp_c "$n")" > /dev/null 2>&1; done
}
qrp_start_all() {
    local n
    for n in "${NODES[@]}"; do qrp_running "$n" || docker start "$(qrp_c "$n")" > /dev/null 2>&1; done
}
# The pg-ha process of a node (no procps in the image: read /proc).
qrp_pgha_pid() {
    docker exec "$(qrp_c "$1")" sh -c 'for p in /proc/[0-9]*; do [ "$(cat "$p/comm" 2>/dev/null)" = pg-ha ] && { echo "${p#/proc/}"; break; }; done' 2>/dev/null
}
qrp_stop_pgha() { # <node>
    local pid
    pid=$(qrp_pgha_pid "$1")
    [ -n "$pid" ] || return 1
    docker exec "$(qrp_c "$1")" kill -STOP "$pid" && QRP_STOPPED="$1:$pid"
}
qrp_resume() {
    [ -n "$QRP_STOPPED" ] || return 0
    docker exec "$(qrp_c "${QRP_STOPPED%%:*}")" kill -CONT "${QRP_STOPPED#*:}" > /dev/null 2>&1
    QRP_STOPPED=""
}
# One primary, every other node 200 on /replica, quorum settled over the others.
qrp_ready_once() { # <primary>
    local p="$1" n sync
    for n in "${NODES[@]}"; do
        [ "$n" = "$p" ] && continue
        [ "$(qrp_code "$n" replica)" = 200 ] || return 1
    done
    sync=$(qrp_get "$p" cluster | jq -r --argjson want $((${#NODES[@]} - 1)) \
        'if (.sync.kind == "quorum" and .sync.settled == true and ((.sync.voters | length) >= $want)) then "settled" else "waiting" end' 2>/dev/null)
    [ "$sync" = settled ]
}
qrp_ready() { # <timeout>: echoes the primary of a ready cluster
    local start=$SECONDS p
    while [ $((SECONDS - start)) -lt "$1" ]; do
        p=$(qrp_primary)
        [ -n "$p" ] && qrp_ready_once "$p" && { echo "$p"; return 0; }
        sleep 2
    done
    echo ""
    return 1
}
qrp_prepare() { # a ready cluster in quorum mode; echoes the primary
    local p code
    qrp_resume; qrp_unpause_all; qrp_start_all
    p=$(qrp_wait_primary 120)
    [ -n "$p" ] || { echo ""; return 1; }
    code=$(curl "${CURL_OPTS[@]}" "${REST_AUTH[@]}" -m 15 -o /dev/null -w '%{http_code}' -X PATCH \
        -H 'Content-Type: application/json' -d '{"synchronous_mode":"quorum"}' "$(qrp_url "$p")/config")
    [ "$code" = 200 ] || log_warn "PATCH synchronous_mode=quorum returned $code" >&2
    qrp_ready 300
}
# A writer inside a node's container. Every id psql acknowledged (exit 0,
# nothing on stderr: a cancelled synchronous wait prints a WARNING and is not
# acknowledged) is appended to /tmp/acked, which survives `docker kill`.
qrp_start_writer() { # <node>
    docker exec "$(qrp_c "$1")" sh -c 'rm -f /tmp/acked /tmp/acked.rejected /tmp/stop-writer; : > /tmp/acked'
    qrp_psql "$1" 'create table if not exists qrp_ack(id serial primary key, t timestamptz default now())' > /dev/null
    docker exec -d "$(qrp_c "$1")" sh -c 'while [ ! -f /tmp/stop-writer ]; do id=$(psql -X -v ON_ERROR_STOP=1 -U postgres -d postgres -qAtc "insert into qrp_ack default values returning id" 2>/tmp/acked.err); rc=$?; if [ "$rc" = 0 ] && [ ! -s /tmp/acked.err ] && [ -n "$id" ]; then echo "$id" >> /tmp/acked; else echo "id=${id:-none} rc=$rc $(head -c 200 /tmp/acked.err | tr "\n" " ")" >> /tmp/acked.rejected; fi; sleep 0.05; done'
}
qrp_stop_writer() { # <node>
    qrp_running "$1" && docker exec "$(qrp_c "$1")" touch /tmp/stop-writer > /dev/null 2>&1
    docker cp "$(qrp_c "$1"):/tmp/acked" "$TMPD/acked.$1" > /dev/null 2>&1 || : > "$TMPD/acked.$1"
}
qrp_sampler_start() {
    local log="$TMPD/sample.log" stop="$TMPD/stop-sampler"
    rm -f "$stop"; : > "$log"
    (
        while [ ! -f "$stop" ]; do
            cnt=0; who=""
            for n in "${NODES[@]}"; do
                c=$(curl "${CURL_OPTS[@]}" -m 1 -o /dev/null -w '%{http_code}' "$(qrp_url "$n")/primary" 2>/dev/null)
                [ "$c" = 200 ] && { cnt=$((cnt + 1)); who="$who $n"; }
            done
            echo "$(qrp_now) $cnt$who" >> "$log"
            sleep 0.2
        done
    ) &
    SAMPLER_PID=$!
}
qrp_sampler_kill() { [ -n "${SAMPLER_PID:-}" ] && kill "$SAMPLER_PID" 2>/dev/null; SAMPLER_PID=""; }
qrp_sampler_stop() { # asserts at most one /primary 200 in every sample
    local log="$TMPD/sample.log" samples two
    touch "$TMPD/stop-sampler"
    [ -n "$SAMPLER_PID" ] && wait "$SAMPLER_PID" 2>/dev/null
    SAMPLER_PID=""
    samples=$(wc -l < "$log" | tr -d ' ')
    two=$(awk '$2 > 1' "$log" | wc -l | tr -d ' ')
    awk '$2 > 1' "$log" | head -n 3 | sed 's/^/[INFO] two 200s: /'
    qrp_check "$([ "$samples" -ge 20 ] && echo true || echo false)" "precondition: /primary was sampled $samples times (>= 20)"
    assert_eq "0" "$two" "never two /primary 200 at the same time ($samples samples)"
}
qrp_evidence() { # <label>
    local n
    echo "[EVIDENCE] $1 ($(date -u +%H:%M:%S))"
    for n in "${NODES[@]}"; do
        echo "[EVIDENCE] $n running=$(qrp_running "$n" && echo yes || echo no) paused=$(qrp_paused "$n" && echo yes || echo no) /primary $(qrp_code "$n" primary) /replica $(qrp_code "$n" replica)"
        echo "[EVIDENCE] $n /cluster $(qrp_get "$n" cluster | jq -c . 2>/dev/null)"
        docker logs --tail 1500 "$(qrp_c "$n")" 2>&1 | sed 's/\x1b\[[0-9;]*m//g' | grep pg_ha | tail -n 30 | cut -c1-300 | sed "s/^/[EVIDENCE] $n log: /"
    done
}
qrp_log_since() { # <node> <time> <pattern>: first matching pg-ha log line
    docker logs --since "$2" "$(qrp_c "$1")" 2>&1 | sed 's/\x1b\[[0-9;]*m//g' | grep -E "$3" | head -n 1
}
# Kill the primary, wait for the new primary X, start the old one again and
# pause X inside the window. Sets QRP_P, QRP_X, QRP_Z (the third node),
# QRP_TL (X's timeline), QRP_PAUSED_AT; QRP_INVALID when the window was not
# open at the pause.
qrp_enter_window() {
    local p x n v
    QRP_P=""; QRP_X=""; QRP_Z=""; QRP_TL=""
    p=$(qrp_prepare)
    assert_not_empty "$p" "cluster ready in quorum mode (primary $p)"
    [ -n "$p" ] || return 1
    log_info "PostgreSQL: $(qrp_psql "$p" 'select version()')"
    QRP_P=$p
    qrp_start_writer "$p"
    sleep 4
    docker kill "$(qrp_c "$p")" > /dev/null
    x=$(qrp_wait_primary 90 "$p")
    assert_not_empty "$x" "a new primary appeared after the kill ($x)"
    [ -n "$x" ] || return 1
    QRP_X=$x
    docker start "$(qrp_c "$p")" > /dev/null
    qrp_start_writer "$x"
    for n in "${NODES[@]}"; do [ "$n" != "$p" ] && [ "$n" != "$x" ] && QRP_Z=$n; done
    log_info "killed $p; new primary $x; $p started again; third node $QRP_Z"
    sleep "$QRP_FREEZE_AFTER"
    v=$(qrp_get "$x" cluster | jq -r --arg x "$x" \
        'if (.sync.kind == "quorum" and ((.sync.voters // []) | index($x)) == null and .sync.quorum >= ((.sync.voters // []) | length)) then "open" else "closed " + (.sync | tostring) end' 2>/dev/null)
    QRP_TL=$(qrp_get "$x" node | jq -r '.timeline' 2>/dev/null)
    if [ "$v" != open ]; then
        QRP_INVALID="the window was not open on $x ${QRP_FREEZE_AFTER} s after its election: ${v:-no answer}"
        return 1
    fi
    log_info "window open on $x (timeline $QRP_TL): $(qrp_get "$x" cluster | jq -c .sync 2>/dev/null)"
    QRP_PAUSED_AT=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    docker pause "$(qrp_c "$x")" > /dev/null
}
qrp_freeze_for() {
    local ttl margin
    ttl=$(qrp_get "$QRP_P" config | jq -r '.ttl // 30' 2>/dev/null)
    margin=$(docker exec "$(qrp_c "$QRP_P")" sh -c 'grep -E "^ *safety_margin:" /etc/pg-ha.yml 2>/dev/null | head -n 1 | sed "s/[^0-9]//g"')
    case "$ttl" in ''|*[!0-9]*) ttl=30 ;; esac
    case "$margin" in ''|*[!0-9]*) margin=5 ;; esac
    echo "${QRP_FREEZE_FOR:-$((ttl - margin + 4))}"
}
# After X is back: X is the primary again, one timeline more, /history says
# old_leader == new_leader == X, the ledger is complete.
qrp_assert_healed() { # <label> <unpaused at (SECONDS)>
    local label="$1" t0="$2" prim tl hist fence n final missing total
    prim=$(qrp_wait_primary 180)
    assert_not_empty "$prim" "$label: a primary appeared with no command ($((SECONDS - t0)) s after the unpause)"
    if [ -z "$prim" ]; then qrp_evidence "$label: no primary"; return; fi
    assert_eq "$QRP_X" "$prim" "$label: the former leader $QRP_X is the primary again"
    fence=$(qrp_log_since "$QRP_X" "$QRP_PAUSED_AT" "$FENCE_MARKER")
    if [ -z "$fence" ]; then
        QRP_INVALID="$QRP_X did not log the lease expiry fence after the pause: the pause did not cost it the lock"
        return
    fi
    log_info "$QRP_X: $(echo "$fence" | cut -c1-200)"
    assert_not_empty "$(qrp_log_since "$QRP_X" "$QRP_PAUSED_AT" "$RECAMPAIGN_MARKER")" "$label: $QRP_X logged '$RECAMPAIGN_MARKER'"
    tl=$(qrp_get "$prim" node | jq -r '.timeline' 2>/dev/null)
    assert_eq "$((QRP_TL + 1))" "$tl" "$label: one timeline more than $QRP_X's first term ($QRP_TL)"
    # The entry is appended on a later Hold cycle, not on the promote path.
    local hstart=$SECONDS
    while :; do
        hist=$(qrp_get "$prim" history | jq -c '.[-1]' 2>/dev/null)
        [ "$(echo "$hist" | jq -r '.timeline' 2>/dev/null)" = "$tl" ] && break
        [ $((SECONDS - hstart)) -ge 60 ] && break
        sleep 2
    done
    log_info "$label: last /history entry $hist ($((SECONDS - hstart)) s after the primary appeared)"
    assert_eq "$QRP_X $QRP_X $tl" "$(echo "$hist" | jq -r '"\(.old_leader) \(.new_leader) \(.timeline)"' 2>/dev/null)" \
        "$label: /history has old_leader == new_leader == $QRP_X on timeline $tl"
    qrp_resume   # (e): the silent voter returns before the cluster can be ready
    final=$(qrp_ready 300)
    assert_not_empty "$final" "$label: the cluster is ready again (every standby 200 on /replica, quorum settled)"
    [ -n "$final" ] || { qrp_evidence "$label: not ready"; final=$prim; }
    for n in "$QRP_P" "$QRP_X"; do qrp_stop_writer "$n"; done
    cat "$TMPD/acked.$QRP_P" "$TMPD/acked.$QRP_X" | grep '^[0-9]' | sort -u > "$TMPD/acked.ids"
    total=$(wc -l < "$TMPD/acked.ids" | tr -d ' ')
    qrp_check "$([ "$(grep -c '^[0-9]' "$TMPD/acked.$QRP_X")" -gt 0 ] && echo true || echo false)" \
        "$label: precondition: the writer on $QRP_X acknowledged rows ($(grep -c '^[0-9]' "$TMPD/acked.$QRP_X"))"
    qrp_psql "$final" "select id from qrp_ack" | sort > "$TMPD/rows.ids"
    missing=$(comm -23 "$TMPD/acked.ids" "$TMPD/rows.ids" | wc -l | tr -d ' ')
    assert_eq "0" "$missing" "$label: zero of $total acknowledged rows are missing on the primary $final"
    for n in "${NODES[@]}"; do
        [ "$n" = "$final" ] && continue
        assert_eq "replica" "$(qrp_get "$n" node | jq -r '.role' 2>/dev/null)" "$label: $n reports role replica"
    done
}
# ── (d) the former leader comes back and is elected again ──
test_former_leader_heals_the_window() {
    log_section "(d) the new primary is paused in the window and comes back"
    local f t0
    qrp_enter_window || return
    f=$(qrp_freeze_for)
    qrp_sampler_start
    log_info "paused $QRP_X for $f s"
    sleep "$f"
    docker unpause "$(qrp_c "$QRP_X")" > /dev/null
    t0=$SECONDS
    qrp_assert_healed "(d)" "$t0"
    qrp_sampler_stop
}
# ── (e) a silent voter blocks the re-campaign until its record expires ──
test_silent_voter_blocks_the_recampaign() {
    log_section "(e) a voter that does not answer: no re-campaign while its record is fresh"
    local f t0 unpaused refusal prim zin
    qrp_enter_window || return
    f=$(qrp_freeze_for)
    qrp_sampler_start
    sleep "$f"
    unpaused=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    docker unpause "$(qrp_c "$QRP_X")" > /dev/null
    t0=$SECONDS
    # Z stops a little after the unpause: X first fences (lease expired) and
    # votes only some seconds later, and Z's record must still be fresh then
    # (it lives up to ttl after Z's last heartbeat).
    sleep "$QRP_SILENT_DELAY"
    qrp_stop_pgha "$QRP_Z" || { QRP_INVALID="could not SIGSTOP pg-ha on $QRP_Z"; return; }
    log_info "$QRP_X unpaused, pg-ha on $QRP_Z stopped $QRP_SILENT_DELAY s later"
    # The refusal comes before any promotion of X. zin: Z is still a member
    # in X's /cluster (its record has not expired).
    prim=""
    while [ $((SECONDS - t0)) -lt 90 ]; do
        zin=$(qrp_get "$QRP_X" cluster | jq -r --arg z "$QRP_Z" '[.members[]?.name] | index($z) != null' 2>/dev/null)
        refusal=$(qrp_log_since "$QRP_X" "$unpaused" 'quorum vote refused: InsufficientVotes')
        prim=$(qrp_primary)
        [ -n "$refusal" ] || [ -n "$prim" ] && break
        sleep 1
    done
    log_info "(e) $((SECONDS - t0)) s after the unpause: $QRP_Z listed in /cluster: ${zin:-unknown}; primary: ${prim:-none}"
    if [ -z "$refusal" ] && [ -n "$prim" ] && [ "$zin" != true ]; then
        # X's first vote came after Z's record expired: allowed, but (e) was not tested.
        QRP_INVALID="$QRP_Z's member record expired before $QRP_X's first vote (primary $prim $((SECONDS - t0)) s after the unpause)"
        return
    fi
    assert_not_empty "$refusal" "(e) $QRP_X refused to re-campaign while $QRP_Z was silent (InsufficientVotes)"
    assert_eq "" "$prim" "(e) no primary when the refusal was logged"
    qrp_assert_healed "(e)" "$t0"
    qrp_sampler_stop
}
# ── (f) the former leader stays away: nobody else is elected ──
test_absent_former_leader_leaves_the_cluster_stuck() {
    log_section "(f) the former leader stays paused: no other node becomes primary"
    local ttl t0 stuck n prim
    qrp_enter_window || return
    qrp_sampler_start
    ttl=$(qrp_get "$QRP_P" config | jq -r '.ttl // 30' 2>/dev/null)
    case "$ttl" in ''|*[!0-9]*) ttl=30 ;; esac
    t0=$SECONDS
    stuck=0
    while [ $((SECONDS - t0)) -lt $((3 * ttl + 30)) ]; do
        stuck=0
        for n in "$QRP_P" "$QRP_Z"; do
            curl "${CURL_OPTS[@]}" -m 3 -w ' HTTP %{http_code}' "$(qrp_url "$n")/replica" 2>/dev/null | grep -q "$STUCK_REASON.* HTTP 503" && stuck=$((stuck + 1))
        done
        [ "$stuck" = 2 ] && break
        sleep 2
    done
    prim=$(qrp_primary)
    assert_eq "" "$prim" "(f) no primary while $QRP_X is away ($((SECONDS - t0)) s)"
    assert_eq "2" "$stuck" "(f) both standbys answer 503 with leaderless_stuck"
    docker unpause "$(qrp_c "$QRP_X")" > /dev/null
    qrp_assert_healed "(f)" "$SECONDS"
    qrp_sampler_stop
}
# Run a part; an INVALID attempt is retried once, its counters dropped. Two
# INVALID attempts are one counted failure.
qrp_run_part() { # <function> <name>
    local fn="$1" name="$2" run=$TESTS_RUN passed=$TESTS_PASSED failed=$TESTS_FAILED attempt
    for attempt in 1 2; do
        QRP_INVALID=""
        "$fn"
        qrp_sampler_kill; qrp_resume; qrp_unpause_all; qrp_start_all
        [ -n "$QRP_INVALID" ] || return 0
        TESTS_RUN=$run; TESTS_PASSED=$passed; TESTS_FAILED=$failed
        log_warn "INVALID ($name, attempt $attempt): $QRP_INVALID"
        qrp_evidence "$name INVALID"
    done
    log_fail "INVALID ($name) twice: the re-campaign was not tested; not a pass"
    TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1))
}
log_section "TEST: quorum former-leader re-campaign (3 nodes)"
for part in $QRP_PARTS; do
    case "$part" in
        d) qrp_run_part test_former_leader_heals_the_window "(d)" ;;
        e) qrp_run_part test_silent_voter_blocks_the_recampaign "(e)" ;;
        f) qrp_run_part test_absent_former_leader_leaves_the_cluster_stuck "(f)" ;;
        *) echo "QRP_PARTS: unknown part '$part'"; exit 2 ;;
    esac
done
print_results
