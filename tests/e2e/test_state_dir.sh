#!/bin/bash
# tests/e2e/test_state_dir.sh — pg-ha's own files live in the state directory,
# and a legacy layout is adopted at startup
#
# Scenario (3-node dev cluster that is already running; one docker task at a time):
#   layout:    on every node the state directory is owned by postgres with mode
#              700, PGDATA holds none of pg-ha's four files, and the generation
#              file on a cloned replica carries the system identifier that
#              pg_controldata reports for PGDATA;
#   adoption:  stop a replica, put the old layout into its PGDATA (a generation
#              file without identifier line, a leftover .tmp file, the
#              accept_timeline_loss override) and remove the state directory's
#              generation file; start it. pg-ha must copy the files into the
#              state directory, delete the PGDATA copies and rejoin as a
#              running replica; a second start must adopt nothing.
# Every "file absent" check runs a positive control (a file that does exist is
# seen by the same check); a failed precondition is INVALID, not PASS.
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"
log_section "TEST: state directory layout and adoption of legacy files"
PGDATA_DIR=/var/lib/postgresql/data
PG_HA_FILES=(pg-ha.rewind_check pg-ha.rewind_failed pg-ha.accept_timeline_loss pg-ha.generation pg-ha.generation.tmp)
invalid() {
    TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1))
    log_fail "INVALID: $* (the checks below would not mean anything)"
    print_results
    exit 1
}
controldata_sysid() { # <container>
    docker exec "$1" bash -c 'for b in /usr/lib/postgresql/*/bin/pg_controldata; do "$b" -D '"$PGDATA_DIR"'; done' 2>/dev/null \
        | sed -n 's/^Database system identifier: *//p' | head -n 1
}
# Assert that none of pg-ha's files is in PGDATA. The control: PG_VERSION, a
# file that is there, is reported present by the same check.
assert_pgdata_clean() { # <container> <label>
    local c="$1" f bad=""
    [ "$(path_state "$c" "$PGDATA_DIR/PG_VERSION")" = yes ] || { invalid "check cannot see PG_VERSION in $PGDATA_DIR of $c"; }
    for f in "${PG_HA_FILES[@]}"; do
        [ "$(path_state "$c" "$PGDATA_DIR/$f")" = no ] || bad="$bad $f"
    done
    TESTS_RUN=$((TESTS_RUN + 1))
    if [ -z "$bad" ]; then
        TESTS_PASSED=$((TESTS_PASSED + 1)); log_pass "$2: no pg-ha file in $PGDATA_DIR of $c"
    else
        TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "$2: pg-ha file(s) in $PGDATA_DIR of $c:$bad"
    fi
}
mount_volume() { # <container> <destination> -> volume name
    docker inspect -f '{{range .Mounts}}{{if eq .Destination "'"$2"'"}}{{.Name}}{{end}}{{end}}' "$1"
}
# --- Preconditions ---
log_info "images: $(docker inspect --format '{{.Name}} {{.Image}}' "${CONTAINERS[@]}" | tr '\n' ' ')"
wait_for_cluster_ready 120 > /dev/null || invalid "cluster not ready"
PRIMARY_URL=$(get_primary)
[ -n "$PRIMARY_URL" ] || invalid "no primary"
VICTIM_URL=$(get_replicas | head -n 1)
[ -n "$VICTIM_URL" ] || invalid "no replica"
VICTIM=$(node_url_to_container "$VICTIM_URL")
log_info "primary=$(node_url_to_container "$PRIMARY_URL") victim=$VICTIM"
for c in "${CONTAINERS[@]}"; do
    state_check_control "$c" || invalid "the state directory check cannot see a file in $STATE_DIR of $c"
done
# --- Layout on every node ---
for c in "${CONTAINERS[@]}"; do
    assert_eq "700 postgres" "$(docker exec "$c" stat -c '%a %U' "$STATE_DIR" 2>/dev/null)" "$c: $STATE_DIR is mode 700 owned by postgres"
    assert_pgdata_clean "$c" "start"
done
# The victim may be a node that came from initdb and never was cloned: it has no
# generation file, and that is correct (missing = 0). Reinitialize it, so it has
# really been cloned by pg_basebackup, and wait until it is a running replica again.
log_info "reinitializing $VICTIM so that it is a cloned replica"
REINIT=$(http_post "$VICTIM_URL/reinitialize")
log_info "reinitialize response: $REINIT"
cloned=false
for _ in $(seq 1 120); do
    if [ "$(state_file_state "$VICTIM" pg-ha.generation)" = yes ] && [ "$(http_get_status "$VICTIM_URL/replica")" = 200 ]; then cloned=true; break; fi
    sleep 2
done
[ "$cloned" = true ] || invalid "$VICTIM is not a running replica with a generation file 240s after POST /reinitialize (response: $REINIT)"
wait_for_cluster_ready 120 > /dev/null || invalid "cluster not ready after reinitializing $VICTIM"
SYSID=$(controldata_sysid "$VICTIM")
case "$SYSID" in ""|*[!0-9]*) invalid "no database system identifier from pg_controldata on $VICTIM (got '$SYSID')" ;; esac
[ "$(state_file_state "$VICTIM" pg-ha.generation)" = yes ] || invalid "no pg-ha.generation in $STATE_DIR on the cloned replica $VICTIM"
GEN_FILE=$(docker exec "$VICTIM" cat "$STATE_DIR/pg-ha.generation" 2>/dev/null)
GEN=$(printf '%s\n' "$GEN_FILE" | sed -n 1p | tr -d '[:space:]')
case "$GEN" in ""|*[!0-9]*) invalid "generation file of $VICTIM does not start with a number: '$GEN_FILE'" ;; esac
assert_eq "system_identifier: $SYSID" "$(printf '%s\n' "$GEN_FILE" | sed -n 2p)" "$VICTIM: generation file carries the system identifier pg_controldata reports"
# --- Adoption ---
IMAGE=$(docker inspect -f '{{.Config.Image}}' "$VICTIM")
DATA_VOL=$(mount_volume "$VICTIM" "$PGDATA_DIR")
STATE_VOL=$(mount_volume "$VICTIM" "$STATE_DIR")
[ -n "$DATA_VOL" ] && [ -n "$STATE_VOL" ] || invalid "$VICTIM has no PGDATA volume ($DATA_VOL) or no state volume ($STATE_VOL): the state directory is not on its own volume"
[ "$DATA_VOL" != "$STATE_VOL" ] || invalid "PGDATA and the state directory share a volume on $VICTIM"
docker stop "$VICTIM" > /dev/null || invalid "cannot stop $VICTIM"
# Old layout: the generation as a bare number (no identifier line), a leftover
# temp file and the override in PGDATA; no generation file in the state directory.
docker run --rm --entrypoint sh -v "$DATA_VOL:/d" -v "$STATE_VOL:/s" "$IMAGE" -c '
    set -e
    echo '"$GEN"' > /d/pg-ha.generation
    echo '"$GEN"' > /d/pg-ha.generation.tmp
    : > /d/pg-ha.accept_timeline_loss
    chown postgres:postgres /d/pg-ha.generation /d/pg-ha.generation.tmp /d/pg-ha.accept_timeline_loss
    chmod 600 /d/pg-ha.generation /d/pg-ha.generation.tmp /d/pg-ha.accept_timeline_loss
    rm -f /s/pg-ha.generation /s/pg-ha.accept_timeline_loss
    test -e /d/pg-ha.generation && test -e /d/pg-ha.generation.tmp && test -e /d/pg-ha.accept_timeline_loss
    test ! -e /s/pg-ha.generation && test ! -e /s/pg-ha.accept_timeline_loss
' > /dev/null || invalid "could not set up the old layout on $VICTIM"
START_TS=$(date -u +%Y-%m-%dT%H:%M:%SZ)
docker start "$VICTIM" > /dev/null || invalid "cannot start $VICTIM"
adopted=false
for _ in $(seq 1 60); do
    if [ "$(path_state "$VICTIM" "$PGDATA_DIR/pg-ha.generation")" = no ] && [ "$(state_file_state "$VICTIM" pg-ha.generation)" = yes ]; then adopted=true; break; fi
    sleep 1
done
TESTS_RUN=$((TESTS_RUN + 1))
if [ "$adopted" = true ]; then TESTS_PASSED=$((TESTS_PASSED + 1)); log_pass "$VICTIM: generation moved from PGDATA to $STATE_DIR"
else TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "$VICTIM: generation was not moved within 60s"; fi
assert_pgdata_clean "$VICTIM" "after adoption"
assert_eq "yes" "$(state_file_state "$VICTIM" pg-ha.accept_timeline_loss)" "$VICTIM: the override was copied into $STATE_DIR"
NEW_GEN_FILE=$(docker exec "$VICTIM" cat "$STATE_DIR/pg-ha.generation" 2>/dev/null)
assert_eq "$GEN" "$(printf '%s\n' "$NEW_GEN_FILE" | sed -n 1p | tr -d '[:space:]')" "$VICTIM: adopted generation keeps its number"
assert_eq "system_identifier: $SYSID" "$(printf '%s\n' "$NEW_GEN_FILE" | sed -n 2p)" "$VICTIM: adopted generation is bound to the database"
ADOPT_LOG=$(docker logs --since "$START_TS" "$VICTIM" 2>&1 | sed -E $'s/\x1b\\[[0-9;]*m//g' | grep -c "Adopted legacy pg-ha file")
[ "$ADOPT_LOG" -ge 1 ] 2>/dev/null && { TESTS_RUN=$((TESTS_RUN + 1)); TESTS_PASSED=$((TESTS_PASSED + 1)); log_pass "$VICTIM: startup logged $ADOPT_LOG adopted file(s)"; } \
    || { TESTS_RUN=$((TESTS_RUN + 1)); TESTS_FAILED=$((TESTS_FAILED + 1)); log_fail "$VICTIM: no 'Adopted legacy pg-ha file' line since $START_TS"; }
wait_for_cluster_ready 180 > /dev/null
assert_eq "200" "$(http_get_status "$VICTIM_URL/replica")" "$VICTIM is a running replica after adopting"
assert_state_file_absent "$VICTIM" pg-ha.rewind_failed "$VICTIM: no pg-ha.rewind_failed after adopting"
# The override was planted by this script: remove it, then check it is gone (the
# yes above is the control for this no).
docker exec -u postgres "$VICTIM" rm -f "$STATE_DIR/pg-ha.accept_timeline_loss"
assert_eq "no" "$(state_file_state "$VICTIM" pg-ha.accept_timeline_loss)" "$VICTIM: planted override removed again"
# Second start: nothing left to adopt, the generation is unchanged.
START2_TS=$(date -u +%Y-%m-%dT%H:%M:%SZ)
docker restart "$VICTIM" > /dev/null || invalid "cannot restart $VICTIM"
wait_for_cluster_ready 180 > /dev/null
ADOPT2=$(docker logs --since "$START2_TS" "$VICTIM" 2>&1 | grep -c "Adopted legacy pg-ha file")
LOG2=$(docker logs --since "$START2_TS" "$VICTIM" 2>&1 | grep -c "State directory ready")
assert_eq "1" "$LOG2" "$VICTIM: second start logged the state directory ready line (control for the count below)"
assert_eq "0" "$ADOPT2" "$VICTIM: second start adopted nothing"
assert_eq "$NEW_GEN_FILE" "$(docker exec "$VICTIM" cat "$STATE_DIR/pg-ha.generation" 2>/dev/null)" "$VICTIM: generation file unchanged by the second start"
assert_pgdata_clean "$VICTIM" "end"
print_results
