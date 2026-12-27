# pg-ha operations guide

[中文](../operations-guide.md)

## Cluster status checks

### Cluster overview

```bash
# Cluster topology: each member's role and replication upstream (not the full member object)
curl -s http://localhost:8008/cluster | jq .
```

The response comes from `CascadeManager::build_cascade_topology`. Roles are lowercase (`primary` / `replica` / `standby_leader`), the same strings as `role` on `/node` and in the health response bodies. The primary's `upstream` is `null`. Every member always has `replicatefrom`: for a replica with `tags.replicatefrom` it is the tag's value, otherwise `null`; when the upstream is unhealthy, `upstream` falls back to the current leader.

```json
{
  "scope": "prod-cluster",
  "cluster_id": "0123456789abcdef00ab12cd34ef5678",
  "members": [
    {"name": "node1", "node_id": "00ab12cd34ef5678", "role": "primary", "upstream": null, "replicatefrom": null},
    {"name": "node2", "node_id": "3fa91c07d2b84e65", "role": "replica", "upstream": "node1", "replicatefrom": null},
    {"name": "node3", "node_id": null, "role": "replica", "upstream": "node1", "replicatefrom": null}
  ],
  "sync": null,
  "election": {"stalled": false, "leaderless_stuck": false, "hint": null},
  "recovery": null
}
```

`/cluster` also has three more fields: `sync` (every request reads DCS `/sync` again), `election` (see "Replica check") and `recovery` (an unexpired quorum recovery grant, see `pg-ha-ctl recover`; `null` when there is none). When the DCS read fails, `/cluster` answers 503 with the error object (`code` `dcs_unavailable`) instead of a cluster body, so a client can tell an unreadable DCS from an empty cluster. Without a DCS handle (not a normal deployment) it still answers 200 with `members: []`. An example of `sync`:
```json
"sync": {"kind": "quorum", "voters": ["node2", "node3"], "quorum": 2, "n": 1, "settled": false}
```
- `kind`: `"priority"` or `"quorum"`, matching `synchronous_mode` `"sync"` / `"quorum"`. `sync` is `null` as a whole when there is no `/sync`.
- `voters`: the names in `/sync` (in quorum mode the voter set V, without the leader).
- `quorum`: `q`, the `/sync.quorum` value. `null` for `priority` (the field is a leftover there and has no effect).
- `n`: the `ANY n` PostgreSQL enforces, as the leader's quorum executor read it from `SHOW synchronous_standby_names` in its last cycle. **Only the leader's `/cluster` has it.** It is `null` on other nodes, for `priority`, and before the leader has read SHOW.
- `settled`: `q == |voters| - n` and `n >= 1` (voters exist but `n` is still 0 means PostgreSQL has not switched to `ANY` yet, which is also not settled). `false` with `n` still 0 means PostgreSQL has not switched to `ANY` yet (right after enabling quorum); `/sync` already holds the low `q` and a candidate can win the vote. `false` with `n >= 1` means `q` has not been relaxed yet, and no candidate can win the vote (see the known limitation under "Synchronous replication"). `null` when `n` is unknown. Because only the leader reads `n`, `settled` is `null` on every other node and on a cluster without a leader; compare `quorum` with the number of `voters` there.
A script that has to wait for quorum to settle polls the leader's `/cluster` until `sync.settled` is `true`.
`membership` is the Raft membership: `raft_leader` (the leader's `node_id`), `voters` and `learners` (lists of `node_id`), `joint` (whether the membership is in a joint configuration), `nodes`, `change` and `notices`. Each entry of `nodes` has `node_id`, `addr`, `name` (the name in that node's member record, `null` while it has none), `role` (`voter` or `learner`), `caught_up` and `lag_entries`; the last two are known only to the Raft leader and are `null` on other nodes. `change` is `{"op":"promote","node_id":…,"name":…,"phase":"joint"}` while a promote is stopped half way (a joint configuration) and `null` otherwise. `notices` may contain `even_voter_count` (the number of voting members is even). `pg-ha-ctl member list` draws it as a table.
A node's own runtime state, timeline, WAL, lag, pause, and pending-restart flags are on **this node's** `/node`, not in `/cluster`:

```bash
curl -s http://localhost:8008/node | jq .
```

```json
{
  "name": "node1",
  "scope": "prod-cluster",
  "node_id": "00ab12cd34ef5678",
  "cluster_id": "0123456789abcdef00ab12cd34ef5678",
  "raft_role": "leader",
  "role": "primary",
  "state": "running",
  "timeline": 1,
  "wal_position": "0/BC614E",
  "replication_lag_bytes": 0,
  "paused": false,
  "pending_restart": false,
  "pg_in_recovery": false,
  "replay_stuck": false,
  "parameter_overrides": [],
  "overrides_replayed": null,
  "insufficient_parameters": null,
  "next_step": null,
  "tags": {
    "clonefrom": false,
    "failover_priority": 1,
    "noclone": false,
    "nofailover": false,
    "noloadbalance": false,
    "nostream": false,
    "nosync": false,
    "replicatefrom": null,
    "sync_priority": 0
  }
}
```

`timeline`, `wal_position`, and `replication_lag_bytes` are updated by the HA loop every cycle. `wal_position` is a string in the `%X/%X` form (the `pg_lsn` notation), `null` when unknown. `replication_lag_bytes` (bytes) = the leader's last published `wal_position` minus this node's `wal_position`, with a minimum of 0; the primary is 0. It is `null` (unknown, not 0) when a replica has no leader record, a position is missing on either side, or PostgreSQL is not running. `timeline` is likewise `null` when PostgreSQL is not running. Note: the leader's position is refreshed only once per `loop_wait`, so under a heavy write load the lag reads low, short by at most about one `loop_wait` of WAL. It measures WAL the replica has **received** (`max(receive, replay)`), not WAL that has been applied.

Every `role` / `state` value the API returns is lowercase (snake_case for several words, e.g. `standby_leader`). `/node`, `/cluster`, the bodies of the health endpoints and the `/metrics` labels all use the same strings. Older versions returned the capitalised forms (`Primary`, `Replica`, `Running`) on `/patroni`; this is a breaking change, so external scripts that match the old forms must switch to lowercase.

Health checks (`/primary`, `/replica`, `/health`, `/liveness`, `/standby-leader`, `/sync`, `/async`, `/cluster`, `/node`, `/metrics`, `/history`) and `/wal` (the live WAL position peers read during a quorum vote, see "Quorum synchronous replication") do not require authentication. `/switchover` (including `DELETE`), `/failover`, `/restart`, `POST /cluster/restart` (`pg-ha-ctl restart --pending`), `/reinitialize`, `/config`, `/recovery` (`GET` / `POST` / `DELETE`, used by `pg-ha-ctl recover`), `POST /member` (used by `pg-ha-ctl member add`), `POST /member/{node_id}/promote` (`pg-ha-ctl member promote`), `DELETE /member/{node_id}` (`pg-ha-ctl member remove`), `DELETE /membership/change` (`pg-ha-ctl member cancel`), and `POST /vote` (the quorum vote request, which peers send with this node's REST credentials) require HTTP Basic Auth when `restapi.username` and `restapi.password` are set in the YAML (and a client certificate when REST mTLS is on). Setting only one of the two is refused at startup. `/` and `/read-write` are aliases of `/primary`. The Docker entrypoint defaults to username `admin` and password `secret`.

> **TLS / HTTPS**: The examples below use `http://`, which is the REST API's default cleartext form. After `restapi.tls` (`cert` + `key`) is configured, the REST API switches to HTTPS. In every example, replace `http://` with `https://` and supply the trust root with `--cacert <ca.crt>`. When mTLS is on (`require_client_cert: true`), also pass `--cert <client.crt> --key <client.key>`. Proxy probes of `/primary` and `/replica` use the same material: on HTTPS they trust `ca_cert`, and on mTLS they present this node's own server certificate. **Basic Auth credentials are protected in transit only after TLS is enabled** — on cleartext HTTP, credentials and management commands are both sent in the clear. In production, enable TLS for the REST API (see "REST API TLS / mTLS" in the deployment guide).

### REST error responses

**BREAKING.** Every REST error (4xx and 5xx) now has the same body, with all three keys always present:
```json
{"code": "dcs_unavailable", "message": "DCS not available", "details": null}
```
- `code` is a fixed snake_case string from the table below. It is the part scripts should match on. New codes may be added; existing codes do not change meaning. `message` is for people and may change between versions. `details` is an object with structured data, or `null`.
- This replaces the earlier shapes `{"error": "..."}` (`/config`, `/wal`, `/vote`, `/history`, `401`) and `{"status": "rejected" | "error", "message": "..."}` (management commands), and the empty or plain-text bodies of unknown routes (`404`), wrong methods (`405`) and malformed request bodies or `/replica?lag=` values. The success replies of the management commands are described under "REST response shapes" below.
- The `503` answers of the health checks (`/primary`, `/`, `/read-write`, `/replica`, `/health`, `/liveness`, `/standby-leader`, `/sync`, `/synchronous`, `/async`, `/asynchronous`) are not errors; their bodies have the fixed shape described under "REST response shapes" below. The `401` response keeps the `WWW-Authenticate: Basic realm="pg-ha"` header.
- HTTP statuses follow RFC 9110. They are unchanged except where the table says otherwise.

| `code` | HTTP | Meaning |
|---|---|---|
| `unauthorized` | 401 | Missing or wrong Basic Auth credentials |
| `invalid_request` | 400 (also 415, 422 from the JSON body parser) | The body is not valid JSON, has the wrong content type, wrong field types or unknown fields, a bad `/replica?lag=` value, or fails validation (`POST /recovery` names and digest) |
| `not_found` | 404 | Unknown route |
| `method_not_allowed` | 405 | The route does not accept this method |
| `invalid_config` | 400 | `PUT` / `PATCH /config` body cannot be applied as a configuration |
| `pg_parameter_rejected` | 400 | `PUT` / `PATCH /config` adds or changes a `postgresql.parameters` entry with an invalid name, or one that pg-ha manages itself |
| `lease_timing_rejected` | 400 | The `ttl` / `loop_wait` / `retry_timeout` change breaks the lease-timing constraint |
| `stored_config_invalid` | 409 on `PATCH /config`, 500 on `GET /config` | The `/config` document stored in the DCS is not a valid configuration (not JSON, or JSON that does not parse as a configuration, which `GET` used to pass through unchanged); repair it with `PUT /config` |
| `command_rejected` | 409 | The HA loop refused the command (ineligible candidate, a switchover that names the current leader as the candidate, no leader, `POST /recovery` state changed, and so on). A refused `POST /recovery` has the recovery assessment (the `GET /recovery` shape) in `details` |
| `command_failed` | 500 | The HA loop ran the command and it failed (for example a stop that did not complete) |
| `leader_lock_held` | 409 | `POST /vote` while the leader lock is held |
| `write_conflict` | 409 | `PUT` / `PATCH /config`: another request changed `/config` after this one read it, and 5 attempts (about 0.4 s in total) of re-reading and retrying on the server all conflicted; nothing was written. Send the same request again |
| `dcs_unavailable` | 503 | No DCS handle, or a DCS read or write failed (status changed from 500 for `/config`) |
| `ha_loop_unavailable` | 503 | The command channel is missing, closed or gave no reply (status changed from 500 when the channel is closed) |
| `busy` | 503 | `GET /wal` or `POST /vote`: too many concurrent calls |
| `timeout` | 503 | `GET /wal` read or `POST /vote` fence timed out |
| `wal_unavailable` | 503 | `GET /wal` or `POST /vote`: probe or fence unavailable or failed, or the timeline is unknown |
| `internal` | 500 | Unexpected server error, for example `GET /recovery` getting no assessment from the HA loop |
| `member_change_refused` | 409 | `POST /member`, `POST /member/{node_id}/promote`, `DELETE /member/{node_id}`: the current state does not allow a membership change; `details.reason` is one of `change_in_progress`, `voter_offline`, `voter_not_caught_up`, `no_primary`, `cluster_paused`, `recovery_grant_active`, `switchover_pending`, `sync_not_settled`, `member_limit` (add only), `learner_not_caught_up` (promote only, with `details.lag_entries`), `target_holds_leader_lock`, `target_is_sync_leader`, `cascade_source`, `sync_would_degrade` or `would_leave_no_voters` (the last five for remove only) |
| `member_not_found` | 404 | `POST /member/{node_id}/promote`, `DELETE /member/{node_id}`: the node is not in the Raft membership (for a remove: nor in the removed-node record) (`details.reason` is `not_a_member`); `DELETE /membership/change`: there is no change to cancel (`details.reason` is `no_change`) |
| `membership_joint` | 503 | a promote stopped in the joint configuration; `details.joint_voters` lists the `node_id`s of the two voter sets. Run the same `member promote` again to finish it, or `member cancel` to roll it back |
| `change_past_point_of_no_return` | 409 | `DELETE /membership/change`: the joint configuration involves a removed node, or a removal has written its tombstone (or changed the membership); it can only be completed, not rolled back |
| `node_removed` | 409 | a membership operation was sent to a node that was removed: the cluster refuses its requests by the tombstone. Send it to another node |
| `member_conflict` | 409 | `POST /member`: the id, address or name collides with an existing member; `details.reason` is one of `node_id_removed`, `node_id_in_use`, `addr_in_use`, `name_in_use`; `DELETE /member/{node_id}`: `name` differs from the name in the node's member record (`details.reason` is `name`) |
| `joiner_mismatch` | 409 | `POST /member`: the node at the address answered, but not as the request said; `details.reason` is one of `node_id`, `name`, `other_cluster`, `not_pristine` |
| `joiner_unreachable` | 502 | `POST /member`: the node at the address did not answer, or its answer is not a pg-ha identify answer; `details.addr` is the address that was tried |
| `no_raft_leader` | 503 | `POST /member`, `POST /member/{node_id}/promote`, `DELETE /member/{node_id}`, `DELETE /membership/change`: no Raft leader within 5 seconds |
| `raft_unavailable` | 503 | `POST /member`, `POST /member/{node_id}/promote`, `DELETE /member/{node_id}`, `DELETE /membership/change`: the Raft leader could not be reached or did not finish in time (60 seconds for a forwarded remove, 15 for the others; `details.reason` is `write_conflict` when the tombstone write kept conflicting). Running the same command again is safe (a promote reports `membership_joint` first when it stopped in the joint configuration) |
Basic Auth now compares the user name and password in constant time. The undocumented `Authorization: Bearer <base64(user:password)>` form is removed; send `Authorization: Basic <base64(user:password)>` (`curl -u`, `pg-ha-ctl --username` and the peer vote call already do).

### REST response shapes

**BREAKING (v0.2.0).** The bodies of the health checks, `/node`, `/cluster`, `/history`, the management commands, `/recovery` and `/config` now have a fixed shape: every key is always present, and a missing value is `null`, never an omitted key. Scripts can read the keys directly.

- `/patroni` is removed. There is no alias, and a request to it gets a `404` error object. Use `/node`.
- Renamed fields: `replication_lag` on `/node` is now `replication_lag_bytes`; `lag` in the health checks is now `replication_lag_bytes`; the limit of `/replica?lag=N` is echoed as `lag_limit_bytes` (it was `max_lag`).
- Node identity (new in v0.2.1, backward compatible: keys are only added): `/node` has `node_id` (16 lowercase hex digits) and `cluster_id` (32 lowercase hex digits, `null` until the node belongs to a cluster). `/cluster` has a top-level `cluster_id`, and every member has `node_id` (`null` when its member record has none, for example a node on an older version). Ids are hex **strings**, not numbers: integers above 2^53 lose precision in JSON parsers. `/node` and `/cluster` need no authentication, and an id is not a credential. `pg-ha-ctl list` has one more column, `Node ID`.
- Raft role (keys only added): `/node` has `raft_role`: `leader`, `follower` (voting member) or `learner`. It is `null` when the node is in no Raft membership, for example a node that lost its data directory and waits to be added (scenario 5a).
- LSNs are strings in the PostgreSQL `pg_lsn` form (`%X/%X`, upper-case hexadecimal, for example `"0/3039"`), and `null` when unknown. This applies to `wal_position` on `/node` and in the health checks, to `lsn` on `/history`, and to `wal_position` and `timeline_history[].switchpoint` on `/wal` and `/vote`.
- **The node-to-node protocol (`GET /wal`, `POST /vote`) changes too.** Their `200` answers have one fixed shape (see "`GET /wal`" below). `wal_position` and `switchpoint` change from numbers to LSN strings, `/vote` gains `pg_ha_version` and `timeline_history`, and `/wal` gains `fenced` (`false`). Readers accept only the new shape and do not read numbers and strings both: an answer with a number or an invalid LSN is a bad answer and counts as no vote (fail closed). **A mixed-version cluster therefore cannot hold quorum elections**: a v0.2.0 candidate cannot read an older node's answer, and an older candidate cannot read a v0.2.0 answer. Every node must run the same version, stopped and started together; there is no rolling upgrade.
- `timestamp` on `/history` is an RFC 3339 UTC string (for example `2026-11-26T06:20:29Z`), no longer Unix seconds. The history format stored in the DCS is unchanged.
- `recovery.expires_in_s` on `/cluster` is now `expires_in_ms`, in milliseconds; `GET /recovery` reports the same grant as `expires_in_ms` too. Every `/cluster` member always has `replicatefrom`, `election` always has `hint`, and `recovery` is always present (`null` when there is no grant).
- The 11 health checks (`/primary`, `/`, `/read-write`, `/replica`, `/health`, `/liveness`, `/standby-leader`, `/sync`, `/synchronous`, `/async`, `/asynchronous`) return the same body, with the same shape for 200 and 503:
```json
{
  "name": "node1",
  "role": "primary",
  "state": "running",
  "timeline": 1,
  "wal_position": "0/BC614E",
  "replication_lag_bytes": 0,
  "lag_limit_bytes": null,
  "reason": null
}
```

`name`, `role` and `state` come from this node's current state (`role` and `state` are lowercase strings). `timeline` is a number or `null`, `wal_position` is a string or `null`, and `replication_lag_bytes` is `null` when unknown (the answer can still be 200). `lag_limit_bytes` has a value only when `/replica?lag=N` was given the parameter. `reason` is `null` on 200 and a fixed code from the table below on 503; scripts should match on it. New codes may be added, and existing codes do not change meaning. A route checks its conditions in the order of the table, and the first match wins.

| Route | `reason` on 503 (in check order) |
|---|---|
| `/primary`, `/`, `/read-write` | `ha_loop_stalled`, `pg_not_running`, `pg_not_ready`, `shutting_down` (during shutdown), `not_primary` (no leader lock, role is not primary, or recovery is observed or unknown) |
| `/replica` | `ha_loop_stalled`, `insufficient_parameters`, `replay_stuck`, `pg_not_running`, `pg_not_ready`, `not_replica`, `rewind_check_pending`, `leaderless_stuck`, `noloadbalance` (tag), `lag_exceeds_threshold` (`?lag=N` and a known lag above N) |
| `/health` | `pg_not_running` |
| `/liveness` | `ha_loop_stalled` (the HA loop has not run within `ttl`) |
| `/standby-leader` | `ha_loop_stalled`, `not_standby_leader` |
| `/sync`, `/synchronous` | `ha_loop_stalled`, `insufficient_parameters`, `replay_stuck`, `pg_not_running`, `pg_not_ready`, `not_replica`, `rewind_check_pending`, `leaderless_stuck`, `not_sync_standby` |
| `/async`, `/asynchronous` | `ha_loop_stalled`, `insufficient_parameters`, `replay_stuck`, `pg_not_running`, `pg_not_ready`, `not_replica`, `rewind_check_pending`, `leaderless_stuck`, `is_sync_standby` |

`ha_loop_stalled` means this node's HA loop has not run within `ttl`, by exactly the rule `/liveness` uses. Every role check except `/health`, `/liveness`, `/node` and `/cluster` tests it first and no longer answers 200 from the state the loop published before it stopped (a load balancer now sees 503 and stops sending traffic to a node whose PostgreSQL does not answer). `insufficient_parameters` means PostgreSQL on this standby is not running because one of `max_connections`, `max_prepared_transactions`, `max_locks_per_transaction`, `max_wal_senders` or `max_worker_processes` is lower here than on the primary and no start could raise it (see "Scenario 9"); it is checked before `replay_stuck` and `pg_not_running` because it names the cause, and `/node` says what to do next. `replay_stuck` means this standby has received WAL it has not replayed and its replay position has not moved for the stuck bound (see "Replica check"); it is checked before `pg_not_ready` because a stuck node is advertised as `unknown`. `pg_not_running` means the PostgreSQL process is not running; `pg_not_ready` means the process is running but `state` is not `running` (it is starting, or pg-ha cannot vouch for it), and `/health` is still 200 then.
Without a DCS handle, or when the DCS read fails, `/sync` is always 503 (`not_sync_standby`) and `/async` can still be 200 (existing behavior; `/sync` stays fail-closed).

#### Management commands

Success replies are exactly `{"message": "..."}`; the `status` and `assessment` keys are gone. Errors are the error object above. The status code follows RFC 9110: `202 Accepted` when the work finishes after the reply, `200 OK` when it is done when the reply is sent.

| Request | Success | When the reply is sent |
|---|---|---|
| `POST /switchover` | 202 | The old primary has stopped and released the leader lock; the candidate is not promoted yet |
| `POST /failover` | 202 | The failover request is written to the DCS |
| `POST /reinitialize` | 202 | The data directory is removed; the clone runs on the next HA cycle. An error, with the data directory kept, when PostgreSQL runs but cannot be stopped (or `postmaster.pid` still names a live postgres) |
| `POST /restart` | 200 | PostgreSQL has been stopped and started again (on the lock holder the leader lock is renewed throughout, so no failover happens) |
| `POST /cluster/restart` | 202 | The rolling restart plan is stored in the DCS and runs in the background; 200 when no node needs a restart; `dry_run` only returns the plan (see "Cluster rolling restart") |
| `DELETE /switchover` | 200 | Done |
| `POST /recovery`, `DELETE /recovery` | 200 | The DCS write is done |

A refused command is `409 command_rejected`, an invalid request `400`, and a command that ran and failed `500 command_failed`. `POST /switchover` that names the current leader as the candidate (`leader` = `candidate` = this node, or only `candidate` = this node) is refused with 409; earlier versions accepted it and released the leader lock with nobody named to take over.

#### `/recovery`

`GET /recovery` (200) is the assessment itself. All nine keys are always present, and a key the outcome does not have is `null`:

```json
{
  "outcome": "needs_acceptance",
  "candidate": "node1",
  "lost": ["node5"],
  "risk": {"possible": true, "pre_timeline_safe": true, "timeline_loss": false, "named_online": false},
  "digest": "64e5784231dd9501e1b54f415268b2f06a41d5c3ec8b5cd0ad42e4e018e8ef6e",
  "reason": null,
  "voters": [
    {"name": "node1", "timeline": 3, "lsn": "0/7083868", "status": "candidate"},
    {"name": "node5", "timeline": null, "lsn": null, "status": "unreachable: transport error"}
  ],
  "quorum": 3,
  "grant": null
}
```

| `outcome` | `candidate` | `lost`, `risk`, `digest` | `reason` |
|---|---|---|---|
| `nothing_to_do`, `blocked` | `null` | `null` | string |
| `will_heal` | string | `null` | string |
| `needs_acceptance` | string | set | `null` |

`voters[].lsn` is an LSN string or `null`, `quorum` is a number or `null`, and `grant` is `null` or `{"candidate", "lost", "expires_in_ms", "current"}` (`expires_in_ms` was `expires_in_s`). The digest is computed as before. `POST /recovery` (200) answers `{"message": "...", "candidate": "node1"}` (it used to carry the assessment under `assessment`); `DELETE /recovery` (200) answers `{"message": "..."}`. A refused `POST /recovery` (409) carries the assessment in `details`.

#### `/config`

`GET /config` and the `200` answers of `PUT` and `PATCH /config` have the same body: every key below is always present, and a key that is not set is `null` (the same meaning as `null` in a `PATCH`, which removes the key). The keys are the YAML configuration keys, so `ttl`, `loop_wait` and `retry_timeout` stay in seconds without a unit suffix. `postgresql` is `null` or `{"parameters": {...}}` (the parameters are a map of your settings), and `standby_cluster` is `null` or an object with `host`, `port`, `primary_slot_name`, `restore_command` and `create_replica_methods`.

```json
{
  "loop_wait": 5,
  "ttl": 15,
  "retry_timeout": 5,
  "maximum_lag_on_failover": null,
  "maximum_lag_on_syncnode": null,
  "synchronous_mode": "quorum",
  "synchronous_mode_strict": null,
  "synchronous_node_count": null,
  "failsafe_mode": null,
  "pause": null,
  "postgresql": {"parameters": {"work_mem": "64MB"}},
  "standby_cluster": null
}
```

**To `PUT` a `GET` body back unchanged**, first remove `synchronous_mode` when it is `null` (or set it to an explicit `"async"`, `"sync"` or `"quorum"`); otherwise the request fails with `400 invalid_config`. `PUT` and `PATCH` both reject an explicit `synchronous_mode: null`, because `null` would silently be read as async and switch synchronous replication off without an error. `null` for every other key can be `PUT` back as is; in `PATCH`, `null` removes a key as before, except that `synchronous_mode` cannot be removed with `null`.

Only the API rendering changed: the document stored in the DCS keeps its format (unset keys are absent), and `PATCH` semantics are unchanged. A stored document that is JSON but not a valid configuration is no longer passed through by `GET`; it answers `500 stored_config_invalid` (repair it with `PUT /config`).

### Primary check

```bash
# 200 means this node is the Primary and holds the leader lock
curl -s -o /dev/null -w "%{http_code}" http://localhost:8008/primary
# 200 → Primary, 503 → not the Primary

# With details (fixed-shape body, see "REST response shapes")
curl -s http://localhost:8008/primary | jq .
```

### Replica check

```bash
# 200 means this node is a healthy replica
curl -s -o /dev/null -w "%{http_code}" http://localhost:8008/replica
# 200 → healthy replica, 503 → not a replica, unhealthy, or tagged noloadbalance ("reason": "noloadbalance")

# Lag-threshold check (unit: bytes)
curl -s http://localhost:8008/replica?lag=1048576 | jq .
# Returns 503 when the known lag exceeds 1MB
# When lag is unknown (no leader record, or a position is missing, such as during failover) it still returns 200, with "replication_lag_bytes": null in the response (fail-open)
```

**When the cluster has no leader and the election is stuck**, `/replica` answers 503 with `"reason": "leaderless_stuck"`, and the proxy takes the node out of the read-only pool. During an ordinary failover (the leader lock is absent for a few seconds) `/replica` stays 200 and never carries that reason. `/sync` and `/async` also answer 503 with `leaderless_stuck` in this state. The cluster counts as stuck only in one of these cases:

- there has been no leader for a whole lock `ttl`;
- this node, as a candidate, had two consecutive votes refused (`InsufficientVotes`, `HigherTimeline`, `BehindPeer`; refusals that waiting fixes, such as a writable primary answering, do not count);
- the DCS could not be read for a whole `ttl` (one failed read does not count).

A new leader clears it on the next cycle (at most `loop_wait`) and `/replica` is 200 again. `/primary` and `/health` are not affected. The `election` object of `GET /cluster` gives this node's view: `stalled` (its last two votes were both refused) and `leaderless_stuck` (any of the three cases). `hint` is `pg-ha-ctl recover` while stuck and `null` otherwise; the procedure is in "Scenario 4b" of this guide (`recover` without flags only reads).

**When a standby's replay is stuck**, `/replica`, `/sync` and `/async` answer 503 with `"reason": "replay_stuck"`, `/node` shows `"replay_stuck": true` and `"state": "unknown"`, `wal_position` is `null`, `pg_ha_replay_stuck` is 1, and `GET /wal` and `POST /vote` answer 503. The node publishes no WAL position in its member record, is advertised as `unknown`, cannot win an election (even as the only candidate) and is not counted as a quorum voter. Without this, a standby that stopped replaying but kept receiving WAL published `max(receive, replay)`, could win, and a promotion would end recovery where replay stopped, losing commits the old primary had acknowledged between the replay point and the received position.

A standby counts as stuck when all of these hold:

- the larger of `pg_last_wal_receive_lsn()` and the receiver's `flushed_lsn` is above `pg_last_wal_replay_lsn()`;
- `pg_last_wal_replay_lsn()` has not changed for the bound, `max(60 s, 3 x ttl)`, measured on a monotonic clock, with received WAL ahead of it at every sample (the `ttl` factor keeps a normal failover, where the lock expires after one `ttl`, inside the bound);
- `recovery_min_apply_delay` is 0.

Whether a WAL receiver is present does not matter, and a paused replay (`pg_wal_replay_pause()`, or PostgreSQL 14+ pausing on insufficient parameter settings) does not excuse the node. Once set, the state holds until the replay position changes, PostgreSQL restarts, the node leaves recovery, or an apply delay is set. An idle standby (`receive == replay`), a disconnected but caught-up standby, a standby with `recovery_min_apply_delay > 0` and a standby that has just restarted are not stuck. The check is conservative: a recovery conflict that blocks replay for longer than the bound also counts, which can only make the node refuse more. Common causes:

1. The local WAL does not match the primary's (a checkpoint written locally on the same timeline, a bad record, a bad CRC): the startup process stops at the bad record.
2. Files in `pg_wal` removed, truncated or damaged under a running or restarted server.
3. A hung or very slow startup process (blocked storage I/O, a full disk, a frozen filesystem).
4. Replay paused by an operator, or by PostgreSQL 14+ after it replays a `PARAMETER_CHANGE` record that raises a setting above this standby's (`recovery has paused`, `hot standby is not possible because of insufficient parameter settings`).
5. A recovery conflict with a long query (a large or `-1` `max_standby_streaming_delay`).
6. After a primary crash, a partial record at the end of the received WAL.

See "Scenario 8" for what to do.

### Synchronous / asynchronous standby checks

Once synchronous replication is enabled, the following endpoints distinguish a synchronous standby from an asynchronous standby (based on the DCS `/sync` list):

```bash
# Synchronous standby: a healthy replica that is on the /sync.sync_standby list → 200
curl -s -o /dev/null -w "%{http_code}" http://localhost:8008/sync
# Alias: /synchronous

# Asynchronous standby: a healthy replica that is not on the sync list → 200
curl -s -o /dev/null -w "%{http_code}" http://localhost:8008/async
# Alias: /asynchronous
```

When synchronous replication is not enabled, or `/sync` is empty: every healthy replica returns 200 for `/async` and 503 for `/sync`. The primary returns 503 for both.

### Health checks

```bash
# Whether PostgreSQL is running
curl -s http://localhost:8008/health | jq .

# Liveness (whether the HA loop has run within the TTL)
curl -s -o /dev/null -w "%{http_code}" http://localhost:8008/liveness

# Full node state
curl -s http://localhost:8008/node | jq .
```

### Prometheus metrics

```bash
curl -s http://localhost:8008/metrics
```

Output (when the values of `pg_ha_replication_lag_bytes` and `pg_ha_timeline` are unknown, the corresponding sample lines are omitted and only the HELP/TYPE lines are kept: there is no timeline when PostgreSQL is not running, and there is no lag when a replica has no leader record or a position is missing):

```
# HELP pg_ha_node_role Current role of this node (1 = active for the labeled role)
# TYPE pg_ha_node_role gauge
pg_ha_node_role{role="primary"} 1
# HELP pg_ha_pg_state Current PostgreSQL state (1 = active for the labeled state)
# TYPE pg_ha_pg_state gauge
pg_ha_pg_state{state="running"} 1
# HELP pg_ha_replication_lag_bytes Replication lag in bytes
# TYPE pg_ha_replication_lag_bytes gauge
pg_ha_replication_lag_bytes 0
# HELP pg_ha_timeline Current PostgreSQL timeline
# TYPE pg_ha_timeline gauge
pg_ha_timeline 1
# HELP pg_ha_dcs_last_seen_seconds Seconds since last successful DCS communication
# TYPE pg_ha_dcs_last_seen_seconds gauge
pg_ha_dcs_last_seen_seconds 2.345
# HELP pg_ha_pending_restart Whether a PostgreSQL restart is pending (1 = pending)
# TYPE pg_ha_pending_restart gauge
pg_ha_pending_restart 0
# HELP pg_ha_is_paused Whether the cluster is in pause mode (1 = paused)
# TYPE pg_ha_is_paused gauge
pg_ha_is_paused 0
# HELP pg_ha_replay_stuck Whether replay is stuck behind received WAL (1 = stuck)
# TYPE pg_ha_replay_stuck gauge
pg_ha_replay_stuck 0
# HELP pg_ha_parameter_overrides Number of parameters this standby runs with above their configured value
# TYPE pg_ha_parameter_overrides gauge
pg_ha_parameter_overrides 0
```

Failsafe does not apply under pg-ha's embedded RaftDcs and has been removed, so there is no `pg_ha_failsafe_active` metric. Cases where consensus cannot be reached are handled by lease-expiry fencing (see [invariants.md](invariants.md) L5 / "Lease-expiry fencing"). See [TODO #4](TODO.md).

---

## Manual switchover

A switchover is a planned primary/standby switch that does not lose data. It requires the current primary to be healthy and reachable.

> ⚠️ **Synchronous replication**: If `synchronous_mode` is `"sync"` or `"quorum"`, the specified `candidate` must be on the current DCS `/sync.sync_standby` list; otherwise the response is **409** (no demote, and the failover key is not written). Confirm the candidate first with each node's `GET /sync` (200 = a healthy replica that is on the list). See "Synchronous replication" below.

```bash
# Specify the leader and the candidate
curl -u admin:secret -X POST http://localhost:8008/switchover \
  -H 'Content-Type: application/json' \
  -d '{"leader": "node1", "candidate": "node2"}'

# No candidate specified (pick the healthiest running member other than this node; this node does not stand.
# When sync is on, the successor must still be on the /sync list. 409 when there is no eligible successor, and no demotion)
curl -u admin:secret -X POST http://localhost:8008/switchover \
  -H 'Content-Type: application/json' \
  -d '{"leader": "node1"}'

# scheduled_at is not yet implemented: a request that includes this field gets 409 rejected (do not rely on it being "scheduled")
curl -u admin:secret -X POST http://localhost:8008/switchover \
  -H 'Content-Type: application/json' \
  -d '{"leader": "node1", "candidate": "node2", "scheduled_at": "2026-10-17T01:00:00Z"}'
```

Response of an immediate switchover (HTTP 202: the leader lock is released, the candidate is promoted afterwards):

```json
{"message": "Switchover initiated, leader lock released"}
```

With `scheduled_at`, the response is HTTP 409 and `message` contains `scheduled switchover is not implemented`. An accepted command answers `{"message": ...}`; every other outcome is the error object (see "REST error responses"). Naming the current leader as the candidate is refused with HTTP 409:

```json
{"code": "command_rejected", "message": "Candidate 'node1' is the current leader; name another member as the candidate", "details": null}
```

An ineligible candidate An ineligible candidate (sync is on and the candidate is not in `/sync`) returns HTTP 409:

```json
{"code": "command_rejected", "message": "Candidate 'node3' is not a synchronous standby (sync mode requires /sync membership)", "details": null}
```

A candidate that does not exist, has `nofailover` or `failover_priority: 0`, or is not Running is also 409. (Candidates are checked against the tags each node publishes in its member record. A node that is itself the designated candidate also refuses to promote when its own config says `nofailover` or `failover_priority: 0`.) A candidate that carries a rewind-check marker (`pg-ha.rewind_check` in `state_dir`, not yet verified with pg_rewind) is also 409, and the same applies to `POST /failover`:

```json
{"code": "command_rejected", "message": "Candidate 'node2' has a rewind-check marker (not yet verified with pg_rewind)", "details": null}
```

After the request is accepted, if the candidate cannot take part in the election under [invariants.md](invariants.md) 1a "D6" (for example it is not on the latest timeline), other nodes log WARN `Designated candidate <c> may not take part in the election (it is not running, is not allowed to fail over, or is not shown to be on the latest timeline); proceeding as if no candidate were designated` and elect as if no candidate had been designated: the `leader` in `/failover` is still excluded, and the lock is not given back to the old primary that just stepped down.

When no candidate is specified, and aside from this node there is no member that is running, allowed to fail over, and (when sync is on) a member of `/sync`, the response is 409. `/failover` is not written, and PostgreSQL is not stopped:

```json
{"code": "command_rejected", "message": "No other running member can take over; refusing switchover without a candidate", "details": null}
```

**Cancel a scheduled switchover:** `DELETE /switchover` can still clear a leftover `pending_switchover` in this process (a historical field). Scheduled switchover is not implemented; do not rely on it in production.

**What an immediate switchover does on the node that initiates it** (it does not run CHECKPOINT first; CHECKPOINT runs only on the shutdown path, when the process receives SIGTERM/SIGINT):

1. Validate the candidate (it exists, is Running, is not nofailover and has no failover_priority 0, has no rewind marker, and meets the synchronous-replication eligibility check). If writing `/failover` fails, abort and return an error, without stopping PostgreSQL
2. Write `{leader, candidate}` to DCS `/failover`
3. Renew the leader lock once (the HA loop does not run while the command executes). If renewal fails, fence according to lease expiry and return the error `Switchover aborted: leader lock renewal failed; ...`
4. Write `standby.signal` and fsync it. When there is a candidate, point `primary_conninfo` in `postgresql.auto.conf` at the candidate; when there is not, delete `primary_conninfo`. Other settings in `postgresql.auto.conf` are kept
5. `pg_ctl stop -m fast`, and change the role to Replica
6. Delete this node's leader lock only after confirming that PostgreSQL has stopped. If the stop fails, the lock is left in place and the response is the error `Switchover initiated, but stopping PostgreSQL failed: ...; pg-ha keeps fencing it and holds the leader lock`. After that, every round renews the lock and retries the stop (see "Switchover stuck" below). When the postmaster does not answer the stop request (it is frozen), the lock is not renewed, it expires, and another node takes over; see the end of "Shutdown stuck". If deleting the lock fails, the lock is also left in place and PostgreSQL is not started (`Not starting PostgreSQL: the leader lock may still be ours ...`). The next round retries the delete. PostgreSQL is started as a standby only after it is confirmed that the lock is no longer ours

```mermaid
sequenceDiagram
    participant Admin as Operator
    participant API as REST API
    participant HA as HA Loop, current primary
    participant DCS as Raft DCS
    participant New as Candidate node

    Admin->>API: POST /switchover {leader, candidate}
    API->>HA: ManagementCommand::Switchover
    Note over HA: When sync is on, the candidate must belong to /sync<br/>otherwise 409: no key is written and there is no demote
    HA->>DCS: Write /failover
    HA->>DCS: Renew the lock once
    HA->>HA: Write standby.signal and primary_conninfo, then pg_ctl stop -m fast
    HA->>DCS: After PostgreSQL stops successfully, delete the leader lock
    API-->>Admin: 202 Accepted, leader lock released
    New->>DCS: Sees the lock is not held, plus the failover key
    Note over New: Acquire the lock only after re-checking its own sync eligibility
    New->>DCS: attempt_to_acquire_leader
    New->>DCS: Write pending to /timeline before promote, CAS
    New->>New: pg_ctl promote
    HA->>HA: Start as a standby. pg_controldata is shut down, so write a rewind-check marker
    HA->>New: SELECT pg_is_in_recovery = f, live confirmation that the new primary is ready
    HA->>HA: Stop, then pg_rewind reports no rewind required, remove the marker, start and follow
```

**Rewind check of the old primary after a switchover**: After the old primary's `pg_ctl stop -m fast`, `pg_controldata` reports `shut down`. On the next start, a rewind-check marker is written according to the startup rules. Logs:

```text
Created rewind-check marker: pg_controldata reports 'shut down' (last ran as a primary)
Starting PostgreSQL as a standby (not holding the leader lock)
```

After the new primary is seen to be ready:

```text
Rewind-check marker present and <new> holds the leader lock — checking with pg_rewind before following
Running pg_rewind to resync from current primary
pg_rewind succeeded; removed the rewind-check marker
```

A normal switchover has no divergence, and pg_rewind reports `no rewind required`. So after every switchover the old primary does one extra pass of "start as a standby → stop → pg_rewind → start again", and during that window it is briefly unavailable for read-only traffic. Until this check finishes, a reverse switchover / failover that names the old primary as the candidate is rejected (409, `Candidate '<old>' has a rewind-check marker (not yet verified with pg_rewind)`). Send it again after the log shows `pg_rewind succeeded`.

> **Credential source**: Both `pg_rewind` and the pre-rewind `psql` liveness probe must connect to the current primary **as a superuser**. A member's `conn_url` **contains no password** (only host/port/dbname/user; the password is not stored in the DCS). These commands take the password from this node's **local** `postgresql.superuser.password` and pass it to the child process through `PGPASSWORD`. Therefore **every node's `postgresql.superuser.password` must match the other nodes in the cluster** (the same cluster superuser); otherwise rewind / the probe cannot connect to the peer primary. Connection strings in the logs are redacted by `redact_connstr` to `password=***`. The password does not appear in command-line arguments or on disk. When the password is empty, `PGPASSWORD` is not set (equivalent to trust/peer/ident authentication).

---

## Manual failover

Failover is the emergency switch used when the primary is unreachable. The current primary does not need to take part.

> ⚠️ **Synchronous replication**: When `synchronous_mode` is `"sync"` or `"quorum"`, a specified `candidate` must likewise belong to the `/sync` list; otherwise **409**. When no candidate is specified, after the election request is written only nodes on the list acquire the lock. If the list is empty, the cluster may have no primary for a long time (acknowledged transactions are preserved). See "Synchronous replication".

```bash
# Specify a candidate
curl -u admin:secret -X POST http://localhost:8008/failover \
  -H 'Content-Type: application/json' \
  -d '{"candidate": "node2"}'

# No candidate specified (pick the healthiest node; when sync is on, still constrained by /sync)
curl -u admin:secret -X POST http://localhost:8008/failover \
  -H 'Content-Type: application/json' \
  -d '{}'
```

Response (HTTP 202: the request is written, the election follows):

```json
{"message": "Failover request submitted"}
```

> ⚠️ **Note**:
> - **Sync off**: Failover may lose WAL that has not yet been replicated to a replica. Prefer a switchover when the primary is still reachable.
> - **Sync on**: When switching to a node on the `/sync` list, commits already acknowledged to the client should still be on the new primary. If the list is empty or the candidate is ineligible, the system would rather not switch than promote an asynchronous replica for the sake of availability.

### TTL of the `/failover` key (intent lifetime)

Switchover / failover write the intent into the DCS `/failover` key. On the normal path, after someone acquires the leader lock this key is cleared (written as an empty string). But if the designated candidate dies before acquiring the lock, or disappears from the member list after the write, that clear step never runs. In the old implementation this key had no TTL and stayed **permanently**. Other nodes kept yielding to a candidate that could never take the lock — the cluster could remain without a primary even though Raft still had a majority. A manual intent issued in a healthy cluster would also linger until some later election resurrected it.

The `/failover` key reuses the cluster's **`ttl`** (the same TTL as the leader lease, default 30s, changing with the dynamic `ttl` from `PATCH /config`; **it is not a new configuration item**):

- A **non-empty** intent is valid for at most about `ttl` seconds. If the designated candidate does not take over within this window, the key expires and disappears on its own, and the cluster returns to a normal "whoever is healthiest" election. A dead candidate can no longer leave the cluster without a primary forever.
- The **clear** semantics are unchanged: writing an empty string after a successful lock acquisition still clears the key (an empty value carries no TTL, and reading it back does not parse it as an intent).
- Because scheduled switchover is not implemented (`scheduled_at` is always 409), `/failover` carries only "immediate" intents, and a short TTL does not risk cutting off a future plan.

So after a switchover / failover is issued, if the expected switch does not happen within about `ttl` seconds (for example the candidate is down), there is no need to clear the key by hand — it expires on its own, and the cluster then elects a primary normally.

---

## Dynamic configuration changes

Dynamic configuration is stored in the DCS `/config` key. Every node detects and applies changes automatically on each HA cycle.

### Read the current configuration

```bash
curl -u admin:secret http://localhost:8008/config | jq .
```

### Partial update (PATCH)

`PUT` and `PATCH /config` write against the document version they read. When another request changed `/config` between the read and the write, the server merges and validates again on the new document and retries (up to 5 attempts), so concurrent `PATCH` requests that change different keys all take effect. Only when all 5 attempts conflict does it answer `409 write_conflict`; nothing was written and the same request can be sent again.

```bash
# Change loop_wait and ttl (the result must satisfy "HA timing-parameter constraints" below; otherwise 400 is returned and nothing is written)
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{
    "loop_wait": 15,
    "ttl": 45
  }'

# Change PG parameters (ones that need a reload)
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{
    "postgresql": {
      "parameters": {
        "work_mem": "128MB",
        "effective_cache_size": "8GB"
      }
    }
  }'

# Delete a configuration item (set it to null)
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{
    "maximum_lag_on_failover": null
  }'

# Enable pause mode (stop automatic failover)
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{"pause": true}'

# Disable pause mode
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{"pause": false}'

# Enable synchronous replication (default "async"; "sync" = priority-based, "quorum" = quorum-based)
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{
    "synchronous_mode": "sync",
    "synchronous_mode_strict": false,
    "synchronous_node_count": 1
  }'

# Disable synchronous replication (back to asynchronous)
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{"synchronous_mode": "async"}'
```

### Full replacement (PUT)

```bash
curl -u admin:secret -X PUT http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{
    "loop_wait": 10,
    "ttl": 30,
    "retry_timeout": 10,
    "maximum_lag_on_failover": 1048576,
    "postgresql": {
      "parameters": {
        "work_mem": "64MB",
        "max_connections": "200"
      }
    }
  }'
```

### How configuration changes take effect

| Parameter type | How it takes effect | Example |
|---------|---------|------|
| HA parameters | Applied immediately on the next cycle | `loop_wait`, `ttl`, `pause` |
| Synchronous-replication parameters | On the primary's next cycle: change PG and write DCS `/sync` (two phases) | `synchronous_mode`, `synchronous_mode_strict`, `synchronous_node_count`, `maximum_lag_on_syncnode` |
| PG reload parameters | Each node writes the value with `ALTER SYSTEM SET` (into `postgresql.auto.conf`) and reloads the configuration | `work_mem`, `effective_cache_size`, `checkpoint_timeout` |
| PG restart parameters | Written the same way, and the `pending_restart` flag is set; PostgreSQL does not restart automatically | `max_connections`, `shared_buffers`, `wal_level`, `max_wal_senders` |
| `failsafe_mode` | Kept for backward compatibility, but a **no-op** (failsafe does not apply under RaftDcs) | See [TODO #4](TODO.md) |
| `standby_cluster` | Next cycle: the node holding the lock switches to following the remote | See "Standby cluster" below |

`postgresql.parameters` in `/config` applies to every node, each one writing its own PostgreSQL, and wins over the same name in the node's `pg-ha.yml`. A name removed from `/config` (`null`) is reset on every node, so it returns to the value in `pg-ha.yml` or the PostgreSQL default. A node whose PostgreSQL is not running applies the parameters once it runs again. PostgreSQL checks each value itself: a value it rejects is not applied and is logged as an ERROR on that node, and the other parameters are still applied. `PUT` and `PATCH /config` answer `400 pg_parameter_rejected` and write nothing when an added or changed entry is not a valid parameter name, or is a setting pg-ha manages on each node: `listen_addresses`, `port`, `hot_standby`, `primary_conninfo`, `primary_slot_name`, `synchronous_standby_names`, `data_directory`, `config_file`, `hba_file`, `ident_file`, `unix_socket_directories`. A key removed from `ttl`, `loop_wait` or `retry_timeout` returns to the value in the node's own `pg-ha.yml`.

#### Restart order for parameters that need a restart
PostgreSQL refuses to start a standby, and stops replay on a running one, when one of these parameters is lower on the standby than the value the primary ran with: `max_connections`, `max_prepared_transactions`, `max_locks_per_transaction`, `max_wal_senders`, `max_worker_processes`. The order matters:
- **To raise** one of them: restart the standbys first, the primary last. A standby restarted with the higher value is fine while the primary still runs the lower one.
- **To lower** one of them: restart the primary first. Restart each standby only after it has replayed the primary's change (the parameter is lower in `pg_controldata` on the standby, or `SHOW` on the primary shows the new value and the standby's replay has passed the restart).
If a standby is restarted in the wrong order, pg-ha does not hold it. A standby start works out, from its `pg_controldata` and, if PostgreSQL still refuses, from the refusal in the PostgreSQL log (the value of a `PARAMETER_CHANGE` record met while replaying), the value PostgreSQL requires, and starts PostgreSQL with the higher of that value and the configured one (`-c name=value` on `pg_ctl start`). Nothing is written to `postgresql.auto.conf` or `/config`. pg-ha logs one WARN per parameter (`max_connections: configured 100, starting with 120 because ...`), `/node` shows `parameter_overrides` (`name`, `configured`, `running`), `pending_restart: true` and a `next_step`, `GET /cluster` members show `parameter_overrides`, and `pg_ha_parameter_overrides` counts them. The standby keeps answering `/replica` 200. When the primary has been restarted with the lower value and this standby has replayed it, restart the standby (`POST /restart`): its `pg_controldata` shows the lower value, no override is needed, and the status clears. A refusal that no start can resolve is not counted as a start failure and never leads to rejoin, `pg_rewind` or a reclone (also not with `remove_data_directory_on_rewind_failure: true`); see "Scenario 9". pg-ha does not reject `PATCH /config` or `POST /restart` for a wrong order: a standby cannot know the primary's value without asking it, and a rejection would also block restarts that are correct. The cluster-wide rolling restart is described in the next subsection.

##### Cluster rolling restart

`pg-ha-ctl restart --pending` restarts every node with `pending_restart: true`, one at a time, in an order PostgreSQL accepts. It checks the cluster after every step and stops at the first problem with a one-line message. `--dry-run` prints the plan and restarts nothing. The same operation is `POST /cluster/restart` (body `{"dry_run": false}`, Basic Auth required; 202 with the plan once started, 200 when nothing needs a restart, `409 command_rejected` with the reason when it is refused). Send it to any node. The plan runs as its own task on the node that received the request and restarts nodes through each node's own `POST /restart`. It does not use the HA loop, so a coordinating node that is the primary still renews the leader lock.

The order is computed from what the nodes report at that moment: (1) standbys with `pending_restart` and no `parameter_overrides`, one at a time, standbys outside `/sync` first, `/sync` members last, ties by name; (2) the primary, if it is `pending_restart`, in place (no switchover, a few seconds without writes); a primary that still carries `parameter_overrides` from an earlier failover is restarted in this step; (3) standbys that still run an old value (`parameter_overrides` not empty) are restarted once more when their `/node` shows `overrides_replayed: true`, which means their `pg_controldata` shows the primary's new value (this happens when a shared-memory parameter was lowered). A standby that already had `parameter_overrides` before the plan starts is restarted only in step (3), because restarting it before the primary would only recreate the override. `--dry-run` cannot list the second restarts that this plan itself causes: the nodes report them only after the primary has been restarted.

After every step the cluster must stay healthy for about 6 seconds before the next step, waiting at most 300 seconds: the DCS leader is still the primary the plan started with and its timeline is unchanged; the primary runs as a primary; every standby has `state` `running`, is replaying, has no `replay_stuck` or `insufficient_parameters`, and has a known replication lag of at most `maximum_lag_on_failover` (1048576 bytes when it is not set); when `/sync` is a quorum value, `sync.settled` in the primary's `GET /cluster` is `true`. Step (3) waits up to 600 seconds for the standby to replay the primary's new value; the message names the node and the parameter. A primary that changes during the plan (a failover) stops it at once.

A plan is refused before it starts in pause mode, with a pending `/failover` request, with a `/recovery` grant, without a leader, while another plan runs, when the cluster is unhealthy at the start, or when a node cannot be reached. A scheduled switchover that was sent to another node is held only in that node's memory and is not visible, so it is not checked.

The first failed step (a failed restart, a timeout, a changed primary) sets the plan to `failed` with the reason in `last_error`. Nothing is rolled back: the cluster stays healthy and some nodes are still `pending_restart`. After fixing the cause, run the same command again; it computes the plan from the nodes' state at that moment and handles only the nodes that still need a restart. Progress is `restart_plan` in `GET /cluster` (`state`, `coordinator`, `primary`, `steps` with `node`, `phase` (`standby`, `primary`, `standby_again`) and `state` per step, `current`, `last_error`); every node shows the same record. `pg-ha-ctl` reads it every 2 seconds while the command runs and prints each change; Ctrl-C ends only the command, not the plan.

The node that runs the plan rewrites the record every 5 seconds. A record not updated for 30 seconds shows `restart_plan.state` `interrupted` (the node that ran it stopped); no other node takes over. Run the command again to continue with the remaining nodes; a run within those 30 seconds is refused with the seconds left. The rule relies on the nodes' wall clocks agreeing to within a few seconds.

Limits: only `pending_restart` nodes are restarted and there is no restart-all option; the primary is only restarted in place; there is no rollback. `pending_restart` is held in the pg-ha process's memory: after pg-ha itself is restarted it is `false` even if PostgreSQL still runs the old value, and the plan does not select such a node.
For a parameter that requires a restart, run this by hand:

```bash
curl -u admin:secret -X POST http://localhost:8008/restart
```

The reply (HTTP 200, `{"message": "PostgreSQL restarted"}`) is sent after PostgreSQL has stopped and started again. On the node that holds the lock, PostgreSQL restarts in place in its original role: pg-ha renews the leader lock before the stop, between the stop and the start, and after the start, so the primary, the timeline and `/history` do not change. A fast stop that does not finish within half of the leader lease (`ttl − watchdog.safety_margin`, 15 s with `ttl: 20`) is escalated once to `-m immediate` (the start then replays WAL in crash recovery). If PostgreSQL does not start within three quarters of the lease, or `pg_ctl start` fails, pg-ha fences it if it is running and releases the lock so a normal failover can follow; the reply is `500 command_failed` with the cause. If a lock renewal fails, PostgreSQL is not started as a primary: before the stop the node is fenced as at any lost renewal, and after the stop PostgreSQL stays stopped and the next cycle releases the lock. A postmaster that never answers the stop is not escalated: the lock is not renewed and expires. On a node that does not hold the lock, pg-ha first prepares according to the startup rules (writes `standby.signal`, and writes a rewind-check marker when `pg_controldata` shows that it last ran as a primary), then stops PostgreSQL and starts it as a standby. If preparation fails, it returns the error `Not restarting PostgreSQL: standby configuration could not be written: ...` and PostgreSQL is left untouched (see [invariants.md](invariants.md) 1a "Startup rules").

### HA timing-parameter constraints

`ttl`, `loop_wait`, `retry_timeout`, and `watchdog.safety_margin` must satisfy:

```text
ttl >= loop_wait + retry_timeout + watchdog.safety_margin, and retry_timeout >= 1
```

Reason: if the lock holder has not successfully renewed again within `ttl` − `safety_margin` seconds of the moment **before** the last renewal **started**, it stops PostgreSQL itself (the leader lease; see [invariants.md](invariants.md) 1a "Leader lease"). A healthy primary must finish one HA cycle (`loop_wait`) and one renewal write (each DCS write waits at most `retry_timeout` seconds, including the wait for a new Raft leader) inside that window. The lock holder's renewal is the one exception: while its lease is valid it may wait for the rest of the lease (at least `retry_timeout`), so a renewal that waits out a Raft election (after the node that leads the Raft cluster fails, that can take several seconds, longer than a short `retry_timeout`) keeps the lock instead of demoting the primary. When the lease runs out first, PostgreSQL is fenced as before. The defaults satisfy 30 ≥ 10 + 10 + 5; the docker development cluster satisfies 20 ≥ 5 + 5 + 5.

Keep `ttl − safety_margin − loop_wait` at about 10 seconds or more (the defaults give 15, the development cluster 10). That is roughly how much lease the lock holder's renewal has left when it starts, and after the node that leads the embedded Raft cluster fails the cluster can be without a Raft leader for several seconds (the other nodes refuse votes for 3 seconds after its last heartbeat, then wait their own election timeout of 1.5 to 3 seconds, longer when two of them campaign at once). With less, the primary can step down during that election although nothing is wrong with it.

- When static configuration (`pg-ha.yml`, environment-variable overrides, `bootstrap.dcs`) does not satisfy this, pg-ha refuses to start, and `--validate-config` reports the same error:
  ```text
  Error: Configuration error: ttl (20) must be >= loop_wait (10) + retry_timeout (6) + watchdog.safety_margin (5) = 21: ...
  ```
  When `bootstrap.dcs` does not satisfy it, the error begins with `bootstrap.dcs:`.
- When `PATCH` / `PUT /config` changes `ttl`, `loop_wait`, or `retry_timeout` and the result does not satisfy the constraint, the response is 400 and the configuration is not written:
  ```json
  {"code": "lease_timing_rejected", "message": "Rejected, configuration not changed: ttl (15) must be >= loop_wait (6) + retry_timeout (5) + watchdog.safety_margin (5) = 16: ...", "details": null}
  ```
  Items absent from the dynamic configuration are computed from the static values of the node that receives the request. `safety_margin` exists only as a static value. A request that does not change these three items is not checked.
- A dynamic change to `ttl` / `retry_timeout` takes effect immediately: both the TTL written into the lock and the DCS-write timeout are read from atomic variables, and `PATCH` / `PUT /config` updates them as soon as validation passes (`RaftDcs::set_lock_timing`). No restart is required. Before increasing `loop_wait`, still confirm that `ttl >= loop_wait + retry_timeout + safety_margin` holds (otherwise the response is 400 and the configuration is not written).

**Old primary under a partition**: After the lock holder loses contact with the majority, it stops PostgreSQL at the latest `ttl − safety_margin` seconds after the last renewal started (default 25 seconds, docker 15 seconds), whether or not the DCS call returns. The majority can acquire the lock at the earliest `ttl` seconds later. This assumes wall-clock skew between nodes is less than `safety_margin`. There is no fencing while paused. Related logs:

| Log | Meaning |
|------|------|
| WARN `DCS write timed out after <n>s (retry_timeout); treating it as failed`, or `(the rest of the leader lease)` for the lock holder's renewal | A DCS write did not finish within `retry_timeout` (the renewal: within the rest of the lease) (for example this node is the Raft leader that lost the majority) and is treated as a failed write. The write may still commit afterward; that is safe ([invariants.md](invariants.md) 1a) |
| DEBUG `DCS write retry <n>: ...`, INFO `DCS write succeeded after <n> retries in <ms> ms` | While the Raft leader is unknown or gone, the write is retried every 250 ms. A primary that used to log `DCS error during lock renewal: ... Forward to leader failed` and demote during a Raft-leader restart or stop now keeps the lock if a new leader appears within the rest of its lease; the error still appears if it does not. A renewal forwarded to a Raft leader that stops answering (for example a frozen node) is not held until the bound: it is sent again as soon as this node no longer sees that node as the Raft leader |
| ERROR `Leader lease expired before the lock renewal completed; fencing PostgreSQL (immediate stop) without waiting for the DCS` | The lease expired, this HA cycle is abandoned, and PostgreSQL is stopped in `immediate` mode |
| ERROR `Leader lease expired before pg_ctl promote; fencing PostgreSQL (immediate stop)` / `Leader lease expired before reporting the leader role; fencing PostgreSQL (immediate stop)` | Renewal returned success, but the lease had already expired by the time it returned (the renewal write was too slow). Do not promote, do not report the primary role, and fence as if the lock had been lost |
| ERROR `Leader lease already expired at shutdown; skipping drain, CHECKPOINT and lock release, fencing PostgreSQL (immediate stop)` | The lease had already expired at shutdown; fence and stop PostgreSQL directly |
| ERROR `Leader lease expired before CHECKPOINT and the PostgreSQL stop finished during shutdown; fencing PostgreSQL (immediate stop) and keeping the leader lock` | Shutdown finalization (CHECKPOINT plus the stop) did not finish within the lease of the last renewal. Fence and stop PostgreSQL, and do not release the lock |
| INFO `Created rewind-check marker: leader lease expired before renewal` | `standby.signal` and a rewind-check marker were written before the fencing stop. Afterward it starts as a standby according to the startup rules, and runs pg_rewind first after seeing the new leader |

If lease fencing appears in a healthy cluster, PostgreSQL or the DCS is usually too slow for one renewal to finish within `ttl − safety_margin`. `ttl` can be increased.

---

## Synchronous replication

### How it works

With PostgreSQL asynchronous replication, the primary returns success to the client immediately after COMMIT, without waiting for any replica to acknowledge. If the primary crashes at that moment, acknowledged transactions from the last few seconds may be lost.

Synchronous replication changes that behavior: on COMMIT, the primary **must wait until at least N synchronous standbys have acknowledged receipt of the WAL** before it returns "success" to the client. This guarantees that a transaction for which the client received "OK" exists on at least 2 nodes.

pg-ha controls which nodes are synchronous standbys through PostgreSQL's `synchronous_standby_names` parameter. The value has two forms:

```
FIRST 1 ("node2")              -- Priority: N is both the number of acknowledgements required and the length of the list (used when `synchronous_mode` is `"sync"`)
ANY 2 ("node1","node2","node3") -- Quorum: any 2 acknowledgements (used when `synchronous_mode` is `"quorum"`)
```

Names are always double-quoted. When `synchronous_node_count = 1`, the list contains only one name. It is not written as `FIRST 1 (node2,node3)`.

### Workflow

On each HA cycle (executed only by the primary), pg-ha:

1. Reads the dynamic configuration from the DCS (`synchronous_mode` and the other parameters)
2. Obtains the state of every cluster member (Running/Crashed, role, WAL position), and reads each standby's live streaming-replication state (`flush_lsn` and so on) from the local `pg_stat_replication`
3. Computes the target `synchronous_standby_names` from the filter conditions and the priority
4. Applies the target to PostgreSQL (`ALTER SYSTEM SET synchronous_standby_names = '...'` plus reload) and publishes it to DCS `/sync`, in **two-phase order** (see "Two-phase transition window" below). The first cycle of each primary term always performs one PostgreSQL write (pg-ha forgets the last applied value when it demotes or rewrites the standby configuration)

**Filter conditions** (all of them must hold before a node can be a sync-standby candidate):

- It is not the primary itself
- The node state is Running
- The node role is Replica
- It does not have a `nosync: true` tag
- **It is actually streaming**: the member must appear in the primary's `pg_stat_replication` (`application_name` = the member name). A node that is only registered as Running in the DCS, but is not really connected to the primary, is not eligible and is not added to `/sync`
- When `maximum_lag_on_syncnode` is configured, that standby's lag (the primary's `flush_lsn` minus the standby's `flush_lsn`) must not exceed the threshold

**Ordering** (`"sync"` only; in `"quorum"` mode every eligible standby is a voter and nothing is cut off, see "Quorum synchronous replication"):

- A larger `sync_priority` tag value ranks earlier
- Equal priorities are ordered by node name, alphabetically

### Two-phase transition window

The DCS `/sync` list and PostgreSQL's `synchronous_standby_names` are not written in one shot. They are written in two steps, in a fixed order, so that **at every moment DCS `/sync` is a subset of PostgreSQL `synchronous_standby_names`** (invariant [S5](invariants.md)). The order is symmetric:

- **Adding a standby**: write it into PostgreSQL's `synchronous_standby_names` first. Write it into DCS `/sync` only after its `flush_lsn` has caught up (it has reached the primary flush LSN recorded at the moment the PostgreSQL list changed, and it is within `maximum_lag_on_syncnode`)
- **Removing a standby**: delete it from DCS `/sync` first, then delete it from PostgreSQL's `synchronous_standby_names`

Even if a cycle is interrupted between the two steps, `/sync` never points at a standby that PostgreSQL is not yet actually waiting on, or is no longer waiting on. The side effect is a **transition window**: the first cycle of a newly promoted primary publishes an empty `/sync` first (or one that contains only itself), then fills standbys in one by one after they catch up. During that time `/sync` may shrink briefly, or even become empty. Per [S5](invariants.md), when `/sync` is empty **no node is allowed to promote**. Failover / switchover is temporarily forbidden, and that is the safe choice: better to have no eligible successor for a short time than to promote a node that has not yet confirmed it is synchronous and lose data. The window closes on its own once the standbys catch up.

### Scenario analysis

#### Normal operation (3 nodes, sync_node_count=1)

```
Primary: node1
synchronous_standby_names = 'FIRST 1 ("node2")'
pg_stat_replication:
  node2 → sync    (first priority; the primary returns COMMIT only after it acknowledges)
  node3 → async   (alternate)
```

#### The sync standby disconnects (node2's network is down)

pg-ha sees that node2 is not Running → recomputes → `'FIRST 1 ("node3")'`
PostgreSQL automatically promotes node3 to sync. Writes are not interrupted.

#### Every replica is down

- `strict_mode = false`: set to the empty string `''`. PostgreSQL falls back to asynchronous replication, and writes do not block
- `strict_mode = true`: set to an **unsatisfiable placeholder list**, `FIRST 1 ("_pg_ha_no_eligible_sync_standby_")`. PostgreSQL blocks every COMMIT until an eligible replica recovers

> ⚠️ **Not `'*'`**: strict blocking **cannot** use `synchronous_standby_names = '*'`. PostgreSQL reads `'*'` as "any connected standby". As soon as one walreceiver connects, the condition is satisfied, and writes are **not** blocked. The way to actually block COMMIT is to write a placeholder name that no standby will ever match (`_pg_ha_no_eligible_sync_standby_` above), so PostgreSQL never receives an acknowledgement.

#### A node rejoins

node2 recovers → pg-ha marks it Running → the next HA cycle recomputes →
`'FIRST 1 ("node2")'` (`sync_node_count` is still 1, so the list contains only the one with higher priority)

#### Manual switchover (the primary moves from node1 to node2)

1. node1 is demoted to a replica → it no longer calls `enforce_synchronous_replication`
2. node2 is promoted to primary → the first cycle computes the new sync list
3. The result is `'FIRST 1 ("node1")'` or `'FIRST 1 ("node3")'`, whichever has the higher priority. With `sync_node_count = 1`, both names are not written

**No leftover**: demotion no longer overwrites `postgresql.auto.conf` (it only replaces `primary_conninfo` / `recovery_target_timeline`). `synchronous_standby_names` stays on the replica and is ignored by PostgreSQL (only the primary reads this parameter). The next time that node becomes primary, pg-ha writes the current desired value again on the first cycle.

#### Failover (the primary crashes)

1. The leader lock times out, and a new election makes node2 the primary
2. After node2 promotes, the first cycle computes the sync list
3. node1 (already crashed) is filtered out → `'FIRST 1 ("node3")'`

### Quorum synchronous replication

This section covers `synchronous_mode: "quorum"`. The general parameters are under "Configuration parameters" below.

#### Choosing async, sync or quorum

| | `"async"` | `"sync"` (priority-based) | `"quorum"` |
|---|---|---|---|
| COMMIT returns after | the primary wrote locally | the N standbys of the `FIRST N` list acknowledged | any N of the voters acknowledged (`ANY N`) |
| An acknowledged commit survives losing the primary | no guarantee | yes: every name in `/sync` holds it, and only `/sync` members may be promoted | yes: a candidate has to win a live vote against the voters' WAL positions |
| A slow or unreachable standby | no effect | commits wait for the standbys on the list | no effect while N voters keep up |
| Who may become primary | any eligible node | only nodes in `/sync` | only voters that win the vote |
| What failover needs | the lock | a non-empty `/sync` | `q = \|V\| − N` other voters online and answering `POST /vote` |
| Extra requirements | none | none | the same pg-ha version on every node; peers reach each other's REST port (`POST /vote`); a watchdog is advised |

Pick `"async"` when losing the last seconds of commits on a primary failure is acceptable. Pick `"sync"` for most clusters (see "How to choose" below). Pick `"quorum"` when one slow standby must not stall writes, or when the cluster has 5 or more nodes and should tolerate several failures during a failover (see the table in "Choosing `synchronous_node_count`"). With 3 nodes and `synchronous_node_count: 1`, quorum only removes the stall from one slow standby. It does not let a failover survive another failed node.

#### Terms

- **V**: the voter set, the names in `/sync.sync_standby`. Only standbys, never the leader.
- **q**: `/sync.quorum` when `/sync.kind` is `quorum`. The number of other voters a candidate must collect.
- **n**: the number in PostgreSQL's `synchronous_standby_names = 'ANY n (V)'`. PostgreSQL makes COMMIT wait until any `n` voters have flushed the WAL.
- **Settled** means `q = |V| − n` with `n ≥ 1`. In that state a failover can be won.

Why it is safe: an acknowledged commit sits on at least `n` voters, so at most `|V| − n = q` voters lack it. A candidate plus any `q` other voters is `q + 1` voters, so at least one of them holds the commit. If the candidate is not behind any of the voters it asked, it holds the commit too. `quorum_vote_decision` in `quorum.rs` is that rule.

The leader's quorum executor (`ha/quorum_sync.rs`) maintains V, q and n. V is every standby that is `Running`, has the Replica role, is not tagged `nosync`, is streaming (it appears in the primary's `pg_stat_replication`) and, when `maximum_lag_on_syncnode` is set, is within that lag. `n` is `synchronous_node_count`; without strict mode it is capped at the number of eligible standbys. With `synchronous_mode_strict: true` and fewer eligible standbys than `n`, the executor writes the blocking placeholder list and writes stop.

#### What happens at failover

Before a node asks for the leader lock, it must win a live vote (`ha/vote.rs`, `quorum/round.rs`):

1. The candidate reads its own WAL position and timeline from PostgreSQL, and sends `POST /vote` to every voter that is a `Running` member with an API URL (see the next section). Each peer request is limited to 2 s and the whole round to 3 s. The own read runs at the same time, so the vote takes at most 3 s.
2. The vote is refused when: the candidate is not in V; any answering node reports it is not in recovery (a writable primary is alive); a voter is on a newer timeline; a voter on the same timeline is ahead of the candidate; or fewer than `q` other voters on the candidate's timeline answered. Voters on an older timeline do not count. Unreachable voters simply do not answer.
3. Every failure is a refusal, not an error. The candidate stays a follower, tries again in the next cycle, and no lock is taken: no primary rather than a lost commit. If `maximum_lag_on_failover` is set, the same live values are checked against it.
4. When no voter could be contacted the log carries a WARN that points at `restapi.tls`, `ca_cert` and the client certificate.
5. After the vote and the lock, the new primary first sets PostgreSQL to `ANY n' (V')` and waits (at most 2 s) until `SHOW synchronous_standby_names` shows it. Here `V' = (V without the new primary) + the old leader` and `n' = |V| − q`. Only then does it run `pg_ctl promote`. If this fails it does not promote and gives the lock back. Afterwards it writes `/sync` as `(V', q)`. The new primary therefore never accepts writes under a weaker setting than the old one.

A switchover or a failover with a `candidate` is checked up front with the same inputs, so the old leader does not give up the lock for a candidate that cannot win. See the known limitation below for the 409 messages.

#### `POST /vote`: a voter stops streaming from the old primary first

The candidate does not ask a voter for a plain read. On `POST /vote` the voter, in order: removes `primary_conninfo` from `postgresql.auto.conf` (it survives a restart) and reloads; waits until `pg_stat_wal_receiver` has no row and the live `primary_conninfo` is empty, which confirms it no longer streams from the old primary; only then reads its WAL position, and checks the fence again after the read; finally answers with JSON of the same shape as `GET /wal`, with `"fenced": true`.

- Any step that cannot be confirmed (timeout, PostgreSQL older than 13, which cannot reload `primary_conninfo`, DCS unavailable, too many concurrent calls) answers `503`, and the candidate counts it as no vote. A voter that did not confirm is not counted, so with too many such voters there is no failover (no primary, but no lost commit).
- It is served only while the leader lock is free in the DCS; with a lock holder it answers `409`, because it changes configuration. It shares its concurrency limit with `/wal`. Unlike `/wal`, it is a mutating endpoint and uses the same protection as `/switchover`: when `restapi.username` and `restapi.password` are set it requires HTTP Basic Auth (otherwise `401`), and with REST mTLS the caller must present a client certificate. The candidate sends this node's own `restapi` credentials and client certificate, so every node must use the same REST credentials and CA. If a peer answers `401` or `403`, the candidate logs an error naming the peer; fix the credentials, because otherwise no vote succeeds and there is no failover. When REST auth is not configured, `/vote` is open like the other mutating endpoints.
- The candidate never retries the request.
- The follow loop points a fenced voter at the next lock holder (a missing `primary_conninfo` counts as a changed upstream). After a new primary is elected the voters follow it. If the old primary comes back after its lock expired, they follow it again, and each change restarts PostgreSQL once (throttled by `is_recently_reconfigured`). Until some leader holds the lock, fenced voters do not replicate.

#### `GET /wal`

`GET /wal` returns this node's live WAL position, read from PostgreSQL at request time (not the copy published in the member record):

```json
{"name": "node2", "scope": "prod-cluster", "timeline": 3, "wal_position": "0/5000000", "pg_in_recovery": true,
 "pg_ha_version": "0.2.0", "fenced": false,
 "timeline_history": [{"timeline": 1, "switchpoint": "0/4000060"}, {"timeline": 2, "switchpoint": "0/47000E0"}]}
```
- All eight keys are always present, and the `200` answers of `GET /wal` and `POST /vote` have the same shape; `fenced` is `false` on `GET /wal` and `true` on `POST /vote`. `wal_position` and `switchpoint` are LSN strings (`%X/%X`, for example `"0/5000000"`), and `timeline` is a number.
- `timeline_history` is always an array of `{"timeline", "switchpoint"}` objects. It is this node's own `pg_wal/<timeline>.history` for the timeline it reports: each ancestor timeline and the LSN where it ended. On timeline 1, or when the file is missing or unreadable, it is `[]`, never omitted and never `null`. `[]` means "this node has no history to report"; a reader treats it as "no ancestors known", so the prefix rule counts no voter on an older timeline, the same fail-closed result as a missing history file. The meaning of the rule is unchanged. `pg-ha-ctl recover` uses the candidate's entry, so the explain counts older-timeline voters with the same prefix rule as the candidate's own vote, whichever node serves the explain.
- It exists so a candidate can compare live positions during the vote. The published `wal_position` is refreshed only once per `loop_wait` and can be stale, which is acceptable for the priority election but not for quorum.
- It needs **no authentication**, like the health checks, so peers can call it without sharing Basic Auth credentials. It exposes the node name, the cluster scope, the timeline, the WAL position and the recovery flag. Limit access to the REST port to the cluster nodes and your monitoring (firewall or network policy), as you would for the other open endpoints.
- Each call opens a PostgreSQL superuser connection, so at most 8 run at the same time. Beyond that, and also when the probe is unavailable, times out (1.8 s), fails, or the timeline is unknown, it answers `503` (the error object, see "REST error responses"; `code` is `wal_unavailable`, `timeout` or `busy`, and `busy` when the limit is hit). A 503 simply means no vote from this node.
- With `restapi.tls` the peers call over HTTPS and trust `ca_cert`. With `require_client_cert: true` the caller presents its own server certificate, so every node's certificate must be accepted by every other node's CA.
- Every node must be able to reach every other node's REST port (`api_url` in the member record). Otherwise nobody can win a vote and a failover leaves the cluster without a primary.

#### The mark and the gate

Raising `q` or adding a voter is done immediately and first. Lowering `q` is gated, because a lower `q` is only safe once enough voters are known to hold everything acknowledged under the older setting.

- Whenever the leader sees (with `SHOW`) that the shape of `synchronous_standby_names` has changed, it records a mark: the primary's flush LSN at that moment. Every commit acknowledged under an older shape is at or below the mark.
- `q` is lowered to `q'` only when the voters that have not flushed up to the mark number at most `q'`. The test is strict: `flush_lsn >= mark`, with no `maximum_lag_on_syncnode` slack. A voter with no row in `pg_stat_replication` has not caught up.
- A mark taken in the current cycle never allows a relaxation, so there is one more observation cycle after every PostgreSQL change. `q` is also not lowered while the value in force cannot be read as `(S, n)` (an unparseable value, one containing `*`, or one that blocks every commit); the executor replaces such a value with its own.

What an operator sees: after enabling quorum or after a membership change, `GET /cluster` on the leader shows `sync.settled: false` until it turns `true` (about three HA cycles: 14 s after the PATCH on the dev cluster, where `loop_wait` is 5 s). While `q > |V| − n` no candidate can win the vote.

#### Enabling and disabling

Enable it like any other mode, on any node:

```bash
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{"synchronous_mode": "quorum", "synchronous_node_count": 2}'
```

- Every node must already run the same pg-ha version (see below). Check `GET /wal` on every node first.
- **Order of writes when enabling from async**: the leader writes `/sync` as `(V, q = |V| − n)` first and sets PostgreSQL to `ANY n (V)` second. If the primary dies right after the switch, a candidate can still win the vote. After a crash between the two writes only the PostgreSQL step is left. (The reverse order would acknowledge quorum commits while the DCS did not know the voters.) From `"sync"`, the executor converts `/sync` to `kind: quorum` in one write and then rewrites `FIRST n (...)` as `ANY n (...)`.
- Wait until the leader's `GET /cluster` shows `sync.settled: true` before planned disruptive work (maintenance, switchover, killing nodes).
- **Disabling** (`"async"` or `"sync"`): the executor keeps running while `/sync` is still `kind: quorum`. When the switch starts with `q < |V|` in `/sync`, `/sync` never records `q ≥ |V|` on the way out, so a candidate can always win the vote and there is no leaderless window. If `/sync` already has `q ≥ |V|` at the start (for example left by an older binary mid-leave), the window remains. For `"async"` it first empties `synchronous_standby_names` while `/sync` keeps `q < |V|`. It then waits until every voter in V has caught up to the mark taken after the empty value was written, and only then hands off with one write of `(V = {}, q = 0)`, which is already the priority form (there is no second write). Until then `/sync` stays as it is, `sync.settled` in `GET /cluster` is `false`, and the leader logs a rate-limited WARN line naming the lagging voters. If a voter is down and never catches up, the hand-off waits indefinitely and an operator has to step in: bring the voter back (the hand-off then completes on its own), or set `synchronous_mode` back to `"quorum"` to stay in quorum. Removing a member from a running cluster is not supported yet. For `"sync"` it makes one write `(V*, min(q, max(q*, |V* ∖ caught_up|)))`, only when that `q` is below `|V*|` (otherwise it waits), and it hands over to the priority code once V equals the list, the list length equals `n` and `q` is 0. Guarantee: commits acknowledged under quorum are kept through the switch, because the hand-off waits for all voters to catch up. With `"async"` the cost is that the hand-off may wait while a voter is down. Commits after the switch follow the new mode: with `"async"` they are not guaranteed, with `"sync"` the priority rules apply.

#### Choosing `synchronous_node_count`

A commit waits for `n` voters. A failover needs `q = |V| − n` of the other voters, so it works while at most `n − 1` other voters are down. `V` is every eligible standby, so `|V|` is the cluster size minus 1.

| Cluster | `synchronous_node_count` | n | q | Other voters that may be down at failover |
|---|---|---|---|---|
| 3 nodes (V = 2) | 1 | 1 | 1 | 0 |
| 5 nodes (V = 4) | 1 | 1 | 3 | 0 (WARN, see below) |
| 5 nodes (V = 4) | 2 | 2 | 2 | 1 |
| 5 nodes (V = 4) | 3 | 3 | 1 | 2 |

A larger count raises commit latency (the n-th fastest voter) and the number of voters that must be streaming for commits to proceed.

#### Tags

- `nofailover: true` (and `failover_priority: 0`): the node can never be elected, but it is still a voter. It acknowledges commits and answers `GET /wal`.
- `nosync: true`: the node is never a voter. It is also not kept as an offline voter.
- `sync_priority`: has no effect in quorum mode, because every eligible standby is a voter (it matters for `"sync"`).
- The tags are read from each node's member record, so a changed tag takes effect after that node's next heartbeat.

#### Log warnings

In quorum mode the leader logs these WARN lines when the condition appears and again every 30 executor cycles while it stays:

- `synchronous_node_count is 1 with <k> eligible voters; a failover then needs almost every voter online (raise synchronous_node_count)`: `n = 1` with 3 or more eligible voters.
- `synchronous_mode quorum without a watchdog (watchdog.mode is off): a hung primary is not fenced (zombie-primary risk)`: `watchdog.mode` is `off` (the default; the other values are `automatic` and `required`). Quorum does not require a watchdog and does not refuse to run without one. The WARN stays: a hung primary does not fence itself, and the voters' fence only blocks its commits while PostgreSQL keeps running; see the zombie section below.
- `every eligible voter is tagged nofailover; they vote but none of them can be elected`.

#### What the guarantee covers

- The guarantee starts when quorum is in force: from the moment PostgreSQL's `ANY n (V)` is in force and `/sync` holds the matching `(V, q)`. Commits made earlier, in async mode, are not covered. A planned mode switch is a human action, and a failover is a fault; the guarantee is built for the second.
- It covers acknowledged commits: a client that got COMMIT without a warning. It does not cover a commit whose wait was cancelled (see the next section).
- When the vote reads the WAL positions the old primary may still be acknowledging commits (`quorum.rs` no longer relies on the old primary stopping by itself). The voters ensure it: each stops streaming from the old primary and confirms that before it reads its WAL position and answers. While the HA loop runs, lease fencing (invariant [L5](invariants.md)) still stops the old primary earlier. When the loop is stalled, once `q` voters have fenced, the old primary cannot collect `n` acknowledgements.
- With `synchronous_mode_strict: false`, when no standby is eligible the executor falls back to an empty list (asynchronous). Commits in that period are not covered, and with an empty `/sync` no node is promoted automatically.

#### Zombie or isolated old primary

An old primary that is cut off from the voters, or hung while the others elect a new primary, is a zombie until it is fenced.

- **Fencing.** While its HA loop runs, a primary that cannot renew the lock fences itself (immediate stop) before the lease ends, which is earlier than the lock expiry other nodes wait for. A hung process (SIGSTOP, a frozen VM, a blocked loop) cannot do that, and PostgreSQL keeps running and stays writable. Only the watchdog resets the host in that case. The default is still `watchdog.mode: off`; setting it to `automatic` or `required` is advised for quorum clusters but not required.
- **Voter fence.** A voter stops streaming from the old primary and confirms it before it answers `POST /vote`. Once a candidate has `q` votes, at most `|V| − q − 1` standbys (fewer than `n`) can still stream from the zombie, so the zombie cannot collect `n` acknowledgements and its COMMITs block. Every acknowledgement it got earlier came from `n` voters that held the commit, and `n + q + 1 > |V|` means the candidate or a fenced voter holds it, so the candidate's WAL position is not before that commit.
- **What clients see on the zombie.** A COMMIT waits for `n` voters and none will answer, so it hangs. Another session on the zombie can already read that row, because PostgreSQL makes the commit visible locally before the wait ends. If the client cancels the wait, or the primary is shut down, PostgreSQL returns the COMMIT with the warning "The transaction has already committed locally, but might not have been replicated to the standby". See the PostgreSQL discussions of [synchronous replication edge cases](https://wiki.postgresql.org/wiki/PgCon_2020_Developer_Unconference/Edge_cases_of_synchronous_replication_in_HA_solutions). That commit was never acknowledged by the voters and can be lost. Treat the warning as an unknown outcome. Reads on the zombie can also miss commits made on the new primary.
- **Why the guarantee still holds for acknowledged commits.** Such a commit is acknowledged only after `n` voters flushed it. The new primary was elected only after a candidate saw `q` voters that are not ahead of it, and the vote is refused if any answering node is a writable primary. The overlap argument above then means the new primary has every acknowledged commit. Commits the zombie writes after the split cannot be acknowledged by voters that now follow the new primary.
- **Remaining limits.** (1) The fence starts only when a candidate starts an election. Until then the zombie can still collect acknowledgements, and the voters that hold those commits keep them safe. In the container tests (3 and 5 nodes, `n` of 1 and 2, 7 SIGSTOP runs) the zombie's last acknowledgement came 0.2 to 1.1 s before the new primary appeared, 0 were acknowledged after it, and 0 acknowledged commits were lost. After that its writes block, with no timeout. (2) PostgreSQL on the zombie keeps running: local reads and writes, and commits whose wait was cancelled (see above), remain until the watchdog resets the host or someone stops the database. (3) A voter that cannot confirm its fence (timeout, PostgreSQL older than 13) is not counted, and with too many of them there is no failover. (4) A fenced voter does not replicate until some leader holds the lock. If the old primary comes back after its lock expired, the voters follow it again and PostgreSQL restarts once on each. (5) This applies to quorum only. `sync` and async do not call `/vote` and have no such guarantee.

#### Known limitation: the window after a failover or a late rejoin, and recovery

**When `q` is temporarily `|V|`.** Two situations still raise `q` to `|V|`. In PG 18 container runs with 3 and 5 nodes it takes about 15 s from the moment `q = |V|` appears until a candidate can win the vote again (the dev cluster has `loop_wait` 5 s; the window scales with `loop_wait`):

1. Right after a failover, while the surviving standbys have not yet started streaming from the new primary. The new primary has no eligible standby yet, so the planner writes `q = |V|`, empties the list and rebuilds it.
2. A voter whose member record has expired comes back. The record lives `ttl` seconds after the node's last heartbeat. A voter that is offline for a shorter time stays in V and its return does not change `q`. After the record expires it is dropped, and its return is an "add voter" step, which raises `q` by one.

A real timeline (3 nodes, PG 18, dev cluster with `loop_wait` 5 s, primary killed; the new primary's `GET /cluster` `sync` was read every second, changes only):

```text
+0s   {"kind":"quorum","n":null,"quorum":1,"settled":null,"voters":["node2","node3"]}
+5s   {"kind":"quorum","n":1,"quorum":2,"settled":false,"voters":["node1","node3"]}
+10s  {"kind":"quorum","n":0,"quorum":2,"settled":false,"voters":["node1","node3"]}
+15s  {"kind":"quorum","n":0,"quorum":0,"settled":true,"voters":[]}
+20s  {"kind":"quorum","n":0,"quorum":0,"settled":false,"voters":["node3"]}
+25s  {"kind":"quorum","n":1,"quorum":0,"settled":true,"voters":["node3"]}
```

The window runs from `+5s` to `+20s`: first `q = |V|` (`+5s`), then `/sync` is emptied (`+15s`; `settled: true` with empty `voters` is only the empty set matching, and no node can be promoted then), and after a voter is back (`+20s`) it takes one more cycle until `n` is 1 again. The `+0s` line is the `/sync` the old primary left (the new primary has not written yet).

The cases that are already closed (#90) are not affected: enabling quorum and a short voter outage no longer open this window.

**While the leader is alive** pg-ha refuses a switchover and a failover with a `candidate` (409, the lock is kept, no demotion): `quorum not settled: failover is impossible until q is relaxed (q=2, voters=2, n=1)`. It also refuses when fewer than `q` other voters are online: `not enough voters online for the candidate to win the vote`. The leader logs `failover is not possible until q is relaxed` as a WARN while `q > |V| − n` (every 30 cycles). Check `sync.settled` on the leader's `GET /cluster` and wait for `true`.

**If the primary is lost inside the window** no voter can win the vote (a candidate collects at most `|V| − 1` votes) and nobody relaxes `q`, because only a leader writes `/sync`. The only node that can be elected is the leader `/sync` records, the primary that was just lost (invariant [S6](invariants.md) (8)): once it is back (the stall ends, the network returns, the process or container restarts) it starts as a standby and, when every online voter answers and none is ahead of it, elects itself again; the timeline goes up by one and `/history` gets an entry with `old_leader` equal to `new_leader`. If it does not come back, the cluster stays without a primary. Acknowledged commits are not lost: the nodes keep their data, only availability is lost.

Wait one `ttl` to see whether the former leader comes back by itself before deciding on `pg-ha-ctl recover`. While it heals, the voters still log the ERROR below and `/replica` answers 503 (`leaderless_stuck`) after about 10 s, and 200 again once the former leader is elected. When the former leader is back but not elected, its own log says why: `quorum vote refused: InsufficientVotes` (a voter that is online did not answer; wait for it to return or for its member record to expire, at most about `ttl`), or the ERROR `This node is /sync's former leader but cannot re-campaign (...)` (a node is ahead of it or on a newer timeline; waiting does not help, use `recover`).

How to detect it (when the former leader does not come back):

- `GET /cluster` on any node shows no member with role `primary`, and `sync.kind` is `"quorum"` with `sync.quorum` greater than or equal to the number of names in `sync.voters`. On a node that is not the leader `sync.n` and `sync.settled` are `null` (only a leader reads `n`), so compare `quorum` with `voters` yourself.
- Candidates log an ERROR once per 60 s: `The cluster has no leader and this candidate cannot collect enough votes (quorum vote refused: InsufficientVotes { got: .., need: .. }); /sync has q=<q> over voters [..]. Voters that cannot answer: ..`. With `q >= |V|` it is logged on the first refusal; with `q < |V|` from the second consecutive refusal.
- On the standbys `/replica` answers 503 with the reason `leaderless_stuck` (see "Replica check"), and `election.leaderless_stuck` in `GET /cluster` is `true`.
- If `q < |V|` the cause is different: fewer than `q` voters are online or answering. That recovers by itself once the voters are back and `GET /wal` works between them.

What does not help (checked in the code, and in the container tests for the restart): restarting pg-ha or PostgreSQL on a voter (the former leader re-campaigns by itself as long as it runs), restarting the old primary (the cluster had no primary 214 s later, `/sync` unchanged), `POST /failover` (refused with 409 when a candidate is named, and the vote still refuses without one), `POST /switchover` (needs a leader), and `PUT`/`PATCH /config` with another `synchronous_mode` (the executor only runs on a leader, and a quorum `/sync` with voters keeps the vote and the membership rule in force whatever the mode says). `/sync` is written only by the leader (invariant [C2](invariants.md)). No REST endpoint or CLI command writes `/sync`. What does help, when voters are gone for good, is `pg-ha-ctl recover` (below): it writes a one-shot `/recovery` grant, not `/sync`.

**The self-heal election starts inside this window too.** After a failover or a return, the election that heals a cluster without a primary ends with a new leader for which no candidate can win a vote for about the next 15 s (`q` is `|V|`, then `/sync` is empty). If that new leader is fenced or lost during this time, the cluster has no primary until it comes back and is elected again (S6 (8)). The usual cause is a stall that keeps the leader from renewing its lock for longer than `ttl − watchdog.safety_margin` (10 s with the development cluster's 15 s ttl and 5 s margin, 25 s with the defaults): the leader logs `Leader lease expired before the lock renewal completed` and stops PostgreSQL, or a DCS write fails with `DCS write timed out`. A host or VM pause, a suspend/resume or a clock step does this. In the container tests before S6 (8) (3 nodes, PG 18) pausing the containers for 6 to 25 s, starting 8 s after the new primary appeared, left the cluster without a primary in 6 of 6 runs; the same pause 35 s after it appeared (window closed) healed it. Now, after the pause, it starts as a standby and is elected again; see the container test `tests/e2e/test_quorum_recampaign.sh`. Without a stall, 51 runs of the self-heal test (c) all healed. Acknowledged commits are not lost.

When the former leader does not come back, detect it with the list below: `GET /cluster` on every node has no `primary` member, `sync.quorum` is at least the number of `sync.voters`, and `election.leaderless_stuck` is `true`. The way out is `pg-ha-ctl recover`. Run it against any node. This is the real output in that state (3 nodes, node1 was fenced, node3 is the candidate, node2 is the voter that is up but behind):

```
$ pg-ha-ctl --endpoint http://127.0.0.1:8008 recover
Quorum recovery: needs acceptance: every voter answers and the vote can never pass (q >= the voters); promoting node3 gives up no commit a voter holds, the online voter node2 leaves the synchronous set until it follows the new primary
  /sync q=2
  voter        timeline            lsn  status
  node2               1       67108960  counted: on timeline 1 below the candidate's 2, at or before the point where the candidate's history left it; may campaign only by abandoning newer history: timeline 1 is not shown to be the latest timeline 2 (begins at 0/4000060); named as given up while online (holds nothing the candidate lacks)
  node3               2       67109280  candidate
  every voter answers and q >= the number of voters: the vote can never pass, only the dead leader could relax q
  online voter given up: node2 (it holds nothing the candidate lacks; the vote refuses if it is ahead; it is left out of the first synchronous set and follows the new primary, a rewind if its WAL diverged)
  candidate: node3
  lost: node2
  commits only the lost voters hold may be lost: no, while it is not ahead (the vote checks again)
  everything acknowledged before the current timeline began is on the candidate: yes
  newer timeline history abandoned: no
To accept this loss, run:
  pg-ha-ctl --endpoint http://127.0.0.1:8008 recover --lost node2 --digest 6735c48757c65967e2b02fc07aa4405a844b1ee496cc818aa30670f384c5a769
```

Run the printed `recover --lost ... --digest ...` command. In the test node3 became the primary one second after the grant, node1 and node2 followed it, `/sync` was rebuilt and `leaderless_stuck` went back to `false`. The only commits not protected by a quorum rule are those the fenced leader acknowledged while `synchronous_standby_names` was empty, which is the window itself (asynchronous, as in any async failover).

Premise: `synchronous_commit` must not be `off`. Otherwise a commit is acknowledged to the client before it is flushed locally, and no quorum election rule (including the former leader's re-campaign and `recover`) can keep acknowledged commits. pg-ha does not enforce this: in quorum mode, when the value pg-ha configures (the local configuration or `/config` `postgresql.parameters`, the latter wins) is `off`, the leader logs the WARN `synchronous_commit is off while synchronous_mode is quorum` once every 10 minutes, and still starts. A value set per role, database or session is not seen by pg-ha and must not be `off` either.

Tuning: `ttl − watchdog.safety_margin` should be longer than the longest stall you expect on the hosts (VM pauses, snapshots, live migration). A longer `ttl` also needs `retry_timeout` and `loop_wait` to fit the rule in "HA timing-parameter constraints". The defaults are unchanged.

**Automatic recovery: the node that comes back after a double failure.** The primary is killed, the newly promoted primary is killed before its end-of-recovery checkpoint completes, and both nodes are started again. The second node starts as a standby with no upstream, its `pg_control` checkpoint still names the old timeline, and pg-ha used to publish that old timeline, so the node looked behind and the election never got evidence. pg-ha now also reads `min_recovery_end_timeline` / `min_recovery_end_lsn` from `pg_control_recovery()`: the timeline counts only once the node's replay position has reached that LSN (it is a lower bound: it can under-report, never over-report). In the PG 18 container runs (3 and 5 nodes) this node shows `min_recovery_end_timeline = 2`, the cluster elects a primary with no command, and none of the rows the writer had acknowledged is lost. The same fix makes a refused vote and a "not the healthiest node" cycle refresh the member record too, so such a standby is not dropped as a voter when its record expires, and labels a standby started this way `replica` (it was `uninitialized`).

**How the vote counts nodes on an older timeline (the prefix rule).** When the candidate is on timeline `T`, a voter on an older timeline is normally not counted (LSNs of different timelines cannot be compared). The exception: the candidate's own `pg_wal/<T>.history` names that timeline as an ancestor that ended at switchpoint `S`, and the voter's live position is `<= S`. Its WAL is then a prefix of the candidate's, the candidate has everything it could have acknowledged, and it counts as a vote. In the PG 18 3-node container run, the new primary that was killed second (timeline 3) came back while the only other voter was still on timeline 2 at the switchpoint; with this rule the cluster elected a primary by itself within 12 s and no acknowledged row was lost. A node past `S`, or on a timeline that is not in the candidate's history, is still not counted, and a node on a newer timeline still refuses. The rule is used only while the candidate is on the latest timeline (see [invariants.md](invariants.md) 1a "D6"), not under the `pg-ha.accept_timeline_loss` override, and not when the history file cannot be read.

**A standby does not restart without a majority.** A standby restarts (or stops) PostgreSQL to rewrite `primary_conninfo` only when the leader lock it would follow is confirmed: the local Raft node sees a leader with a quorum, the upstream answers `GET /wal`, and the lock holder reports `pg_in_recovery=false`. Otherwise PostgreSQL keeps running, a WARN `Not restarting PostgreSQL to follow <node>: <reason>` is logged once a minute, and the next cycle tries again. So when most nodes are down and the local DCS only shows the old lock of a dead node, a standby does not lose, by restarting, the timeline it has streamed.

**What this does not cover (the remaining gap):** a surviving standby that already replayed WAL of the new timeline and then restarts without a receiver still has the old timeline in `pg_control_recovery()`, so it publishes a timeline that is too low. That can only make it lose an election to a node that knows more, or be refused. It cannot lose a commit. If the node that knows the new timeline never returns, those standbys have no evidence to use, the cluster stays without a primary, and `/replica` turns 503 by the rule above: an operator has to step in. If every surviving voter was restarted without an upstream after a promote, they publish the right timeline only after their next restartpoint moves the checkpoint timeline to the new one (at most `checkpoint_timeout`, 5 minutes by default), so healing can take that long.

**Manual recovery: `pg-ha-ctl recover`.** This is for a cluster that has no primary because voters are gone for good (destroyed node, lost disk) and the vote cannot count `q` voters. It does not write `/sync` and has no `--force`. The operator names the lost voters, and the command refuses unless the cluster state still matches what it explained.
1. `pg-ha-ctl recover` with no flags only reads. It asks every member for `GET /wal` (never `POST /vote`, which would fence a voter) and prints one of four answers with an exit code: 0 nothing to do (a leader lock exists), 3 the cluster heals by itself (the normal vote can already pass, wait), 4 refused (the reason is printed: a writable primary exists without the lock, pause mode, `/config` invalid, no voter may campaign, a voter that is up and ahead may not campaign) or needs acceptance, 1 error, 2 usage. When it needs acceptance it prints the candidate, the voters to declare lost, the risk and the exact apply command with a digest:
```console
$ pg-ha-ctl --endpoint http://node1:8008 --username admin --password secret recover
Quorum recovery: needs acceptance: promoting node1 gives up the commits that only node5 may hold
  /sync q=3
  voter        timeline            lsn  status
  node1               3      0/7083868  candidate
  node3               3      0/7083868  counted
  node4               3      0/7083868  counted
  node5               -              -  unreachable: transport error: error sending request for url (http://node5:8008/wal)
  candidate: node1
  lost: node5
  commits only the lost voters hold may be lost: yes
  everything acknowledged before the current timeline began is on the candidate: yes
  newer timeline history abandoned: no
To accept this loss, run:
  pg-ha-ctl --endpoint http://node1:8008 recover --lost node5 --digest 64e5784231dd9501e1b54f415268b2f06a41d5c3ec8b5cd0ad42e4e018e8ef6e
[exit 4]
$ pg-ha-ctl --endpoint http://node1:8008 recover --lost node5 --digest 64e5784231dd9501e1b54f415268b2f06a41d5c3ec8b5cd0ad42e4e018e8ef6e
[200] quorum recovery authorized: node1 may be promoted, accepting the loss of commits that only node5 may hold; the grant expires in 15 s
node1 is the primary (5 s after the grant)
```
2. `recover --lost node5 --digest <digest>` repeats the assessment on the node you call and applies only when the named set equals the voters that cannot be counted now and the digest equals the one computed now (LSNs are not part of the digest; the vote reads them again). It then writes the one-shot DCS key `/recovery` (create-only, TTL = the leader lock TTL, 15 s with the defaults) and waits up to 60 s for `GET /cluster` to show the candidate as primary (`--no-wait` skips the wait). A second apply while a grant exists is refused (exit 4, "already authorized"); `recover --cancel` deletes an unused grant. `GET /cluster` shows an unexpired grant as `recovery` (`candidate`, `lost`, `timeline_loss`, `named_online`, `expires_in_ms`) and `/history` records the promotion as `quorum_recovery` with the reason `quorum recovery: accepted loss of node5; timeline loss: no`.
3. Only the named candidate uses the grant, and only while the leader lock is free and `/sync` and `/timeline` are unchanged since the explain. It runs a fresh `POST /vote` round: every voter outside the named set must answer on its timeline, none ahead, no writable primary anywhere; a voter named as lost that still answers is checked too, and refuses the vote if it is ahead. The new primary sets `ANY 1 (the present voters)` before `pg_ctl promote`. Any acquisition of the lock deletes the grant. If the candidate dies, the grant expires after its TTL and the explain gives a fresh digest.
**What the loss means.** Commits acknowledged under quorum that only the named voters hold are given up. When the number of lost voters is at most `|V| - q - 1`, none can be lost; `risk.possible` in the explain says which case you are in. The lost node, if it returns, is rewound to the new primary and the rows only it held are gone (checked with `pg_rewind` on real PostgreSQL in the container run). The `n` that the dead primary had in force is not stored in the DCS; its `postgresql.auto.conf` may show it, which is a hint only, because a crash between the file write and the reload can leave it one step off.
**Every voter is online and `q >= |V|`.** The normal vote needs `q` other voters, so with `q >= |V|` it can never pass, however many voters answer; the dead leader would have relaxed `q`. If it does not return, `recover` offers a way out in exactly this state: every voter answers, none is a writable primary, and the vote can never pass. It names ONE online voter, the one with the lowest position, as given up (`risk.named_online`, the explain says `online voter given up: node4`). What can be lost: no acknowledged commit that any voter holds. The candidate is the best voter, so any other voter that answers on its timeline holds a prefix of its WAL; the vote reads the positions again and refuses with `BehindPeer` / `HigherTimeline` when the named voter (or any voter) is ahead, so a commit only the named voter holds is never discarded silently. Commits that no voter ever held (acknowledged while `/sync` was asynchronous) were not protected by the quorum and are the same loss as in any failover. The rule elsewhere is unchanged: a named voter that answers and could have been counted normally is refused (`the voters that cannot be counted now are [..], not [..]`), and a voter that is ahead and may not campaign blocks the recovery. What happens to the named voter: it is fenced by the vote like every voter, it is left out of the `ANY 1 (...)` that the new primary installs before `pg_ctl promote` (so it can neither acknowledge nor block the first writes), it cannot win (its own vote still needs `q` other voters) and it follows the new primary like any standby; if its WAL diverged it is rewound, and the executor adds it back to the voters once it streams. `/history` records `quorum recovery: accepted online voter node4 (...)`; `GET /cluster` shows `recovery.named_online: true`. An older-timeline voter that holds a prefix of the candidate's WAL (its position at or before the switchpoint in the candidate's history file) is counted, as in the vote. Checked by the unit, HA-loop and model tests (`stuck_q_*`) and on PG 18.7 with 5 nodes: a switchover, then the new primary killed while `/sync` was `q=4` over 4 voters; the explain served by a timeline-1 node named one online voter, the apply promoted the candidate, 0 of 61 acknowledged ids were missing, and every node then streamed with the primary's rows.
**Requirements and limits.** (1) Every node must run the same pg-ha version: the apply refuses when an answering member reports another version or none (`GET /wal` carries `pg_ha_version`), and a candidate ignores a grant written by another version. A cluster upgraded from 0.1.25 must finish the upgrade first. (2) `GET` / `POST` / `DELETE /recovery` are behind the same Basic Auth / mTLS as the other management endpoints. (3) The DCS must be readable: with 3 nodes, losing the primary and one voter also loses the Raft majority, so no survivor can write the grant; the container runs of the lost-voter case use 5 nodes (3 nodes: a primary loss alone heals by itself). (4) Every voter answers and the vote still fails (for example `q=3` over 3 voters, all alive, no leader): only the dead leader could relax `q`, so `recover` proposes giving up one ONLINE voter, the one with the lowest position (ties: the greater name), and prints `online voter given up: node4`. See "Every voter is online and `q >= |V|`" above. (5) Measured on PG 18.7 and PG 16 with 5 nodes: the candidate answered `/primary` about 5 s after the apply, and the first write acknowledged on the new primary came about 14 s after the apply command started; the cause of the extra seconds was not investigated.
#### Requirement: the same pg-ha version on every node

Enabling `"quorum"` requires the same pg-ha version on every node. Mixed versions are not supported, and there is no rolling switch. Older versions do not know the `kind` field of `/sync` (an absent `kind` means priority), the vote or `GET /wal`; versions before v0.2.0 answer with a numeric `wal_position`, which a v0.2.0 node cannot read, and the other way round. Upgrade all nodes first, check `GET /wal` on each, and only then PATCH `synchronous_mode`.

### Configuration parameters

#### Dynamic configuration (stored in DCS `/config`, changed at runtime through the API)

| Parameter | Type | Default | Description |
|------|------|--------|------|
| `synchronous_mode` | string | `"async"` | Replication mode. Only three lowercase strings are accepted: `"async"` asynchronous (`synchronous_standby_names` is cleared), `"sync"` priority-based synchronous (`FIRST N (...)`), `"quorum"` quorum-based synchronous (`ANY N (...)`). Booleans (`true` / `false`), `null` (an explicit null is not the same as leaving the key unset), `"on"` / `"off"` and any other spelling or case (such as `"Sync"` or `"QUORUM"`) are rejected |
| `synchronous_mode_strict` | bool | `false` | What happens when no sync standby is available: `false` = fall back to asynchronous replication and keep writing; `true` = block all writes |
| `synchronous_node_count` | u32 | `1` | How many synchronous standbys must acknowledge. This is N in `FIRST N` / `ANY N` |
| `maximum_lag_on_syncnode` | u64 (bytes) | unset = off | When a standby lags the primary by more than this many bytes (the `flush_lsn` difference), do not count it as an eligible synchronous standby and do not add it to `/sync`. There is no "disabled" sentinel. `None` (unset, or PATCH to `null`) means off |

**How to choose `maximum_lag_on_syncnode`**: this is the lag threshold for a **synchronous standby**. Lag is computed live from the primary's `pg_stat_replication` (unit: bytes). Pick a value clearly above the normal peak lag. Set too small, and standbys are kicked out of `/sync` often during write spikes, which opens the two-phase transition window. Set too large, and the threshold stops meaning anything. First watch the real lag in normal and peak periods with `SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), flush_lsn) FROM pg_stat_replication;`, then take an order of magnitude above the peak (for example, a 10 MB peak means set 64 MB). If you are not sure, leave it unset (off) and rely only on the "actually streaming" filter.

**Failover / switchover:** when `synchronous_mode` is `"sync"` or `"quorum"`, only a node on the current `/sync` list can become the new primary. Specifying a `candidate` that is not on the list returns 409. When the list is empty (including while `/sync` has temporarily shrunk to empty inside the two-phase transition window), there is no automatic promotion (acknowledged transactions are preserved).

**The three values**:

| Value | Name | `synchronous_standby_names` |
|-------|------|------------------------------|
| `"async"` (default) | asynchronous | empty, no synchronous standby |
| `"sync"` | priority-based synchronous | `FIRST N (...)`, standbys chosen by `sync_priority` / `nosync` |
| `"quorum"` | quorum-based synchronous | `ANY N (...)`, maintained by the quorum executor |

Only the lowercase strings in the table are accepted. Any other value, including the old `true` / `false`, is rejected: `PATCH` / `PUT /config` returns **400** with an error that lists the accepted values, and nothing is written to the DCS.
> ⚠ **Quorum**: how the vote, `GET /wal`, the mark and the gate work, how to enable and disable it, the zombie-primary warning, and the remaining known limitation (a primary lost while `q` is temporarily `|V|`, which leaves the cluster without a primary) are described in "Quorum synchronous replication" above. Check `sync.settled` on the leader's `GET /cluster` before disruptive operations.

**An invalid configuration already stored in the DCS** (for example a leftover `synchronous_mode: true` in a development cluster, or a bad hand edit) is applied by no node and never falls back to `"async"`. A running node keeps its last valid configuration and logs an ERROR naming the key and the accepted values (at most once per 60 seconds for the same content). A node that starts with no valid configuration known leaves synchronous replication alone and does not take part in elections until a valid configuration is written with `PUT /config`. While the stored configuration is invalid, `PATCH` returns **409**. An invalid value in `bootstrap.dcs` makes the node fail at startup.

**Requirements for enabling `"quorum"`**: every node must run the same pg-ha version, no mixed versions; the nodes must reach each other's REST port for `GET /wal` and `POST /vote`; a watchdog is advised (not required). Details are in "Quorum synchronous replication".

**How to choose**:

- Most cases use `synchronous_mode: "sync", strict: false, count: 1` — synchronous protection in normal operation, and the service keeps running in the extreme case
- Financial and order workloads use `strict: true` — stop the service rather than lose data
- A 5-node cluster may use `count: 2` — acknowledge only after the data is stored in 3 copies
- Use `synchronous_mode: "quorum"` when one slow standby must not stall writes, or on 5 or more nodes with `count: 2` or more, so a failover survives a further failed node. Enable it only with the same pg-ha version everywhere, node-to-node access to `GET /wal` and `POST /vote`, and preferably a watchdog (not required)

#### Node tags (configured in `pg-ha.yml`)

| Tag | Type | Default | Description |
|------|------|--------|------|
| `nosync` | bool | `false` | When `true`, this node never becomes a sync standby (suitable for a cross-datacenter disaster-recovery node) |
| `sync_priority` | u32 | `0` | Synchronous-standby priority. A larger value is preferred as the sync standby |

Example:

```yaml
# Node A: preferred sync standby
tags:
  sync_priority: 10

# Node B: same datacenter, second priority
tags:
  sync_priority: 5

# Node C: remote disaster recovery; does not take part in synchronous replication
tags:
  nosync: true
```

### Enabling and verifying

```bash
# 1. Enable synchronous replication
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{
    "synchronous_mode": "sync",
    "synchronous_mode_strict": false,
    "synchronous_node_count": 1
  }'

# 2. After one HA cycle (loop_wait seconds by default), check the primary
docker exec <primary-container> \
  psql -U postgres -Atc "SHOW synchronous_standby_names;"
# Example: FIRST 1 ("node2")

# 3. Confirm the actual replication state
docker exec <primary-container> \
  psql -U postgres -c \
  "SELECT application_name, state, sync_state FROM pg_stat_replication;"
# sync_state = sync / async / potential

# 4. Cross-check with the health endpoints
curl -s -o /dev/null -w "%{http_code}\n" http://localhost:8008/sync   # primary → 503
curl -s -o /dev/null -w "%{http_code}\n" http://localhost:8009/sync   # sync standby → 200
curl -s -o /dev/null -w "%{http_code}\n" http://localhost:8010/async  # async standby → 200

# 5. Disable synchronous replication
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{"synchronous_mode": "async"}'
```

### Bootstrap preset

The `bootstrap.dcs` section of `pg-ha.yml` can preset the synchronous configuration used when the cluster is initialized:

```yaml
bootstrap:
  dcs:
    synchronous_mode: "sync"
    synchronous_mode_strict: false
    synchronous_node_count: 1
```

This configuration is written to the DCS only on the cluster's first bootstrap, by the first node that initializes successfully. After that, every change must go through the `PATCH /config` API. Every node's `pg-ha.yml` should contain the same `bootstrap.dcs` section, because it cannot be known in advance which node will finish initialization first.

### Current scope and limits

- Implemented: turning it on and off dynamically; automatic computation of `synchronous_standby_names` (`"sync"` uses Priority / `FIRST N`, `"quorum"` uses `ANY N`); automatic updates when nodes change; two-phase writes (DCS `/sync` is always a subset of the PostgreSQL list); the `maximum_lag_on_syncnode` lag threshold; the "actually streaming" filter (the member must appear in `pg_stat_replication`); strict mode really blocking writes with an unsatisfiable placeholder list (not `'*'`); publishing DCS `/sync`; the `/sync` and `/async` health checks; enforcing `/sync` membership on failover / switchover; quorum mode with the live-WAL vote at failover and `GET /wal`
- Quorum limitation: after a failover, or when a voter whose member record has expired rejoins, `q` is temporarily `|V|`. If the primary is lost then, the cluster has no primary; when voters are gone for good, `pg-ha-ctl recover` names them and accepts the loss (see "Known limitation" under "Quorum synchronous replication")
- `maximum_lag_on_failover` (implemented): the election reads it. A node that lags, by more than this many bytes, the largest `wal_position` among the eligible candidates of that round does not take part. `null` or omitted means off. In quorum mode the vote checks the same threshold against the live positions

---

## Standby cluster

After the object below is PATCHed into `/config`, the node that holds the leader lock no longer promotes itself to a writable primary. It acts as a standby leader and pulls WAL from the remote PostgreSQL. Local replicas still replicate from that standby leader.

```bash
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{
    "standby_cluster": {
      "host": "10.1.0.10",
      "port": 5432,
      "primary_slot_name": "pgha_dr"
    }
  }'
```

Optional fields: `restore_command`, `create_replica_methods`. The replication user and password come from `postgresql.replication` in this node's YAML and are not written into this dynamic configuration.

`Ha::cascade_promote` can delete `standby_cluster` and promote, but there is no matching REST endpoint or `pg-ha-ctl` subcommand. The health checks include `GET /standby-leader` (200 means this node is the standby leader).

---

## Node maintenance

### Graceful shutdown sequence

```bash
# Method 1: systemd
sudo systemctl stop pg-ha

# Method 2: send the signal directly
kill -SIGTERM $(pidof pg-ha)

# Method 3: Docker
docker stop pg-ha-node1
```

After pg-ha receives the first SIGTERM or SIGINT (`Ha::graceful_shutdown`):

1. The HA loop stops. The REST API keeps serving, but from this moment `/primary` is always 503, and other nodes' proxies no longer route new writes to this node. `/node` and `/cluster` keep reporting the role and the lock as they are. `/liveness` becomes 503 during drain (there is no HA cycle). The proxy's listen task is still accepting. From here on, pg-ha does not start PostgreSQL, and management commands (switchover, restart, and the rest) are all rejected: `Graceful shutdown in progress; command rejected`.
2. If this node is recorded as holding the lock and the leader lease has already expired (for example this node was partitioned), skip drain, CHECKPOINT, and lock deletion. Write `standby.signal` and the marker directly, then `pg_ctl stop -m immediate` (ERROR `Leader lease already expired at shutdown; skipping drain, CHECKPOINT and lock release, fencing PostgreSQL (immediate stop)`).
3. Drain: wait `shutdown.drain_timeout_secs` (default 30 seconds). It only waits. It does not actively close existing TCP connections. While the lock is held, it is renewed once every `loop_wait`, and the last renewal is at the end of drain. If renewal fails, fence immediately (an `immediate` stop), with no CHECKPOINT and no lock deletion. While paused, a failed renewal is only a WARN: there is no fencing, and drain continues.
4. CHECKPOINT (only while the lock is held) and the stop must, together, finish within the lease of the last renewal: `ttl − safety_margin`, default 25 seconds, 10 seconds on the docker development cluster (an INFO log states the remaining seconds). The stop tries `pg_ctl stop -m fast` first and, on failure, tries `-m immediate` once. If time runs out before that finishes, the remaining steps are dropped and it fences for lease expiry (`standby.signal` plus a rewind-check marker, then `-m immediate`). The lock is not deleted; it waits for the TTL to expire.
5. Delete the leader lock only after confirming that PostgreSQL has stopped (one DCS write, waiting at most `retry_timeout` seconds). After a successful delete, other nodes can elect on their own next HA cycle (no later than `loop_wait`). If the delete fails, wait until the lock TTL.
6. When PostgreSQL may still be writable but cannot be stopped, pg-ha **does not exit**. See "Shutdown stuck" below. pg-ha never exits while holding the lock if PostgreSQL may still be writable.

Before the stop, if PostgreSQL is running as a primary (or cannot be observed), pg-ha first writes `standby.signal` and a rewind-check marker (log `Created rewind-check marker: stopped by graceful shutdown`), deletes `primary_conninfo`, and then stops PostgreSQL. On the next start, pg-ha starts it as a standby according to the startup rules. If it was last a primary, it becomes primary again only by winning an election and promoting (timeline +1), or, when someone else holds the lock, it does one rewind check and then follows. A standby whose PostgreSQL does not answer during shutdown is handled the same way: `primary_conninfo` is deleted, the follow path reconfigures the upstream after the next start (one extra restart), and there is one extra rewind check. When a PostgreSQL that is observed to be in recovery cannot be stopped: if this node holds the lock, or there is no `standby.signal` (for example archive or point-in-time recovery via `recovery.signal`, which promotes itself when recovery finishes), it counts as possibly writable and pg-ha does not exit (see "Shutdown stuck"). Each round only tries to stop again. It does not promote, and it does not write a signal for a recovery that has no `standby.signal`. Only when a standby that does not hold the lock and does have `standby.signal` cannot be stopped does pg-ha log ERROR `PostgreSQL (a standby with standby.signal, not the leader lock holder) could not be stopped; exiting, nothing promotes it` and then exit.

**Switch over before stopping the primary.** Stopping the primary directly means the whole drain + CHECKPOINT + stop interval (30 seconds or more by default) has no writable primary: the lock keeps being renewed, other nodes do not take over, and `/primary` is 503 everywhere. Stopping the old primary after a switchover (it is a replica by then) does not have that window of write unavailability. When a switchover is not possible, shorten the primary's `drain_timeout_secs`.

**systemd `TimeoutStopSec`** must be greater than `drain_timeout_secs` plus CHECKPOINT plus the stop plus deleting the lock. On a node that holds the lock, CHECKPOINT plus the stop does not exceed `ttl − safety_margin`. On a node that does not hold the lock, the stop is at most about 2 × 60 seconds (the wait after the postmaster answered: once fast, once immediate; a postmaster that does not answer is given up after 5 seconds each time), and deleting the lock takes at most `retry_timeout`. Under the defaults that is 30 + 25 + 10 = 65 seconds; a node that does not hold the lock is 30 + 120 seconds. The example in the deployment guide uses 180 seconds. After the timeout, systemd sends SIGKILL, pg-ha is killed, and the rules above cannot run. With `KillMode=mixed`, SIGKILL kills every process in the unit cgroup, including the PostgreSQL that pg-ha started (it crashes rather than being left writable). If PostgreSQL is not in pg-ha's cgroup, it keeps accepting writes, and after the lock expires nobody fences it. Docker is the same: `docker stop -t <seconds>` must be longer than the time above. The container's PID 1 is tini and pg-ha is its child; when pg-ha is killed, tini exits and PostgreSQL is killed with the container. When PostgreSQL cannot be stopped, pg-ha never exits, and systemd or Docker will eventually SIGKILL it. When the "shutdown stuck" ERROR appears, follow the steps below before that timeout.

Shutdown logs:

| Log | Meaning |
|------|------|
| INFO `Draining in-flight connections (the leader lock is renewed every loop_wait)` | Drain starts |
| ERROR `Leader lock renewal failed during shutdown drain; fencing PostgreSQL (immediate stop) and not releasing the lock` | Renewal failed during drain. Fence and stop PostgreSQL, and do not delete the lock |
| WARN `Leader lock renewal failed during shutdown drain in pause mode; not fencing (pause mode), continuing the shutdown` | Renewal failed while paused. Do not fence; continue the shutdown |
| INFO `Shutdown drain finished; leader lock renewed. CHECKPOINT and the PostgreSQL stop must finish within <n>s (leader lease), otherwise PostgreSQL is fenced` | Drain has finished. This is the time budget for CHECKPOINT plus the stop |
| WARN `pg_ctl stop -m fast failed during shutdown (...); retrying once with -m immediate` | The fast stop failed. Retry once with an immediate stop |
| ERROR `Leader lease expired before CHECKPOINT and the PostgreSQL stop finished during shutdown; fencing PostgreSQL (immediate stop) and keeping the leader lock` | Finalization exceeded the lease. Fence and stop PostgreSQL, and do not delete the lock |
| INFO `Leader lock released after PostgreSQL stopped` | The lock was deleted after PostgreSQL stopped |
| ERROR `Leader lock kept: the delete failed or was rejected; it expires after its TTL` | PostgreSQL has stopped, but deleting the lock failed. Wait for the TTL to expire |
| ERROR `Graceful shutdown could not stop PostgreSQL; pg-ha keeps running instead of exiting ...` | Shutdown is stuck. See below. Repeated once every `loop_wait` |
| WARN `Graceful shutdown: PostgreSQL is still running without the leader lock; stopping it again (immediate)` | Shutdown is stuck and this node does not hold the lock. This round only stops PostgreSQL once more. It does not stand, does not follow, and does not promote |
| ERROR `PostgreSQL (a standby with standby.signal, not the leader lock holder) could not be stopped; exiting, nothing promotes it` | A standby that does not hold the lock and has `standby.signal` cannot be stopped. pg-ha exits, the standby is left running, and it has to be stopped by hand |
| WARN `Received SIGTERM during graceful shutdown; pg-ha exits only after PostgreSQL has stopped` | Another signal arrived during shutdown. Do not exit. Only make the next round retry the stop immediately |
| INFO `Graceful shutdown complete: <outcome>` | pg-ha exits |

#### Shutdown stuck (PostgreSQL cannot be stopped)

Symptoms:

- One ERROR every `loop_wait`: `Graceful shutdown could not stop PostgreSQL; pg-ha keeps running instead of exiting while PostgreSQL may be writable (while the postmaster answers the stop request it keeps renewing the leader lock, so no other node promotes; if it does not answer, the lock is no longer renewed and expires). Stop PostgreSQL manually as the PostgreSQL OS user: <bin_dir>/pg_ctl stop -D <data_dir> -m immediate; pg-ha then releases the lock and exits`
- The pg-ha process (the container) does not exit. While this node still holds the lock, `/cluster` still shows it as the leader, `/primary` is 503 on every node, the cluster has no writable primary, and it will not change primary.
- Sending SIGTERM or SIGINT again does not make it exit. It only makes the next round retry the stop immediately.

This is intentional. The moment pg-ha exits, the lock expires and another node promotes, while this PostgreSQL may still be writable and nobody is left to fence it. What to do:

```bash
# 1. See why PostgreSQL cannot be stopped
tail -n 100 $PGDATA/pg_log.log
# 2. Stop PostgreSQL by hand as the PostgreSQL OS user (the ERROR gives the full command)
sudo -u postgres /usr/lib/postgresql/18/bin/pg_ctl stop -D $PGDATA -m immediate
#    When pg_ctl itself cannot be used:
sudo -u postgres kill -QUIT $(head -1 $PGDATA/postmaster.pid)
# 3. Within one loop_wait, pg-ha sees that PostgreSQL has stopped, deletes the lock, and exits
#    (log: Leader lock released after PostgreSQL stopped, then Graceful shutdown complete)
```

Do not `kill -9` pg-ha while PostgreSQL is still running.

**When the postmaster is frozen** (SIGSTOP, a hung VM): each stop returns after at most 5 seconds, so the HA loop is not blocked and `/liveness` does not turn 503 because of it. When the postmaster neither exits nor answers within 5 seconds, the log shows WARN `postmaster did not acknowledge the stop request within 5s (frozen?); the stop is not confirmed`, the stop counts as failed, and pg-ha retries every cycle. The stop signal has already been delivered and takes effect as soon as the postmaster runs again. A lock holder (shutdown or switchover stop) **no longer renews the lock**: it expires within `ttl` and another node takes over (during a shutdown the node keeps running and keeps retrying the stop, it does not exit). The deliberate trade-off above applies only to a slow stop by a postmaster that answered and to a `pg_ctl` that failed itself; those still hold the lock and keep renewing it. Cost of the frozen case: with `watchdog.mode: off`, established backend connections of the frozen postmaster can still write until it runs again, and in async mode those acknowledged writes made after the new primary promotes are lost when the old primary rewinds (the same trade-off as a frozen primary without a pending stop that gets taken over); with the watchdog on (`automatic` / `required`), the watchdog is no longer fed and the host is reset when it times out, so all backends die together. Handling: let the postmaster run again (`kill -CONT <postmaster pid>`, or resume the VM), and the queued stop signal takes effect at once; when it cannot be recovered, end the whole PostgreSQL process tree at machine level (the postmaster and its backends, or reboot the host), and pg-ha finishes once it sees PostgreSQL stopped. Ending only the postmaster is not enough: established backend connections can still write until they exit themselves. The old primary then starts as a standby and does a rewind check.

#### Switchover stuck

Symptom: `POST /switchover` returns the error `Switchover initiated, but stopping PostgreSQL failed: ...; pg-ha keeps fencing it and holds the leader lock`. After that, every round logs WARN `PostgreSQL stop is still pending; holding the leader lock and fencing again`. `/cluster` still shows the old primary holding the lock, the candidate does not promote, and `/primary` is 503 everywhere. When the postmaster answered and is only slow, or `pg_ctl` itself failed, each round pg-ha renews the lock and retries `pg_ctl stop -m fast`, so that no other node promotes before this possibly writable PostgreSQL has stopped. When the postmaster does not answer the stop request (it is frozen) this is different: pg-ha stops renewing the lock at once and retries the stop with `immediate` every round, the lock expires within `ttl`, and the candidate (another standby when the candidate is not online) takes over according to `/failover`; the details and the cost are at the end of "Shutdown stuck".

The handling is the same as "Shutdown stuck": look at `$PGDATA/pg_log.log`, and as the PostgreSQL OS user run `pg_ctl stop -D $PGDATA -m immediate` (or `kill -QUIT`). On the next round pg-ha sees that PostgreSQL has stopped and releases the lock, and the candidate takes over according to `/failover`. The old primary then starts as a standby and does a rewind check.

### Planned maintenance sequence

**Maintaining a replica node:**

```bash
# 1. Confirm the node is a replica
curl -s http://node2:8008/node | jq .role
# → "replica"

# 2. Stop the node
sudo systemctl stop pg-ha

# 3. Do the maintenance (OS upgrade, hardware replacement, and so on)

# 4. Start the node
sudo systemctl start pg-ha

# 5. Verify that it rejoined
curl -s http://node2:8008/health
curl -s http://node1:8008/cluster | jq .
```

**Maintaining a primary node:**

```bash
# 1. Switch over to another node first
curl -u admin:secret -X POST http://node1:8008/switchover \
  -H 'Content-Type: application/json' \
  -d '{"leader": "node1", "candidate": "node2"}'

# 2. Wait for the switch to finish
sleep 5
curl -s http://node2:8008/primary  # confirm that node2 is the primary

# 3. Stop node1 (it is a replica now)
sudo systemctl stop pg-ha

# 4. Do the maintenance

# 5. Start node1 (it joins automatically as a replica)
sudo systemctl start pg-ha
```

---

## Adding a node online

On a healthy cluster, a new node first joins the Raft membership as a learner: it receives the log and snapshots, does not vote, and does not change the size of the majority. PostgreSQL in the cluster is not touched: once the node has its Raft membership, it clones the data from the primary itself and follows as a standby. This version adds nodes, promotes learners to voters (including rolling back a promote that did not finish) and removes nodes (see "Removing a node online"); replacing a node in place under the same name and address is not done yet.

**Preconditions.** The cluster is healthy: every voting member is online and has caught up with the log (no more than 100 entries behind), the primary holds the leader lock, the cluster is not paused (`pause`), there is no unused `/recovery` grant, no switchover or failover is pending, and in quorum synchronous mode `sync.settled` is `true`. The membership holds at most 15 members (voters plus learners). When one of these fails, `pg-ha-ctl member add` gets 409 `member_change_refused` with the failing condition in `details.reason`; run it again once the condition clears.

**1. Configure the new node.**

```yaml
name: node4                       # a new name, not the name of an existing member (case-insensitive)
scope: prod-cluster               # same as the cluster
namespace: service               # same as the cluster
raft:
  self_addr: "10.0.1.4:2380"      # a new address, not the address of an existing member
  partner_addrs:                  # list every current Raft node
    - "10.0.1.1:2380"
    - "10.0.1.2:2380"
    - "10.0.1.3:2380"
  data_dir: /var/lib/pg-ha/raft   # must be an empty directory
  tls: { ... }                    # member certificate whose SAN has 10.0.1.4 (or this node's host name)
```

- The Raft directory and PGDATA must both be empty (`not_pristine` refuses a node that has Raft state). The REST credentials and the CA match the cluster.
- `partner_addrs` lists every current Raft node: under mTLS the new node accepts the leader's certificate because of the hosts in this list. Those hosts stay in the mTLS allow list after the node has joined. Addresses are compared as written and DNS names are not resolved: pg-ha cannot tell that an IP address and a host name point at the same machine.
- A learner is also a candidate for the synchronous set: by default it joins the synchronous replication list. For a read replica or a remote disaster-recovery node set `nosync: true` in its `tags`; set `nofailover: true` to keep it from being promoted to primary, and `noloadbalance: true` to keep the proxy from sending it reads. The RO proxy does not drop a new replica for replication lag, so use `noloadbalance` while it catches up, or `/replica?lag=` on an external load balancer.
- The `pg_hba.conf` of the clone source (the primary or a `clonefrom` node) must allow the new node's replication connection, and `max_wal_senders` needs one spare slot.

**2. Start the new node and read its `node_id`.** One of the first startup log lines is `Raft node identity`, with the 16-digit hexadecimal `node_id`. The node finds that the cluster exists and that it is not a member, and enters the "waiting to be added" state; its log shows the full command (see scenario 5a). Its REST port can take up to 30 seconds to start, and `member add` does not need it: the command goes to the REST API of any current member, and the leader contacts the new node's Raft port.

**3. Run on any current member.**

```bash
pg-ha-ctl --endpoint http://node1:8008 member add \
  --name node4 --addr 10.0.1.4:2380 --node-id <node_id>
pg-ha-ctl --endpoint http://node1:8008 member list
```

`--name`, `--addr` and `--node-id` are all required. `--node-id` must equal the value in the new node's log; a wrong value gets 409 `joiner_mismatch` (`details.reason` is `node_id`). On success the command prints `[200]` with a message and every notice (for example `notice: even_voter_count`). The command is idempotent: when the same id at the same address is already a member it returns 200 `already_member` and changes nothing, so when a timeout or a leader change leaves the result unknown, run it again. `member list` reads `membership` from `GET /cluster` and lists name, node_id, address, role, whether the node has caught up and how many log entries it is behind, with `Change: none` on the last line (`Change:` and the JSON of the change while the configuration is joint); when the node reports no membership it prints one line saying so and exits with 1.

In quorum synchronous mode, `member add` can still answer 409 `member_change_refused` (`details.reason` is `sync_not_settled`) once, for up to about one HA cycle, after `GET /cluster` shows `sync.settled: true`: it reads the `quorum_settled` that the primary publishes in its own member record, which is updated one cycle later than `sync.settled` in `/cluster`. Retrying is safe.
After it has joined, the learner's `node_id` is fixed. Replacing this node in place later depends on its id and address staying in the membership.
**4. Promote it to a voting member (optional).** Once the learner has caught up (`Caught up` is `yes` in `member list`; for the PostgreSQL layer look at `replication_lag_bytes` and `state: running` in the new node's own `GET /node` first, the promote does not check that layer), run on any current member:
```bash
pg-ha-ctl --endpoint http://node1:8008 member promote node4
```
The argument is the name or the `node_id` (both are in `member list`; use the `node_id` while the node has no member record and so no name). The preconditions are those of an add (except the member limit), plus one: the learner's Raft log is at most 100 entries behind the leader, otherwise 409 `member_change_refused` with `details.reason` `learner_not_caught_up` and `details.lag_entries` the number of entries (`null` while the leader has no acknowledgement from it yet). On success: 200 `member_promoted`; when the node already votes: 200 `already_voter`, and nothing is written. Three voting members plus one make four: the majority is 3 and the fault tolerance is no better than with three, so the command prints `notice: even_voter_count`. Four is a transitional state (for example while replacing all the hardware).
In Raft a promote is two log entries: first the joint configuration (the old voters and the new node), then the configuration with only the new voters. When the leader changes or the call times out between the two, the cluster stays in the joint configuration: `member promote` gets 503 `membership_joint`, `membership.joint` in `GET /cluster` is `true`, and `membership.change` shows `"op":"promote"` and `"phase":"joint"`. A joint configuration does not end by itself, and it needs a majority of the old voters and a majority of the new voters to commit. There are two ways out: run the same `member promote` again, which skips the health preconditions and completes it; or roll back:
```bash
pg-ha-ctl --endpoint http://node1:8008 member cancel
```
`member cancel` changes the voters back to the old set; the node is a learner again and stays in the membership, so it can be promoted later. Without a joint configuration it gets 404 `member_not_found` (`details.reason` is `no_change`). While the configuration is joint, promoting another node or adding a node gets 409 `change_in_progress`. A new leader can also answer 409 `change_in_progress` once in its first seconds; retry a little later.

## Removing a node online
Remove a node (a learner or a voter) from a healthy cluster: to shrink it, or to replace all the hardware (add a new node, promote it, switch over when needed, then remove the old one). A remove only changes the Raft membership, not PostgreSQL: PostgreSQL on the removed node keeps running, and the operator shuts the node down afterwards.
```bash
pg-ha-ctl --endpoint http://node1:8008 member remove node3
pg-ha-ctl --endpoint http://node1:8008 member remove node3 --wait
pg-ha-ctl --endpoint http://node1:8008 member remove <node_id> --name node3
```
The argument is the name or the `node_id` (both are in `member list`). With a `node_id` that `member list` shows without a name (the node has no member record), add `--name`. The command sends `DELETE /member/{node_id}?name=<name>`, and `name` is required: when the node has a member record, it must equal the name in the record (case-insensitive), otherwise 409 `member_conflict` (`details.reason` is `name`).
**Preconditions.** Those of an add (see the previous section), plus a few; when one fails the answer is 409 `member_change_refused` with the failing condition in `details.reason`:
- `target_holds_leader_lock`: the node holds the leader lock (it is the primary). Switch over to another node first, then remove it. There is no automatic switchover.
- `target_is_sync_leader`: the node is the synchronous-replication leader recorded in `/sync`. Switch over first as well.
- `cascade_source`: another node's `replicatefrom` tag names it. Change those tags first.
- `sync_would_degrade`: in a synchronous mode (`sync` or `quorum`), fewer nodes than `synchronous_node_count` could be synchronous standbys without it (running replicas without `nosync` that are not the primary).
- `would_leave_no_voters`: no voting member would remain (`details.remaining`, `details.required`).
Two differences from an add: removing a learner does not need the voters to be online and caught up (a learner is in no majority); and a voter that is offline itself can be removed when every other voter is online and caught up and at least 2 voters remain afterwards (with only 1 left the answer is `would_leave_no_voters` with `details.required` 2). The removed node's own state and lag are never checked.
**Steps.** Each can be done again; running the same command again continues from where it is:
1. Check the preconditions and write the marker key `membership_change` (`membership.change` in `GET /cluster` shows `"op":"remove"`). From then on the quorum executor sees the node as if it had `nosync` and `nofailover`: it leaves the synchronous voter set V, and only after that is `q` lowered, on the same path as an operator's `nosync` tag. The membership code does not write `/sync`.
2. Wait (at most 30 seconds) until the node is not in the voter list of `/sync` and, in quorum mode, the primary reports `sync.settled`. When the wait runs out the answer is 202 `drain_in_progress` with `change.phase` `draining`; run the command again (without `--wait`, `pg-ha-ctl` prints `NOT FINISHED` and exits with code 3), or pass `--wait` (it repeats the command every 5 seconds for at most 10 minutes; 202, `raft_unavailable`, `no_raft_leader`, `membership_joint`, 409 `sync_not_settled` and connection errors are retried).
3. Check the preconditions again, then write the node's ID into the removed-node record (the tombstone). **From here on the removal only goes forward; it cannot be undone.**
4. The Raft membership change (two log entries for a voter: first the joint configuration, then the new one), then the node's member record and the marker are deleted. On success: 200 `member_removed`, with the number of voters left and the majority in the message, and `notice: even_voter_count` when an even number remains. A repeat answers 200 `already_removed` and writes nothing.
**Cancel.** Before the tombstone is written (`membership.change.phase` is `draining`), `pg-ha-ctl member cancel` (`DELETE /membership/change`) deletes the marker; the node stays a member and its tags are as before: 200 `change_cancelled`. Once the tombstone is written, the membership is joint, or the node is out of the membership, the answer is 409 `change_past_point_of_no_return`, and only running `member remove` again completes it. When the marker key holds a value that cannot be read (written by hand, for example), every membership operation gets 409 `change_in_progress`, and `member cancel` deletes it.
**Removing the Raft leader itself.** This works. The order changes in this case: the membership changes first, the leader steps down once the new membership is committed, and the other voters elect a new leader. The removal is **not finished** at that point: the call answers 202 `removal_finishing` (`membership.change.phase` in `GET /cluster` is `finishing`: out of the membership, waiting for the new leader to finish) with `notice: removal_finishing`. The tombstone and the deletion of the member record and the marker are done by the new leader: by running the same command again against any other node, or automatically at the start of the next membership operation; the removal is finished only when a repeat answers 200 `already_removed`. `pg-ha-ctl member remove --wait` retries until `already_removed` (at most 10 minutes); without `--wait` it prints `NOT FINISHED` and exits with code 3, asking to run it again against another node. A command sent to the removed former leader itself gets 409 `node_removed`. The call may also get no answer (a connection error or a 503): the repeat tells the result. DCS writes pause during the election, so writes see a gap, usually a few seconds (up to about 7 seconds measured in tests under heavy load); the primary keeps retrying its lease renewal within `retry_timeout`, and it fences itself only when it has not renewed within the leader lease, `ttl` − `safety_margin` (10 seconds with the docker development settings, 25 with the defaults). This is the same pause as a Raft leader failure. In production keep the default `ttl`, remove the Raft leader last when you replace several nodes, and do it at low load.
**The removed node.** Its PostgreSQL keeps running (a read-only standby), but it is in no Raft membership any more. A removed voter stops starting elections: when a node finds its own ID in its tombstone cache, or a peer refused it with 409 `node removed:` within the last 6 seconds (twice the longest election timeout of 3 seconds), it turns its election timer off (one WARN in the log), and turns it back on only once neither has been true for 6 seconds. It still answers vote and append requests: until the membership change commits it is still in the membership and the others may need its vote, for example when, with 4 voters, the leader dies after writing the tombstone and before changing the membership, and the 3 left need 3 votes. The Raft RPCs it sends before it turns elections off are answered by every node with 409 (`node removed: ...`), refused before openraft sees them, so it does not raise anybody's term; both sides log at most one WARN per peer per 30 seconds; `raft_removed` in `GET /node` is `true`. A Raft leader that removed itself has applied the membership without itself: it does not campaign and is not replicated to, after a restart too, so it sends no Raft RPC; its `raft_role` is `null` and `raft_removed` is `true` (it is also set when the node's own membership does not list it). A removed learner sends no Raft RPCs (a learner does not campaign, and the leader no longer replicates to it), so nobody refuses it and `raft_removed` stays `false`: it sees no Raft leader and behaves like a learner cut off from the cluster (`get_cluster` reports `no contact with the Raft leader`). In both cases all its DCS writes fail, so it cannot get the leader lock and its PostgreSQL is not promoted. If the removed node is restarted, pg-ha does not start its PostgreSQL again: it cannot read the cluster state, so `GET /node` shows `state: stopped` (tested with a removed learner). Each write of its HA loop only fails after the full `retry_timeout`, so the loop slows down and `/health` may answer 503 `ha_loop_stalled`; this is expected, because a removed node should not take load-balancer traffic. A membership operation sent to it gets 409 `node_removed`; send it to another node. Shut the node down once it is removed. With its old Raft data directory it can never come back (the tombstone); with an emptied Raft data directory it is a new node (a new `node_id`) and can be added again under the same name and address with `member add`. The tombstone keeps at most 1000 IDs and drops the oldest first.
## Replacing nodes online
Replace every node of a cluster with new machines without stopping it: each round adds one new node, promotes it to a voter and removes one old node, until all old nodes are replaced. For a while the cluster has 4 voters (the majority is 3, so fault tolerance is no better than with 3); this is a transit state. The arguments, return codes and what to do after an interruption of each command are in the two sections above, "Adding a node online" and "Removing a node online"; this section gives the order and the check after each step. The example replaces node1 to node3 (`10.0.1.1` to `10.0.1.3`) with node4 to node6 (`10.0.1.4` to `10.0.1.6`). Neither names nor addresses are reused: the ID of a removed node goes into the tombstone, and replacing a node in place under the same name and address is not done yet (see [TODO.md](TODO.md)).
**0. Before you start.**
- The cluster is healthy: every voter in `pg-ha-ctl member list` shows `Caught up` `yes`, the last line is `Change: none`; the primary holds the leader lock; there is no `pause`, no `/recovery` grant and no pending switchover; in quorum mode `sync.settled` in `GET /cluster` is `true`. When one of these fails, `member add` refuses; the reasons are in the table at the end of this section.
- Every node, the new ones included, runs the same pg-ha version. In production use the default `ttl` and work when write load is low: removing the Raft leader pauses DCS writes for the length of one election (see "Removing a node online").
- The new node's PostgreSQL can clone from the primary: `pg_hba.conf` of the primary (or of the `clonefrom` node) allows replication connections from the new node, and `max_wal_senders` has spare slots.
- Make one membership change at a time and wait for each step to finish. Every `member` command can be run again; when you are unsure of the result, run it again.
**1. Issue a certificate for each new node.** Use the CA that signed the existing Raft certificates. The SAN holds only this node's own host (an IP SAN when the configuration uses an IP, a DNS SAN when it uses a host name), no wildcard, and no certificate shared between nodes. The extended key usage has both `serverAuth` and `clientAuth`. Check before you start the node:
```bash
openssl x509 -in node4.crt -noout -ext subjectAltName,extendedKeyUsage
# X509v3 Subject Alternative Name: IP Address:10.0.1.4
# X509v3 Extended Key Usage: TLS Web Server Authentication, TLS Web Client Authentication
```
**2. Write the new node's configuration.** `scope` and `namespace` are the cluster's; `name` and `raft.self_addr` are new; `raft.partner_addrs` lists **every node in the membership right now** (the `Addr` column of `member list`); the Raft directory and PGDATA are empty:
```yaml
name: node4
raft:
  self_addr: "10.0.1.4:2380"
  partner_addrs: ["10.0.1.1:2380", "10.0.1.2:2380", "10.0.1.3:2380"]   # every current node
  data_dir: /var/lib/pg-ha/raft     # empty directory
  tls: { ... }                      # the certificate from step 1
```
In round two, node5 lists node2, node3 and node4 (node1 is gone and is not listed; a new node that has joined is listed), and so on. With mTLS the new node accepts the leader's certificate because of the hosts in `partner_addrs`; when one current node is missing, the join stalls at the handshake.
**3. Start the new node and read its `node_id`.** The log line `Raft node identity` has the 16-digit hexadecimal `node_id`; the node logs "waiting to be added" and keeps running.
**4. Add it.** On any current member:
```bash
pg-ha-ctl --endpoint http://10.0.1.2:8008 member add --name node4 --addr 10.0.1.4:2380 --node-id <node_id>
```
On success node4 is a learner (`Role` is `learner` in `member list`). It then clones the data from the primary and follows as a standby.
**5. Wait until it has caught up and check replication.** Continue only when all three hold: its `Caught up` is `yes` in `member list` (the Raft layer); its own `GET /node` shows `state` `running` and `replication_lag_bytes` close to 0 (the PostgreSQL layer; `member promote` does not check it); `GET /replica` answers 200.
```bash
pg-ha-ctl --endpoint http://10.0.1.2:8008 member list
curl -s http://10.0.1.4:8008/node | jq '{state, role, replication_lag_bytes}'
curl -s -o /dev/null -w '%{http_code}\n' http://10.0.1.4:8008/replica
```
The clone takes a few minutes; until then `state` in `GET /node` is not `running`. Wait. `Caught up` and `Lag` are filled in only by the Raft leader and show `-` on every other member, so send the `member list` of this step (and every other check of `Caught up` in this section) to the Raft leader: its `node_id` is `membership.raft_leader` in `GET /cluster`, and the `Node ID` column of `member list` gives its address. The example assumes that `10.0.1.2` is the Raft leader.
**6. Promote it to a voter.**
```bash
pg-ha-ctl --endpoint http://10.0.1.2:8008 member promote node4
```
The command prints `notice: even_voter_count` (4 voters); that is expected. In quorum mode wait until `sync.settled` is `true` again before you continue.
**7. When the old node holds the PG leader lock, switch over first.** `member remove` refuses the primary (`target_holds_leader_lock`) and the synchronous leader recorded in `/sync` (`target_is_sync_leader`), and never switches over by itself. Hand the primary to the promoted new node, and wait until it is the primary and the old node is a standby again:
```bash
pg-ha-ctl --endpoint http://10.0.1.1:8008 switchover --leader node1 --candidate node4   # the endpoint is the old primary itself
pg-ha-ctl --endpoint http://10.0.1.2:8008 list
```
Send the `switchover` command to the primary itself (the node named by `--leader`); any other node answers 409 `This node is not the leader`. The candidate must be promoted, caught up and without `nofailover`. Continue when `sync.settled` is `true` again.
**8. Remove the old node, the Raft leader last.** In each round first find the Raft leader: `curl -s http://10.0.1.2:8008/cluster | jq -r .membership.raft_leader`, and compare it with the `Node ID` column of `member list`. While other old nodes are left, do not remove the Raft leader; pick an old node that is not the leader. The Raft leader can change at any time, so look again in every round. The last old node is removed as it is, even when it is the Raft leader: DCS writes pause for one election, the primary keeps retrying its renewal within the leader lease, and at low write load nothing is noticed (see "Removing a node online"). Send the command to another member and use `--wait`:
```bash
pg-ha-ctl --endpoint http://10.0.1.2:8008 member remove node1 --wait
pg-ha-ctl --endpoint http://10.0.1.2:8008 member list
```
When the old node is gone from `member list`, the last line is `Change: none` and there are 3 voters again, stop the old node (pg-ha and PostgreSQL). It cannot come back with its old Raft directory. Wait until `sync.settled` is `true` and `GET /replica` answers 200 on all other standbys, then start the next round.
**9. Repeat.** Repeat steps 1 to 8 for each remaining old node; write the new node's `partner_addrs` from the membership of that moment each time.
**10. Finish: update `partner_addrs` on every node and restart node by node.** After the last old node is removed, the new nodes' configurations still list the retired hosts (node4's `partner_addrs` has node1 to node3). The admission list of Raft mTLS is "the hosts in the configuration ∪ the hosts in the live membership", and pg-ha has no CRL support, so the certificates of these retired hosts are still accepted at the TLS layer until they expire. Change `partner_addrs` on every node to the other current nodes (a node never lists itself: pg-ha refuses to start when `partner_addrs` contains its own `self_addr`), then restart node by node:
```yaml
raft:
  partner_addrs: ["10.0.1.5:2380", "10.0.1.6:2380"]   # on node4: the other current nodes, not itself
```
Restart one node at a time, standbys first: wait until its `GET /replica` answers 200, every voter in `member list` shows `Caught up` `yes` and `sync.settled` is `true` before the next. Restart the primary last: switch over to a node that has already been restarted, then restart the former primary. Two voters restarted together lose the majority. Also destroy the private keys and data of the old nodes, block the old hosts from the Raft port with the firewall, and update the old addresses in load balancers, DNS and client connection strings.
**Verify.** `member list` shows only the 3 new nodes, all `voter`, `Caught up` `yes`, `Change: none`; there is exactly one primary and `GET /replica` answers 200 on the others; no write was lost.
### Read replica
To add read capacity, add a read-only node: join it as a learner and do not promote it. A learner does not vote and does not change the majority, so adding or removing it does not affect DCS availability. Set the new node's `tags`:
```yaml
tags:
  nosync: true       # not in the synchronous list: a slow replica cannot hold up commits, and in quorum mode it is not in V
  nofailover: true   # never elected primary
```
Then follow steps 1 to 5 above and skip step 6. A learner is by default still a synchronous candidate and a failover candidate, so set both tags. Add `noloadbalance: true` when you do not want the proxy to send reads to it; the RO proxy does not drop a freshly joined replica for replication lag, so to keep reads away while it catches up set it first, remove it once the replica has caught up and restart, or use `/replica?lag=` on an external load balancer. Check: `Role` is `learner` in `member list`; it is not in `sync.voters` of `GET /cluster`; once its `GET /replica` answers 200, connections to the RO proxy (port 6433 by default) are also sent to it. When it loses contact with the Raft leader it gets no cluster state (`no contact with the Raft leader`) and behaves like any node cut off from the cluster. Remove it with `member remove` when it is no longer needed.
### Remote disaster-recovery node
A backup node in a remote site also joins as a learner, with `nofailover: true` and `nosync: true`. With several nodes in the remote site, add `replicatefrom: <name of a relay node in that site>` so that only one replication stream crosses the wide-area link and the other remote nodes cascade from the relay:
```yaml
tags:
  nosync: true
  nofailover: true
  replicatefrom: node7     # optional: replicate from a relay node in the same site
```
Do not make a remote node a voter. Every DCS write (lock renewal, member records, `/sync`) needs an acknowledgement from a majority: when the voter is in the remote site and the majority needs it, every commit pays a wide-area round trip; when the majority does not need it, it adds nothing to fault tolerance and turns the transit state of an even number of voters into a permanent one. If it is also in the synchronous list, the wide-area latency enters every commit, and a broken link can stall synchronous commits. A learner has none of these costs: replication delay only affects how fresh the learner itself is. A learner is not automatic disaster recovery: when the primary site is lost as a whole, the learners left cannot form a majority, the DCS is not writable, and none of them can become primary by itself.
### Membership error reasons
Every refusal is an error object with `code` and `details` (see "REST error responses"). The table lists each `code` and `details.reason`, and what to do. Unless stated otherwise, run the same command again after the fix.
| `code` / `details.reason` | HTTP | Meaning | What to do |
|---|---|---|---|
| `member_change_refused` / `change_in_progress` | 409 | Another membership change is in progress: a joint configuration, an uncommitted membership, or a `membership_change` marker of another node. Also seen for a few seconds after a new leader takes over | Read the `Change:` line of `member list`. An unfinished promote: run `member promote` again (or `member cancel`); a remove: run `member remove` again; otherwise wait a few seconds and retry |
| `member_change_refused` / `voter_offline` | 409 | A voter has no live member record | Start the offline voter; when it is lost for good, `member remove` it first (see the rule for offline voters in "Removing a node online") |
| `member_change_refused` / `voter_not_caught_up` | 409 | A voter's Raft log is more than 100 entries behind | Wait until it catches up (`Lag` in `member list`); check its network and disk |
| `member_change_refused` / `no_primary` | 409 | There is no running primary holding the lock | Wait for the failover to finish; check `pg-ha-ctl list` for a primary |
| `member_change_refused` / `cluster_paused` | 409 | The cluster is in `pause` | `pg-ha-ctl resume`, or clear `pause` with `PATCH /config` |
| `member_change_refused` / `recovery_grant_active` | 409 | An unexpired `/recovery` grant exists | Finish `pg-ha-ctl recover`, or wait for the grant to expire (its TTL equals the leader-lock TTL) |
| `member_change_refused` / `switchover_pending` | 409 | A switchover or failover is pending | Wait for it to finish or expire; `DELETE /switchover` clears it |
| `member_change_refused` / `sync_not_settled` | 409 | In quorum mode the primary reports that the synchronous set is not ready | Wait until `sync.settled` in `GET /cluster` is `true`, then one more HA cycle (`member remove --wait` retries by itself) |
| `member_change_refused` / `member_limit` | 409 | Add: the membership (voters plus learners) already has 15 members | Remove a node you do not need first |
| `member_change_refused` / `learner_not_caught_up` | 409 | Promote: the learner's log is more than 100 entries behind (`details.lag_entries`, `null` when no acknowledgement has arrived) | Wait until `Caught up` is `yes`, then promote |
| `member_change_refused` / `target_holds_leader_lock` | 409 | Remove: the target holds the PG leader lock | Switch over to another node first (step 7) |
| `member_change_refused` / `target_is_sync_leader` | 409 | Remove: the target is the synchronous leader recorded in `/sync` (seen briefly after a switchover, until the new primary rewrites `/sync`) | Switch over first; after a switchover, wait a few seconds and retry |
| `member_change_refused` / `cascade_source` | 409 | Remove: a node's `replicatefrom` tag names the target | Change the tags of those nodes first |
| `member_change_refused` / `sync_would_degrade` | 409 | Remove: without the target fewer nodes than `synchronous_node_count` can be synchronous standbys | Add a new node first, or lower `synchronous_node_count` |
| `member_change_refused` / `would_leave_no_voters` | 409 | Remove: fewer than 2 voters would be left (`details.remaining`, `details.required`) | Add and promote a new node first |
| `member_conflict` / `node_id_removed` | 409 | Add: this `node_id` was removed and is in the tombstone | Start the new node with an empty Raft directory and add it with the new ID |
| `member_conflict` / `node_id_in_use` | 409 | Add: this `node_id` is already a member (not a repeat of the earlier add, for example the address differs) | Check `--node-id` and `--addr` |
| `member_conflict` / `addr_in_use` | 409 | Add: this address belongs to another member | Use a new address; for a node that lost its Raft directory remove the old ID first (scenario 5a) |
| `member_conflict` / `name_in_use` | 409 | Add: the name is used by the live member record of another node | Use a new name, or wait for the old record to expire |
| `member_conflict` / `name` | 409 | Remove: `name` differs from the name in the member record | Use the name shown in `member list` |
| `joiner_mismatch` / `node_id` | 409 | The node at the address answered, but its `node_id` is not the one in the command | Use the value of `Raft node identity` in the new node's log |
| `joiner_mismatch` / `name` | 409 | The `name` in the new node's configuration differs from the command | Make the command and the configuration agree |
| `joiner_mismatch` / `other_cluster` | 409 | The node at the address belongs to another cluster | Check the address; that node must restart with an empty data directory |
| `joiner_mismatch` / `not_pristine` | 409 | The node at the address already has Raft state | Stop it, empty its Raft directory, restart it and add it with the new ID |
| `joiner_unreachable` | 502 | The node at the address did not answer, or not with a pg-ha identify answer (`details.addr`) | Check that the new node runs, the Raft port and firewall, the certificate SAN and CA; a `partner_addrs` that misses a current node also fails the handshake |
| `member_not_found` / `not_a_member` | 404 | Promote, remove: the node is not in the membership (for remove, not in the tombstone either) | Check the name and the `node_id` |
| `member_not_found` / `no_change` | 404 | `member cancel`: there is no joint configuration to roll back | Nothing to do |
| `membership_joint` | 503 | A promote stopped in the joint configuration (`details.joint_voters`) | Run `member promote` again to finish it, or `member cancel` to roll it back |
| `change_past_point_of_no_return` | 409 | `member cancel`: the removal wrote its tombstone or the membership has changed, so it cannot be rolled back | Run `member remove` again to finish it |
| `node_removed` | 409 | The command went to a node that was removed | Run it on another current member |
| `no_raft_leader` | 503 | No Raft leader within 5 seconds | Check that the majority is online; retry after the election |
| `raft_unavailable` | 503 | The Raft leader cannot be reached or did not finish in time; `details.reason` `write_conflict` means the tombstone write kept conflicting | Run the same command again (safe); when it keeps happening check the majority and the network |
| `dcs_unavailable` | 503 | This DCS has no membership operations | Not expected with the embedded Raft DCS; check the configuration |
| `invalid_request` | 400 | A parameter is missing or malformed | Fix the parameter as the message says |
| `drain_in_progress` (202) | 202 | Remove: the node has not left the synchronous set yet | Run again, or add `--wait` |
| `removal_finishing` (202) | 202 | Removing the Raft leader: out of the membership, waiting for the new leader to finish | Run again against another node until `already_removed`, or add `--wait` |
The internal error `not_raft_leader` of a membership operation is retried by the forwarding node itself and is never returned to the user.
## Failure-recovery SOP
### Scenario 1: Recovery after a single-node crash

```bash
# 1. Check the cluster's current state
curl -s http://<any-alive-node>:8008/cluster | jq .

# 2. Confirm the cluster has finished failover (there is a new primary)
curl -s http://<any-alive-node>:8008/primary

# 3. Start the crashed node
sudo systemctl start pg-ha

# 4. pg-ha handles it automatically:
#    - It does not hold the lock, so it starts PostgreSQL as a standby: it writes
#      standby.signal, and writes pg-ha.rewind_check when pg_controldata shows that
#      it last ran as a primary
#    - After it sees the leader running as a primary (DCS plus a live
#      SELECT pg_is_in_recovery()), it stops PostgreSQL, runs pg_rewind (when there
#      is no divergence it immediately reports no rewind required), and removes the marker
#    - It starts as a standby and begins catching up with streaming replication

# 5. Verify the node state
curl -s http://<recovered-node>:8008/node | jq .
# state: "running", role: "replica"
```

Key log lines, in order:

```text
Starting PostgreSQL as a standby (not holding the leader lock)
Created rewind-check marker: pg_controldata reports 'in production' (last ran as a primary)
Rewind-check marker present and <leader> holds the leader lock — checking with pg_rewind before following
pg_rewind succeeded; removed the rewind-check marker
```

**A standby whose WAL forked off the new timeline** (and a voter named lost by `pg-ha-ctl recover` that returns). A standby can hold WAL that the new primary does not have: it replayed its timeline past the point where the new timeline branched off. PostgreSQL then cannot follow (`new timeline N forked off current database system timeline M before current recovery point`). pg-ha creates the rewind-check marker for it in two places, with the same rule: its own `pg_wal` holds a history file of a newer timeline that lists its replay timeline with switchpoint S, and its replayed position is past S. On a running standby the position is the live `pg_last_wal_replay_lsn()`; before a start it is pg_control's minimum recovery point (the history file usually arrives only after the start, from the new primary, so the running check is the one that fires). A standby at or before S holds a prefix of the new timeline and is left alone. The marker then goes through the path above: pg_rewind runs only when the leader runs as a primary and its lock is confirmed. Log (PG 18.7, the returned lost voter):

```text
Created rewind-check marker: standby forked off the newest timeline: replayed timeline 1 up to 0/7038750 but timeline 2 left timeline 1 at 0/7037260; pg_rewind runs once the leader is a confirmed primary
Rewind-check marker present and node1 holds the leader lock — checking with pg_rewind before following
pg_rewind succeeded; removed the rewind-check marker
```

> ⚠️ **Note**: Between starting the old primary as a standby and pg_rewind finishing, it looks like a healthy replica from the outside (`/replica` returns 200). A read through the read-only port may see data that was written before the old primary lost the lock and that does not exist on the new primary. Read-only workloads that care about consistency should read only the new primary during this window, or should count this node as a replica only after the log shows `pg_rewind succeeded`. This is a known window, recorded in [invariants.md](invariants.md) section 9.

### Scenario 2: Handling timeline divergence

When the old primary recovers, the timelines may have diverged (the old primary accepted new writes before it went down that were not synchronized to the new primary).

```mermaid
flowchart TD
    START[Old primary restarts] --> DETECT[Not holding the lock: start as a standby<br/>with a rewind-check marker]
    DETECT --> READY{Is the leader running as a primary?<br/>DCS plus live confirmation}
    READY -->|no| WAITL[Wait as a read-only standby. Do not run pg_rewind]
    READY -->|yes| REJOIN[rejoin_as_replica stops PostgreSQL]
    REJOIN --> REWIND[pg_rewind --target-pgdata=... --source-server=new_primary]
    REWIND -->|success| STANDBY[Remove the marker, write standby.signal, and start]
    REWIND -->|failure, default| HOLD[Stop, keep the data directory, wait for the operator. See scenario 3]
    REWIND -->|failure, and remove_data_directory_on_rewind_failure is on| BASEBACKUP[Delete the data directory and run pg_basebackup]
    BASEBACKUP --> STANDBY
    STANDBY --> STREAMING[Catch up with streaming replication]
```

**Prerequisites for pg_rewind:**

- PostgreSQL must have `data-checksums` enabled (`--data-checksums` at bootstrap)
- Or `wal_log_hints = on`
- The new primary must be reachable

### Scenario 3: pg_rewind failed, and the node stays stopped waiting for the operator

When pg_rewind fails (for example the WAL it needs has already been recycled on the new primary), or when pg_rewind succeeds but PostgreSQL then fails to start, pg-ha by default **does not** delete the data directory and rebuild. A full copy of a database of several hundred GB is expensive, and whether to accept that cost is the operator's decision. The semantics are in [invariants.md](invariants.md) 1a "pg_rewind failure".

**Symptoms:**

- The log has one ERROR (repeated at most once every 60 seconds after that), for example:

  ```text
  ERROR pg_rewind failed; PostgreSQL is stopped and its data directory is kept (pg-ha did not delete or rebuild it). Cause: pg_rewind: error: could not open file "/var/lib/postgresql/16/data/pg_wal/000000010000000000000003": No such file or directory. Data directory: /var/lib/postgresql/16/data (412.0 GiB). pg-ha will not start, rewind or rebuild this node on its own. Operator action required: call POST /reinitialize on this node to delete the local data and copy it again from the primary with pg_basebackup (a full copy, about 412.0 GiB); or set postgresql.remove_data_directory_on_rewind_failure: true and restart pg-ha to let it rebuild automatically. If the cause was temporary, delete /var/lib/postgresql/16/data/pg-ha.rewind_failed to let pg-ha retry pg_rewind once (no pg-ha restart needed).
  ```

  When PostgreSQL fails to start, the line begins with `Starting PostgreSQL after pg_rewind failed; ...` and the rest is the same. Each cycle's result is `PostgreSQL stopped after a pg_rewind failure; operator action required (see the ERROR log)`. `Cause` is taken from the `error:` / `fatal:` lines of the pg_rewind output (the whole output when there is no such line). Multiple lines are joined with ` | `. The size is the sum of the files under the data directory, and the scan is limited to 2 seconds: on timeout it shows `size unknown`, and when a subdirectory cannot be read it shows `at least <size>`.
- `/node`'s `state` is `stopped`. `/primary` and `/replica` are both 503. This node does not take part in the election.
- Marker files in `state_dir` (default `/var/lib/pg-ha/state`): when pg_rewind fails, both `pg-ha.rewind_failed` and `pg-ha.rewind_check` are present. When pg_rewind succeeds but PostgreSQL then fails to start, only `pg-ha.rewind_failed` is present (`pg-ha.rewind_check` was already removed after the rewind succeeded). Neither case runs pg_basebackup automatically (the log does not contain `Running pg_basebackup`).
- The other nodes keep serving.
- If someone starts PostgreSQL by hand during the hold, pg-ha stops it again.
- A standby that fails to start three times ends up here too (or is recloned when `remove_data_directory_on_rewind_failure` is `true`). pg-ha never repairs a standby with single-user crash recovery or `pg_rewind`: a standby's WAL is a prefix of the primary's, and single-user recovery would add a local end-of-recovery checkpoint on the same timeline that the primary does not have, after which the standby could never replay past that point and `pg_rewind` would see equal timelines and do nothing. The hold file then starts with `Clean shutdown before pg_rewind failed: standby in archive recovery cannot be crash-recovered locally`. Fix the cause of the start failure (see the PostgreSQL log), then delete `pg-ha.rewind_failed` or call `POST /reinitialize`. A former primary (pg_control `in production`, `in crash recovery`, `shutting down`) still gets single-user crash recovery followed by `pg_rewind`, because its checkpoint is on its own timeline.

**Handling 1 (full rebuild):**

```bash
curl -u admin:secret -X POST http://<node>:8008/reinitialize
```

Cost: the local data is deleted and copied in full from the primary (the size is in the ERROR, `Data directory: ... (<size>)`).

**Handling 2 (let pg-ha rebuild automatically from then on):** set this in `pg-ha.yml`:

```yaml
postgresql:
  remove_data_directory_on_rewind_failure: true
```

Then restart pg-ha. Once it is on, a failed pg_rewind makes pg-ha delete the data directory and run pg_basebackup (WARN `pg_rewind failed: <error> — remove_data_directory_on_rewind_failure is enabled, rebuilding with pg_basebackup`; when pg_rewind succeeds but PostgreSQL then fails to start, the line is `PostgreSQL failed to start after pg_rewind: <error> — remove_data_directory_on_rewind_failure is enabled, rebuilding with pg_basebackup`). A node that is already in the hold state, after the option is turned on and pg-ha is restarted, tries pg_rewind once more when the leader is running as a primary, and rebuilds if that fails. The default is `false`, because a full rebuild deletes the local data and takes time proportional to the database size. Doing it automatically can turn a transient failure into a long replication during a busy period. The setting is described in the deployment guide.
pg_rewind and pg_basebackup do not wait for ever. pg-ha adds `connect_timeout=10` and TCP keepalives (`keepalives_idle=30`, `keepalives_interval=10`, `keepalives_count=3`, so a vanished peer ends the connection after about a minute) to the connection string given to them; options already present in that string are kept. pg-ha runs both tools with `--progress`. When a tool prints nothing for `postgresql.tool_stall_timeout` seconds (default 600), pg-ha kills the tool's whole process group (including the WAL-receiving child that `pg_basebackup` forks), waits for it to exit, and handles it as that tool failing (pg_rewind: hold, or rebuild when `remove_data_directory_on_rewind_failure` is on; pg_basebackup: the same as any other clone failure). This is not a total time limit: a large copy that keeps printing progress is never killed. When pg-ha stops or cancels the call, the process group is killed with it, so nothing keeps writing to the data directory. `pg_ctl start` and `initdb` run the same way. If the start of a restarted leader times out, pg-ha releases the leader lock only after it found no postmaster for the data directory: one that is still coming up is fenced, or stopped by signal when it has no `postmaster.pid`; if it cannot be stopped, the lock is kept.

**Handling 3 (a transient cause; retry once):** when the cause is transient (a network interruption, or the primary just switched) and pg_rewind failed before it changed the directory (for example a connection error), delete the hold file:

```bash
sudo -u postgres rm /var/lib/pg-ha/state/pg-ha.rewind_failed
```

pg-ha does not need to be restarted. The log shows `Rewind hold file /var/lib/pg-ha/state/pg-ha.rewind_failed was removed; pg-ha will retry pg_rewind`, and pg-ha starts the node as a standby. If this was a pg_rewind failure: after the leader is ready it retries pg_rewind once, and if that fails again it stops and holds again. If pg_rewind succeeded but PostgreSQL would not start: pg-ha first retries starting it as a standby, and runs pg_rewind against the leader again only after 3 consecutive start failures. If pg_rewind fails during the copy phase, the directory may already be unusable; use handling 1 for that case.

**Cases that do not count as failure** (pg-ha does not enter the hold, and nothing needs to be done):

- The source (the new primary) does not yet answer as a primary: pg-ha does not run pg_rewind. It only logs INFO `Not running pg_rewind: <leader> does not answer as a primary yet (...)` and waits. The live confirmation is done once before the local PostgreSQL is stopped and once after.
- After pg_rewind succeeds, `pg_ctl`'s wait times out, but PostgreSQL is still starting (a large database does not accept connections until replay reaches a consistent point): WARN `PostgreSQL is still starting after pg_rewind (...); not treating this as a failure`. pg-ha waits for it to finish starting.

**Appendix: manual basebackup** (when pg-ha is unavailable):

```bash
sudo systemctl stop pg-ha

# Clear the data directory
sudo rm -rf /var/lib/postgresql/16/data/*

# Manual basebackup
sudo -u pgha pg_basebackup \
  -h <primary_host> -p 5432 -U replicator \
  -D /var/lib/postgresql/16/data \
  -X stream -R -P

# Restart pg-ha
sudo systemctl start pg-ha
```

### State directory (`state_dir`): pg-ha's own files

Files that pg-ha generates and that PostgreSQL does not define live in `state_dir`, not in PGDATA. They neither disturb the database nor get copied by pg_basebackup or pg_rewind, and they do not vanish when PGDATA is deleted. Files that PostgreSQL defines (`standby.signal`, `recovery.signal`, `postgresql.auto.conf`, `pg_hba.conf`, `pg_log.log`, ...) stay in PGDATA with PostgreSQL's ownership and permissions, even when pg-ha writes them.

| File (in `state_dir`) | Meaning |
|---|---|
| `pg-ha.rewind_check` | This node may hold WAL beyond a fork point; verify it with pg_rewind before it follows a leader |
| `pg-ha.rewind_failed` | pg_rewind (or the start after it) failed; the node stays stopped until the operator acts |
| `pg-ha.accept_timeline_loss` | Operator override: take part in the election and accept losing the data on the newer timeline |
| `pg-ha.generation` | The history generation of this node's data, bound to the database's system identifier (`system_identifier`) |

- Path: the `state_dir` setting. When it is not set, pg-ha uses `state` in the parent of `raft.data_dir` (`/var/lib/pg-ha/state` in the documented layout). It must be an absolute path and must not be inside, or contain, PGDATA or the Raft data directory. The check compares path text only and does not resolve symlinks: do not make `state_dir` a symlink into PGDATA or the Raft directory.
- Permissions: owned by the user pg-ha runs as, mode 0700. At startup pg-ha creates and checks the directory; when it is unusable pg-ha refuses to start, and the error names the path and the owner uid. The default path needs the parent of `raft.data_dir` to be writable by the pg-ha user, or the `state` directory to exist already. Containers need their own volume for it (see the Deployment Guide).
- Backup: keep and move it together with PGDATA. When a node moves to another machine, its `state_dir` moves with it.
- Upgrade: older versions kept these four files in PGDATA. At startup, before it reads any state, the new version moves them once: it copies each old file into `state_dir` (fsync, then rename) and then deletes the copy in PGDATA. When both exist, `state_dir` wins, and for `pg-ha.generation` the larger number wins. The log shows `Adopted legacy pg-ha file from the data directory`. When a file cannot be moved (unparseable content, the old copy cannot be deleted), pg-ha refuses to start and names the file. All nodes must run the same version: a new node cloned from an old-version source gets an old `pg-ha.generation` in PGDATA, and the new version merges it by the rules above. Before a downgrade, copy the four files from `state_dir` back into PGDATA.
- Operator rules:
  1. **Before replacing PGDATA by anything other than pg-ha** (a manual `rm -rf`, `pg_basebackup`, a restore from backup), empty the four files in `state_dir`. pg-ha's own rebuild paths clear them automatically.
  2. **Restoring an older backup of the same cluster under a newer `state_dir`** is not detected: the generation file carries the same system identifier as the backup and counts as valid. Delete `<state_dir>/pg-ha.generation` before restoring the backup (the node then reads 0; if the cluster's generation is higher, the node is refused and asks for `POST /reinitialize`, which is expected).
  3. To place the override: `sudo -u <pg-ha user> touch <state_dir>/pg-ha.accept_timeline_loss` (see scenario 4a).

### Scenario 4: Every node crashes at once (whole-cluster recovery)

```bash
# 1. Start every node (the order does not matter: each node's node_id and cluster_id are in the raft_log.wal
#    of its own Raft data directory and do not change on restart, so not every node has to be online;
#    a majority is enough to elect a leader. Each node waits up to 30 s for a Raft leader,
#    so start a majority within that time.
#    The first start of a brand-new cluster is different: it needs every configured node online, see
#    "Node identity and first bootstrap" in the Deployment Guide)
sudo systemctl start pg-ha  # on node1
sleep 5
sudo systemctl start pg-ha  # on node2
sudo systemctl start pg-ha  # on node3

# 2. Wait for the Raft cluster election to finish
sleep 10

# 3. Check the state
curl -s http://node1:8008/cluster | jq .

# 4. Every node starts as a standby (when it does not hold the lock, pg-ha starts
#    PostgreSQL only as a standby), and the election promotes one of them (timeline +1).
#    Only nodes on the latest timeline take part (with or without a rewind-check marker,
#    the same). If none can be elected, see scenario 4a
```

### Scenario 4a: Nobody who holds the latest timeline is left, and the cluster cannot elect a primary

The rule is in [invariants.md](invariants.md) 1a "D6": only a node on the latest timeline may take part. When none of the nodes that hold the latest timeline are present, pg-ha does not automatically elect a node that is behind. Doing that would drop every write from the latest primary term, and it would also reuse a timeline number.

**First decide which case it is.** Look at each node's per-round INFO `Not taking part in the election: <reason>`:

| Reason | Meaning | Handling |
|---|---|---|
| `timeline <n> is not shown to be the latest timeline <L> (begins at ...)` | This node is behind the latest timeline L | Recover the node that holds L (the `primary` in `/timeline`, and the member that published L). After it recovers it is elected, and the other nodes rewind and follow as usual, **with no data loss** |
| `a promote by <R> may have created a newer timeline and is not resolved` | R was lost at the moment it promoted | Recover R. Once R is running pg-ha again (PostgreSQL stopped, or restarted) the situation can be decided, with no manual action |
| `the latest timeline is unknown: ...` | The record is missing or in an old format, and some node did not report; or the nodes disagree (ERROR) | Bring the absent nodes back. On a disagreement, judge from the two histories named in the ERROR |

Force a node to take part only after you have confirmed that the node the table says to recover is **permanently lost**, and you accept losing the data on it.

**Forcing participation** (do this on only one node):

1. Among the nodes that remain, pick the one with the newest data. Compare the contents of the newest `.history` file under each node's `pg_wal`, and `pg_last_wal_replay_lsn()`. When one node's history is a prefix of another's, the latter is newer. When the histories are the same, the larger LSN is newer.
2. On the chosen node, run:

   ```bash
   sudo -u postgres touch /var/lib/pg-ha/state/pg-ha.accept_timeline_loss
   ```

   The log shows WARN `pg-ha.accept_timeline_loss present and no other node may campaign: taking part in the election although ...`, then the node promotes and increments the cluster's history generation by 1 (`generation` in `/timeline`, and `pg-ha.generation` in that node's `state_dir`). After the record is written, pg-ha deletes `pg-ha.accept_timeline_loss`. If some other node can still take part, this file is ignored (WARN `... present but <node> is on the latest timeline; ignoring the override`).
3. **Every other old node** (including nodes recovered later) belongs to the old history generation. pg-ha keeps them stopped. They do not take part, do not follow, and do not rewind, and `POST /restart` is rejected with the ERROR `This node's data belongs to history generation <g>; the cluster is in generation <g+1> ...`. On each of them, run:

   ```bash
   curl -u admin:secret -X POST http://<node>:8008/reinitialize
   ```

   The node deletes its data directory and clones again from the new primary. After the clone, pg-ha writes the generation the new primary published into this node's `state_dir/pg-ha.generation`, and the node then becomes a normal replica.

Why rewind cannot be used: the node that was forced to take part is behind, and PostgreSQL reuses a timeline number that already exists. The two histories can even share the same starting LSN (observed: two TL5 histories both start at `0/402B5F0`). pg_rewind then treats them as one history, and replica data is mixed in silently. The history generation is what keeps them apart.

**Confirm recovery**: exactly one node's `/primary` returns 200, and the other nodes' `/replica` return 200. Every member's `pg-ha.generation` is the same, and it equals `generation` in `/timeline`.

### Scenario 4b: a quorum cluster has no primary and the vote cannot be won (`pg-ha-ctl recover`)

Use this when `synchronous_mode` is `quorum`, `GET /cluster` shows no leader, and the election keeps refusing the vote. The mechanism and limits are in "Quorum synchronous replication", under "Known limitation: the window after a failover or a late rejoin, and recovery". `recover` does not write `/sync` and has no `--force`. Each step first explains read-only, and you confirm afterwards.

**Decide which case you are in** (on any live node, compare `quorum` with `voters` in `/sync`, then check which voters answer):

| What you see | Case | What to do |
|---|---|---|
| A voter is permanently lost (destroyed, disk gone) and `q` cannot be met | A: the lost voter is offline | "Case A" below |
| Every voter answers, `quorum` is at least the number of `voters`, and the old primary will not return | B: all voters online and `q >= \|V\|` | "Case B" below |
| The voters are only temporarily offline and will return | `recover` is not needed | Wait; the cluster elects a primary itself. `recover` without arguments exits 3 |
| `quorum` is at least the number of `voters`, and the primary just lost (not in `voters`) only stalled, lost its network or restarted | `recover` is not needed | Wait one `ttl`: once back it elects itself again (S6 (8)); if it does not come back, treat it as case B |

The commands are the same in both cases. The difference is the node the explanation names: case A names an offline voter, case B names one online voter (the one with the lowest position).

#### Steps (the same for both cases)

1. **Explain, read-only**, on any live node. It sends no `POST /vote` and isolates no node:
   ```bash
   pg-ha-ctl --endpoint http://node1:8008 --username admin --password secret recover
   ```
   Exit code 4 means it needs your confirmation. The output lists the candidate, the named node, what may be lost, and the full command to run. Do not continue on exit code 0 (a leader exists) or 3 (the cluster recovers itself). The old leader lock has to expire first (the TTL, 15 s by default). In the tests the explanation was polled until it stopped being refused (14 s after the kill).
2. **Read the explanation, then apply.** The digest is bound to the named set and the current state. If the state changed (a node returned, `/sync` changed), the apply is refused; explain again:
   ```bash
   pg-ha-ctl --endpoint http://node1:8008 --username admin --password secret recover --lost <named node> --digest <digest>
   ```
   The command waits up to 60 s for the candidate to become primary. The grant is valid for 15 s. To back out, run `pg-ha-ctl recover --cancel`.
3. **Check the result**, at the end of each case.

#### Case A: the lost voter is offline

Setup (PG 18.7, 5 nodes, `/sync` has `q=3`, voters node1 to node5): the 30 rows the writer got an acknowledgement for exist only on node2 (the old primary, killed) and node5 (killed); no other node has them. node5 is lost for good, and node2 returns later. 14 s after the kill (the old lock has expired), explain on node1:

```console
$ pg-ha-ctl recover
Quorum recovery: needs acceptance: promoting node1 gives up the commits that only node5 may hold
  /sync q=3
  voter        timeline            lsn  status
  node1               1      100889184  candidate
  node3               1      100889184  counted
  node4               1      100889184  counted
  node5               -              -  unreachable: no member record with an API address; may not campaign: no member record
  candidate: node1
  lost: node5
  commits only the lost voters hold may be lost: yes
  everything acknowledged before the current timeline began is on the candidate: yes
  newer timeline history abandoned: no
To accept this loss, run:
  pg-ha-ctl --endpoint http://node1:8008 recover --lost node5 --digest b093d82f1aef348ba767f3256a987de5477b85039a287def52f9c3b42cf60b6d
[exit 4]
```

Apply (run on node3 here; any live node works):

```console
$ pg-ha-ctl recover --lost node5 --digest b093d82f1aef348ba767f3256a987de5477b85039a287def52f9c3b42cf60b6d
[200] quorum recovery authorized: node1 may be promoted, accepting the loss of node5; the grant expires in 15 s
node1 is the primary (1 s after the grant)
[exit 0]
```

**What is lost.** The commits that only the named voter holds and that were acknowledged under quorum. In this test node1 lacks those 30 rows (ids 101 to 130), the 20 baseline rows are intact, and there are no extra unacknowledged rows:

```console
$ psql_on node1 "select phase, count(*), min(id), max(id) from b2 group by phase order by 1"
base|20|1|20
post|1|900|900
```

When the explanation says `commits only the lost voters hold may be lost: no` (`risk.possible`), no acknowledged commit is lost (the number of lost voters is at most `|V| - q - 1`). Commits that quorum never protected (acknowledged while `/sync` was asynchronous) can be lost, as in any failover.

**How to check.**

1. Audit trail: `/history` has a `quorum_recovery` entry, and the new primary logs an ERROR `Quorum recovery: took the leader lock under the operator's grant; promoting accepts the loss of node5`:
   ```console
   $ curl -s http://localhost:8008/history | jq -c '.[] | select(.event_type=="quorum_recovery")'
   {"event_type":"quorum_recovery","lsn":"0/6037260","new_leader":"node1","old_leader":"node2","reason":"quorum recovery: accepted loss of node5; timeline loss: no","timeline":2,"timestamp":"2026-11-26T06:20:29Z"}
   ```
2. Compare with your application's own record (or a ledger table) to find the acknowledged rows that are missing. If the lost node's disk survives, you can read its WAL with `pg_waldump` while it is stopped to see what never reached the new primary.
3. The lost nodes (node5 and node2 here) are brought back to the new primary's history with `pg_rewind` when they return, and only the rows they alone held disappear. The log on return:
   ```text
   Created rewind-check marker: standby forked off the newest timeline: replayed timeline 1 up to 0/6038750 but timeline 2 left timeline 1 at 0/6037260; pg_rewind runs once the leader is a confirmed primary
   Running pg_rewind to resync from current primary source=node1
   pg_rewind succeeded; removed the rewind-check marker
   Successfully rejoined cluster as replica
   ```
   About 15 s later, on the new primary every node streams:
   ```console
   $ psql_on node1 "select application_name, state, sync_state from pg_stat_replication order by 1"
   node2|streaming|quorum
   node3|streaming|quorum
   node4|streaming|quorum
   node5|streaming|quorum
   ```
   On node5 and node2 the count of rows with `phase='batch'` is 0 and the total is 21, the same as on node1.
4. `/primary` never returned 200 on two nodes at once during the run (146 samples, 0 occurrences).

#### Case B: all voters online and `q >= |V|`

Setup (PG 18.7, 5 nodes): switch over first, then kill the new primary node1 while `/sync` has four voters and `q=4`. The four voters node2 to node5 are all online and there is no leader:

```console
$ curl -s http://localhost:8011/cluster | jq -c '{leader, sync}'   # last read before node1 was killed
{"leader":null,"sync":{"kind":"quorum","n":null,"quorum":4,"settled":null,"voters":["node2","node3","node4","node5"]}}
```

The vote can never pass: `q` equals the number of voters, and a candidate can collect only the other 3. Only the dead old primary could relax `q`. Explain on node2:

```console
$ pg-ha-ctl recover
Quorum recovery: needs acceptance: every voter answers and the vote can never pass (q >= the voters); promoting node4 gives up no commit a voter holds, the online voter node5 leaves the synchronous set until it follows the new primary
  /sync q=4
  voter        timeline            lsn  status
  node2               1      134446936  counted: on timeline 1 below the candidate's 2, at or before the point where the candidate's history left it; may campaign only by abandoning newer history: timeline 1 is not shown to be the latest timeline 2 (begins at 0/8037F58)
  node3               1      134446936  counted: on timeline 1 below the candidate's 2, at or before the point where the candidate's history left it; may campaign only by abandoning newer history: timeline 1 is not shown to be the latest timeline 2 (begins at 0/8037F58)
  node4               2      134447280  candidate
  node5               1      134446936  counted: on timeline 1 below the candidate's 2, at or before the point where the candidate's history left it; may campaign only by abandoning newer history: timeline 1 is not shown to be the latest timeline 2 (begins at 0/8037F58); named as given up while online (holds nothing the candidate lacks)
  every voter answers and q >= the number of voters: the vote can never pass, only the dead leader could relax q
  online voter given up: node5 (it holds nothing the candidate lacks; the vote refuses if it is ahead; it is left out of the first synchronous set and follows the new primary, a rewind if its WAL diverged)
  candidate: node4
  lost: node5
  commits only the lost voters hold may be lost: no, while it is not ahead (the vote checks again)
  everything acknowledged before the current timeline began is on the candidate: yes
  newer timeline history abandoned: no
To accept this loss, run:
  pg-ha-ctl --endpoint http://node2:8008 recover --lost node5 --digest f7ae65598e9dbd668ddb10706d129366eec5da7604051631a06c95e955e43632
[exit 4]
```

node5 is online but holds nothing the candidate lacks. If it is actually ahead, the vote refuses (`BehindPeer` / `HigherTimeline`), so a commit only node5 holds is never dropped silently. Apply:

```console
$ pg-ha-ctl recover --lost node5 --digest f7ae65598e9dbd668ddb10706d129366eec5da7604051631a06c95e955e43632
[200] quorum recovery authorized: node4 may be promoted, accepting the online voter node5 (every voter answered and q >= |V|; no commit a voter holds is given up, node5 leaves the synchronous set until it follows the new primary); the grant expires in 15 s
node4 is the primary (5 s after the grant)
[exit 0]
```

**What is lost.** No acknowledged commit that any voter holds. In this test 61 ids were acknowledged, 0 are missing on the new primary node4, 0 ids that node5 held are missing on node4, and there are no extra unacknowledged rows. Commits that no voter ever held (acknowledged while `/sync` was asynchronous) were never protected by quorum. The named node5 stays out of the new primary's first synchronous set (it can neither acknowledge writes nor block them), then follows the new primary like any standby.

**How to check.**

1. Audit trail: while the grant is valid, `GET /cluster` shows `recovery.named_online: true`, and `/history` records the promotion:
   ```console
   $ curl -s http://localhost:8011/history | jq -c '.[] | select(.event_type=="quorum_recovery")'
   {"event_type":"quorum_recovery","lsn":"0/80380B0","new_leader":"node4","old_leader":"node1","reason":"quorum recovery: accepted online voter node5 (every voter answered and q >= |V|; no commit a voter holds is given up, node5 leaves the synchronous set until it follows the new primary); timeline loss: no","timeline":3,"timestamp":"2026-11-26T05:54:00Z"}
   ```
   The new primary logs an ERROR `Quorum recovery: took the leader lock under the operator's grant; promoting accepts the online voter node5 ...`.
2. Data: compare with your application's own record. No acknowledged row should be missing.
3. When the old primary node1 returns, pg-ha sees its timeline is behind and brings it back with `pg_rewind`:
   ```text
   Timeline mismatch — cannot restart, need rejoin via pg_rewind local_timeline=1 upstream_timeline=3
   Running pg_rewind source=host=node4 port=5432 dbname=postgres user=postgres
   pg_rewind succeeded; removed the rewind-check marker
   Follower: rejoined as replica via pg_rewind, following (node4)
   ```
   On the new primary every node streams:
   ```console
   $ psql_on node4 "select application_name, state, sync_state from pg_stat_replication order by 1"
   node1|streaming|async
   node2|streaming|async
   node3|streaming|async
   node5|streaming|async
   ```
   When the test read this, every `sync_state` was `async`, and the executor rebuilds `/sync` afterwards. To confirm synchronous replication is back, check `sync` in `GET /cluster` and `pg_stat_replication` again.
4. `/primary` never returned 200 on two nodes at once during the run (140 samples, 0 occurrences).

**When not to use it.** Wait if the explanation exits 3 (the normal vote can already pass). It is refused when a primary exists, in pause mode, or when `/config` is invalid; follow the reason it prints. A voter that is still online and ahead but may not campaign blocks the recovery: get it to campaign or repair it first.

### Testing the watchdog (development environment)

Docker Desktop has no watchdog device. The kernel of colima's Ubuntu VM includes `softdog`, which can be used for a real test. `soft_noboot=1` makes a timeout write only `softdog: Triggered - Reboot ignored` to the kernel log, without rebooting the VM:

```bash
colima ssh -- sudo modprobe softdog soft_noboot=1
# Give the device to only one node (/dev/watchdog can be opened by only one process at a time)
cat > /tmp/wd-dev.yml <<'EOF'
services:
  node1:
    environment:
      PG_HA_WATCHDOG_MODE: required
    devices:
      - /dev/watchdog:/dev/watchdog
EOF
docker compose -f docker-compose.yml -f /tmp/wd-dev.yml up -d
colima ssh -- cat /sys/class/watchdog/watchdog0/state     # active on the primary
colima ssh -- sudo dmesg | grep -c 'softdog: Triggered'   # number of triggers
```

After a normal switchover or failover, the old primary should be `inactive` and should have no new trigger. When the lease is lost and the stop fails, it should stay `active` and trigger once. When you are done: `colima ssh -- sudo rmmod softdog`.

### Scenario 5: DCS (Raft) data corruption
When pg-ha finds a damaged or unreadable Raft data file at startup, it refuses to start and names the file in the log, for example `state_machine.json exists but cannot be read: ...; refusing to start without it` or `raft_log.wal is damaged at byte offset N: ...` (a torn record that a crash left at the end of the WAL is discarded automatically and does not cause this error). Check the disk first (`dmesg`, `df -h`). If the file can be restored from a backup, restore it and restart; otherwise rebuild the Raft data of every node with the steps below. Do not delete the files of only this node to make it start: it would forget the votes it has cast.

```bash
# 1. Stop every node
sudo systemctl stop pg-ha  # every node

# 2. Check the PostgreSQL state — find the newest node
sudo -u pgha /usr/lib/postgresql/16/bin/pg_controldata \
  /var/lib/postgresql/16/data | grep "Latest checkpoint"

# 3. Clear the Raft data (every node's data_dir; the default is /var/lib/pg-ha/raft)
#    The directory holds raft_log.wal, hard_state.json, state_machine.json, and membership.json
#    There is no log_entries.json
sudo rm -rf /var/lib/pg-ha/raft/*

# 4. Start the nodes (the Raft data of every node is gone, which makes this a brand-new cluster: each node generates a
#    new random node_id, and the node with the smallest ID generates a new cluster_id and bootstraps.
#    The first bootstrap needs every node online;
#    if no cluster has formed after 30 seconds the process logs an ERROR and keeps running and keeps polling in the
#    background, so a node that starts later still makes the cluster form and no restart is needed)
#    The start order does not matter. With the Raft data gone, the `/timeline` record is gone too, and the election waits until the nodes have reported their timelines (see scenario 4a, "the latest timeline is unknown")
sudo systemctl start pg-ha
```

### Scenario 5a: the Raft data directory of one node is lost (disk replaced, deleted by mistake)
The node starts with a newly created `raft_log.wal` and gets a new random `node_id`. It asks the other nodes for identify, finds that the cluster exists and that its new ID is not in the membership, and enters the "waiting to be added" state: the process does not exit, it keeps polling, and it does not become a cluster member. The log has one INFO line when the waiting reason changes and then a WARN every 60 seconds (the first one 30 seconds after the start). Both contain the node's name, address and `node_id`:
```
INFO pg_ha_dcs::raft_dcs: Raft first bootstrap: cluster <cluster_id> exists and node <node_id> is not a member; waiting to be added; to add it, a cluster member runs `pg-ha-ctl member add --name <name> --addr <self_addr> --node-id <node_id>`
```
The node uses a new ID. The old ID is still in the membership at the same address as this node, so the `member add` command in the log is first refused with 409 `member_conflict` (`details.reason` is `addr_in_use`): the old ID has to be removed first. In this state:
- The node has no Raft membership: `raft_role` in `/node` is `null` and so is `cluster_id`. It does not hold the leader lock, does not become the primary and does not run `initdb` (without Raft state every DCS write fails, because there is no leader to forward to).
- The other nodes are not affected and keep serving. The RPCs the leader sends to it carry the old ID, and the new node refuses them with 409, so it does not adopt the cluster's `cluster_id`. The refusing node logs at most one ERROR per peer per 30 seconds (`Rejected Raft RPC ... target node id mismatch`), and the sender logs one WARN per refused RPC.
- Do not copy another node's data directory over (a repeated ID is refused). There is no way to "write the old ID back".

What to do:
1. While the remaining nodes still form a majority, the cluster keeps serving; keep this node stopped.
2. Remove the old ID: `pg-ha-ctl member remove <old node_id> --name <name>` (the old ID is in `member list`, at this node's address). The old ID is offline, so the rule for an offline voter in "Removing a node online" applies: every other voter online and caught up, and at least 2 voters left afterwards; when it held the leader lock, wait for the failover first.
3. Run the `member add` from the log (the same name, the same address, the new ID), then `member promote` when needed. This node's PGDATA may be kept or not: pg-ha starts it as a standby and runs pg_rewind when needed, and clones again when PGDATA is gone too. Changing a node's address is not done yet (see [TODO.md](TODO.md)).
### Scenario 6: Raft data-directory write failure (disk full / IO error)

When persisting Raft data fails, that node's Raft stops. It does not keep treating state that was not persisted as committed. The process itself does not exit.

Symptoms:

- The log shows `ERROR Raft storage persistence failed (<object> <action>): <error>`
- Every DCS write on that node fails (the logs show errors for renewal and `touch_member`). `/cluster` shows the old view from the moment Raft stopped
- If that node held the leader lock at the time, after the next renewal fails it first writes `standby.signal` and a rewind-check marker, then stops PostgreSQL. After that, pg-ha starts it only as a read-only standby, and it does not become a writable primary again. The other nodes take over with a normal failover
- After the repair and a pg-ha restart, it follows the new primary after one pg_rewind check
- The remaining majority of the cluster is unaffected

```bash
# 1. Confirm the cause
df -h /var/lib/pg-ha/raft
journalctl -u pg-ha | grep "Raft storage persistence failed"

# 2. Free space, or repair the disk

# 3. Restart pg-ha on that node (Raft does not recover on its own)
sudo systemctl restart pg-ha

# 4. Confirm that it rejoined
curl -s http://localhost:8008/cluster | jq .
```

### Scenario 7: The node is in a recovery that pg-ha did not create

pg-ha promotes only a standby that it configured itself (one that has `standby.signal`). When PostgreSQL is in recovery but has no `standby.signal`, pg-ha does not promote, does not rewind, and does not let the node take part in the election. If the node holds the leader lock, pg-ha releases the lock so other nodes can take over (in pause mode the lock is kept, but `/primary` is still 503). The rule is in [invariants.md](invariants.md) section 1a.

Symptoms:

- The log is `ERROR ... in recovery pg-ha did not create ... Operator action required`, and it notes `recovery.signal present` or `neither standby.signal nor recovery.signal present`
- The node's `state` is `unknown`. `/primary` and `/replica` are both 503. `/health` is still 200

What to do:

```bash
# Case A: recovery.signal is present — someone is doing archive / PITR recovery.
#   After recovery finishes, the operator decides: promote and treat it as a
#   standalone instance, or empty the data directory and let pg-ha clone again.
# Case B: neither file is present — standby.signal was deleted while PostgreSQL was running.
#   Recreate it and hand the node back to pg-ha. Following resumes on the next round.
sudo -u postgres touch /var/lib/postgresql/16/data/standby.signal

# Confirm
curl -s http://localhost:8008/node | jq '{state, role, pg_in_recovery}'
```

### Scenario 8: A standby is reported `replay_stuck`

A standby that has received WAL but whose replay has not moved for the stuck bound (see "Replica check") is taken out of service: `/replica` answers 503 `replay_stuck`, it publishes no WAL position, and it cannot be elected or vote. The cluster is not otherwise affected; the other standbys keep their roles. If the primary fails while a standby is stuck, the stuck one is never promoted. In async mode a healthy standby is promoted. In quorum or sync mode where the stuck node is a voter, no standby is promoted: the vote cannot count the stuck node (log `quorum vote refused: InsufficientVotes`), because commits the old primary acknowledged may sit in the WAL that node received but did not replay. The cluster stays without a primary until the stuck node recovers (restart or reinitialize it) or the old primary returns; if neither happens, follow "Scenario 4b" (`pg-ha-ctl recover`).

Symptoms:

- `/node` shows `"replay_stuck": true`, `"state": "unknown"` and `"wal_position": null`; `pg_ha_replay_stuck` is 1
- The log has `WARN ... replay stuck: received WAL up to X but replay has stayed at Y for at least N s`, followed by the next step
- In `psql` on the node, `pg_last_wal_receive_lsn()` is above `pg_last_wal_replay_lsn()` and the replay position does not move

What to do:

```bash
# See the two positions, and whether replay is paused
psql -c "SELECT pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn(), pg_is_wal_replay_paused()"
# Replay paused for insufficient parameter settings (PostgreSQL 14+, "recovery has paused" in the
# PostgreSQL log): restart this node with the parameters at least as large as the primary's
curl -s -X POST http://localhost:8008/restart
# Any other cause (bad or missing local WAL, corruption): rebuild the standby from the primary
curl -s -X POST http://localhost:8008/reinitialize
# Confirm: replay_stuck is false again and /replica answers 200
curl -s http://localhost:8008/node | jq '{state, replay_stuck, wal_position}'
```

The state clears by itself when the replay position moves again, when PostgreSQL restarts, or when the node leaves recovery.
### Scenario 9: A standby refused to start: insufficient parameter settings
A standby was restarted while the primary still runs a higher `max_connections` (or `max_prepared_transactions`, `max_locks_per_transaction`, `max_wal_senders`, `max_worker_processes`). PostgreSQL refuses to start it:
```
FATAL:  recovery aborted because of insufficient parameter settings
DETAIL:  max_connections = 100 is a lower setting than on the primary server, where its value was 120.
```
Usually pg-ha heals this by itself. It starts the standby with the higher value (WARN `max_connections: configured 100, starting with 120 because the primary ran with 120 ...`), the node replays and streams, `/replica` answers 200, and `/node` shows `parameter_overrides` and `pending_restart: true`. This also covers a requirement that only appears while replaying a `PARAMETER_CHANGE` record in the WAL, after the primary was already lowered: the start fails once, pg-ha reads the required value from the refusal and starts again with it.
If no start can succeed (for example the higher value does not fit in the host's shared memory, or the refusal repeats with the raised value), the node stays stopped, `/replica` answers 503 `insufficient_parameters`, `/node` shows `insufficient_parameters` (`name`, `configured`, `required`) and a `next_step`, and pg-ha logs an ERROR with the same words. Each HA cycle tries again. This is not counted as a start failure: no rejoin, no `pg_rewind`, no reclone and no hold file, because none of them changes the parameter.
What to do:
```bash
# See what the node reports and what pg-ha tried
curl -s http://localhost:8008/node | jq '{state, pending_restart, parameter_overrides, insufficient_parameters, next_step}'
# Raise the parameter on this node to at least the required value (PATCH /config, or postgresql.auto.conf)
# or fix what stops the higher value from starting (shared memory, kernel limits), and pg-ha starts it on its next cycle.
# To lower a parameter on purpose: restart the primary first, wait until the standby has replayed it,
# then restart the standby, and the override ends:
curl -s -X POST http://localhost:8008/restart
curl -s http://localhost:8008/node | jq '{pending_restart, parameter_overrides}'
```
Do not use `POST /reinitialize` for this: a reclone gets the same required value back from the primary's WAL. The core file that a crashed PostgreSQL leaves in the data directory is not removed by pg-ha.

---

## Debugging tips

### The `RUST_LOG` environment variable

```bash
# Change the systemd unit's environment
sudo systemctl edit pg-ha
# [Service]
# Environment=RUST_LOG=pg_ha_core::ha=debug,pg_ha_dcs=debug,pg_ha=info

sudo systemctl restart pg-ha

# Docker: add a line under environment in the compose file, then recreate the container
#   RUST_LOG: "pg_ha_core::ha=debug,pg_ha=info"
docker compose up -d
```

**Useful log-level combinations:**

| Situation | `RUST_LOG` value |
|------|------------|
| Normal operation | `pg_ha=info` |
| Investigating HA decisions | `pg_ha_core::ha=debug,pg_ha=info` |
| Investigating Raft consensus | `pg_ha_dcs=debug,openraft=info,pg_ha=info` |
| Investigating the Raft network | `pg_ha_dcs::network=trace,pg_ha=info` |
| Investigating API requests | `pg_ha_api=debug,pg_ha=info` |
| Investigating the proxy | `pg_ha_proxy=debug,pg_ha=info` |
| Full trace | `trace` (it only opens up the output of third-party crates such as openraft; use the more specific targets above for pg-ha itself; short-term debugging only) |
The program always appends `pg_ha=info` and `openraft::replication=off` after `RUST_LOG`, and a later directive for the same target replaces an earlier one: `RUST_LOG=pg_ha=debug` or `RUST_LOG=off` cannot change the log level of `pg_ha`. More specific targets (`pg_ha_core::ha`, `pg_ha_dcs`, `pg_ha_api`, `pg_ha_proxy` and so on) take precedence, so write those to change a level.

### JSON log mode

JSON logs are recommended in production, so that log platforms such as ELK or Loki can collect them:

```bash
# Enable JSON logs
export PG_HA_LOG_FORMAT=json

# systemd
Environment=PG_HA_LOG_FORMAT=json

# Docker
environment:
  PG_HA_LOG_FORMAT: json
```

Filter JSON logs quickly with jq (`journalctl -o cat` drops the journald line prefix, which jq cannot parse; the log text is in `.fields.message`):

```bash
# Select ERROR
journalctl -u pg-ha -o cat --no-pager | jq 'select(.level == "ERROR")'

# Select HA-module logs
journalctl -u pg-ha -o cat --no-pager | jq 'select(.target | startswith("pg_ha_core::ha"))'

# Select recent failover-related logs
journalctl -u pg-ha -o cat --no-pager | jq 'select((.fields.message // "") | contains("failover") or contains("promote"))'
```

### Common-error table

| Symptom | Possible cause | What to check |
|---------|---------|---------|
| `Raft cluster not ready after 30s` | Port 2380 between the nodes is not open | Check the firewall and DNS resolution |
| `Cannot resolve Raft RPC address` | DNS resolution failed | Confirm the hostname resolves, or switch to an IP |
| `failed to acquire lock, following new leader` | Another node already holds the lock | Normal behavior. Check `/cluster` to confirm |
| `pg_rewind failed; PostgreSQL is stopped ...` | WAL is unavailable, or data checksums are not enabled; the node is stopped and waiting for the operator | See "Scenario 3". Afterward, check `wal_keep_size` and confirm that initdb used `--data-checksums` |
| `DCS error: ...` (for example `Forward to leader failed`), or `PUT /config` returning `DCS write failed: ...` | The Raft cluster has no leader | Check whether the number of Raft nodes is enough for a majority |
| `Raft storage persistence failed` | The Raft data directory's disk is full or has an IO error, and this node's Raft has stopped | See "Scenario 6". Restart pg-ha after repairing the disk |
| `unmanaged recovery` / `operator action required` | PostgreSQL is in recovery but has no `standby.signal` (archive recovery via `recovery.signal`, or `standby.signal` was deleted) | See "Scenario 7" |
| A member's `state` is `unknown`, but the process is running | This round could not observe `pg_is_in_recovery()`, or the node is in a recovery that pg-ha did not create | Look at `pg_in_recovery` from `GET /node` and at the logs. If it continues for many rounds, check whether PostgreSQL is stuck |
| `PostgreSQL failed to start` | Data-directory permissions, or a port conflict | Check the permissions with `chmod 0700 PGDATA`, and the port with `ss -tlnp` |
| The API returns `401 Unauthorized` | The Basic Auth credentials are wrong (`code` is `unauthorized`) | Check the configured username and password |
| The proxy on 6432 cannot be connected to | The primary is unhealthy, or HA is not ready | Check the `/primary` endpoint |
| A proxied connection ends about 60 s after a peer vanished silently; clients are cut off after about 5 s when a backend does not answer | Proxy TCP keepalive (30 s idle, 10 s interval, 3 probes) and a 5 s backend connect timeout, both fixed | See "Connection liveness" in the architecture document |
| `pending_restart = true` | A PostgreSQL parameter that requires a restart was changed | Run `POST /restart` |
| The node restarts over and over, with `Configuration error: ttl (...) must be ...` | The configuration does not satisfy `ttl > loop_wait`, or `ttl >= loop_wait + retry_timeout + watchdog.safety_margin` | See "HA timing-parameter constraints" |
| `PATCH /config` returns 400 `Rejected, configuration not changed` | The resulting `ttl` / `loop_wait` / `retry_timeout` does not satisfy the constraint | See "HA timing-parameter constraints" |
| `DCS write timed out` | A DCS write did not finish within `retry_timeout`: Raft lost the majority, or the network is slow | Check connectivity between the Raft nodes. The lock holder is then demoted |
| `Leader lease expired before the lock renewal completed` | The lock holder could not renew within the lease and has stopped PostgreSQL itself | Expected during a partition. If it appears in a healthy cluster, check PostgreSQL and DCS latency, or increase `ttl` |
| `replication lag` keeps growing | Not enough network bandwidth, or the primary's write load is too heavy | Check the network, and consider increasing `wal_keep_size` |

### The `pg-ha-ctl` CLI

The CLI talks only to REST. The flag is `--endpoint` (default `http://127.0.0.1:8008`), not `--url`.

Management endpoints require Basic Auth when `restapi.username` and `restapi.password` are configured. `--username` overrides the environment variable `PG_HA_USERNAME`, and `--password` overrides `PG_HA_PASSWORD`. If both are empty, no `Authorization` header is sent, which is the same as before on a cluster that has authentication turned off. If only one of the two is set, the process exits with code 2 and sends no request. When both are set, every request carries Basic Auth, including `list`. Put the password in an environment variable so it does not show up in the process list. A non-2xx response (including 401) exits with code 1 and prints the status code plus the response's `message`.

When REST is HTTPS, change `--endpoint` to `https://`. When the server certificate is issued by a private CA, add `--cacert` (it overrides `PG_HA_CACERT`). When `require_client_cert: true`, also add `--cert` and `--key` (they override `PG_HA_CERT` and `PG_HA_KEY`). If only the certificate or only the private key is given, the exit code is 2 and no request is sent. Basic Auth is what answers an HTTP 401. Without those three files, mTLS fails during the handshake and never reaches 401.

`recover` is `GET` / `POST` / `DELETE /recovery`; with no flags it only reads. Exit codes: 0 done or nothing to do, 1 error, 2 usage (`--lost` needs `--digest`, `--cancel` takes neither), 3 the cluster heals by itself, 4 refused or needs acceptance (also an HTTP 409 on apply). See "Quorum synchronous replication" for the procedure and "Scenario 4b" for the step-by-step runbook.
`list` calls `/node` and prints only that one node, not every member from `/cluster`.

```bash
pg-ha-ctl --endpoint http://localhost:8008 list
pg-ha-ctl --endpoint http://localhost:8008 switchover --leader node1 --candidate node2
pg-ha-ctl --endpoint http://localhost:8008 failover --candidate node2
pg-ha-ctl --endpoint http://localhost:8008 restart
pg-ha-ctl --endpoint http://localhost:8008 reinitialize
pg-ha-ctl --endpoint http://localhost:8008 pause
pg-ha-ctl --endpoint http://localhost:8008 resume
pg-ha-ctl --endpoint http://localhost:8008 recover
pg-ha-ctl --endpoint http://localhost:8008 recover --lost node5 --digest <digest>
pg-ha-ctl --endpoint http://localhost:8008 recover --cancel
PG_HA_USERNAME=admin PG_HA_PASSWORD=secret pg-ha-ctl --endpoint http://localhost:8008 restart
PG_HA_USERNAME=admin PG_HA_PASSWORD=secret pg-ha-ctl \
  --endpoint https://127.0.0.1:8008 \
  --cacert docker/tls/ca.crt --cert docker/tls/client.crt --key docker/tls/client.key \
  pause
```

`reinitialize` is `POST /reinitialize`. It refuses to run on the leader. On a replica it runs `pg_ctl stop -m immediate` (only when PostgreSQL is running; a stopped node is not stopped again) and then deletes the data directory (it first clears this node's `pg-ha.rewind_check`, `pg-ha.rewind_failed`, `pg-ha.accept_timeline_loss` and `pg-ha.generation` in `state_dir`); the next HA cycle clones again. The success response is HTTP 202 with `{"message": "Node reinitialized, will clone on next cycle"}` (the clone runs after the reply). This is the standard handling after pg_rewind fails (see "Scenario 3"). When PostgreSQL on the node is running as a primary (and the node does not hold the lock), pg-ha writes `standby.signal` and the marker before it stops PostgreSQL. If the stop fails, it returns the error `Reinitialize: stopping PostgreSQL failed: <error>; data directory not removed (pg-ha keeps fencing it)` and does not delete the data directory.
A replica whose stop fails also gets an error, `Reinitialize: stopping PostgreSQL failed: <error>; data directory not removed`, and keeps its data directory and state files. Every path that deletes PGDATA (reinitialize, rebuild, cleanup of a failed clone, and the healing of an interrupted clone below) has one more check: it refuses while `postmaster.pid` names a live postgres process and then touches nothing (an old `postmaster.pid` whose process is gone does not block).

**An interrupted clone heals itself.** Before pg_basebackup starts, pg-ha writes `pg-ha.clone_in_progress` in `state_dir`, and it removes the file only after the clone, the generation file and the standby configuration are done. If the node is stopped by SIGTERM, killed or loses power during pg_basebackup, the data directory is a half copy (no `global/pg_control`) and the marker stays. On the next HA cycle, when the node runs no PostgreSQL, does not hold the leader lock and is not paused, pg-ha removes that data directory (WARN `Interrupted clone found (...)`) and clones again, without `POST /reinitialize`. When the marker is there but the directory is complete (`pg_control` exists), the directory is removed only if the cluster has a member to clone from; otherwise it is kept (it could be the last copy of the data) with a WARN. A half clone left by an older version (no marker, no `global/pg_control`, a `backup_label`) is handled the same way. pg-ha does **not** touch a directory without marker, without `backup_label` and without `global/pg_control` (origin unknown), or a directory with `pg_control`; use `POST /reinitialize` for those.

`GET /history` reads the DCS `/history` key and returns a JSON array, oldest first. Every node returns the same content, and it is still there after a node restart. Each entry has `timestamp` (Unix seconds), `event_type` (`failover`, `switchover` or `quorum_recovery`; the enum also has `promote`, which is not used currently), `old_leader` (for a switchover, the old primary from the intent; otherwise the previous primary recorded in `/timeline`; null when it is unknown), `new_leader`, `reason`, `timeline`, and `lsn` (the timeline the new primary created and its starting LSN, that is the promote LSN; missing, and null, for an old entry or when it cannot be read). At most 100 entries are kept. Past that, the oldest are dropped.

When it is written: after the new primary acquires the leader lock, the entry is appended on the first Hold cycle after that. If the write fails, it is retried every cycle, and it does not affect primary election or the lease. This is best-effort: if the new primary crashes between acquiring the lock and appending, that entry is lost. Not recorded: the first primary of the cluster's initial bootstrap (a new cluster returns `[]`), and a standby cluster's standby leader. A failed DCS read returns 503. Do not treat it as a complete failover audit log.

---

## Monitoring recommendations

### Key metrics

| Metric | Prometheus name | Description |
|------|----------------|------|
| Node role | `pg_ha_node_role` | Label `role`. The current role is 1 |
| PostgreSQL state | `pg_ha_pg_state` | Label `state` (for example `running`) |
| Replication lag | `pg_ha_replication_lag_bytes` | A lag that is too high means a performance problem |
| DCS reachability | `pg_ha_dcs_last_seen_seconds` | Above the TTL means Raft is unhealthy |
| Timeline | `pg_ha_timeline` | A change means a failover happened |
| Pending restart | `pg_ha_pending_restart` | A manual `POST /restart` is required |
| Pause mode | `pg_ha_is_paused` | Automatic failover is disabled |
| Stuck replay | `pg_ha_replay_stuck` | 1 means this standby cannot replay received WAL; it is excluded from elections and votes |
| Raised parameters | `pg_ha_parameter_overrides` | Above 0 means this standby runs with a higher value than configured; restart it after the primary was restarted with the lower value (see "Restart order for parameters that need a restart") |

Failsafe does not apply under the embedded RaftDcs and has been removed. There is no `pg_ha_failsafe_active` metric.

### Suggested alert thresholds

```yaml
# Example Prometheus alerting rules
groups:
  - name: pg-ha
    rules:
      # Replication-lag alert
      - alert: PgHaReplicationLagHigh
        expr: pg_ha_replication_lag_bytes > 10485760  # 10MB
        for: 2m
        labels:
          severity: warning
        annotations:
          summary: "pg-ha replication lag is over 10MB"

      - alert: PgHaReplicationLagCritical
        expr: pg_ha_replication_lag_bytes > 104857600  # 100MB
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "pg-ha replication lag is over 100MB; data may be lost"

      # DCS unreachable
      - alert: PgHaDcsUnreachable
        expr: pg_ha_dcs_last_seen_seconds > 15
        for: 30s
        labels:
          severity: critical
        annotations:
          summary: "pg-ha has been unable to reach the Raft DCS for more than 15s"

      # Unexpected timeline change (a failover happened)
      - alert: PgHaTimelineChanged
        expr: changes(pg_ha_timeline[5m]) > 0
        labels:
          severity: warning
        annotations:
          summary: "pg-ha timeline changed; a failover may have happened"

      # Node down
      - alert: PgHaNodeDown
        expr: up{job="pg-ha"} == 0
        for: 30s
        labels:
          severity: critical
        annotations:
          summary: "pg-ha node is unreachable"

      # Pending restart not applied
      - alert: PgHaPendingRestart
        expr: pg_ha_pending_restart == 1
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "pg-ha has a configuration change waiting for a restart"
```

### Grafana dashboard suggestions

Core panels:

1. **Cluster topology**: each node's role (Primary/Replica)
2. **Replication-lag timeline**: `pg_ha_replication_lag_bytes`, grouped by node
3. **DCS delay**: `pg_ha_dcs_last_seen_seconds`, grouped by node
4. **Timeline changes**: `pg_ha_timeline`, grouped by node, as a step chart
5. **Node health**: `pg_ha_pg_state`

`GET /history` records failover and switchover (at most 100 entries, best-effort; the newest entry can be lost if the node crashes). It can feed a "switch history" panel, but do not treat it as a complete audit.

### Prometheus scrape configuration

```yaml
scrape_configs:
  - job_name: "pg-ha"
    scrape_interval: 5s
    static_configs:
      - targets:
          - "10.0.1.1:8008"
          - "10.0.1.2:8008"
          - "10.0.1.3:8008"
    metrics_path: /metrics
```

After the REST API has `restapi.tls` enabled, scrapes must use HTTPS and trust the CA that signed the server certificate. mTLS also needs a client certificate:

```yaml
scrape_configs:
  - job_name: "pg-ha"
    scrape_interval: 5s
    scheme: https
    tls_config:
      ca_file: /etc/prometheus/pg-ha-ca.crt
      # Only needed for mTLS (require_client_cert: true):
      cert_file: /etc/prometheus/pg-ha-client.crt
      key_file: /etc/prometheus/pg-ha-client.key
    static_configs:
      - targets:
          - "10.0.1.1:8008"
          - "10.0.1.2:8008"
          - "10.0.1.3:8008"
    metrics_path: /metrics
```
