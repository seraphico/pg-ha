# pg-ha TODO — production-readiness roadmap

[中文](../TODO.md)

Checked against the code in December 2026, tag `v0.2.4`. Finished items are marked done. Open items describe the gap that is actually in the code, not an outdated state.

## Overview

pg-ha is a PostgreSQL HA system written in Rust. It aims at the same job as Patroni (automatic failover, synchronous replication, health checks) without etcd, ZooKeeper, Consul, or HAProxy. It does not copy every Patroni dependency or switch.

**Core architecture**: each node runs one `pg-ha` binary, containing:

- **HA Engine** — periodic decision loop for failover and promotion
- **Raft DCS** — embedded consensus on openraft 0.9, instead of etcd
- **REST API** — axum health checks and management endpoints (default port 8008, plaintext HTTP by default; `restapi.tls` switches it to HTTPS, optionally mTLS)
- **TCP Proxy** — read/write split (RW 6432, RO 6433) with active health checks, fall/rise, and per-backend `maxconn`. Probes use `http://` when REST is plaintext, `https://` when `restapi.tls` is set, and this node's server certificate under mTLS.

**Version**: 0.2.4 (matches git tag `v0.2.4`)  
**Layout**: Cargo workspace, `edition = "2024"`. Core crates: `pg-ha-core` (HA logic), `pg-ha-dcs` (Raft), `pg-ha-proxy` (proxy), `pg-ha-api` (REST), `pg-ha-ctl` (CLI)

**Key capabilities shipped**:

- Automatic failover and manual switchover / failover (with synchronous replication on, the candidate must be in DCS `/sync`)
- Raft RPC TLS (`raft.tls`; the dev `docker-compose.yml` mounts certificates). #94: `raft.tls` (with `ca_cert`) is required and 2380 is always mTLS, accepting only certificates whose SAN matches a cluster member host (config list ∪ live Raft membership); `require_client_cert` was removed from Raft. Without `raft.tls`, `allow_insecure_raft: true` must be set explicitly (development only, WARN at startup). Breaking change, see the release note
- REST API TLS (`restapi.tls`, #56): `cert` + `key` enables HTTPS; adding `ca_cert` + `require_client_cert: true` enables mTLS (fail-closed, rejects missing or foreign-CA certificates). Omitting the block leaves plaintext HTTP. Same rustls server mTLS approach as Raft (Raft adds the member identity check)
- Append-only Raft WAL (`raft_log.wal`, compacted above 4 MiB) plus `hard_state.json` / `state_machine.json` / `membership.json`
- Watchdog (Linux `/dev/watchdog`; pet only a writable primary with a valid lease; timeout = TTL − `safety_margin`; default `mode: off`)
- Graceful shutdown: wait `shutdown.drain_timeout_secs` while renewing the lock, then CHECKPOINT and stop on the leader (`-m fast`, then `-m immediate`), bounded by the leader lease, then release the lock only after PostgreSQL has stopped. If it cannot be stopped, the process does not exit
- Prometheus metrics, text or JSON logs (`log_format` or `PG_HA_LOG_FORMAT`)
- Docker Compose 3-node dev cluster, `make up` / `make test`
- Dynamic synchronous replication (`async` / `sync` / `quorum`), `/sync` and `/async` health checks, cascading replication (`tags.replicatefrom`)
- Standby cluster: dynamic `standby_cluster` follows a remote primary from the HA loop; `Ha::cascade_promote` has no REST or CLI entry

**Interfaces that were not on the running path and now are, or are closed**: `GET /history` is wired (#68): DCS `/history`, appended best-effort on a later Hold cycle after a failover / switchover promote. Raft snapshots are written to disk (#61) as `snapshot.json` and reloaded on restart, see item 14 below. A non-empty `/failover` intent expires with the cluster `ttl` (#60), see item 13 below. Member `conn_url` no longer contains the password (#57), see item 15 below. Failsafe was decided NO-GO and the surface was removed (#59), see item 4 below. On the sync side `maximum_lag_on_syncnode` (#52) is wired; on the election side `maximum_lag_on_failover` (#71) and REST `replication_lag` (#69) are wired.

---

## P0 — blocks production

Items 13 and 14 in the old numbering are closed. Item 15 (password in `conn_url`) is closed. Item 1 (REST API TLS) and item 2 are done; item 2 stays here because a few known limitations of Quorum are still open (see below). Items 13–15 use the numbers at the end so that "TODO #1", which is quoted elsewhere, keeps its meaning.

### 1. REST API TLS — done (#56)

**Implemented**: route A (built-in HTTPS). The REST listener branch in `src/main.rs` mirrors Raft: without `restapi.tls` it keeps plaintext `axum::serve` (existing deployments are unaffected); `cert` + `key` serves server-auth-only HTTPS with `axum_server::bind_rustls` + `RustlsConfig::from_pem_file`; setting `ca_cert` and `require_client_cert: true` uses the shared `build_mtls_server_config` (`WebPkiClientVerifier`, fail-closed). `require_client_cert=true` with a missing or unreadable `ca_cert` aborts startup. `build_mtls_server_config` now serves REST only; Raft uses `build_raft_server_config` in `crates/pg-ha-dcs/src/raft_tls.rs`, which adds the member SAN check on top. The config shape matches the server fields of `raft.tls` (`cert`/`key`/`ca_cert`/`require_client_cert`).

`docker-compose.yml` and `docker/entrypoint.sh` take `PG_HA_RESTAPI_TLS_*`, default off (empty cert = plaintext). See the [Deployment Guide](deployment-guide.md), "REST API TLS / mTLS". In the Docker run, a connection without a certificate under mTLS got TLS alert 116 and a certificate from a foreign CA got alert 48.

**Implemented in**:

- `src/main.rs` — REST and Raft listener branches; REST uses `build_mtls_server_config`, Raft uses `raft_tls.rs`
- `crates/pg-ha-core/src/config.rs` — `RestApiTlsConfig`, `RestApiConfig.tls`, `RaftTlsConfig`
- `crates/pg-ha-api/src/lib.rs` — route assembly only, no transport layer (unchanged)

**Proxy probes (#64, done)**: `/primary` and `/replica` probes of the TCP proxy follow `restapi.tls`. Plaintext `http://` when unset; `https://` plus `ca_cert` when a certificate is configured; this node's REST server certificate when `require_client_cert` is set.

---

### 13. `/failover` had no TTL — fixed (#60)

**Now (closed)**: `RaftDcs::set_failover_value` writes a **non-empty** intent with `ttl: Some(lock_ttl())`, the same leader-lease TTL (default 30s, follows the dynamic `ttl`; no new setting). A dead or missing candidate drops out of the cluster view after about `ttl` seconds (the state machine expires it on the wall clock), and election returns to "who is healthiest" instead of staying leaderless forever. Clearing is unchanged: after a successful lock acquisition an empty string still clears the key (an empty value has no TTL).  
**Where**:

- `crates/pg-ha-dcs/src/raft_dcs.rs` — `set_failover_value` (a non-empty value carries `ttl: Some(lock_ttl())`)
- Unit test `raft_dcs::tests::failover_intent_expires_and_clear_still_works`
- Docker check `tests/e2e/test_failover_ttl.sh`
- Docs: `docs/operations-guide.md` "TTL of the `/failover` key", `docs/invariants.md` S3

---

### 14. Raft snapshot was memory-only — done (#61)

**Implemented**: the Raft snapshot is stored in `snapshot.json` and loaded by `new_persistent` on restart together with `hard_state.json`, `state_machine.json`, `raft_log.wal`, and `membership.json`. `get_current_snapshot` therefore still returns it after a restart: a node that is far behind and needs a snapshot to catch up, after a restart and before the next automatic snapshot, no longer hits snapshot-not-found and no longer stops the leader's Raft.  
**Related files**:

- `crates/pg-ha-dcs/src/store.rs` — `new_persistent`, `build_snapshot`, `get_current_snapshot`

---

### 15. Superuser password in member `conn_url` — done (#57)

**Decision (full fix)**: the member `conn_url` **no longer contains the superuser password**. The `conn_url` that `touch_member` builds has only `host/port/dbname/user`, each field escaped with `libpq_quote`, so the password is not in the Raft log, `raft_log.wal`, `state_machine.json`, or snapshots. The disaster-recovery paths (`pg_rewind`, `pg_basebackup`, the pre-rewind `psql` probe) take the peer password from this node's local `postgresql.superuser.password` and pass it through the child process's `PGPASSWORD` (not written to disk, not in argv, redacted in logs). Every node's superuser password must match. Docker check: grepping the Raft state of all three nodes for `password=secret` was CLEAN; pg_rewind / pg_basebackup / the probe rejoined streaming end to end with the password-free `conn_url`. See invariants.md R3, operations-guide.md, and deployment-guide.md.  
**Related files**:

- `crates/pg-ha-core/src/ha/helpers.rs` — builds `conn_url` (`password=` removed)
- `crates/pg-ha-core/src/postgresql.rs` — `basebackup` / `rewind` / `source_answers_as_primary` inject `PGPASSWORD`

---

### 2. Synchronous-replication failover constraint — done (S5)

**Implemented**: with `synchronous_mode` set to `"sync"` or `"quorum"`, automatic election and a named `candidate` in Failover/Switchover must be in DCS `/sync.sync_standby`. A missing, empty, or `*` list promotes nobody. An ineligible candidate gets 409 with error code `command_rejected`. The only authority is DCS `/sync`. `synchronous_mode_strict` only blocks commits; it does not vote.

**Sync side completed (#52)**: `maximum_lag_on_syncnode` (dynamic config, bytes, `None` = off) is wired: `enforce_synchronous_replication` reads live lag from `pg_stat_replication`, and only a standby that is actually streaming and inside the lag counts and is added to `/sync`. Two-phase writes keep DCS `/sync` a subset of PG `synchronous_standby_names`, with symmetric add/remove order; strict mode uses an unsatisfiable placeholder list to block writes (not `'*'`). See [invariants.md](invariants.md) S5 and "two-phase transition window" in [operations-guide.md](operations-guide.md).

**Still open**:

- ~~Quorum operating documentation~~ ✅ done (#92): `/wal`, the mark and the gate, the zombie-primary warning, how to choose a mode and `synchronous_node_count` are in the [Operations Guide](operations-guide.md#quorum-synchronous-replication).
- ~~Quorum self-healing~~ ✅ done (#101): the node that returns after a double failure heals by itself (the `pg_control_recovery()` timeline lower bound); a refused vote and a not-healthiest cycle refresh the member record; a stuck cluster answers 503 with a reason on `/replica`, and `GET /cluster` has an `election` object; the vote counts a voter that stops within an ancestor timeline's switchpoint (prefix rule); a standby does not restart PostgreSQL to follow an unconfirmed lock after losing the majority.
- ~~Quorum recovery~~ ✅ done (#102): when voters are gone for good, `pg-ha-ctl recover` names them and accepts the loss (a `/recovery` grant, no `/sync` write, no `--force`), with container runs on PG 18 and PG 16. With every voter online but `q >= |V|` and no leader, `recover` offers to give up one online voter (the lowest; no commit a voter holds is lost); pausing the newly elected primary reproduces this state in containers, see the Operations Guide.
- Still open: after a failover, or when a voter whose member record expired rejoins, `q` is temporarily `|V|` (about 15 seconds in the 3-node PG 18 containers) and no node can win a vote. A primary lost in that window leaves the cluster without a primary and needs `pg-ha-ctl recover`.
- Still open: a 3-node cluster that loses the primary and a voter also loses the Raft majority, so no grant can be written.
- Still open: a surviving standby that already replayed WAL of the new timeline and then restarts without a receiver publishes a timeline that is too low; if the nodes that know the new timeline never return, the cluster still has no primary and needs an operator (see the Operations Guide).
- ~~`maximum_lag_on_failover`~~ ✅ done (#71): wired into `is_healthiest_node`. The reference is the largest `wal_position` among candidates (including self) that already passed the eligibility, running, and sync gates; a candidate farther behind than the threshold, including self, does not campaign; an unknown `wal_position` is excluded; `None` (default) turns the check off and is byte-for-byte equivalent to before (same as `maximum_lag_on_syncnode` on the sync side)
- ~~`replication_lag`~~ ✅ done (#69): `timeline`, `wal_position`, and `replication_lag` on `/node` (formerly `/patroni`), `/primary`, `/replica`, and `/metrics` come from the cycle's `wal_status` via `ApiSnapshot` (no extra query). Lag is the leader's last published position minus this node's, in bytes, minimum 0, approximate (it can under-count by about one `loop_wait` of WAL under heavy write, and it measures received WAL, not applied WAL); the primary reports 0; unknown is `null` and the metric line is omitted; `/replica?lag=` fails open when lag is unknown

**Related files**:

- `crates/pg-ha-core/src/ha/election.rs` — `sync_failover_allowed`
- `crates/pg-ha-core/src/ha/commands.rs` — early rejection for switchover/failover
- `crates/pg-ha-core/src/sync.rs` — `SyncManager`
- `crates/pg-ha-core/src/ha/mod.rs` — `enforce_synchronous_replication`
- `docs/invariants.md` — S5 (holds)

---

## P1 — high priority

### 3. Incremental Raft log persistence — done, including failure handling

**Implemented**: when `data_dir` is set, the Raft log is an append-only [`WalWriter`](../../crates/pg-ha-dcs/src/wal.rs) (`raft_log.wal`, bincode records, compacted above 4 MiB). `hard_state.json`, `state_machine.json`, and `membership.json` stay atomic JSON writes. The whole log `BTreeMap` is no longer serialized to `log_entries.json`.

**Failure handling** (invariant P4, holds): when a WAL or JSON write fails, the storage trait method returns `StorageError`, openraft stops that node's Raft core, and unwritten votes, commits, and log entries are no longer treated as durable. Degradation and recovery are in [invariants.md](invariants.md) section 6.

**Optional later**: writes still update memory before disk, because compaction needs the full in-memory log. Strict write-ahead (disk first, memory after success) would need a different compaction input and would not change P4.

**Related files**:

- `crates/pg-ha-dcs/src/store.rs` — persistence helpers and the storage trait methods
- `crates/pg-ha-dcs/src/wal.rs` — `COMPACTION_THRESHOLD`

---

### 4. Failsafe — decided NO-GO, surface removed (#59) ✅

**Decision**: failsafe does **not apply** under pg-ha's embedded RaftDcs, and its misleading surface was deleted.

Patroni's failsafe is for an **external DCS** (etcd/consul): when the DCS is down but PostgreSQL is healthy, the primary confirms topology over REST instead of demoting. pg-ha's Raft DCS is **in-process**, so:

- `RaftDcs::get_cluster` is a local read and never returns `Err`, so the failsafe entry `handle_dcs_error` is unreachable.
- Loss of consensus is handled more conservatively by **lease-expiry fencing** (see the time bound of L5 and the "lease-expiry fencing" subsection in [invariants.md](invariants.md)): the primary fences itself if it cannot renew within `ttl - safety_margin`, without waiting for the DCS.

pg-ha does not support an external DCS. Keeping failsafe would mislead, so the surface is gone.

**Deleted**: `crates/pg-ha-core/src/failsafe.rs` (the whole file and its module declaration), the `Failsafe` field and wiring in the HA, the `Cluster.failsafe` field, `failsafe: None // TODO` and `failsafe_path()` in `raft_dcs.rs`, the `pg_ha_failsafe_active` metric and `AppState.failsafe_active`. `handle_dcs_error` was reduced to "a leader that fails to read the DCS demotes to avoid split brain" (kept only to satisfy the fallible `DcsAdapter::get_cluster` trait contract; unreachable under RaftDcs).

**Backward compatibility**: `GlobalConfig.failsafe_mode` still parses (old configs do not fail) but is a **no-op** (it takes part in no behavior and not in `detect_changes`).

See the P3 decision record in [invariants.md](invariants.md).

---

### 5. Proxy connection pool

**Now**: after health checks (`HEAD /primary` and `HEAD /replica`, fall/rise, sessions are dropped on mark-down or when the backend leaves the member list, default 300 connections per backend), `crates/pg-ha-proxy` is still accept, connect, and copy both ways. There is no PgBouncer-style transaction-level connection reuse.  
**Goal**: connection reuse to cut the number of backend connections. If a PgBouncer already sits in front, this can drop to P2.

**Related files**:

- `crates/pg-ha-proxy/src/proxy.rs`
- `crates/pg-ha-proxy/src/lib.rs`

---

## P2 — medium term

### 6. Tests in CI

**Now**: `.github/workflows/ci.yml` runs the docs consistency check (`scripts/check-docs-parity.sh`), `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test --workspace` on pushes and pull requests to `main`. `.github/workflows/release.yml` only builds on `v*` tags. `make e2e` runs `tests/e2e/` and is not in CI (slow and jittery; it stays a manual pre-release gate).  
**Not done**:

- compose e2e in CI
- a multi-node Raft TLS integration test (the unit tests in `raft_tls.rs` cover the handshake and the member SAN check under `cargo test`, but no multi-process test exists)

---

### 7. Automatic TLS reload

**Now**: certificates are generated by hand and written to the `raft.tls` paths; the process loads them once at startup, with no hot reload.  
**Goal**: watch the files and reload TLS, or document restarting the process after an external rotator (cert-manager / Vault) rotates them.

---

### 8. REST API extras

- Rate limiting
- An audit log of management calls (who, when, which endpoint)
- CORS (if a dashboard is built)
- `pg-ha-ctl` Basic Auth and the REST TLS client are done (#63): `--username` / `--password` (or `PG_HA_USERNAME` / `PG_HA_PASSWORD`) on management calls; `--cacert` / `--cert` / `--key` for HTTPS and mTLS. Giving only one half of a credential pair, or only a certificate or only a key, exits with code 2.

---

### 9. Backup and restore

**Now**: no built-in backup.  
**Goal**: integrate pgBackRest or WAL-G, or add a callback hook around switchover/failover.

---

## P3 — long term

### 10. Standby cluster / multiple regions

**Have**: `StandbyClusterConfig` (`host`, `port`, `primary_slot_name`, `restore_command`, `create_replica_methods`) lives under dynamic `standby_cluster`. The HA loop on the lock holder calls the remote follow; `Ha::cascade_promote` can drop that config from the DCS and promote.  
**Not done**: no REST or `pg-ha-ctl` command triggers `cascade_promote` (the Operations Guide documents this config and this limit). A cross-region runbook for networking, slots, and archive is still missing.

### 11. Web dashboard

A UI for the cluster. Not started.

### 12. Benchmarks

- failover time benchmark
- Proxy throughput / latency
- Raft write throughput (WAL path)

### 13a. Add, remove, replace nodes online and change a node's address — phase 1 done, phase 2 open

**Have** (B1 node identity): node IDs are random and stored in `raft_log.wal`; the first bootstrap is a single `initialize` by the node with the smallest ID after the `GET /raft/identify` exchange, and needs every node online.
**Phase 1 done** (#152 to #156 and the documentation): `member add` (joins as a learner), `member promote` (including the rollback of an unfinished promote), `member remove` (a learner or a voter, into the tombstone), REST `POST /member`, `POST /member/{node_id}/promote`, `DELETE /member/{node_id}`, `DELETE /membership/change`, `pg-ha-ctl member list|add|promote|remove|cancel`, the waiting-to-be-added state, the Operations Guide "Replacing nodes online", and the container test `tests/e2e/test_membership.sh`. A node that lost its data directory comes back by removing the old ID and adding the new one (Operations Guide scenario 5a).
**Phase 2 open**:
- Replacing a node in place under the same name and address in one command (tombstone the old ID, take the old node out, add the new ID; the synchronous voter set and the member record have to be handled when the old node is offline).
- Automatic `promote` checks: the PostgreSQL layer has caught up (`state: running`, a replication-lag threshold); today only the Raft log is checked.
- Changing a node's Raft address (a start is refused when the membership lists another address for this node than `raft.self_addr`; the procedure to change an address comes with the address change).
- A certificate revocation list (CRL): today the certificates of retired hosts stay accepted by the Raft TLS admission until they expire, which is covered by updating `partner_addrs` and restarting.

---

## Known code TODOs

| Place | What | Related item |
|------|------|----------|
| ~~`crates/pg-ha-dcs/src/raft_dcs.rs` (`get_cluster`)~~ | ~~`TODO: read /failsafe key`~~ → removed (#4, #59 NO-GO) | #4 ✅ |
| ~~`crates/pg-ha-dcs/src/raft_dcs.rs` (`set_failover_value`)~~ | ~~`ttl: None`~~ → a non-empty intent carries the cluster `ttl` (#13, #60) | #13 ✅ |
| ~~`crates/pg-ha-dcs/src/store.rs` (`build_snapshot` / `new_persistent`)~~ | ~~snapshot only in memory, not loaded on restart~~ → persisted to `snapshot.json` and reloaded (#14, #61) | #14 ✅ |
| ~~`crates/pg-ha-core/src/ha/helpers.rs` (builds `conn_url`)~~ | ~~`password=` went into the Raft log~~ → removed (#15, #57) | #15 ✅ |
| ~~`crates/pg-ha-core/src/ha/election.rs`~~ | ~~`maximum_lag_on_failover` did not filter candidates~~ → wired into `is_healthiest_node` (#71) | #2 ✅ |
| ~~REST `/node` (formerly `/patroni`) `replication_lag`~~ | ~~field was always 0, never computed~~ → filled by the HA cycle (#69) | #2 ✅ |

---

## Where to start in the code

1. **Name the TODO number** (for example "implement TODO #1 REST API TLS")
2. **Key entry points**:
   - Entry: `src/main.rs`
   - HA loop: `crates/pg-ha-core/src/ha/mod.rs`
   - Config definitions: `crates/pg-ha-core/src/config.rs`
   - Raft DCS: `crates/pg-ha-dcs/src/raft_dcs.rs`
   - Raft storage: `crates/pg-ha-dcs/src/store.rs`, `crates/pg-ha-dcs/src/wal.rs`
3. **Build and test**:
   - `cargo build` / `make build` — Linux release binaries for the container (on a Mac via `cargo-zigbuild`, `cross`, or `docker-compose.build.yml`)
   - `make test` — `cargo test --workspace`
   - `make up` — builds and starts the 3-node Docker cluster (default PostgreSQL 18; `PG_VERSION` selects the official `postgres` image)
   - `make e2e` — end-to-end scripts (not in CI)
4. **Toolchain**:
   - Rust **1.99.1** (`rust-toolchain.toml`, build image `rust:1.99.1-bookworm`, CI `dtolnay/rust-toolchain@1.99.1`). `edition = "2024"`, stable if-let chains are used. Do not float on `stable`
   - openraft 0.9
   - Logs use `tracing`; errors use `thiserror` / `anyhow`
