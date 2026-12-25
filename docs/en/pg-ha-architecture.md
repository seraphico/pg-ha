# pg-ha System Architecture

[中文](../pg-ha-architecture.md)

## Overall Architecture

```mermaid
graph TB
    subgraph Agent["pg-ha Agent Process"]
        HA[HA Engine - decision loop]
        RAFT[Raft DCS - embedded consensus]
        API[REST API :8008]
        PROXY[TCP Proxy RW:6432 RO:6433]
    end

    PG[(PostgreSQL :5432)]
    CLIENT[Client Connections]

    HA -->|pg_ctl| PG
    HA -->|read/write lock| RAFT
    HA -->|update backends| PROXY
    API -->|commands| HA
    PROXY -->|TCP pipe| PG
    CLIENT --> PROXY
    CLIENT --> API
```

## HA Decision Loop (run_cycle)

```mermaid
flowchart TD
    START[run_cycle] --> CMD[process management commands]
    CMD --> DCS{load cluster state from DCS}
    DCS -->|failure| ERR[handle_dcs_error]
    DCS -->|success| DYNCONF[detect dynamic configuration changes]
    DYNCONF --> DATADIR{data directory empty?}
    DATADIR -->|yes| BOOTSTRAP[Bootstrap initdb/clone]
    DATADIR -->|no| PGRUN{PG running?}
    PGRUN -->|no| PGSTART[rewind hold file present: do not start<br/>otherwise write standby.signal and the marker from pg_controldata<br/>start as standby. Do not start if the write fails<br/>start as primary only while holding the lock]
    PGRUN -->|yes| OBSERVE[observe pg_is_in_recovery<br/>and derive identity]
    OBSERVE --> LOCKED{cluster has a leader?}
    LOCKED -->|unlocked| ELECTION[election flow]
    LOCKED -->|locked| OWNER{do I hold the lock?}
    OWNER -->|yes| RENEW[renew enforce_primary]
    OWNER -->|no| FOLLOW[follow_upstream]
```

Every branch after that decides by identity (Primary / ManagedStandby / UnmanagedRecovery / Unknown), and does not use the role recorded in memory. The full decision table is in [invariants.md](invariants.md) section 1a.

**Time bounds**:
- The main loop starts one round every `loop_wait` seconds; after a round times out the next round starts immediately, and missed ticks are not fired in a burst (`MissedTickBehavior::Delay`).
- Each DCS write waits at most `retry_timeout` seconds, and a timeout is treated as a write failure (in openraft 0.9 a Raft leader does not step down after losing the majority, so without an upper bound lock renewal would hang until the network recovers).
- The lock holder maintains a leader lease: before each lock acquisition / renewal it records an anchor (monotonic clock and wall clock); after success the deadline = anchor + the TTL written into the lock − `watchdog.safety_margin`. Each cycle races this deadline (`Ha::run_cycle_bounded`): if the deadline arrives first, abandon this round, write `standby.signal` and the rewind-check marker first, then `pg_ctl stop -m immediate`. The lease is also checked before `pg_ctl promote` and before remaining primary. There is no fencing under pause.
- The parameter constraint `ttl >= loop_wait + retry_timeout + safety_margin` guarantees a healthy primary can finish one cycle and one lock renewal within the lease. The full rules are in [invariants.md](invariants.md) L5 and 1a "leader lease".

## Election Flow (process_unhealthy_cluster)

```mermaid
flowchart TD
    START[cluster unlocked] --> PAUSE{pause mode?}
    PAUSE -->|yes| NOOP[no action]
    PAUSE -->|no| IDENT{identity?}
    IDENT -->|UnmanagedRecovery| ASIDE[sit out, hand off to operations]
    IDENT -->|Unknown| SKIP[sit out this round]
    IDENT -->|demotion stop failed, unconfirmed| FENCE[stop the database first, sit out]
    IDENT -->|Primary / ManagedStandby| GEN{data belongs to an old history generation?}
    GEN -->|yes| HOLDGEN[stop the database, sit out, do not follow<br/>wait for operations to reinitialize]
    GEN -->|no| MARK{on the latest timeline?<br/>D6, the same with or without the marker}
    MARK -->|no| ASIDE2[sit out. If running as primary, stop first<br/>follow after a leader appears]
    MARK -->|yes| STALE{observed as primary and not the healthiest?}
    STALE -->|yes| STOPSTALE[stop the database, next start as standby]
    STALE -->|no| FAILOVER{failover key names a candidate?}
    FAILOVER -->|yes, I am the candidate| ACQUIRE[try to acquire the leader lock]
    FAILOVER -->|yes, I am not| DEFER[yield to the candidate<br/>if the candidate cannot run, treat as no candidate]
    FAILOVER -->|no| HEALTH{is_healthiest_node?<br/>compare LSN only, candidates are all on the latest timeline<br/>exclude peers that cannot run<br/>also exclude the old primary named by switchover to step down}
    HEALTH -->|yes| ACQUIRE
    HEALTH -->|no| WAIT[wait for the election result]
    ACQUIRE -->|success| PROMOTE[ManagedStandby: self-check that the latest local history is the latest timeline<br/>CAS-write /timeline pending before promote<br/>pg_ctl promote<br/>after re-observation confirms, write the actual identity]
    ACQUIRE -->|failure| WAIT
```

Eligibility to run, the format and write timing of `/timeline`, history generations, and operations-forced candidacy are in [invariants.md](invariants.md) section 1a "D6".

## Failover + Rejoin Full Flow

```mermaid
sequenceDiagram
    participant P as Primary, node1
    participant R1 as Replica, node2
    participant R2 as Replica, node3
    participant DCS as Raft DCS

    Note over P: Primary is down
    P->>P: process terminated

    Note over DCS: Leader lock TTL expires. Default 30s. Docker dev cluster is 15s
    R1->>DCS: get_cluster, unlocked
    R1->>R1: is_healthiest_node = true
    R1->>DCS: attempt_to_acquire_leader
    DCS-->>R1: OK, acquired
    R1->>DCS: write /timeline pending. CAS before promote. Do not promote if the write fails
    R1->>R1: pg_ctl promote
    R1->>R1: re-observe pg_is_in_recovery = f
    R1->>DCS: /timeline = actual identity, timeline and begin. CAS, clear pending
    Note over R1: becomes the new Primary

    R2->>DCS: get_cluster, leader=node2
    R2->>R2: follow_upstream node2
    R2->>R2: detect primary_conninfo change
    R2->>R2: reconfigure, restart PG to point at node2

    Note over P: old Primary restarts
    P->>DCS: get_cluster, leader=node2
    P->>P: not holding the lock, write standby.signal<br/>pg_controldata = in production, write the rewind-check marker
    P->>P: pg_ctl start, standby mode
    P->>DCS: node2 holds the lock and is running/primary
    P->>R1: SELECT pg_is_in_recovery = f, confirm live
    P->>P: pg_ctl stop
    P->>R1: SELECT pg_is_in_recovery = f, confirm again after stop
    P->>P: pg_rewind from node2
    alt pg_rewind succeeds
        P->>P: delete the marker, write standby.signal + primary_conninfo
        P->>P: pg_ctl start, standby mode
        Note over P: automatic streaming catches up
    else pg_rewind fails
        P->>P: stop the database, keep the data directory, write pg-ha.rewind_failed in state_dir
        Note over P: wait for operations: POST /reinitialize or enable<br/>remove_data_directory_on_rewind_failure
    end
```

## Dynamic Configuration Flow

```mermaid
flowchart LR
    subgraph REST_API["REST API"]
        GET[GET /config]
        PUT[PUT /config full replacement]
        PATCH[PATCH /config partial update]
    end

    subgraph DCS_STORE["DCS Raft"]
        CONFIG["/config key JSON"]
    end

    subgraph HA_LOOP["HA Loop each cycle"]
        DETECT[detect configuration changes]
        HA_APPLY[apply HA parameters immediately]
        PG_RELOAD[PG reload parameters]
        PG_RESTART[PG restart pending]
    end

    PUT --> CONFIG
    PATCH --> CONFIG
    GET --> CONFIG
    CONFIG --> DETECT
    DETECT --> HA_APPLY
    DETECT --> PG_RELOAD
    DETECT --> PG_RESTART
```

## TCP Proxy Health Checks

```mermaid
flowchart TD
    subgraph HealthChecker["Health Checker every 3s"]
        HC[HTTP HEAD request]
        RW_CHECK[HEAD /primary]
        RO_CHECK[HEAD /replica]
        FALL[3 consecutive failures = DOWN]
        RISE[2 consecutive successes = UP]
    end

    subgraph Routing["Connection Routing"]
        RW_PORT[RW :6432]
        RO_PORT[RO :6433]
        PRIMARY[(Primary PG)]
        REPLICA1[(Replica 1)]
        REPLICA2[(Replica 2)]
    end

    HC --> RW_CHECK
    HC --> RO_CHECK
    RW_CHECK --> FALL
    RW_CHECK --> RISE
    RO_CHECK --> FALL
    RO_CHECK --> RISE

    RW_PORT -->|primary| PRIMARY
    RO_PORT -->|round-robin| REPLICA1
    RO_PORT -->|round-robin| REPLICA2
    RO_PORT -.->|fallback| PRIMARY

    FALL -->|on-marked-down| SHUTDOWN[disconnect active connections]
```

### Connection liveness

The proxy enables TCP keepalive on both the accepted client connection and the connection to the backend: probing starts after 30 s idle, repeats every 10 s, and the connection is dropped after 3 unanswered probes. A silently vanished peer (power loss, network partition, frozen container) is therefore noticed about 60 s after the last traffic; the session ends and both connections are closed, so the backend session on PostgreSQL goes away too. A normal close (EOF) on one side is passed on to the other side after the remaining data. The TCP handshake with a backend is given at most 5 s; a timeout is handled like any connect failure: that client connection is closed and a debug line is logged. The values are constants, not configuration keys. Interval and probe count apply on Linux, macOS, FreeBSD, NetBSD, DragonFly, illumos and Windows; other platforms set only the idle time and use kernel defaults for the rest. If the kernel rejects the full set, only the idle time is kept, the connection is not affected, and one debug line is logged.

## Raft Consensus Layer

```mermaid
flowchart LR
    subgraph Node1["Node 1"]
        R1[Raft Node]
        SM1[KV StateMachine]
        DISK1[raft_log.wal hard_state.json state_machine.json membership.json snapshot.json]
    end
    subgraph Node2["Node 2"]
        R2[Raft Node]
        SM2[KV StateMachine]
        DISK2[persistent files]
    end
    subgraph Node3["Node 3"]
        R3[Raft Node]
        SM3[KV StateMachine]
        DISK3[persistent files]
    end

    R1 <-->|HTTPS :2380 TLS| R2
    R2 <-->|HTTPS :2380 TLS| R3
    R1 <-->|HTTPS :2380 TLS| R3

    R1 --> SM1
    R2 --> SM2
    R3 --> SM3
    SM1 --> DISK1
    SM2 --> DISK2
    SM3 --> DISK3
```

**Persistent files**: `raft_log.wal` (append-only log), `hard_state.json`, `state_machine.json`, `membership.json`, and `snapshot.json`. `snapshot.json` stores the Raft snapshot — snapshots are now written to disk, `new_persistent` reads them back on restart, and therefore `get_current_snapshot` can still return a snapshot after a restart (the snapshot not found that used to appear after a restart and before the next automatic snapshot no longer occurs).

**On-disk format and versions**: every persisted file carries a format version, so a later release can recognise an older layout and migrate it.

| File | Where the version is | Version 0 (no version) | Version 1 | Version 2 (current for the WAL) |
|------|----------------------|------------------------|-----------|---------------------------------|
| `raft_log.wal` | The first record of the file is a `Header` (type 4) with a bincode-encoded payload (fixed-width, little-endian) | No `Header`, only Append / Purge / Truncate records | `Header{format_version}` (4 bytes), then Append / Purge / Truncate | `Header{format_version, node_id, cluster_id?}` (u32, u64, optional u128; 13 or 29 bytes), then Append / Purge / Truncate / `Identity` (type 5, payload is the u128 `cluster_id`) |
| `hard_state.json`, `state_machine.json`, `membership.json`, `snapshot.json` | Top-level number field `format_version` | The field is absent, all other fields are the same | The same fields plus `format_version: 1` (current for JSON) | None |

Reading rules: a JSON file without a version is read as version 0, which has the same content as today's format, so upgrading needs no action. The WAL reads only version 2: a version 0 WAL (no `Header`) and a version 1 WAL are refused with a message that older formats are not migrated and the cluster must be rebuilt, and the file is neither truncated nor rewritten (there is no migration; this ships in v0.2.1). If a file declares a version newer than this build supports (or a JSON `format_version` is not a number), startup fails the same way with a `StorageError` that names the file and the version. The program does not guess the layout and does not start over with empty data.
**Node identity**: the identity lives only in `raft_log.wal`, with no extra file. `node_id` (a random non-zero u64) is generated when the WAL is created and written into the `Header`; the node is used only after the `Header` and the data directory are fsynced. `cluster_id` (u128) is assigned once: it is appended as an `Identity` record and fsynced, writing the same value again does nothing, and a different value is refused. On replay an `Identity` record is valid only before the first Append / Purge / Truncate record; one after them, one that conflicts with the value already held, or one with no `Header` is corruption. Compaction writes a `Header` that carries the full identity. If one of the four JSON files (Raft state) exists but the WAL has no valid `Header`, startup is refused and no new `node_id` is generated. A WAL whose only record is a damaged `Header`, with no Raft state, is treated as a torn write left by a crash and a new `node_id` is generated.

**First bootstrap and `cluster_id`**: the Raft RPC port (the mTLS of P5) has one more read-only endpoint, `GET /raft/identify`. It answers `{format_version, node_id, name, cluster_id, pristine, addrs, member_ids}` (`name` is the node name, empty in an answer from a version that predates the field; `node_id` is 16 and `cluster_id` 32 hex digits as strings, `pristine` means the node holds no Raft state, `addrs` are all Raft addresses in the node's configuration, sorted, and `member_ids` are the IDs in its current Raft membership). A node without Raft state asks every `partner_addrs` entry for identify once a second until it holds Raft state, in a background task. Startup waits for a leader for 30 seconds; after that it logs ERROR `Raft cluster not ready after 30s` and carries on, while the polling continues (a WARN once, then one every minute), so a node that starts later still makes the cluster form and no restart is needed. A refusal at any time ends the process. The rule (`decide` in `pg-ha-dcs/src/bootstrap.rs`): a node refuses and exits when any answer lists a different address set, when a `node_id` equals its own or another peer's, or when peers report conflicting `cluster_id` values; when a cluster exists and this node is not in `member_ids`, it neither bootstraps nor exits but waits to be added (the log prints the `pg-ha-ctl member add` command, see Operations Guide scenario 5a). Otherwise only the node with the smallest ID proceeds, and only when **all** peers answered, none has a `cluster_id`, and none holds Raft state: it calls `ensure_cluster_id` first (generate and fsync an `Identity` record, or reuse the one it has), then calls `initialize` once with all N IDs and addresses. The other nodes wait. Every Raft RPC (`vote`, `append`, `snapshot`, `client-write`) carries `x-pg-ha-cluster-id` (the sender's `cluster_id`) and `x-pg-ha-target-id` (the `node_id` it expects to reach; forwarded writes too). The receiving middleware checks in order and answers 409 with the reason in the body when: either header is missing, the target ID is not this node, the `cluster_id` differs from this node's, or this node has Raft state but no `cluster_id`. A node with neither a `cluster_id` nor Raft state, once the target ID matches, records the `cluster_id` of its first RPC in its WAL with an fsync before handing the request to openraft; a node that already has a `cluster_id` does not change it. The target ID is checked before adoption, so a node that lost its data directory and came back with a new ID does not adopt the leader's `cluster_id`. Every RPC also carries `x-pg-ha-sender-id` (the sender's own `node_id`). The receiver checks it after the target ID and `cluster_id` pass: when the sender's ID is in the DCS key `/<namespace>/<scope>/removed_nodes` (value `{"format_version":1,"ids":["<16 hex digits>",...]}`, the tombstone record) it answers 409 with a body that starts with `node removed:`. Each node keeps this key cached in memory, refreshed when the state machine applies a write, when a snapshot is installed, and at startup, so the check parses no JSON; a damaged value counts as no record. A request without `x-pg-ha-sender-id` (a node of a version that predates the header) is not refused, it only skips this check; a header that is not a valid node ID is a 400. The server logs this refusal as a WARN (sharing the one-per-peer-per-30-seconds limit of the other refusals); the refused node logs at most one WARN per target per 30 seconds and sets a `raft_removed` flag, cleared when an RPC is accepted again. `member remove` writes this key (only the Raft leader does: it reads the value and its version, adds the ID, and writes it back with a version CAS, reading again on a conflict, at most 3 times; a value that does not parse in the strict format is not overwritten; at most 1000 IDs are kept, the oldest are dropped). A removal keeps its progress in the marker key `/<namespace>/<scope>/membership_change` without TTL (`{"format_version":1,"op":"remove","node_id","name","addr","started_at_ms"}`, created by the Raft leader only (`prev_exist:false`) and deleted by a CAS on its value). While the marker exists, `get_cluster()` sets `nosync` and `nofailover` on that node (matched by the record's `node_id`, by name for a record without one) in the in-memory copy it returns, and writes nothing back; the quorum executor therefore takes the node out of V like a node with an operator's `nosync` tag, and relaxes `q` through the mark gate after that. The membership code never writes `/sync`; the Raft membership and V are independent. A marker value that does not parse changes no node's tags, but every membership operation refuses with "a change is in progress". The order of a removal: preconditions, create the marker, wait until the node left V (and, in quorum mode, `sync.settled`), preconditions again, the tombstone, the Raft membership change (`RemoveVoters` with `retain=false` for a voter, `RemoveNodes` for a learner), delete the member record, delete the marker; after the tombstone it only goes forward. When the target is the Raft leader itself, the tombstone would block its own replication, so the order is: preconditions, marker, wait, preconditions again, the membership change, then the call answers; the tombstone and the deletion of the record and the marker are done by the new leader, on a repeat or at the start of the next membership operation (the marker exists, the target is out of the membership, the membership is not joint). The removed leader has applied the membership without itself and does not campaign again; it has no leader to forward writes to. `/raft/identify` does not check these headers. The server logs at most one rejection ERROR per peer (by source IP) per 30 seconds; the client reads the HTTP status first, logs one WARN with the reason for a 409, and still treats other non-2xx answers as an unreachable peer. At startup (`main.rs`): a node that has a `cluster_id` asks the reachable peers for identify and exits when a `cluster_id` differs (peers that are down do not block the start); it also exits when the membership lists its own ID under an address other than `raft.self_addr`. The smallest node ID only decides who calls `initialize`, not who becomes leader. `touch_member` writes the `node_id` (16 hex digits) into the member record `members/<name>`.
**Damaged and unreadable files**: at startup, a JSON file that exists but cannot be read or parsed, a WAL that cannot be opened, or a data directory that cannot be created makes startup fail with an error that names the file. The file is not treated as absent, and the node does not run without the WAL. A missing file is normal (first start, or not written yet). When WAL replay meets a record it cannot read (incomplete, bad magic, length out of range, CRC mismatch), it discards it as a torn tail left by a crash only when no valid record follows it: a crash can only damage the bytes written after the last fsync, and those entries were never acknowledged to Raft. When a valid record follows, the damage is in the middle of the file, so startup fails with the byte offset and the file is left as it is. A record with a valid CRC whose content cannot be used (unknown record type, undecodable payload, a `Header` that is not first) cannot come from a torn write and also fails startup. See operations "Scenario 5".
Downgrading (an older build reading files written by a newer one) is not supported: a build that reads version 1 refuses a version 2 `Header` as a newer version and leaves the file unchanged. The snapshot `data` (the state machine's JSON bytes) is what nodes send each other and has no version of its own; it evolves with the version of `snapshot.json`.

**Known limitation (crash consistency)**: each of these files is written atomically (temp file, fsync, rename, directory fsync), but the files are not written together. Applying entries writes `state_machine.json` first and then `membership.json`, which holds `last_applied_log`. A process crash between the two writes can only leave the data newer than `last_applied_log`, and after the restart openraft re-applies those entries with the same result. The reverse (`last_applied_log` durable while the data file is not) needs a rename that did not reach the disk, for example a directory fsync that reports success while the rename did not reach the disk, and then the entry is lost on that node. A failed directory fsync is returned as a write failure (see invariant P4) and is not ignored. The crash-injection tests (`store/crash_tests.rs`, `raft_dcs/crash_cluster_tests.rs`) cover every persistence point; this gap is kept as one `#[ignore]` test.

## DCS KV Layout

```
/service/{scope}/
├── leader          → "node1"              (TTL default 30s, Docker dev cluster is 15s, CAS atomic operation)
├── members/
│   ├── node1       → {conn_url, api_url, state, role, wal_position, timeline, version, rewind_check, lineage, tags}  (TTL)
│   ├── node2       → {conn_url, api_url, state, role, wal_position, timeline, version, rewind_check, lineage, tags}  (TTL)
│   └── node3       → {conn_url, api_url, state, role, wal_position, timeline, version, rewind_check, lineage, tags}  (TTL)
├── timeline        → {timeline, begin, primary, generation, pending?}  (no TTL, CAS, written by the lock holder; see invariants D6)
├── initialize      → "system_id"          (atomic create, initialization race)
├── config          → {loop_wait, ttl, synchronous_mode, postgresql: {...}}
├── failover        → {leader, candidate, scheduled_at}  (switchover / failover request; a non-empty value carries the cluster ttl and expires by itself)
├── recovery        → {candidate, lost, snapshot, …}  (one-shot grant written by pg-ha-ctl recover; create-only, TTL = lock ttl, see S7)
├── sync            → {leader, sync_standby, quorum, kind?}  (kind appears only in quorum mode)
├── history         → [{timestamp, event_type, old_leader, new_leader, reason, timeline?, lsn?}]  (no TTL, CAS, at most 100 entries, appended by the lock-holding primary in the Hold cycle after promote)
├── removed_nodes   → {format_version, ids}  (no TTL; the tombstone: node_ids of removed nodes, at most 1000, written only by the Raft leader)
└── membership_change → {format_version, op, node_id, name, addr, started_at_ms}  (no TTL; the marker of a removal in progress, present only while it runs)
```

**Membership keys.** `removed_nodes` (the tombstone) and `membership_change` (the marker) are the two keys `member remove` leaves behind, written in this order: marker → tombstone → Raft membership change → delete the marker. Every Raft RPC between nodes carries the `x-pg-ha-sender-id` header (the sender's `node_id`): the receiver answers 409 (`node removed:`) when it finds the sender in the tombstone; a missing header is not refused, the check is only skipped. A removed voter that finds its own ID in its tombstone cache, or is refused by a peer because of it, stops starting Raft elections (it still answers vote and append requests, because until the membership change commits the majority may need its vote); otherwise its ever-rising term would keep the others from electing a leader. While the marker exists, `get_cluster()` treats the target as `nosync` and `nofailover` in its in-memory copy, and the membership change itself never writes `/sync`. For details see P6 and P7 in [invariants.md](invariants.md) and the Operations Guide "Removing a node online".
The `tags` in a member record are the node's configured `tags:` section, published as-is on every heartbeat (`touch_member`). Peers read `nofailover`, `failover_priority`, `nosync`, `sync_priority`, `replicatefrom` and the rest from it: the election, switchover/failover candidate validation, synchronous standby selection and the cascade topology in `/cluster` all use it. A record without a `tags` key parses with the defaults.

## Synchronous Replication Data Flow

```mermaid
flowchart LR
    CFG["DCS /config\nsynchronous_mode"]
    HA[Primary HA cycle]
    SM[SyncManager]
    PG["PostgreSQL\nsynchronous_standby_names"]
    SYNC["DCS /sync"]
    API["/sync /async health"]

    CFG --> HA
    HA --> SM
    SM --> PG
    SM --> SYNC
    SYNC --> API
```

While holding the Leader Lock, the primary reads the dynamic configuration:

- `synchronous_mode="async"` (asynchronous, default): clear `synchronous_standby_names`, write an empty `/sync`
- `synchronous_mode="sync"` (priority-based synchronous): select synchronous standbys by `sync_priority` / `nosync`, set `FIRST N (...)`, and write `/sync`
- `synchronous_mode="quorum"` (quorum-based synchronous): set `ANY N (...)`, write `/sync` with `kind: quorum`, maintained by the quorum executor

Only these three lowercase strings are accepted; any other value (including `true` / `false`) is rejected and never falls back to `async`.

When the target value is unchanged, skip the repeated `ALTER SYSTEM` + reload. The `/sync` and `/async` health checks read `/sync.sync_standby` to decide the node role.

Current scope: synchronous replication configuration and status publication are implemented; when `synchronous_mode` is `"sync"` or `"quorum"`, Failover / Switchover require the candidate to belong to DCS `/sync.sync_standby` ([S5](invariants.md)). In `"quorum"` mode `/sync.kind` is quorum, and the election also checks the voters' live WAL positions before a candidate is considered safe (`ha/vote.rs`). Enabling `quorum` requires every node to run the same pg-ha version.

### Quorum mode

In `"quorum"` mode `/sync` holds `kind: quorum`, the voter set V (standbys only) and `q`; PostgreSQL holds `ANY n (V)`. The leader's quorum executor (`ha/quorum_sync.rs`) keeps `q = |V| − n` by planning single writes in a safe order (grow V and `q` first, relax `q` last and only behind the mark gate of `quorum/mark.rs`). A failover goes through a live vote before the leader lock is requested:

```mermaid
sequenceDiagram
    participant C as Candidate
    participant P as Voters
    participant D as DCS
    C->>C: read own live WAL position and timeline
    C->>P: POST /vote (2 s per peer, 3 s per round)
    P->>P: remove primary_conninfo, confirm the walreceiver is gone, then read the live position
    P-->>C: timeline, wal_position, pg_in_recovery, fenced
    C->>C: quorum_vote_decision (refuse, or granted)
    C->>D: acquire leader lock (only after a granted vote)
    C->>C: pre_promote_sync: ANY n' (V') confirmed by SHOW
    C->>C: pg_ctl promote
    C->>D: next cycle: write /sync (V', q)
```

- The candidate sends `POST /vote` to every voter. A voter first stops streaming from the old primary and confirms it, then reads its live WAL position and answers; without that confirmation there is no vote. `POST /vote` is protected by Basic Auth like `/switchover` and is served only while no leader lock is held. Each call opens a superuser connection, so together with the open read-only `GET /wal` at most 8 run at once; the rest get 503. The pure rule is `quorum_vote_decision` in `quorum.rs`. Any failure is a refusal.
- `pre_promote_sync` writes the new term's `ANY n' (V')` before `pg_ctl promote`, so a new primary never takes writes under a weaker setting. A failure means no promotion and the lock is given back.
- Enabling from async writes `/sync` `(V, q = |V| − n)` before PostgreSQL `ANY n (V)` (#90). After a failover, or when a voter whose member record expired rejoins, `q` is temporarily `|V|` and nobody can win a vote. A primary lost in that window leaves the cluster without a primary and nothing relaxes `q`. When voters are gone for good, `pg-ha-ctl recover` writes a one-shot DCS key `/recovery` (create-only, TTL = lock ttl, deleted on any lock acquisition) that lets the named candidate win the vote without the named voters (invariant [S7](invariants.md)); it needs the same pg-ha version on every node. The operator view is in the [Operations Guide](operations-guide.md#quorum-synchronous-replication).

## Module Dependencies

```
pg-ha (binary)
├── pg-ha-core      HA engine + PG lifecycle + configuration + types
│   ├── ha/             decision loop (mod / election / commands / …)
│   ├── postgresql.rs   pg_ctl start/stop/promote/rewind/reload
│   ├── bootstrap.rs    initdb / clone / custom bootstrap
│   ├── dynamic_config.rs  GlobalConfig + change detection + patch
│   ├── quorum.rs / quorum/  quorum vote rule, mark gate, vote round
│   ├── live_wal.rs     live WAL position probe (GET /wal, POST /vote)
│   ├── sync.rs         synchronous replication management
│   ├── cascading.rs    cascading replication
│   ├── standby_cluster.rs  standby cluster
│   ├── watchdog.rs     hardware watchdog
│   └── history.rs      cluster history
├── pg-ha-dcs       Raft consensus + KV state machine
│   ├── raft_dcs.rs     DcsAdapter implementation
│   ├── store.rs        Raft storage (persistent)
│   ├── state_machine.rs KV + TTL + CAS
│   ├── wal.rs          append-only Raft log (raft_log.wal)
│   ├── raft_tls.rs     Raft RPC mTLS and member identity check
│   └── raft_server.rs  HTTP RPC
├── pg-ha-api       REST API (axum)
│   ├── routes/         health checks + management endpoints + /metrics
│   └── state.rs        shared state (AppState)
├── pg-ha-proxy     TCP load balancing
│   └── proxy.rs        RW/RO routing + active health checks
└── pg-ha-ctl       CLI tool (clap + reqwest)
```


## TLS-Encrypted Communication

The Raft RPC layer enforces mTLS: it encrypts all inter-node communication and, at the handshake, accepts only peers whose certificate SAN matches a cluster member host. Without that, anyone who can reach 2380 could write any DCS key (including the leader lock), inject log entries, or replace state with a snapshot. The REST management API also supports built-in TLS (`restapi.tls`): when it is not configured, the API is plaintext HTTP (as before, exposed only on the internal network); with `cert` + `key` it is HTTPS, and adding `ca_cert` + `require_client_cert: true` makes it mTLS. REST mTLS is optional, Raft mTLS is mandatory and adds a member identity check; use a separate CA and one certificate per node for Raft.

```mermaid
flowchart TB
    subgraph External["External network"]
        CLIENT[Client]
    end

    subgraph InternalNet["Internal cluster network"]
        subgraph Node1["Node 1"]
            API1[REST API :8008 HTTP by default / HTTPS optional]
            RAFT1[Raft RPC :2380 HTTPS/TLS]
        end
        subgraph Node2["Node 2"]
            API2[REST API :8008 HTTP by default / HTTPS optional]
            RAFT2[Raft RPC :2380 HTTPS/TLS]
        end
        subgraph Node3["Node 3"]
            API3[REST API :8008 HTTP by default / HTTPS optional]
            RAFT3[Raft RPC :2380 HTTPS/TLS]
        end
    end

    RAFT1 <-->|mTLS mutual authentication| RAFT2
    RAFT2 <-->|mTLS mutual authentication| RAFT3
    RAFT1 <-->|mTLS mutual authentication| RAFT3

    CLIENT -->|HTTP by default / HTTPS optional| API1
    CLIENT -->|HTTP by default / HTTPS optional| API2
    CLIENT -->|HTTP by default / HTTPS optional| API3
```

**TLS configuration notes:**

| Component | Port | Protocol | Notes |
|------|------|------|------|
| Raft RPC | 2380 | HTTPS (TLS 1.2+) | Inter-node consensus, mandatory mTLS + member SAN check (plaintext only with `allow_insecure_raft: true`, development only) |
| REST API | 8008 | HTTP (default) / HTTPS | Plaintext HTTP when `restapi.tls` is omitted; `cert`+`key` is HTTPS; adding `ca_cert`+`require_client_cert` is mTLS |
| PostgreSQL | 5432 | TCP | PG native protocol; `ssl` can be configured independently |
| Proxy RW/RO | 6432/6433 | TCP | Passthrough of PG connections |

- All `AppendEntries`, `RequestVote`, and `InstallSnapshot` RPCs travel over the encrypted channel
- Raft mTLS is always on: each node verifies the peer certificate chain and requires the SAN to match a current member host (config list ∪ live Raft membership), preventing unauthorized nodes from connecting or writing to the cluster
- The REST API is plaintext HTTP by default, exposed only on the internal network, with management endpoints protected by Basic Auth; when encryption is required, configure `restapi.tls` to enable HTTPS/mTLS. **Basic Auth credentials are protected in transit only after REST TLS is enabled**

## Authentication and Security

```mermaid
flowchart LR
    subgraph Endpoints["REST API endpoints"]
        direction TB
        OPEN[Open endpoints, no authentication]
        PROTECTED[Protected endpoints, authentication required]
    end

    subgraph OpenEndpoints["Health checks - used by load balancers"]
        GET_PRIMARY["GET /primary"]
        GET_REPLICA["GET /replica"]
        GET_SYNC["GET /sync"]
        GET_ASYNC["GET /async"]
        GET_HEALTH["GET /health"]
        GET_LIVENESS["GET /liveness"]
        GET_CLUSTER["GET /cluster"]
        GET_METRICS["GET /metrics"]
        GET_NODE["GET /node"]
        GET_HISTORY["GET /history"]
        GET_WAL["GET /wal (quorum live position, read-only)"]
        GET_STANDBY["GET /standby-leader"]
        GET_ROOT["GET / and /read-write"]
        GET_SYNC_ALIAS["GET /synchronous"]
        GET_ASYNC_ALIAS["GET /asynchronous"]
    end

    subgraph ProtectedEndpoints["Management operations - Basic Auth"]
        POST_SWITCHOVER["POST/DELETE /switchover"]
        POST_VOTE["POST /vote (quorum vote)"]
        POST_FAILOVER["POST /failover"]
        RECOVERY["GET/POST/DELETE /recovery"]
        POST_RESTART["POST /restart"]
        POST_REINIT["POST /reinitialize"]
        CONFIG["GET/PUT/PATCH /config"]
    end

    OPEN --> OpenEndpoints
    PROTECTED --> ProtectedEndpoints
```

**Authentication mechanism:**

- **Basic Auth**: enabled automatically once `restapi.username` and `restapi.password` are configured. Setting only one of the two is refused at startup (non-zero exit)
- When authentication is not configured, all endpoints are open (for a fully isolated internal network)
- Health-check endpoints are always open, for load balancers and TCP Proxy health probes
- Management endpoints (switchover, failover, config changes, and so on) are protected by Basic Auth

```yaml
# Configuration example
restapi:
  listen: 0.0.0.0
  port: 8008
  username: admin      # Basic Auth is enabled when username and password are both set
  password: s3cr3t     # Management endpoints require this credential
```

**Request examples:**

```bash
# Health check (no authentication)
curl http://localhost:8008/health
curl http://localhost:8008/primary
curl http://localhost:8008/replica

# Management operation (Basic Auth required)
curl -u admin:s3cr3t -X POST http://localhost:8008/switchover \
  -H 'Content-Type: application/json' \
  -d '{"leader": "node1", "candidate": "node2"}'

# Unauthenticated requests return 401
curl -X POST http://localhost:8008/failover
# → {"code": "unauthorized", "message": "Unauthorized", "details": null}
```

> The examples above are plaintext HTTP (`restapi.tls` is not configured). After `restapi.tls` is enabled, use `https://` and `--cacert` to trust the CA of the server certificate (mTLS also adds `--cert` / `--key`). Every node's REST TLS mode must be the same; mixed clusters are not supported.

## Graceful Shutdown

After the first `SIGTERM` or `SIGINT`, pg-ha calls `Ha::graceful_shutdown` (`crates/pg-ha-core/src/ha/shutdown.rs`; `src/main.rs` only calls it). Rules: renew the lock during drain; CHECKPOINT and stopping the database are bounded by the leader lease; release the lock only after the database has stopped; never exit while holding the lock if PostgreSQL might still be writable.

```mermaid
sequenceDiagram
    participant OS as Operating system
    participant PGHA as pg-ha Agent
    participant PG as PostgreSQL
    participant DCS as Raft DCS
    participant OTHER as Other nodes

    OS->>PGHA: SIGTERM / SIGINT
    PGHA->>PGHA: HA loop stops. REST API and Proxy keep serving
    Note over PGHA: /primary is always 503. PG is not started. Management commands are rejected
    alt holding the lock but the lease has expired
        PGHA->>PG: standby.signal + marker, pg_ctl stop -m immediate
        Note over PGHA: no drain, no CHECKPOINT, do not release the lock
    else lease still valid
        loop drain for drain_timeout_secs, every loop_wait
            PGHA->>DCS: update_leader, renew the lock
            Note over PGHA: renewal fails. Immediate fence. Do not release the lock. WARN only under pause
        end
        par race the lease from the last renewal
            PGHA->>PG: CHECKPOINT, while holding the lock
            PGHA->>PG: standby.signal + marker, pg_ctl stop -m fast
            PGHA->>PG: on failure, try pg_ctl stop -m immediate once more
        end
        alt PG has stopped
            PGHA->>DCS: delete_leader, CAS, wait at most retry_timeout
            PGHA->>OS: exit 0
        else lease expires first
            PGHA->>PG: standby.signal + marker, pg_ctl stop -m immediate
            Note over PGHA: do not release the lock. The lock expires by TTL
            PGHA->>OS: exit 0
        else PG may be writable and will not stop
            loop every loop_wait, normal HA loop
                PGHA->>DCS: renew the lock while holding it
                PGHA->>PG: retry pg_ctl stop. Holding the lock uses -m fast. Not holding it uses -m immediate
                Note over PGHA: ERROR, give the manual stop command. A further signal only makes the next round run immediately
            end
            Note over PG: operations stops the database by hand
            PGHA->>DCS: delete_leader
            PGHA->>OS: exit 0
        end
    end

    Note over OTHER: after the lock is released or expires
    OTHER->>DCS: attempt_to_acquire_leader
    OTHER->>OTHER: pg_ctl promote
```

**Key design decisions:**

1. **Release the lock only after the database has stopped**: the lock stays with this node until PostgreSQL is confirmed stopped. Deleting the lock first would let another node promote while this node can still write.
2. **Renew the lock during drain**: `drain_timeout_secs` (default 30 seconds) is longer than the default lease (25 seconds); without renewal the lock would expire during drain. A failed renewal fences as loss of the lock (except under pause, [W1](invariants.md)).
3. **Teardown is bounded by the lease**: the last renewal is at the end of drain, and its lease (`ttl − safety_margin`) bounds CHECKPOINT and the stop, racing the same way as `run_cycle_bounded`. If the deadline arrives first, fence as a lease expiry and do not release the lock, so this node is already not writable before the lock expires and another node promotes ([L5](invariants.md) time bound).
4. **fast, then immediate on failure**: `-m fast` disconnects clients and performs a shutdown checkpoint; if it fails and PG is still running, try `-m immediate` once more. Both attempts are inside the lease race.
5. **Do not exit if it will not stop**: after exit the lock would expire, and nothing would fence this PostgreSQL that might still be writable. pg-ha keeps running the normal HA loop (renew the lock, and retry the stop each round according to `stop_pending`; when the postmaster does not answer the stop request the lock is not renewed and expires, see invariants 1a), logs ERROR each round and gives the manual stop command, and releases the lock and exits only after the stop is confirmed. A further SIGTERM / SIGINT still does not cause an exit. PostgreSQL observed in recovery also counts as possibly writable, unless it does not hold the lock and has `standby.signal`: a recovery that holds the lock (pg-ha would promote it) and a recovery without `standby.signal` (`recovery.signal`, which promotes itself when it ends), if they cannot be stopped, likewise do not exit; the HA loop only retries the stop and does not promote. During shutdown, while not holding the lock, each round only stops again with `-m immediate`, and does not enter the election or follow. Only a standby that does not hold the lock and has `standby.signal`, when it cannot be stopped, logs ERROR and then exits. The REST API is served by a separate task and stays available throughout this time, and `/primary` stays 503.
6. **SIGKILL is out of scope**: after systemd `TimeoutStopSec` or `docker stop -t` expires, pg-ha is killed and the rules above cannot run, so the timeout must be greater than the time for drain + CHECKPOINT + stop (see the operations guide). Switch over before stopping the primary.

**Timeline (default configuration; the Docker dev cluster uses `ttl` 15 and `loop_wait` 5):**

| Phase | Duration | Notes |
|------|------|------|
| Signal | < 1ms | HA loop stops, `/primary` becomes 503 |
| drain | `drain_timeout_secs` (30s) | Wait only; renew the lock every `loop_wait` |
| CHECKPOINT + stop | Usually a few seconds, capped at `ttl − safety_margin` (25s, Docker 10s) | Fence if the cap is exceeded |
| Release the lock | ≤ `retry_timeout` | Only after the database has stopped |
| Failover | ≤ `loop_wait` + promote | Other nodes elect and promote after seeing unlocked |
| **Total write unavailability** | **about 30-45s** | From the signal until the new primary is ready; a switchover first can avoid it |

## Logging

pg-ha uses `tracing` + `tracing-subscriber` to provide dual-mode text/json log output.

**Switching log mode:**

| Environment variable | Value | Effect |
|---------|---|------|
| `PG_HA_LOG_FORMAT` | `text` (default) | Human-readable colored logs |
| `PG_HA_LOG_FORMAT` | `json` | Structured JSON logs (recommended for production) |
| `RUST_LOG` | tracing filter expression | Controls log level and module filters; the program always appends built-in directives, see below |

**Text mode example (default; excerpt of the real output of node node2 after startup, terminal color codes removed):**

```
2026-11-29T10:35:07.631869Z  INFO pg_ha: Starting pg-ha agent name=node2 scope=test-cluster
2026-11-29T10:35:10.655761Z  INFO pg_ha: REST API listening (HTTP) api_addr=0.0.0.0:8008
2026-11-29T10:35:11.910977Z  INFO pg_ha_dcs::raft_dcs: Acquired leader lock node=node2
2026-11-29T10:35:15.492672Z  INFO pg_ha: Leader: no action. I am (node2), the leader with the lock
```

**JSON mode example (`PG_HA_LOG_FORMAT=json`; excerpt of the real output of the dev image; event fields are under `fields`):**

```json
{"timestamp":"2026-11-29T10:42:28.261525Z","level":"INFO","fields":{"message":"Starting pg-ha agent","name":"node4","scope":"test-cluster"},"target":"pg_ha"}
{"timestamp":"2026-11-29T10:42:28.261587Z","level":"INFO","fields":{"message":"Raft node identity","node_id":"79c478aeebe1c6cb","cluster_id":"fa89b9b90bc5fd0dd3b848f8ae2fe762","self_addr":"node4:2380"},"target":"pg_ha"}
{"timestamp":"2026-11-29T10:42:28.261661Z","level":"INFO","fields":{"message":"Raft storage: persistent mode","dir":"\"/var/lib/pg-ha/raft\""},"target":"pg_ha_dcs::raft_dcs"}
```

**RUST_LOG environment variable:**

```bash
# Built-in directives (always appended; you do not need to set them)
RUST_LOG="pg_ha=info,openraft::replication=off"

# Debug the HA decision loop
RUST_LOG="pg_ha_core::ha=debug,pg_ha=info"

# Debug Raft consensus
RUST_LOG="pg_ha_dcs=debug,openraft=debug,pg_ha=info"

# Debug network communication
RUST_LOG="pg_ha_dcs::network=trace,pg_ha=info"

# Full trace (verbose output, debugging only): it only opens up third-party crates such as openraft and hyper;
# pg-ha's own targets stay capped by the built-in pg_ha=info, so use the more specific targets above to see their debug output
RUST_LOG="trace"
```

**Log format precedence:**

1. The `PG_HA_LOG_FORMAT` environment variable overrides `log_format` in the YAML
2. `RUST_LOG` is parsed first, then the program appends the built-in directives `pg_ha=info` and `openraft::replication=off` (which suppress high-frequency replication logs). A directive for the same target that is added later replaces an earlier one, so `pg_ha=...` or `openraft::replication=...` in `RUST_LOG` has no effect (for example `RUST_LOG=off` still prints `pg_ha` INFO lines). `pg_ha` is a prefix that also matches `pg_ha_core`, `pg_ha_dcs`, `pg_ha_api` and `pg_ha_proxy`; a more specific directive such as `pg_ha_core::ha=debug` takes precedence, so use those to raise or lower one module
3. When `RUST_LOG` is unset, only these two built-in directives apply (plus the default ERROR level for other crates)
