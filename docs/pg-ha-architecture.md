# pg-ha 系统架构图

[English](en/pg-ha-architecture.md)

## 整体架构

```mermaid
graph TB
    subgraph Agent["pg-ha Agent Process"]
        HA[HA Engine - 决策循环]
        RAFT[Raft DCS - 嵌入式共识]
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

## HA 决策循环 (run_cycle)

```mermaid
flowchart TD
    START[run_cycle] --> CMD[处理管理命令]
    CMD --> DCS{从 DCS 加载集群状态}
    DCS -->|失败| ERR[handle_dcs_error]
    DCS -->|成功| DYNCONF[检测动态配置变更]
    DYNCONF --> DATADIR{数据目录为空?}
    DATADIR -->|是| BOOTSTRAP[Bootstrap initdb/clone]
    DATADIR -->|否| PGRUN{PG 运行中?}
    PGRUN -->|否| PGSTART[有 rewind 保持文件: 不启动<br/>否则写 standby.signal 和按 pg_controldata 写标记<br/>以备库启动; 写失败不启动<br/>只有持锁时以主库启动]
    PGRUN -->|是| OBSERVE[观测 pg_is_in_recovery<br/>得出身份]
    OBSERVE --> LOCKED{集群有 Leader?}
    LOCKED -->|unlocked| ELECTION[选举流程]
    LOCKED -->|locked| OWNER{我持有 lock?}
    OWNER -->|是| RENEW[续约 enforce_primary]
    OWNER -->|否| FOLLOW[follow_upstream]
```

之后的每个分支都按身份（Primary / ManagedStandby / UnmanagedRecovery / Unknown）决策，不依据内存里记录的 role。完整决策表见 [invariants.md](invariants.md) 1a 节。

**时间界**：
- 主循环每 `loop_wait` 秒启动一轮；一轮超时后下一轮立即开始，错过的 tick 不连发（`MissedTickBehavior::Delay`）。
- 每次 DCS 写最多等 `retry_timeout` 秒，超时按写失败处理（openraft 0.9 的 Raft leader 失去多数派后不退位，不设上限时续锁会一直挂到网络恢复）。
- 持锁节点维护 leader 租约：每次抢锁 / 续锁开始前记录锚点（单调时钟和墙钟），成功后截止时间 = 锚点 + 写入锁的 TTL − `watchdog.safety_margin`。每轮周期与这个截止时间赛跑（`Ha::run_cycle_bounded`）：截止时间先到就放弃本轮，先写 `standby.signal` 和 rewind 检查标记，再 `pg_ctl stop -m immediate`。`pg_ctl promote` 之前和保持主之前也检查租约。pause 下不围栏。
- 参数约束 `ttl >= loop_wait + retry_timeout + safety_margin` 保证健康的主库能在租约内完成一轮周期和一次续锁。完整规则见 [invariants.md](invariants.md) L5 与 1a「leader 租约」。

## 选举流程 (process_unhealthy_cluster)

```mermaid
flowchart TD
    START[集群 unlocked] --> PAUSE{暂停模式?}
    PAUSE -->|是| NOOP[不操作]
    PAUSE -->|否| IDENT{身份?}
    IDENT -->|UnmanagedRecovery| ASIDE[不参选 交运维]
    IDENT -->|Unknown| SKIP[本轮不参选]
    IDENT -->|降级停库失败未确认| FENCE[先停库 不参选]
    IDENT -->|Primary / ManagedStandby| GEN{数据属于旧的历史代?}
    GEN -->|是| HOLDGEN[停库 不参选 不跟随<br/>等运维 reinitialize]
    GEN -->|否| MARK{在最新 timeline 上?<br/>D6，带不带标记都一样}
    MARK -->|否| ASIDE2[不参选 以主库运行则先停库<br/>等 leader 后跟随]
    MARK -->|是| STALE{观测为主且非最健康?}
    STALE -->|是| STOPSTALE[停库 下次以备库启动]
    STALE -->|否| FAILOVER{有 failover key 指定 candidate?}
    FAILOVER -->|是 我是candidate| ACQUIRE[尝试获取 leader lock]
    FAILOVER -->|是 我不是| DEFER[让步给 candidate<br/>candidate 不能参选时按无 candidate 处理]
    FAILOVER -->|否| HEALTH{is_healthiest_node?<br/>只比 LSN（候选都在最新 timeline 上）<br/>不计入不能参选的 peer<br/>也不计入 switchover 点名退位的旧主}
    HEALTH -->|是| ACQUIRE
    HEALTH -->|否| WAIT[等待选举结果]
    ACQUIRE -->|成功| PROMOTE[ManagedStandby: 自检本地最新 history 是最新 timeline<br/>promote 前 CAS 写 /timeline pending<br/>pg_ctl promote<br/>重新观测确认后写实际身份]
    ACQUIRE -->|失败| WAIT
```

参选资格、`/timeline` 的格式与写入时机、历史代与运维强制参选见 [invariants.md](invariants.md) 1a「D6」。

## Failover + Rejoin 完整流程

```mermaid
sequenceDiagram
    participant P as Primary (node1)
    participant R1 as Replica (node2)
    participant R2 as Replica (node3)
    participant DCS as Raft DCS

    Note over P: Primary 宕机
    P->>P: 进程终止

    Note over DCS: Leader lock TTL 过期（默认 30s，开发集群 Docker 为 15s）
    R1->>DCS: get_cluster() → unlocked
    R1->>R1: is_healthiest_node() = true
    R1->>DCS: attempt_to_acquire_leader()
    DCS-->>R1: OK (获取成功)
    R1->>DCS: /timeline 写 pending (promote 前 CAS, 写不成不 promote)
    R1->>R1: pg_ctl promote
    R1->>R1: 重新观测 pg_is_in_recovery() = f
    R1->>DCS: /timeline = 实际身份 {timeline, begin} (CAS, 清除 pending)
    Note over R1: 成为新 Primary

    R2->>DCS: get_cluster() → leader=node2
    R2->>R2: follow_upstream(node2)
    R2->>R2: 检测 primary_conninfo 变化
    R2->>R2: reconfigure → 重启 PG 指向 node2

    Note over P: 旧 Primary 重启
    P->>DCS: get_cluster() → leader=node2
    P->>P: 不持锁: 写 standby.signal<br/>pg_controldata = in production → 写 rewind 检查标记
    P->>P: pg_ctl start (standby 模式)
    P->>DCS: node2 持锁且 running/primary
    P->>R1: SELECT pg_is_in_recovery() → f (实时确认)
    P->>P: pg_ctl stop
    P->>R1: SELECT pg_is_in_recovery() → f (停库后再确认)
    P->>P: pg_rewind (从 node2)
    alt pg_rewind 成功
        P->>P: 删除标记, 写入 standby.signal + primary_conninfo
        P->>P: pg_ctl start (standby 模式)
        Note over P: 自动 streaming 追赶数据
    else pg_rewind 失败
        P->>P: 停库, 保留数据目录, 写 state_dir 里的 pg-ha.rewind_failed
        Note over P: 等运维: POST /reinitialize 或打开<br/>remove_data_directory_on_rewind_failure
    end
```

## 动态配置流程

```mermaid
flowchart LR
    subgraph REST_API["REST API"]
        GET[GET /config]
        PUT[PUT /config 全量替换]
        PATCH[PATCH /config 部分更新]
    end

    subgraph DCS_STORE["DCS Raft"]
        CONFIG["/config key JSON"]
    end

    subgraph HA_LOOP["HA Loop 每 cycle"]
        DETECT[检测配置变更]
        HA_APPLY[HA 参数立即应用]
        PG_RELOAD[PG reload 参数]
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

## TCP Proxy 健康检查

```mermaid
flowchart TD
    subgraph HealthChecker["Health Checker 每3s"]
        HC[HTTP HEAD 请求]
        RW_CHECK[HEAD /primary]
        RO_CHECK[HEAD /replica]
        FALL[连续3次失败 = DOWN]
        RISE[连续2次成功 = UP]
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

    FALL -->|on-marked-down| SHUTDOWN[断开活跃连接]
```

### 连接存活检测

Proxy 在接受的客户端连接和连往后端的连接上都开启 TCP keepalive：空闲 30 秒后开始探测，每 10 秒一次，连续 3 次无应答则断开，所以静默消失的对端（掉电、网络分区、容器被冻结）在最后一次通信后约 60 秒被发现，会话随之结束，两端连接都被关闭，PostgreSQL 上对应的后端会话也随之退出。一端正常关闭（EOF）时，剩余数据送完后再把关闭传给另一端。连接后端的握手最多等 5 秒，超时按连接失败处理：关闭该客户端连接，debug 日志记录。这些值是常量，没有配置项。间隔和探测次数在 Linux、macOS、FreeBSD、NetBSD、DragonFly、illumos、Windows 上生效；其他平台只设置空闲时间，其余用内核默认值。内核拒绝完整设置时只保留空闲时间，不影响连接，并只记一条 debug 日志。

## Raft 共识层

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
        DISK2[持久化文件]
    end
    subgraph Node3["Node 3"]
        R3[Raft Node]
        SM3[KV StateMachine]
        DISK3[持久化文件]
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

**持久化文件**：`raft_log.wal`（append-only 日志）、`hard_state.json`、`state_machine.json`、`membership.json`，以及 `snapshot.json`。`snapshot.json` 保存 Raft 快照——快照现在落盘，`new_persistent` 重启时读回，`get_current_snapshot` 因此在重启后仍能返回快照（不再出现重启后、下一次自动快照前的 snapshot not found）。

**磁盘格式与版本**：每个持久化文件都带格式版本，以便以后升级格式时能识别并迁移。

| 文件 | 版本记在哪里 | 版本 0（没有版本号） | 版本 1 | 版本 2（WAL 当前） |
|------|--------------|----------------------|--------|--------------------|
| `raft_log.wal` | 文件的第一条记录是 `Header`（类型 4），载荷为 bincode 编码（定长小端） | 没有 `Header`，只有 Append / Purge / Truncate 记录 | `Header{format_version}`（4 字节），之后是 Append / Purge / Truncate | `Header{format_version, node_id, cluster_id?}`（u32、u64、可选 u128，13 或 29 字节），之后是 Append / Purge / Truncate / `Identity`（类型 5，载荷为 u128 `cluster_id`） |
| `hard_state.json`、`state_machine.json`、`membership.json`、`snapshot.json` | 顶层数字字段 `format_version` | 没有该字段，其余字段相同 | 同样的字段加 `format_version: 1`（JSON 当前） | 无 |

读取规则：没有版本号的 JSON 文件按版本 0 读取，内容和今天的格式一致，升级后无需任何操作。WAL 只读版本 2：版本 0（没有 `Header`）和版本 1 的 WAL 被拒绝，错误信息写明旧格式不做迁移、需要重建集群，文件不会被截断或改写（不提供迁移，随 v0.2.1 发布）。文件声明的版本比本程序支持的新（或 JSON 的 `format_version` 不是数字）时，同样启动失败并返回指出文件名和版本的 `StorageError`，程序不会猜测格式，也不会当作空数据重新开始。
**节点身份**：身份只存在 `raft_log.wal` 里，没有额外文件。`node_id`（非零随机 u64）在创建 WAL 时生成并写入 `Header`，`Header` 和数据目录都 fsync 之后才开始使用；`cluster_id`（u128）单次赋值，用 `Identity` 记录追加并 fsync，已有相同值则不再写，不同值被拒绝。重放时 `Identity` 只能出现在第一条 Append / Purge / Truncate 之前，之后出现、与已有值冲突或没有 `Header` 都是损坏。压缩时新文件的 `Header` 带完整身份。没有有效 `Header` 却存在四个 JSON 文件之一（Raft 状态）时拒绝启动，不会生成新的 `node_id`；只有一条已损坏的 `Header` 且没有任何 Raft 状态时，按崩溃留下的残缺处理并重新生成 `node_id`。

**首次引导与 `cluster_id`**：Raft RPC 端口（P5 的 mTLS）上多了只读的 `GET /raft/identify`，应答 `{format_version, node_id, name, cluster_id, pristine, addrs, member_ids}`（`name` 是节点名，旧版本的应答没有这个字段，按空串处理；`node_id` 16 位、`cluster_id` 32 位十六进制字符串，`pristine` 表示没有任何 Raft 状态，`addrs` 是该节点配置里排序后的全部 Raft 地址，`member_ids` 是它当前 Raft 成员表里的 ID）。没有 Raft 状态的节点在后台任务里每秒向所有 `partner_addrs` 请求一次 identify，直到自己有了 Raft 状态。启动流程等 leader 30 秒，超时记 ERROR `Raft cluster not ready after 30s` 并继续运行，轮询不停（先记一条 WARN，之后每分钟一条），所以晚到的节点仍能让集群建成，不需要重启；任何时候被拒绝都会让进程退出。规则（`pg-ha-dcs/src/bootstrap.rs` 的 `decide`）：任一应答的地址集合不同、`node_id` 与自己或彼此相同或报出互相冲突的 `cluster_id`，都拒绝并退出；集群已存在而自己不在 `member_ids` 里时，不引导也不退出，进入「等待被加入」（日志给出 `pg-ha-ctl member add` 命令，见运维指南场景 5a）；其余情况下只有 **所有** 对端都应答、都没有 `cluster_id`、都没有 Raft 状态，并且自己的 ID 是最小的节点才继续：它先 `ensure_cluster_id`（生成并 fsync 一条 `Identity` 记录，已有则复用），再用全部 N 个 ID 和地址调用一次 `initialize`。其他节点等待。每个 Raft RPC（`vote`、`append`、`snapshot`、`client-write`）都带 `x-pg-ha-cluster-id`（发送方的 `cluster_id`）和 `x-pg-ha-target-id`（期望的接收方 `node_id`，转发的写请求也一样）。接收方的中间件依次检查：缺少任一个头、目标 ID 不是本节点、`cluster_id` 与本节点的不同、本节点有 Raft 状态却没有 `cluster_id`，都返回 409 并在响应体里写明原因。没有 `cluster_id` 也没有 Raft 状态的节点，在目标 ID 通过之后，把第一个 RPC 的 `cluster_id` 记进自己的 WAL 并 fsync，再交给 openraft；已有 `cluster_id` 的节点不改它。目标 ID 先于采纳，所以丢了数据目录、以新 ID 回来的节点不会采纳 leader 的 `cluster_id`。此外每个 RPC 还带 `x-pg-ha-sender-id`（发送方自己的 `node_id`）。接收方在目标 ID 和 `cluster_id` 通过之后检查它：发送方的 ID 在 DCS 键 `/<namespace>/<scope>/removed_nodes`（值 `{"format_version":1,"ids":["<16 位十六进制>",...]}`，称墓碑）里，就返回 409，响应体以 `node removed:` 开头；每个节点在状态机应用、安装快照、启动时把这个键缓存在内存里，检查不解析 JSON，值损坏时按没有记录处理。缺少 `x-pg-ha-sender-id`（不带这个头的旧版本节点）不被拒绝，只是跳过这一项检查；头不是合法的节点 ID 则返回 400。服务端对这类拒绝记 WARN（与其他拒绝共用每个对端每 30 秒一条的限制）；被拒绝的一方对每个目标每 30 秒最多记一条 WARN，并置位 `raft_removed` 标志，下一次 RPC 被接受时清除。这个键由 `member remove` 写（只有 Raft leader 写：读出值和版本，加入 ID，按版本 CAS 写回，冲突时重读，最多 3 次；值不能按严格格式解析时不覆盖；最多 1000 个 ID，超出丢最旧的）。移除的进度记在无 TTL 的标记键 `/<namespace>/<scope>/membership_change`（`{"format_version":1,"op":"remove","node_id","name","addr","started_at_ms"}`，只由 Raft leader 创建（`prev_exist:false`）和按原值 CAS 删除）。标记存在时，`get_cluster()` 在它返回的内存副本里把该节点（按记录的 `node_id` 匹配，记录没有 `node_id` 时按名字）的 `nosync` 和 `nofailover` 置真，不写回 DCS；quorum 执行器因此像对待运维配置的 `nosync` 一样，先把它移出 V，再经 mark 门放宽 `q`。成员变更代码从不写 `/sync`，Raft 成员表与 V 相互独立。标记值不能解析时不影响任何节点的标签，但所有成员操作都按「有变更在进行」拒绝。移除的顺序：前提检查 → 创建标记 → 等它离开 V（quorum 下还要 `sync.settled`）→ 再检查 → 墓碑 → Raft 成员变更（投票成员 `RemoveVoters`、`retain=false`；learner `RemoveNodes`）→ 删除成员记录 → 删除标记；墓碑写入之后只能向前。目标是 Raft leader 自己时，墓碑会挡住它自己的复制，所以顺序改为：前提 → 标记 → 等待 → 再检查 → 成员变更，然后返回；墓碑、删除记录和标记由新 leader 在重跑或下一次成员操作开始时完成（标记存在、目标已不在成员表、成员表不是联合配置）。被移除的 leader 已应用不含自己的成员表，不会再自荐；它没有 leader 可以转发写入。`/raft/identify` 不检查这些头。服务端对每个对端（按来源 IP）每 30 秒最多记一条拒绝 ERROR；客户端先读 HTTP 状态码，409 记一条带原因的 WARN，其他非 2xx 仍按对端不可达处理。启动时（`main.rs`）：已有 `cluster_id` 的节点向可达的对端请求 identify，`cluster_id` 不同则退出（对端不可达不阻止启动）；成员表里自己的 ID 对应的地址与 `raft.self_addr` 不同则退出。节点 ID 最小只决定谁调用 `initialize`，不决定谁是 leader。成员记录 `members/<name>` 由 `touch_member` 写入时带 `node_id`（16 位十六进制）。
**损坏与读不出的文件**：启动时，JSON 文件存在但读不出或解析失败，WAL 打不开，或数据目录建不出来，都让启动失败，错误里写明文件名；不会把该文件当作不存在、也不会在没有 WAL 的情况下继续运行。缺少文件是正常的（首次启动或还没写过）。WAL 回放时遇到读不出的记录（不完整、magic 错、长度越界、CRC 不符），只在它后面再没有有效记录时才当作崩溃留下的残缺尾部丢弃：崩溃只会损坏最后一次 fsync 之后写入的字节，这些条目从未确认给 Raft。读不出的记录后面还有有效记录，说明损坏在文件中间，启动失败并报出字节偏移，文件保持原样。CRC 正确但内容用不了的记录（未知记录类型、载荷解不开、不在开头的 `Header`）不可能来自残缺写入，同样启动失败。处理见运维「场景 5」。
降级（用旧版本程序读新版本写的文件）不受支持：版本 1 的程序读到版本 2 的 `Header` 时，因版本更新而拒绝启动，不会改写文件。快照里的 `data`（状态机的 JSON 字节）是节点之间传输的内容，没有单独的版本号，它随 `snapshot.json` 的版本一起演进。

**已知限制（崩溃一致性）**：上述文件各自原子写入（临时文件、fsync、rename、目录 fsync），但彼此之间不是一个原子操作。应用日志时先写 `state_machine.json`，再写保存 `last_applied_log` 的 `membership.json`；进程在两次写之间崩溃，只会留下"数据比 `last_applied_log` 新"的状态，重启后 openraft 会重放这些条目，结果不变。反过来（`last_applied_log` 已持久而数据文件没有）只在数据文件的 rename 没有真正落盘时出现，例如目录 fsync 报告成功而 rename 实际没有落盘，此时该条目会在这个节点上丢失。目录 fsync 失败本身会作为写入失败返回（见不变量 P4），不会被忽略。崩溃注入测试（`store/crash_tests.rs`、`raft_dcs/crash_cluster_tests.rs`）覆盖了每个持久化点；这个缺口用一个标记为 `#[ignore]` 的测试保留。

## DCS KV 存储结构

```
/service/{scope}/
├── leader          → "node1"              (TTL 默认 30s，开发集群 Docker 为 15s, CAS 原子操作)
├── members/
│   ├── node1       → {conn_url, api_url, state, role, wal_position, timeline, version, rewind_check, lineage, tags}  (TTL)
│   ├── node2       → {conn_url, api_url, state, role, wal_position, timeline, version, rewind_check, lineage, tags}  (TTL)
│   └── node3       → {conn_url, api_url, state, role, wal_position, timeline, version, rewind_check, lineage, tags}  (TTL)
├── timeline        → {timeline, begin, primary, generation, pending?}  (无 TTL, CAS, 持锁节点写; 见 invariants D6)
├── initialize      → "system_id"          (原子创建, 初始化竞争)
├── config          → {loop_wait, ttl, synchronous_mode, postgresql: {...}}
├── failover        → {leader, candidate, scheduled_at}  (switchover / failover 请求；非空值带集群 ttl，到期自动消失)
├── recovery        → {candidate, lost, snapshot, …}  (pg-ha-ctl recover 写入的一次性授权；只能创建，TTL 等于锁 TTL，见 S7)
├── sync            → {leader, sync_standby, quorum, kind?}  (kind 只在 quorum 模式出现)
├── history         → [{timestamp, event_type, old_leader, new_leader, reason, timeline?, lsn?}]  (无 TTL, CAS, 最多 100 条, 持锁主库在 promote 后的 Hold 周期追加)
├── removed_nodes   → {format_version, ids}  (无 TTL, 墓碑：被移除节点的 node_id，最多 1000 个，只有 Raft leader 写)
└── membership_change → {format_version, op, node_id, name, addr, started_at_ms}  (无 TTL, 移除进行中的标记，只在移除期间存在)
```

**成员变更的键。** `removed_nodes`（墓碑）和 `membership_change`（标记）是 `member remove` 留下的两个键，写入顺序是：标记 → 墓碑 → Raft 成员变更 → 删除标记。节点之间的每个 Raft RPC 带 `x-pg-ha-sender-id` 头（发送方的 `node_id`）：接收方在墓碑里查到它就返回 409（`node removed:`），缺这个头不被拒绝，只是跳过这项检查。被移除的投票成员在自己的墓碑缓存里看到自己的 ID，或被对端按墓碑拒绝时，停止发起 Raft 选举（仍应答投票和复制，因为成员变更提交之前多数派可能需要它的票），否则它不断升高的任期会让其他节点选不出 leader。标记存在时，`get_cluster()` 在内存副本里把目标节点看成 `nosync` 和 `nofailover`，成员变更本身从不写 `/sync`。细节见 [invariants.md](invariants.md) 的 P6、P7 和运维指南「在线移除节点」。
成员记录里的 `tags` 是该节点配置文件 `tags:` 段的原样发布（每次心跳 `touch_member` 写入），对端据此读取 `nofailover`、`failover_priority`、`nosync`、`sync_priority`、`replicatefrom` 等：选举、switchover/failover 候选校验、同步备库选择和 `/cluster` 的级联拓扑都用它。没有 `tags` 键的记录按默认值解析。

## 同步复制数据流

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

Primary 在持有 Leader Lock 时读取动态配置：

- `synchronous_mode="async"`（异步复制，默认）：清空 `synchronous_standby_names`，写空 `/sync`
- `synchronous_mode="sync"`（同步复制，按优先级）：按 `sync_priority` / `nosync` 选出同步备库，设置 `FIRST N (...)`，并写入 `/sync`
- `synchronous_mode="quorum"`（法定人数同步复制）：设置 `ANY N (...)`，`/sync` 带 `kind: quorum`，由 Quorum 执行器维护

取值只接受这三个小写字符串；其它值（包括 `true` / `false`）被拒绝，不会退化成 `async`。

目标值未变化时跳过重复 `ALTER SYSTEM` + reload。`/sync`、`/async` 健康检查读取 `/sync.sync_standby` 判断节点角色。

当前范围：同步复制配置与状态发布已实现；Failover / Switchover 在 `synchronous_mode` 为 `"sync"` 或 `"quorum"` 时强制候选节点属于 DCS `/sync.sync_standby`（[S5](invariants.md)）。`"quorum"` 模式下 `/sync.kind` 为 quorum，选举前还会按投票节点的实时 WAL 位置判断候选是否安全（`ha/vote.rs`）；启用 `quorum` 要求所有节点运行相同版本的 pg-ha。

### Quorum 模式

`"quorum"` 模式下，`/sync` 里是 `kind: quorum`、投票节点集合 V（只含备库）和 `q`；PostgreSQL 里是 `ANY n (V)`。leader 上的 Quorum 执行器（`ha/quorum_sync.rs`）把变更拆成单步写入，并按安全顺序执行，使 `q = |V| − n`：先扩 V 和 `q`，最后才放宽 `q`，而且必须过 `quorum/mark.rs` 的 mark gate。failover 在申请 leader 锁之前要先过一次实时投票：

```mermaid
sequenceDiagram
    participant C as 候选节点
    participant P as 投票节点
    participant D as DCS
    C->>C: 读自己的实时 WAL 位置和 timeline
    C->>P: POST /vote (每个节点 2 秒，整轮 3 秒)
    P->>P: 删除 primary_conninfo，确认 walreceiver 消失，再读实时位置
    P-->>C: timeline, wal_position, pg_in_recovery, fenced
    C->>C: quorum_vote_decision (拒绝或通过)
    C->>D: 申请 leader 锁（投票通过后才做）
    C->>C: pre_promote_sync: ANY n' (V') 并经 SHOW 确认
    C->>C: pg_ctl promote
    C->>D: 下一周期写 /sync (V', q)
```

- 候选节点向每个投票节点发 `POST /vote`。投票节点先停止从旧主复制并确认，再读实时 WAL 位置并应答；没有确认就没有这一票。`POST /vote` 与 `/switchover` 一样受 Basic Auth 保护，且只在没有 leader 锁时处理。每次调用会打开一个超级用户连接，所以与开放的只读端点 `GET /wal` 合计同时最多 8 个，其余返回 503。纯规则是 `quorum.rs` 的 `quorum_vote_decision`。任何失败都是拒绝。
- `pre_promote_sync` 在 `pg_ctl promote` 之前先写入新一任的 `ANY n' (V')`，所以新主不会在更弱的设置下接收写入。失败就不晋升，并把锁还回去。
- 从 async 启用时，先写 `/sync` 的 `(V, q = |V| − n)`，再写 PostgreSQL 的 `ANY n (V)`（#90）。failover 之后，或成员记录已过期的投票节点回来时，`q` 暂时等于 `|V|`，没有节点能赢得投票。主库在这个窗口内丢失，集群就没有主库，也没有任何东西去放宽 `q`。投票节点永久丢失时，`pg-ha-ctl recover` 写一次性的 DCS 键 `/recovery`（只能创建、TTL 等于锁 TTL、任何一次拿到锁都会删除），让被点名的候选在没有被点名投票节点的情况下赢得投票（不变量 [S7](invariants.md)）；它要求所有节点运行相同版本的 pg-ha。运维视角见[运维指南](operations-guide.md#法定人数同步复制quorum)。

## 模块依赖关系

```
pg-ha (binary)
├── pg-ha-core      HA 引擎 + PG 生命周期 + 配置 + 类型
│   ├── ha/             决策循环 (mod / election / commands / …)
│   ├── postgresql.rs   pg_ctl start/stop/promote/rewind/reload
│   ├── bootstrap.rs    initdb / clone / custom bootstrap
│   ├── dynamic_config.rs  GlobalConfig + 变更检测 + patch
│   ├── quorum.rs / quorum/  quorum 投票规则、mark gate、投票轮次
│   ├── live_wal.rs     实时 WAL 位置探测（GET /wal、POST /vote）
│   ├── sync.rs         同步复制管理
│   ├── cascading.rs    级联复制
│   ├── standby_cluster.rs  备库集群
│   ├── watchdog.rs     硬件看门狗
│   └── history.rs      集群历史
├── pg-ha-dcs       Raft 共识 + KV 状态机
│   ├── raft_dcs.rs     DcsAdapter 实现
│   ├── store.rs        Raft 存储 (持久化)
│   ├── state_machine.rs KV + TTL + CAS
│   ├── wal.rs          append-only Raft 日志（raft_log.wal）
│   ├── raft_tls.rs     Raft RPC 的 mTLS 与成员身份校验
│   └── raft_server.rs  HTTP RPC
├── pg-ha-api       REST API (axum)
│   ├── routes/         健康检查 + 管理端点 + /metrics
│   └── state.rs        共享状态 (AppState)
├── pg-ha-proxy     TCP 负载均衡
│   └── proxy.rs        RW/RO 路由 + 主动健康检查
└── pg-ha-ctl       CLI 工具 (clap + reqwest)
```


## TLS 加密通信

Raft RPC 层强制使用 mTLS：加密所有节点间通信，并且握手时只接受证书 SAN 匹配集群成员主机的对端。否则任何能连上 2380 的人都能写入任意 DCS 键（含 leader 锁）、注入日志、用快照替换状态。REST 管理 API 同样支持内建 TLS（`restapi.tls`）：默认不配置时为明文 HTTP（与以往一致，仅在内部网络暴露），配置 `cert` + `key` 后为 HTTPS，再加 `ca_cert` + `require_client_cert: true` 即为 mTLS。REST 的 mTLS 是可选项，Raft 的 mTLS 是强制的，并另有成员身份校验；Raft 建议使用独立 CA 与每节点一份的证书。

```mermaid
flowchart TB
    subgraph External["外部网络"]
        CLIENT[Client]
    end

    subgraph InternalNet["内部集群网络"]
        subgraph Node1["Node 1"]
            API1[REST API :8008 HTTP 默认 / HTTPS 可选]
            RAFT1[Raft RPC :2380 HTTPS/TLS]
        end
        subgraph Node2["Node 2"]
            API2[REST API :8008 HTTP 默认 / HTTPS 可选]
            RAFT2[Raft RPC :2380 HTTPS/TLS]
        end
        subgraph Node3["Node 3"]
            API3[REST API :8008 HTTP 默认 / HTTPS 可选]
            RAFT3[Raft RPC :2380 HTTPS/TLS]
        end
    end

    RAFT1 <-->|mTLS 双向认证| RAFT2
    RAFT2 <-->|mTLS 双向认证| RAFT3
    RAFT1 <-->|mTLS 双向认证| RAFT3

    CLIENT -->|HTTP 默认 / HTTPS 可选| API1
    CLIENT -->|HTTP 默认 / HTTPS 可选| API2
    CLIENT -->|HTTP 默认 / HTTPS 可选| API3
```

**TLS 配置要点：**

| 组件 | 端口 | 协议 | 说明 |
|------|------|------|------|
| Raft RPC | 2380 | HTTPS (TLS 1.2+) | 节点间共识通信，强制 mTLS + 成员 SAN 校验（`allow_insecure_raft: true` 才退回明文，仅限开发） |
| REST API | 8008 | HTTP（默认）/ HTTPS | `restapi.tls` 省略时明文 HTTP；设置 `cert`+`key` 为 HTTPS，加 `ca_cert`+`require_client_cert` 为 mTLS |
| PostgreSQL | 5432 | TCP | PG 原生协议，可独立配置 `ssl` |
| Proxy RW/RO | 6432/6433 | TCP | 透传 PG 连接 |

- 所有 `AppendEntries`、`RequestVote`、`InstallSnapshot` RPC 均通过加密通道传输
- Raft 的 mTLS 始终开启：每个节点验证对端证书链，并要求证书 SAN 匹配当前成员主机（配置列表 ∪ 实时 Raft 成员），防止未授权节点接入或写入集群
- REST API 默认明文 HTTP，仅在内部网络暴露并由 Basic Auth 保护管理端点；需要加密时配置 `restapi.tls` 启用 HTTPS/mTLS。**Basic Auth 凭据只有在启用 REST TLS 后才在传输中受保护**

## 认证与安全

```mermaid
flowchart LR
    subgraph Endpoints["REST API 端点"]
        direction TB
        OPEN[开放端点 无需认证]
        PROTECTED[保护端点 需要认证]
    end

    subgraph OpenEndpoints["健康检查 - 负载均衡器使用"]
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
        GET_WAL["GET /wal（quorum 实时位置，只读）"]
        GET_STANDBY["GET /standby-leader"]
        GET_ROOT["GET / 与 /read-write"]
        GET_SYNC_ALIAS["GET /synchronous"]
        GET_ASYNC_ALIAS["GET /asynchronous"]
    end

    subgraph ProtectedEndpoints["管理操作 - Basic Auth"]
        POST_SWITCHOVER["POST/DELETE /switchover"]
        POST_VOTE["POST /vote（quorum 投票）"]
        POST_FAILOVER["POST /failover"]
        RECOVERY["GET/POST/DELETE /recovery"]
        POST_RESTART["POST /restart"]
        POST_REINIT["POST /reinitialize"]
        CONFIG["GET/PUT/PATCH /config"]
    end

    OPEN --> OpenEndpoints
    PROTECTED --> ProtectedEndpoints
```

**认证机制：**

- **Basic Auth**：配置 `restapi.username` 和 `restapi.password` 后自动启用。只设置其中一个时启动被拒绝（非零退出）
- 认证未配置时，所有端点开放（适用于完全隔离的内网环境）
- 健康检查端点始终开放，供负载均衡器和 TCP Proxy 健康探测使用
- 管理端点（switchover、failover、config 变更等）受 Basic Auth 保护

```yaml
# 配置示例
restapi:
  listen: 0.0.0.0
  port: 8008
  username: admin      # 与 password 一起设置后启用 Basic Auth
  password: s3cr3t     # 管理端点需要此凭证
```

**请求示例：**

```bash
# 健康检查（无需认证）
curl http://localhost:8008/health
curl http://localhost:8008/primary
curl http://localhost:8008/replica

# 管理操作（需要 Basic Auth）
curl -u admin:s3cr3t -X POST http://localhost:8008/switchover \
  -H 'Content-Type: application/json' \
  -d '{"leader": "node1", "candidate": "node2"}'

# 未认证会返回 401
curl -X POST http://localhost:8008/failover
# → {"code": "unauthorized", "message": "Unauthorized", "details": null}
```

> 以上示例是明文 HTTP（未配置 `restapi.tls`）。启用 `restapi.tls` 后改用 `https://`，并用 `--cacert` 信任服务器证书的 CA（mTLS 另加 `--cert` / `--key`）。所有节点的 REST TLS 模式必须一致，不支持混合集群。

## 优雅关停流程

pg-ha 收到第一个 `SIGTERM` 或 `SIGINT` 后调用 `Ha::graceful_shutdown`（`crates/pg-ha-core/src/ha/shutdown.rs`，`src/main.rs` 只调用它）。规则：drain 期间续锁；CHECKPOINT + 停库受 leader 租约限制；停库之后才释放锁；PostgreSQL 还可能可写时绝不带着锁退出。

```mermaid
sequenceDiagram
    participant OS as 操作系统
    participant PGHA as pg-ha Agent
    participant PG as PostgreSQL
    participant DCS as Raft DCS
    participant OTHER as 其他节点

    OS->>PGHA: SIGTERM / SIGINT
    PGHA->>PGHA: HA 循环停止；REST API、Proxy 继续服务
    Note over PGHA: /primary 一律 503，不再启动 PG，管理命令被拒绝
    alt 持锁但租约已到期
        PGHA->>PG: standby.signal + 标记，pg_ctl stop -m immediate
        Note over PGHA: 不 drain、不 CHECKPOINT、不释放锁
    else 租约有效
        loop drain（drain_timeout_secs），每个 loop_wait
            PGHA->>DCS: update_leader（续锁）
            Note over PGHA: 续锁失败：immediate 围栏，不释放锁（pause 下只 WARN）
        end
        par 与最后一次续锁的租约赛跑
            PGHA->>PG: CHECKPOINT（持锁时）
            PGHA->>PG: standby.signal + 标记，pg_ctl stop -m fast
            PGHA->>PG: 失败时再试一次 pg_ctl stop -m immediate
        end
        alt PG 已停
            PGHA->>DCS: delete_leader（CAS，最多等 retry_timeout）
            PGHA->>OS: exit(0)
        else 租约先到期
            PGHA->>PG: standby.signal + 标记，pg_ctl stop -m immediate
            Note over PGHA: 不释放锁，锁按 TTL 过期
            PGHA->>OS: exit(0)
        else PG 可能可写且停不掉
            loop 每个 loop_wait：正常 HA 循环
                PGHA->>DCS: 续锁（持锁时）
                PGHA->>PG: 重试 pg_ctl stop（持锁 -m fast，不持锁 -m immediate）
                Note over PGHA: ERROR：给出手工停库命令；再来的信号只让下一轮立即运行
            end
            Note over PG: 运维手工停库
            PGHA->>DCS: delete_leader
            PGHA->>OS: exit(0)
        end
    end

    Note over OTHER: 锁释放或过期之后
    OTHER->>DCS: attempt_to_acquire_leader()
    OTHER->>OTHER: pg_ctl promote
```

**关键设计决策：**

1. **停库之后才释放锁**：锁一直在本节点手里，直到确认 PostgreSQL 已停。先删锁会让别的节点在本节点还可写时 promote。
2. **drain 期间续锁**：`drain_timeout_secs`（默认 30 秒）长于默认租约（25 秒），不续锁的话锁会在 drain 期间过期。续锁失败就按失去锁围栏（pause 下除外，[W1](invariants.md)）。
3. **收尾受租约限制**：最后一次续锁在 drain 结束时，它的租约（`ttl − safety_margin`）限住 CHECKPOINT 和停库，赛跑方式与 `run_cycle_bounded` 相同。截止时间先到就按租约到期围栏，不释放锁，所以锁过期、别的节点 promote 之前本节点已经不可写（[L5](invariants.md) 时间界）。
4. **fast，失败再 immediate**：`-m fast` 断开客户端、做关机检查点；它失败且 PG 还在跑时再试一次 `-m immediate`。两次都在租约赛跑之内。
5. **停不掉就不退出**：退出后锁会过期，没人再围栏这台可能可写的 PostgreSQL。pg-ha 继续跑正常 HA 循环（续锁、按 `stop_pending` 每轮重试停库；postmaster 对停库请求没有应答时不续锁，锁过期，见 invariants 1a），每轮 ERROR 给出手工停库命令，确认停库后再释放锁退出。再收到 SIGTERM / SIGINT 也不退出。观测在 recovery 的 PostgreSQL 也算可能可写，除非它不持锁且有 `standby.signal`：持锁的 recovery（pg-ha 会 promote 它）和没有 `standby.signal` 的 recovery（`recovery.signal`，结束时自己 promote）停不掉时同样不退出，HA 循环只重试停库，不 promote；关停中不持锁时每轮只再 `-m immediate` 停库，不参选、不跟随。只有不持锁、有 `standby.signal` 的备库停不掉时记 ERROR 后退出。REST API 由单独的任务服务，这段时间一直可用，`/primary` 保持 503。
6. **SIGKILL 不在覆盖范围内**：systemd `TimeoutStopSec` 或 `docker stop -t` 到期后 pg-ha 被杀，上述规则无法执行，所以超时必须大于 drain + CHECKPOINT + 停库的时间（见运维指南）。停主库前先 switchover。

**时间线（默认配置；docker 开发集群 `ttl` 15、`loop_wait` 5）：**

| 阶段 | 耗时 | 说明 |
|------|------|------|
| 信号 | < 1ms | HA 循环停止，`/primary` 变 503 |
| drain | `drain_timeout_secs`（30s） | 只等待，每个 `loop_wait` 续锁 |
| CHECKPOINT + 停库 | 通常数秒，上限 `ttl − safety_margin`（25s，docker 10s） | 超过上限即围栏 |
| 释放锁 | ≤ `retry_timeout` | 只在停库之后 |
| 故障转移 | ≤ `loop_wait` + promote | 其他节点看到 unlocked 后选举、promote |
| **写不可用合计** | **约 30-45s** | 从信号到新 Primary 就绪；先 switchover 可避免 |

## 日志系统

pg-ha 使用 `tracing` + `tracing-subscriber` 提供 text/json 双模式日志输出。

**日志模式切换：**

| 环境变量 | 值 | 效果 |
|---------|---|------|
| `PG_HA_LOG_FORMAT` | `text`（默认） | 人类可读的彩色日志 |
| `PG_HA_LOG_FORMAT` | `json` | 结构化 JSON 日志（生产推荐） |
| `RUST_LOG` | tracing 过滤表达式 | 控制日志级别和模块过滤；程序总会再追加内置指令，见下 |

**Text 模式示例（默认，节点 node2 启动后的真实输出节选，已去掉终端颜色码）：**

```
2026-11-29T10:35:07.631869Z  INFO pg_ha: Starting pg-ha agent name=node2 scope=test-cluster
2026-11-29T10:35:10.655761Z  INFO pg_ha: REST API listening (HTTP) api_addr=0.0.0.0:8008
2026-11-29T10:35:11.910977Z  INFO pg_ha_dcs::raft_dcs: Acquired leader lock node=node2
2026-11-29T10:35:15.492672Z  INFO pg_ha: Leader: no action. I am (node2), the leader with the lock
```

**JSON 模式示例（`PG_HA_LOG_FORMAT=json`，开发镜像的真实输出节选；事件字段在 `fields` 里）：**

```json
{"timestamp":"2026-11-29T10:42:28.261525Z","level":"INFO","fields":{"message":"Starting pg-ha agent","name":"node4","scope":"test-cluster"},"target":"pg_ha"}
{"timestamp":"2026-11-29T10:42:28.261587Z","level":"INFO","fields":{"message":"Raft node identity","node_id":"79c478aeebe1c6cb","cluster_id":"fa89b9b90bc5fd0dd3b848f8ae2fe762","self_addr":"node4:2380"},"target":"pg_ha"}
{"timestamp":"2026-11-29T10:42:28.261661Z","level":"INFO","fields":{"message":"Raft storage: persistent mode","dir":"\"/var/lib/pg-ha/raft\""},"target":"pg_ha_dcs::raft_dcs"}
```

**RUST_LOG 环境变量控制：**

```bash
# 内置指令（程序总是追加，不用自己设置）
RUST_LOG="pg_ha=info,openraft::replication=off"

# 调试 HA 决策循环
RUST_LOG="pg_ha_core::ha=debug,pg_ha=info"

# 调试 Raft 共识
RUST_LOG="pg_ha_dcs=debug,openraft=debug,pg_ha=info"

# 调试网络通信
RUST_LOG="pg_ha_dcs::network=trace,pg_ha=info"

# 全部 trace（大量输出，仅调试用）：只放开 openraft、hyper 等第三方 crate；
# pg-ha 自己的目标仍被内置的 pg_ha=info 限制，要看它们的 debug 用上面更具体的目标
RUST_LOG="trace"
```

**日志格式优先级：**

1. 环境变量 `PG_HA_LOG_FORMAT` 覆盖 YAML 的 `log_format`
2. `RUST_LOG` 先被解析，然后程序追加内置指令 `pg_ha=info` 和 `openraft::replication=off`（抑制高频复制日志）。同一目标的指令后写的替换先写的，所以 `RUST_LOG` 里的 `pg_ha=...`、`openraft::replication=...` 无效（例如 `RUST_LOG=off` 仍会输出 `pg_ha` 的 INFO）。`pg_ha` 作为前缀同时匹配 `pg_ha_core`、`pg_ha_dcs`、`pg_ha_api`、`pg_ha_proxy`；更具体的指令（如 `pg_ha_core::ha=debug`）优先，所以用它们调高或调低某个模块
3. `RUST_LOG` 未设置时只有这两条内置指令（加上默认的 ERROR 级别，作用于其它 crate）
