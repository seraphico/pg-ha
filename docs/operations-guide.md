# pg-ha 运维指南

[English](en/operations-guide.md)

## 集群状态检查

### 集群总览

```bash
# 集群拓扑：每个成员的角色和复制上游（不是完整成员对象）
curl -s http://localhost:8008/cluster | jq .
```

响应来自 `CascadeManager::build_cascade_topology`。角色是小写（`primary` / `replica` / `standby_leader`），与 `/node` 和健康检查响应体里的 `role` 是同一套字符串。Primary 的 `upstream` 为 `null`。每个成员总有 `replicatefrom`：带 `tags.replicatefrom` 的副本是该标签的值，其余为 `null`；上游不健康时 `upstream` 回退到当前 leader。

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
  "recovery": null,
  "membership": null
}
```
`/cluster` 另有四个字段：`sync`（每次请求都重新读 DCS `/sync`）、`election`（见「Replica 检查」）`recovery`（未过期的 quorum 恢复授权，见 `pg-ha-ctl recover`；没有授权时为 `null`）和 `membership`（Raft 成员表，见「在线添加节点」；DCS 没有成员表时为 `null`）。DCS 读失败时 `/cluster` 返回 503 和错误对象（`code` 为 `dcs_unavailable`），不再返回集群内容，客户端因此能区分「DCS 读不到」和「集群为空」。没有 DCS 句柄时（不是正常部署）仍返回 200 和空的 `members`。`sync` 的例子：
```json
"sync": {"kind": "quorum", "voters": ["node2", "node3"], "quorum": 2, "n": 1, "settled": false}
```
- `kind`：`"priority"` 或 `"quorum"`，和 `synchronous_mode` 的 `"sync"` / `"quorum"` 对应。没有 `/sync` 时整个 `sync` 为 `null`。
- `voters`：`/sync` 里的名字（quorum 模式下是投票节点 V，不含 leader）。
- `quorum`：`q`，即 `/sync.quorum`。`priority` 时为 `null`（该字段在 Priority 下是历史遗留，不起作用）。
- `n`：PostgreSQL 实际生效的 `ANY n`（leader 的 Quorum 执行器上一轮从 `SHOW synchronous_standby_names` 读到）。**只有 leader 节点的 `/cluster` 有这个值**，其它节点、`priority`、leader 还没读过 SHOW 时为 `null`。
- `settled`：`q == |voters| - n`，且 `n >= 1`（有投票节点而 `n` 还是 0，说明 PostgreSQL 还没切到 `ANY`，也算未就绪）。`false` 而 `n` 仍为 0 表示 PostgreSQL 还没切到 `ANY`（刚启用 quorum 时），`/sync` 里已经是低的 `q`，候选能赢得投票；`false` 而 `n >= 1` 表示 `q` 还没放宽，此时没有候选能赢得投票（见「同步复制」的已知限制）。`n` 未知时为 `null`。只有 leader 会读 `n`，所以其它节点和没有 leader 的集群上 `settled` 都是 `null`，要自己比较 `quorum` 和 `voters` 的个数。
脚本要等 quorum 就绪，就轮询 leader 的 `/cluster`，直到 `sync.settled` 为 `true`。
`membership` 是 Raft 成员表：`raft_leader`（leader 的 `node_id`）、`voters` 和 `learners`（`node_id` 列表）、`joint`（是否处于联合配置）、`nodes`、`change` 和 `notices`。`nodes` 的每一项有 `node_id`、`addr`、`name`（该节点成员记录里的名字，还没有记录时为 `null`）、`role`（`voter` 或 `learner`）、`caught_up` 和 `lag_entries`；后两项只有 Raft leader 知道，其它节点上为 `null`。`change` 在联合配置（提升停在中途）时是 `{"op":"promote","node_id":…,"name":…,"phase":"joint"}`，其它时候为 `null`。`notices` 目前可能含 `even_voter_count`（投票成员数为偶数）。`pg-ha-ctl member list` 把它画成表。
节点自己的运行状态、timeline、WAL、lag、暂停和待重启标志在 **本节点** 的 `/node` 上，不在 `/cluster` 里：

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

`timeline`、`wal_position`、`replication_lag_bytes` 由 HA 循环每个 cycle 更新。`wal_position` 是 `%X/%X` 形式的字符串（`pg_lsn` 写法），未知时为 `null`。`replication_lag_bytes`（字节）= leader 最后发布的 `wal_position` 减本节点的 `wal_position`，最小为 0；主库为 0。副本没有 leader 记录、任一侧位置缺失、或 PostgreSQL 未运行时为 `null`（未知，不是 0），`timeline` 在 PostgreSQL 未运行时同样为 `null`。注意：leader 的位置每个 `loop_wait` 才刷新一次，写入很重时 lag 偏小，最多约少一个 `loop_wait` 的 WAL；它衡量副本已**收到**的 WAL（`max(receive, replay)`），不是已应用的。

所有接口返回的 `role` / `state` 都是小写（多个单词用 snake_case，如 `standby_leader`），`/node`、`/cluster`、`/health` 等的响应体和 `/metrics` 标签用同一套字符串。旧版本的 `/patroni` 返回 `Primary`、`Replica`、`Running` 这类首字母大写的写法；这是破坏性变更，依赖旧写法的外部脚本需要改成小写。

健康检查（`/primary`、`/replica`、`/health`、`/liveness`、`/standby-leader`、`/sync`、`/async`、`/cluster`、`/node`、`/metrics`、`/history`）和 `/wal`（quorum 投票时节点之间读取的实时 WAL 位置，见「法定人数同步复制」）不要求认证。`/switchover`（含 `DELETE`）、`/failover`、`/restart`、`POST /cluster/restart`（`pg-ha-ctl restart --pending`）、`/reinitialize`、`/config`、`/recovery`（`GET` / `POST` / `DELETE`，`pg-ha-ctl recover` 使用）、`POST /member`（`pg-ha-ctl member add` 使用）、`POST /member/{node_id}/promote`（`pg-ha-ctl member promote`）、`DELETE /member/{node_id}`（`pg-ha-ctl member remove`）、`DELETE /membership/change`（`pg-ha-ctl member cancel`）以及 `POST /vote`（quorum 投票请求，节点之间用本节点的 REST 凭据发送）在 YAML 里设置了 `restapi.username` 和 `restapi.password` 时要求 HTTP Basic Auth（REST 开启 mTLS 时还要求客户端证书）。只设置其中一个时启动被拒绝。`/` 和 `/read-write` 是 `/primary` 的别名。Docker 入口默认用户名 `admin`、密码 `secret`。

> **TLS / HTTPS**：下面的示例用 `http://`，是 REST API 的默认明文形态。配置了 `restapi.tls`（`cert` + `key`）后，REST API 改为 HTTPS，所有示例请把 `http://` 换成 `https://`，并用 `--cacert <ca.crt>` 提供信任根；开启 mTLS（`require_client_cert: true`）时还需 `--cert <client.crt> --key <client.key>`。代理探活 `/primary` 和 `/replica` 使用同一套材料：HTTPS 时信任 `ca_cert`，mTLS 时出示本节点自己的服务端证书。**Basic Auth 凭据只有在启用 TLS 后才在传输中受保护**——明文 HTTP 下凭据与管理命令都以明文传输，生产环境请为 REST API 启用 TLS（配置见部署指南的「REST API TLS / mTLS」）。

### REST 错误响应

**破坏性变更。** 所有 REST 错误（4xx 和 5xx）统一为同一种响应体，三个键总是出现：
```json
{"code": "dcs_unavailable", "message": "DCS not available", "details": null}
```
- `code` 是下表里固定的 snake_case 字符串，脚本应该按它判断。以后可能新增 code，已有 code 的含义不变。`message` 给人看，版本之间可能变。`details` 是带结构化数据的对象，或 `null`。
- 它取代了原来的 `{"error": "..."}`（`/config`、`/wal`、`/vote`、`/history`、`401`）和 `{"status": "rejected" | "error", "message": "..."}`（管理命令），以及未知路由（`404`）、方法不对（`405`）、请求体格式错误或 `/replica?lag=` 取值错误时的空响应体或纯文本。管理命令的成功响应见下面「REST 响应形状」。
- 健康检查（`/primary`、`/`、`/read-write`、`/replica`、`/health`、`/liveness`、`/standby-leader`、`/sync`、`/synchronous`、`/async`、`/asynchronous`）的 `503` 不是错误，响应体是下面「REST 响应形状」里的固定形状。`401` 仍带 `WWW-Authenticate: Basic realm="pg-ha"` 头。
- HTTP 状态码遵守 RFC 9110。除下表注明的以外都与之前一致。

| `code` | HTTP | 含义 |
|---|---|---|
| `unauthorized` | 401 | 没有 Basic Auth 凭据或凭据错误 |
| `invalid_request` | 400（JSON 解析器还会给 415、422） | 请求体不是合法 JSON、Content-Type 不对、字段类型错或有未知字段、`/replica?lag=` 取值错，或校验失败（`POST /recovery` 的名字和 digest） |
| `not_found` | 404 | 未知路由 |
| `method_not_allowed` | 405 | 该路由不接受这个方法 |
| `invalid_config` | 400 | `PUT` / `PATCH /config` 的内容不能作为配置使用 |
| `pg_parameter_rejected` | 400 | `PUT` / `PATCH /config` 新增或修改的 `postgresql.parameters` 条目名字不合法，或是 pg-ha 自己管理的设置 |
| `lease_timing_rejected` | 400 | 对 `ttl` / `loop_wait` / `retry_timeout` 的修改违反租约时间约束 |
| `stored_config_invalid` | `PATCH /config` 为 409，`GET /config` 为 500 | DCS 里存的 `/config` 文档不是合法配置（不是 JSON，或是 JSON 但解析不成配置，`GET` 以前会原样返回这种文档）；用 `PUT /config` 修复 |
| `command_rejected` | 409 | HA 循环拒绝了命令（候选不合格、switchover 把当前 leader 指定为候选、没有 leader、`POST /recovery` 时状态已变等）。被拒绝的 `POST /recovery` 在 `details` 里带恢复评估（与 `GET /recovery` 同形状） |
| `command_failed` | 500 | HA 循环执行了命令但失败（例如停库没有完成） |
| `leader_lock_held` | 409 | leader 锁被持有时调用 `POST /vote` |
| `write_conflict` | 409 | `PUT` / `PATCH /config`：`/config` 在请求读取之后又被别的请求改过，服务端重读并重试 5 次（共约 0.4 秒）仍然冲突，什么也没写；重新发送同一个请求即可 |
| `dcs_unavailable` | 503 | 没有 DCS，或 DCS 读写失败（`/config` 的状态码从 500 改为 503） |
| `ha_loop_unavailable` | 503 | 命令通道不存在、已关闭或没有回复（通道已关闭时状态码从 500 改为 503） |
| `busy` | 503 | `GET /wal` 或 `POST /vote`：并发调用过多 |
| `timeout` | 503 | `GET /wal` 读取或 `POST /vote` 围栏超时 |
| `wal_unavailable` | 503 | `GET /wal` 或 `POST /vote`：探测或围栏不可用或失败，或 timeline 未知 |
| `internal` | 500 | 意外的服务端错误，例如 `GET /recovery` 没有从 HA 循环拿到评估 |
| `member_change_refused` | 409 | `POST /member`、`POST /member/{node_id}/promote`、`DELETE /member/{node_id}`：当前状态不允许改变成员表；`details.reason` 是 `change_in_progress`、`voter_offline`、`voter_not_caught_up`、`no_primary`、`cluster_paused`、`recovery_grant_active`、`switchover_pending`、`sync_not_settled`、`member_limit`（只对添加）、`learner_not_caught_up`（只对提升，带 `details.lag_entries`）、`target_holds_leader_lock`、`target_is_sync_leader`、`cascade_source`、`sync_would_degrade` 或 `would_leave_no_voters`（后五个只对移除）之一 |
| `member_not_found` | 404 | `POST /member/{node_id}/promote`、`DELETE /member/{node_id}`：节点不在 Raft 成员表里（移除时也不在已移除节点记录里）（`details.reason` 为 `not_a_member`）；`DELETE /membership/change`：没有可取消的变更（`details.reason` 为 `no_change`） |
| `membership_joint` | 503 | 提升停在联合配置；`details.joint_voters` 是两组投票成员的 `node_id`。重新执行同一条 `member promote` 完成它，或用 `member cancel` 回滚 |
| `change_past_point_of_no_return` | 409 | `DELETE /membership/change`：联合配置涉及已被移除的节点，或移除已写入墓碑（或成员表已改），只能向前完成，不能回滚 |
| `node_removed` | 409 | 成员操作发给了一个已被移除的节点：它的请求被集群按墓碑拒绝。换一个节点执行 |
| `member_conflict` | 409 | `POST /member`：id、地址或名字与现有成员冲突；`details.reason` 是 `node_id_removed`、`node_id_in_use`、`addr_in_use` 或 `name_in_use`；`DELETE /member/{node_id}`：`name` 与节点成员记录里的名字不同（`details.reason` 为 `name`） |
| `joiner_mismatch` | 409 | `POST /member`：地址上的节点应答了，但与请求不符；`details.reason` 是 `node_id`、`name`、`other_cluster` 或 `not_pristine` |
| `joiner_unreachable` | 502 | `POST /member`：地址上的节点没有应答，或应答不是 pg-ha 的 identify 格式；`details.addr` 是被访问的地址 |
| `no_raft_leader` | 503 | `POST /member`、`POST /member/{node_id}/promote`、`DELETE /member/{node_id}`、`DELETE /membership/change`：5 秒内没有 Raft leader |
| `raft_unavailable` | 503 | `POST /member`、`POST /member/{node_id}/promote`、`DELETE /member/{node_id}`、`DELETE /membership/change`：连不上 Raft leader，或 leader 没有在时限内完成（转发的移除最长等 60 秒，其他 15 秒；墓碑写入一直冲突时 `details.reason` 为 `write_conflict`）。重新执行同一条命令是安全的（提升如果停在了联合配置，会先报告 `membership_joint`） |
Basic Auth 现在用常量时间比较用户名和密码。没有文档说明的 `Authorization: Bearer <base64(user:password)>` 写法已删除，请用 `Authorization: Basic <base64(user:password)>`（`curl -u`、`pg-ha-ctl --username` 和节点之间的投票调用本来就是这种写法）。

### REST 响应形状

**破坏性变更（v0.2.0）。** 健康检查、`/node`、`/cluster`、`/history`、管理命令、`/recovery` 和 `/config` 的响应体现在是固定形状：键总是齐全，没有值时是 `null`，不会省略键。脚本可以直接按键取值。

- `/patroni` 已删除，没有别名，请求它得到 `404` 错误对象。改用 `/node`。
- 字段改名：`/node` 的 `replication_lag` 改为 `replication_lag_bytes`；健康检查里的 `lag` 改为 `replication_lag_bytes`；`/replica?lag=N` 的上限在 `lag_limit_bytes` 里回显（原来的 `max_lag`）。
- 节点身份（v0.2.1 新增，向后兼容：只加键）：`/node` 有 `node_id`（16 位小写十六进制）和 `cluster_id`（32 位小写十六进制，节点加入集群之前为 `null`）；`/cluster` 顶层有 `cluster_id`，每个成员有 `node_id`（成员记录里没有时为 `null`，例如旧版本节点）。id 是十六进制**字符串**，不是数字：大于 2^53 的整数在 JSON 解析器里会丢失精度。`/node` 和 `/cluster` 不要求认证，id 不是凭据。`pg-ha-ctl list` 多一列 `Node ID`。
- Raft 角色（只加键）：`/node` 有 `raft_role`：`leader`、`follower`（投票成员）或 `learner`；节点不在任何 Raft 成员表里时为 `null`（例如数据目录丢失后正在等待被加入的节点，见场景 5a）。
- LSN 是字符串，写法与 PostgreSQL 的 `pg_lsn` 一致（`%X/%X`，大写十六进制，如 `"0/3039"`），未知时为 `null`。适用于 `/node` 和健康检查的 `wal_position`，`/history` 的 `lsn`，以及 `/wal` 和 `/vote` 的 `wal_position` 与 `timeline_history[].switchpoint`。
- **节点之间的协议（`GET /wal`、`POST /vote`）也变了**：两者的 200 响应是同一个固定形状（见下面「`GET /wal`」），`wal_position` 和 `switchpoint` 从数字变成 LSN 字符串，`/vote` 新增 `pg_ha_version` 和 `timeline_history`，`/wal` 新增 `fenced`（`false`）。读取方只接受新形状，不同时接受数字和字符串：拿到数字或不合法 LSN 的响应按坏响应处理，这一票不计（fail closed）。**所以混合版本的集群无法进行 quorum 选举**：v0.2.0 的候选节点读不懂旧版本节点的应答，旧版本候选节点也读不懂新版本的应答。所有节点必须运行相同版本，一起停、一起启动，不能滚动升级。
- `/history` 的 `timestamp` 是 RFC 3339 UTC 字符串（如 `2026-11-26T06:20:29Z`），不再是 Unix 秒数。DCS 里存的历史记录格式不变。
- `/cluster` 的 `recovery.expires_in_s` 改为 `expires_in_ms`，单位毫秒；`GET /recovery` 对同一个授权也用 `expires_in_ms`。`/cluster` 的每个成员总有 `replicatefrom`，`election` 总有 `hint`，`recovery` 总是存在（没有授权时为 `null`）。
- 11 条健康检查（`/primary`、`/`、`/read-write`、`/replica`、`/health`、`/liveness`、`/standby-leader`、`/sync`、`/synchronous`、`/async`、`/asynchronous`）用同一个响应体，200 和 503 形状相同：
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

`name`、`role`、`state` 取自本节点的当前状态（`role`、`state` 是小写字符串）。`timeline` 是数字或 `null`，`wal_position` 是字符串或 `null`，`replication_lag_bytes` 的含义见上文，未知时为 `null`（仍可能是 200）。`lag_limit_bytes` 只有 `/replica?lag=N` 带了参数才有值。`reason` 在 200 时为 `null`，503 时是下表里固定的代码，脚本应该按它判断；以后可能新增代码，已有代码的含义不变。同一路由按表中顺序检查，先匹配的先返回。

| 路由 | 503 的 `reason`（按检查顺序） |
|---|---|
| `/primary`、`/`、`/read-write` | `ha_loop_stalled`、`pg_not_running`、`pg_not_ready`、`shutting_down`（关停期间）、`not_primary`（没有 leader 锁、角色不是 primary，或观测到在恢复中或未知） |
| `/replica` | `ha_loop_stalled`、`insufficient_parameters`、`replay_stuck`、`pg_not_running`、`pg_not_ready`、`not_replica`、`rewind_check_pending`、`leaderless_stuck`、`noloadbalance`（标签）、`lag_exceeds_threshold`（`?lag=N` 且已知 lag 大于 N） |
| `/health` | `pg_not_running` |
| `/liveness` | `ha_loop_stalled`（HA 循环在 `ttl` 内没有运行） |
| `/standby-leader` | `ha_loop_stalled`、`not_standby_leader` |
| `/sync`、`/synchronous` | `ha_loop_stalled`、`insufficient_parameters`、`replay_stuck`、`pg_not_running`、`pg_not_ready`、`not_replica`、`rewind_check_pending`、`leaderless_stuck`、`not_sync_standby` |
| `/async`、`/asynchronous` | `ha_loop_stalled`、`insufficient_parameters`、`replay_stuck`、`pg_not_running`、`pg_not_ready`、`not_replica`、`rewind_check_pending`、`leaderless_stuck`、`is_sync_standby` |

`ha_loop_stalled` 表示这个节点的 HA 循环在 `ttl` 内没有运行，判定与 `/liveness` 完全相同；除 `/health`、`/liveness`、`/node`、`/cluster` 外的角色检查都先判这一条，不再用循环停止前发布的旧状态回答 200（负载均衡器看到 503，不再把读写请求发给一个 PostgreSQL 已经无应答的节点）。`insufficient_parameters` 表示这个备库上的 PostgreSQL 没有运行，因为 `max_connections`、`max_prepared_transactions`、`max_locks_per_transaction`、`max_wal_senders`、`max_worker_processes` 之一在本节点比主库低，而且没有任何一次启动能把它调高（见「场景 9」）；它排在 `replay_stuck` 和 `pg_not_running` 之前，因为它指明了原因，`/node` 会写出下一步。`replay_stuck` 表示这个备库已收到但没有重放的 WAL，重放位置在卡住判定时限内没有前进（见「Replica 检查」）；它排在 `pg_not_ready` 之前，因为卡住的节点对外是 `unknown`。`pg_not_running` 表示 PostgreSQL 进程没有运行；`pg_not_ready` 表示进程在运行，但 `state` 不是 `running`（正在启动，或 pg-ha 无法确认它的状态），这时 `/health` 仍是 200。
没有 DCS 句柄或读 DCS 失败时，`/sync` 总是 503（`not_sync_standby`），`/async` 仍可能是 200（现有行为，对 `/sync` 保持 fail-closed）。

#### 管理命令

成功响应固定为 `{"message": "..."}`，不再有 `status` 和 `assessment` 键。错误是上面的错误对象。状态码遵守 RFC 9110：回复之后工作才完成的是 `202 Accepted`，回复时已经完成的是 `200 OK`。

| 请求 | 成功 | 回复时的状态 |
|---|---|---|
| `POST /switchover` | 202 | 旧主库已停库并释放 leader 锁；候选还没有晋升 |
| `POST /failover` | 202 | failover 请求已写入 DCS |
| `POST /reinitialize` | 202 | 数据目录已删除；下一个 HA 循环再 clone。PostgreSQL 在运行却停不掉（或 `postmaster.pid` 仍指向存活的 postgres）时返回错误，数据目录保留 |
| `POST /restart` | 200 | PostgreSQL 已停止并重新启动（持锁节点全程续锁，不会发生故障转移） |
| `POST /cluster/restart` | 202 | 滚动重启的计划已写入 DCS，在后台运行；没有要重启的节点时返回 200，`dry_run` 只返回计划（见「集群级滚动重启」） |
| `DELETE /switchover` | 200 | 已完成 |
| `POST /recovery`、`DELETE /recovery` | 200 | DCS 写入已完成 |

被拒绝的命令是 `409 command_rejected`，请求不合法是 `400`，执行了但失败是 `500 command_failed`。`POST /switchover` 把当前 leader 指定为候选（`leader` = `candidate` = 本节点，或只有 `candidate` = 本节点）时返回 409；以前的版本会接受它，并在没有指定接任者的情况下释放 leader 锁。

#### `/recovery`

`GET /recovery`（200）直接返回评估对象。九个键总是出现，当前 outcome 没有的键为 `null`：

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

| `outcome` | `candidate` | `lost`、`risk`、`digest` | `reason` |
|---|---|---|---|
| `nothing_to_do`、`blocked` | `null` | `null` | 字符串 |
| `will_heal` | 字符串 | `null` | 字符串 |
| `needs_acceptance` | 字符串 | 有值 | `null` |

`voters[].lsn` 是 LSN 字符串或 `null`，`quorum` 是数字或 `null`，`grant` 是 `null` 或 `{"candidate", "lost", "expires_in_ms", "current"}`（`expires_in_ms` 原来是 `expires_in_s`）。digest 的算法不变。`POST /recovery`（200）返回 `{"message": "...", "candidate": "node1"}`（原来把评估放在 `assessment` 里）；`DELETE /recovery`（200）返回 `{"message": "..."}`。被拒绝的 `POST /recovery`（409）在 `details` 里带评估。

#### `/config`

`GET /config` 和 `PUT`、`PATCH /config` 的 `200` 响应用同一个响应体：下面的键总是出现，没有设置的键为 `null`（与 `PATCH` 里 `null` 表示删除该键的含义一致）。键名与 YAML 配置键一一对应，所以 `ttl`、`loop_wait`、`retry_timeout` 仍以秒为单位，不加单位后缀。`postgresql` 是 `null` 或 `{"parameters": {...}}`（parameters 是你自己的参数表），`standby_cluster` 是 `null` 或带 `host`、`port`、`primary_slot_name`、`restore_command`、`create_replica_methods` 的对象。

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

**把 GET 的响应体原样 `PUT` 回去时**，值为 `null` 的 `synchronous_mode` 要先删掉（或写成明确的 `"async"`、`"sync"`、`"quorum"`），否则返回 `400 invalid_config`。`PUT` 和 `PATCH` 都拒绝显式的 `synchronous_mode: null`：`null` 会被悄悄当成 async，等于不报错地关掉同步复制。其他键的 `null` 可以原样 `PUT`；`PATCH` 里 `null` 表示删除该键，其他键的用法不变，`synchronous_mode` 在 `PATCH` 里要删除时同样不能写 `null`。

只改了 API 的输出：DCS 里存的文档格式不变（没有设置的键不出现），`PATCH` 的语义不变。存储的文档是 JSON 但不是合法配置时，`GET` 不再原样返回，而是 `500 stored_config_invalid`（用 `PUT /config` 修复）。

### Primary 检查

```bash
# 返回 200 表示该节点是 Primary 且持有 Leader Lock
curl -s -o /dev/null -w "%{http_code}" http://localhost:8008/primary
# 200 → Primary, 503 → 不是 Primary

# 带详情（固定形状的响应体，见「REST 响应形状」）
curl -s http://localhost:8008/primary | jq .
```

### Replica 检查

```bash
# 返回 200 表示该节点是健康的 Replica
curl -s -o /dev/null -w "%{http_code}" http://localhost:8008/replica
# 200 → 健康 Replica, 503 → 不是 Replica、不健康，或带 noloadbalance 标签（"reason": "noloadbalance"）

# 带 lag 阈值检查（单位：字节）
curl -s http://localhost:8008/replica?lag=1048576 | jq .
# 已知 lag 超过 1MB 时返回 503
# lag 未知（没有 leader 记录或位置缺失，如 failover 期间）时仍返回 200，响应里 "replication_lag_bytes": null（fail-open）
```
**集群没有 leader 且选举卡住时**，`/replica` 返回 503，响应里带 `"reason": "leaderless_stuck"`，代理会把这个节点移出只读池。普通 failover 期间（leader 锁缺失几秒）`/replica` 保持 200，不会出现这个原因。`/sync` 和 `/async` 在这种状态下同样以 `leaderless_stuck` 返回 503。只有下面三种情况之一才算卡住：

- 集群没有 leader 已经满一个锁 `ttl`；
- 本节点作为候选连续两次投票被拒绝（`InsufficientVotes`、`HigherTimeline`、`BehindPeer`；对方是可写主库这类等一等就会好的拒绝不算）；
- DCS 连续读失败满一个 `ttl`（只失败一次不算）。

出现新的 leader 后下一个周期（最多 `loop_wait`）就清除，`/replica` 恢复 200。`/primary` 和 `/health` 不受影响。`GET /cluster` 里的 `election` 对象给出这个节点的判断：`stalled`（本节点最近两次投票都被拒绝）、`leaderless_stuck`（上面三种情况之一），`hint` 卡住时值为 `pg-ha-ctl recover`，否则为 `null`，指向本指南「场景 4b」的恢复流程（`recover` 不带参数只读）。

**备库的重放卡住时**，`/replica`、`/sync` 和 `/async` 返回 503，`"reason": "replay_stuck"`；`/node` 显示 `"replay_stuck": true` 和 `"state": "unknown"`，`wal_position` 为 `null`，`pg_ha_replay_stuck` 为 1，`GET /wal` 和 `POST /vote` 返回 503。该节点的成员记录里不再发布 WAL 位置，对外是 `unknown`，不能赢得选举（即使它是唯一候选），也不算 quorum 投票节点。没有这条规则时，一个已停止重放但仍在接收 WAL 的备库会发布 `max(receive, replay)`，可能赢得选举；提升后恢复在重放停下的位置结束，旧主库在重放点和已收到位置之间已确认的提交就丢了。

备库同时满足下面三条才算卡住：

- `pg_last_wal_receive_lsn()` 和接收进程的 `flushed_lsn` 中较大的一个，高于 `pg_last_wal_replay_lsn()`；
- `pg_last_wal_replay_lsn()` 在判定时限 `max(60 s, 3 x ttl)` 内没有变化（单调时钟计时，且每次采样时已收到的 WAL 都在它前面）；`ttl` 的倍数保证一次正常 failover（锁在一个 `ttl` 后过期）不会碰到这个时限；
- `recovery_min_apply_delay` 为 0。

有没有 WAL 接收进程不影响判定；重放被暂停（`pg_wal_replay_pause()`，或 PostgreSQL 14+ 因参数不足而暂停）也不能豁免。一旦判定为卡住，状态一直保持，直到重放位置变化、PostgreSQL 重启、节点离开恢复状态，或设置了应用延迟。空闲备库（`receive == replay`）、已断开但已追平的备库、`recovery_min_apply_delay > 0` 的备库和刚重启的备库都不算卡住。判定偏保守：恢复冲突让重放停滞超过时限也算卡住，这只会让节点多拒绝。常见原因：

1. 本地 WAL 与主库不一致（在同一 timeline 上本地写了 checkpoint、坏记录、CRC 错误）：startup 进程停在坏记录上。
2. `pg_wal` 的文件在服务运行或重启时被删除、截断或损坏。
3. startup 进程挂起或极慢（存储 I/O 阻塞、磁盘写满、文件系统冻结）。
4. 重放被运维暂停，或 PostgreSQL 14+ 重放了把某个参数提高到超过本备库设置的 `PARAMETER_CHANGE` 记录后自己暂停（`recovery has paused`、`hot standby is not possible because of insufficient parameter settings`）。
5. 与长查询的恢复冲突（`max_standby_streaming_delay` 很大或为 `-1`）。
6. 主库崩溃后，已收到的 WAL 末尾有一条不完整的记录。

处理办法见「场景 8」。

### 同步 / 异步备库检查

启用同步复制后，可用以下端点区分同步备库与异步备库（依据 DCS `/sync` 名单）：

```bash
# 同步备库：健康 Replica 且在 /sync.sync_standby 名单中 → 200
curl -s -o /dev/null -w "%{http_code}" http://localhost:8008/sync
# 别名: /synchronous

# 异步备库：健康 Replica 且不在同步名单中 → 200
curl -s -o /dev/null -w "%{http_code}" http://localhost:8008/async
# 别名: /asynchronous
```

未启用同步复制、或 `/sync` 为空时：所有健康 Replica 对 `/async` 返回 200，对 `/sync` 返回 503。Primary 对两者都返回 503。

### 健康检查

```bash
# PostgreSQL 是否运行中
curl -s http://localhost:8008/health | jq .

# Liveness（HA Loop 是否在 TTL 内执行过）
curl -s -o /dev/null -w "%{http_code}" http://localhost:8008/liveness

# 节点完整状态
curl -s http://localhost:8008/node | jq .
```

### Prometheus 指标

```bash
curl -s http://localhost:8008/metrics
```

输出（`pg_ha_replication_lag_bytes` 和 `pg_ha_timeline` 的值未知时，对应样本行不输出，只保留 HELP/TYPE 行：PostgreSQL 未运行时没有 timeline，副本没有 leader 记录或位置缺失时没有 lag）：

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

Failsafe 在 pg-ha 的内嵌 RaftDcs 下不适用，已移除，因此没有 `pg_ha_failsafe_active` 指标。无法到达共识的场景由租约到期 fencing（见 [invariants.md](invariants.md) L5 /「租约到期围栏」）处理。见 [TODO #4](TODO.md)。

---

## 手动 Switchover

Switchover 是计划内的主从切换，不丢数据。要求当前 Primary 健康且可达。

> ⚠️ **同步复制**：若 `synchronous_mode` 为 `"sync"` 或 `"quorum"`，指定的 `candidate` 必须在当前 DCS `/sync.sync_standby` 名单中，否则返回 **409**（不 demote、不写 failover key）。可先用各节点的 `GET /sync`（200 = 在名单中的健康 Replica）确认候选。详见下文「同步复制」。

```bash
# 指定 leader 和 candidate
curl -u admin:secret -X POST http://localhost:8008/switchover \
  -H 'Content-Type: application/json' \
  -d '{"leader": "node1", "candidate": "node2"}'

# 不指定 candidate（在除本节点以外的运行成员里选最健康的；本节点不参选。
# sync 开启时继任者仍须落在 /sync 名单内。没有合格继任者时 409，不降级）
curl -u admin:secret -X POST http://localhost:8008/switchover \
  -H 'Content-Type: application/json' \
  -d '{"leader": "node1"}'

# scheduled_at 尚未实现：带该字段会 409 rejected（不要依赖「已调度」）
curl -u admin:secret -X POST http://localhost:8008/switchover \
  -H 'Content-Type: application/json' \
  -d '{"leader": "node1", "candidate": "node2", "scheduled_at": "2026-10-17T01:00:00Z"}'
```

立即 switchover 的响应（HTTP 202：leader 锁已释放，候选随后晋升）：

```json
{"message": "Switchover initiated, leader lock released"}
```

带 `scheduled_at` 时 HTTP 409，`message` 含 `scheduled switchover is not implemented`。接受时返回 `{"message": ...}`；其余都是错误对象（见「REST 错误响应」）。把当前 leader 指定为候选时返回 HTTP 409：

```json
{"code": "command_rejected", "message": "Candidate 'node1' is the current leader; name another member as the candidate", "details": null}
```

不合格候选（sync 开启且不在 `/sync`）返回 HTTP 409：

```json
{"code": "command_rejected", "message": "Candidate 'node3' is not a synchronous standby (sync mode requires /sync membership)", "details": null}
```

候选不存在、带 `nofailover` 或 `failover_priority: 0`、或不在 Running，同样是 409。（候选按各节点在成员记录里发布的 tags 校验；节点自己被指定为候选时，如果自己的配置是 `nofailover` 或 `failover_priority: 0`，也拒绝升主。）候选带 rewind 检查标记（`state_dir` 里的 `pg-ha.rewind_check`，尚未经 pg_rewind 验证）时也是 409，`POST /failover` 同样：

```json
{"code": "command_rejected", "message": "Candidate 'node2' has a rewind-check marker (not yet verified with pg_rewind)", "details": null}
```

请求受理之后 candidate 按 [invariants.md](invariants.md) 1a「D6」不能参选时（例如它不在最新 timeline 上），其他节点打 WARN `Designated candidate <c> may not take part in the election (it is not running, is not allowed to fail over, or is not shown to be on the latest timeline); proceeding as if no candidate were designated`，按没有指定 candidate 选举：仍排除 `/failover` 里的 `leader`，不把锁还给刚退下来的旧主。

不指定 candidate、且除本节点外没有处于 running、允许 failover、并且（sync 开启时）属于 `/sync` 的成员时，返回 409，不写 `/failover`、不停库：

```json
{"code": "command_rejected", "message": "No other running member can take over; refusing switchover without a candidate", "details": null}
```

**取消已计划的 switchover：** `DELETE /switchover` 仍可清除本进程里残留的 `pending_switchover`（历史字段）；定时 switchover 未实现，生产请勿依赖。

**立即 Switchover 在发起节点上的动作**（没有先跑 CHECKPOINT；CHECKPOINT 只在进程收到 SIGTERM/SIGINT 的停机路径里）：

1. 校验候选（存在、Running、非 nofailover 且 failover_priority 非 0、无 rewind 标记、含同步复制资格）；写 `/failover` 失败则中止并返回 error，不停库
2. 把 `{leader, candidate}` 写入 DCS `/failover`
3. 续一次 leader lock（命令执行期间 HA 循环不跑）；续锁失败则按租约到期围栏，返回 error `Switchover aborted: leader lock renewal failed; ...`
4. 写入 `standby.signal` 并 fsync；有 candidate 时把 `postgresql.auto.conf` 的 `primary_conninfo` 指到候选，没有时删除 `primary_conninfo`；`postgresql.auto.conf` 的其他设置保留
5. `pg_ctl stop -m fast`，角色改为 Replica
6. 确认停库后才删除本节点 leader lock。停库失败时锁留下，返回 error `Switchover initiated, but stopping PostgreSQL failed: ...; pg-ha keeps fencing it and holds the leader lock`，之后每轮续锁并重试停库（见下文「switchover 卡住」）。postmaster 对停库请求没有应答（被冻结）时不续锁、锁过期、别的节点接管，见「关停卡住」末尾。删除锁失败时也留下锁，并且不启动 PostgreSQL（`Not starting PostgreSQL: the leader lock may still be ours ...`），下一轮重试删除；确认锁已不是自己的之后才以备库启动

```mermaid
sequenceDiagram
    participant Admin as 运维人员
    participant API as REST API
    participant HA as HA Loop（当前主）
    participant DCS as Raft DCS
    participant New as 候选节点

    Admin->>API: POST /switchover {leader, candidate}
    API->>HA: ManagementCommand::Switchover
    Note over HA: sync 开启时 candidate 必须属于 /sync<br/>否则 409，不写 key、不 demote
    HA->>DCS: 写入 /failover
    HA->>DCS: 续锁一次
    HA->>HA: 写 standby.signal（+ primary_conninfo），然后 pg_ctl stop -m fast
    HA->>DCS: 停库成功后删除 leader lock
    API-->>Admin: 202 Accepted，leader lock released
    New->>DCS: 读到未持锁 + failover key
    Note over New: 再校验自身 sync 资格后才抢锁
    New->>DCS: attempt_to_acquire_leader()
    New->>DCS: /timeline 写 pending（promote 前，CAS）
    New->>New: pg_ctl promote
    HA->>HA: 以备库启动（pg_controldata 为 shut down → 写 rewind 检查标记）
    HA->>New: SELECT pg_is_in_recovery() = f（实时确认新主就绪）
    HA->>HA: 停库 → pg_rewind（no rewind required）→ 删除标记 → 启动跟随
```

**switchover 之后旧主的 rewind 检查**：旧主 `pg_ctl stop -m fast` 之后 `pg_controldata` 为 `shut down`，下次启动时按启动规则写 rewind 检查标记，日志：

```text
Created rewind-check marker: pg_controldata reports 'shut down' (last ran as a primary)
Starting PostgreSQL as a standby (not holding the leader lock)
```

看到新主就绪后：

```text
Rewind-check marker present and <new> holds the leader lock — checking with pg_rewind before following
Running pg_rewind to resync from current primary
pg_rewind succeeded; removed the rewind-check marker
```

正常 switchover 没有分叉，pg_rewind 报 `no rewind required`。所以每次 switchover 后旧主都会多一次「以备库启动 → 停库 → pg_rewind → 再启动」，期间短暂不可用于只读流量。在这次检查完成之前，以旧主为 candidate 的反向 switchover / failover 会被拒绝（409，`Candidate '<old>' has a rewind-check marker (not yet verified with pg_rewind)`），等日志出现 `pg_rewind succeeded` 后再发。

> **凭据来源**：`pg_rewind` 与 rewind 前的 `psql` 存活探测都要以**超级用户**身份连到当前主库。成员 `conn_url` **不含密码**（只有 host/port/dbname/user，密码不落 DCS），这些命令改从本节点**本地** `postgresql.superuser.password` 取密码，经子进程 `PGPASSWORD` 传入。因此**每个节点的 `postgresql.superuser.password` 必须与集群其它节点一致**（集群同一 superuser），否则 rewind / 探测会连不上对端主库。日志里连接串经 `redact_connstr` 脱敏为 `password=***`，密码不出现在命令行参数或磁盘上。密码为空时不设 `PGPASSWORD`（等价于 trust/peer/ident 认证）。

---

## 手动 Failover

Failover 用于 Primary 不可达时的紧急切换。无需当前 Primary 参与。

> ⚠️ **同步复制**：`synchronous_mode` 为 `"sync"` 或 `"quorum"` 时，指定的 `candidate` 同样必须属于 `/sync` 名单，否则 **409**。不指定 candidate 时写入选举请求后，仍只有名单内节点会抢锁；名单为空则可能长时间无主（保已确认事务）。详见「同步复制」。

```bash
# 指定 candidate
curl -u admin:secret -X POST http://localhost:8008/failover \
  -H 'Content-Type: application/json' \
  -d '{"candidate": "node2"}'

# 不指定 candidate（选最健康节点；sync 开启时仍受 /sync 约束）
curl -u admin:secret -X POST http://localhost:8008/failover \
  -H 'Content-Type: application/json' \
  -d '{}'
```

响应（HTTP 202：请求已写入，随后进行选举）：

```json
{"message": "Failover request submitted"}
```

> ⚠️ **注意**：
> - **未开 sync**：Failover 可能丢失尚未复制到副本的 WAL。Primary 仍可达时请优先 Switchover。
> - **已开 sync**：切到 `/sync` 名单内节点时，已向客户端确认的提交应仍在新主上；若名单为空或候选不合格，系统宁可不切换，也不会为了可用性抬升异步副本。

### `/failover` key 的 TTL（意图有效期）

switchover / failover 把意图写进 DCS `/failover` key；正常路径里，有人抢到 leader lock 之后这个 key 被清空（写空串）。但指定的 candidate 在抢锁之前死掉、或写下之后从成员列表里消失时，清除那一步永远跑不到，旧的实现里这个 key 没有 TTL、会**永久**留下，其他节点一直让位给这个拿不到锁的 candidate——集群可能一直无主，哪怕 Raft 仍有多数派。健康集群里发出的手动意图也会一直滞留，直到以后某次选举才"借尸还魂"。

`/failover` key 复用集群的 **`ttl`**（leader-lease 的同一个 TTL，默认 30s，随 `PATCH /config` 的动态 `ttl` 变化；**不是新增配置项**）：

- 一条 **非空**意图最多有效约 `ttl` 秒。指定的 candidate 若在这个窗口内没有接管，key 到期自动消失，集群回到正常「谁最健康」选举，不会再被一个死掉的 candidate 永久卡住无主。
- **清除**语义不变：抢锁成功后写空串仍然把 key 清掉（空值不带 TTL，读出来也不解析成意图）。
- 由于定时 switchover 未实现（`scheduled_at` 一律 409），`/failover` 只承载"立即"意图，短 TTL 没有截断未来计划的风险。

因此发出 switchover / failover 后，若预期的切换没有在约 `ttl` 秒内发生（例如 candidate 挂了），无需手动清 key——它会自己过期，集群随后正常选主。

---

## 动态配置变更

动态配置存储在 DCS `/config` key 中，所有节点每个 HA 周期自动检测并应用变更。

### 读取当前配置

```bash
curl -u admin:secret http://localhost:8008/config | jq .
```

### 部分更新 (PATCH)

`PUT` 和 `PATCH /config` 按读到的文档版本写入。别的请求在读写之间改了 `/config` 时，服务端基于新文档重新合并、重新校验后再写（最多 5 次），所以并发的 `PATCH` 改不同的键都会生效；5 次都冲突才返回 `409 write_conflict`，此时什么也没写，重发即可。

```bash
# 修改 loop_wait 和 ttl（结果须满足下文「HA 时间参数约束」，否则返回 400 且不写入）
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{
    "loop_wait": 15,
    "ttl": 45
  }'

# 修改 PG 参数（需要 reload 的）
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

# 删除某个配置项（设为 null）
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{
    "maximum_lag_on_failover": null
  }'

# 启用暂停模式（停止自动 failover）
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{"pause": true}'

# 关闭暂停模式
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{"pause": false}'

# 启用同步复制（默认 "async" 异步复制；"sync" = 同步复制(按优先级)，"quorum" = 法定人数同步复制）
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{
    "synchronous_mode": "sync",
    "synchronous_mode_strict": false,
    "synchronous_node_count": 1
  }'

# 关闭同步复制（回到异步复制）
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{"synchronous_mode": "async"}'
```

### 全量替换 (PUT)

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

### 配置变更生效规则

| 参数类型 | 生效方式 | 示例 |
|---------|---------|------|
| HA 参数 | 下一 cycle 立即应用 | `loop_wait`, `ttl`, `pause` |
| 同步复制参数 | Primary 下一 cycle：改 PG + 写 DCS `/sync`（两阶段） | `synchronous_mode`, `synchronous_mode_strict`, `synchronous_node_count`, `maximum_lag_on_syncnode` |
| PG reload 参数 | 每个节点用 `ALTER SYSTEM SET` 写入（落到 `postgresql.auto.conf`）并重新加载配置 | `work_mem`, `effective_cache_size`, `checkpoint_timeout` |
| PG restart 参数 | 同样写入，并设置 `pending_restart` 标志；不自动重启 PostgreSQL | `max_connections`, `shared_buffers`, `wal_level`, `max_wal_senders` |
| `failsafe_mode` | 向后兼容保留但为 **no-op**（RaftDcs 下 failsafe 不适用） | 见 [TODO #4](TODO.md) |
| `standby_cluster` | 下一 cycle：持锁节点改为跟随远端 | 见下文「Standby cluster」 |

`/config` 里的 `postgresql.parameters` 对每个节点生效，由各节点写入自己的 PostgreSQL，并覆盖该节点 `pg-ha.yml` 里的同名参数。从 `/config` 删除的参数（设为 `null`）会在每个节点上 reset，回到 `pg-ha.yml` 里的值或 PostgreSQL 默认值。PostgreSQL 没有运行的节点，等它重新运行后再写入。每个值由 PostgreSQL 自己校验：被拒绝的值不生效，并在该节点记一条 ERROR，其余参数照常生效。新增或修改的条目如果名字不是合法的参数名，或者是 pg-ha 在每个节点上自己管理的设置（`listen_addresses`、`port`、`hot_standby`、`primary_conninfo`、`primary_slot_name`、`synchronous_standby_names`、`data_directory`、`config_file`、`hba_file`、`ident_file`、`unix_socket_directories`），`PUT` 和 `PATCH /config` 返回 `400 pg_parameter_rejected`，什么也不写。从 `ttl`、`loop_wait`、`retry_timeout` 中删除的键，回到该节点自己 `pg-ha.yml` 里的值。

#### 需要重启的参数的重启顺序
备库上这些参数低于主库运行时用过的值时，PostgreSQL 拒绝启动备库，运行中的备库也会停止重放：`max_connections`、`max_prepared_transactions`、`max_locks_per_transaction`、`max_wal_senders`、`max_worker_processes`。顺序很重要：
- **调高**：先重启所有备库，最后重启主库。备库用较高的值重启，主库仍是较低的值，没有问题。
- **调低**：先重启主库。每个备库要等它重放完主库的这次变更之后再重启（备库上 `pg_controldata` 里该参数已是较低的值，或主库 `SHOW` 已是新值且备库的重放已越过主库的重启点）。
备库顺序错了，pg-ha 不会把它保持住。备库启动前，pg-ha 先从该备库的 `pg_controldata` 得到 PostgreSQL 要求的值；如果 PostgreSQL 仍然拒绝（例如重放 WAL 里的 `PARAMETER_CHANGE` 记录时才发现），就从 PostgreSQL 日志里的拒绝信息读出要求的值，再用「配置值和要求值中较高者」启动（`pg_ctl start` 带 `-c name=value`）。不写 `postgresql.auto.conf`，不改 `/config`。pg-ha 每个参数记一条 WARN（`max_connections: configured 100, starting with 120 because ...`）；`/node` 显示 `parameter_overrides`（`name`、`configured`、`running`）、`pending_restart: true` 和 `next_step`；`GET /cluster` 的成员显示 `parameter_overrides`；`pg_ha_parameter_overrides` 给出个数。该备库的 `/replica` 仍返回 200。主库用较低的值重启、且这个备库已重放之后，重启备库（`POST /restart`）：它的 `pg_controldata` 已是较低的值，不再需要调高，状态随之消失。没有任何一次启动能解决的拒绝，不算启动失败，也不会进入 rejoin、`pg_rewind` 或重建（`remove_data_directory_on_rewind_failure: true` 时同样不会），见「场景 9」。pg-ha 不会因为顺序错了而拒绝 `PATCH /config` 或 `POST /restart`：备库不问主库就不知道主库的值，拒绝还会挡住顺序正确的重启。集群级滚动重启见下一小节。

##### 集群级滚动重启

`pg-ha-ctl restart --pending` 把所有 `pending_restart: true` 的节点按 PostgreSQL 接受的顺序逐个重启，每一步之后检查集群，遇到第一个问题就停下并用一句话说明原因。`--dry-run` 只打印计划，不重启任何节点。同一个操作也可以直接调用 `POST /cluster/restart`（请求体 `{"dry_run": false}`，需要 Basic Auth；开始后返回 202 和计划，没有要重启的节点返回 200，被拒绝返回 `409 command_rejected` 并附原因）。可以向任何节点发送请求；计划在收到请求的那个节点上作为独立任务运行，通过各节点自己的 `POST /restart` 重启它们，不占用 HA 循环，所以收到请求的节点即使是主库也照常续锁。

顺序由节点此刻的报告算出：（1）没有 `parameter_overrides` 的、`pending_restart` 的备库，一次一个，不在 `/sync` 里的先重启，同步备库后重启，同级按名字排序；（2）主库（如果它是 `pending_restart`），原地重启，不做 switchover，几秒钟不可写；一个在 failover 后仍带着 `parameter_overrides` 的主库也在这一步重启；（3）仍以旧值运行的备库（`parameter_overrides` 不为空）再重启一次，前提是它的 `/node` 里 `overrides_replayed` 为 `true`，即它的 `pg_controldata` 已经显示主库的新值（调低共享内存类参数时才会出现）。重启前就带着 `parameter_overrides` 的备库只在第（3）步重启，因为在主库之前重启它只会再产生同样的覆盖值。`--dry-run` 不会列出因本计划而需要的第二次重启：节点在主库重启之后才会报告它们。

每一步之后，集群要连续健康约 6 秒才进入下一步，最长等 300 秒：DCS 里的 leader 仍是计划开始时的主库且 timeline 不变；主库是运行中的 primary；每个备库 `state` 为 `running`、在回放、没有 `replay_stuck` 和 `insufficient_parameters`，复制延迟已知且不超过 `maximum_lag_on_failover`（未设置时为 1048576 字节）；`/sync` 是 quorum 值时，主库的 `GET /cluster` 里 `sync.settled` 为 `true`。第（3）步最多等 600 秒让备库重放完主库的新值，超时的消息里写出节点名和参数名。主库在计划中途变了（failover）会立即停止。

计划开始前被拒绝的情况：pause 模式；DCS 里有待处理的 `/failover`；`/recovery` 授权存在；没有 leader；已有计划在运行；开始时集群就不健康；有节点不可达。只在某个节点内存里的、已发给另一个节点的定时 switchover 在 DCS 里看不到，不会被检查。

第一个失败的步骤（重启失败、等待超时、主库变化）使计划进入 `failed`，`last_error` 写明原因。不回滚：集群保持健康，一些节点仍是 `pending_restart`。修好原因后再次运行同一条命令，它按节点当时的状态重新计算，只处理仍需要重启的节点。进度在 `GET /cluster` 的 `restart_plan` 里（`state`、`coordinator`、`primary`、`steps`，每步有 `node`、`phase`（`standby`、`primary`、`standby_again`）和 `state`，以及 `current`、`last_error`），所有节点显示的内容相同；`pg-ha-ctl` 在命令里每 2 秒读取一次并打印每一步的变化，Ctrl-C 只结束命令，不停止计划。

运行计划的节点每 5 秒更新一次记录。记录超过 30 秒没有更新，`restart_plan.state` 显示为 `interrupted`（运行计划的节点停了）；没有其他节点会接手。再次运行命令即可继续处理剩下的节点；在这 30 秒内再次运行会被拒绝，并说明还要等几秒。判断依据是节点之间的墙钟时间，需要相差不到几秒。

限制：只重启 `pending_restart` 的节点，没有“全部重启”选项；主库只原地重启；没有回滚。`pending_restart` 保存在 pg-ha 进程的内存里：pg-ha 进程自己重启后，它会是 `false`，即使 PostgreSQL 仍在用旧值，这样的节点不会被计划选中。
对于需要 restart 的参数，需手动执行：

```bash
curl -u admin:secret -X POST http://localhost:8008/restart
```

PostgreSQL 停止并重新启动之后才回复（HTTP 200，`{"message": "PostgreSQL restarted"}`）。在持锁的节点上，PG 原地按原角色重启：pg-ha 在停库前、停库与启动之间、启动之后各续一次 leader 锁，所以主节点、时间线和 `/history` 都不变。fast 停库在 leader 租约（`ttl − watchdog.safety_margin`，`ttl: 20` 时为 15 秒）的一半内没有结束，会升级为一次 `-m immediate`（随后启动时通过崩溃恢复重放 WAL）。PostgreSQL 在租约的四分之三内没有启动，或 `pg_ctl start` 失败，pg-ha 在它仍在运行时先围栏，再释放锁，让正常的故障转移接手；回复为 `500 command_failed` 并带上原因。续锁失败时 PostgreSQL 不会以主库启动：停库前失败按任何续锁失败的方式围栏；停库后失败则保持停库，下一轮释放锁。postmaster 对停库无应答时不升级：不再续锁，锁自然过期。在不持锁的节点上，pg-ha 先按启动规则做准备（写 `standby.signal`，`pg_controldata` 显示上次以主库运行时写 rewind 检查标记），再停库、以备库启动；准备失败时返回错误 `Not restarting PostgreSQL: standby configuration could not be written: ...`，PG 不动（见 [invariants.md](invariants.md) 1a「启动规则」）。

### HA 时间参数约束

`ttl`、`loop_wait`、`retry_timeout` 和 `watchdog.safety_margin` 必须满足：

```text
ttl >= loop_wait + retry_timeout + watchdog.safety_margin，且 retry_timeout >= 1
```

原因：锁持有者在最后一次续锁**开始前**的时刻 + `ttl` − `safety_margin` 秒内没有再次续锁成功，就自己停掉 PostgreSQL（leader 租约，见 [invariants.md](invariants.md) 1a「leader 租约」）；健康的主库要在这段时间里完成一轮 HA 周期（`loop_wait`）和一次续锁写（每次 DCS 写最多等 `retry_timeout` 秒，其中包含等待新的 Raft leader）。唯一的例外是锁持有者的续锁：租约有效期间，它可以一直等到租约剩余时间用完（至少 `retry_timeout`）。所以续锁在等一次 Raft 选主时（Raft 集群的 leader 所在节点故障后，这可能要好几秒，比较短的 `retry_timeout` 罩不住）会保住锁，不会让主库降级。如果先到的是租约到期，PostgreSQL 照旧被围栏。默认值 30 ≥ 10 + 10 + 5，docker 开发集群 20 ≥ 5 + 5 + 5。

`ttl − safety_margin − loop_wait` 最好保持在大约 10 秒以上（默认值是 15，开发集群是 10）。这大致是锁持有者开始续锁时还剩的租约；而内嵌 Raft 集群的 leader 所在节点故障后，集群可能好几秒没有 Raft leader（其余节点在它最后一次心跳后的 3 秒内拒绝投票，之后再等各自 1.5 到 3 秒的选举超时，两个节点同时参选时更久）。小于这个值时，主库可能在这次选主期间降级，尽管它自身没有任何问题。

- 静态配置（`pg-ha.yml`、环境变量覆盖、`bootstrap.dcs`）不满足时 pg-ha 拒绝启动，`--validate-config` 同样报错：
  ```text
  Error: Configuration error: ttl (20) must be >= loop_wait (10) + retry_timeout (6) + watchdog.safety_margin (5) = 21: ...
  ```
  `bootstrap.dcs` 不满足时错误以 `bootstrap.dcs:` 开头。
- `PATCH` / `PUT /config` 改动 `ttl`、`loop_wait` 或 `retry_timeout` 后不满足时返回 400，配置不写入：
  ```json
  {"code": "lease_timing_rejected", "message": "Rejected, configuration not changed: ttl (15) must be >= loop_wait (6) + retry_timeout (5) + watchdog.safety_margin (5) = 16: ...", "details": null}
  ```
  动态配置里没有的项按接收请求的节点的静态值计算；`safety_margin` 只有静态值。不改这三项的请求不检查。
- 动态修改 `ttl` / `retry_timeout` 会实时生效：写进锁的 TTL 与 DCS 写的超时都从原子变量读取，`PATCH` / `PUT /config` 通过校验后立即更新（`RaftDcs::set_lock_timing`）。无需重启。调大 `loop_wait` 前仍要确认约束 `ttl >= loop_wait + retry_timeout + safety_margin` 成立（否则返回 400、配置不写入）。

**分区下的旧主**：锁持有者与多数派断开后，最晚在最后一次续锁开始后 `ttl − safety_margin` 秒停掉 PostgreSQL（默认 25 秒，docker 15 秒），不论 DCS 调用是否返回；多数派最早在 `ttl` 秒后抢锁。前提是节点间墙钟偏差小于 `safety_margin`。pause 下不围栏。相关日志：

| 日志 | 含义 |
|------|------|
| WARN `DCS write timed out after <n>s (retry_timeout); treating it as failed`，锁持有者续锁时为 `(the rest of the leader lease)` | 一次 DCS 写在 `retry_timeout` 内没有完成（续锁：在租约剩余时间内没有完成）（例如本节点是失去多数派的 Raft leader），按写失败处理。这次写之后仍可能提交，这是安全的（[invariants.md](invariants.md) 1a） |
| DEBUG `DCS write retry <n>: ...`，INFO `DCS write succeeded after <n> retries in <ms> ms` | Raft leader 未知或已消失时，写每 250 毫秒重试。Raft leader 重启或停止期间，主库以前会记 `DCS error during lock renewal: ... Forward to leader failed` 并降级；现在新 leader 在租约剩余时间内出现就保住锁，没出现时该错误照旧。转发给一个不再应答的 Raft leader（例如被冻结的节点）的续锁，不会一直等到上限：本节点一旦不再把它看作 Raft leader，就立刻重新发送 |
| ERROR `Leader lease expired before the lock renewal completed; fencing PostgreSQL (immediate stop) without waiting for the DCS` | 租约到期，本轮 HA 周期被放弃，PostgreSQL 以 `immediate` 模式停库 |
| ERROR `Leader lease expired before pg_ctl promote; fencing PostgreSQL (immediate stop)` / `Leader lease expired before reporting the leader role; fencing PostgreSQL (immediate stop)` | 续锁返回成功，但返回时租约已经到期（续锁写太慢），不 promote、不报告主库，按失去锁围栏 |
| ERROR `Leader lease already expired at shutdown; skipping drain, CHECKPOINT and lock release, fencing PostgreSQL (immediate stop)` | 关停时租约已到期，直接围栏停库 |
| ERROR `Leader lease expired before CHECKPOINT and the PostgreSQL stop finished during shutdown; fencing PostgreSQL (immediate stop) and keeping the leader lock` | 关停收尾（CHECKPOINT + 停库）没在最后一次续锁的租约内完成，围栏停库，不释放锁 |
| INFO `Created rewind-check marker: leader lease expired before renewal` | 围栏停库前写了 `standby.signal` 和 rewind 检查标记；之后按启动规则以备库启动，看到新 leader 后先 pg_rewind |

健康集群里如果出现租约围栏，通常是 PG 或 DCS 太慢，一轮续锁来不及在 `ttl − safety_margin` 内完成，可以调大 `ttl`。

---

## 同步复制

### 原理

PostgreSQL 的异步复制中，Primary COMMIT 后立即返回客户端成功，不等任何 Replica 确认。如果 Primary 此时崩溃，最近几秒的已确认事务可能丢失。

同步复制改变了这个行为：Primary 在 COMMIT 时，**必须等待至少 N 个同步备库确认收到 WAL** 后才返回客户端"成功"。这保证了——客户端收到"OK"的事务，数据至少存在于 2 个节点上。

pg-ha 通过 PostgreSQL 的 `synchronous_standby_names` 参数控制哪些节点是同步备库。这个参数的值有两种形式：

```
FIRST 1 ("node2")              -- Priority：N 既是需要确认的个数，也是名单长度（`synchronous_mode` 为 `"sync"` 时使用）
ANY 2 ("node1","node2","node3") -- Quorum：任意 2 个确认（`synchronous_mode` 为 `"quorum"` 时使用）
```

名字一律加双引号。`synchronous_node_count = 1` 时名单里只有一个名字，不会写成 `FIRST 1 (node2,node3)`。

### 工作流程

pg-ha 在每个 HA cycle 中（仅 Primary 执行）：

1. 从 DCS 读取动态配置（`synchronous_mode` 等参数）
2. 获取所有集群成员的状态（Running/Crashed、角色、WAL position），并从本机 `pg_stat_replication` 读取每个备库的实时流复制状态（`flush_lsn` 等）
3. 按筛选条件和优先级计算出 `synchronous_standby_names` 目标值
4. 按**两阶段顺序**（见下文「两阶段过渡窗口」）把目标值应用到 PG（`ALTER SYSTEM SET synchronous_standby_names = '...'` + reload）并发布到 DCS `/sync`。每个主任期第一次总会执行一次 PG 写（降级或重写备库配置时 pg-ha 会忘掉上次应用的值）

**筛选条件**（同时满足才能成为 sync standby 候选）：
- 不是 Primary 自己
- 节点状态为 Running
- 节点角色为 Replica
- 没有 `nosync: true` 标签
- **实际正在流复制**：该成员必须出现在 Primary 的 `pg_stat_replication` 里（`application_name` = 成员名）。只在 DCS 里登记为 Running、但没有真正连上 Primary 的节点不算合格，不会被加进 `/sync`
- 配置了 `maximum_lag_on_syncnode` 时，该备库的 lag（Primary 的 `flush_lsn` 减去备库 `flush_lsn`）必须不超过阈值

**排序规则**（仅 `"sync"`；`"quorum"` 模式下所有合格备库都是投票节点，不截断，见「法定人数同步复制」）：
- `sync_priority` 标签值越大越靠前
- 优先级相同时按节点名字字母序

### 两阶段过渡窗口

DCS `/sync` 名单与 PG 的 `synchronous_standby_names` 不是一次写完，而是按固定顺序分两步写，保证**任意时刻 DCS `/sync` 都是 PG `synchronous_standby_names` 的子集**（不变量 [S5](invariants.md)）。顺序是对称的：

- **加入一个备库**：先把它写进 PG 的 `synchronous_standby_names`，确认它的 `flush_lsn` 已追上（达到 PG 名单变更那一刻记录的 Primary flush LSN，且在 `maximum_lag_on_syncnode` 之内）之后，才把它写进 DCS `/sync`
- **移除一个备库**：先把它从 DCS `/sync` 删掉，再把它从 PG 的 `synchronous_standby_names` 删掉

这样即使某个 cycle 在两步之间被打断，`/sync` 也绝不会指向一个 PG 还没真正在等它、或已经不等它的备库。副作用是存在一个**过渡窗口**：新 promote 的主库首个 cycle 会先发布空的（或只含自己的）`/sync`，等备库逐个追上后再补进去；期间 `/sync` 可能短暂收缩甚至为空。按 [S5](invariants.md)，`/sync` 为空时**不允许任何节点晋升**——此时 Failover / Switchover 被暂时禁止，但这是安全的：宁可短时间没有合格继任者，也不会把一个还没确认同步的节点抬成主库而丢数据。窗口会在备库追上后自动闭合。

### 场景分析

#### 正常运行（3 节点，sync_node_count=1）

```
Primary: node1
synchronous_standby_names = 'FIRST 1 ("node2")'
pg_stat_replication:
  node2 → sync    (第一优先，确认后 Primary 才返回 COMMIT)
  node3 → async   (备选)
```

#### Sync standby 断开（node2 网络断开）

pg-ha 检测到 node2 非 Running → 重新计算 → `'FIRST 1 ("node3")'`
PG 自动将 node3 提升为 sync。写入不中断。

#### 所有 Replica 都挂了

- `strict_mode = false`：设为空字符串 `''`，PG 退化为异步，写入不阻塞
- `strict_mode = true`：设为一个**不可满足的占位名单** `FIRST 1 ("_pg_ha_no_eligible_sync_standby_")`，PG 阻塞所有 COMMIT，直到有合格 Replica 恢复

> ⚠️ **不是 `'*'`**：strict 阻塞**不能**用 `synchronous_standby_names = '*'`。PostgreSQL 把 `'*'` 读成「任意已连接的备库」，只要有一个 walreceiver 连上就算满足，**不会**阻塞写入。真正阻塞 COMMIT 的办法是写一个永远不会有备库匹配的占位名字（上面的 `_pg_ha_no_eligible_sync_standby_`），让 PG 一直等不到确认。

#### 节点重新加入

node2 恢复 → pg-ha 标记为 Running → 下一个 HA cycle 重新计算 →
`'FIRST 1 ("node2")'`（`sync_node_count` 仍是 1，名单里只有优先级更高的那一个）

#### 手动 Switchover（Primary 从 node1 切到 node2）

1. node1 demote 为 Replica → 不再调用 `enforce_synchronous_replication`
2. node2 promote 为 Primary → 首个 cycle 计算新的 sync 列表
3. 结果：`'FIRST 1 ("node1")'` 或 `'FIRST 1 ("node3")'`，取优先级更高的那一个。`sync_node_count = 1` 时不会把两个名字都写进去

**无残留**：降级不再覆盖 `postgresql.auto.conf`（只替换 `primary_conninfo` / `recovery_target_timeline`），`synchronous_standby_names` 留在副本上，被 PG 忽略（仅 Primary 读取此参数）；它下次成为主库时，pg-ha 在第一个 cycle 重新写入当前的期望值。

#### Failover（Primary 崩溃）

1. Leader lock 超时，新选举产生 node2 为 Primary
2. node2 promote 后首个 cycle 计算 sync 列表
3. node1（已崩溃）被过滤掉 → `'FIRST 1 ("node3")'`

### 法定人数同步复制（quorum）

本节讲 `synchronous_mode: "quorum"`。通用参数见下面的「配置参数」。

#### 如何选择 async、sync、quorum

| | `"async"` 异步复制 | `"sync"` 同步复制（按优先级） | `"quorum"` 法定人数同步复制 |
|---|---|---|---|
| COMMIT 何时返回 | Primary 本地写完 | `FIRST N` 名单里的 N 个备库确认 | 投票节点中任意 N 个确认（`ANY N`） |
| 已确认的提交在 Primary 丢失后是否保留 | 不保证 | 保留：`/sync` 里每个名字都有这笔提交，且只有 `/sync` 成员能晋升 | 保留：候选节点必须按投票节点的实时 WAL 位置赢得投票 |
| 某个备库慢或连不上 | 无影响 | 提交要等名单里的备库 | 只要还有 N 个投票节点跟得上，就无影响 |
| 谁能成为新主 | 任何合格节点 | 只有 `/sync` 里的节点 | 只有赢得投票的投票节点 |
| failover 需要什么 | 锁 | `/sync` 非空 | `q = \|V\| − N` 个其它投票节点在线并能应答 `POST /vote` |
| 额外要求 | 无 | 无 | 所有节点相同版本的 pg-ha；节点之间能访问彼此的 REST 端口（`POST /vote`）；建议配置看门狗 |

可以接受主库故障时丢最后几秒提交，用 `"async"`。大多数集群用 `"sync"`（见下面「如何选择」）。要让一个慢备库不拖住写入，或者集群有 5 个及以上节点、希望 failover 时还能容忍多个节点同时故障，用 `"quorum"`（见「选择 `synchronous_node_count`」的表）。3 个节点且 `synchronous_node_count: 1` 时，quorum 只是不再被一个慢备库拖住，failover 时仍然不能再坏一个节点。

#### 术语

- **V**：投票节点集合，即 `/sync.sync_standby` 里的名字。只含备库，不含 leader。
- **q**：`/sync.kind` 为 `quorum` 时的 `/sync.quorum`，候选节点必须拿到的其它投票节点数。
- **n**：PostgreSQL 的 `synchronous_standby_names = 'ANY n (V)'` 里的 n。COMMIT 要等任意 `n` 个投票节点刷盘 WAL。
- **就绪（settled）**：`q = |V| − n` 且 `n ≥ 1`。这时 failover 能赢得投票。

为什么安全：已确认的提交至少在 `n` 个投票节点上，所以最多 `|V| − n = q` 个投票节点没有它。候选节点加上任意 `q` 个其它投票节点共 `q + 1` 个，其中至少一个有这笔提交。候选节点只要不落后于它问到的任何投票节点，它自己也有这笔提交。`quorum.rs` 的 `quorum_vote_decision` 就是这条规则。

leader 上的 Quorum 执行器（`ha/quorum_sync.rs`）维护 V、q 和 n。V 是所有满足下列条件的备库：状态为 `Running`、角色为 Replica、没有 `nosync` 标签、正在流复制（出现在 Primary 的 `pg_stat_replication` 里），并且在设置了 `maximum_lag_on_syncnode` 时落后不超过该值。`n` 取 `synchronous_node_count`，非 strict 模式下不超过合格备库数。`synchronous_mode_strict: true` 且合格备库少于 `n` 时，执行器写入阻塞用的占位名单，写入会停住。

#### failover 时发生什么

节点申请 leader 锁之前，必须先赢得一次实时投票（`ha/vote.rs`、`quorum/round.rs`）：

1. 候选节点从 PostgreSQL 读自己的 WAL 位置和 timeline，并向每个「状态为 `Running` 且有 API URL」的投票节点发 `POST /vote`（见下一节）。单个请求最多 2 秒，整轮最多 3 秒。读自己的 WAL 与这一轮并发进行，所以整次投票最多 3 秒。
2. 出现下列任一情况投票被拒：候选不在 V 里；任何应答的节点不在恢复中（说明有可写 Primary 存活）；有投票节点在更新的 timeline 上；同一 timeline 上有投票节点比候选更靠前；在候选 timeline 上应答的其它投票节点少于 `q` 个。在更旧 timeline 上的投票节点不计票。连不上的投票节点就是没有应答。
3. 所有失败都是「拒绝」，不是错误。候选保持 follower，下个周期再试，不拿锁：宁可没有主库，也不丢提交。设置了 `maximum_lag_on_failover` 时，用同一批实时值再检查一次。
4. 一个投票节点都联系不上时，日志输出 WARN，提示检查 `restapi.tls`、`ca_cert` 和客户端证书。
5. 投票通过、拿到锁之后，新主先把 PostgreSQL 设为 `ANY n' (V')`，等 `SHOW synchronous_standby_names` 显示出来（最多 2 秒），然后才执行 `pg_ctl promote`。其中 `V' = (V 去掉新主) + 旧 leader`，`n' = |V| − q`。这一步失败就不晋升，并把锁还回去。之后再把 `/sync` 写成 `(V', q)`。所以新主不会在比旧主更弱的设置下接收写入。

switchover 和带 `candidate` 的 failover 会用同样的输入在动作之前检查，旧 leader 不会为一个赢不了投票的候选放锁。409 的信息见下面的已知限制。

#### `POST /vote`：投票节点先停止从旧主复制

候选节点向投票节点要的不是一次普通读取。投票节点收到 `POST /vote` 之后依次做：从 `postgresql.auto.conf` 去掉 `primary_conninfo`（重启后仍然有效）并 reload；等 `pg_stat_wal_receiver` 没有行、生效的 `primary_conninfo` 为空，确认它已不再从旧主复制；这时才读自己的 WAL 位置，读完再确认一次；最后返回和 `GET /wal` 同一形状的 JSON，其中 `"fenced": true`。

- 任何一步不能确认（超时、PostgreSQL 低于 13 因而无法 reload `primary_conninfo`、DCS 不可用、并发已满）都返回 `503`，候选节点按没有这一票处理。没有被确认的投票节点不计票，所以确认不了的投票节点太多时不会 failover（没有主库，也不丢提交）。
- 只有 DCS 里 leader 锁空闲时才处理；锁被持有时返回 `409`。因为它会改配置。并发上限与 `/wal` 共用。和 `/wal` 不同，它会改状态，所以与 `/switchover` 受同样的保护：配置了 `restapi.username` 和 `restapi.password` 时要求 HTTP Basic Auth（否则返回 `401`），启用 REST mTLS 时调用方必须出示客户端证书。候选节点会带上本节点自己的 `restapi` 凭据和客户端证书，所以所有节点必须使用相同的 REST 凭据和 CA。如果对端返回 `401` 或 `403`，候选节点会在日志里记录指明该节点的错误；请修正凭据，否则没有投票能成功，也就没有 failover。没有配置 REST 认证时，`/vote` 和其它修改类端点一样是开放的。
- 候选节点不重试这个请求。
- 被围栏的投票节点由跟随循环指向下一个持锁者（缺少 `primary_conninfo` 视为上游已变）。新主当选后它们重新跟随新主；如果旧主在锁过期之后又回来了，它们会改回跟随旧主，每次改动重启一次 PostgreSQL（受 `is_recently_reconfigured` 限流）。在有 leader 持锁之前，被围栏的投票节点不复制。

#### `GET /wal`

`GET /wal` 返回本节点的实时 WAL 位置，请求时从 PostgreSQL 现读（不是成员记录里发布的那份）：

```json
{"name": "node2", "scope": "prod-cluster", "timeline": 3, "wal_position": "0/5000000", "pg_in_recovery": true,
 "pg_ha_version": "0.2.0", "fenced": false,
 "timeline_history": [{"timeline": 1, "switchpoint": "0/4000060"}, {"timeline": 2, "switchpoint": "0/47000E0"}]}
```
- 八个键总是齐全，`GET /wal` 和 `POST /vote` 的 200 响应形状相同；`fenced` 在 `GET /wal` 是 `false`，在 `POST /vote` 是 `true`。`wal_position` 和 `switchpoint` 是 LSN 字符串（`%X/%X`，如 `"0/5000000"`），`timeline` 是数字。
- `timeline_history` 总是数组，每项是 `{"timeline", "switchpoint"}`。它是本节点自己的 `pg_wal/<timeline>.history`（对应它报告的 timeline）：每个祖先 timeline 及其结束的 LSN。timeline 1、文件不存在或读不了时是 `[]`，而不是省略或 `null`。`[]` 的意思是「本节点没有可报告的历史」，读取方按「不知道任何祖先」处理：前缀规则不计这个节点上更旧 timeline 的投票节点，与历史文件缺失时的行为一致（fail closed），含义没有变化。`pg-ha-ctl recover` 使用候选节点的这一项，所以无论由哪个节点给出解释，对旧 timeline 投票节点的计票都和候选自己投票时的前缀规则一致。
- 它的用途是让候选节点在投票时比较实时位置。成员记录里发布的 `wal_position` 每个 `loop_wait` 才刷新一次，可能过时：对优先级选举可以接受，对 quorum 不行。
- **不需要认证**，和健康检查一样，这样节点之间不必共享 Basic Auth 凭据。它暴露节点名、集群 scope、timeline、WAL 位置和是否在恢复中。像其它开放端点一样，请用防火墙或网络策略把 REST 端口限制在集群节点和监控系统之内。
- 每次调用都会打开一个 PostgreSQL 超级用户连接，所以同时最多处理 8 个。超过上限，或探测不可用、超时（1.8 秒）、失败、timeline 未知时，返回 `503`（错误对象，见「REST 错误响应」；`code` 为 `wal_unavailable`、`timeout` 或 `busy`，超限时是 `busy`）。503 只表示这个节点没有给出一票。
- 启用 `restapi.tls` 时，节点之间用 HTTPS 调用，并信任 `ca_cert`。`require_client_cert: true` 时，调用方出示自己的服务端证书，所以每个节点的证书都要被其它每个节点的 CA 接受。
- 每个节点必须能访问其它每个节点的 REST 端口（成员记录里的 `api_url`）。否则没人能赢得投票，failover 之后集群没有主库。

#### mark 与 gate

提高 `q` 和增加投票节点是立即、优先做的。降低 `q` 要过 gate，因为只有确认足够多的投票节点已经拿到旧设置下确认过的全部提交，降低 `q` 才安全。

- leader 每次用 `SHOW` 看到 `synchronous_standby_names` 的形状变了，就记录一个 mark：此刻 Primary 的 flush LSN。旧形状下确认过的提交都不超过这个 mark。
- 只有「还没刷盘到 mark 的投票节点数」不超过 `q'` 时，`q` 才降到 `q'`。判断是严格的：`flush_lsn >= mark`，没有 `maximum_lag_on_syncnode` 的余量。在 `pg_stat_replication` 里没有行的投票节点算没追上。
- 本周期刚取得的 mark 不允许放宽，所以每次 PostgreSQL 改动之后还要多观察一个周期。当前生效的值读不成 `(S, n)`（无法解析、含 `*`、或会阻塞所有提交）时，`q` 也不降，执行器会把这种值换成自己的值。

运维上看到的是：启用 quorum 或成员变化之后，leader 的 `GET /cluster` 会显示 `sync.settled: false`（开发集群 `loop_wait` 为 5 秒时，PATCH 之后约 14 秒变成 `true`，约三个 HA 周期），之后变成 `true`。`q > |V| − n` 期间没有候选能赢得投票。

#### 启用与关闭

和其它模式一样，在任意节点上启用：

```bash
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{"synchronous_mode": "quorum", "synchronous_node_count": 2}'
```

- 所有节点必须已经运行相同版本的 pg-ha（见下文）。先在每个节点上检查 `GET /wal`。
- **从 async 启用时的写入顺序**：leader 先把 `/sync` 写成 `(V, q = |V| − n)`，再把 PostgreSQL 设为 `ANY n (V)`。切换后主库立刻挂掉，候选节点仍能赢得投票。两次写之间崩溃，只剩 PostgreSQL 这一步。（反过来的顺序会在 DCS 还不知道投票节点时就确认 quorum 提交。）从 `"sync"` 切过来时，执行器先用一次写入把 `/sync` 改成 `kind: quorum`，再把 `FIRST n (...)` 改写成 `ANY n (...)`。
- 做计划内的破坏性操作（维护、switchover、停节点）之前，先等 leader 的 `GET /cluster` 显示 `sync.settled: true`。
- **关闭**（`"async"` 或 `"sync"`）：只要 `/sync` 还是 `kind: quorum`，执行器就继续运行。切换开始时只要 `/sync` 的 `q < |V|`，退出过程中 `/sync` 就不会写成 `q ≥ |V|`，候选节点始终能赢得投票，没有无 leader 的窗口。如果开始时 `/sync` 已经是 `q ≥ |V|`（例如旧版本在退出中途留下的状态），窗口依然存在。切到 `"async"` 时，它先清空 `synchronous_standby_names`，此时 `/sync` 仍保持 `q < |V|`；然后等 V 里的每个投票节点都追上了清空之后取的标记，才做交接：一次写入 `(V = {}, q = 0)`（已经是 priority 的形式，没有第二次写）。交接前 `/sync` 不变，`GET /cluster` 的 `sync.settled` 为 `false`，leader 限频输出 WARN 日志并列出落后的投票节点。某个投票节点宕机且一直追不上时，交接会一直等下去，需要运维介入：把这个投票节点恢复起来（之后交接会自动完成），或者把 `synchronous_mode` 改回 `"quorum"`，继续留在 quorum。目前还不支持从运行中的集群移除成员。切到 `"sync"` 时，它一次写入 `(V*, min(q, max(q*, |V* ∖ caught_up|)))`，只在这个 `q` 小于 `|V*|` 时才写，否则等待；等 V 等于名单、名单长度等于 `n`、`q` 为 0 之后，交给 priority 的代码。保证：在 quorum 下已确认的提交，在切换过程中都保留，因为交接要等所有投票节点追上才做。切到 `"async"` 时代价是交接可能在投票节点宕机期间一直等待。切换之后的提交遵循新模式：`"async"` 下不保证，`"sync"` 下按 priority 规则。

#### 选择 `synchronous_node_count`

一次提交要等 `n` 个投票节点。failover 需要 `q = |V| − n` 个其它投票节点，所以其它投票节点最多可以坏 `n − 1` 个。V 是所有合格备库，所以 `|V|` 等于集群节点数减 1。

| 集群 | `synchronous_node_count` | n | q | failover 时允许离线的其它投票节点数 |
|---|---|---|---|---|
| 3 节点（V = 2） | 1 | 1 | 1 | 0 |
| 5 节点（V = 4） | 1 | 1 | 3 | 0（有 WARN，见下） |
| 5 节点（V = 4） | 2 | 2 | 2 | 1 |
| 5 节点（V = 4） | 3 | 3 | 1 | 2 |

count 越大，提交延迟越高（取第 n 快的投票节点），也要有更多投票节点在流复制，提交才能继续。

#### 标签

- `nofailover: true`（以及 `failover_priority: 0`）：节点永远不会当选，但仍然是投票节点，照常确认提交、应答 `GET /wal`。
- `nosync: true`：节点永远不是投票节点，离线时也不会被当作离线投票节点保留。
- `sync_priority`：quorum 模式下不起作用，因为所有合格备库都是投票节点（`"sync"` 模式才用它）。
- 标签从每个节点的成员记录里读取，所以改了标签要等该节点下一次心跳才生效。

#### 日志 WARN

quorum 模式下，leader 在下列情况出现时输出 WARN，情况持续时每 30 个执行器周期再输出一次：

- `synchronous_node_count is 1 with <k> eligible voters; a failover then needs almost every voter online (raise synchronous_node_count)`：`n = 1` 且合格投票节点有 3 个或更多。
- `synchronous_mode quorum without a watchdog (watchdog.mode is off): a hung primary is not fenced (zombie-primary risk)`：`watchdog.mode` 为 `off`（默认；另外两个值是 `automatic` 和 `required`）。quorum 不要求必须有看门狗，没有看门狗也不会拒绝运行。这条 WARN 仍然保留：卡住的主库自己不会被围栏，投票节点围栏之后只是它的提交会阻塞，PostgreSQL 仍在运行；见下面的僵尸主库一节。
- `every eligible voter is tagged nofailover; they vote but none of them can be elected`：所有合格投票节点都带 `nofailover`。

#### 保证覆盖什么

- 保证从 quorum 生效时开始：PostgreSQL 的 `ANY n (V)` 已生效，且 `/sync` 里是对应的 `(V, q)`。在此之前、异步模式下提交的数据不在保证范围内。计划内的模式切换是人的操作，failover 是故障，这个保证针对的是后者。
- 它覆盖已确认的提交：客户端收到 COMMIT 且没有警告。被取消等待的提交不在其内（见下一节）。
- 投票读取 WAL 位置时，旧主可能还在确认提交（`quorum.rs` 不再依赖旧主自己停下）。现在由投票节点保证：先停止从旧主复制并确认，再读 WAL 位置并应答。HA 循环在运行时，租约围栏（不变量 [L5](invariants.md)）仍会让旧主更早停下；循环停摆时，已有 `q` 个投票节点围栏之后，旧主就拿不到 `n` 个确认。
- `synchronous_mode_strict: false` 时，没有合格备库，执行器会退到空名单（异步）。这段时间的提交不在保证范围内，而且 `/sync` 为空时不会自动晋升任何节点。

#### 僵尸主库或被隔离的旧主库

旧 Primary 与投票节点失联，或进程卡住，而其它节点选出了新主，在被围栏之前它就是僵尸主库。

- **围栏。** HA 循环还在运行时，续不上锁的主库会在租约结束前自己围栏（immediate stop），比其它节点等待的锁过期时间更早。进程卡住（SIGSTOP、虚拟机冻结、循环被阻塞）时它做不到，PostgreSQL 继续运行并可写。看门狗是唯一能重置主机的办法，默认仍是 `watchdog.mode: off`，建议 quorum 集群配置 `automatic` 或 `required`，但不是必需。
- **投票节点的围栏。** 投票节点应答 `POST /vote` 之前先停止从旧主复制并确认。候选节点凑够 `q` 个投票后，最多只剩 `|V| − q − 1`（小于 `n`）个备库还在从僵尸主库复制，僵尸主库拿不到 `n` 个确认，它的 COMMIT 阻塞。在这之前它收到的确认，都来自持有该提交的投票节点，而候选节点或某个被围栏的投票节点一定持有它（`n + q + 1 > |V|`），候选节点的 WAL 位置不会落在这笔提交之前。
- **僵尸主库上的客户端会看到什么。** COMMIT 要等 `n` 个投票节点，没有人会应答，所以一直挂起。僵尸主库上的其它会话已经能读到这一行，因为 PostgreSQL 在等待结束之前就让提交在本地可见。如果客户端取消等待，或主库被关闭，PostgreSQL 会让 COMMIT 返回，并带警告 “The transaction has already committed locally, but might not have been replicated to the standby”，参见 PostgreSQL 社区对[同步复制边界情况](https://wiki.postgresql.org/wiki/PgCon_2020_Developer_Unconference/Edge_cases_of_synchronous_replication_in_HA_solutions)的讨论。这笔提交没有被投票节点确认，可能丢失。请把这个警告当作结果未知。僵尸主库上的读也可能看不到新主上的提交。
- **为什么已确认的提交仍然有保证。** 这类提交只有在 `n` 个投票节点刷盘之后才算确认。新主当选的前提是候选节点看到 `q` 个不领先于它的投票节点，并且只要有应答的节点是可写 Primary，投票就被拒绝。按上面的交集论证，新主拥有所有已确认的提交。分裂之后僵尸主库写的提交，不可能被已经跟随新主的投票节点确认。
- **仍然存在的限制。** (1) 围栏要等候选节点开始选举：在此之前僵尸主库还能拿到确认，这些提交由持有它的投票节点保证不丢。容器测试（3 和 5 节点、`n` 为 1 和 2、7 次 SIGSTOP）里，僵尸主库的最后一次确认比新主出现早 0.2 到 1.1 秒，新主出现之后确认 0 次，丢失已确认的提交 0 笔；之后它的写一直阻塞，没有超时。(2) 僵尸主库上的 PostgreSQL 仍在运行：本地读写、被取消等待的提交（见上）都还在，只有看门狗或人工停库才能结束它。(3) 无法确认围栏的投票节点（超时、PostgreSQL 低于 13）不计票，太多时不会 failover。(4) 围栏过的投票节点在有 leader 持锁之前不复制；旧主在锁过期之后回来时，它们改回跟随旧主，每次重启一次 PostgreSQL。(5) 只适用于 quorum；`sync` 和 async 不调用 `/vote`，也没有这层保证。

#### 已知限制：failover 之后或节点迟到重新加入的窗口，以及恢复

**`q` 暂时等于 `|V|` 的情况。** 有两种情况仍会把 `q` 提到 `|V|`。在 PG 18 的 3 节点和 5 节点容器里，从 `q = |V|` 出现到候选重新能赢得投票约 15 秒（开发集群 `loop_wait` 为 5 秒，窗口随 `loop_wait` 变化）：

1. failover 之后，幸存备库还没开始从新主流复制。新主这时没有合格备库，planner 把 `q` 写成 `|V|`，清空名单再重建。
2. 成员记录已过期的投票节点回来。成员记录在节点最后一次心跳之后保留 `ttl` 秒。离线时间更短的投票节点留在 V 里，回来也不改变 `q`。记录过期后它被移出 V，回来时算「新增投票节点」，`q` 加 1。

真实时间线（3 节点，PG 18，开发集群 `loop_wait` 5 秒，杀掉主库，新主出现后每秒读新主的 `GET /cluster` 里的 `sync`，只列出变化）：

```text
+0s   {"kind":"quorum","n":null,"quorum":1,"settled":null,"voters":["node2","node3"]}
+5s   {"kind":"quorum","n":1,"quorum":2,"settled":false,"voters":["node1","node3"]}
+10s  {"kind":"quorum","n":0,"quorum":2,"settled":false,"voters":["node1","node3"]}
+15s  {"kind":"quorum","n":0,"quorum":0,"settled":true,"voters":[]}
+20s  {"kind":"quorum","n":0,"quorum":0,"settled":false,"voters":["node3"]}
+25s  {"kind":"quorum","n":1,"quorum":0,"settled":true,"voters":["node3"]}
```

`+5s` 到 `+20s` 之间是窗口：先是 `q = |V|`（`+5s`），随后 `/sync` 被清空（`+15s`，`voters` 为空时 `settled` 为 `true` 只是空集合的巧合，此时没有任何节点可以被提升），投票节点回来后（`+20s`）要再过一个周期 `n` 才变回 1。`+0s` 一行是旧主留下的 `/sync`（新主还没写）。

已经关闭的情况不受影响（#90）：启用 quorum 和投票节点短暂离线，不再出现这个窗口。

**leader 还在时**，pg-ha 拒绝 switchover 和带 `candidate` 的 failover（409，不放锁、不 demote），信息形如 `quorum not settled: failover is impossible until q is relaxed (q=2, voters=2, n=1)`。在线的其它投票节点少于 `q` 个时也拒绝：`not enough voters online for the candidate to win the vote`。`q > |V| − n` 期间 leader 输出 WARN `failover is not possible until q is relaxed`（每 30 个周期一次）。请看 leader 的 `GET /cluster` 里的 `sync.settled`，等它变成 `true`。

**如果主库在窗口内丢失**，没有投票节点能赢得投票（候选最多拿到 `|V| − 1` 票），也没有人放宽 `q`，因为只有 leader 会写 `/sync`。能当选的只有 `/sync` 记录的 leader，也就是刚丢失的那个主库（不变量 [S6](invariants.md)（8））：它回来之后（停顿结束、网络恢复、进程或容器重启），先以备库启动，在线的每个投票节点都应答、没有节点比它靠前时，它自己再次当选，timeline 加 1，`/history` 里多一条 `old_leader` 与 `new_leader` 相同的记录。它不回来，集群就一直没有主库。已确认的提交不会丢：各节点的数据都在，丢的只是可用性。

先等一个 `ttl`，看前任 leader 能不能自己回来，再决定用不用 `pg-ha-ctl recover`。自愈期间投票节点照样输出下面那条 ERROR，`/replica` 约 10 秒后返回 503（`leaderless_stuck`），前任 leader 当选后恢复 200。前任 leader 回来了却不当选时，原因在它自己的日志里：`quorum vote refused: InsufficientVotes`（有在线的投票节点没应答，等它回来或等它的成员记录过期，最多约 `ttl`）；或 ERROR `This node is /sync's former leader but cannot re-campaign (...)`（有节点比它靠前或在更新的 timeline 上，等待不会好，用 `recover`）。

如何发现（前任 leader 回不来时）：

- 任意节点的 `GET /cluster` 里没有 role 为 `primary` 的成员，并且 `sync.kind` 为 `"quorum"`，`sync.quorum` 大于等于 `sync.voters` 里的名字数。非 leader 节点上 `sync.n` 和 `sync.settled` 都是 `null`（只有 leader 会读 `n`），所以要自己比较 `quorum` 和 `voters`。
- 候选节点每 60 秒输出一条 ERROR：`The cluster has no leader and this candidate cannot collect enough votes (quorum vote refused: InsufficientVotes { got: .., need: .. }); /sync has q=<q> over voters [..]. Voters that cannot answer: ..`。`q >= |V|` 时第一次被拒就输出；`q < |V|` 时从连续第二次被拒开始输出。
- 备库的 `/replica` 返回 503，带原因 `leaderless_stuck`（见「Replica 检查」），`GET /cluster` 里 `election.leaderless_stuck` 为 `true`。
- 如果 `q < |V|`，原因不同：在线并能应答的投票节点少于 `q` 个。投票节点回来、彼此之间 `GET /wal` 通了之后会自己恢复。

没用的操作（从代码得出，重启一项有容器测试佐证）：重启投票节点上的 pg-ha 或 PostgreSQL（前任 leader 只要在运行就会自己重新参选）；重启旧主（容器测试里 214 秒后集群仍然没有主库，`/sync` 不变）；`POST /failover`（指定 candidate 时返回 409，不指定时投票仍然拒绝）；`POST /switchover`（需要 leader）；用 `PUT` / `PATCH /config` 改成别的 `synchronous_mode`（执行器只在 leader 上运行，而带投票节点的 quorum `/sync` 会让投票和成员规则一直生效，不管模式写什么）。`/sync` 只有 leader 会写（不变量 [C2](invariants.md)）。没有任何 REST 端点或 CLI 命令写 `/sync`。投票节点永久丢失时有用的是下面的 `pg-ha-ctl recover`：它写一次性的 `/recovery` 授权，不写 `/sync`。

**自愈选举也在这个窗口内开始。** failover 或节点回来之后，让无主集群自愈的那次选举，选出的新 leader 在接下来约 15 秒里没有候选能赢得投票（`q` 等于 `|V|`，随后 `/sync` 为空）。如果新 leader 在这段时间内被隔离（fence）或丢失，集群没有主库，直到它回来并再次当选（S6（8））。常见原因是一次停顿让 leader 超过 `ttl − watchdog.safety_margin` 没能续锁（开发集群 ttl 15 秒、margin 5 秒，是 10 秒；默认值是 25 秒）：leader 记录 `Leader lease expired before the lock renewal completed` 并停掉 PostgreSQL，或者 DCS 写入失败，记录 `DCS write timed out`。宿主机或虚拟机暂停、挂起恢复、时钟跳变都会这样。在加入 S6（8）之前的容器测试（3 节点，PG 18）里，在新主库出现 8 秒后暂停容器 6 到 25 秒，6 次里 6 次集群没有主库；在它出现 35 秒后（窗口已关闭）暂停同样的时间，集群自己恢复了。现在暂停结束后它重新以备库启动、再次当选，见容器测试 `tests/e2e/test_quorum_recampaign.sh`。没有停顿时，自愈测试 (c) 跑了 51 次，全部自愈。已确认的提交不会丢。

前任 leader 回不来时，按下面的清单判断：每个节点的 `GET /cluster` 里都没有 `primary` 成员，`sync.quorum` 大于等于 `sync.voters` 的个数，`election.leaderless_stuck` 为 `true`。解决办法是 `pg-ha-ctl recover`，对任意一个节点执行。下面是这个状态下的真实输出（3 节点，node1 被 fence，node3 是候选节点，node2 是在线但落后的投票节点）：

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

执行它最后打印的 `recover --lost ... --digest ...` 命令。测试里 node3 在授权 1 秒后成为主库，node1 和 node2 跟随它，`/sync` 重新生成，`leaderless_stuck` 变回 `false`。没有任何 quorum 规则保护的只有被 fence 的 leader 在 `synchronous_standby_names` 为空期间确认的提交，这就是窗口本身（异步，和任何异步 failover 一样）。

前提：`synchronous_commit` 不得为 `off`。否则提交在本地刷盘之前就向客户端确认，quorum 的选举规则（包括前任 leader 重新参选和 `recover`）都保证不了已确认的提交不丢。pg-ha 不强制这一点：quorum 模式下，pg-ha 配置的值（本地配置或 `/config` 的 `postgresql.parameters`，后者优先）为 `off` 时，leader 每 10 分钟记一条 WARN `synchronous_commit is off while synchronous_mode is quorum`，不拒绝启动。按角色、数据库或会话设置的值 pg-ha 看不到，也不能设为 `off`。

调参：`ttl − watchdog.safety_margin` 应该大于你预计宿主机上最长的停顿（虚拟机暂停、快照、热迁移）。加大 `ttl` 时 `retry_timeout` 和 `loop_wait` 也要满足「HA 时间参数约束」里的规则。默认值不变。

**自动恢复：双重故障后回来的节点。** 主库被杀，新晋升的主库在它的 end-of-recovery checkpoint 完成之前也被杀，两个节点再启动。第二个节点以没有上游的备库启动，它的 `pg_control` 检查点还在旧时间线，pg-ha 过去因此发布旧的时间线，把它当成落后的节点，选举一直拿不到证据。现在 pg-ha 还读 `pg_control_recovery()` 的 `min_recovery_end_timeline` / `min_recovery_end_lsn`：重放位置达到这个 LSN 时，它记录的时间线才算数（只作下界，只会少报，不会多报）。PG 18 的容器测试（3 节点和 5 节点）里这个节点显示 `min_recovery_end_timeline = 2`，集群在没有任何命令的情况下选出主库，写入端确认过的行一行不丢。同一次修复让被拒绝投票和「不是最健康节点」的周期也刷新成员记录，让这类备库不会因记录过期而不被算作投票节点，并把这种启动后的备库标成 `replica`（以前是 `uninitialized`）。

**投票如何计较旧 timeline 上的节点（前缀规则）。** 候选在 timeline `T` 上时，在较旧 timeline 上的投票节点通常不计票（不同 timeline 的 LSN 不能比较）。例外：候选自己的 `pg_wal/<T>.history` 写明那条 timeline 是它的祖先、在切换点 `S` 结束，而该投票节点的实时位置 `<= S`。这时它的 WAL 是候选 WAL 的前缀，候选拥有它可能确认过的一切，所以算一票。PG 18 的 3 节点容器测试里，第二次被杀的新主（timeline 3）回来时，唯一的另一个投票节点还停在 timeline 2 的切换点上，靠这条规则集群在 12 秒内自己选出主库，已确认的行一行不丢。超过 `S` 的节点、timeline 不在候选历史里的节点照旧不计票；更新 timeline 上的节点照旧拒绝。只有候选在最新 timeline 上（见 [invariants.md](invariants.md) 1a「D6」）时才用这条规则，用了 `pg-ha.accept_timeline_loss` 覆盖或历史文件读不出时不用。

**失去多数派时备库不重启。** 备库只在它要跟随的 leader 锁得到确认时，才为了改 `primary_conninfo` 而重启（或停止）PostgreSQL：本地 Raft 节点看得到一个有多数派的 leader，上游节点能应答 `GET /wal`，并且锁持有者报告 `pg_in_recovery=false`。否则 PostgreSQL 保持运行，每分钟一条 WARN `Not restarting PostgreSQL to follow <node>: <原因>`，下一个周期再试。这样，在多数节点挂掉、本地只读到已死节点的旧锁时，备库不会因为重启丢掉它已流复制到的 timeline。

**这个修复覆盖不到的情况（尚未覆盖的残余）**：幸存的备库已经重放了新时间线的 WAL，之后在没有接收进程的情况下重启，`pg_control_recovery()` 仍然是旧时间线，它发布的时间线偏低。偏低只会让它在选举里输给知道更多的节点，或被拒绝，不会造成丢提交；但如果知道新时间线的节点永远不回来，这些备库没有证据可用，集群仍然没有主库，这时 `/replica` 会按上面的规则变成 503，需要运维介入。如果晋升之后所有幸存的投票节点都在没有上游的情况下重启过，它们要等到下一个 restartpoint（最长 `checkpoint_timeout`，默认 5 分钟）把检查点 timeline 推进到新 timeline 之后，才会发布正确的 timeline，自愈可能要等这么久。

**手工恢复：`pg-ha-ctl recover`。** 适用于投票节点永久丢失（节点被销毁、磁盘丢失）、投票凑不齐 `q` 票而集群没有主库的情况。它不写 `/sync`，没有 `--force`。由运维点名丢失的投票节点，集群状态与解释时不一致就拒绝。
1. 不带参数的 `pg-ha-ctl recover` 只读。它向每个成员读 `GET /wal`（不发 `POST /vote`，那会隔离投票节点），打印四种结论之一，并给出退出码：0 无事可做（leader 锁存在），3 集群会自己恢复（正常投票已经能通过，等待即可），4 被拒绝（打印原因：没有锁的可写主库、pause 模式、`/config` 无效、没有投票节点有资格参选、仍在线且更靠前的投票节点无资格参选）或需要确认，1 错误，2 用法错误。需要确认时，它打印候选、要声明丢失的投票节点、风险和带 digest 的完整执行命令：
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
2. `recover --lost node5 --digest <digest>` 在你调用的节点上重新评估，只有点名的集合等于当前无法计票的投票节点、digest 等于当前算出的值时才执行（LSN 不在 digest 里，投票时会重新读）。随后写一次性的 DCS 键 `/recovery`（只能创建、TTL 等于 leader 锁 TTL，默认 15 秒），并最多等 60 秒直到 `GET /cluster` 显示候选成为主库（`--no-wait` 不等）。已有授权时再次执行会被拒绝（退出码 4，「already authorized」）；`recover --cancel` 删除未使用的授权。`GET /cluster` 在授权有效期内显示 `recovery`（`candidate`、`lost`、`timeline_loss`、`named_online`、`expires_in_ms`），`/history` 以 `quorum_recovery` 记录这次晋升，原因形如 `quorum recovery: accepted loss of node5; timeline loss: no`。
3. 只有被点名的候选使用授权，且仅在 leader 锁空闲、`/sync` 和 `/timeline` 与解释时一致时使用。它重新跑一轮 `POST /vote`：点名集合之外的每个投票节点都要应答，在同一 timeline 上且没有更靠前，任何地方都没有可写主库；被点名但仍然应答的节点也会被检查，若它更靠前就拒绝投票。新主在 `pg_ctl promote` 之前把 `synchronous_standby_names` 设为 `ANY 1 (在场的投票节点)`。任何一次拿到 leader 锁都会删除授权。候选若挂掉，授权在 TTL 后过期，再次解释会得到新的 digest。
**丢失的含义。** 只有被点名的投票节点持有、且在 quorum 下已确认的提交会被放弃。丢失的投票节点数不超过 `|V| - q - 1` 时不会丢提交；解释里的 `risk.possible` 告诉你属于哪种情况。丢失的节点如果回来，会被 `pg_rewind` 回到新主的历史，只有它持有的行会消失（容器测试用真实 PostgreSQL 验证）。已死主库当时生效的 `n` 不存在 DCS 里；它的 `postgresql.auto.conf` 可能显示这个值，只能当作提示，因为在写文件和 reload 之间崩溃会让它差一步。
**所有投票节点在线且 `q >= |V|`。** 正常投票需要 `q` 个其它投票节点，`q >= |V|` 时不管多少节点应答都通不过；本来由已死的主库放宽 `q`。它回不来时，`recover` 只在这一种状态下提供出路：所有投票节点应答、没有可写主库、投票永远通不过。它点名一个在线投票节点（位置最低的那个）作为放弃对象（`risk.named_online`，解释里写 `online voter given up: node4`）。可能丢的东西：任何投票节点持有的、已确认的提交都不会丢。候选是最靠前的投票节点，在它的 timeline 上应答的其它投票节点持有的都是它 WAL 的前缀；投票会重新读位置，被点名的节点（或任何投票节点）更靠前时以 `BehindPeer` / `HigherTimeline` 拒绝，所以只有被点名节点持有的提交不会被悄悄丢掉。没有任何投票节点持有过的提交（`/sync` 异步期间确认的）本来就不受 quorum 保护，与任何一次故障切换相同。其它场景的规则不变：被点名但本可以被正常计票的在线节点仍被拒绝（`the voters that cannot be counted now are [..], not [..]`），更靠前且不能参选的节点仍会阻止恢复。被点名节点之后的处理：和所有投票节点一样被投票隔离；新主在 `pg_ctl promote` 之前安装的 `ANY 1 (...)` 不包含它（所以它既不能确认也不能卡住最初的写入）；它赢不了选举（它自己的投票仍需要 `q` 个其它投票节点）；它像普通备库一样跟随新主，WAL 分叉时会被 rewind，开始流复制后由 executor 把它加回投票集合。`/history` 记录 `quorum recovery: accepted online voter node4 (...)`，`GET /cluster` 的 `recovery.named_online` 为 `true`。持有候选 WAL 前缀的旧 timeline 投票节点（位置在候选 history 文件里的切换点或之前）和投票时一样计票。由单元测试、HA 循环测试、模型测试（`stuck_q_*`）以及 PG 18.7 的 5 节点容器验证：先 switchover，再在 `/sync` 为 4 个投票节点 `q=4` 时杀掉新主；由 timeline 1 节点给出的解释点名一个在线投票节点，执行后候选升主，61 个已确认 id 缺失 0 个，之后所有节点都以主库的数据流复制。
**要求与限制。** （1）所有节点必须运行相同版本的 pg-ha：应答的成员报告了另一个版本或没有报告版本时，执行会被拒绝（`GET /wal` 带 `pg_ha_version`），候选也会忽略其它版本写入的授权。从 0.1.25 升级的集群必须先升级完。（2）`GET` / `POST` / `DELETE /recovery` 与其它管理端点使用同一套 Basic Auth / mTLS。（3）DCS 必须可读：3 个节点时，丢了主库再丢一个投票节点也就丢了 Raft 多数派，没有幸存节点能写授权；丢失投票节点的容器测试用 5 个节点（3 个节点时只丢主库会自己恢复）。（4）所有投票节点都在线、投票仍然失败时（例如 3 个投票节点全部在线、`q=3`、没有 leader），只有已死的主库能放宽 `q`，所以 `recover` 会提议放弃一个在线的投票节点（位置最低的那个，位置相同时取名字较大的），并打印 `online voter given up: node4`。见上面「所有投票节点在线且 `q >= |V|`」。（5）在 PG 18.7 和 PG 16、5 个节点上的实测：执行后约 5 秒候选在 `/primary` 上应答 200，新主上第一次被确认的写入在开始执行命令后约 14 秒；多出来的几秒原因没有调查。
#### 要求：所有节点使用相同版本的 pg-ha

启用 `"quorum"` 要求所有节点运行相同版本的 pg-ha，不支持混合版本，也不能滚动切换。旧版本不认识 `/sync` 的 `kind` 字段（缺省的 `kind` 表示 priority）、投票和 `GET /wal`；v0.2.0 之前的版本回答的 `wal_position` 是数字，v0.2.0 的节点读不懂，反过来也一样。请先升级所有节点，在每个节点上检查 `GET /wal`，最后再 PATCH `synchronous_mode`。

### 配置参数

#### 动态配置（存储在 DCS `/config`，运行时通过 API 修改）

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `synchronous_mode` | string | `"async"` | 复制模式，只接受三个小写字符串：`"async"` 异步复制（`synchronous_standby_names` 被清空）、`"sync"` 同步复制(按优先级，`FIRST N (...)`)、`"quorum"` 法定人数同步复制（`ANY N (...)`）。布尔值（`true` / `false`）、`null`（显式置空，不等于不设置）、`"on"` / `"off"` 和其它拼写或大小写（如 `"Sync"`、`"QUORUM"`）一律被拒绝 |
| `synchronous_mode_strict` | bool | `false` | 无可用 sync standby 时的行为：`false` = 退化为异步继续写入；`true` = 阻塞所有写入 |
| `synchronous_node_count` | u32 | `1` | 需要多少个同步备库确认。`FIRST N` / `ANY N` 中的 N |
| `maximum_lag_on_syncnode` | u64（字节） | 不设 = 关闭 | 备库落后 Primary 超过这么多字节（`flush_lsn` 差值）时，不把它算作合格同步备库、不加进 `/sync`。没有「禁用」哨兵值，`None`（不设置或 PATCH 为 `null`）就是关闭 |

**`maximum_lag_on_syncnode` 如何取值**：这是对**同步备库**的 lag 门槛，lag 从 Primary 的 `pg_stat_replication` 实时计算（单位字节）。取一个明显高于正常峰值 lag 的值：设太小会在写入高峰时频繁把备库踢出 `/sync`、触发两阶段过渡窗口；设太大则失去意义。先用 `SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), flush_lsn) FROM pg_stat_replication;` 观察正常和高峰时段的实际 lag，再取峰值之上的量级（例如峰值 10 MB 则设 64 MB）。不确定时先不设（关闭），只靠「实际正在流复制」这一条筛选。

**Failover / Switchover：** `synchronous_mode` 为 `"sync"` 或 `"quorum"` 时，只有当前 `/sync` 名单中的节点可以成为新主；指定不在名单中的 `candidate` 会返回 409。名单为空时（包括两阶段过渡窗口中 `/sync` 暂时收缩为空）不会自动晋升（保已确认事务）。

**三种取值**：

| 值 | 名称 | `synchronous_standby_names` |
|----|------|------------------------------|
| `"async"`（默认） | 异步复制 | 空，不设同步备库 |
| `"sync"` | 同步复制(按优先级) | `FIRST N (...)`，按 `sync_priority` / `nosync` 选备库 |
| `"quorum"` | 法定人数同步复制 | `ANY N (...)`，由 Quorum 执行器维护 |

只接受上表中的小写字符串，其它值（包括旧的 `true` / `false`）都会被拒绝：`PATCH` / `PUT /config` 返回 **400**，错误信息列出可接受的值，且不写入 DCS。
> ⚠ **quorum**：投票、`GET /wal`、mark 与 gate 如何工作，如何启用和关闭，僵尸主库警告，以及仍然存在的已知限制（`q` 暂时等于 `|V|` 时丢了主库，集群会没有主库），见上面的「法定人数同步复制」。做有破坏性的操作之前，请看 leader 的 `GET /cluster` 里的 `sync.settled`。

**已存入 DCS 的无效配置**（例如开发集群里遗留的 `synchronous_mode: true`，或手工改坏）不会被任何节点应用，也不会退化成 `"async"`：运行中的节点保留上一份有效配置，并以 ERROR 级别记录出错的键和可接受的值（同一内容每 60 秒最多一条）；刚启动、还没有任何有效配置的节点不改动同步复制、不参与选举，直到用 `PUT /config` 写入有效配置。此时对已存无效配置做 `PATCH` 返回 **409**。`bootstrap.dcs` 里的无效值会使节点启动失败。

**启用 `"quorum"` 的要求**：所有节点必须运行相同版本的 pg-ha，不支持混合版本；节点之间要能访问彼此的 REST 端口以读取 `GET /wal` 和 `POST /vote`；建议配置看门狗（不是必需）。详见「法定人数同步复制」。

**如何选择**：
- 大多数场景用 `synchronous_mode: "sync", strict: false, count: 1` — 正常时同步保护，极端时不停服务
- 金融/订单场景用 `strict: true` — 宁可停服务也不丢数据
- 5 节点集群可考虑 `count: 2` — 数据存 3 份才确认
- 一个慢备库不应该拖住写入，或者有 5 个及以上节点、用 `count: 2` 或更大、希望 failover 时还能再坏一个节点，可以用 `synchronous_mode: "quorum"`。启用的前提是所有节点相同版本、节点之间能访问 `GET /wal` 和 `POST /vote`，建议配置看门狗（不是必需）

#### 节点标签（在 `pg-ha.yml` 中配置）

| 标签 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `nosync` | bool | `false` | 设为 `true` 时该节点永远不会成为 sync standby（适合跨机房灾备节点） |
| `sync_priority` | u32 | `0` | 同步备库优先级，数值越大越优先被选为 sync standby |

配置示例：
```yaml
# 节点 A：优先作为 sync standby
tags:
  sync_priority: 10

# 节点 B：同机房，次优先
tags:
  sync_priority: 5

# 节点 C：异地灾备，不参与同步
tags:
  nosync: true
```

### 开启与验证

```bash
# 1. 开启同步复制
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{
    "synchronous_mode": "sync",
    "synchronous_mode_strict": false,
    "synchronous_node_count": 1
  }'

# 2. 等待一个 HA cycle（默认 loop_wait 秒）后检查 Primary
docker exec <primary-container> \
  psql -U postgres -Atc "SHOW synchronous_standby_names;"
# 示例: FIRST 1 ("node2")

# 3. 确认实际复制状态
docker exec <primary-container> \
  psql -U postgres -c \
  "SELECT application_name, state, sync_state FROM pg_stat_replication;"
# sync_state = sync / async / potential

# 4. 用健康检查交叉验证
curl -s -o /dev/null -w "%{http_code}\n" http://localhost:8008/sync   # Primary → 503
curl -s -o /dev/null -w "%{http_code}\n" http://localhost:8009/sync   # sync standby → 200
curl -s -o /dev/null -w "%{http_code}\n" http://localhost:8010/async  # async standby → 200

# 5. 关闭同步复制
curl -u admin:secret -X PATCH http://localhost:8008/config \
  -H 'Content-Type: application/json' \
  -d '{"synchronous_mode": "async"}'
```

### Bootstrap 预设

在 `pg-ha.yml` 的 `bootstrap.dcs` 段可预设集群初始化时的同步配置：

```yaml
bootstrap:
  dcs:
    synchronous_mode: "sync"
    synchronous_mode_strict: false
    synchronous_node_count: 1
```

此配置只在集群首次 bootstrap 时由第一个初始化成功的节点写入 DCS。之后所有修改必须通过 `PATCH /config` API。所有节点的 `pg-ha.yml` 都应包含相同的 `bootstrap.dcs` 段，因为无法预知哪个节点会先完成初始化。

### 当前范围与限制

- 已实现：动态开启/关闭、自动计算 `synchronous_standby_names`（`"sync"` 用 Priority / `FIRST N`，`"quorum"` 用 `ANY N`）、节点变动时自动更新、两阶段写入（DCS `/sync` 始终是 PG 名单的子集）、`maximum_lag_on_syncnode` lag 门槛、「实际正在流复制」筛选（必须出现在 `pg_stat_replication`）、strict 用不可满足的占位名单真正阻塞写入（不是 `'*'`）、发布 DCS `/sync`、`/sync` `/async` 健康检查、Failover / Switchover 时强制 `/sync` 成员资格、quorum 模式与 failover 时的实时 WAL 投票和 `GET /wal`
- quorum 的限制：failover 之后，或成员记录已过期的投票节点回来时，`q` 暂时等于 `|V|`。此时丢了主库，集群就没有主库；投票节点永久丢失时，用 `pg-ha-ctl recover` 点名并接受丢失（见「法定人数同步复制」里的「已知限制」）
- `maximum_lag_on_failover`（已实现）：选举会读。落后当轮合格候选里最大 `wal_position` 超过该字节数的节点不参选；`null` 或省略表示关闭。quorum 模式下投票时用实时位置检查同一个阈值

---

## Standby cluster

把下面的对象 PATCH 进 `/config` 后，持有 leader lock 的节点不再把自己提升成可写 Primary，而是作为 standby leader 从远端 PostgreSQL 拉 WAL。本地副本仍从这台 standby leader 复制。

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

可选字段：`restore_command`、`create_replica_methods`。复制用户和密码用本节点 YAML 里的 `postgresql.replication`，不会写进这份动态配置。

`Ha::cascade_promote` 能删掉 `standby_cluster` 并 promote，但没有对应的 REST 或 `pg-ha-ctl` 子命令。健康检查里有 `GET /standby-leader`（200 表示本节点是 standby leader）。

---

## 节点维护

### Graceful Shutdown 流程

```bash
# 方式 1: systemd
sudo systemctl stop pg-ha

# 方式 2: 直接发信号
kill -SIGTERM $(pidof pg-ha)

# 方式 3: Docker
docker stop pg-ha-node1
```

pg-ha 收到第一个 SIGTERM 或 SIGINT 后（`Ha::graceful_shutdown`）：

1. HA 循环停止。REST API 继续服务，但 `/primary` 从这一刻起一律 503，其他节点的 Proxy 不再把新写路由到本节点；`/node`、`/cluster` 照实报告角色和锁，`/liveness` 在 drain 期间会变 503（没有 HA 周期）。Proxy 的监听任务也还在 accept。pg-ha 从此不再启动 PostgreSQL，管理命令（switchover、restart 等）一律被拒绝：`Graceful shutdown in progress; command rejected`。
2. 若本节点记为持锁而 leader 租约已经到期（例如本节点被分区），跳过 drain、CHECKPOINT 和删除锁，直接写 `standby.signal` 和标记，再 `pg_ctl stop -m immediate`（ERROR `Leader lease already expired at shutdown; skipping drain, CHECKPOINT and lock release, fencing PostgreSQL (immediate stop)`）。
3. drain：等待 `shutdown.drain_timeout_secs`（默认 30 秒）。只等待，不会主动关掉已有 TCP。持锁时每个 `loop_wait` 续一次锁，最后一次在 drain 结束时；续锁失败就立即围栏（`immediate` 停库），不 CHECKPOINT、不删除锁。pause 下续锁失败只记 WARN，不围栏，drain 继续。
4. CHECKPOINT（只在持锁时）和停库，两步合起来必须在最后一次续锁的租约内完成：`ttl − safety_margin`，默认 25 秒，docker 开发集群 10 秒（日志 INFO 写明剩余秒数）。停库先 `pg_ctl stop -m fast`，失败再试一次 `-m immediate`。时间到了还没完成，就丢下剩余步骤，按租约到期围栏（`standby.signal` + rewind 检查标记，再 `-m immediate`），锁不删除，等 TTL 过期。
5. 确认 PostgreSQL 已停之后才删除 leader lock（一次 DCS 写，最多等 `retry_timeout` 秒）。删除成功后，其他节点在各自下一个 HA cycle（不超过 `loop_wait`）里可以选举；删除失败则要等到 lock TTL。
6. PostgreSQL 可能可写却停不掉时，pg-ha **不退出**，见下文「关停卡住」。pg-ha 绝不在 PostgreSQL 还可能可写时带着锁退出。

停库前，若 PG 以主库运行（或观测不到），pg-ha 先写 `standby.signal` 和 rewind 检查标记（日志 `Created rewind-check marker: stopped by graceful shutdown`）、删除 `primary_conninfo`，再停库。下次启动时 pg-ha 按启动规则以备库启动它；它上次是主库的话，要经选举 promote 才重新成为主（timeline +1），或在别人持锁时先做一次 rewind 检查再跟随。关停时 PostgreSQL 不应答的备库也会被这样处理：它会被删除 `primary_conninfo`，下次启动后由跟随路径重新配置上游（多一次重启），并多一次 rewind 检查。观测在 recovery 的 PostgreSQL 停不掉时：本节点持锁，或没有 `standby.signal`（如 `recovery.signal` 的归档 / 时间点恢复，恢复结束时会自己 promote），都算可能可写，pg-ha 不退出（见「关停卡住」），每轮只再停库，不 promote，也不给没有 `standby.signal` 的 recovery 补写 signal；只有不持锁、有 `standby.signal` 的备库停不掉时，pg-ha 记 ERROR `PostgreSQL (a standby with standby.signal, not the leader lock holder) could not be stopped; exiting, nothing promotes it` 后退出。

**先 switchover 再停主库。** 直接停主库时，drain + CHECKPOINT + 停库整段时间（默认 30 秒以上）都没有可写主：锁被续着，别的节点不接管，`/primary` 处处 503。switchover 之后再停旧主（现在是 Replica）没有这段写不可用；做不到时，可把主库的 `drain_timeout_secs` 调短。

**systemd `TimeoutStopSec`** 必须大于 `drain_timeout_secs` + CHECKPOINT + 停库 + 删除锁的时间：持锁节点的 CHECKPOINT + 停库不超过 `ttl − safety_margin`，不持锁的节点停库最多约 2 × 60 秒（postmaster 响应后的等待，快速一次、立即一次；postmaster 不响应时每次 5 秒就放弃），删除锁最多 `retry_timeout`。默认配置下 30 + 25 + 10 = 65 秒，不持锁节点 30 + 120 秒，部署指南的示例用 180 秒。超时后 systemd 发 SIGKILL，pg-ha 被杀，上面的规则就无法执行：`KillMode=mixed` 时 SIGKILL 会杀掉 unit cgroup 里的所有进程，包括 pg-ha 启动的 PostgreSQL（它崩溃而不是留着可写）；PostgreSQL 不在 pg-ha 的 cgroup 里时会继续可写，锁过期后没人围栏它。Docker 同理：`docker stop -t <秒>` 要大于上面的时间，容器的 PID 1 是 tini，pg-ha 是它的子进程；pg-ha 被杀时 tini 随之退出，PostgreSQL 一起被杀。停不掉 PostgreSQL 时 pg-ha 会一直不退出，systemd / Docker 最终会 SIGKILL 它，所以出现「关停卡住」的 ERROR 时要在超时前按下面的步骤处理。

关停相关日志：

| 日志 | 含义 |
|------|------|
| INFO `Draining in-flight connections (the leader lock is renewed every loop_wait)` | drain 开始 |
| ERROR `Leader lock renewal failed during shutdown drain; fencing PostgreSQL (immediate stop) and not releasing the lock` | drain 期间续锁失败，围栏停库，不删除锁 |
| WARN `Leader lock renewal failed during shutdown drain in pause mode; not fencing (pause mode), continuing the shutdown` | pause 下续锁失败，不围栏，继续关停 |
| INFO `Shutdown drain finished; leader lock renewed. CHECKPOINT and the PostgreSQL stop must finish within <n>s (leader lease), otherwise PostgreSQL is fenced` | drain 结束，CHECKPOINT + 停库的时间预算 |
| WARN `pg_ctl stop -m fast failed during shutdown (...); retrying once with -m immediate` | 快速停库失败，改用立即停库再试一次 |
| ERROR `Leader lease expired before CHECKPOINT and the PostgreSQL stop finished during shutdown; fencing PostgreSQL (immediate stop) and keeping the leader lock` | 收尾超出租约，围栏停库，锁不删除 |
| INFO `Leader lock released after PostgreSQL stopped` | 停库后删除了锁 |
| ERROR `Leader lock kept: the delete failed or was rejected; it expires after its TTL` | PostgreSQL 已停，删除锁失败，等 TTL 过期 |
| ERROR `Graceful shutdown could not stop PostgreSQL; pg-ha keeps running instead of exiting ...` | 关停卡住，见下文，每个 `loop_wait` 重复一次 |
| WARN `Graceful shutdown: PostgreSQL is still running without the leader lock; stopping it again (immediate)` | 关停卡住且本节点不持锁：这一轮只再停一次库，不参选、不跟随、不 promote |
| ERROR `PostgreSQL (a standby with standby.signal, not the leader lock holder) could not be stopped; exiting, nothing promotes it` | 不持锁、有 `standby.signal` 的备库停不掉，pg-ha 退出，备库留着运行，需要手工停 |
| WARN `Received SIGTERM during graceful shutdown; pg-ha exits only after PostgreSQL has stopped` | 关停期间又收到信号：不退出，只让下一轮立即重试停库 |
| INFO `Graceful shutdown complete: <结果>` | pg-ha 退出 |

#### 关停卡住（PostgreSQL 停不掉）

现象：

- 每个 `loop_wait` 一条 ERROR：`Graceful shutdown could not stop PostgreSQL; pg-ha keeps running instead of exiting while PostgreSQL may be writable (while the postmaster answers the stop request it keeps renewing the leader lock, so no other node promotes; if it does not answer, the lock is no longer renewed and expires). Stop PostgreSQL manually as the PostgreSQL OS user: <bin_dir>/pg_ctl stop -D <data_dir> -m immediate; pg-ha then releases the lock and exits`
- pg-ha 进程（容器）不退出；本节点还持锁时，`/cluster` 仍显示它是 leader，所有节点的 `/primary` 都是 503，集群没有可写主，也不会换主。
- 再发 SIGTERM / SIGINT 不会让它退出，只会让下一轮立即重试停库。

这是故意的：pg-ha 一退出，锁就会过期，别的节点会 promote，而这台 PostgreSQL 还可能可写，没人再围栏它。处理：

```bash
# 1. 看 PostgreSQL 为什么停不掉
tail -n 100 $PGDATA/pg_log.log
# 2. 以 PostgreSQL 的 OS 用户手工停库（ERROR 里给出了完整命令）
sudo -u postgres /usr/lib/postgresql/18/bin/pg_ctl stop -D $PGDATA -m immediate
#    pg_ctl 本身不能用时：
sudo -u postgres kill -QUIT $(head -1 $PGDATA/postmaster.pid)
# 3. pg-ha 在一个 loop_wait 内发现 PostgreSQL 已停，删除锁并退出
#    （日志 Leader lock released after PostgreSQL stopped，然后 Graceful shutdown complete）
```

不要在 PostgreSQL 还在跑时 `kill -9` pg-ha。

**postmaster 被冻结时**（SIGSTOP、虚拟机挂起）：停库每次最多 5 秒就返回，HA 循环不会被卡住，`/liveness` 不会因此变 503。postmaster 5 秒内既不退出也不响应时，日志 WARN `postmaster did not acknowledge the stop request within 5s (frozen?); the stop is not confirmed`，停库按失败处理，pg-ha 每轮以 `immediate` 重试。停止信号已经送达，postmaster 一恢复运行就会执行。此时持锁节点（关停或 switchover 的停库）**不再续锁**：锁在 `ttl` 内过期，别的节点接管（关停时节点仍继续运行并重试停库，不退出）。上面「故意的」取舍只适用于 postmaster 已应答的慢停库和 `pg_ctl` 自己失败的情形，这两种仍然占锁、续锁。冻结情形的代价：`watchdog.mode: off` 下，冻结 postmaster 的已建立后端连接在 postmaster 恢复运行前仍可能写入，async 下新主 promote 之后的这些已确认写入会在旧主 rewind 时丢失（与没有挂起停库的冻结主库被接管是同一个取舍）；看门狗开启（`automatic` / `required`）时，不再喂狗，主机在狗超时后被重置，所有后端一起死。处理：恢复 postmaster（`kill -CONT <postmaster pid>`，或恢复虚拟机），排队的停止信号随即生效；确实无法恢复时，在机器层面结束整个 PostgreSQL 进程（postmaster 和它的后端，或重启主机），pg-ha 发现 PostgreSQL 已停就收尾。只结束 postmaster 不够：已建立的后端连接在它们自己退出前仍可能写入。旧主之后以备库启动并做 rewind 检查。

#### switchover 卡住

现象：`POST /switchover` 返回 error `Switchover initiated, but stopping PostgreSQL failed: ...; pg-ha keeps fencing it and holds the leader lock`；之后每轮日志 WARN `PostgreSQL stop is still pending; holding the leader lock and fencing again`，`/cluster` 仍显示旧主持锁，候选不会 promote，`/primary` 处处 503。postmaster 已应答、只是停得慢，或 `pg_ctl` 自己失败时，pg-ha 每轮续锁并重试 `pg_ctl stop -m fast`，保证这台可能可写的 PostgreSQL 停掉之前没有别的节点 promote。postmaster 对停库请求没有应答（被冻结）时不是这样：pg-ha 立即停止续锁，每轮以 `immediate` 重试停库，锁在 `ttl` 内过期，候选（候选不在线时由其他备库）按 `/failover` 接管，细节与代价见「关停卡住」末尾。

处理与「关停卡住」相同：看 `$PGDATA/pg_log.log`，以 PostgreSQL 的 OS 用户执行 `pg_ctl stop -D $PGDATA -m immediate`（或 `kill -QUIT`）。下一轮 pg-ha 发现 PostgreSQL 已停，释放锁，候选按 `/failover` 接管；旧主之后以备库启动并做 rewind 检查。

### 计划维护操作顺序

**维护 Replica 节点：**

```bash
# 1. 确认节点是 replica
curl -s http://node2:8008/node | jq .role
# → "replica"

# 2. 停止节点
sudo systemctl stop pg-ha

# 3. 执行维护（升级 OS、更换硬件等）

# 4. 启动节点
sudo systemctl start pg-ha

# 5. 验证重新加入
curl -s http://node2:8008/health
curl -s http://node1:8008/cluster | jq .
```

**维护 Primary 节点：**

```bash
# 1. 先 switchover 到其他节点
curl -u admin:secret -X POST http://node1:8008/switchover \
  -H 'Content-Type: application/json' \
  -d '{"leader": "node1", "candidate": "node2"}'

# 2. 等待切换完成
sleep 5
curl -s http://node2:8008/primary  # 确认 node2 成为 Primary

# 3. 停止 node1（现在是 Replica）
sudo systemctl stop pg-ha

# 4. 执行维护

# 5. 启动 node1（自动作为 Replica 加入）
sudo systemctl start pg-ha
```

---

## 在线添加节点

在一个健康的集群上加一个节点，新节点先以 Raft learner 加入：它接收日志和快照，不参与投票，不影响多数派的大小。集群里的 PostgreSQL 不动：新节点在 Raft 成员身份建立后自己从主库克隆数据并作为备库跟随。这一版提供添加、提升为投票成员（含回滚一次没做完的提升）和移除（见「在线移除节点」）；同名同地址的原地替换还没有做。

**前提。** 集群是健康的：每个投票成员都在线并已追上日志（落后不超过 100 条），主库持有 leader 锁，没有暂停（`pause`）、没有未用完的 `/recovery` 授权、没有待执行的 switchover 或 failover；quorum 同步模式下 `sync.settled` 为 `true`。成员总数（投票成员加 learner）最多 15 个。任一条件不满足时 `pg-ha-ctl member add` 得到 409 `member_change_refused`，`details.reason` 指出是哪一条，条件恢复后重新执行即可。

**1. 配置新节点。**

```yaml
name: node4                       # 新名字，不能与现有成员重名（不分大小写）
scope: prod-cluster               # 与集群相同
namespace: service               # 与集群相同
raft:
  self_addr: "10.0.1.4:2380"      # 新地址，不能是现有成员的地址
  partner_addrs:                  # 写全部现有 Raft 节点
    - "10.0.1.1:2380"
    - "10.0.1.2:2380"
    - "10.0.1.3:2380"
  data_dir: /var/lib/pg-ha/raft   # 必须是空目录
  tls: { ... }                    # 成员证书，SAN 含 10.0.1.4（或本节点的主机名）
```

- Raft 目录和 PGDATA 都必须是空的（`not_pristine` 会拒绝有 Raft 状态的节点）。REST 凭据、CA 与集群一致。
- `partner_addrs` 要写全部现有 Raft 节点：mTLS 下 leader 连接新节点时，新节点靠这份列表里的主机接受 leader 的证书。这些主机在加入之后仍留在 mTLS 允许名单里。地址按字面比较，DNS 名字不会被解析：用 IP 和用域名指向同一台机器时，pg-ha 发现不了它们是同一个地址。
- 新节点是 learner 的同时也是同步候选：默认它会进入同步复制的名单。只想作为只读副本或异地容灾节点时，在它的 `tags` 里设置 `nosync: true`；不想让它被提升为主库设置 `nofailover: true`；不想让代理把读流量发给它设置 `noloadbalance: true`。RO 代理不会因为复制滞后而剔除刚加入的副本，追赶数据期间想挡住读流量就设置 `noloadbalance`，或在外部负载均衡器上用 `/replica?lag=`。
- 克隆源（主库或 `clonefrom` 节点）的 `pg_hba.conf` 要允许新节点的复制连接，`max_wal_senders` 要留出一个余量。

**2. 启动新节点，取它的 `node_id`。** 启动日志第一批里有 `Raft node identity` 一行，含 16 位十六进制的 `node_id`。新节点发现集群已存在而自己不是成员，会进入「等待被加入」状态，日志给出完整的命令（见场景 5a）。它的 REST 端口最多要 30 秒才会启动，`member add` 不需要它：命令发给任一现有成员的 REST，leader 访问的是新节点的 Raft 端口。

**3. 在任一现有成员上执行。**

```bash
pg-ha-ctl --endpoint http://node1:8008 member add \
  --name node4 --addr 10.0.1.4:2380 --node-id <node_id>
pg-ha-ctl --endpoint http://node1:8008 member list
```

`--name`、`--addr`、`--node-id` 都必须给，`--node-id` 要与新节点日志里的值一致，写错得到 409 `joiner_mismatch`（`details.reason` 为 `node_id`）。成功时打印 `[200]` 和说明，以及每条提示（例如 `notice: even_voter_count`）。命令是幂等的：同一个 id、同一个地址已经是成员时返回 200 `already_member`，不改任何东西，所以因为超时或 leader 切换而不确定结果时，直接再执行一次。`member list` 读 `GET /cluster` 的 `membership`，列出名称、node_id、地址、角色、是否追上和落后的日志条数，最后一行是 `Change: none`，联合配置时是 `Change:` 加那条变更的 JSON；节点没有报告成员表时打印一行说明并以退出码 1 结束。

quorum 同步模式下，`GET /cluster` 的 `sync.settled` 变成 `true` 之后，`member add` 可能还会先得到一次 409 `member_change_refused`（`details.reason` 为 `sync_not_settled`），最长约一个 HA 周期：它读的是主库在自己的成员记录里发布的 `quorum_settled`，比 `/cluster` 的 `sync.settled` 晚一个周期更新。直接重试，这样做是安全的。
加入之后，learner 的 `node_id` 就固定了：以后原地替换这个节点，靠的是它的 id 和地址仍在成员表里。
**4. 提升为投票成员（可选）。** learner 追上之后（`member list` 里 `Caught up` 为 `yes`；PostgreSQL 层先看新节点自己的 `GET /node` 里的 `replication_lag_bytes` 和 `state: running`，提升不检查这一层），在任一现有成员上执行：
```bash
pg-ha-ctl --endpoint http://node1:8008 member promote node4
```
参数是名字或 `node_id`（`member list` 里能看到；节点还没有成员记录、没有名字时用 `node_id`）。前提与添加相同（成员数上限除外），再加一条：learner 的 Raft 日志落后 leader 不超过 100 条，否则 409 `member_change_refused`，`details.reason` 为 `learner_not_caught_up`，`details.lag_entries` 是落后条数（leader 还没收到它的确认时为 `null`）。成功时 200 `member_promoted`；已经是投票成员时 200 `already_voter`，不写任何日志。三个投票成员加一个是四个：多数派是 3，容错不比三个多，所以命令会打印 `notice: even_voter_count`。四个只是过渡状态（例如整体替换硬件时）。
提升在 Raft 里是两条日志：先提交联合配置（旧投票成员和新节点），再提交只含新投票成员的配置。两条之间 leader 切换或超时，集群就停在联合配置：`member promote` 得到 503 `membership_joint`，`GET /cluster` 里 `membership.joint` 为 `true`，`membership.change` 给出 `"op":"promote"` 和 `"phase":"joint"`。联合配置不会自己结束，要同时得到旧投票成员和新投票成员的多数才能提交。有两种处理：重新执行同一条 `member promote`，它跳过健康前提直接完成；或者回滚：
```bash
pg-ha-ctl --endpoint http://node1:8008 member cancel
```
`member cancel` 把投票成员改回旧的那一组，节点变回 learner，仍在成员表里，以后可以再提升。没有联合配置时得到 404 `member_not_found`（`details.reason` 为 `no_change`）。联合配置期间提升别的节点或添加节点得到 409 `change_in_progress`。新 leader 刚上任的几秒内也可能先得到一次 409 `change_in_progress`，稍后重试即可。

## 在线移除节点
从健康的集群里移除一个节点（learner 或投票成员），用于缩容或整体替换硬件（先加新节点、提升、必要时 switchover，再移除旧节点）。移除只改 Raft 成员表，不改 PostgreSQL：被移除节点上的 PostgreSQL 仍在运行，移除之后由运维关机。
```bash
pg-ha-ctl --endpoint http://node1:8008 member remove node3
pg-ha-ctl --endpoint http://node1:8008 member remove node3 --wait
pg-ha-ctl --endpoint http://node1:8008 member remove <node_id> --name node3
```
参数是名字或 `node_id`（`member list` 里能看到）。用 `node_id` 而 `member list` 里没有名字时（节点没有成员记录），要加 `--name`。命令发 `DELETE /member/{node_id}?name=<name>`，`name` 必填：节点有成员记录时必须与记录里的名字相同（不分大小写），否则 409 `member_conflict`（`details.reason` 为 `name`）。
**前提。** 与添加相同（见上一节），再加几条，任一不满足时 409 `member_change_refused`，`details.reason` 指出是哪一条：
- `target_holds_leader_lock`：节点持有 leader 锁（是主库）。先 switchover 到别的节点，再移除。不会自动 switchover。
- `target_is_sync_leader`：节点是 `/sync` 里记录的同步复制 leader。也先 switchover。
- `cascade_source`：有节点的 `replicatefrom` 标签指向它。先改那些节点的标签。
- `sync_would_degrade`：同步模式（`sync` 或 `quorum`）下，去掉它之后能当同步备库的节点（运行中的备库，不带 `nosync`，不是主库）少于 `synchronous_node_count`。
- `would_leave_no_voters`：移除之后没有投票成员（`details.remaining`、`details.required`）。
与添加不同的两点：移除 learner 不要求投票成员在线和追上（learner 不在任何多数派里）；投票成员本身已离线时也可以移除，条件是其余投票成员都在线并已追上，且移除之后至少还有 2 个投票成员（只剩 1 个时得到 `would_leave_no_voters`，`details.required` 为 2）。被移除节点自己的在线和落后情况不参与检查。
**过程。** 每一步都可以重做，重跑同一条命令从当前状态继续：
1. 检查前提，写入标记键 `membership_change`（`GET /cluster` 的 `membership.change` 显示 `"op":"remove"`）。从这时起 quorum 执行器把这个节点当作带了 `nosync` 和 `nofailover`：它离开同步投票集合 V，之后才降低 `q`，与运维给节点配 `nosync` 走同一条路径。成员变更代码不写 `/sync`。
2. 等待（最多 30 秒）节点不在 `/sync` 的投票名单里，quorum 模式下还要主库报告 `sync.settled`。没等到时返回 202 `drain_in_progress`，`change.phase` 为 `draining`；直接重跑命令（不加 `--wait` 时 `pg-ha-ctl` 打印 `NOT FINISHED` 并以退出码 3 结束），或加 `--wait`（每 5 秒重跑一次，最多 10 分钟；202、`raft_unavailable`、`no_raft_leader`、`membership_joint`、409 `sync_not_settled` 和连接错误都重试）。
3. 再检查一次前提，然后把节点 ID 写进已移除节点记录（墓碑）。**从这里开始只能向前，不能撤销。**
4. Raft 成员变更（投票成员要两条日志：先联合配置，再新配置），删除节点的成员记录和标记。成功时 200 `member_removed`，说明里给出剩下的投票成员数和多数派；剩下偶数个时有 `notice: even_voter_count`。重跑得 200 `already_removed`，不写任何东西。
**撤销。** 墓碑写入之前（`membership.change.phase` 为 `draining`），`pg-ha-ctl member cancel`（`DELETE /membership/change`）删除标记，节点仍是成员，标签恢复原样：200 `change_cancelled`。墓碑写入之后、成员表已改为联合配置或节点已不在成员表时，得到 409 `change_past_point_of_no_return`，只能重跑 `member remove` 完成。标记键的值无法解析时（例如人为写坏），所有成员操作都得到 409 `change_in_progress`，`member cancel` 可以删除它。
**移除 Raft leader 自己。** 可以。这种情况下顺序调换：先改成员表，leader 在新成员表提交之后下台，其余投票成员选出新 leader；这时移除**还没有完成**：调用返回 202 `removal_finishing`（`GET /cluster` 的 `membership.change.phase` 为 `finishing`：已移出成员表，等新 leader 收尾），带 `notice: removal_finishing`。墓碑、删除成员记录和标记由新 leader 完成：对任一其他节点重跑同一条命令，或下一次任何成员操作开始时自动完成；只有重跑得到 200 `already_removed` 才算完成。`pg-ha-ctl member remove --wait` 一直重试到 `already_removed`（最多 10 分钟）；不加 `--wait` 时打印 `NOT FINISHED` 并以退出码 3 结束，提示换一个节点重跑。发给被移除的旧 leader 本身的命令得到 409 `node_removed`。调用也可能拿不到应答（连接错误或 503）：结果以重跑为准。选举期间 DCS 写入暂停，所以写入有一个空档，通常几秒（测试中在高负载下最长约 7 秒）；主库的续约在 `retry_timeout` 内重试，只有在 leader 租约 `ttl` − `safety_margin`（docker 开发配置为 10 秒，默认配置为 25 秒）内一直没有续约成功，它才会自我围栏。这和 Raft leader 故障时的暂停相同。生产环境请保持默认 `ttl`；替换多个节点时最后再移除 Raft leader，并选在低负载时进行。
**被移除的节点。** 它的 PostgreSQL 还在运行（只读备库），但它已不在任何 Raft 成员表里。被移除的投票成员不再发起选举：节点在自己的墓碑缓存里看到自己的 ID，或在最近 6 秒（选举超时上限 3 秒的两倍）内被对端以 409 `node removed:` 拒绝过，就关闭自己的选举计时器（日志 WARN 一次），两种迹象都消失满 6 秒后才恢复。它照常应答投票和复制请求：成员变更提交之前它仍在成员表里，其余节点可能需要它的票，例如 4 个投票成员时 leader 在写墓碑之后、改成员表之前死掉，剩下的 3 个要凑齐 3 票。它在关闭选举之前发出的 Raft RPC，各节点返回 409（`node removed: ...`），在交给 openraft 之前拒绝，所以不会抬高别人的任期；双方每个对端每 30 秒最多记一条 WARN；`GET /node` 的 `raft_removed` 为 `true`。移除了自己的 Raft leader 已经应用了不含自己的成员表：它不竞选，也不再收到复制，重启后也一样，所以不发 Raft RPC；`raft_role` 为 `null`，`raft_removed` 为 `true`（成员表里没有自己时也置位）。被移除的 learner 不发 Raft RPC（learner 不竞选，leader 也不再向它复制），所以没有人拒绝它、`raft_removed` 保持 `false`：它看不到 Raft leader，行为与和集群断开的 learner 相同（`get_cluster` 报 `no contact with the Raft leader`）。两种情况下它的 DCS 写入全部失败，所以拿不到 leader 锁，PostgreSQL 不会被提升。被移除的节点重启后，pg-ha 不会再启动它的 PostgreSQL：它读不到集群状态，`GET /node` 显示 `state: stopped`（已用被移除的 learner 验证）。它的 HA 循环每次写入要等满 `retry_timeout` 才失败，循环变慢，`/health` 可能返回 503 `ha_loop_stalled`，这是预期的：被移除的节点不该再接负载均衡的流量。对它执行成员操作得到 409 `node_removed`，换一个节点执行。被移除之后请把它关机。带着原来的 Raft 数据目录它永远回不来（墓碑）；清空 Raft 数据目录后它是一个新节点（新的 `node_id`），可以用同一个名字和地址重新 `member add`。墓碑最多保留 1000 个 ID，最旧的先丢。
## 在线替换节点
把集群里的每个节点换成新机器，集群不停：每一轮先加一个新节点、提升为投票成员，再移除一个旧节点，重复到旧节点全部换完。中间会有一段时间是 4 个投票成员（多数派是 3，容错不比 3 个多），这是过渡状态。每条命令的参数、返回码和中断后的处理见上面两节「在线添加节点」和「在线移除节点」，这一节只给顺序和每一步的检查。示例把 node1 到 node3（`10.0.1.1` 到 `10.0.1.3`）换成 node4 到 node6（`10.0.1.4` 到 `10.0.1.6`）。名字和地址都不复用：被移除的节点 ID 进入墓碑，同名同地址的原地替换还没有做（见 [TODO.md](TODO.md)）。
**0. 开始之前。**
- 集群健康：`pg-ha-ctl member list` 里每个投票成员的 `Caught up` 都是 `yes`，最后一行是 `Change: none`；主库持有 leader 锁；没有 `pause`、`/recovery` 授权和待执行的 switchover；quorum 模式下 `GET /cluster` 的 `sync.settled` 为 `true`。任一条不满足时 `member add` 会拒绝，原因见本节末的表。
- 所有节点（包括新节点）运行相同版本的 pg-ha。生产环境用默认的 `ttl`，并选在写入负载低的时候做：移除 Raft leader 时 DCS 写入会暂停一次选举的时间（见「在线移除节点」）。
- 新节点的 PostgreSQL 能从主库克隆：主库（或 `clonefrom` 节点）的 `pg_hba.conf` 允许新节点的复制连接，`max_wal_senders` 留有余量。
- 同一时间只做一个成员变更，每一步等上一步完成。每条 `member` 命令都可以重跑，不确定结果时直接再执行一次。
**1. 为每个新节点签发证书。** 用签发现有 Raft 证书的同一个 CA。SAN 只写这个节点自己的主机（配置里写 IP 就签 IP SAN，写主机名就签 DNS SAN），不要通配符，也不要多个节点共用一份。用途同时含 `serverAuth` 和 `clientAuth`。启动前检查：
```bash
openssl x509 -in node4.crt -noout -ext subjectAltName,extendedKeyUsage
# X509v3 Subject Alternative Name: IP Address:10.0.1.4
# X509v3 Extended Key Usage: TLS Web Server Authentication, TLS Web Client Authentication
```
**2. 写新节点的配置。** `scope`、`namespace` 与集群相同，`name` 和 `raft.self_addr` 是新的；`raft.partner_addrs` 写**此刻成员表里的每一个节点**（`member list` 的 `Addr` 列），Raft 目录和 PGDATA 是空的：
```yaml
name: node4
raft:
  self_addr: "10.0.1.4:2380"
  partner_addrs: ["10.0.1.1:2380", "10.0.1.2:2380", "10.0.1.3:2380"]   # 现有的每一个节点
  data_dir: /var/lib/pg-ha/raft     # 空目录
  tls: { ... }                      # 第 1 步的证书
```
第二轮的 node5 写 `node2`、`node3`、`node4` 的地址（node1 已被移除，不再列出；已加入的新节点要列出），以此类推。mTLS 下 leader 连接新节点时，新节点靠 `partner_addrs` 里的主机接受 leader 的证书，漏写一个现有节点，加入会卡在握手。
**3. 启动新节点，读 `node_id`。** 日志里 `Raft node identity` 一行有 16 位十六进制的 `node_id`；节点记「等待被加入」并保持运行。
**4. 添加。** 在任一现有成员上执行：
```bash
pg-ha-ctl --endpoint http://10.0.1.2:8008 member add --name node4 --addr 10.0.1.4:2380 --node-id <node_id>
```
成功时 node4 是 learner，`member list` 里 `Role` 为 `learner`。它随后自己从主库克隆数据并作为备库跟随。
**5. 等它追上，并检查复制。** 三件事都满足再继续：`member list` 里它的 `Caught up` 为 `yes`（Raft 层追上）；它自己的 `GET /node` 里 `state` 为 `running`、`replication_lag_bytes` 接近 0（PostgreSQL 层追上；`member promote` 不检查这一层）；`GET /replica` 返回 200。
```bash
pg-ha-ctl --endpoint http://10.0.1.2:8008 member list
curl -s http://10.0.1.4:8008/node | jq '{state, role, replication_lag_bytes}'
curl -s -o /dev/null -w '%{http_code}\n' http://10.0.1.4:8008/replica
```
克隆需要几分钟，期间 `GET /node` 的 `state` 不是 `running`，等就是了。`Caught up` 和 `Lag` 只有 Raft leader 会填，其他成员上显示 `-`，所以这一步的 `member list`（以及本节其他看 `Caught up` 的地方）要发给 Raft leader：它的 `node_id` 是 `GET /cluster` 里的 `membership.raft_leader`，在 `member list` 的 `Node ID` 列能查到它的地址。示例假设 `10.0.1.2` 是 Raft leader。
**6. 提升为投票成员。**
```bash
pg-ha-ctl --endpoint http://10.0.1.2:8008 member promote node4
```
命令打印 `notice: even_voter_count`（4 个投票成员），预期之内。quorum 模式下等 `sync.settled` 回到 `true`，再继续。
**7. 旧节点持有 PG leader 锁时，先 switchover。** `member remove` 拒绝移除主库（`target_holds_leader_lock`），也拒绝移除 `/sync` 记录的同步 leader（`target_is_sync_leader`），都不会自动 switchover。把主库交给已经提升的新节点，等它成为主库、旧节点变回备库：
```bash
pg-ha-ctl --endpoint http://10.0.1.1:8008 switchover --leader node1 --candidate node4   # endpoint 就是旧主库自己
pg-ha-ctl --endpoint http://10.0.1.2:8008 list
```
`switchover` 要发给主库本身（`--leader` 指的那个节点），发给其他节点会得到 409 `This node is not the leader`。候选必须是已经提升、追上、没有 `nofailover` 的节点。`sync.settled` 回到 `true` 再继续。
**8. 移除旧节点，Raft leader 留到最后。** 每一轮先查谁是 Raft leader：`curl -s http://10.0.1.2:8008/cluster | jq -r .membership.raft_leader`，对照 `member list` 里的 `Node ID`。还有别的旧节点时，不要移除 Raft leader，选一个不是它的旧节点；Raft leader 随时可能换，每一轮都重新查。最后剩下的旧节点即使是 Raft leader，也照常移除：DCS 写入暂停一次选举的时间，主库的续约在 leader 租约内重试，写入负载低时不影响（见「在线移除节点」）。命令发给另一个成员，加 `--wait`：
```bash
pg-ha-ctl --endpoint http://10.0.1.2:8008 member remove node1 --wait
pg-ha-ctl --endpoint http://10.0.1.2:8008 member list
```
`member list` 里旧节点消失、`Change: none`、投票成员回到 3 个，再停掉旧节点（pg-ha 和 PostgreSQL）。它带着原来的 Raft 目录回不来。等 `sync.settled` 为 `true`、其余节点的 `GET /replica` 都是 200，再开始下一轮。
**9. 重复。** 对剩下的旧节点重复第 1 到 8 步，每次都用此刻的成员表写新节点的 `partner_addrs`。
**10. 收尾：更新每个节点的 `partner_addrs`，逐个重启。** 最后一个旧节点移除之后，新节点的配置里仍列着已退役的主机（node4 的 `partner_addrs` 里有 node1 到 node3）。Raft mTLS 的准入名单是「配置里的主机 ∪ 实时成员表里的主机」，pg-ha 不支持 CRL，所以这些退役主机的证书在过期之前仍能通过 TLS 层。把每个节点的 `partner_addrs` 改成其他当前节点（不能列自己：`partner_addrs` 含自己的 `self_addr` 时 pg-ha 拒绝启动），然后逐个重启：
```yaml
raft:
  partner_addrs: ["10.0.1.5:2380", "10.0.1.6:2380"]   # 这是 node4 的：只列其他当前节点，不含自己
```
一次只重启一个节点，先重启备库，等它的 `GET /replica` 返回 200、`member list` 里所有投票成员 `Caught up` 为 `yes`、`sync.settled` 为 `true` 再重启下一个。主库放在最后：先 switchover 到一个已经重启过的节点，再重启原主库。同时重启两个投票成员会丢掉多数派。收尾还要做：销毁旧节点的私钥和数据，用防火墙挡住旧主机访问 Raft 端口，更新负载均衡、DNS 和客户端连接串里的旧地址。
**验证。** `member list` 只有 3 个新节点，都是 `voter`、`Caught up` 为 `yes`，`Change: none`；有且只有一个主库，其他节点 `GET /replica` 返回 200；写入没有丢失。
### 只读副本
为扩大读能力加一个只读节点：以 learner 加入，不提升。learner 不投票，不改变多数派，加减它都不影响 DCS 的可用性。新节点的 `tags` 设成：
```yaml
tags:
  nosync: true       # 不进同步复制名单，慢副本不会拖住提交，quorum 下也不进 V
  nofailover: true   # 不会被选为主库
```
然后按上面的第 1 到 5 步操作，不执行第 6 步。learner 默认仍是同步候选和 failover 候选，所以这两个标签都要设。不想让代理把读流量发给它时再加 `noloadbalance: true`；RO 代理不会因为复制滞后而剔除刚加入的副本，追赶期间想挡住读流量就先设置它，追上之后去掉并重启，或在外部负载均衡器上用 `/replica?lag=`。检查：`member list` 里 `Role` 为 `learner`；`GET /cluster` 的 `sync.voters` 里没有它；它的 `GET /replica` 返回 200 后，RO 代理（默认 6433 端口）的连接会轮到它。它与 Raft leader 失联时得不到集群状态（`no contact with the Raft leader`），行为与和集群断开的节点相同。不再需要时用 `member remove` 移除。
### 异地容灾节点
远端机房的备份节点同样以 learner 加入，标签 `nofailover: true` 和 `nosync: true`；远端有多个节点时，可以再加 `replicatefrom: <远端中继节点的名字>`，让广域网上只走一条复制流，其余远端节点从中继级联：
```yaml
tags:
  nosync: true
  nofailover: true
  replicatefrom: node7     # 可选：从同机房的中继节点复制
```
不要把远端节点做成投票成员：每条 DCS 写入（leader 锁续约、成员记录、`/sync`）都要多数派确认，投票成员在远端，多数派需要它时每次提交都要付出广域网往返；不需要它时它对容错没有帮助，还把偶数个投票成员的过渡状态变成常态。如果它还在同步名单里，广域网延迟会直接进入每次提交，链路中断还会让同步提交卡住。learner 没有这些代价：复制日志的延迟只影响它自己的新鲜度。注意 learner 不是自动容灾：主机房整体丢失时，剩下的 learner 凑不出多数派，DCS 不可写，它不能自己成为主库。
### 成员变更错误原因
所有拒绝都是带 `code` 和 `details` 的错误对象（见「REST 错误响应」）。下面按 `code` 和 `details.reason` 列出每一种，以及怎么处理。除特别说明外，处理后重跑同一条命令即可。
| `code` / `details.reason` | HTTP | 含义 | 处理 |
|---|---|---|---|
| `member_change_refused` / `change_in_progress` | 409 | 有另一个成员变更在进行：联合配置、成员表未提交，或 `membership_change` 标记属于别的节点。新 leader 刚上任的几秒内也会出现 | 看 `member list` 的 `Change:` 一行。是未完成的提升就重跑 `member promote`（或 `member cancel`），是移除就重跑 `member remove`；否则等几秒重试 |
| `member_change_refused` / `voter_offline` | 409 | 某个投票成员没有存活的成员记录 | 启动离线的投票成员；永久丢失的先 `member remove`（见「在线移除节点」里离线投票成员的规则） |
| `member_change_refused` / `voter_not_caught_up` | 409 | 某个投票成员的 Raft 日志落后超过 100 条 | 等它追上（`member list` 的 `Lag`），查看它的网络和磁盘 |
| `member_change_refused` / `no_primary` | 409 | 没有持锁的运行中主库 | 等 failover 完成；用 `pg-ha-ctl list` 确认有主库 |
| `member_change_refused` / `cluster_paused` | 409 | 集群处于 `pause` | `pg-ha-ctl resume`，或 `PATCH /config` 取消 `pause` |
| `member_change_refused` / `recovery_grant_active` | 409 | 有未过期的 `/recovery` 授权 | 完成 `pg-ha-ctl recover`，或等授权过期（TTL 等于 leader 锁 TTL） |
| `member_change_refused` / `switchover_pending` | 409 | 有待执行的 switchover 或 failover | 等它完成或过期；`DELETE /switchover` 清除 |
| `member_change_refused` / `sync_not_settled` | 409 | quorum 模式下主库报告同步集合还没就绪 | 等 `GET /cluster` 的 `sync.settled` 为 `true`，再多等一个 HA 周期（`member remove --wait` 会自动重试） |
| `member_change_refused` / `member_limit` | 409 | 添加：成员总数（投票成员加 learner）已达 15 个 | 先移除不要的节点 |
| `member_change_refused` / `learner_not_caught_up` | 409 | 提升：learner 的日志落后超过 100 条（`details.lag_entries`，没收到确认时为 `null`） | 等 `Caught up` 变 `yes` 再提升 |
| `member_change_refused` / `target_holds_leader_lock` | 409 | 移除：目标持有 PG leader 锁 | 先 switchover 到别的节点（第 7 步） |
| `member_change_refused` / `target_is_sync_leader` | 409 | 移除：目标是 `/sync` 记录的同步 leader（switchover 之后新主库重写 `/sync` 前会短暂出现） | 先 switchover；已经 switchover 的，等几秒再试 |
| `member_change_refused` / `cascade_source` | 409 | 移除：有节点的 `replicatefrom` 标签指向目标 | 先改那些节点的标签 |
| `member_change_refused` / `sync_would_degrade` | 409 | 移除：去掉目标后，能当同步备库的节点少于 `synchronous_node_count` | 先加新节点，或调低 `synchronous_node_count` |
| `member_change_refused` / `would_leave_no_voters` | 409 | 移除：之后投票成员少于 2 个（`details.remaining`、`details.required`） | 先加并提升新节点 |
| `member_conflict` / `node_id_removed` | 409 | 添加：这个 `node_id` 已被移除，进了墓碑 | 清空新节点的 Raft 目录再启动，用新 ID 添加 |
| `member_conflict` / `node_id_in_use` | 409 | 添加：这个 `node_id` 已是成员（与已有的添加不是同一个请求，例如地址不同） | 核对 `--node-id` 和 `--addr` |
| `member_conflict` / `addr_in_use` | 409 | 添加：这个地址属于另一个成员 | 用新地址；丢了 Raft 目录的节点先移除旧 ID（场景 5a） |
| `member_conflict` / `name_in_use` | 409 | 添加：名字被另一个节点的存活成员记录占用 | 用新名字，或等旧记录过期 |
| `member_conflict` / `name` | 409 | 移除：`name` 与成员记录里的名字不同 | 用 `member list` 里的名字 |
| `joiner_mismatch` / `node_id` | 409 | 地址上的节点应答了，但 `node_id` 不是命令里的 | 用新节点日志里 `Raft node identity` 的值 |
| `joiner_mismatch` / `name` | 409 | 新节点配置里的 `name` 与命令不同 | 让命令和新节点配置一致 |
| `joiner_mismatch` / `other_cluster` | 409 | 地址上的节点属于另一个集群 | 检查地址；那个节点要用空数据目录重新启动 |
| `joiner_mismatch` / `not_pristine` | 409 | 地址上的节点已有 Raft 状态 | 停掉它，清空 Raft 目录再启动，用新 ID 添加 |
| `joiner_unreachable` | 502 | 地址上的节点没有应答，或应答不是 pg-ha 的 identify（`details.addr`） | 确认新节点在运行、Raft 端口和防火墙、证书 SAN 和 CA；`partner_addrs` 漏列现有节点时握手也会失败 |
| `member_not_found` / `not_a_member` | 404 | 提升、移除：节点不在成员表里（移除时也不在墓碑里） | 核对名字和 `node_id` |
| `member_not_found` / `no_change` | 404 | `member cancel`：没有联合配置可回滚 | 无需处理 |
| `membership_joint` | 503 | 提升停在联合配置（`details.joint_voters`） | 重跑 `member promote` 完成，或 `member cancel` 回滚 |
| `change_past_point_of_no_return` | 409 | `member cancel`：移除已写墓碑或成员表已改，不能回滚 | 重跑 `member remove` 向前完成 |
| `node_removed` | 409 | 命令发给了已被移除的节点 | 换一个现有成员执行 |
| `no_raft_leader` | 503 | 5 秒内没有 Raft leader | 查看多数派是否在线；选举完成后重试 |
| `raft_unavailable` | 503 | 连不上 Raft leader，或没有在时限内完成；`details.reason` 为 `write_conflict` 表示墓碑写入一直冲突 | 重跑同一条命令（安全）；反复出现时检查多数派和网络 |
| `dcs_unavailable` | 503 | 这个 DCS 没有成员操作 | 不应出现在内嵌 Raft 上，检查配置 |
| `invalid_request` | 400 | 参数缺失或格式不对 | 按提示改参数 |
| `drain_in_progress`（202） | 202 | 移除：节点还没有离开同步集合 | 重跑，或加 `--wait` |
| `removal_finishing`（202） | 202 | 移除 Raft leader：已移出成员表，等新 leader 收尾 | 对另一个节点重跑，直到 `already_removed`，或加 `--wait` |
成员操作的内部错误 `not_raft_leader` 由转发的节点自己重试，不会返回给用户。
## 故障恢复 SOP
### 场景 1：单节点崩溃后恢复

```bash
# 1. 检查集群当前状态
curl -s http://<any-alive-node>:8008/cluster | jq .

# 2. 确认集群已完成 failover（有新 Primary）
curl -s http://<any-alive-node>:8008/primary

# 3. 启动崩溃节点
sudo systemctl start pg-ha

# 4. pg-ha 自动处理：
#    - 不持锁，以备库启动它：写 standby.signal；pg_controldata 显示上次以主库
#      运行时写 pg-ha.rewind_check
#    - 看到 leader 以主库运行（DCS + 实时 SELECT pg_is_in_recovery()）后停库、
#      pg_rewind（没分叉时立即报 no rewind required）、删除标记
#    - 以备库启动，开始 streaming replication 追赶数据

# 5. 验证节点状态
curl -s http://<recovered-node>:8008/node | jq .
# state: "running", role: "replica"
```

日志关键行（按顺序）：

```text
Starting PostgreSQL as a standby (not holding the leader lock)
Created rewind-check marker: pg_controldata reports 'in production' (last ran as a primary)
Rewind-check marker present and <leader> holds the leader lock — checking with pg_rewind before following
pg_rewind succeeded; removed the rewind-check marker
```

**WAL 已从新 timeline 分叉出去的备库**（包括被 `pg-ha-ctl recover` 点名为丢失、之后回来的投票节点）。备库可能持有新主没有的 WAL：它在自己的 timeline 上重放过了新 timeline 分出去的那个点。这时 PostgreSQL 无法跟随（`new timeline N forked off current database system timeline M before current recovery point`）。pg-ha 在两个地方按同一条规则给它建 rewind 检查标记：它自己的 `pg_wal` 里有一个更新 timeline 的 history 文件，文件里列出它的重放 timeline 和切换点 S，并且它已重放的位置超过 S。运行中的备库用实时的 `pg_last_wal_replay_lsn()`；启动前用 pg_control 的最小恢复点（history 文件通常在启动之后才从新主拿到，所以实际触发的是运行中的检查）。位置在 S 或之前的备库持有新 timeline 的前缀，不处理。之后走上面的路径：只有 leader 以主库运行且锁已确认时才运行 pg_rewind。日志（PG 18.7，回来的丢失投票节点）：

```text
Created rewind-check marker: standby forked off the newest timeline: replayed timeline 1 up to 0/7038750 but timeline 2 left timeline 1 at 0/7037260; pg_rewind runs once the leader is a confirmed primary
Rewind-check marker present and node1 holds the leader lock — checking with pg_rewind before following
pg_rewind succeeded; removed the rewind-check marker
```

> ⚠️ **注意**：从旧主以备库启动到 pg_rewind 完成之间，它对外是健康副本（`/replica` 200），经 RO 端口的读请求可能读到旧主失锁前写入、新主上没有的数据。对一致性敏感的只读业务在这段时间应只读新主，或等日志出现 `pg_rewind succeeded` 之后再把它算作副本。这是已知窗口，登记在 [invariants.md](invariants.md) 第 9 节。

### 场景 2：Timeline 分歧处理

当旧 Primary 恢复时可能存在 timeline 分歧（旧 Primary 在宕机前接受了新写入但未同步到新 Primary）。

```mermaid
flowchart TD
    START[旧 Primary 重启] --> DETECT[不持锁: 以备库启动<br/>带 rewind 检查标记]
    DETECT --> READY{leader 以主库运行?<br/>DCS + 实时确认}
    READY -->|否| WAITL[只读备库等待 不跑 pg_rewind]
    READY -->|是| REJOIN[rejoin_as_replica 停库]
    REJOIN --> REWIND[pg_rewind --target-pgdata=... --source-server=new_primary]
    REWIND -->|成功| STANDBY[删除标记 写入 standby.signal + 启动]
    REWIND -->|失败 默认| HOLD[停库 保留数据目录 等运维 见场景 3]
    REWIND -->|失败 且开启 remove_data_directory_on_rewind_failure| BASEBACKUP[删除数据目录 + pg_basebackup]
    BASEBACKUP --> STANDBY
    STANDBY --> STREAMING[streaming replication 追赶]
```

**pg_rewind 的前提条件：**

- PostgreSQL 必须启用 `data-checksums`（bootstrap 时指定 `--data-checksums`）
- 或者启用 `wal_log_hints = on`
- 新 Primary 必须可达

### 场景 3：pg_rewind 失败，节点停库等待运维

pg_rewind 失败（例如新主上已经回收了需要的 WAL），或 pg_rewind 成功但随后 PostgreSQL 起不来时，pg-ha 默认**不会**删除数据目录重建：几百 GB 的库全量复制代价很高，是否接受由运维决定。语义见 [invariants.md](invariants.md) 1a「pg_rewind 失败」。

**现象：**

- 日志有一条 ERROR（之后每 60 秒最多重复一次），例如：

  ```text
  ERROR pg_rewind failed; PostgreSQL is stopped and its data directory is kept (pg-ha did not delete or rebuild it). Cause: pg_rewind: error: could not open file "/var/lib/postgresql/16/data/pg_wal/000000010000000000000003": No such file or directory. Data directory: /var/lib/postgresql/16/data (412.0 GiB). pg-ha will not start, rewind or rebuild this node on its own. Operator action required: call POST /reinitialize on this node to delete the local data and copy it again from the primary with pg_basebackup (a full copy, about 412.0 GiB); or set postgresql.remove_data_directory_on_rewind_failure: true and restart pg-ha to let it rebuild automatically. If the cause was temporary, delete /var/lib/postgresql/16/data/pg-ha.rewind_failed to let pg-ha retry pg_rewind once (no pg-ha restart needed).
  ```

  PostgreSQL 启动失败时开头是 `Starting PostgreSQL after pg_rewind failed; ...`，其余相同。每个 cycle 的结果是 `PostgreSQL stopped after a pg_rewind failure; operator action required (see the ERROR log)`。`Cause` 取 pg_rewind 输出里的 `error:` / `fatal:` 行（没有这类行时取全部输出），多行用 ` | ` 连接。大小是数据目录下文件的总和，统计限时 2 秒：超时显示 `size unknown`，有读不了的子目录时显示 `at least <大小>`。
- `/node` 的 `state` 为 `stopped`；`/primary`、`/replica` 均为 503；该节点不参选。
- `state_dir`（默认 `/var/lib/pg-ha/state`）里的标记文件：pg_rewind 失败时有 `pg-ha.rewind_failed` 和 `pg-ha.rewind_check`；pg_rewind 成功但随后 PostgreSQL 起不来时只有 `pg-ha.rewind_failed`（`pg-ha.rewind_check` 在 rewind 成功后已删除）。两种情况都没有自动 pg_basebackup（日志里没有 `Running pg_basebackup`）。
- 其他节点正常服务。
- 保持期间有人手工启动 PostgreSQL，pg-ha 会再把它停掉。
- 备库连续 3 次启动失败也会到这里（`remove_data_directory_on_rewind_failure` 为 `true` 时则重建）。pg-ha 不会用单用户崩溃恢复或 `pg_rewind` 修复备库：备库的 WAL 是主库 WAL 的前缀，单用户恢复会在同一条 timeline 上本地写一个主库没有的 end-of-recovery checkpoint，之后备库再也无法回放过这一点，`pg_rewind` 看到 timeline 相同也不做任何事。此时保持文件以 `Clean shutdown before pg_rewind failed: standby in archive recovery cannot be crash-recovered locally` 开头。先根据 PostgreSQL 日志修复启动失败的原因，再删除 `pg-ha.rewind_failed` 或调用 `POST /reinitialize`。前任主库（pg_control 为 `in production`、`in crash recovery`、`shutting down`）仍然先做单用户崩溃恢复再 `pg_rewind`，因为它的 checkpoint 在自己的 timeline 上。

**处理 1（全量重建）：**

```bash
curl -u admin:secret -X POST http://<node>:8008/reinitialize
```

代价：删除本地数据，从主库完整复制（大小见 ERROR 里的 `Data directory: ... (<大小>)`）。

**处理 2（让 pg-ha 以后自动重建）：** 在 `pg-ha.yml` 设

```yaml
postgresql:
  remove_data_directory_on_rewind_failure: true
```

然后重启 pg-ha。打开后，pg_rewind 失败时 pg-ha 删除数据目录并 pg_basebackup（WARN `pg_rewind failed: <错误> — remove_data_directory_on_rewind_failure is enabled, rebuilding with pg_basebackup`；pg_rewind 成功但随后 PostgreSQL 起不来时是 `PostgreSQL failed to start after pg_rewind: <错误> — remove_data_directory_on_rewind_failure is enabled, rebuilding with pg_basebackup`）。已经处于保持状态的节点在打开选项并重启 pg-ha 后，等 leader 以主库运行时先再试一次 pg_rewind，失败再重建。默认 `false`，因为全量重建会删除本地数据、耗时与库大小成正比，自动执行可能在业务高峰把一次暂时性故障变成长时间的复制。配置项说明见部署指南。
pg_rewind 和 pg_basebackup 不会无限等待。pg-ha 给传给它们的连接串补上 `connect_timeout=10` 和 TCP keepalive（`keepalives_idle=30`、`keepalives_interval=10`、`keepalives_count=3`，对端消失后约 1 分钟断开）；连接串里已经写了的同名选项保持不变。pg-ha 用 `--progress` 运行这两个工具，连续 `postgresql.tool_stall_timeout` 秒（默认 600）没有任何输出时，pg-ha 终止该工具的整个进程组（包括 `pg_basebackup` 派生的接收 WAL 的子进程）并等它退出，再按该工具的失败处理（pg_rewind 失败：保持，或在打开 `remove_data_directory_on_rewind_failure` 时重建；pg_basebackup 失败：与其他克隆失败相同）。这不是总时限：持续输出进度的大库复制不会被终止。pg-ha 停止或取消该调用时，整个进程组同时被终止，不会再有进程写数据目录。`pg_ctl start` 和 `initdb` 同样处理。重启主库时 `pg_ctl start` 超时后，pg-ha 只有在确认该数据目录没有任何 postmaster 之后才释放主库锁：仍在启动的 postmaster 会被围栏，没有 `postmaster.pid` 的用信号停止；停不掉时保留锁。

**处理 3（暂时性原因，重试一次）：** 原因是暂时性的（网络中断、主库刚切换），且 pg_rewind 在改动目录之前就失败（例如连接错误）时，删除保持文件：

```bash
sudo -u postgres rm /var/lib/pg-ha/state/pg-ha.rewind_failed
```

不用重启 pg-ha。日志出现 `Rewind hold file /var/lib/pg-ha/state/pg-ha.rewind_failed was removed; pg-ha will retry pg_rewind`，pg-ha 以备库启动它。pg_rewind 失败的情况：在 leader 就绪后重试一次 pg_rewind，再失败就重新停库保持。pg_rewind 成功但 PostgreSQL 起不来的情况：pg-ha 先以备库重试启动，连续 3 次启动失败后才对 leader 再跑一次 pg_rewind。pg_rewind 在复制阶段失败时目录可能已不可用，这种情况用处理 1。

**不算失败的情况**（pg-ha 不进入保持，不需要处理）：

- 源（新主）还没有以主库应答：pg-ha 不跑 pg_rewind，只记 INFO `Not running pg_rewind: <leader> does not answer as a primary yet (...)` 并等待。实时确认在停本地 PG 之前和之后各做一次。
- pg_rewind 成功后 `pg_ctl` 等待超时、但 PostgreSQL 仍在启动（大库回放到一致点之前不接受连接）：WARN `PostgreSQL is still starting after pg_rewind (...); not treating this as a failure`，pg-ha 等它启动完成。

**附：手工 basebackup**（pg-ha 不可用时）：

```bash
sudo systemctl stop pg-ha

# 清除数据目录
sudo rm -rf /var/lib/postgresql/16/data/*

# 手动 basebackup
sudo -u pgha pg_basebackup \
  -h <primary_host> -p 5432 -U replicator \
  -D /var/lib/postgresql/16/data \
  -X stream -R -P

# 重启 pg-ha
sudo systemctl start pg-ha
```

### 状态目录（`state_dir`）：pg-ha 自己的文件

pg-ha 生成的、不是 PostgreSQL 定义的文件放在 `state_dir`，不放在 PGDATA：这样既不干扰数据库，也不被 pg_basebackup、pg_rewind 复制，也不会随 PGDATA 一起被删除。PostgreSQL 定义的文件（`standby.signal`、`recovery.signal`、`postgresql.auto.conf`、`pg_hba.conf`、`pg_log.log` 等）即使由 pg-ha 写入，仍在 PGDATA，归 PostgreSQL 的属主和权限管理。

| 文件（在 `state_dir` 里） | 含义 |
|---|---|
| `pg-ha.rewind_check` | 本节点可能有越过分叉点的 WAL，跟随 leader 前要先用 pg_rewind 验证 |
| `pg-ha.rewind_failed` | pg_rewind（或之后的启动）失败，节点保持停库，等运维处理 |
| `pg-ha.accept_timeline_loss` | 运维覆盖：强制参选，接受丢失更新 timeline 上的数据 |
| `pg-ha.generation` | 本节点数据的历史代，绑定数据库的系统标识符（`system_identifier`） |

- 路径：配置项 `state_dir`；不设置时取 `raft.data_dir` 所在目录下的 `state`（文档里的布局是 `/var/lib/pg-ha/state`）。必须是绝对路径，不能在 PGDATA 或 Raft 数据目录之内，也不能包含它们（只做路径文字比较，不解析符号链接：不要把 `state_dir` 做成指向 PGDATA 或 Raft 目录的符号链接）。
- 权限：属主是运行 pg-ha 的用户，模式 0700。启动时 pg-ha 会创建目录并检查；目录不可用时拒绝启动，错误里给出路径和属主 uid。默认路径要求 `raft.data_dir` 的上一级目录对 pg-ha 用户可写，或者提前建好 `state` 目录；容器要给它单独的卷（见部署指南）。
- 备份：和 PGDATA 一样要保存、迁移。节点换机器时，`state_dir` 随节点走。
- 升级：旧版本把这四个文件放在 PGDATA。新版本启动时（读任何状态之前）一次性迁移：把旧文件复制到 `state_dir`（fsync 后改名），再删掉 PGDATA 里的副本；两边都有时以 `state_dir` 为准，`pg-ha.generation` 取较大的数。日志 `Adopted legacy pg-ha file from the data directory`。无法迁移（文件内容读不懂、旧副本删不掉）时 pg-ha 拒绝启动并指出文件。所有节点要同一版本：旧版本节点克隆出的新节点会在 PGDATA 里带上旧的 `pg-ha.generation`，新版本启动时会按上面的规则合并。降级到旧版本前，要把 `state_dir` 里的四个文件复制回 PGDATA。
- 运维规则：
  1. **用 pg-ha 以外的方式替换 PGDATA**（手工 `rm -rf`、`pg_basebackup`、从备份恢复）之前，先清空 `state_dir` 里的这四个文件。pg-ha 自己的所有重建路径会自动清。
  2. **把同一集群的旧备份恢复到较新的 `state_dir` 下**，pg-ha 无法发现：代文件的系统标识符和旧备份相同，会被当成有效。恢复旧备份前先删除 `<state_dir>/pg-ha.generation`（节点会按 0 处理，如果集群的代更高，它会被拒绝并要求 `POST /reinitialize`，这是预期的）。
  3. 放置覆盖文件：`sudo -u <pg-ha 用户> touch <state_dir>/pg-ha.accept_timeline_loss`（见场景 4a）。

### 场景 4：所有节点同时崩溃（全集群恢复）

```bash
# 1. 启动所有节点（顺序无关：每个节点的 node_id 和 cluster_id 都在自己 Raft 数据目录的 raft_log.wal 里，
#    重启后不变，所以不需要全部在线，多数派起来就能选出 leader；
#    每个节点最多等 30 秒让 Raft 选出 leader，所以要在这段时间内启动多数节点。
#    全新集群的第一次启动不同：需要配置里的所有节点都在线，见部署指南「节点身份与首次引导」）
sudo systemctl start pg-ha  # 在 node1
sleep 5
sudo systemctl start pg-ha  # 在 node2
sudo systemctl start pg-ha  # 在 node3

# 2. 等待 Raft 集群选举完成
sleep 10

# 3. 检查状态
curl -s http://node1:8008/cluster | jq .

# 4. 所有节点都以备库启动（不持锁时 pg-ha 只以备库启动 PostgreSQL），
#    由选举 promote 其中一个（timeline +1）。只有在最新 timeline 上的节点参选
#    （带不带 rewind 检查标记都一样）；选不出时见场景 4a
```

### 场景 4a：最新 timeline 的持有者都不在了，集群选不出主库

规则见 [invariants.md](invariants.md) 1a「D6」：只有在最新 timeline 上的节点可以参选。持有最新 timeline 的节点都不在时，pg-ha 不会自动让落后的节点当选：那样会丢掉最新那一任主库的全部写入，还会重复 timeline 编号。

**先判断是哪种情况**。看各节点每轮的 INFO `Not taking part in the election: <原因>`：

| 原因 | 含义 | 处理 |
|---|---|---|
| `timeline <n> is not shown to be the latest timeline <L> (begins at ...)` | 这个节点落后于最新 timeline L | 找回持有 L 的节点（`/timeline` 里的 `primary`，以及发布了 L 的成员）。它恢复后会当选，其余节点照常 rewind 跟随，**不丢数据** |
| `a promote by <R> may have created a newer timeline and is not resolved` | R 在 promote 的那一刻失联 | 找回 R。R 重新运行 pg-ha（PostgreSQL 停着，或重启过）就能判定，无需人工操作 |
| `the latest timeline is unknown: ...` | 记录缺失或为旧格式，且有节点没上报；或者节点之间有冲突（ERROR） | 恢复缺席的节点；冲突时按 ERROR 里的两条历史判断 |

只有确认上表中要找回的节点**永久丢失**、并且接受丢失它上面的数据，才强制参选。

**强制参选**（只在一个节点上做）：

1. 在剩下的节点里选数据最新的一个。比较各节点 `pg_wal` 下最新的 `.history` 文件内容和 `pg_last_wal_replay_lsn()`：一个节点的历史是另一个的前缀时，后者更新；历史相同时 LSN 大者更新。
2. 在选中的节点上执行：

   ```bash
   sudo -u postgres touch /var/lib/pg-ha/state/pg-ha.accept_timeline_loss
   ```

   日志出现 WARN `pg-ha.accept_timeline_loss present and no other node may campaign: taking part in the election although ...`，随后 promote，并把集群的历史代加 1（`/timeline` 的 `generation`，以及该节点 `state_dir` 里的 `pg-ha.generation`）。记录写入后，pg-ha 删除 `pg-ha.accept_timeline_loss`。如果还有别的节点可以参选，这个文件会被忽略（WARN `... present but <node> is on the latest timeline; ignoring the override`）。
3. **其他所有旧节点**（包括之后才找回的节点）都属于旧的历史代：pg-ha 让它们保持停库，不参选、不跟随、不 rewind，`POST /restart` 会被拒绝，ERROR 为 `This node's data belongs to history generation <g>; the cluster is in generation <g+1> ...`。逐个执行：

   ```bash
   curl -u admin:secret -X POST http://<node>:8008/reinitialize
   ```

   节点删除数据目录，从新主库重新克隆，克隆结束后 pg-ha 把新主库发布的代写进本节点的 `state_dir/pg-ha.generation`，之后成为正常副本。

为什么不能 rewind：强制参选的节点落后，PostgreSQL 会再用一次已经存在的 timeline 编号。两条历史可能连起点 LSN 都相同（实测：两个 TL5 都从 0/402B5F0 开始），这时 pg_rewind 会当成同一条历史，副本数据被静默混写。历史代用来把它们区分开。

**确认恢复**：恰好一个节点 `/primary` 返回 200，其他节点 `/replica` 返回 200；所有成员的 `pg-ha.generation` 相同，等于 `/timeline` 的 `generation`。

### 场景 4b：quorum 集群没有主库，投票凑不齐（`pg-ha-ctl recover`）

适用于 `synchronous_mode` 为 `quorum`、`GET /cluster` 里没有 leader、选举一直拒绝投票的集群。原理和限制见「法定人数同步复制」里的「已知限制：failover 之后或节点迟到重新加入的窗口，以及恢复」。`recover` 不写 `/sync`，没有 `--force`，每一步都先只读解释，再由你确认。

**先判断是哪一种**（任意存活节点上，`/sync` 里 `quorum` 对比 `voters`，再看各投票节点是否应答）：

| 现象 | 情况 | 做法 |
|---|---|---|
| 有投票节点永久丢失（销毁、磁盘丢失），`q` 凑不齐 | A：丢失的投票节点已离线 | 下面的「情况 A」 |
| 所有投票节点都应答，`quorum` 大于等于 `voters` 的个数，旧主回不来 | B：所有投票节点在线且 `q >= \|V\|` | 下面的「情况 B」 |
| 只是暂时离线，投票节点会回来 | 不需要 `recover` | 等它们回来，集群会自己选主；`recover` 不带参数会返回 3 |
| `quorum` 大于等于 `voters` 的个数，刚丢失的主库（不在 `voters` 里）只是停顿、断网或重启 | 不需要 `recover` | 先等一个 `ttl`：它回来后自己再次当选（S6（8））；回不来再按情况 B 处理 |

两种情况的命令相同，区别在解释里点名的节点：A 点名离线的投票节点，B 点名一个在线的投票节点（位置最低的那个）。

#### 步骤（两种情况相同）

1. **只读解释**，在任意存活节点上（不发 `POST /vote`，不隔离任何节点）：
   ```bash
   pg-ha-ctl --endpoint http://node1:8008 --username admin --password secret recover
   ```
   退出码 4 表示需要你确认，输出里有候选、被点名的节点、可能丢失的内容和完整的执行命令。退出码 0（已有 leader）、3（集群会自己恢复）时不要继续。旧主的 leader 锁要先过期（TTL，默认 15 秒）；测试里是轮询解释，直到它不再被拒绝（杀节点 14 秒后）。
2. **读懂解释，再执行**。digest 绑定了点名集合和当前状态；状态变了（有节点回来、`/sync` 变了）执行会被拒绝，重新解释即可：
   ```bash
   pg-ha-ctl --endpoint http://node1:8008 --username admin --password secret recover --lost <被点名的节点> --digest <digest>
   ```
   命令最多等 60 秒，直到候选成为主库。授权 15 秒有效；中途想放弃，执行 `pg-ha-ctl recover --cancel`。
3. **确认结果**，见各情况末尾。

#### 情况 A：丢失的投票节点已离线

场景（PG 18.7，5 个节点，`/sync` 的 `q=3`，投票节点 node1 到 node5）：写入端确认的 30 行只存在于 node2（旧主，被杀）和 node5（被杀）上，其它节点都没有。两个节点同时被杀，node5 永久丢失，node2 之后回来。14 秒后（旧锁过期）在 node1 上解释：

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

执行（在 node3 上，同样可以在任意存活节点上执行）：

```console
$ pg-ha-ctl recover --lost node5 --digest b093d82f1aef348ba767f3256a987de5477b85039a287def52f9c3b42cf60b6d
[200] quorum recovery authorized: node1 may be promoted, accepting the loss of node5; the grant expires in 15 s
node1 is the primary (1 s after the grant)
[exit 0]
```

**丢失了什么。** 只有被点名的投票节点持有、且在 quorum 下已确认的提交。这次测试里 node1 上缺少那 30 行（id 101 到 130），基线 20 行完好，没有多出任何未确认的行：

```console
$ psql_on node1 "select phase, count(*), min(id), max(id) from b2 group by phase order by 1"
base|20|1|20
post|1|900|900
```

解释里写 `commits only the lost voters hold may be lost: no`（`risk.possible` 为 `false`）时，不会丢已确认的提交（丢失的投票节点数不超过 `|V| - q - 1`）。其它没有被 quorum 保护的提交（`/sync` 为异步期间确认的）和任何故障切换一样可能丢。

**如何检查。**

1. 新主和审计记录：`/history` 里有一条 `quorum_recovery`，日志里新主有 ERROR `Quorum recovery: took the leader lock under the operator's grant; promoting accepts the loss of node5`：
   ```console
   $ curl -s http://localhost:8008/history | jq -c '.[] | select(.event_type=="quorum_recovery")'
   {"event_type":"quorum_recovery","lsn":"0/6037260","new_leader":"node1","old_leader":"node2","reason":"quorum recovery: accepted loss of node5; timeline loss: no","timeline":2,"timestamp":"2026-11-26T06:20:29Z"}
   ```
2. 和你的应用侧记录（或日志、对账表）对比，找出缺失的已确认行。丢失的节点如果磁盘还在，可以在它停着时用 `pg_waldump` 读它的 WAL，看到底有什么没有到新主。
3. 丢失的节点回来（node5 和 node2 都回来）后会被 `pg_rewind` 回到新主的历史，只有它们持有的行消失。它们回来时的日志：
   ```text
   Created rewind-check marker: standby forked off the newest timeline: replayed timeline 1 up to 0/6038750 but timeline 2 left timeline 1 at 0/6037260; pg_rewind runs once the leader is a confirmed primary
   Running pg_rewind to resync from current primary source=node1
   pg_rewind succeeded; removed the rewind-check marker
   Successfully rejoined cluster as replica
   ```
   约 15 秒后在新主上，所有节点都在流复制：
   ```console
   $ psql_on node1 "select application_name, state, sync_state from pg_stat_replication order by 1"
   node2|streaming|quorum
   node3|streaming|quorum
   node4|streaming|quorum
   node5|streaming|quorum
   ```
   node5 和 node2 上 `phase='batch'` 的行数为 0，总行数 21，和 node1 相同。
4. `/primary` 在整个过程中没有出现过两个节点同时 200（146 个采样，0 次）。

#### 情况 B：所有投票节点在线且 `q >= |V|`

场景（PG 18.7，5 个节点）：先 switchover，再在 `/sync` 为 4 个投票节点、`q=4` 时杀掉新主 node1。四个投票节点 node2 到 node5 都在线，没有 leader：

```console
$ curl -s http://localhost:8011/cluster | jq -c '{leader, sync}'   # 杀死 node1 之前最后一次读取
{"leader":null,"sync":{"kind":"quorum","n":null,"quorum":4,"settled":null,"voters":["node2","node3","node4","node5"]}}
```

投票永远通不过（`q` 等于投票节点数，而候选只能拿到其它的 3 票），只有已死的旧主能放宽 `q`。在 node2 上解释：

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

被点名的 node5 虽然在线，但它没有候选缺少的东西；只要它实际更靠前，投票就会拒绝（`BehindPeer` / `HigherTimeline`），所以不会悄悄丢掉只有它持有的提交。执行：

```console
$ pg-ha-ctl recover --lost node5 --digest f7ae65598e9dbd668ddb10706d129366eec5da7604051631a06c95e955e43632
[200] quorum recovery authorized: node4 may be promoted, accepting the online voter node5 (every voter answered and q >= |V|; no commit a voter holds is given up, node5 leaves the synchronous set until it follows the new primary); the grant expires in 15 s
node4 is the primary (5 s after the grant)
[exit 0]
```

**丢失了什么。** 任何投票节点持有的、已确认的提交都不会丢。这次测试：确认过 61 个 id，新主 node4 上缺失 0 个，node5 持有而 node4 没有的 id 为 0，没有多出未确认的行。没有任何投票节点持有过的提交（`/sync` 异步期间确认的）本来就不受 quorum 保护。被点名的 node5 不进新主最初的同步集合（它既不能确认写入，也不会卡住写入），之后像普通备库一样跟随新主。

**如何检查。**

1. 审计：`GET /cluster` 在授权有效期内显示 `recovery.named_online: true`，`/history` 记录这次晋升：
   ```console
   $ curl -s http://localhost:8011/history | jq -c '.[] | select(.event_type=="quorum_recovery")'
   {"event_type":"quorum_recovery","lsn":"0/80380B0","new_leader":"node4","old_leader":"node1","reason":"quorum recovery: accepted online voter node5 (every voter answered and q >= |V|; no commit a voter holds is given up, node5 leaves the synchronous set until it follows the new primary); timeline loss: no","timeline":3,"timestamp":"2026-11-26T05:54:00Z"}
   ```
   新主的日志有 ERROR `Quorum recovery: took the leader lock under the operator's grant; promoting accepts the online voter node5 ...`。
2. 数据：和应用侧记录对比，应该一个已确认的行都不缺。
3. 旧主 node1 回来后，pg-ha 发现它的 timeline 落后，用 `pg_rewind` 回到新主：
   ```text
   Timeline mismatch — cannot restart, need rejoin via pg_rewind local_timeline=1 upstream_timeline=3
   Running pg_rewind source=host=node4 port=5432 dbname=postgres user=postgres
   pg_rewind succeeded; removed the rewind-check marker
   Follower: rejoined as replica via pg_rewind, following (node4)
   ```
   新主上所有节点都在流复制：
   ```console
   $ psql_on node4 "select application_name, state, sync_state from pg_stat_replication order by 1"
   node1|streaming|async
   node2|streaming|async
   node3|streaming|async
   node5|streaming|async
   ```
   测试读到这一步时 `sync_state` 全是 `async`，`/sync` 随后由 executor 重建；要确认同步复制恢复，请再看 `GET /cluster` 的 `sync` 和 `pg_stat_replication`。
4. `/primary` 在整个过程中没有出现过两个节点同时 200（140 个采样，0 次）。

**什么时候不要用。** 解释返回 3（正常投票已经能通过）时等待；有主库、在 pause 模式、`/config` 无效时被拒绝，按输出里的原因处理；仍然在线并且更靠前、却没有资格参选的投票节点会阻止恢复，先让它参选或修好它。

### 测试 watchdog（开发环境）

Docker Desktop 没有 watchdog 设备；colima 的 Ubuntu 虚拟机内核带 `softdog`，可以用来实测。`soft_noboot=1` 让超时只在内核日志记一条 `softdog: Triggered - Reboot ignored`，不重启虚拟机：

```bash
colima ssh -- sudo modprobe softdog soft_noboot=1
# 只给一个节点设备（/dev/watchdog 同一时间只能被一个进程打开）
cat > /tmp/wd-dev.yml <<'EOF'
services:
  node1:
    environment:
      PG_HA_WATCHDOG_MODE: required
    devices:
      - /dev/watchdog:/dev/watchdog
EOF
docker compose -f docker-compose.yml -f /tmp/wd-dev.yml up -d
colima ssh -- cat /sys/class/watchdog/watchdog0/state     # 主库上为 active
colima ssh -- sudo dmesg | grep -c 'softdog: Triggered'   # 触发次数
```

正常 switchover / failover 后旧主上应为 `inactive` 且没有新增触发；租约丢失而停库失败时应保持 `active` 并触发一次。测完 `colima ssh -- sudo rmmod softdog`。

### 场景 5：DCS (Raft) 数据损坏
pg-ha 启动时发现 Raft 数据文件损坏或读不出，会拒绝启动，日志里写明文件名，例如 `state_machine.json exists but cannot be read: ...; refusing to start without it`，或 `raft_log.wal is damaged at byte offset N: ...`（崩溃留在 WAL 末尾的残缺记录会自动丢弃，不会报这个错）。先排查磁盘（`dmesg`、`df -h`），能从备份恢复该文件就恢复后重启；否则按下面步骤重建所有节点的 Raft 数据。不要只删除这一个节点的文件来让它启动：它会丢掉已投出的选票。

```bash
# 1. 停止所有节点
sudo systemctl stop pg-ha  # 所有节点

# 2. 确认 PostgreSQL 状态 — 找到最新的节点
sudo -u pgha /usr/lib/postgresql/16/bin/pg_controldata \
  /var/lib/postgresql/16/data | grep "Latest checkpoint"

# 3. 清除 Raft 数据（所有节点的 data_dir，默认 /var/lib/pg-ha/raft）
#    目录里是 raft_log.wal、hard_state.json、state_machine.json、membership.json
#    没有 log_entries.json
sudo rm -rf /var/lib/pg-ha/raft/*

# 4. 启动节点（所有节点的 Raft 数据都清空了，等同全新集群：每个节点生成新的随机 node_id，
#    ID 最小的节点生成新的 cluster_id 并 bootstrap。首次引导需要所有节点都在线；
#    30 秒内没有建成集群时进程记 ERROR 并继续运行，后台继续轮询，晚到的节点启动后集群照常建成，不需要重启）
#    启动顺序无关。Raft 数据清空后 `/timeline` 记录也没了，选举要等各节点报告 timeline 之后才能决定（见场景 4a 里「the latest timeline is unknown」）
sudo systemctl start pg-ha
```

### 场景 5a：单个节点的 Raft 数据目录丢失（换盘、误删）
该节点启动时 `raft_log.wal` 是新建的，得到一个新的随机 `node_id`。它向其他节点请求 identify，发现集群已经存在而新 ID 不在成员表里，于是进入「等待被加入」状态：进程不退出，继续轮询，也不会成为集群成员。日志在等待原因变化时记一条 INFO，之后每 60 秒记一条 WARN（首条在启动 30 秒后），内容包含这个节点的名字、地址和 `node_id`：
```
INFO pg_ha_dcs::raft_dcs: Raft first bootstrap: cluster <cluster_id> exists and node <node_id> is not a member; waiting to be added; to add it, a cluster member runs `pg-ha-ctl member add --name <name> --addr <self_addr> --node-id <node_id>`
```
这个节点用的是新 ID，旧 ID 仍在成员表里、地址与这个节点相同，所以日志里的 `member add` 先会被 409 `member_conflict`（`details.reason` 为 `addr_in_use`）拒绝：要先移除旧 ID。在这种状态下：
- 这个节点没有 Raft 成员身份：`/node` 的 `raft_role` 为 `null`，`cluster_id` 为 `null`，它不持有 leader lock，不会成为主库，也不会运行 `initdb`（没有 Raft 状态时它的所有 DCS 写都失败，没有 leader 可以转发）。
- 其余节点不受影响，继续服务。leader 发给它的 RPC 带的是旧 ID，新节点用 409 拒绝，不会采纳集群的 `cluster_id`；新节点每个对端每 30 秒最多记一条 ERROR `Rejected Raft RPC ... target node id mismatch`，发送方每次被拒记一条 WARN。
- 不要把别的节点的数据目录拷过来（ID 重复会被拒绝），也没有「把旧 ID 写回去」的办法。

处理：
1. 其余节点仍有多数派时，集群继续服务；让这个节点保持停止。
2. 移除旧 ID：`pg-ha-ctl member remove <旧 node_id> --name <name>`（旧 ID 在 `member list` 里，地址与这个节点相同）。旧 ID 已离线，所以按「在线移除节点」里离线投票成员的规则：其余投票成员都在线并已追上，且移除之后至少还剩 2 个投票成员；它若持有 leader 锁，先等 failover。
3. 执行日志里的 `member add`（同一个名字、同一个地址、新 ID），需要时再 `member promote`。这个节点的 PGDATA 保留与否都可以：pg-ha 按备库启动它并在需要时 pg_rewind，PGDATA 也丢了时重新克隆。修改地址还没有做（见 [TODO.md](TODO.md)）。
### 场景 6：Raft 数据目录写失败（磁盘满 / IO 错误）

Raft 数据落盘失败时，该节点的 Raft 会停止，不会继续把未落盘的状态当成已提交。进程本身不退出。

现象：

- 日志出现 `ERROR Raft storage persistence failed (<对象> <动作>): <错误>`
- 该节点所有 DCS 写失败（日志里续锁、`touch_member` 报错）；`/cluster` 显示的是停止那一刻的旧视图
- 如果该节点当时持有 leader lock，下一次续锁失败后先写 `standby.signal` 和 rewind 检查标记、再停掉 PostgreSQL；之后 pg-ha 只把它作为只读备库启动，不会再成为可写主。其他节点按正常 failover 接管
- 修复并重启 pg-ha 后，它对新主做一次 pg_rewind 检查后跟随
- 集群剩余多数派不受影响

```bash
# 1. 确认原因
df -h /var/lib/pg-ha/raft
journalctl -u pg-ha | grep "Raft storage persistence failed"

# 2. 释放空间或修复磁盘

# 3. 重启该节点的 pg-ha（Raft 不会自行恢复）
sudo systemctl restart pg-ha

# 4. 确认重新加入
curl -s http://localhost:8008/cluster | jq .
```

### 场景 7：节点处于非 pg-ha 造成的恢复

pg-ha 只 promote 它自己配置的备库（有 `standby.signal`）。PG 在 recovery 却没有 `standby.signal` 时，pg-ha 不 promote、不 rewind、不让它参选；如果它持有 leader lock，会释放锁让其他节点接管（pause 模式下保留锁，但 `/primary` 仍为 503）。规则见 [invariants.md](invariants.md) 1a 节。

现象：

- 日志 `ERROR ... in recovery pg-ha did not create ... Operator action required`，并注明 `recovery.signal present` 或 `neither standby.signal nor recovery.signal present`
- 该节点 `state` 为 `unknown`，`/primary`、`/replica` 均为 503，`/health` 仍为 200

处理：

```bash
# 情况 A：有 recovery.signal —— 有人在做归档 / PITR 恢复
#   完成恢复后由运维决定：promote 后作为独立实例处理，或清空数据目录让 pg-ha 重新 clone
# 情况 B：两个文件都没有 —— standby.signal 在运行中被删
#   重新创建它，把节点交还 pg-ha；下一轮即恢复跟随
sudo -u postgres touch /var/lib/postgresql/16/data/standby.signal

# 确认
curl -s http://localhost:8008/node | jq '{state, role, pg_in_recovery}'
```

### 场景 8：备库被报告为 `replay_stuck`

备库已收到 WAL，但重放位置在卡住判定时限内没有前进（见「Replica 检查」），就会被摘出服务：`/replica` 返回 503 `replay_stuck`，不发布 WAL 位置，不能被选举也不能投票。集群的其它部分不受影响，其它备库保持原角色。如果卡住期间主库失效，卡住的那个不会被提升。async 模式会提升一个健康的备库；quorum 或 sync 模式下，如果卡住的节点是 voter，则不会提升任何备库：投票无法统计卡住的节点（日志 `quorum vote refused: InsufficientVotes`），因为旧主库已确认的提交可能在该节点已收到但未重放的 WAL 里。集群会一直没有主库，直到卡住的节点恢复（重启或重新初始化）或旧主库回来；两者都不发生时，按「场景 4b」操作（`pg-ha-ctl recover`）。

现象：

- `/node` 显示 `"replay_stuck": true`、`"state": "unknown"` 和 `"wal_position": null`；`pg_ha_replay_stuck` 为 1
- 日志里有 `WARN ... replay stuck: received WAL up to X but replay has stayed at Y for at least N s`，后面跟着下一步建议
- 在该节点上用 `psql` 看，`pg_last_wal_receive_lsn()` 高于 `pg_last_wal_replay_lsn()`，而且重放位置不动

处理：

```bash
# 看两个位置，以及重放是否被暂停
psql -c "SELECT pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn(), pg_is_wal_replay_paused()"
# 因参数不足而暂停重放（PostgreSQL 14+，PostgreSQL 日志里有 "recovery has paused"）：
# 用不小于主库的参数重启本节点
curl -s -X POST http://localhost:8008/restart
# 其它原因（本地 WAL 损坏或缺失）：从主库重建这个备库
curl -s -X POST http://localhost:8008/reinitialize
# 确认：replay_stuck 回到 false，/replica 返回 200
curl -s http://localhost:8008/node | jq '{state, replay_stuck, wal_position}'
```

重放位置重新前进、PostgreSQL 重启或节点离开恢复状态时，这个状态会自行清除。
### 场景 9：备库启动被拒绝：参数设置不足
备库重启时，主库仍在用更高的 `max_connections`（或 `max_prepared_transactions`、`max_locks_per_transaction`、`max_wal_senders`、`max_worker_processes`）。PostgreSQL 拒绝启动它：
```
FATAL:  recovery aborted because of insufficient parameter settings
DETAIL:  max_connections = 100 is a lower setting than on the primary server, where its value was 120.
```
通常 pg-ha 会自己恢复：它用较高的值启动备库（WARN `max_connections: configured 100, starting with 120 because the primary ran with 120 ...`），节点重放并流复制，`/replica` 返回 200，`/node` 显示 `parameter_overrides` 和 `pending_restart: true`。主库已经调低之后，WAL 里仍有 `PARAMETER_CHANGE` 记录、只有重放时才发现的要求也在此列：第一次启动失败，pg-ha 从拒绝信息里读出要求的值，再用它启动一次。
没有任何一次启动能成功时（例如较高的值超出主机共享内存，或用了调高的值仍被拒绝），节点保持停止，`/replica` 返回 503 `insufficient_parameters`，`/node` 显示 `insufficient_parameters`（`name`、`configured`、`required`）和 `next_step`，pg-ha 用同样的话记一条 ERROR。每个 HA 周期再试一次。这不算启动失败：不 rejoin，不 `pg_rewind`，不重建，也不写保持文件，因为它们都改不了这个参数。
处理：
```bash
# 看节点报告了什么，以及 pg-ha 试过什么
curl -s http://localhost:8008/node | jq '{state, pending_restart, parameter_overrides, insufficient_parameters, next_step}'
# 把本节点的这个参数调到不低于要求值（PATCH /config，或 postgresql.auto.conf），
# 或排除较高的值起不来的原因（共享内存、内核限制），pg-ha 下一个周期会启动它。
# 要有意调低参数时：先重启主库，等备库重放之后再重启备库，调高状态就结束了：
curl -s -X POST http://localhost:8008/restart
curl -s http://localhost:8008/node | jq '{pending_restart, parameter_overrides}'
```
不要为此使用 `POST /reinitialize`：重建会从主库的 WAL 里再次得到同样的要求值。PostgreSQL 崩溃后留在数据目录里的 core 文件，pg-ha 不会删除。

---

## 调试技巧

### RUST_LOG 环境变量

```bash
# 修改 systemd 服务的环境变量
sudo systemctl edit pg-ha
# [Service]
# Environment=RUST_LOG=pg_ha_core::ha=debug,pg_ha_dcs=debug,pg_ha=info

sudo systemctl restart pg-ha

# Docker 环境：在 compose 文件的 environment 里加一行，然后重建容器
#   RUST_LOG: "pg_ha_core::ha=debug,pg_ha=info"
docker compose up -d
```

**常用日志级别组合：**

| 场景 | RUST_LOG 值 |
|------|------------|
| 正常运行 | `pg_ha=info` |
| 排查 HA 决策 | `pg_ha_core::ha=debug,pg_ha=info` |
| 排查 Raft 共识 | `pg_ha_dcs=debug,openraft=info,pg_ha=info` |
| 排查 Raft 网络 | `pg_ha_dcs::network=trace,pg_ha=info` |
| 排查 API 请求 | `pg_ha_api=debug,pg_ha=info` |
| 排查 Proxy | `pg_ha_proxy=debug,pg_ha=info` |
| 全量 trace | `trace`（只放开 openraft 等第三方 crate 的大量输出，pg-ha 自己的目标要用上面更具体的写法；仅短期调试用） |
程序总会在 `RUST_LOG` 之后追加 `pg_ha=info` 和 `openraft::replication=off`，同一目标的指令后者替换前者：`RUST_LOG=pg_ha=debug` 或 `RUST_LOG=off` 改不了 `pg_ha` 的日志级别。更具体的目标（`pg_ha_core::ha`、`pg_ha_dcs`、`pg_ha_api`、`pg_ha_proxy` 等）优先，所以要调整级别就写这些目标。

### JSON 日志模式

生产环境推荐使用 JSON 日志，方便 ELK / Loki 等日志平台采集：

```bash
# 启用 JSON 日志
export PG_HA_LOG_FORMAT=json

# systemd 配置
Environment=PG_HA_LOG_FORMAT=json

# Docker 配置
environment:
  PG_HA_LOG_FORMAT: json
```

JSON 日志配合 jq 快速筛选（`journalctl -o cat` 去掉 journald 的行前缀，否则 jq 解析不了；日志文本在 `.fields.message`）：

```bash
# 筛选 ERROR 级别
journalctl -u pg-ha -o cat --no-pager | jq 'select(.level == "ERROR")'

# 筛选 HA 模块日志
journalctl -u pg-ha -o cat --no-pager | jq 'select(.target | startswith("pg_ha_core::ha"))'

# 筛选最近 failover 相关日志
journalctl -u pg-ha -o cat --no-pager | jq 'select((.fields.message // "") | contains("failover") or contains("promote"))'
```

### 常见错误排查表

| 错误现象 | 可能原因 | 排查步骤 |
|---------|---------|---------|
| `Raft cluster not ready after 30s` | 节点间 2380 端口不通 | 检查防火墙、DNS 解析 |
| `Cannot resolve Raft RPC address` | DNS 解析失败 | 确认 hostname 可解析，或改用 IP |
| `failed to acquire lock, following new leader` | 已有其他节点持有 Lock | 正常行为，检查 /cluster 确认 |
| `pg_rewind failed; PostgreSQL is stopped ...` | WAL 不可用或无 data-checksums；节点停库等待运维 | 见「场景 3」；以后检查 `wal_keep_size`，确认 initdb 使用了 `--data-checksums` |
| `DCS error: ...`（例如 `Forward to leader failed`），或 `PUT /config` 返回 `DCS write failed: ...` | Raft 集群无 leader | 检查 Raft 节点数是否满足多数派 |
| `Raft storage persistence failed` | Raft 数据目录磁盘满或 IO 错误，本节点 Raft 已停止 | 见「场景 6」，修复磁盘后重启 pg-ha |
| `unmanaged recovery` / `operator action required` | PG 在 recovery 但没有 `standby.signal`（`recovery.signal` 归档恢复，或 `standby.signal` 被删） | 见「场景 7」 |
| 成员 `state` 为 `unknown`，进程却在运行 | 本轮未能观测 `pg_is_in_recovery()`，或处于非 pg-ha 造成的恢复 | 看 `GET /node` 的 `pg_in_recovery` 与日志；连续多轮则检查 PG 是否卡住 |
| `PostgreSQL failed to start` | 数据目录权限、端口冲突 | 检查权限 `chmod 0700 PGDATA`、端口 `ss -tlnp` |
| API 返回 `401 Unauthorized` | Basic Auth 凭证错误（`code` 为 `unauthorized`） | 检查配置的 username/password |
| Proxy 6432 连不上 | Primary 不健康或 HA 未就绪 | 检查 `/primary` 端点 |
| Proxy 上的连接在对端静默消失后约 60 秒才断开；后端连不上时客户端约 5 秒被断开 | Proxy 的 TCP keepalive（空闲 30 秒、间隔 10 秒、3 次探测）和 5 秒后端连接超时，均为固定值 | 见架构文档「连接存活检测」 |
| `pending_restart = true` | 修改了需要 restart 的 PG 参数 | 执行 `POST /restart` |
| 节点反复重启，`Configuration error: ttl (...) must be ...` | 配置不满足 `ttl > loop_wait` 或 `ttl >= loop_wait + retry_timeout + watchdog.safety_margin` | 见「HA 时间参数约束」 |
| `PATCH /config` 返回 400 `Rejected, configuration not changed` | 改动后的 `ttl` / `loop_wait` / `retry_timeout` 不满足约束 | 见「HA 时间参数约束」 |
| `DCS write timed out` | DCS 写在 `retry_timeout` 内没有完成：Raft 失去多数派或网络慢 | 检查 Raft 节点间连通性；锁持有者上会随之降级 |
| `Leader lease expired before the lock renewal completed` | 锁持有者在租约内没能续锁，已自行停库 | 分区时是预期行为；健康集群里出现则检查 PG 与 DCS 延迟，或调大 `ttl` |
| `replication lag` 持续增长 | 网络带宽不足或 Primary 写入过重 | 检查网络、考虑调大 `wal_keep_size` |

### pg-ha-ctl CLI 工具

CLI 只访问 REST。参数是 `--endpoint`（默认 `http://127.0.0.1:8008`），不是 `--url`。

管理接口在配置了 `restapi.username` 和 `restapi.password` 时要求 Basic Auth。`--username` 覆盖环境变量 `PG_HA_USERNAME`，`--password` 覆盖 `PG_HA_PASSWORD`。两个都空则不发送 `Authorization`，认证关闭的集群与以前相同。只给了其中一个时，进程以退出码 2 结束，不发请求。两个都有时，每个请求都带 Basic Auth，包括 `list`。密码用环境变量，避免出现在进程列表里。非 2xx（含 401）退出码为 1，并打印状态码和响应里的 `message`。

REST 为 HTTPS 时把 `--endpoint` 改成 `https://`。服务器证书由私有 CA 签发时加 `--cacert`（覆盖 `PG_HA_CACERT`）。`require_client_cert: true` 时再加 `--cert` 和 `--key`（分别覆盖 `PG_HA_CERT`、`PG_HA_KEY`）。只给证书或只给私钥时退出码 2，不发请求。Basic Auth 解决的是 HTTP 401；没有这三份材料时，mTLS 在握手阶段就失败，到不了 401。

`recover` 对应 `GET` / `POST` / `DELETE /recovery`，不带参数只读。退出码：0 完成或无事可做，1 错误，2 用法错误（`--lost` 必须带 `--digest`，`--cancel` 不能和它们同用），3 集群会自己恢复，4 被拒绝或需要确认（执行时的 HTTP 409 也是 4）。流程见「法定人数同步复制」，逐步的运维步骤见「场景 4b」。
`list` 打的是 `/node`，只打印这一台节点，不是 `/cluster` 的全体成员。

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

`reinitialize` 对应 `POST /reinitialize`：拒绝在 leader 上执行；在副本上，PostgreSQL 在运行时先 `pg_ctl stop -m immediate`（已经停着就不再停），然后删掉数据目录（先清掉本节点 `state_dir` 里的 `pg-ha.rewind_check`、`pg-ha.rewind_failed`、`pg-ha.accept_timeline_loss`、`pg-ha.generation`），下一个 HA cycle 再 clone。成功响应是 HTTP 202 加 `{"message": "Node reinitialized, will clone on next cycle"}`（clone 在回复之后进行）。它是 pg_rewind 失败后的标准处理（见「场景 3」）。节点上的 PostgreSQL 正以主库运行（不持锁）时，pg-ha 先写 `standby.signal` 和标记再停库；停库失败则返回错误 `Reinitialize: stopping PostgreSQL failed: <错误>; data directory not removed (pg-ha keeps fencing it)`，不删除数据目录。副本停库失败时同样返回错误 `Reinitialize: stopping PostgreSQL failed: <错误>; data directory not removed`，数据目录和状态文件都保留。所有删除 PGDATA 的路径（reinitialize、重建、清理失败的 clone、下面的中断 clone 自愈）还有一道检查：`postmaster.pid` 指向一个存活的 postgres 进程时拒绝删除，什么都不动（旧的、进程已不存在的 `postmaster.pid` 不挡路）。

**clone 被中断后自愈。** pg-ha 在 pg_basebackup 开始之前在 `state_dir` 写 `pg-ha.clone_in_progress`，在 clone、代文件和备库配置都完成之后才删除。pg_basebackup 期间节点被 SIGTERM、被 kill 或掉电，数据目录只有一半（没有 `global/pg_control`），标记留在原处。下一个 HA cycle 看到节点没有运行 PostgreSQL、没有持有 leader lock、没有暂停，就删掉这个数据目录（WARN `Interrupted clone found (...)`）并重新 clone，不需要 `POST /reinitialize`。标记在、数据目录却完整（`pg_control` 存在）时，只有集群里有可以克隆的成员才会删除，否则保留（它可能是最后一份数据）并记 WARN。旧版本留下的半个 clone（没有标记、没有 `global/pg_control`、有 `backup_label`）同样处理。pg-ha **不会**自动处理：没有标记、没有 `backup_label`、没有 `global/pg_control` 的目录（来源不明），以及有 `pg_control` 的目录；这些情况用 `POST /reinitialize`。

`GET /history` 读 DCS 的 `/history` key，返回 JSON 数组，最旧的在前，所有节点返回同样的内容，节点重启后仍在。每条：`timestamp`（Unix 秒）、`event_type`（`failover`、`switchover` 或 `quorum_recovery`；枚举里还有 `promote`，当前不使用）、`old_leader`（switchover 取意图里的旧主，其他取 `/timeline` 记录的上一个主，不知道则为 null）、`new_leader`、`reason`、`timeline` 和 `lsn`（新主创建的 timeline 及其起点 LSN，即 promote LSN；旧条目或读不到时缺失为 null）。最多保留 100 条，超出时丢最旧的。

写入时机：新主抢到 leader lock 后，在之后第一个 Hold 周期追加；写失败则每个周期重试，不影响选主和 lease。这是尽力而为：新主在抢锁和追加之间崩溃，这一条会丢。不记录：集群首次 bootstrap 的第一个主（新集群返回 `[]`）、standby cluster 的 standby leader。DCS 读失败时返回 503。不要把它当成完整的 failover 审计日志。

---

## 监控建议

### 关键指标

| 指标 | Prometheus 名称 | 说明 |
|------|----------------|------|
| 节点角色 | `pg_ha_node_role` | 标签 `role`，当前角色为 1 |
| PostgreSQL 状态 | `pg_ha_pg_state` | 标签 `state`（如 `running`） |
| 复制延迟 | `pg_ha_replication_lag_bytes` | 延迟过高说明性能问题 |
| DCS 可达性 | `pg_ha_dcs_last_seen_seconds` | 超过 TTL 说明 Raft 异常 |
| Timeline | `pg_ha_timeline` | 变化说明发生了 failover |
| 待重启 | `pg_ha_pending_restart` | 需要手动 `POST /restart` |
| 暂停模式 | `pg_ha_is_paused` | 自动 failover 已禁用 |
| 重放卡住 | `pg_ha_replay_stuck` | 1 表示该备库无法重放已收到的 WAL，不参与选举和投票 |
| 参数被调高 | `pg_ha_parameter_overrides` | 大于 0 表示该备库以高于配置的值运行；等主库用较低的值重启后，再重启这个备库（见「需要重启的参数的重启顺序」） |

Failsafe 在内嵌 RaftDcs 下不适用，已移除；没有 `pg_ha_failsafe_active` 指标。

### 告警阈值建议

```yaml
# Prometheus Alerting Rules 示例
groups:
  - name: pg-ha
    rules:
      # 复制延迟告警
      - alert: PgHaReplicationLagHigh
        expr: pg_ha_replication_lag_bytes > 10485760  # 10MB
        for: 2m
        labels:
          severity: warning
        annotations:
          summary: "pg-ha 复制延迟超过 10MB"

      - alert: PgHaReplicationLagCritical
        expr: pg_ha_replication_lag_bytes > 104857600  # 100MB
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "pg-ha 复制延迟超过 100MB，可能丢数据"

      # DCS 不可达
      - alert: PgHaDcsUnreachable
        expr: pg_ha_dcs_last_seen_seconds > 15
        for: 30s
        labels:
          severity: critical
        annotations:
          summary: "pg-ha 无法与 Raft DCS 通信超过 15s"

      # 非预期 Timeline 变化（发生了 failover）
      - alert: PgHaTimelineChanged
        expr: changes(pg_ha_timeline[5m]) > 0
        labels:
          severity: warning
        annotations:
          summary: "pg-ha timeline 发生变化，可能进行了 failover"

      # 节点不活跃
      - alert: PgHaNodeDown
        expr: up{job="pg-ha"} == 0
        for: 30s
        labels:
          severity: critical
        annotations:
          summary: "pg-ha 节点不可达"

      # 待重启未处理
      - alert: PgHaPendingRestart
        expr: pg_ha_pending_restart == 1
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "pg-ha 有待重启的配置变更未执行"
```

### Grafana Dashboard 建议

核心面板：

1. **集群拓扑**：显示各节点角色 (Primary/Replica)
2. **复制延迟时间线**：`pg_ha_replication_lag_bytes` 按节点分组
3. **DCS 延迟**：`pg_ha_dcs_last_seen_seconds` 按节点分组
4. **Timeline 变化**：`pg_ha_timeline` 按节点分组，阶梯图
5. **节点健康状态**：`pg_ha_pg_state`

`GET /history` 记录 failover / switchover（最多 100 条，尽力而为，节点崩溃时可能丢最近一条），可以做「切换历史」面板，但不要当作完整审计。

### Prometheus Scrape 配置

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

REST API 启用 `restapi.tls` 后，抓取必须改用 HTTPS 并信任服务器证书的 CA；mTLS 还要带客户端证书：

```yaml
scrape_configs:
  - job_name: "pg-ha"
    scrape_interval: 5s
    scheme: https
    tls_config:
      ca_file: /etc/prometheus/pg-ha-ca.crt
      # 仅 mTLS（require_client_cert: true）需要：
      cert_file: /etc/prometheus/pg-ha-client.crt
      key_file: /etc/prometheus/pg-ha-client.key
    static_configs:
      - targets:
          - "10.0.1.1:8008"
          - "10.0.1.2:8008"
          - "10.0.1.3:8008"
    metrics_path: /metrics
```
