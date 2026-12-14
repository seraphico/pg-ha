# pg-ha TODO — 生产就绪路线图

[English](en/TODO.md)

本文对照当前代码（2026-12，标签 `v0.2.4`）。已落地的项标为完成；仍开放的项按代码里的实际缺口描述，不沿用过时现状。

## 项目概述

pg-ha 是一个用 Rust 编写的 PostgreSQL 高可用方案，对标 Patroni 那类能力（自动故障切换、同步复制、健康检查），同时去掉 etcd/ZooKeeper/Consul 和 HAProxy。不逐项照搬 Patroni 的外部依赖和全部开关。

**核心架构**：每个节点运行单个 `pg-ha` 二进制进程，内含：

- **HA Engine** — 周期性决策循环，管理 failover 和 promotion
- **Raft DCS** — 基于 openraft 0.9 的嵌入式共识，替代 etcd
- **REST API** — axum 实现的健康检查和管理端点（默认端口 8008，默认明文 HTTP；配置 `restapi.tls` 后为 HTTPS，可选 mTLS）
- **TCP Proxy** — 读写分离代理（RW:6432, RO:6433），带主动健康检查、fall/rise 和每后端 `maxconn`。REST 为明文时探活走 `http://`；配置 `restapi.tls` 后走 `https://`，mTLS 时出示本节点服务端证书。

**当前版本**：0.2.4（与 git tag `v0.2.4` 一致）  
**代码结构**：Cargo workspace，`edition = "2024"`。核心 crate：`pg-ha-core`（HA 逻辑）、`pg-ha-dcs`（Raft）、`pg-ha-proxy`（代理）、`pg-ha-api`（REST）、`pg-ha-ctl`（CLI）

**已实现的关键能力**：

- 自动 failover、手动 switchover / failover（同步复制开启时强制候选属于 DCS `/sync`）
- Raft RPC TLS（`raft.tls`；开发用 `docker-compose.yml` 已挂载证书）。#94：`raft.tls`（含 `ca_cert`）为必填，2380 一律 mTLS，且只接受 SAN 匹配集群成员主机（配置列表 ∪ 当前 Raft 成员）的证书；`require_client_cert` 已从 Raft 移除。不配 `raft.tls` 须显式 `allow_insecure_raft: true`（仅限开发，启动 WARN）。破坏性变更，见发布说明
- REST API TLS（`restapi.tls`，#56）：`cert` + `key` 启用 HTTPS，加 `ca_cert` + `require_client_cert: true` 启用 mTLS（fail-closed，拒绝无证书/外部 CA）；省略即明文 HTTP。与 Raft 同为 rustls 服务端 mTLS（Raft 另加成员身份校验）
- Raft 日志 append-only WAL（`raft_log.wal`，超过 4 MiB 压缩）+ `hard_state.json` / `state_machine.json` / `membership.json`
- Watchdog（Linux `/dev/watchdog`；仅可写主 + 有效租约时喂狗，超时 = TTL − `safety_margin`；默认 `mode: off`）
- 优雅停机：等待 `shutdown.drain_timeout_secs`（期间续锁）→ Leader 上 CHECKPOINT + 停库（`-m fast`，失败再 `-m immediate`），受 leader 租约限制 → 停库后才释放 leader lock；停不掉时不退出
- Prometheus metrics、文本或 JSON 日志（`log_format` 或 `PG_HA_LOG_FORMAT`）
- Docker Compose 3 节点开发集群、`make up` / `make test`
- 动态同步复制（`async` / `sync` / `quorum` 三种模式）、`/sync` `/async` 健康检查、级联复制（`tags.replicatefrom`）
- Standby cluster：动态配置 `standby_cluster` 已接入 HA 循环的远端跟随；`Ha::cascade_promote` 无 REST/CLI 入口

**此前没接到运行路径、现已接通或闭合的接口**：`GET /history` 已接通（#68）——DCS `/history` key，failover / switchover 在 promote 后的 Hold 周期尽力追加；Raft 快照落盘（#61）——快照持久化到 `snapshot.json`、重启读回，见下文 #14；`/failover` 无 TTL（#60）——非空意图带集群 `ttl` 自过期，见下文 #13；成员 `conn_url` 含密码（#57）——密码不再写入 DCS，见下文 #15；Failsafe（#59）——裁定为 NO-GO 并移除表面代码，见下文 #4。同步侧的 `maximum_lag_on_syncnode`（#52）已接入；选举侧的 `maximum_lag_on_failover`（#71）和 REST `replication_lag`（#69）均已接入。

---

## P0 — 阻塞上线（必须在生产部署前完成）

编号 13、14（旧编号）已闭合；编号 15（成员 `conn_url` 含密码）已闭合。编号 1（REST API TLS）与编号 2 已完成；编号 2 留在这里是因为同步复制的 Quorum 已知限制还有几项开放（见下）。13–15 使用文末编号，避免打乱已经写在别处的「TODO #1」。

### 1. REST API TLS 支持 ✅ 已完成（#56）

**已实现**：走路线 A（内建 HTTPS），`src/main.rs` 对 REST 的监听分支与 Raft 对称：`restapi.tls` 省略时保持 `axum::serve` 明文 HTTP（现有部署不受影响）；设置 `cert` + `key` 时用 `axum_server::bind_rustls` + `RustlsConfig::from_pem_file` 提供仅服务端认证的 HTTPS；再设置 `ca_cert` 并把 `require_client_cert` 设为 `true` 时走共享的 `build_mtls_server_config`（`WebPkiClientVerifier`，fail-closed），`require_client_cert=true` 而 `ca_cert` 缺失/不可读时启动即报错退出。`build_mtls_server_config` 现仅服务 REST；Raft 使用 `crates/pg-ha-dcs/src/raft_tls.rs` 的 `build_raft_server_config`（在其上叠加成员 SAN 校验）。配置形状与 `raft.tls` 的服务端字段一致（`cert`/`key`/`ca_cert`/`require_client_cert`）。

docker-compose.yml + docker/entrypoint.sh 新增 `PG_HA_RESTAPI_TLS_*` 变量，默认关闭（空 cert = 明文）。文档见 [部署指南](deployment-guide.md) 的「REST API TLS / mTLS」。Docker 验证里，mTLS 下无证书的连接得到 TLS alert 116，外部 CA 证书得到 alert 48。

**已实现文件**：

- `src/main.rs` — REST 与 Raft 的监听分支；REST 用 `build_mtls_server_config`，Raft 用 `raft_tls.rs`
- `crates/pg-ha-core/src/config.rs` — `RestApiTlsConfig`、`RestApiConfig.tls`、`RaftTlsConfig`
- `crates/pg-ha-api/src/lib.rs` — 路由组装，不含传输层（不变）

**代理探活（#64，已完成）**：TCP 代理对 `/primary`、`/replica` 的探活跟着 `restapi.tls`。未配置时仍是明文 `http://`；配置了证书后用 `https://` 和 `ca_cert`；`require_client_cert` 时出示本节点的 REST 服务端证书。

---

### 13. `/failover` 键没有 TTL —— ✅ 已修复（#60）

**现状（已闭合）**：`RaftDcs::set_failover_value` 现在对**非空**意图写入 `ttl: Some(lock_ttl())`，复用集群 `ttl`（leader-lease 的同一个 TTL，默认 30s，随动态 `ttl` 变化；未新增配置项）。指定的候选节点死了或从成员列表里消失时，`/failover` key 在约 `ttl` 秒后按状态机墙钟过期、被过滤出集群视图，选举回到正常「谁最健康」——不再被死 candidate 永久卡成无主。清除语义不变：抢锁成功后写空串仍清掉 key（空值不带 TTL）。  
**落点**：

- `crates/pg-ha-dcs/src/raft_dcs.rs` — `set_failover_value`（非空值带 `ttl: Some(lock_ttl())`）
- 单测 `raft_dcs::tests::failover_intent_expires_and_clear_still_works`
- Docker 验收 `tests/e2e/test_failover_ttl.sh`
- 文档 `docs/operations-guide.md`「`/failover` key 的 TTL」、`docs/invariants.md` S3

---

### 14. Raft 快照不落盘 — ✅ 已完成（#61）

**已实现**：Raft 快照现在落盘到 `snapshot.json`，`new_persistent` 重启时连同 `hard_state.json`、`state_machine.json`、`raft_log.wal`、`membership.json` 一起读回。`get_current_snapshot` 因此在重启后仍能返回快照——重启之后、下一次自动快照之前，落后很多需要快照才能追上的节点不再触发 snapshot not found、不再停掉领导者的 Raft。  
**相关文件**：

- `crates/pg-ha-dcs/src/store.rs` — `new_persistent`、`build_snapshot`、`get_current_snapshot`

---

### 15. 成员 `conn_url` 把超级用户密码写进 Raft 日志 — ✅ 已完成（#57）

**裁定（彻底修复）**：成员 `conn_url` **不再写入超级用户密码**，`touch_member` 组装的 `conn_url` 只含 `host/port/dbname/user`，各字段过 `libpq_quote` 转义——因此密码不再进入 Raft 日志 / `raft_log.wal` / `state_machine.json` / snapshot。灾备路径（`pg_rewind`、`pg_basebackup`、rewind 前 `psql` 探测）改从本节点本地 `postgresql.superuser.password` 取对端凭据，经子进程 `PGPASSWORD` 传入（不落盘、不进 argv、日志脱敏）。要求集群所有节点 superuser 密码一致。docker 集群验证：三节点 Raft 状态 grep `password=secret` 全部 CLEAN；pg_rewind / pg_basebackup / 探测在无密码 `conn_url` 下端到端成功重新加入流复制。详见 invariants.md R3、operations-guide.md、deployment-guide.md。  
**相关文件**：

- `crates/pg-ha-core/src/ha/helpers.rs` — 组装 `conn_url`（已去除 `password=`）
- `crates/pg-ha-core/src/postgresql.rs` — `basebackup` / `rewind` / `source_answers_as_primary` 注入 `PGPASSWORD`

---

### 2. 同步复制 Failover 约束 — ✅ 已完成（S5）

**已实现**：`synchronous_mode` 为 `"sync"` 或 `"quorum"` 时，自动选举与指定 `candidate` 的 Failover/Switchover 均强制候选属于 DCS `/sync.sync_standby`；名单缺失、空或为 `*` 时不晋升；不合格候选返回 409，错误对象的 `code` 为 `command_rejected`。权威来源仅为 DCS `/sync`。`synchronous_mode_strict` 只影响写阻塞，不参与选举。

**同步侧已补齐（#52）**：`maximum_lag_on_syncnode`（动态配置，单位字节，`None`=关闭）已接入——`enforce_synchronous_replication` 从 `pg_stat_replication` 读实时 lag，只有实际在流复制且 lag 在阈值内的备库才算合格并被加进 `/sync`。两阶段写入（DCS `/sync` 始终是 PG `synchronous_standby_names` 的子集，加/删对称顺序）落地；strict 用不可满足的占位名单真正阻塞写入（不是 `'*'`）。详见 [invariants.md](invariants.md) S5 与 [operations-guide.md](operations-guide.md)「两阶段过渡窗口」。

**仍开放**：

- ~~Quorum 模式的运维文档~~ ✅ 已补（#92）：`/wal`、mark 与 gate、僵尸主库警告、选型和 `synchronous_node_count` 取值见[运维指南](operations-guide.md#法定人数同步复制quorum)。
- ~~Quorum 自愈~~ ✅ 已完成（#101）：双重故障后回来的节点由 `pg_control_recovery()` 提供时间线下界而自动恢复；被拒投票和非最健康周期会刷新成员记录；卡住的集群在 `/replica` 上返回 503 并带原因，`GET /cluster` 有 `election` 对象；投票按前缀规则计入停在祖先 timeline 切换点之内的投票节点；失去多数派时备库不为跟随未确认的锁而重启 PostgreSQL。
- ~~Quorum 恢复~~ ✅ 已完成（#102）：投票节点永久丢失时用 `pg-ha-ctl recover` 点名并接受丢失（`/recovery` 授权，不写 `/sync`，无 `--force`），容器测试覆盖 PG 18 和 PG 16。所有投票节点在线但 `q >= |V|` 且没有 leader 时，`recover` 提议放弃一个在线投票节点（位置最低的那个，不丢任何投票节点持有的已确认提交）；暂停刚当选的新主可以在容器里复现这个状态，见运维指南。
- 仍开放：failover 之后，或成员记录已过期的投票节点回来时，`q` 暂时等于 `|V|`（PG 18 的 3 节点容器里约 15 秒），没有节点能赢得投票。窗口内丢失主库，集群就没有主库，需要 `pg-ha-ctl recover`。
- 仍开放：3 节点集群丢失主库和一个投票节点后 Raft 多数派也丢了，无法写入授权。
- 仍开放：幸存的备库重放过新 timeline 的 WAL 后在没有接收进程的情况下重启，发布的 timeline 偏低；知道新 timeline 的节点永远不回来时，集群仍没有主库，需要运维介入（见运维指南）。
- ~~`maximum_lag_on_failover`~~ ✅ 已完成（#71）：已接入 `is_healthiest_node`——参照是当轮已通过资格/running/sync 闸门的候选集合（含自身）里最大的 `wal_position`，落后超阈值的候选（含自身）不参选，`wal_position` 未知者保守排除；阈值 `None`（默认）功能关闭、与接入前逐字节等价（与同步侧的 `maximum_lag_on_syncnode` 一致）
- ~~`replication_lag`~~ ✅ 已完成（#69）：`/node`（原 `/patroni`）、`/primary`、`/replica` 和 `/metrics` 的 `timeline`、`wal_position`、`replication_lag` 由 HA 循环经 `ApiSnapshot` 填充（复用 `touch_member` 的 `wal_status`，不多一次查询）。lag = leader 最后发布的位置减本节点位置（字节，最小 0，近似：写入重时最多少约一个 `loop_wait`，衡量已收到而非已应用）；主库为 0，未知为 `null` / 指标省略；`/replica?lag=` 对未知 fail-open

**相关文件**：

- `crates/pg-ha-core/src/ha/election.rs` — `sync_failover_allowed`
- `crates/pg-ha-core/src/ha/commands.rs` — switchover/failover 早拒
- `crates/pg-ha-core/src/sync.rs` — `SyncManager`
- `crates/pg-ha-core/src/ha/mod.rs` — `enforce_synchronous_replication`
- `docs/invariants.md` — S5（持有）

---

## P1 — 高优先级改进

### 3. Raft 日志增量持久化 — ✅ 已完成（含失败处理）

**已实现**：`data_dir` 存在时，Raft 日志走 append-only [`WalWriter`](../crates/pg-ha-dcs/src/wal.rs)（`raft_log.wal`，bincode 记录，超过 4 MiB 压缩）。`hard_state.json`、`state_machine.json`、`membership.json` 仍是原子 JSON 写。不再把整份 log `BTreeMap` 序列化成 `log_entries.json`。

**失败处理**（不变量 P4，已持有）：WAL 与 JSON 落盘失败时，存储 trait 方法返回 `StorageError`，openraft 停止该节点的 Raft，不再把未落盘的投票、commit、日志当成已持久化。降级语义与恢复方式见 [invariants.md](invariants.md) 第 6 节。

**后续可选优化**：目前仍是先改内存再写盘（WAL 压缩需要完整内存日志）。改为严格的先写盘、成功后再改内存，需要调整压缩的输入，不影响 P4 的成立。

**相关文件**：

- `crates/pg-ha-dcs/src/store.rs` — 持久化 helper 与存储 trait 方法
- `crates/pg-ha-dcs/src/wal.rs` — `COMPACTION_THRESHOLD`

---

### 4. Failsafe —— 已裁定 NO-GO，表面代码已移除（#59）✅

**裁定**：failsafe 在 pg-ha 的内嵌 RaftDcs 架构下**不适用**，已删除其误导性表面代码。

Patroni 的 failsafe 为**外部 DCS**（etcd/consul）设计：DCS 挂了但 PostgreSQL 集群健康时，primary 通过 REST 向所有成员确认拓扑而不是降级。pg-ha 用**与进程同处一地的内嵌 Raft DCS**，所以：

- `RaftDcs::get_cluster` 是本地读，永不返回 `Err` → failsafe 入口 `handle_dcs_error` 不可达；
- 「无法到达共识」已由**租约到期 fencing**（见 [invariants.md](invariants.md) L5 的时间界与「租约到期围栏」小节）更保守地处理（primary 在 `ttl - safety_margin` 内未能续约即自我 fence，不等 DCS）。

pg-ha 明确不支持外部 DCS，保留 failsafe 只会误导，故移除。

**已删除**：`crates/pg-ha-core/src/failsafe.rs`（整文件及模块声明）、HA 中的 `Failsafe` 字段与接线、`Cluster.failsafe` 字段、`raft_dcs.rs` 的 `failsafe: None // TODO` 与 `failsafe_path()`、`pg_ha_failsafe_active` 指标与 `AppState.failsafe_active`。`handle_dcs_error` 简化为「leader 读 DCS 出错即降级防脑裂」（仅为满足 `DcsAdapter::get_cluster` 的可错 trait 契约而保留，RaftDcs 下不可达）。

**向后兼容**：`GlobalConfig.failsafe_mode` 字段仍可解析（旧配置不报错），但为 **no-op**（不再参与任何行为，不进 `detect_changes`）。

详见 [invariants.md](invariants.md) P3 裁定记录。

---

### 5. Proxy 连接池

**现状**：`crates/pg-ha-proxy` 在健康检查（HEAD `/primary`、HEAD `/replica`，fall/rise，标记 down 或后端离开成员列表时断开已有会话，默认每后端 300 连接）之后，仍是 accept → connect → 双向拷贝。没有 PgBouncer 式的事务级连接复用。  
**目标**：支持连接复用，降低后端连接数。若前面已经有 PgBouncer，可降为 P2。

**相关文件**：

- `crates/pg-ha-proxy/src/proxy.rs`
- `crates/pg-ha-proxy/src/lib.rs`

---

## P2 — 中期改进

### 6. CI 中的测试

**现状**：`.github/workflows/ci.yml` 在向 `main` 的 push 和 PR 上跑文档一致性检查（`scripts/check-docs-parity.sh`）、`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets -- -D warnings` 和 `cargo test --workspace`。`.github/workflows/release.yml` 只在 `v*` tag 上做发布构建。`make e2e` 跑 `tests/e2e/`，不进 CI（慢、容易抖，留作发布前手工门）。  
**还没做**：

- CI 里启动 compose 跑 e2e
- 多节点 Raft TLS 的集成测试（`raft_tls.rs` 的单测在 `cargo test` 里覆盖握手和成员 SAN 校验，但没有多进程的测试）

---

### 7. TLS 证书自动轮换

**现状**：证书手动生成后写入 `raft.tls` 路径，进程启动时加载一次，无热重载。  
**目标**：watch 文件变更并重载 TLS，或由外部（cert-manager / Vault）轮换后重启进程的操作说明。

---

### 8. REST API 增强

- 请求限流
- 管理操作审计日志（谁、何时、哪个端点）
- CORS（若要做 dashboard）
- `pg-ha-ctl` Basic Auth 与 REST TLS 客户端已完成（#63）：`--username` / `--password`（或 `PG_HA_USERNAME` / `PG_HA_PASSWORD`）发给管理接口；`--cacert` / `--cert` / `--key` 用于 HTTPS 和 mTLS。只给一半凭证或只给证书/私钥时退出码 2。

---

### 9. 备份/恢复集成

**现状**：无内建备份。  
**目标**：集成 pgBackRest 或 WAL-G，或在 switchover/failover 提供 callback hook。

---

## P3 — 长期规划

### 10. Standby cluster / 多区域

**已有**：`StandbyClusterConfig`（`host`、`port`、`primary_slot_name`、`restore_command`、`create_replica_methods`）放在动态配置 `standby_cluster` 下。HA 循环在持锁节点上调用远端跟随；`Ha::cascade_promote` 能从 DCS 去掉该配置并 promote。  
**未做**：没有 REST 或 `pg-ha-ctl` 触发 `cascade_promote`（运维指南已经写了这个配置和这个限制）。跨区域网络、槽位和归档的运行手册仍缺。

### 11. Web Dashboard

提供集群可视化管理界面。

### 12. 性能基准测试

- failover 耗时基准
- Proxy 吞吐 / 延迟
- Raft 写入吞吐（WAL 路径）

### 13a. 在线增删节点、替换节点、修改节点地址 — 第一期已完成，第二期未做

**已有**（B1 节点身份）：节点 ID 随机生成、存在 `raft_log.wal`；首次引导由最小 ID 的节点通过 `GET /raft/identify` 交换后调用一次 `initialize`，要求所有节点在线。
**第一期已完成**（#152 到 #156 与文档）：`member add`（以 learner 加入）、`member promote`（含回滚没做完的提升）、`member remove`（learner 或投票成员，进墓碑），REST `POST /member`、`POST /member/{node_id}/promote`、`DELETE /member/{node_id}`、`DELETE /membership/change`，`pg-ha-ctl member list|add|promote|remove|cancel`，等待被加入的状态，运维指南「在线替换节点」，容器测试 `tests/e2e/test_membership.sh`。丢了数据目录的节点用「先移除旧 ID，再添加新 ID」补回（运维指南场景 5a）。
**第二期未做**：
- 同名同地址的原地替换（一条命令完成：记旧 ID 的墓碑、摘掉旧节点、加入新 ID；要处理旧节点离线时的同步投票集合和成员记录）。
- `promote` 的自动检查：PostgreSQL 层追上（`state: running`、复制滞后阈值），现在只检查 Raft 日志。
- 修改节点的 Raft 地址（成员表里的地址与 `raft.self_addr` 不同时启动会被拒绝，换地址的流程随地址变更一起做）。
- 吊销列表（CRL）：现在退役主机的证书在过期前仍能通过 Raft TLS 的准入，靠更新 `partner_addrs` 并重启弥补。

---

## 已知代码 TODO 汇总

| 位置 | 内容 | 关联任务 |
|------|------|----------|
| ~~`crates/pg-ha-dcs/src/raft_dcs.rs`（`get_cluster`）~~ | ~~`TODO: read /failsafe key`~~ → 已移除（#4，#59 NO-GO） | #4 ✅ |
| ~~`crates/pg-ha-dcs/src/raft_dcs.rs`（`set_failover_value`）~~ | ~~`ttl: None`~~ → 非空意图带集群 `ttl`（#13，#60） | #13 ✅ |
| ~~`crates/pg-ha-dcs/src/store.rs`（`build_snapshot` / `new_persistent`）~~ | ~~快照只在内存，重启不加载~~ → 落盘到 `snapshot.json`、重启读回（#14，#61） | #14 ✅ |
| ~~`crates/pg-ha-core/src/ha/helpers.rs`（组装 `conn_url`）~~ | ~~`password=` 进入 Raft 日志~~ → 已移除（#15，#57） | #15 ✅ |
| ~~`crates/pg-ha-core/src/ha/election.rs`~~ | ~~`maximum_lag_on_failover` 未参与候选过滤~~ → 已接入 `is_healthiest_node`（#71） | #2 ✅ |
| ~~REST `/node`（原 `/patroni`）`replication_lag`~~ | ~~字段始终为 0，未计算填充~~ → 已由 HA 循环填充（#69） | #2 ✅ |

---

## 上下文提示

1. **指定要做的 TODO 编号**（如「实现 TODO #1 REST API TLS」）
2. **关键入口文件**：
   - 总入口：`src/main.rs`
   - HA 循环：`crates/pg-ha-core/src/ha/mod.rs`
   - 配置定义：`crates/pg-ha-core/src/config.rs`
   - Raft DCS：`crates/pg-ha-dcs/src/raft_dcs.rs`
   - Raft 存储：`crates/pg-ha-dcs/src/store.rs`、`crates/pg-ha-dcs/src/wal.rs`
3. **构建和测试**：
   - `cargo build` / `make build` — 本机或面向 Linux 容器的发布二进制（Mac 上走 `cargo-zigbuild`、`cross` 或 `docker-compose.build.yml`）
   - `make test` — `cargo test --workspace`
   - `make up` — 编译并启动 3 节点 Docker 集群（默认 PostgreSQL 18；`PG_VERSION` 传给官方 `postgres` 镜像）
   - `make e2e` — 端到端脚本（不在 CI 里）
4. **工具链**：
   - Rust **1.99.1**（`rust-toolchain.toml`、Docker 构建镜像 `rust:1.99.1-bookworm`、CI release 使用 `dtolnay/rust-toolchain@1.99.1`）。`edition = "2024"`，代码使用已稳定的 if-let chains。不跟浮动的 `stable`
   - openraft 0.9
   - 日志用 `tracing`；错误用 `thiserror` / `anyhow`
