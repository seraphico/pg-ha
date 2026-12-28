# pg-ha 闭环不变量

[English](en/invariants.md)

> **定位**：本文件是控制面语义的**契约源**。实现与文档冲突时，先裁定本文件（或同步修订本文件），再改代码。  
> **配套**：状态机与数据流见 [pg-ha-architecture.md](pg-ha-architecture.md)；稳态如何手工验证见 [operations-guide.md](operations-guide.md)。

## 元规则

| ID | 陈述 |
|----|------|
| M0 | 设计文档是语义源；代码与文档冲突时先裁定文档再改实现。 |
| M1 | 任一行为变更必须声明影响面：DCS / PG 角色 / 复制与配置 / 健康检查 / 重启恢复 / 代理路由。任一非空列须写清旧语义 → 新语义 → 如何证明边界仍闭合。 |
| M2 | 「行为等价」改动（如 Raft 日志 WAL 化）不得改变本文件对外可观察语义；有意改变必须先修订本文件。 |
| M3 | 验收不以「单测绿」为充分条件；必须以对应故事的多平面交叉检查为准（PG + DCS + HTTP 健康检查，必要时含 Proxy）。 |

每条不变量建议附带：

- **稳态检查**：如何在运行中验证  
- **相关文档**：架构 / 运维章节  
- **状态**：`持有`（实现应对齐） / `目标`（文档已承诺、实现未闭合） / `待裁定`（实现与文档意图不一致，需先定语义）

---

## 1. Leader Lock ↔ PostgreSQL 角色

| ID | 陈述 | 状态 |
|----|------|------|
| L1 | 集群在任意稳态至多一个**未过期**的 `/leader`（leader lock）。 | 持有 |
| L2 | 持有 leader lock 的节点上，PostgreSQL **不在** recovery（可写 Primary）。 | 持有 |
| L3 | 未持有 lock、且对外以副本身份服务的节点，PostgreSQL **处于** recovery；或处于文档定义的过渡态（rewind / rejoin / bootstrap），过渡态不得对外宣称 Primary。 | 持有 |
| L4 | DCS `members/{name}.role`（及 HA 内存视图）与该节点真实 PG 角色一致；允许至多约一个 HA cycle 的传播延迟，延迟上限应可观测。 | 持有 |
| L5 | 节点失去 leader lock 后，不得继续以可写 Primary 对外服务（须停库、拒绝写、或进入 rejoin 路径之一；具体策略以实现为准，但结果必须满足本条）。**时间界**：锁持有者最晚在「最后一次成功的抢锁 / 续锁**开始前**的时刻 + 写入锁的 TTL − `watchdog.safety_margin`」变为不可写，不论 DCS 调用是否返回（见 1a「leader 租约」）。前提：节点间墙钟偏差小于 `safety_margin`（再减去约 0.1 秒的围栏耗时）。pause 下豁免（W1）。优雅关停的收尾（CHECKPOINT + 停库）同样受这个时间界约束（1a「leader 租约」）。因锁或租约丢失而围栏、却没能确认停库的节点，在确认之前不续锁；停库请求没有得到 postmaster 应答的持锁者（switchover、优雅关停、restart 的停库）同样不续锁（1a「leader 租约」）。 | 持有 |

**稳态检查（示例）**

- DCS / `GET /cluster`：leader 唯一  
- 持锁节点：`SELECT pg_is_in_recovery()` → `f`  
- 非持锁副本：`pg_is_in_recovery()` → `t`

**相关**：架构图「HA 决策循环」「选举流程」；运维「集群状态检查」。

### 1a. 身份判定（L2–L5 的依据）

「本节点 PG 是不是主」只由观测决定，不由内存里记录的 role 决定（role 只记录 pg-ha 之前做过什么）。实现：`crates/pg-ha-core/src/ha/identity.rs`。

**观测**：每个 HA cycle 在确认 PG 运行后执行一次 `pg_is_in_recovery()`（超时 5 秒）。pg-ha 自己执行 start / stop / promote 后，观测作废，需重新观测。查询失败、超时或进程未运行都记为「未观测」。

**身份** = 观测 × `standby.signal` 是否存在：

| 身份 | 观测 | `standby.signal` |
|------|------|------------------|
| Primary | 不在 recovery | 不看 |
| ManagedStandby（pg-ha 配置的备库） | 在 recovery | 有 |
| UnmanagedRecovery（非 pg-ha 造成的恢复） | 在 recovery | 无 |
| Unknown | 未观测 | — |

`standby.signal` 只说明 PG 下次怎样启动，不说明它现在是什么，所以观测为「不在 recovery」时一律是 Primary。pg-ha 在以下场合写 `standby.signal`：clone、rejoin、switchover 降级、所有降级路径（停库之前），以及每一次不持锁时的启动（见下文「启动规则」）；正常选举路径上 PG promote 后自行删除它。因此「持锁且在 recovery 却没有 `standby.signal`」不会由 pg-ha 自身产生，只来自 `recovery.signal`（归档 / PITR）或运行中被删掉的 `standby.signal`。

**规则**：pg-ha 只 promote 它自己配置为备库的节点。非 pg-ha 造成的恢复交给运维：不 promote、不 rewind、不参选；若持锁则**先停库再释放锁**（L5：避免 `recovery.signal` 结束后本机可写而他节点已抢锁）。

| 身份 | 持锁 | 他人持锁 | 无主（选举） |
|------|------|----------|--------------|
| Primary | 保持主 | rejoin（S4）；leader 还没有以主库运行时先停库 | 参选（须在最新 timeline 上，D6；不能参选时先停库）；非最健康则按陈旧主停库，下次以备库启动 |
| ManagedStandby | promote，重新观测确认后才记为主 | 跟随；有 rewind 检查标记时先对 leader 跑 pg_rewind | 参选；须在最新 timeline 上（D6，带不带标记都一样） |
| UnmanagedRecovery | 先停库再释放锁，交运维（有 `recovery.signal` 时不写 `standby.signal`；停不掉则保留锁并 `stop_pending` 每轮围栏，但 postmaster 对停库请求无应答时不续锁、让锁过期（1a「停库有界、围栏未确认」）；pause 下保留锁，但不宣称主） | 交运维 | 不参选 |
| Unknown | 本轮不动作，不宣称主 | 有 `standby.signal`：等待；无：停库围栏（L5）。降级停库失败后，直到确认已停，一律按围栏处理（即使有 `standby.signal`） | 本轮不参选；降级停库失败后先停库 |

降级停库失败后，直到确认 PG 已停，以主库运行的节点在选举入口也先停库，不参选（见下文「降级」）。

**对外发布**：成员 `state` 在 DCS 与 REST 中一致。`running` 表示进程在运行且身份为 Primary 或 ManagedStandby；UnmanagedRecovery 与 Unknown 发布为 `unknown`，其他节点因此不把它当作候选、同步备或 switchover 目标。`role` 只在观测确认后才记为 `primary`；观测到在 recovery 时，记录的 `primary` 降为 `replica`；还没有角色（`Uninitialized`）而身份是 ManagedStandby 的节点记为 `replica`（`identity::reconcile_role`）。无 leader 时，选举里被拒票的候选，以及不是最健康而只是等待的备库，每轮仍然刷新成员记录（`touch_member`，`election.rs` 的 `process_unhealthy_cluster`）；否则记录会过期，其他节点就不再把它算作投票节点。

#### 启动规则

**pg-ha 只在持有 leader lock 时以主库方式启动 PostgreSQL；其他情况一律以备库启动。**

- HA 循环只在一处启动 PG：`handle_postgres_not_running`。本节点在视图里仍持锁时先 `delete_leader`。删除返回错误就不启动（日志 `Not starting PostgreSQL: the leader lock may still be ours (<错误>). Releasing it again next cycle`），下一轮重试：锁可能还是自己的，先以备库起来再看到自己的锁会被 promote，撤销 switchover。CAS 表明锁已不是自己的，或删除成功之后，才写 `standby.signal` 并 fsync 文件和目录；leader 已知、不是自己、且它的成员 `conn_url` 带 `host=` 时，同时把 `primary_conninfo` 指向它；leader 未知时保留 `postgresql.auto.conf` 里已有的 `primary_conninfo`。日志 `Starting PostgreSQL as a standby (not holding the leader lock)`。
- 写不成就不启动，返回错误，下一轮重试：停着的 PG 不丢数据，以可写主起来的 PG 违反 L5。日志 `Not starting PostgreSQL: could not write the standby configuration (<错误>). pg-ha starts PostgreSQL as a primary only while holding the leader lock; retrying next cycle`。
- 启动前读 `pg_controldata` 的 `Database cluster state`，判断上次是否以主库运行，决定是否写 rewind 检查标记（见下文）。写标记失败同样不启动。

  | `Database cluster state` | rewind 检查标记 |
  |--------------------------|----------------|
  | `in production`、`shut down`、`shutting down`、`in crash recovery`、`starting up` | 写（`Created rewind-check marker: pg_controldata reports '<state>' (last ran as a primary)`） |
  | 无法识别的值、`pg_controldata` 读取失败 | 写（读取失败时 WARN `Could not read the cluster state from pg_controldata (...); creating the rewind-check marker to be safe`） |
  | `shut down in recovery`、`in archive recovery` | 不写；之后做备库分叉检查（见「rewind 检查标记」），分叉时才写 |

  `shutting down` 是主库关机中途崩溃；`in crash recovery` 只出现在不带 `standby.signal` 的启动。不确定的状态按保守方向处理：多写一次标记只多一次 pg_rewind 检查（没有分叉时它立即报告 `no rewind required`）。clone 后第一次启动失败的节点，`pg_controldata` 显示的是从源端复制来的 `in production`，下次启动也会带上标记，代价同样只是一次检查。
- 其他启动入口：clone 后启动、pg_rewind 之后启动、重配上游后的重启都先写备库配置，写失败不启动。`POST /restart` 在持锁时原地按原角色重启，遵循 1a「停库有界、围栏未确认」中的时限，不发生故障转移；不持锁时先做与上面相同的准备（含 `pg_controldata` 标记），写失败则拒绝，PG 不动；处于 rewind 失败保持状态时拒绝。唯一例外是 bootstrap 中 initdb 的节点：它赢得了 `/initialize` 的原子竞争，是集群里唯一有数据的节点，initdb 出来的库没有可跟随的上游，启动后紧接着抢锁。
- 优雅关停开始后 pg-ha 不再启动 PostgreSQL（`Postgresql::block_starts`，所有启动入口都经过 `Postgresql::start`）。HA 循环发现 PG 已停只结束本轮（`PostgreSQL stopped; graceful shutdown finishing`），不释放锁、不启动；锁由关停流程在确认停库后释放。
- 代价：主库崩溃或短暂 DCS 中断后，节点以备库重启，只能经选举 + promote 再成为主库（timeline +1）；整个集群冷启动也要经过选举。
- 节点停着且有 `recovery.signal` 时，pg-ha 启动它会同时写 `standby.signal`，备库模式优先，归档 / PITR 的恢复目标不会按预期执行。做归档恢复或 PITR 前先停 pg-ha。

#### 降级：先写 `standby.signal`，再停库

- `demote()`（续锁失败）、`handle_dcs_error` 的两个降级分支、Fence、switchover 在**停库之前**写 `standby.signal`，fsync 文件和目录；前两者以主库运行，同时写 rewind 检查标记。写失败仍然停库（L5 优先），记 ERROR、返回错误；之后启动规则拒绝在没有 `standby.signal` 时启动。
- 这条规则适用于所有停掉「可能是不持锁可写主」的 PG 的路径，不只上面几条：rejoin 前停掉以主库运行的 PG、rewind 源未就绪时停库、陈旧主停库、带标记且不能参选的主停库、rewind 失败保持中被手工启动的主、`POST /reinitialize` 停掉以主库运行的 PG、`POST /restart`（不持锁时）、优雅关停（先停掉以主库运行或观测不到的 PG：`-m fast`，失败再试一次 `-m immediate`；停库成功后才释放锁；停不掉就不退出）、降级停库失败后重新围栏（含选举入口），都先写 `standby.signal`（以主库运行过的还写标记）再停库。`POST /reinitialize` 遇到这种 PG 且停库失败时，不删除数据目录。只读备库（观测在 recovery 且有 `standby.signal`）可以直接停库。
- 停库失败时，直到确认 PG 已停（`pg_ctl stop` 成功，或某一轮观察到 PG 不再运行），观测不到的 PG 一律按围栏处理：每轮重试停库，即使已有 `standby.signal`。原因是这个 signal 写在一个可能可写的 PG 上，不能再据此认为它不可写。
- 降级停库成功后，节点立即发布一次成员状态（`state=stopped`），让其他节点尽快看到它已停。发布有时限（不超过 `loop_wait`），DCS 不可达时不会拖住 HA 循环或关停。
- **租约到期围栏**（与 `demote()` 并列的降级入口，见下一小节）：leader 租约到期时不再等任何 DCS 调用返回，丢弃本轮 HA 周期，先写 `standby.signal` 和 rewind 检查标记（原因 `leader lease expired before renewal`），再 `pg_ctl stop -m immediate`，并把本节点记为不持锁。停库失败时按上文 `stop_pending` 规则每轮继续围栏。
- **DCS 写有上限**：每次 DCS 写（`RaftDcs` 的 `propose`，包括本地 Raft 提交和转发给 Raft leader 两条路径）最多等 `retry_timeout` 秒，超时返回 `Error::Timeout`，调用方按写失败处理（续锁超时即降级）。日志 WARN `DCS write timed out after <n>s (retry_timeout); treating it as failed`。原因：openraft 0.9 没有 check-quorum，失去多数派的 Raft leader 不会退位，它的 `client_write` 要等网络恢复才返回。在这个上限内，写因为 Raft leader 未知或已消失而失败时（没有 leader、旧 leader 的端口拒绝连接、旧 leader 回 `forward` 的 503），每 250 毫秒重试一次：先本地 `client_write`，再按最新的 `current_leader` 转发。超过上限后结果是 `Error::Timeout`，降级与租约围栏同前。结果不确定的传输错误（请求可能已提交）只对重复无害的请求重试（续锁、成员 touch、sync / failover / config 的普通 set）；抢锁、initialize、`/timeline`、`/history` 和删除在结果不确定后不重试，因为已提交的写再发一次会返回 `NotChanged`。两点补充：（a）锁持有者的续锁改为以租约剩余时间为上限（至少 `retry_timeout`；没有租约或处于 pause 模式时为 `retry_timeout`），所以能撑过 Raft leader 所在节点故障后的一次 Raft 选主；租约先到期时，租约围栏（L5）照旧停掉 PostgreSQL，超时日志写作 `(the rest of the leader lease)`；（b）对重复无害的请求，转发一旦发现本节点的 Raft 指标不再把对方当作 leader 就不再等待（被冻结的 leader 保持 TCP 连接但永不应答），由重试循环发给新 leader。
- **超时后迟到提交是安全的**：放弃的写仍可能在之后提交。(1) 本节点是失去多数派的 Raft leader：多数派选出新 leader 后，这条未提交的日志在恢复时被截断，不会提交；只有分区短于多数派重选时间时，它才可能在原 term 里提交。(2) 本节点是 Raft follower：请求已交给 leader，可能在 HA 放弃后提交。续锁是 CAS（`prev_value` = 本节点名）：新主已写锁时它失败；锁已按真实时间过期但没人抢时，状态机用请求里的旧 `now` 判断，会把锁续到这次请求的时刻 + TTL。这不会产生两个锁持有者：抢锁同样是 CAS，二者在 Raft 日志里有先后，后到的一方失败；promote 只发生在持锁路径。被续上的锁只是让多数派多等一段时间；本节点此时已经降级（续锁失败或租约到期）。下一轮 PostgreSQL 仍停着且视图里锁还是自己的，先删除锁：删除失败就不启动，下一轮再试，不会在锁还可能是自己的时候以备库起来再被 promote。删除成功或 CAS 表明锁已不是自己的，才以备库启动。没有别人在本节点仍持锁时 promote 过，所以数据没有分叉。迟到提交只会让锁在 DCS 里活得更久，而租约锚在最后一次**成功**的请求上，所以不会让旧主多写。重试的续锁可能提交两次；租约锚点仍取在第一次尝试之前，且只在返回 `Ok` 时延长。

#### leader 租约（L5 的时间界）

- 锚点：每次调用 `attempt_to_acquire_leader` / `update_leader` **之前**，同时记录单调时钟（`Instant`）和墙钟（`SystemTime`）。调用返回 `Ok(true)` 后，租约截止时间 = 锚点 + `dcs.ttl()`（实际写进锁的 TTL，不是动态配置里的 `ttl`）− `watchdog.safety_margin`，单调时钟和墙钟各算一个。`Ok(false)` 或 `Err` 不延长租约。锚点取在调用之前，而 RaftDcs 构造请求时取的 `now` 只会更晚，所以 DCS 里锁的过期时刻不早于锚点 + TTL，租约是保守的。
- 判定：单调时钟或墙钟任一到达截止时间，租约即到期。墙钟判定覆盖本节点墙钟被往回调、以及单调时钟在系统挂起时不计时的情况（DCS 的过期判断用的是墙钟）。
- 检查点：`pg_ctl promote` 之前、报告 Hold（保持主）之前都检查租约，到期按失去锁处理：执行租约到期围栏，日志 ERROR `Leader lease expired before pg_ctl promote; fencing PostgreSQL (immediate stop)` 或 `Leader lease expired before reporting the leader role; fencing PostgreSQL (immediate stop)`。
- 有界周期：每轮 HA 周期与租约截止时间赛跑（`Ha::run_cycle_bounded`，`src/main.rs` 只调用它）。截止时间先到时，丢弃本轮（被丢弃的 DCS 写可能迟到提交，见上文），执行上一小节的租约到期围栏。日志 ERROR `Leader lease expired before the lock renewal completed; fencing PostgreSQL (immediate stop) without waiting for the DCS`。两轮之间 HA 循环只等定时器（受下文参数约束限制）和 REST API 状态的写锁（API 处理函数只在本地读时持有它），不做其他无上限的 await：代理后端刷新要做没有超时的 DNS 解析，所以放在单独的任务里，HA 循环每轮只把成员列表交给它（`src/main.rs` 的 `refresh_proxy_backends`，测试 `test_ha_loop_awaits_nothing_unbounded_outside_the_bounded_cycle` 检查这一点）。优雅关停停不掉 PG 时进入的保持运行循环（`keep_running_until_stopped`）同样只等定时器、有界周期和 API 状态写锁，另外每轮调用 `Ha::continue_shutdown`，它只在确认 PG 已停之后才等一次 DCS 写（删锁）。
- 时间界：旧主最后可写时刻 ≤ 锚点 + TTL − `safety_margin` + ε（ε 为定时器唤醒、写 signal 和标记并 fsync、发 SIGQUIT 的耗时，约 0.1 秒）；多数派最早在锚点 + TTL − δ 抢到锁（δ 为多数派墙钟比旧主快的量），之后还要 Raft 提交、写 `/timeline` 的 pending、promote。所以只要 δ < `safety_margin` − ε 就不会重叠，与 DCS 调用是否返回无关。
- 参数约束：`ttl ≥ loop_wait + retry_timeout + watchdog.safety_margin`，并且 `retry_timeout ≥ 1`。健康的主库要在租约内完成一轮 HA 周期加一次有界的续锁写（这次写包含等待新的 Raft leader）。静态配置（包括环境变量覆盖后的值和 `bootstrap.dcs`）不满足时拒绝启动；`PATCH` / `PUT /config` 改动 `ttl`、`loop_wait` 或 `retry_timeout` 后不满足时返回 400，配置不写入。动态配置缺省的项按接收请求的节点的静态值计算。
- 代价：PG 或 DCS 慢到一轮续锁来不及在租约内完成时（例如 docker 配置下 `pg_is_in_recovery()` 接近 5 秒的超时），健康的主库也会被围栏，集群多一次 failover。这是用可用性换 L5。
- PostgreSQL 无应答：pg-ha 对 PostgreSQL 的每一次调用（连接、启动和认证、每条语句）都有时间上限（连接 5 秒，一次调用共 5 秒；关停时的 CHECKPOINT 取 30 秒与 `shutdown.drain_timeout_secs` 中较小者），超时按该调用原有的错误处理，所以 PostgreSQL 卡死不会再卡住 HA 循环。持锁节点在某个周期里观测不到自己的 PostgreSQL（`pg_is_in_recovery()` 没有回答）时不续锁：这个周期留在原地，每秒重新观测一次，观测成功后立刻续锁。周期仍在上面的租约竞速之内，所以 PostgreSQL 一直不回答时，锁不再被续，租约在最后一次续锁后 `ttl − watchdog.safety_margin` 到期并执行同一个租约到期围栏，围栏时刻、锁到期时刻与此前调用无上限时相同，其他节点在锁到期后接管。短于租约的无应答只推迟一次续锁，不围栏。持锁但本进程还没有租约的节点（例如 pg-ha 重启后锁仍在 DCS 里）没有可等的到期时间，PostgreSQL 无应答时立即按租约到期围栏，不等待。没有这条规则时，调用有了上限后周期会正常结束并一直续锁，卡死的主库永远持有锁，不发生 failover。不持锁的节点不受影响；pause 下照常续锁（pause 下没有租约围栏，等待只会无限持锁）；停库失败但 postmaster 已应答（慢停库）或 `pg_ctl` 自己失败（信号没发出）的持锁节点（优雅关停或 switchover 的 PG 停不掉，`stop_pending`）以及关停期间的持锁节点也照常续锁：它故意保住锁，免得其他节点在这个 PG 可能仍可写时提升。postmaster 对停库请求没有应答时不在此列，见下一条。
- 停库有界、围栏未确认：`pg_ctl stop` 只发信号（`-W`），之后 pg-ha 自己查看 `postmaster.pid` 等待，pg_ctl 不再阻塞 HA 循环。postmaster 退出（pid 文件消失）即停库确认。postmaster 响应了请求（`postmaster.pid` 第 8 行为 `stopping`）之后，最多再等 60 秒（`immediate` 为 15 秒），与此前 `pg_ctl -w` 的上限一致，所以健康但很慢的停库不会变成失败。5 秒内既没退出也没响应（postmaster 被 SIGSTOP 冻结、虚拟机挂起）时，返回「停库未确认」，与此前 pg_ctl 超时是同一个错误，走同样的 `stop_pending` 和每轮重试；停止信号在放弃等待之前已发出，postmaster 恢复运行后立即生效，不需要重发。**规则**：因锁或租约丢失而围栏（租约到期围栏、续锁失败或 DCS 不可达的降级）时，停库未确认就设 `fenced_unconfirmed`。在停库确认之前，本节点不以自己的名义续锁，即使 DCS 视图里锁还写着本节点；锁自然过期。每轮仍以 `immediate` 重试停库，确认后清除标志。选举侧不变：`stop_pending` 期间不参选、不 promote、不跟随。此前这一点靠停库阻塞 60 秒、锁早已过期，碰巧成立；停库有界之后，由这条规则保证。**同一规则适用于持锁者**：任何停库（switchover 降级、优雅关停、持锁 `restart`、围栏）因 postmaster 无应答而失败，即 `pg_ctl stop -W` 已发出信号、5 秒内既没有 `stopping` 也没退出时（`Postgresql` 记录 `last_stop_unacknowledged`，每次停库开头清零），同样设 `fenced_unconfirmed`：持锁者不再续锁，`is_leader` 置假、租约清空，锁自然过期，别的节点接管；本节点每轮 `immediate` 重试停库（switchover 的 `fast` 请求因此升级为 `immediate`），确认后清除标志，看门狗不再喂（`mode: automatic / required` 下主机在狗超时后重置）。pause 下不触发（W1）。**不适用**：postmaster 已应答（`stopping` 已写）而停库慢（60 秒 / 15 秒内）时，持锁者继续持锁、续锁到停库完成，switchover 靠它保证旧主停完、WAL 送完之后才释放锁；`pg_ctl` 自己失败（退出码非 0，信号没发出，PostgreSQL 可能仍在正常服务并可写）时同样继续持锁。代价：冻结的 postmaster 下，已建立的后端连接在 postmaster 恢复运行前仍可能写入；`watchdog.mode: off` 下被接管的冻结主库在 async 下可能丢已确认写入（锁过期、新主 promote 之后），与没有挂 `stop_pending` 的冻结主库被接管是同一个取舍，见第 9 节。**持锁者的 `restart`** 在停库前、停库与启动之间、启动之后各续一次锁，每次续锁后刷新看门狗。fast 停库以租约的一半为限，并升级一次 `immediate`；启动以租约的四分之三为限。启动失败或超时时，若 PostgreSQL 在运行则先围栏，再释放锁。续锁失败绝不以主库启动 PostgreSQL。postmaster 对停库无应答时仍适用上面的规则。
- pause 下豁免：与 pause 下续锁失败保持主库一致（W1，pause 时其他节点不会自动抢锁），租约到期不围栏。
- 优雅关停（`Ha::graceful_shutdown`，`src/main.rs` 只调用它）：
  1. 收到第一个 SIGTERM / SIGINT 时标记关停：`/primary` 从此 503（H1），pg-ha 不再启动 PG（启动规则），管理命令一律拒绝（`Graceful shutdown in progress; command rejected`）。REST API 在整个关停期间继续服务。
  2. 检查租约（drain 之前）：本节点记为持锁而租约已经到期，就跳过 drain、CHECKPOINT 和释放锁，直接执行租约到期围栏，日志 ERROR `Leader lease already expired at shutdown; skipping drain, CHECKPOINT and lock release, fencing PostgreSQL (immediate stop)`。
  3. drain（`shutdown.drain_timeout_secs`）期间每个 `loop_wait` 续一次锁，最后一次续锁在 drain 结束时。续锁失败则立即围栏（日志 ERROR `Leader lock renewal failed during shutdown drain; fencing PostgreSQL (immediate stop) and not releasing the lock`），不 CHECKPOINT、不释放锁。pause 下例外（W1）：续锁失败只记 WARN `Leader lock renewal failed during shutdown drain in pause mode; not fencing (pause mode), continuing the shutdown`，drain 继续，下一次续锁重试。
  4. drain 之后，最后一次成功续锁的租约（锚点 + `dcs.ttl()` − `safety_margin`）限住 CHECKPOINT 和停库，赛跑方式与 `run_cycle_bounded` 相同；日志 INFO `Shutdown drain finished; leader lock renewed. CHECKPOINT and the PostgreSQL stop must finish within <n>s (leader lease), otherwise PostgreSQL is fenced`。停库先 `-m fast`，失败且 PG 仍在跑时再试一次 `-m immediate`（WARN `pg_ctl stop -m fast failed during shutdown (...); retrying once with -m immediate`）。截止时间先到时丢弃剩下的步骤，执行租约到期围栏（先写 `standby.signal` 和 rewind 检查标记，再 `pg_ctl stop -m immediate`），不释放锁，日志 ERROR `Leader lease expired before CHECKPOINT and the PostgreSQL stop finished during shutdown; fencing PostgreSQL (immediate stop) and keeping the leader lock`。pause 下和不持锁时不赛跑。
  5. 确认 PG 已停之后才 `delete_leader`（DCS 写有上限，最多等 `retry_timeout`），日志 `Leader lock released after PostgreSQL stopped`；删除失败或被拒绝时锁留下，按 TTL 过期（`Leader lock kept: the delete failed or was rejected; it expires after its TTL`）。
  6. PG 可能可写却停不掉（快速和立即停库都失败，或围栏的立即停库失败，即 `stop_pending`）时进程**不退出**：继续跑正常的 HA 循环（持锁时每轮续锁，并按 `stop_pending` 每轮重试停库，不 promote；但 postmaster 对停库请求没有应答时不续锁、让锁过期（1a「停库有界、围栏未确认」），仍每轮重试停库；不持锁时每轮只再 `-m immediate` 停一次库，不参选、不跟随、不 promote，WARN `Graceful shutdown: PostgreSQL is still running without the leader lock; stopping it again (immediate)`），不启动 PG，拒绝管理命令，每轮记 ERROR `Graceful shutdown could not stop PostgreSQL; pg-ha keeps running instead of exiting while PostgreSQL may be writable (...). Stop PostgreSQL manually as the PostgreSQL OS user: <bin_dir>/pg_ctl stop -D <data_dir> -m immediate; pg-ha then releases the lock and exits`。之后的 SIGTERM / SIGINT 只记 WARN `Received <sig> during graceful shutdown; pg-ha exits only after PostgreSQL has stopped` 并让下一轮立即运行（立即重试停库），不会让进程退出。PG 停掉后，持锁时释放锁再退出；围栏过、已不持锁的节点直接退出。「可能可写」包括观测在 recovery 的两种情况：本节点持锁（promote 失败、正在 promote，或信号打断了抢锁和 promote 之间的周期，pg-ha 会 promote 它），以及没有 `standby.signal` 的 recovery（如 `recovery.signal`，recovery 结束时自己 promote）；这两种停不掉时也设 `stop_pending`、不退出，后者不写 `standby.signal`（不改动运维人员的 recovery）。只有不持锁、观测在 recovery 且有 `standby.signal` 的备库停不掉时才记 ERROR `PostgreSQL (a standby with standby.signal, not the leader lock holder) could not be stopped; exiting, nothing promotes it` 后退出（`identity::shutdown_may_leave_running`）。
  - switchover 同样先停库再释放锁，停库失败时锁留下，下一轮持锁继续围栏。
- 不覆盖：HA 循环被同步调用阻塞、tokio worker 被占满、进程被 SIGSTOP 或 VM 冻结时，赛跑无法执行，只有 watchdog 能兜底（W2；默认 `mode: off`，需要配置 `automatic` 或 `required`）。进程被 SIGKILL 时（systemd `TimeoutStopSec` 到期、`docker stop -t` 到期）关停规则无法执行：systemd 用 `KillMode=mixed` 时最后的 SIGKILL 会杀掉 unit cgroup 里的所有进程，包括 pg-ha 启动的 PG，PG 崩溃而不是留着可写；PG 不在 pg-ha 的 cgroup 里时它会继续可写，没有人围栏。docker 里容器的 PID 1 是 tini，pg-ha 是它唯一的子进程；pg-ha 退出时 tini 随之退出，容器里的 PG 一起被杀。
- 降级时 leader 未知（`demote`、`handle_dcs_error`、无 candidate 的 switchover、优雅关停）就删除 `postgresql.auto.conf` 里的 `primary_conninfo`，不保留猜测。上游只由跟随路径按观测到的 leader 配置，包括 `postgresql.auto.conf` 里没有 `primary_conninfo` 的情况。
- 写备库配置时，`postgresql.auto.conf` 只替换 `primary_conninfo` 和 `recovery_target_timeline` 两项，其他行（`ALTER SYSTEM` 写入的内容，如 `synchronous_standby_names`）一律保留；文件经临时文件 + rename 写入并 fsync。成员 `conn_url` 没有 `host=` 时按 leader 未知处理，不写指向 `127.0.0.1` 的 `primary_conninfo`。节点每次离开主库角色或重写备库配置后，pg-ha 都忘掉上次应用的 `synchronous_standby_names`，下一个主任期第一次一定重新 `ALTER SYSTEM` 并写 `/sync`（C4）。

#### rewind 检查标记（`<state_dir>/pg-ha.rewind_check`）

- 含义：本节点可能有分叉点之后的 WAL，跟随前须用 pg_rewind 验证。标记只决定是否做 rewind 检查，不决定身份，也不改变健康判定。
- 谁写：降级路径（上一节）、启动规则（`pg_controldata` 显示上次以主库运行）、备库分叉检查（下一条）。谁删：pg_rewind 成功（含 `no rewind required`）之后（日志 `pg_rewind succeeded; removed the rewind-check marker`）；这个文件在 `state_dir`（不在 PGDATA），pg_basebackup 和 pg_rewind 不会把源端的标记带过来；所有删除或替换 PGDATA 的路径（clone、重建、`POST /reinitialize`、清理失败的 clone）先清掉本节点自己的状态文件（标记、保持、`pg-ha.accept_timeline_loss`、`pg-ha.generation`），再动 PGDATA。PGDATA 里没有数据库（缺少 `global/pg_control`）时，标记和保持文件不起作用。
- `pg-ha.clone_in_progress`（`state_dir`，clone 进行中）：谁写：clone 和重建在 pg_basebackup 开始之前写；每次删除 PGDATA 之前先写。谁删：clone 的代文件和备库配置都写好之后；删除 PGDATA 完成之后。它**不在**「先清掉本节点状态文件」的列表里，最后才删：删除 PGDATA 中途崩溃，标记还在。节点没有运行 PostgreSQL、不持锁、没有暂停时看到它，就删除 PGDATA 并重新 clone；PostgreSQL 在运行或节点持锁时不动。标记在但目录完整（有 `global/pg_control`）时，只有存在可克隆的成员才删除。没有标记时，缺少 `global/pg_control` 且有 `backup_label` 才按中断的 clone 处理，其余情况不动。删除 PGDATA 的所有路径都经过同一个入口，`postmaster.pid` 指向存活的 postgres 进程时拒绝。
- **备库分叉检查**：备库自己的 `pg_wal` 里最新的 history 文件所属 timeline 高于它重放所在的 timeline，该 history 文件列出了重放 timeline 及切换点 `S`，并且重放 LSN `> S`（等于 `S` 不算），这个备库就跟不上新 timeline（PostgreSQL 报 `new timeline N forked off current database system timeline M before current recovery point`），也不会再流复制。此时写 rewind 检查标记，之后按带标记的路径处理：leader 就绪后由 pg_rewind 判定是否真的分叉（`timeline_files::forked_off` / `local_fork`）。重放 timeline 取「下界」与 `pg_wal` 里最高的 WAL 段文件 timeline 中较大者。两个入口：启动备库之前（`prepare_standby_start`，只在 `pg_controldata` 状态是 `shut down in recovery` / `in archive recovery`、没有因上次以主库运行而写标记时做；重放位置取 `Minimum recovery ending location` 和 `pg_controldata` 里的 timeline）；备库运行中、没有标记时（`mark_forked_off_standby`，重放位置取 `pg_last_wal_replay_lsn()`）。读不出所需信息时跳过检查（WARN；运行中的检查最多每分钟记一次），行为同没有这条检查时。
- 带标记的 ManagedStandby 在他人持锁且 leader 就绪时走 rejoin：停本地 PG，对 leader 跑 pg_rewind，再以备库启动跟随（日志 `Rewind-check marker present and <leader> holds the leader lock — checking with pg_rewind before following`）。leader 未就绪时保持只读备库运行等待（`rewind-check marker present; waiting for <leader> to run as a primary before pg_rewind`）。
- 「leader 就绪」：DCS 视图中它持锁，且成员记录为 `state=running`、`role=primary`；**并且**用它的 `conn_url` 实时连接执行 `SELECT pg_is_in_recovery()` 得到 `f`（5 秒连接超时，10 秒总超时；连不上、超时或答 `t` 都算未就绪）。实时确认做两次：停本地 PG 之前一次，停库之后、跑 pg_rewind 之前再一次。这样源端刚停库而 DCS 里的成员记录还没更新的几秒内，以及本地停库（大库上要刷盘，可能很慢）期间源端被降级时，都不会对它跑 pg_rewind。
- 所有 pg_rewind 都只以就绪的锁持有者为源。源未就绪时不跑 pg_rewind、不算失败、不进入「rewind 失败」保持：日志 INFO `Not running pg_rewind: <leader> <原因>`；本地 PG 若是主库身份先停库（先写 `standby.signal` 和标记）；第二次确认失败时 PG 已停，保持停止，下一轮以备库启动后再等。
- 没有锁持有者时发现的陈旧主（以主库运行、不是最健康节点）只停库，不 rewind；下次以备库启动（带标记），等 leader 出现后再 rewind。如果它是唯一可当选的节点，就按带标记节点的规则参选。
- 节点在成员数据里发布 `rewind_check`（标记文件是否存在），供其他节点在选举和 switchover 中使用（见下一小节）。老版本节点不发布这个字段，按未带标记处理；滚动升级期间老节点仍可能让位给不会参选的新版本带标记节点。
- 带标记的备库在等待 rewind 检查期间（leader 未就绪、分区期间、恢复网络后 pg_rewind 之前）仍以只读备库运行，`/node` state 为 `running`，但 **`/replica` 返回 503**（H2），Proxy RO 不把它当健康副本，避免读到分叉历史。

#### 跟随门：重启 PostgreSQL 去跟随之前先确认 leader 锁

重启 PostgreSQL 会丢掉运行中的服务器知道、而控制文件里没有的信息（它最后流复制到的 timeline），而跟随一个已经不在的节点什么也得不到。所以备库为跟随锁持有者而重启 PostgreSQL（上游变了，重写 `primary_conninfo` 后重启）、以及带标记的备库在停库跑 pg_rewind 之前，都要先通过下面两条（`follow::follow_restart_refusal`）：

1. DCS 确认了这把锁（`DcsAdapter::quorum_confirmed`）：`RaftDcs` 下，本节点是 Raft follower 时要知道当前的 Raft leader；本节点是 Raft leader 时要在 3000 毫秒内收到过多数派的确认（openraft 0.9 不会让失去多数派的 leader 退位，只看 `current_leader` 不够）。否则本地读到的锁可能是已死节点还没过期的锁。
2. 上游节点的只读 `GET /wal` 有应答；上游就是锁持有者时，它还必须报告自己不在 recovery（锁持有者仍在 recovery，是即将 promote，或者是带着旧锁回来的节点）。没有安装读取器时只看第 1 条。

任一条不满足，PostgreSQL 保持运行，本轮不改配置也不重启，下一轮再试；WARN `Not restarting PostgreSQL to follow <上游>: <原因>; PostgreSQL keeps running, retrying next cycle`（带标记时为 `Rewind-check marker present; not running pg_rewind against <leader>: <原因>; retrying next cycle`），最多每 60 秒记一次。该轮仍刷新成员记录。这条门只推迟重启和 pg_rewind，不改变其他跟随逻辑；旧主的 rejoin 路径不经过这条门。

#### D6：timeline 身份、参选资格与历史代（`/timeline`）

不变式：

- **I1 编号唯一**：pg-ha 管理的每个 timeline 编号只对应一条历史。
- **I2 记录真实值**：`/timeline` 记录最新已确认 timeline 的身份（编号 + 起点 LSN，即该编号 history 文件最后一行的切换点；timeline 1 的起点为 0），以及可能正在进行的 promote（`pending`）。任何时刻，集群里存在的 timeline 要么不高于记录值，要么是 pending 那次 promote 生成的那一条。
- **I3 参选资格**：只有在最新 timeline 上的节点可以参选，带不带 rewind 检查标记都一样。

由 I2、I3 推出 I1：PostgreSQL 给新 timeline 取的编号是 `findNewestTimeLine(recoveryTargetTLI) + 1`，从恢复目标开始逐个探测 `pg_wal/<TLI>.history`（配置了 `restore_command` 时也探测归档）。在最新 timeline L 上的节点，本地最新 history 就是 L，所以新编号是 L + 1；没有 pending 时，没有任何节点有 L + 1。编号重复的后果：pg_rewind 按「编号 + 起点」比较两条历史，两条不同的历史编号和起点都相同时，pg_rewind 会当成同一条历史（2026-10-27 docker 实测：两个 TL5 都从 0/402B5F0 开始）；开了归档时同名文件冲突。

- key：`/<namespace>/<scope>/timeline`，**无 TTL**，JSON，例如 `{"timeline":5,"begin":67286512,"primary":"node1","generation":0,"pending":{...}}`。所有写入都按读到的版本做 CAS（key 不存在时只允许创建），不合并、不降低。
- `primary`：确认记录里这条 timeline 的节点。S6（8）把它当作写入者证明来读；为空（旧版本写入）时什么也不证明。
- 旧格式（一个十进制数字，例如 `"17"`）只当作上界，从不当作身份；key 不存在或无法解析时同样处理（见下文判定第 3 条）。
- 成员记录的 `timeline` 是该成员发布的 `wal_position` 所在的 timeline（R2，同一个 WAL 点）。主库取 `pg_walfile_name(pg_current_wal_lsn())`，是精确值。副本在 WAL receiver 正在流复制、且其 `flushed_lsn` 不低于 replay 位置时取 `pg_stat_wal_receiver.received_tli`（与 `flushed_lsn` 从同一行读出），是精确值；否则取下界，即以下几项中已知不高于发布位置的最大值：`pg_control_checkpoint()` 的 timeline、当前 receiver 的那一对值、本次 PostgreSQL 运行中 receiver 最后报告的那一对值（`pg_postmaster_start_time()` 变了就作废，因为 pg_rewind / pg_basebackup 都要停库），以及 `pg_control_recovery()` 的 `min_recovery_end_timeline`（只在 replay 位置已达到它的 `min_recovery_end_lsn` 之后才采用，此前它不说明本节点自己 WAL 的 timeline；promote 后第一次 checkpoint 完成之前，新 timeline 记在这里，所以在这个窗口里被杀、再以备库重启的节点仍能得到它）。下界只可能偏低、不会偏高。
- 成员发布（`lineage`，旧版本节点没有）：`timeline_begin`（发布的 `timeline` 的起点，取自本地 history 文件）；`history`（`pg_wal` 里编号最大的 history：编号、起点，以及本地是否有以该编号命名的 WAL 段 `wal`）；`postmaster_start`（`postmaster.pid` 第 1、3 行：PID 和启动时间；PostgreSQL 停着时为空）；`generation`（`<state_dir>/pg-ha.generation`，文件不存在为 0；文件记录的系统标识符与 PGDATA 不符时按 0 处理并记 WARN）。任何一项读不出来时整个 `lineage` 不发布（WARN `Not publishing timeline evidence: ...`），不猜。

**最新 timeline L 的判定**（`ha::lineage::resolve_latest`，纯函数，所有节点用同样的输入得出同样的结论）：

1. 记录里没有 pending：L 就是记录。
2. 有 pending（发起者 R、基准 T、代 g）：
   - 有代为 g 的成员发布的 `history` 编号高于 T：R 已经生成了新 timeline（PostgreSQL 先写 history 文件再切换，history 文件存在就算），L 取这个身份。多个成员给出不同身份时判为冲突，所有节点不参选（ERROR）。
   - R 发布的 `history` 不高于 T，并且 R 的 PostgreSQL 停着（`stopped`/`crashed`），或 `postmaster_start` 与 pending 里记录的不同：那次 promote 不可能再完成（postmaster 启动时删除残留的 promote 信号文件；后端崩溃重启不改 `postmaster.pid`），pending 作废，L 为记录值。
   - 否则未决：**只有 R 可以参选**（它可能持有最新数据；再次当选后重新 promote）。
3. 没有当前格式的记录（旧格式、不存在、无法解析）：只有在每个 Raft 成员（投票成员加 learner，`Cluster.dcs_nodes`）都发布了 `history`（成员记录数不少于 `dcs_nodes`，且每个成员都发布了）、各成员代相同时，L 取所有成员 history 中编号最大者，起点由持有它的成员给出，必须一致。否则未决（不完整、代不一致或冲突），所有节点不参选。
4. 有持锁主库时，它在 Hold 中把记录写成自己的身份（它就是当前写入方）；旧格式由此迁移。

**参选资格**（`ha::lineage::eligibility`，节点判自己时用自己发布的记录，A9）：L 已知时，成员必须与 L 同代，且满足以下任一条，起点与 L 一致：

- 发布的 `timeline` 等于 L。下界等于 L 也算：真实值不低于 L，而 I2 保证不存在高于 L 的 timeline。
- `history` 等于 L 且 `wal` 为真。这条覆盖「promote 后、第一次 checkpoint 前就被围栏的主库」。

编号相同、起点不同，或本地 history 高于 L：ERROR，不参选。没发布 `lineage`：不参选。L 未决时只有 pending 发起者可以参选。不能参选时打 INFO `Not taking part in the election: <原因>`（冲突类为 ERROR，同一条只打一次）；以主库运行的不能参选节点先停库（L5，先写 `standby.signal` 和标记）。

- 有资格的节点都在 L 上，「谁最健康」只比 LSN，然后比 `failover_priority`、名字（2026-10-26 加入的「先比 timeline」不再需要）。rewind 检查标记不再影响参选：在 L 上的节点不可能分叉，L 只被它自己的主库写过。标记仍用于「先 rewind 再跟随」和 switchover/failover 的 candidate 检查。
- 指定的 candidate 不能参选时，其他节点按没有 candidate 继续（A25），仍排除 `/failover.leader`（S1）。

**promote**（持锁节点 R）：

1. 自检：本地最新 history 必须就是 L（或 L 来自 R 自己未决的 pending）；否则拒绝 promote（ERROR `Not promoting: this node's newest history is ..., not the latest ...; promoting would reuse a timeline number`）。
2. CAS 写入 pending（R、基准、代，`postmaster_start` 取自当前 `postmaster.pid`）。写失败或版本已变就不 promote。同一任期内重试复用这条 pending，不重写。
3. `pg_ctl promote`。观测到不在 recovery 后，从 `pg_walfile_name(pg_current_wal_lsn())` 和新的 history 文件读出身份，重新读取 key、确认 pending 仍是自己的，再 CAS 写入确认记录（清除 pending）。失败时 pending 保留（继续挡住其他节点），由 Hold 重试。
4. Hold（持锁且为主）每轮：记录与自身身份一致则不动；记录缺失、旧格式、低于自身，或是自己的 pending，则写入；记录高于自身、同编号不同起点、另一节点的 pending 未决，或代不一致时不写，打 ERROR。standby cluster 的 standby leader 不 promote，Hold 时以本地带 WAL 的最新 history 为身份写入。

**历史代（generation）与运维强制参选**：

- 以下情况集群不会自动选主：L 上的节点全部永久丢失；pending 发起者永久丢失；判定为冲突。这是 I3 的代价，因为自动选主会丢掉更新的历史并重复编号。
- 运维确认接受丢失后，在选定节点的 `state_dir`（默认 `/var/lib/pg-ha/state`）放 `pg-ha.accept_timeline_loss`。只在没有其他节点可以参选时生效，否则 WARN 并忽略。该节点参选并 promote，pending 的代为记录代 + 1；promote 确认后先持久化本地 `pg-ha.generation`，再写入新代的记录，然后删除该文件。
- 强制参选**必然重复编号**：落后节点本地的 history 低于已经存在的编号；往 `pg_wal` 放更新的 history 文件会改变恢复目标、生成非法的 history，不可行。所以只能靠代来区分。代低于集群代的数据不参选、不启动、不跟随、不 rewind，`POST /restart` 被拒绝，PostgreSQL 被停掉（ERROR 给出 `POST /reinitialize`）。重新克隆后，clone 和重建结束后，pg-ha 把克隆源发布的代（在 pg_basebackup 开始之前读到的值）写进本节点的 `<state_dir>/pg-ha.generation`；代文件和数据库绑定（记录 `system_identifier`），不随 PGDATA 复制。pg_rewind 不改变这个文件。强制参选的 pending 未决期间，旧代节点同样保持停库，直到它被确认或作废。

#### pg_rewind 失败

- pg_rewind 必须执行，并且自动执行。
- pg_rewind 失败，或 pg_rewind 成功但随后 PG 启动失败时，默认（`postgresql.remove_data_directory_on_rewind_failure: false`）：PG 保持停止；数据目录不删除也不重建；写 `<state_dir>/pg-ha.rewind_failed`；不参选；不自动重试。rewind 检查标记：pg_rewind 失败时保留；pg_rewind 成功后 PG 启动失败时，标记已在 rewind 成功后删除，只留 `pg-ha.rewind_failed`。进入保持时 pg-ha 先确认 PG 已停，再记一条 ERROR，之后每 60 秒最多重复一次：

  ```text
  <pg_rewind | Starting PostgreSQL after pg_rewind> failed; PostgreSQL is stopped and its data directory is kept (pg-ha did not delete or rebuild it). Cause: <原因>. Data directory: <dir> (<大小>). pg-ha will not start, rewind or rebuild this node on its own. Operator action required: call POST /reinitialize on this node to delete the local data and copy it again from the primary with pg_basebackup (a full copy, about <大小>); or set postgresql.remove_data_directory_on_rewind_failure: true and restart pg-ha to let it rebuild automatically. If the cause was temporary, delete <dir>/pg-ha.rewind_failed to let pg-ha retry pg_rewind once (no pg-ha restart needed).
  ```

  `<原因>` 取自 pg_rewind（或 `pg_ctl start`）的错误输出，只保留 `error:` / `fatal:` 行（没有时保留全部），多行用 ` | ` 连接；`<大小>` 是数据目录下文件大小之和，限时 2 秒统计，超时为 `size unknown`，有读不了的子目录时为 `at least <大小>`。

  日志写「data directory is kept」而不是「unchanged」：pg_rewind 在复制阶段失败时可能已经改动了目录，pg-ha 只能保证自己没有删除或重建它。这也是保持期间不自动启动的原因。
- 备库不做本地崩溃恢复。需要为 rewind 修复节点、而 `pg_controldata` 为 `in archive recovery`（停在恢复中的备库，例如连续 3 次启动失败）时，pg-ha 不运行 `postgres --single`，也不运行 pg_rewind，走和 pg_rewind 失败相同的路径（保持；`remove_data_directory_on_rewind_failure` 为 `true` 时重建；保持文本以 `Clean shutdown before pg_rewind failed` 开头）。原因：PostgreSQL 只有通过 promote 才会结束备库的恢复，只有主库才能加 checkpoint 记录。备库的 WAL 是主库 WAL 的前缀；在同一条 timeline 上本地写 end-of-recovery checkpoint 会让备库带上主库没有的 WAL，回放和 pg_rewind（timeline 相同）都修不了。前任主库（`in production`、`in crash recovery`、`shutting down`）仍做单用户崩溃恢复，因为它的 checkpoint 在自己的 timeline 上，pg_rewind 靠 timeline 差异找分叉点。
- 处理：`POST /reinitialize`；或打开该选项后重启 pg-ha；原因是暂时性的、且 pg_rewind 在改动目录之前就失败（例如连接错误）时，删除 `<state_dir>/pg-ha.rewind_failed`：不需要重启 pg-ha（日志 `Rewind hold file <dir>/pg-ha.rewind_failed was removed; pg-ha will retry pg_rewind`），下一轮以备库启动该节点。pg_rewind 失败的情况（标记还在）：看到 leader 就绪后再跑一次 pg_rewind，再失败就重新进入保持。pg_rewind 成功后启动失败的情况（标记已删）：先以备库重试启动，连续 3 次启动失败后才对 leader 再跑一次 pg_rewind。
- 因低于主库而被 PostgreSQL 拒绝启动的备库（`max_connections`、`max_prepared_transactions`、`max_locks_per_transaction`、`max_wal_senders`、`max_worker_processes`；日志 `recovery aborted because of insufficient parameter settings`）不是普通的启动失败。`Postgresql::start` 用「配置值和 PostgreSQL 要求值中较高者」启动备库（要求值来自 `pg_controldata`，重放 `PARAMETER_CHANGE` 记录时来自日志里的拒绝信息），不保存任何东西。没有任何一次启动成功时，`handle_postgres_not_running` 不计数、不 rejoin、不运行 `pg_rewind`，也不重建数据目录（`remove_data_directory_on_rewind_failure: true` 时同样不会）：它报告 `insufficient_parameters`，下个周期再试。
- 保持期间 PG 被人手工启动也会被 pg-ha 停掉。保持状态记在 `<state_dir>/pg-ha.rewind_failed` 里，跨 pg-ha 重启有效；这个文件写失败时保持只在内存里，持续到 pg-ha 重启（ERROR `Could not write <dir>/pg-ha.rewind_failed (...); the hold lasts until pg-ha restarts`）。
- 打开选项时恢复旧行为：删除数据目录后 pg_basebackup（WARN `pg_rewind failed: <错误> — remove_data_directory_on_rewind_failure is enabled, rebuilding with pg_basebackup`）。
- 不算失败的情况：源未就绪（上一小节）；pg_rewind 成功后 `pg_ctl start -w` 等待超时、但 postmaster 仍在运行（备库回放到一致点之前不接受连接，大库上常见），只 WARN `PostgreSQL is still starting after pg_rewind (...); not treating this as a failure`，下一轮按观测继续。「PG 启动失败」只指 postmaster 没有起来。

---

## 2. 健康检查 ↔ 身份

健康检查是对外叙事；必须与 L\* 同一故事结局。

| ID | 陈述 | 状态 |
|----|------|------|
| H1 | `GET /primary` 返回 200 ⟺ 本节点持有 leader lock，且 PG 为健康 Primary，且不在优雅关停中。 | 持有 |
| H2 | `GET /replica` 返回 200 ⟺ 本节点为健康 Replica（可选 `lag` 阈值满足时；lag 未知时按通过处理，fail-open），且**无** `pg-ha.rewind_check` 标记，且本节点没有 `noloadbalance` 标签，且本节点没有看到「无 leader 且选举卡住」（见下文）。 | 持有 |
| H3 | 同一时刻，集群中至多一个节点对 `/primary` 返回 200。 | 持有 |
| H4 | TCP Proxy：RW 端口健康探测依赖 `/primary`；RO 依赖 `/replica`（及文档规定的 fallback）。 | 持有 |
| H5 | 当 `synchronous_mode` 为 `"async"`，或 DCS `/sync` 为空（等价未启用同步名单）时：所有健康 Replica 对 `/async` 为 200、对 `/sync` 为 503；Primary 对二者均为 503。 | 持有 |
| H6 | 当 `synchronous_mode` 为 `"sync"` 或 `"quorum"` 且 `/sync` 已发布时：`/sync` 返回 200 的节点集合 = `/sync.sync_standby` 解析结果与健康 Replica 的交集；其余健康 Replica 对 `/async` 为 200。 | 持有 |
| H7 | Switchover / Failover 完成后，在约定时限内（建议：≤ `2 * loop_wait` + promote/重配耗时）重新满足 H1–H4；若启用同步复制，同时满足 H6。 | 持有 |

**H1 / H2 的逐条判定**（`crates/pg-ha-api/src/state.rs`，数据最多滞后一个 HA cycle）：

- `/primary` 200 ⟺ 持有 leader lock ∧ `state = running` ∧ `role = primary` ∧ 观测不在 recovery ∧ 不在优雅关停中。观测缺失时为 503。
- 优雅关停：收到 SIGTERM / SIGINT 起 `/primary` 一律 503（`shutting_down`），其他节点的 Proxy 不再把新写路由到本节点（与旧版关停时 REST 已停的路由效果相同）；REST API 在整个关停期间继续服务，`/node`、`/cluster` 照实报告角色和锁。`/liveness` 在 drain 期间（没有 HA 周期）会变 503。
- `/replica` 200 ⟺ `state = running` ∧ `role = replica` ∧ 观测在 recovery ∧ 无 rewind 检查标记（再叠加 `lag` 阈值：只有 lag **已知**且大于阈值才返回 503；lag 未知时仍返回 200，响应里 `"replication_lag_bytes": null`。原因：failover 期间没有 leader，所有副本的 lag 都未知，fail-closed 会在这时把所有副本同时摘出读池）。观测为不在 recovery 的节点，不论记录的 role 是什么，都不作为副本对外服务。带 `pg-ha.rewind_check` 的节点返回 503，避免 RO 客户端读到分叉历史上的数据。带 `noloadbalance` 标签的节点返回 503（`reason: "noloadbalance"`）。
- **无 leader 且选举卡住**：节点看到集群处于这个状态时 `/replica` 返回 503，响应带 `reason: "leaderless_stuck"`；`GET /cluster` 的 `election.leaderless_stuck` 为 true，并给出 `hint: pg-ha-ctl recover`。此时只读路径没有可跟随的 leader，需要运维处理。状态由 HA 循环观测（`ha/stuck.rs`），下面任一成立即为卡住：(1) 本节点作为候选连续两次被拒票，且拒绝原因是等待解决不了的（`InsufficientVotes`、`HigherTimeline`、`BehindPeer`；`PrimaryAlive`、自己的 WAL 读不出、超过 `maximum_lag_on_failover` 不算）；不是候选或这次投票通过，计数清零；(2) 连续没有 leader 满一个锁 `ttl`；(3) DCS 读取连续失败满一个 `ttl`（一次失败不算，下一次成功读取就清除）。有 leader 出现时 (1)(2) 清除。普通 failover 里锁缺失的几秒内 `/replica` 仍为 200。
- `/health` 只反映 PG 进程是否运行，与 HA 身份无关。
- `replication_lag_bytes`（`/node` 与健康检查响应体）= leader 成员记录里最后发布的 `wal_position` 减本节点自己的 `wal_position`（字节，最小为 0；`ha::lag::replication_lag_bytes`，纯函数）。本节点的位置就是 `touch_member` 发布到 DCS 的同一个值（主库 `pg_current_wal_lsn`，副本 `max(receive, replay)`，R2；重放卡住的副本不发布位置，lag 为未知），复用同一次 `wal_status`，不多一次 PostgreSQL 查询。注意：(1) leader 的位置每个 `loop_wait` 才刷新一次，写入很重时 lag 会偏小，最多约少一个 `loop_wait` 的 WAL；(2) 它衡量副本**已收到**的 WAL（receive 与 replay 取大），不是已应用的，所以用于读新鲜度判断时可能偏乐观；(3) 主库报告 0；副本没有 leader 记录、或任一侧位置缺失（含 PostgreSQL 未运行）时为**未知**：JSON 为 `null`，`/metrics` 省略 `pg_ha_replication_lag_bytes` 这一行（HELP/TYPE 保留），不会当成 0。降级 / 围栏路径（`publish_not_primary`）发布的快照把 `replication_lag` 置为未知（刚降级的主库相对新 leader 的 lag 不是 0），`timeline` / `wal_position` 保持最后一次采样。
- 降级 / 围栏不等本轮 cycle 结束：`stop_after_demotion_write` 在停库前、停库后（停库后的 `touch_member` 之前）各发布一次 API 状态（不持锁、role 非 primary、观测缺失），所以 `/primary` 不晚于 PG 不可写变成 503。停库后的 DCS 写在少数派上可能等满 `retry_timeout`，不影响这一点（`Ha::set_state_publisher`，测试 `test_demotion_publishes_non_primary_before_stop_and_touch_member`）。

**稳态检查**：运维指南中 Primary / Replica / sync / async 的 curl 示例；三节点交叉探测 H3；`GET /node` 的 `pg_in_recovery` 字段即本节点最近一次观测。

**相关**：架构「认证与安全 / 开放端点」；运维「同步 / 异步备库检查」；架构「同步复制数据流」「TCP Proxy 健康检查」。

---

## 3. 切换故事（Switchover / Failover）

| ID | 陈述 | 状态 |
|----|------|------|
| S1 | **Switchover**：在候选可接位的前提下，旧主降级并释放 lock → 新主获取 lock 并 promote → 副本 upstream 指向新主；完成后 L\* 与 H\* 成立。不指定 candidate 时，新主是除 `/failover.leader` 以外最健康的合格节点；该 leader 不参选，其他节点也不把它算进「谁最健康」。 | 持有 |
| S2 | **Failover**：在 lock 过期或主库确认不可用后，仅合格候选参与选举；胜出者 promote 并写入 lock；完成后 L\* 与 H\* 成立。 | 持有 |
| S3 | 切换完成后，`GET /cluster`、成员 role/state 与真实拓扑一致；`GET /history`（DCS `/history`）**尽力而为**地记下这次 failover / switchover：新主在抢到锁时只在内存里记一条待写条目（事件类型、旧主、原因），之后第一个 Hold 周期把它 CAS 追加进 `/history`（有界超时，版本冲突最多重试 3 次，失败则下一轮重试）。promote 路径不写 DCS，历史写入失败不改变周期结果、不降级、不围栏。因此新主在抢锁到追加之间崩溃会丢这一条；集群初次 bootstrap 不记录；standby cluster 的 standby leader 不记录。历史不是审计日志。 | 持有（尽力而为） |
| S4 | 旧 Primary 回归：不得形成双主；须走检测 → rewind / basebackup / rejoin 故事，最终成为指向当前 leader 的 Replica（或维护态）。 | 持有 |
| S5 | **DCS `/sync` 始终是 PG `synchronous_standby_names` 的子集**：发布进 `/sync` 的名字必在 PG 当前的同步名单内，且已确认追上（`flush_lsn` 达到 PG 名单变更时记录的 Primary flush LSN，在 `maximum_lag_on_syncnode` 之内）、实际在 `pg_stat_replication` 中流复制。两次写有对称顺序保证子集在 cycle 被打断时也成立：**加入**——先扩 PG 名单、确认追上，再扩 `/sync`；**移除**——先缩 `/sync`，再缩 PG 名单。当 `synchronous_mode` 为 `"sync"` 或 `"quorum"` 时，Failover / Switchover 候选必须属于 `/sync.sync_standby`；`/sync` 缺失、空或为不可满足的 strict 占位时任何节点均不得晋升。存在**过渡窗口**：新 promote 的主库先发布空/仅自身的 `/sync`、备库追上后再补入，期间 `/sync` 可能短暂收缩甚至为空，此时无节点可晋升（failover 暂时禁止但安全）。`synchronous_mode_strict` 仅影响写阻塞（用不可满足的占位名单，不是 `*`），不参与选举。本条的子集规则针对 Priority（`FIRST N`）模式。`"quorum"` 模式下 `/sync` 是投票节点集合 V，写入顺序不同（见 S6）。 | 持有 |
| S6 | **Quorum（`"quorum"`，`/sync.kind` 为 `quorum` 且有投票节点）**：（1）节点只有先赢得一次实时投票才能拿 leader 锁：它在 V 里；应答的节点没有可写 Primary、没有在更新 timeline 上的、也没有在同一 timeline 上比它更靠前的；并且至少有 `q` 个其它投票节点被计票（就绪时 `q = \|V\| − n`）。被计票的是：同一 timeline 上不比它靠前的投票节点；以及（前缀规则）在较旧 timeline `T_v` 上的投票节点，前提是候选自己的 `pg_wal/<timeline>.history` 写明 `T_v` 是它的祖先、在切换点 `S` 结束，并且该投票节点的实时 LSN `<= S`，此时它的 WAL 是候选 WAL 的前缀。超过 `S`、或 timeline 不在候选历史里的投票节点不计票。前缀规则只在候选满足 D6（在最新 timeline 上，不是 `pg-ha.accept_timeline_loss` 覆盖）时生效，历史文件缺失或读不出时不生效。发布的 timeline 是下界（可能偏低）：在 D6 下 timeline 是一条链，每条 timeline 恰好在父 timeline 的切换点开始，所以实际处在更新 timeline 上的节点，其 LSN 一定 `> S`，不会被计入。所有失败都是拒绝，不拿锁。（2）新主先把 PostgreSQL 设为 `ANY n' (V')`，并在 `SHOW` 里看到之后才执行 `pg_ctl promote`，否则不晋升并把锁还回去。这个写入总是执行，即使 `SHOW` 已经显示同样的形状：`SHOW` 是生效值，`postgresql.auto.conf` 里可能是先前被打断的写入留下的另一个值，新主第一次 reload 就会让它生效。（3）只有「还没刷盘到 mark 的投票节点数」不超过新的 `q` 时才降低 `q`。（4）从 async 启用时，先写 DCS 的 `(V, q = \|V\| − n)`，再写 PostgreSQL 的 `ANY n (V)`；从 `"sync"` 启用时，先一次写 `/sync` 转成 `kind: quorum`，再把 PostgreSQL 的 `FIRST n (...)` 改写成 `ANY n (...)`。（5）**投票节点围栏**：候选人向每个投票节点发 `POST /vote`，不是只读的 `GET /wal`。投票节点依次：从 `postgresql.auto.conf` 删除 `primary_conninfo`（落盘，重启后仍然生效）并 reload；等到 `pg_stat_wal_receiver` 没有行、且实时 `primary_conninfo` 为空，确认它不再从旧主流复制；这之后才读自己的 WAL 位置，读完再确认一次围栏；然后应答（形状同 `GET /wal`，`fenced` 为 `true`；LSN 是字符串）。任何一步没能确认（超时、PostgreSQL 低于 13 不能 reload `primary_conninfo`、DCS 读不到、并发已满）都应答 503，候选人不计这一票：没有确认就没有票。不在 recovery 的节点没有上游可围，直接读位置，候选人按「有可写主库」拒绝。`POST /vote` 只在 DCS 里没有 leader 锁时服务（有锁返回 409），并与 `/switchover` 一样走 REST 修改类端点的认证：配置了 `restapi.username` / `password` 时要 Basic Auth，REST 开启 mTLS 时调用方还要出示客户端证书。候选人带自己的 `restapi` 凭据和客户端证书，所以各节点的 REST 凭据和 CA 必须一致，否则没有投票能成功。候选人不重试这个请求。被围栏的投票节点由跟随循环重新指向新的锁持有者（缺少 `primary_conninfo` 算上游变化）。（6）**离开 quorum 的写入顺序**：`synchronous_mode` 改为 `"async"` 或 `"sync"` 后，只要 `/sync` 仍是 `kind: quorum`，执行器就继续运行。从 `q < \|V\|` 开始离开时，不发布任何 `q >= \|V\|` 的状态（`q >= \|V\|` 时没有节点能赢得投票），所以离开过程本身不造成无主窗口。到 `"async"`：先把 PostgreSQL 的 `synchronous_standby_names` 清空，`/sync` 不动（`q = \|V\| − n < \|V\|`）；等每个投票节点都追上清空之后取的 mark，才做一次交接写入 `(V = {}, q = 0)`，这次写入已是 Priority 形态，没有第二次写。交接之前 `/sync` 保持原样，`GET /cluster` 的 `sync.settled` 为 false，leader 限频记 WARN 点名没追上的投票节点；某个投票节点宕机追不上时交接一直等，需要运维让它回来，或把 `synchronous_mode` 改回 `"quorum"`。到 `"sync"`：删除投票节点是一次合并写入 `(V*, min(q, max(q*, \|V* ∖ caught_up\|)))`，只在这个 q' 小于 `\|V*\|` 时才写，否则等待、`/sync` 不变。若开始时 `/sync` 已是 `q >= \|V\|`（例如旧版本在离开中途留下的），这个窗口仍在。到 `"async"` 时交接要等所有投票节点追上，所以 quorum 下已确认的提交在交接时已在每个投票节点上；代价是投票节点宕机时交接会一直等。切换之后的提交按新模式（`"async"` 不保证，`"sync"` 按 Priority 规则）。（7）**未确认的 PostgreSQL 写入（`pending`）**：执行器发出 `synchronous_standby_names` 后 `SHOW` 还没看到时，下一轮只重试这一件事。只有观测到的值仍是发出前的值、并且 `synchronous_mode` 没变，才原样重发；值变成了别的，或模式变了，就把 PostgreSQL 当前生效的值写回（让文件与观测一致）并丢弃这条 pending，不重放对旧模式的写入。写回本身失败时（`ALTER SYSTEM` 可能已改了文件），这条 pending 保留并标记为「待写回」：之后即使 `SHOW` 恰好等于旧的待确认值也不算确认，执行器继续写回当前生效的值，直到一次写回成功才丢弃，期间 `q` 不会被降低。（8）**前任 leader 重新参选**：`q >= \|V\|`（包括 `V` 为空）时，正常投票没有节点能赢。这时 `/sync.leader` 指名的节点 X 可以参选，尽管它不在 V 里，条件全部成立才行：`/sync.kind` 为 `quorum`，`/sync.leader` 等于 X，X 不在 V 里，`q >= \|V\|`，过滤与（1）相同（`synchronous_mode` 为同步模式，或 `/sync` 仍有投票节点）；**写入者证明**：`/timeline` 没有 pending 时 `primary` 等于 X；pending 是 X 自己的时，要么这次 promote 已经生成了最新 timeline（D6 判定第 2 条的「已经生成」），要么 `primary` 等于 X 且 pending 的基准就是记录的 timeline；别的节点的 pending、`primary` 为空（旧版本写入）、记录缺失或无法解析，一律不参选；X 严格满足 D6（在最新 timeline 上，`pg-ha.accept_timeline_loss` 和恢复授权的 timeline 覆盖都不算）；X 没有 `nofailover`，`failover_priority` 不为 0，PostgreSQL 在运行。恢复授权的候选、指定的 candidate、switchover 要求下台的 leader 都优先于它。它同样先做实时 `POST /vote`（同样围栏），但不计票：任何应答者是可写主库、任何投票节点在更新的 timeline 上或在同一 timeline 上比 X 靠前，都拒绝；每个在线（成员记录为 running 且有 API 地址）的投票节点都必须应答，否则拒绝（`InsufficientVotes`）；在更旧 timeline 上的投票节点不计也不挡，之后由 rewind 处理。X 的 timeline 取实时值与 D6 最新 timeline 中较大的一个（备库上报的是下界）。依据：X 是最新 timeline 唯一的写入者，quorum 生效之后确认的提交都在它的 WAL 里，不需要其它节点的票；投票只用来发现反证，并围栏在线的投票节点。当选后 `/sync` 不变，执行器按稳态继续（`q >= \|V\|` 时 SI-1 对任何 `n` 成立），`/history` 记一条 `old_leader` 与 `new_leader` 相同的记录。`/sync` 写入不对 leader 锁做 CAS，被围栏的前任 leader 迟到的 `/sync` 写入可能把 `/sync.leader` 改回它，写入者证明挡住这种情况。X 的数据目录丢失已刷盘的 WAL 时，比它靠前的投票节点在线就拒绝，离线就发现不了，这是单写入者 failover 共同的剩余风险。模型 `quorum/model_tests/recampaign.rs` 对 3 个节点穷举任期、恢复授权、迟到的 `/sync` 写入、挂住的主库和投票节点；去掉写入者证明（经恢复授权、经迟到的 `/sync` 写入两条路径）、只凭自己的 pending 当证明、忽略靠前的投票节点、忽略沉默的投票节点，这些变异都被抓到。**限制**：围栏只存在于 `POST /vote` 里，也就是有候选人发起选举时才开始；此前挂住的旧主不受它限制，仍可能收到确认。watchdog 默认 `mode: off`，quorum 不要求配置它。failover 之后，或成员记录已过期的投票节点回来时，`q` 暂时等于 `\|V\|`，此时没有投票节点能赢得投票，只有前任 leader 能按（8）当选；主库在这个窗口内丢失且不回来（或回来但（8）的条件不成立），集群就没有主库（不会丢已确认的提交）。投票节点永久丢失时的出路是 S7，且会放弃只有被点名节点持有的提交。保证只覆盖 quorum 生效之后确认的提交。前提：`synchronous_commit` 不得为 `off`，否则提交在刷盘之前就被确认，（1）、（8）和 S7 都不成立；pg-ha 不强制，quorum 下 pg-ha 配置的值（本地或 `/config` 的 `postgresql.parameters`）为 `off` 时 leader 记 WARN（每 10 分钟一次），不拒绝启动；角色或会话级的设置看不到。见运维「法定人数同步复制」。 | 持有（有上述限制） |
| S7 | **Quorum 恢复授权（`/recovery`）**：运维点名丢失的投票节点 `L` 并给出 `recover` 解释时打印的 digest，才会创建一次性、只能创建（`prev_exist: false`）、TTL 等于 leader 锁 TTL 的授权。只有被点名的候选在 leader 锁空闲、`/sync` 与 `/timeline` 仍等于授权快照、且授权由同一 pg-ha 版本写入时才使用它，并重新做一轮实时 `POST /vote`：`V \ L \ {候选}` 里的每个投票节点都必须应答并被计票（与正常投票同一规则：同一 timeline 且不比候选靠前，或在更旧的 timeline 上满足 S6 的前缀规则；前缀规则用候选自己的 history 文件，D6 强制参选或读不出时不生效），任何应答者（包括被点名的和非投票节点）都不能是可写主库，任何投票节点（包括被点名的）在更新的 timeline 上或在同一 timeline 上更靠前都拒绝投票。丢失的提交只可能是仅由 `L` 持有、在 quorum 下确认的提交；`\|L\| <= \|V\| − q − 1` 时没有。**点名在线投票节点**：每个投票节点都应答、且 `q >= \|V\|` 时，正常投票永远通不过（只有已死的旧主能放宽 `q`），`recover` 的 explain 点名位置最低（timeline、LSN 最小）的那一个在线投票节点（`risk.named_online`）。它被计为应答但不计票；它的 timeline 和 LSN 不在候选之前，所以不放弃任何投票节点持有的已确认提交，放弃的只是它在新同步集合里的位置，直到它重新跟随新主。explain 用的候选 history 取自候选自己的 `pg_wal`（别的节点经 `GET /wal` 的 `timeline_history` 取得），与候选投票时用的一致，所以结论不依赖由哪个节点提供 explain。任何一次拿到 leader 锁都删除授权，授权至多使用一次，快照不符的授权被忽略。REST 与 CLI 只传递运维的确认，安全判断只在 `recovery_vote_decision` 和选举时的实时读取里。模型 `quorum/model_tests/sb37_recovery.rs` 覆盖授权、三个崩溃点、有界穷举和六个变异。 | 持有 |

**无 candidate 的 switchover**（S1）：`/failover` 为 `{"leader": "<旧主>", "candidate": null}`。旧主停库后以备库启动，WAL 往往最高，且 timeline 仍等于 `/timeline`，rewind 检查标记不会把它排除在选举之外。因此选举不按 WAL 把锁还给它：`failover.leader` 不抢锁（日志 `Not taking part in the election: this node is the leader switchover asked to step down`），其他节点比较「谁最健康」时跳过它。指定了 candidate 且该 candidate 仍可参选时，只有 candidate 抢锁，不额外排除。手动 failover 不写 `leader`，不排除任何人。没有其他合格节点时 `POST /switchover` 在降级之前拒绝（409，`No other running member can take over; refusing switchover without a candidate`），不写 `/failover`、不停库。把当前 leader 自己指定为 candidate 时同样在降级之前拒绝（409，`Candidate '<旧主>' is the current leader; ...`）。`/failover` 只在有人抢到锁之后清除；没有合格节点却已经写下 key 时（例如受理之后唯一的副本停了），集群暂时无主。

**`/failover` 意图自过期（S3）**：一条非空 switchover / failover 意图在写入 `/failover` 时带上集群 `ttl`（leader-lease 的同一个 TTL，复用而非新增配置；`RaftDcs::set_failover_value` 对非空值设 `ttl: Some(lock_ttl())`，由状态机按墙钟过期）。因此「写下 key 却无人接管」是**有界**的：指定的 candidate 若在约 `ttl` 秒内没有抢到锁（它死了、从不在成员列表、或从成员列表里消失），key 到期后被过滤出集群视图，让位逻辑随即看不到被指定的 candidate，选举回到正常「谁最健康」。这保证了**选举终止性**——一个死掉的 candidate 不再能把集群永久留在无主状态（S2 的活性前提）。清除语义不变：抢锁成功后写空串仍清掉 key（空值不带 TTL）。定时 switchover 未实现，`/failover` 只承载立即意图，短 TTL 不会截断未来计划。

**相关**：架构「Failover 时序」「选举流程」；运维「手动 Switchover / Failover」及其「`/failover` key 的 TTL」；架构同步复制章节「当前范围与限制」。

---

## 4. 动态配置 ↔ PostgreSQL ↔ DCS

| ID | 陈述 | 状态 |
|----|------|------|
| C1 | DCS `/config` 的变更按文档「生效规则」被 HA cycle 消费（HA 参数下一 cycle；PG reload / restart pending 分类正确）。 | 持有 |
| C2 | 仅**持有 leader lock 的 Primary** 将同步复制计算结果应用到 PG，并写入 DCS `/sync`。 | 持有 |
| C3 | `synchronous_mode="async"`：Primary 使 `synchronous_standby_names` 为空（或等价禁用），且 `/sync` 为空语义。 | 持有 |
| C4 | `synchronous_mode="sync"`（`"quorum"` 同理，名单为 `ANY N`）：`SyncManager` 输出、PG `synchronous_standby_names`、DCS `/sync` 三者语义一致；目标未变则不重复 `ALTER SYSTEM` + reload。 | 持有 |
| C5 | 需 restart 才生效的 PG 参数：只设置 `pending_restart`（或等价标志），不得对外表现为「已生效」。 | 持有 |

**相关**：架构「动态配置流程」「同步复制数据流」；运维「动态配置变更」「同步复制」。

---

## 5. 复制拓扑与连接信息

| ID | 陈述 | 状态 |
|----|------|------|
| R1 | 稳态下，Replica 的复制上游（`primary_conninfo` 或级联上游）指向当前 leader，或文档明确允许的 cascade 源。 | 持有 |
| R2 | 成员发布的 timeline / wal_position 与选举、lag 判断所依据的规则一致（同一套度量，禁止各读各的）。发布的 `wal_position` 绝不高于节点能及时重放到的位置：重放卡在已收到 WAL 之后的备库（见运维指南「Replica 检查」）不发布 `wal_position` 和 timeline，对外是 `unknown`，`GET /wal` 和 `POST /vote` 返回 503，自己的投票被拒绝，`is_healthiest_node` 对它返回 false（即使它是唯一候选）。 | 持有 |
| R3 | 跨节点 clone / rewind / basebackup 所需的地址信息来自 DCS 成员（至少 host/port）；**超级用户密码不写入 DCS**，灾备路径从本地配置取凭据。 | 持有 |

**例外（R2，D6）**：参选资格比较的是成员发布的 timeline（`wal_position` 所在的 timeline；副本拿不到精确值时是下界，见 1a）和本地 history 证据，与 `/timeline` 记录的身份比对。下界只会让判定更严格；所有节点判定同一个成员时用的都是它发布的同一组值（A9）。有资格的成员都在同一 timeline 上，「谁最健康」只比 `wal_position`（LSN）。

**说明（R3，2026-11-03 已裁定）**：`touch_member` 构造的成员 `conn_url` **只含 `host/port/dbname/user`，绝不写入 superuser 密码**，因此密码不再进入 Raft 日志 / `raft_log.wal` / `state_machine.json` / snapshot（这些文件磁盘上不再有明文密钥）。各字段过 `libpq_quote` 转义。多数运行路径（Proxy、重配 upstream、复制）仅需 host/port，复制凭据来自本地 `postgresql.replication`。三条灾备路径——`pg_rewind`、`pg_basebackup`（bootstrap 克隆 + rejoin 重建）、rewind 前的 `psql` 存活探测——需要**对端**超级用户密码，它们在运行命令时从本节点自己的本地 `postgresql.superuser.password` 取密码，经子进程 `PGPASSWORD` 环境变量传入（绝不出现在 argv、不落盘、日志经 `redact_connstr` 脱敏）。因为 pg-ha 部署模型是集群同一 superuser，本地密码即对端密码。`superuser.password` 为空时不设 `PGPASSWORD`，行为与无密码连接一致。

**相关**：架构 DCS KV `members/*`；运维集群成员字段。

---

## 6. 控制面持久化与进程恢复

| ID | 陈述 | 状态 |
|----|------|------|
| P1 | 进程崩溃重启后，从本地磁盘恢复的 Raft 日志与状态机，须能重建与崩溃前**已提交**语义一致的集群视图（未提交日志可丢，符合 Raft）。 | 持有 |
| P2 | 日志存储实现从全量 JSON 改为 append-only WAL 等优化时，必须保持 P1 与对外 HA 语义不变（M2）。 | 持有 |
| P3 | Failsafe 在 pg-ha 的内嵌 RaftDcs 架构下**不适用**：无法到达共识的场景由租约到期 fencing（L5 的时间界 / 本文件「租约到期围栏」）处理；pg-ha 明确不支持外部 DCS，故 failsafe 相关表面已移除。 | **已裁定（NO-GO）** |
| P4 | 本地持久化（含 WAL）若失败，不得长期呈现「内存/Raft 已成功、磁盘未成功」且无 degraded 语义。 | 持有 |
| P5 | Raft RPC 端口（`raft.self_addr`）只接受已认证的集群成员：服务端要求客户端证书链到 `raft.tls.ca_cert`，并带有等于某个集群成员 host 的 DNS 或 IP SAN（不看 CN）。成员 host 的集合 = `self_addr` 与 `partner_addrs` 的 host ∪ 当前 Raft 成员配置里的 host，每次握手重新计算。节点出站同样出示成员证书、只信任 Raft CA。未配置 `raft.tls` 时拒绝启动，只有显式设置 `raft.allow_insecure_raft: true` 才以明文、无认证的 Raft RPC 运行（只在 `raft.tls` 缺省时生效，启动时 WARN，仅限本地开发）。本节点出示的证书没有与 `raft.self_addr` 的 host 匹配的 SAN 时启动失败。 | 持有 |
| P6 | 节点身份（`node_id`、`cluster_id`，都存在 `raft_log.wal` 里）：`node_id` 是创建 WAL 时生成的随机非零 u64，写进 `Header` 并 fsync 之后才对外使用，之后不再改变，也不会为一个已有 Raft 状态的数据目录重新生成；有 Raft 状态但没有有效身份（没有有效 `Header`，或 `Header` 没有 `cluster_id`）时拒绝启动。`cluster_id` 单次赋值，先 fsync 再被依赖：引导节点在调用 `initialize` 之前，其他节点在把第一个带 `x-pg-ha-cluster-id` 头、且目标 ID 是本节点的 Raft RPC 交给 openraft 之前，所以有 Raft 状态的节点一定有 `cluster_id`。全新集群的首次引导只由所有节点 ID 中最小的节点调用一次 `initialize`，并且要求配置里的所有节点都应答 `GET /raft/identify`、都没有 `cluster_id` 和 Raft 状态、`self_addr` + `partner_addrs` 的地址集合相同、ID 互不相同；地址集合不同、ID 重复或 `cluster_id` 冲突时，节点退出，不引导；集群已存在而本节点不在成员表里时，节点既不引导也不退出，进入「等待被加入」，等集群的成员对它执行 `member add`（运维指南场景 5a）。每个 Raft RPC（`vote`、`append`、`snapshot`、`client-write`，不含 `identify`）都带 `x-pg-ha-cluster-id`（发送方的集群）和 `x-pg-ha-target-id`（期望的接收方 ID），接收方按这个顺序检查并在不符时返回 409：缺任一个头；目标 ID 不是本节点（地址被别的节点占用、丢了数据目录以新 ID 回来、拷贝的数据目录）；`cluster_id` 与本节点的不同；本节点有 Raft 状态却没有 `cluster_id`。目标 ID 先于采纳检查，所以丢了数据目录的节点不会采纳 leader 的 `cluster_id`，也不会在 leader 的 RPC 先于自己的 identify 到达时被拉进集群。启动时：已有 `cluster_id` 的节点与可达对端的 `cluster_id` 比对，不同则退出（不可达的对端不阻止重启）；本地成员表里自己的 ID 对应的地址与 `raft.self_addr` 不同则退出；全新节点发现集群已存在而自己不在成员表里（数据目录丢失）时不退出也不自行加入：等待被 `member add`，期间没有 Raft 成员身份，所有 DCS 写入失败，拿不到 leader 锁。此外每个 Raft RPC 带 `x-pg-ha-sender-id`（发送方的 `node_id`）；发送方在墓碑 `removed_nodes` 里时，接收方返回 409，响应体以 `node removed:` 开头。缺这个头不被拒绝，只是跳过墓碑检查，所以 Raft RPC 不会因为这个头在不同版本的节点之间被拒绝；各节点仍须运行相同版本。`/raft/identify` 不受这些头约束（它是交换身份的途径），仍在 P5 的 mTLS 之后。服务端对每个对端每 30 秒最多记一条拒绝 ERROR，客户端先看 HTTP 状态码并为每次 409 记一条带原因的 WARN。身份写入失败属于 P4 的范围，进程退出。P6 与 P5 互补：P5 管谁能连，P6 管连上的是不是对的节点。 | 持有 |
| P7 | Raft 成员与同步投票集合 V 相互独立，成员变更不改变安全论证：`member add/promote/remove` 从不写 `/sync`，也不碰 `synchronous_standby_names`；Raft 的投票成员与 learner 是复制日志和多数派的概念，V 是 PostgreSQL 同步复制的概念（S5/S6）。节点离开 V 走既有路径：移除前的标记键 `membership_change` 让 `get_cluster()` 的内存副本把它当作 `nosync` 和 `nofailover`，quorum 执行器按 S6 的顺序和 mark 门把它移出 V，之后才改 Raft 成员表。learner 不进多数派，但默认仍可进 V 和参选 PG 主库，要避免就设 `nosync`、`nofailover`。成员表之外 `Cluster.dcs_nodes`（原 `dcs_voters`）= 投票成员数加 learner 数，D6 判定第 3 条要求每个这样的节点都发布 `history`。墓碑（`/<ns>/<scope>/removed_nodes`，由 Raft leader 以版本 CAS 写入）先于成员表变更：墓碑里有这个 ID 之后，移除只能向前完成；墓碑里的 ID 不会再被添加，也不会被集群接受它发来的 Raft RPC（P6 的 `x-pg-ha-sender-id`）；节点在自己的墓碑缓存里看到自己的 ID，或被对端按墓碑拒绝过，就停止自己的 Raft 选举（仍应答投票和复制，成员变更提交前多数派可能需要它的票）。 | 持有 |

**P4 的 degraded 语义**（`crates/pg-ha-dcs/src/store.rs`）：

- 存储 trait 方法（`save_vote`、`save_committed`、`append_to_log`、`delete_conflict_logs_since`、`purge_logs_upto`、`apply_to_state_machine`、`install_snapshot`）在落盘失败时返回 `StorageError`，不再返回 `Ok`。openraft 因此不会把这次写当成已持久化去推进 commit 或应答客户端。
- openraft 收到 `StorageError` 后停止该节点的 Raft core（`Fatal`），之后所有 Raft 写都失败。进程不退出，日志有 `ERROR Raft storage persistence failed (...)`。
- 对 HA 的后果：`get_cluster` 读本地状态机，会返回冻结的旧视图，但所有改变身份的动作（抢锁、续锁）都要经过 Raft 写，因此该节点既不能成为 leader，也不能保持 leader。若它正持锁，下一次续锁失败（`Ok(false)` 或 `Err`）或租约到期（1a「leader 租约」）即降级：先写 `standby.signal` 和 rewind 检查标记、再停库；之后 pg-ha 只把它作为备库启动（1a 启动规则）。本地视图里 leader key 按 TTL 过期后，它最多以只读备库参选，抢锁需要 Raft 写而必然失败，所以不会再以可写主出现。集群其余多数派继续服务。
- 启动时同样不把读不出的状态当作空：数据文件存在但读不出或解析失败、WAL 打不开、WAL 中间（不是崩溃留下的尾部）损坏、数据目录建不出来时，`new_persistent` 返回 `StorageError`，pg-ha 启动失败并写明文件名，不会丢掉选票、已应用状态或已提交日志后继续运行。原子写入的目录 fsync 失败也作为写入失败返回。
- 恢复需要人工：修复磁盘后重启 pg-ha。内存先于磁盘更新这一顺序未变（WAL 压缩需要完整内存日志），但分歧不会被报告为已持久化。

**相关**：架构 Raft / DCS；`raft_log.wal` 与 `hard_state.json` 等。

**P3 裁定记录（NO-GO）**：Patroni 的 failsafe 是为**外部 DCS**（etcd/consul）设计的——当 DCS 挂了但 PostgreSQL 集群仍健康时，primary 通过 REST 向所有成员确认拓扑来继续服务，而不是降级。pg-ha 用的是**与进程同处一地的内嵌 Raft DCS**，所以：(a) `RaftDcs::get_cluster` 在投票成员上是本地读，不返回 `Err`，failsafe 的入口 `handle_dcs_error` 在投票成员上不可达（learner 与 Raft leader 失联超过 3 秒时 `get_cluster` 返回 `Err`（`no contact with the Raft leader`），`handle_dcs_error` 对它是正常路径而不是 failsafe：持锁的 learner 降级，没持锁的跳过本轮）；(b)「无法到达共识」的场景已由租约到期 fencing（见 L5 的时间界与本文件「租约到期围栏」小节：primary 在 `ttl - safety_margin` 内未能续约即自我 fence，不等 DCS）更保守、更符合一致性数据库语义地处理。故 failsafe 在此既不可达又冗余。由于**明确不支持外部 DCS**，保留它只会误导，已移除其表面代码。`failsafe_mode` 配置字段为向后兼容仍可解析，但为 no-op（不再有任何效果）。

---

## 7. 暂停、维护与 Watchdog

| ID | 陈述 | 状态 |
|----|------|------|
| W1 | `pause`（或等价维护模式）下：不自动抢锁 / 不自动 failover（与运维「暂停」语义一致）。 | 持有 |
| W2 | Watchdog 仅在「本节点自认可写 Primary」路径喂狗；失去 lock 或不再是 Primary 时必须停止喂狗，防止僵尸主。 | 持有 |

**W2 实现**：`Ha` 持有 `Watchdog`。
- **能否当主**：`required` 模式下设备不存在或不可写（不打开设备检查，打开即装填；非 Linux 一律不可用）时，本节点不竞选初始化、不参选（INFO/ERROR `Not taking part in the election: the watchdog is required but cannot be used on this node`），并在成员记录发布 `watchdog_failed: true`；其他节点不让位给它，`POST /switchover`、`POST /failover` 拒绝它作为 candidate（409，`Candidate '<c>' cannot use its required watchdog`）。D6 强制参选（`pg-ha.accept_timeline_loss`）不能绕过这一条。
- **装填**：`pg_ctl promote` 之前（也在写 D6 pending 之前）装填，超时取当前租约剩余时间里严格更短的整秒；`required` 下装填失败就不 promote，PostgreSQL 仍是备库，立即释放锁。Hold 时（例如 pg-ha 在主库运行中重启）尚未装填则装填，`required` 下失败则按租约丢失围栏。已装填时再次装填会按当前剩余租约重设超时。
- **喂狗与解除**（`reconcile_watchdog`，每轮结束、每次租约围栏后、关停的每一步调用，唯一的喂狗/解除点）：持锁且租约有效 → 先按当前租约剩余时间重设超时，读回设备实际采用的值，确认它严格短于剩余租约后再喂狗（含 `stop_pending` 重试停库期间）。这样慢续锁和动态缩短 `ttl` 都会在下一次喂狗时收紧超时。设置失败、读回失败、或实际超时不在安全窗口内 → 不喂狗，走现有租约丢失围栏。PostgreSQL 已停或观测在 recovery → 解除；pause → 解除（W1）；其余情况（PostgreSQL 可能可写而租约已失效，例如围栏停库失败）→ **不喂、不解除**，停库没在超时内完成时由内核重置机器。本轮的启动 / 停库让观测失效时，先实时观测一次（有超时）再判断，不把刚以备库启动的 PostgreSQL 当作可能可写；停库确认成功后立刻判断，在之后的启动之前解除。设备以 `O_RDWR | O_CLOEXEC` 打开：既能读回超时，PostgreSQL 和 pg-ha 启动的其他进程也不继承它，否则子进程持有设备，解除后内核计时也不会停。降级、租约围栏、关停开始时都不再提前解除。
- **退出**：`Watchdog` 没有会解除的 `Drop`；HA 引擎 panic 或进程未经解除退出时，设备在没有 magic 字符的情况下关闭，内核到期重置。优雅关停只在 PostgreSQL 已停（或是不持锁的备库）时解除后退出。
- 默认 `mode: off`。`watchdog.safety_margin` 同时用于 leader 租约（L5）。超时从喂狗时刻起算，但每次喂狗都按当时剩余租约重设，因此 HA 循环卡住后的重置早于本节点租约到期。

**相关**：运维暂停与维护；架构 / 代码 `watchdog.rs`。

---

## 8. 变更时的影响面检查表（强制习惯）

提交或开始实现前，复制下表并勾选：

```text
变更简述：

[ ] DCS keys / Raft 日志语义
[ ] PostgreSQL 角色或恢复态
[ ] 复制拓扑 / synchronous_* / primary_conninfo
[ ] HTTP 健康检查 (/primary /replica /sync /async)
[ ] Proxy 路由后果
[ ] 进程重启后是否仍成立（P1–P4）
[ ] 是否需要修订本文件或 architecture / operations

交叉验收故事（至少一条）：
[ ] 稳态三节点
[ ] Switchover
[ ] Failover
[ ] 旧主回归
[ ] 切换 synchronous_mode（async / sync / quorum）
[ ] 其它：________
```

---

## 9. 已知不闭合项（排期用）

| 项 | 相关 ID | 说明 |
|----|---------|------|
| ~~Failsafe 持久化~~ | P3 | **已裁定（NO-GO）**：failsafe 在内嵌 RaftDcs 下不适用，表面代码已移除；无法到达共识由租约到期 fencing（L5 / 「租约到期围栏」）处理。详见 P3 裁定记录 |
| ~~Member `conn_url` 含密码~~ | R3 | **已闭合（2026-11-03）**：`conn_url` 不再写入 superuser 密码（仅 host/port/dbname/user，各字段 `libpq_quote` 转义），磁盘上的 Raft 状态不再含明文密钥；灾备路径（rewind/basebackup/探测）改从本地 `postgresql.superuser.password` 经 `PGPASSWORD` 取对端凭据 |
| 最新 timeline 的持有者全部永久丢失时需要运维强制参选 | D6 / S4 | I3 的代价：不再自动选落后节点（以前会丢掉整任主库的写入并重复编号）。新主库刚 promote、其他副本还没切过来它就永久丢失，或 pending 发起者在 promote 那一刻永久丢失，都属于这种情况。处理见 [operations-guide.md](operations-guide.md)「场景 4a」；强制参选后其他旧节点必须 reinitialize，pg-ha 用历史代强制 |
| 升级前遗留的同编号、同起点历史无法区分 | D6 | 升级前已经发生的编号重复，如果两条历史连起点 LSN 也相同，身份比对分不出来。升级后由 I3 保证不再产生；强制参选产生的重复由历史代区分 |
| 混合版本滚动升级 | D6 | 旧版本 leader 会把 `/timeline` 写回数字格式；旧版本节点不发布 `lineage`，新版本节点判定它们不能参选。新版本节点持锁后改回新格式。建议一次升级完所有节点 |
| 副本发布的 timeline 可能只是下界 | S2 / S4 | 拿不到 receiver 的精确值时（本次 PostgreSQL 运行中从未流复制过，例如刚重启、上游已经不在），副本发布检查点 timeline 等下界（replay 已达到 `pg_control_recovery()` 记录的位置时，下界取其 timeline），最多落后一个 `checkpoint_timeout`。下界低于最新 timeline、本地又没有以最新 timeline 命名的 WAL 段时，这个副本判为不能参选（偏严，不会偏松）。一直在流复制的副本、上游挂掉前流复制过的副本，以及收到过最新 timeline WAL 的副本不受影响 |
| ~~带标记、等待 rewind 检查的备库对外是健康副本~~ | H2 / S4 | **已闭合（2026-10-30）**：带 `pg-ha.rewind_check` 时 `/replica` 503（H2）；节点仍可只读运行并等待 rewind，但不经 Proxy RO 对外服务 |
| 分区节点重新加入 Raft 会引发 Raft 重选 | L4 / L5 | openraft 0.9 没有 pre-vote：分区节点的 term 在分区期间上涨，重新连上后迫使集群重选 Raft leader；重选期间当前锁持有者的续锁在租约剩余时间内重试，新 leader 及时出现就不降级；超时才降级（多一次 failover，timeline +1）。任务 3 在 docker 集群上复现分区场景时每次都出现，不在任务 3 处理 |
| ~~watchdog 未接入租约~~ | W2 / L5 | **已闭合（2026-10-30）**：见 W2；默认仍 `mode: off`，生产建议 `automatic` 或 `required` |
| ~~watchdog 超时从喂狗时刻起算~~ | W2 / L5 | **已闭合（2026-12-28）**：每次喂狗按当前租约剩余时间重设超时，并读回设备实际采用的值；实际超时必须严格短于剩余租约。设置失败、读回失败或超出安全窗口时不喂狗，走现有租约丢失围栏。慢续锁和动态缩短 `ttl` 都在下一次喂狗时收紧超时 |
| ~~动态修改 `ttl` 不改变写入锁的 TTL~~ | L5 / C1 | **已闭合（2026-10-30）**：`process_dynamic_config` 在应用 HA 参数后调用 `DcsAdapter::set_lock_timing`；`RaftDcs` 用原子值更新锁 TTL 与写超时，租约继续读 `dcs.ttl()` |
| TTL 过期仍受 Raft leader 墙钟影响 | L5 | 写入日志前由 Raft leader 用自己的时钟覆盖 `now`（`stamp_leader_time`），发起节点的时钟不再决定锁是否过期。本地读取仍用读取节点的墙钟，所以时钟快的节点可能在本地视图里认为锁已过期，但抢锁要经过 leader 的 `now`，在 leader 认为锁还在时会失败。Raft leader 的时钟比锁持有者快超过 `safety_margin`（减去约 0.1 秒）时，新主仍可能在旧主围栏前出现 |
| ~~Raft RPC 的身份检查尚未实现~~ | P6 | **已闭合（2026-12-03）**：每个 Raft RPC 都要带目标 ID 和 `cluster_id` 头，缺头、目标 ID 不符、`cluster_id` 不符一律 409；启动时与可达对端比对 `cluster_id`，并检查本节点地址在成员表里；丢了数据目录的节点不再采纳 leader 的 `cluster_id`，它的 identify 发现集群已存在而自己不在成员表里后退出。此前登记的两个过渡风险（丢了数据目录的节点可能采纳 leader 的 `cluster_id`；持有别的 `cluster_id` 的节点仍处理别的集群的 RPC）都已闭合 |
| 停库一直失败时锁一直被占（switchover 与优雅关停）；postmaster 冻结时锁过期、可能丢写入 | L5 / S1 | 分两种情形。postmaster 已应答（慢停库）或 `pg_ctl` 自己失败：用可用性换安全，持锁节点每轮续锁、重试停库，集群不换主，没有可写主对外（`/primary` 503），运维处理见运维指南「关停卡住」「switchover 卡住」。postmaster 无应答（SIGSTOP、虚拟机挂起，5 秒内既无 `stopping` 也没退出）：持锁者不再续锁，锁在 `ttl` 内过期，别的节点接管，本节点每轮 `immediate` 重试停库；这与没有挂 `stop_pending` 的冻结主库（v0.2.3 起）是同一条路径。代价：`watchdog.mode: off` 下，冻结 postmaster 的已建立后端连接在 postmaster 恢复前仍可能写入，async 下新主 promote 之后的这些已确认写入在旧主 rewind 时丢失；看门狗开启时主机被重置，所有后端一起死。v0.2.3 对此类情形的限制（一直占锁到 PostgreSQL 恢复或运维处理）已取消 |
| 主库正常关停期间写不可用 | H4 / S1 | drain（默认 30 秒，只等待，不看连接是否清零）+ CHECKPOINT + 停库期间 `/primary` 503 且锁被续着，别的节点不接管。先 switchover 再停主库，或把主库的 `drain_timeout_secs` 调短 |
| `maximum_lag_on_failover` 已接入选举（已接入） | S5 / S2 | `is_healthiest_node` 读取该阈值：参照是当轮已通过资格/running/sync 闸门的候选集合（含自身）里最大的 `wal_position`，落后该最大值超过阈值的候选（含自身）不参选；`wal_position` 未知的候选保守排除；阈值为 `None`（默认）时功能关闭、行为与接入前一致。与同步侧的 `maximum_lag_on_syncnode` 一致，也用 `None` 作唯一 off-state |
| `replication_lag` 是相对 leader 上次发布位置的近似值（近似值） | H2 | lag 按 leader 最后发布的 `wal_position` 计算，写入很重时偏小，最多约少一个 `loop_wait` 的 WAL；衡量的是已收到（`max(receive, replay)`）而非已应用；没有 leader 记录或位置缺失时为未知（`null` / 指标省略），`/replica?lag=` 对未知 fail-open |

---

## 10. 修订记录

| 日期 | PR | 说明 |
|------|----|------|
| 2026-12-28 | — | W2 / L5：每次喂狗按当前租约剩余时间重设 watchdog 超时，并读回设备实际采用的值；实际超时必须严格短于剩余租约。设置失败、读回失败或超出安全窗口时不喂狗，走现有租约丢失围栏。慢续锁和动态缩短 `ttl` 都在下一次喂狗时收紧超时。 |
| 2026-12-27 | #185 | 副本 `POST /reinitialize` 在 PostgreSQL 运行时先停库，停库失败返回错误并保留数据；所有删除 PGDATA 的路径（reinitialize、重建、清理失败的 clone、中断 clone 的自愈）经过同一个入口，`postmaster.pid` 指向存活的 postgres 进程时拒绝。新增 `pg-ha.clone_in_progress`：pg_basebackup 开始前写，clone 完成后删；被中断的 clone（标记在且没有 `global/pg_control`，或没有标记但有 `backup_label` 且没有 `pg_control`）在节点不运行、不持锁、不暂停时自动删除并重新 clone。 |
| 2026-12-25 | #182 | pg-ha 自己生成的四个文件（`pg-ha.rewind_check`、`pg-ha.rewind_failed`、`pg-ha.accept_timeline_loss`、`pg-ha.generation`）从 PGDATA 移到新的 `state_dir`（默认 `raft.data_dir` 所在目录下的 `state`），不再被 pg_basebackup、pg_rewind 复制，也不再随 PGDATA 被删除或替换；每条删除或替换 PGDATA 的路径先显式清掉本节点的状态文件；PGDATA 里没有数据库时保持文件不起作用。历史代文件绑定数据库的系统标识符（不符时按 0 并 WARN），clone 和重建后写入克隆源在 pg_basebackup 之前发布的代，pg_rewind 不改变它。启动时一次性把旧位置的文件迁到 `state_dir`（两边都有时 `state_dir` 优先，代取较大者）。PostgreSQL 定义的文件（`standby.signal`、`postgresql.auto.conf` 等）仍留在 PGDATA，`standby.signal` 使用数据目录的文件权限，新建的 `postgresql.auto.conf` 为 0600。 |
| 2026-12-23 | #173 | 因 `max_connections`、`max_prepared_transactions`、`max_locks_per_transaction`、`max_wal_senders` 或 `max_worker_processes` 低于主库而被 PostgreSQL 拒绝启动的备库，用「配置值和要求值中较高者」启动（要求值来自 `pg_controldata`，WAL 里有 `PARAMETER_CHANGE` 记录时来自日志里的拒绝信息；`pg_ctl start -o "-c name=value"`，不保存）。没有任何一次启动能解决的拒绝，不算启动失败，不进入 rejoin、`pg_rewind` 或重建（`remove_data_directory_on_rewind_failure: true` 时同样不会）；`/replica`、`/sync`、`/async` 返回 503 `insufficient_parameters`，排在 `replay_stuck` 和 `pg_not_running` 之前。`/node` 和 `GET /cluster` 的成员显示 `parameter_overrides`，调高生效期间 `pending_restart` 为 true，`/node` 有 `next_step`。选举、投票和锁的规则不变。容器测试 `tests/e2e/test_insufficient_parameters.sh` |
| 2026-12-23 | #172 | 重放卡住的备库（已收到的 WAL 在重放位置之前，重放位置在 `max(60 s, 3 x ttl)` 内不变，且 `recovery_min_apply_delay` 为 0）不再算健康：`Postgresql::wal_status` 返回错误而不是位置，因此它不发布 `wal_position`，自己的投票探测失败，`GET /wal` 和 `POST /vote` 返回 503；对外是 `unknown`；`/replica`、`/sync`、`/async` 返回 503 `replay_stuck`；`is_healthiest_node` 对它返回 false。R2 增加一句：发布的位置绝不高于节点能及时重放到的位置。投票和选举的判定规则不变；新增的一处守卫只会让节点多拒绝。之前这样的节点发布 `max(receive, replay)`、保持 `running`，可能赢得选举并被算作投票节点；提升后恢复在重放停下的位置结束，旧主库在那之后已确认的提交就丢了。容器测试 `tests/e2e/test_stuck_replay.sh` |
| 2026-12-23 | #171 | `pg_controldata` 状态为 `in archive recovery` 的备库不再做本地崩溃恢复：`ensure_clean_shutdown_for_rewind` 返回错误而不运行 `postgres --single`，节点进入保持（`remove_data_directory_on_rewind_failure` 为 `true` 时重建），不会在主库的 timeline 上写 end-of-recovery checkpoint。前任主库不变（1a「pg_rewind 失败」） |
| 2026-12-13 | #158 | 在线成员变更（#152 到 #156）的文档汇总，不改变产品行为。新增 P7：Raft 成员与 V 相互独立、墓碑先于成员表变更、被移除的投票成员停止竞选。`Cluster.dcs_voters` 改名 `dcs_nodes`，含义由「投票成员数」改为「成员表里的投票成员加 learner」：D6 判定第 3 条（没有当前格式的 `/timeline` 记录时）要求每个成员，包括 learner，都发布了 `history`，只有 learner 在最新 timeline 上时不会被漏掉。P6 的两处旧说法改正：集群已存在而本节点不在成员表里时，节点等待被加入，不退出；缺 `x-pg-ha-sender-id` 头不被拒绝，只跳过墓碑检查。P3 记录的「`get_cluster` 永不返回 `Err`」改为只对投票成员成立：learner 与 Raft leader 失联超过 3 秒时返回 `Err`。运维指南新增「在线替换节点」，容器测试 `tests/e2e/test_membership.sh`（`MEMB_PART=replace`） |
| 2026-12-11 | #156 | 在线移除节点（`member remove`，`DELETE /member/{node_id}`）。Raft 成员与同步投票集合 V 相互独立：成员变更从不写 `/sync`；移除中的节点经排空覆盖层（标记键 `membership_change` 存在时 `get_cluster()` 的内存副本把它看成 `nosync`、`nofailover`）被 quorum 执行器按既有顺序移出 V，`q` 经 mark 门放宽，之后才改 Raft 成员表；S6/S7/S8 的代码不变。墓碑 `removed_nodes` 由 Raft leader 以版本 CAS 写入，写入点之前可以撤销，之后只能向前。目标是 Raft leader 时先改成员表再由新 leader 写墓碑和收尾。新增模型：`plan_remove`/`plan_cancel` 的移除流程模型（墓碑先于成员变更、先排空、墓碑之后不可撤销、重跑收敛），变异测试（成员变更先于墓碑、不排空、移除代码直接改 `/sync`）都被抓到；执行器模型加「被排除的 V 成员离开 V 后宕机」的定向序列和覆盖计数 |
| 2026-12-08 | #147 | S6 新增（8）前任 leader 重新参选：`q >= \|V\|`（包括 `V` 为空）的无主窗口里，`/sync.leader` 指名、不在 V 里、由 `/timeline` 证明是最新 timeline 写入者、严格满足 D6 的节点可以再次当选；实时投票不计票，每个在线投票节点都要应答，没有可写主库、没有投票节点更靠前或在更新的 timeline 上。此前窗口内丢失的主库回来后集群仍然没有主库，只能用 S7。S6 的限制改为：窗口内只有前任 leader 能当选，它不回来时仍需 S7；写明 `synchronous_commit` 不得为 `off` 的前提（pg-ha 不强制，quorum 下为 `off` 时记 WARN）。D6 的 `primary` 由仅供参考改为写入者证明的输入。`/sync` 写入不对锁做 CAS，模型覆盖迟到的 `/sync` 写入。容器测试 `tests/e2e/test_quorum_recampaign.sh` |
| 2026-12-07 | #146 | 1a「停库有界、围栏未确认」扩展到持锁者，D2 取消：任何停库（switchover 降级、优雅关停、持锁 restart、围栏）因 postmaster 无应答（`pg_ctl stop -W` 已发出信号，5 秒内既无 `stopping` 也没退出）而失败时，一律设 `fenced_unconfirmed`，持锁者不再续锁，锁自然过期，别的节点接管，本节点每轮 `immediate` 重试停库直到确认；`Postgresql` 记录 `last_stop_unacknowledged`。不适用：postmaster 已应答的慢停库（60 秒 / 15 秒内，持锁到停完）、`pg_ctl` 自己失败（信号没发出）、pause。1a「PostgreSQL 无应答」、L5、第 6 条关停规则、UnmanagedRecovery 行、第 9 节同步；此前 switchover / 优雅关停遇到冻结的 postmaster 会一直占锁，现在不会。代价：`watchdog.mode: off` 下被接管的冻结主库在 async 下可能丢已确认写入，与没有挂 `stop_pending` 的冻结主库被接管是同一个取舍 |
| 2026-12-07 | #143 | 1a「leader 租约」新增「停库有界、围栏未确认」一条；L5 同步。`pg_ctl stop` 改为只发信号（`-W`），pg-ha 自己等待：postmaster 5 秒内既不退出也不响应（`postmaster.pid` 第 8 行 `stopping`）即返回停库未确认（与此前 pg_ctl 超时是同一个错误），响应之后最多等 60 秒（`immediate` 15 秒），HA 循环不再被冻结的 postmaster 阻塞 60 秒。新增规则：因锁或租约丢失而围栏且停库未确认时，确认之前不续本节点名下的锁，让它自然过期，每轮重试停库；此前靠阻塞 60 秒让锁碰巧过期。switchover 与优雅关停停库失败的持锁节点规则不变（持锁、续锁、重试）；postmaster 冻结时它们会一直占锁到 PostgreSQL 恢复或运维处理（第 9 节同步，运维指南写明处理方法） |
| 2026-12-06 | #141 | 1a「leader 租约」新增「PostgreSQL 无应答」一条：对 PostgreSQL 的每次调用都有时间上限；持锁节点观测不到自己的 PostgreSQL 时不续锁（周期留在租约竞速之内，每秒重新观测，成功后立刻续锁），PostgreSQL 一直不回答时由既有租约到期围栏在原来的时刻围栏，短于租约的无应答只推迟一次续锁。此前持锁主库的 PostgreSQL 卡死时，HA 循环因没有上限的调用卡住，既不续锁，租约到期围栏才偶然生效；调用有上限后循环会继续续锁，这条规则把原来的结果（停止续锁、同一时刻围栏、锁到期后 failover）固定为规则。L5 和租约的判定不变。健康检查在 HA 循环停滞时返回 503（`ha_loop_stalled`，见运维指南） |
| 2026-12-04 | #130 | 关停规则里「不覆盖」一段更正：docker 里容器的 PID 1 现在是 tini，pg-ha 是它的子进程（原写 PID 1 是 pg-ha）；pg-ha 退出时 tini 随之退出，PG 仍与容器一起被杀。不变量本身不变 |
| 2026-12-03 | #127 | P6 补充并关闭第 9 节登记的两个过渡风险：每个 Raft RPC 带 `x-pg-ha-cluster-id` 和 `x-pg-ha-target-id`，缺头、目标 ID 不是本节点、`cluster_id` 不一致、本节点有 Raft 状态却没有 `cluster_id` 一律 409（目标 ID 先于采纳，丢了数据目录的节点不会采纳 leader 的 `cluster_id`）；服务端 ERROR 每个对端每 30 秒最多一条，客户端先读状态码并记 WARN；启动时与可达对端比对 `cluster_id`，检查本节点地址与成员表一致，数据目录丢失的节点退出。`/raft/identify` 不受这些头约束，仍在 P5 的 mTLS 之后。P5 正文不变 |
| 2026-12-03 | #125 | 新增 P6（节点身份）：`node_id` 随机生成、写进 `raft_log.wal` 后不再改变；有 Raft 状态却没有有效身份时拒绝启动；`cluster_id` 先落盘再被依赖；全新集群的首次引导由全体节点 ID 中最小的节点通过 `GET /raft/identify` 交换后调用一次 `initialize`，要求所有节点在线且地址集合一致；没有 `cluster_id` 的节点采纳第一个带 `cluster_id` 头的 Raft RPC。P6 与 P5 互补：P5 管谁能连，P6 管连上的是不是对的节点。P5 正文不变。第 9 节登记尚未实现的 RPC 身份检查 |
| 2026-12-02 | #121 | S6（5）与 S7 的节点间读取（`GET /wal`、`POST /vote`）改为固定形状：`wal_position` 和 `timeline_history[].switchpoint` 是 LSN 字符串，两个端点键集相同，`timeline_history` 总是数组（没有历史文件时是 `[]`，读取方按没有祖先处理，前缀规则仍然 fail closed）。读取方不同时接受数字，旧版本的应答是坏响应、不计票，所以混合版本的集群无法进行 quorum 选举。投票规则本身不变 |
| 2026-12-02 | #120 | S1 补充：`POST /switchover` 把当前 leader 自己指定为 candidate 时在降级之前拒绝（409），不写 `/failover`、不停库。此前它被接受并释放 leader 锁，而指定的接任者就是刚退下的节点 |
| 2026-12-02 | #119 | H2 与稳态检查改用固定形状的 REST 响应体：`/patroni` 换成 `/node`，`replication_lag` 改为 `replication_lag_bytes`，`/replica` 的 503 原因由文本改为固定代码 `noloadbalance`、`leaderless_stuck`，lag 未知时为 `"replication_lag_bytes": null`。只改表述，检查本身不变 |
| 2026-12-01 | #116 | P4 补充启动时的规则：数据文件存在但读不出或解析失败、WAL 打不开、WAL 中间损坏、数据目录建不出来时启动失败，不再当作空数据启动或在没有 WAL 时继续运行；原子写入的目录 fsync 失败作为写入失败返回，不再忽略 |
| 2026-12-01 | #114 | S6（2）补充：promote 前的 `ALTER SYSTEM` 总是执行，不再因为 `SHOW` 已显示同样的形状而跳过。此前先前被打断的写入若在文件里留下另一个值，而选举的目标值恰好等于生效值，新主会带着这个潜伏的文件值 promote，第一次 reload 之后它生效，而 `/sync` 仍是上一任的记录；模型发现这一点（旧 `V` 里还有其它投票节点时会丢失已确认的提交；窗口很窄，需要被打断的 pre-promote 写入、之后目标值恰好相同的选举和 leader 在窗口内故障叠加） |
| 2026-12-01 | #113 | S6（7）补充：写回失败时 pending 保留并标记为「待写回」，之后 `SHOW` 等于旧待确认值也不算确认，直到一次写回成功才丢弃，期间不降低 `q`。此前写回失败而文件已被改写、随后旧值生效时，执行器会误以为文件与生效值一致而放宽 `q`（窗口很窄，需要多次故障叠加） |
| 2026-11-29 | #107 | 文档准确性修订，不改变产品行为。逐条对照代码核对后：S6 补入投票节点围栏、离开 quorum 的写入顺序和未确认写入的处理；S7 改为与代码一致的计票规则，并写明点名在线投票节点；H2 补入 `noloadbalance` 与「无 leader 且选举卡住」；1a 补入备库分叉检查、跟随门、成员记录刷新、`pg_control_recovery()` 的 timeline 下界；第 6 节新增 P5（Raft RPC 成员身份）；第 9 节同步。本表补记了缺失的 PR（#39、#57、#59、#60、#68、#69、#75、#89、#90、#92、#94、#95、#99），新增 PR 列，按合并日期倒序排列；R1 一行（#93）的日期改为合并日 2026-11-18，#101、#102 两行也改为合并日；中英文两张表逐行对应，由 `scripts/check-docs-parity.sh` 在 CI 里检查 |
| 2026-11-26 | #102 | 新增 S7（`/recovery` 授权）；S6 的限制改为指向 S7。`pg-ha-ctl recover`、`GET/POST/DELETE /recovery`、`HistoryEventType::QuorumRecovery`；容器测试 `tests/e2e/test_quorum_recovery.sh`（PG 18 和 PG 16，3 与 5 节点）。同一 PR 的后续提交（本次修订补记）：`recover` 在每个投票节点都应答且 `q >= \|V\|` 时可以点名一个在线投票节点（S7）；恢复投票的计票规则与正常投票一致，更旧 timeline 上的投票节点按前缀规则计票，explain 用候选自己的 history（S7）；备库分叉检查：备库重放过新 timeline 切换点之后的 WAL 时写 rewind 检查标记，由 pg_rewind 判定（1a「rewind 检查标记」） |
| 2026-11-25 | #101 | S6（1）增加前缀规则：较旧 timeline 上的投票节点，若候选自己的历史文件写明该 timeline 在切换点 `S` 结束、且它的 LSN `<= S`，算一票（仅在 D6 满足时，历史文件读不出则不生效）。模型 `quorum/model_tests/sb37_prefix.rs` 覆盖 timeline 偏低上报，没有发现丢失已确认提交的反例。备库只在 leader 锁得到确认（本地 Raft 有带多数派的 leader，上游 `GET /wal` 可达、锁持有者在 `pg_in_recovery=false`）时才为跟随它而重启 PostgreSQL。同一 PR 的其余规则（本次修订补记）：H2 在「无 leader 且选举卡住」时返回 503；无 leader 时被拒票的候选和只等待的备库每轮刷新成员记录；副本发布的 timeline 下界加入 `pg_control_recovery()`；跟随门（1a） |
| 2026-11-20 | #99 | S6 增加离开 quorum 的写入顺序（6）和未确认写入的处理（7）。离开时不发布 `q >= \|V\|` 的状态；到 `"async"` 先清空 PostgreSQL 的 `synchronous_standby_names`、`/sync` 不动，等每个投票节点追上后才一次交接写入 `(V = {}, q = 0)`；到 `"sync"` 一次合并写入，且只在 `q' < \|V*\|` 时写。`synchronous_mode` 变化后不再重放未确认的 `synchronous_standby_names` 写入，改为写回当前值 |
| 2026-11-19 | #95 | S6 增加投票节点围栏（5）：候选人向投票节点发 `POST /vote`，投票节点先删除 `primary_conninfo`、确认 walreceiver 消失，再读位置，没有确认就没有票；`POST /vote` 走 REST 修改类端点的认证，且只在没有 leader 锁时服务。S6 的限制改写为：围栏只在候选人发起选举时才开始 |
| 2026-11-18 | #94 | 新增 P5：Raft RPC 端口强制 mTLS，客户端证书的 SAN 必须匹配某个集群成员的 host；只有 `raft.allow_insecure_raft: true` 才允许明文（仅限本地开发） |
| 2026-11-18 | #93 | R1：`RaftDcs` 的写在 Raft leader 未知或已消失时，在 `retry_timeout` 内每 250 毫秒重试（先本地写，再转发）。结果不确定的失败只对重复无害的请求重试；抢锁、initialize、`/timeline`、`/history`、删除不重试。租约锚点与 CAS 不变，超过上限后仍是 `Error::Timeout` |
| 2026-11-18 | #92 | 新增 S6（quorum）；S5 注明子集规则针对 Priority 模式，`"quorum"` 下 `/sync` 是投票节点集合 V，写入顺序见 S6。S6 此时的内容：节点先赢得实时投票才能拿 leader 锁、promote 前先把 PostgreSQL 设为 `ANY n' (V')`、降低 `q` 要过 mark 门、从 async 启用的写入顺序；限制是 `q = \|V\|` 的窗口 |
| 2026-11-18 | #90 | 从 async 启用 quorum 时先写 DCS 的 `(V, q = \|V\| − n)`，再写 PostgreSQL 的 `ANY n (V)`；暂时离线的投票节点留在 V 里，它回来不会把 `q` 抬到 `\|V\|`（S6（4）） |
| 2026-11-18 | #89 | `synchronous_mode` 的取值改为字符串 `"async"` / `"sync"` / `"quorum"`（不再是布尔值）：H5、H6、C3、C4、S5 按新取值重述，第 8 节检查表增加 quorum |
| 2026-11-07 | #75 | 增加英文版 `docs/en/invariants.md` 和中英文互链 |
| 2026-11-05 | #71 | `maximum_lag_on_failover` 接入 `is_healthiest_node`。参照取已通过其它闸门的候选集合（含自身）里最大的 `wal_position`，落后超阈值的候选（含自身）不参选；未知 `wal_position` 保守排除；阈值 `None`（默认）功能关闭，与接入前逐字节等价。第 9 节该条从「未接入」改为「已接入」 |
| 2026-11-05 | #69 | H2 的 `lag` 阈值对未知 lag fail-open；写明 `replication_lag` 的算法与未知语义；第 9 节把「`replication_lag` 从不填充」改为「是相对 leader 上次发布位置的近似值」 |
| 2026-11-04 | #68 | S3 写明 `/history` 是尽力而为的共享 DCS 日志：抢锁时只在内存里记一条待写条目，第一个 Hold 周期 CAS 追加；写失败不改变周期结果，也不降级、不围栏；新主在抢锁到追加之间崩溃会丢这一条 |
| 2026-11-03 | #60 | 非空 `/failover` 意图写入时带集群 `ttl`，到期自动消失；指定的 candidate 一直不抢锁时，选举回到「谁最健康」，不会永久无主（S1 / S2 的活性前提）。清除语义不变 |
| 2026-11-03 | #59 | P3 改为已裁定（NO-GO）：failsafe 在内嵌 RaftDcs 下不适用，由租约到期围栏处理；移除相关表面，`failsafe_mode` 仍可解析但无效果；第 9 节该项闭合 |
| 2026-11-03 | #57 | R3 改为持有：成员 `conn_url` 只含 `host/port/dbname/user`，不再写入 superuser 密码；灾备路径（pg_rewind、pg_basebackup、rewind 前的存活探测）从本地配置经 `PGPASSWORD` 取对端凭据；第 9 节该项闭合 |
| 2026-11-02 | #52 | S5 重写为「DCS `/sync` 始终是 PG `synchronous_standby_names` 的子集」，写明对称的两阶段 add/remove 顺序、追上确认（`maximum_lag_on_syncnode` + 实际在 `pg_stat_replication` 流复制）、过渡窗口期间无节点可晋升，并澄清 strict 用不可满足的占位名单（不是 `*`）、仅 Priority 模式接入。第 9 节登记两项当时的缺口（`maximum_lag_on_failover` 未接入选举、REST `replication_lag` 从不填充） |
| 2026-11-01 | #50 | W2 实测（colima Ubuntu 虚拟机 + `softdog soft_noboot=1`）发现并修正两处：switchover 后旧主停库、以备库重启，观测被清空，按「可能可写」保持装填，10 秒后触发（生产上会重启一台健康的机器）；设备未用 `O_CLOEXEC` 打开，之后启动的 postmaster 继承了它，解除后设备仍被占用、计时继续并触发，之后再装填报 EBUSY。现在 reconcile 先实时观测，停库确认后立即解除，设备以 `O_CLOEXEC` 打开 |
| 2026-11-01 | #50 | W2 修正：`required` 且不可用的 watchdog 不再导致「当选 → promote → 围栏」循环：不竞选初始化、不参选、发布 `watchdog_failed`，peer 不让位、API 拒绝其作为 candidate；promote 前（写 pending 前）装填，失败则以备库身份释放锁。PostgreSQL 可能仍可写时不再解除 watchdog（降级、租约围栏、`stop_pending`、关停开始、`Drop`）；统一由 `reconcile_watchdog` 决定喂狗 / 保持 / 解除。第 9 节登记超时起算点问题 |
| 2026-10-30 | #49 | 闭合「UnmanagedRecovery 持锁时在 PG 仍运行时释放锁」：先停库再 `delete_leader`；有 `recovery.signal` 时不写 `standby.signal`；停不掉则保留锁并 `stop_pending` 每轮围栏（与 switchover / 关停一致）。闭合「动态 `ttl` 不改变写入锁的 TTL」：`set_lock_timing` 同步 RaftDcs。闭合「带 rewind_check 的 `/replica` 仍 200」：H2 要求无标记。闭合 W2：watchdog 在可写主 + 有效租约时喂狗（超时 = ttl − safety_margin），降级/关停停喂。运维：failover 与 switchover 候选校验对齐；`/failover` 写失败不 accepted；拒绝未实现的 `scheduled_at`；持锁 `/restart` 停前 `/primary` 503 且停失败 `stop_pending` |
| 2026-10-27 | #46 | D6 重写：`/timeline` 记录最新已确认 timeline 的身份（编号 + 起点 LSN）和 promote 前的 pending，不再预写猜测值，闭合「`/timeline` 偏移后带标记节点永远不能参选」。只有在最新 timeline 上的节点参选，带不带标记都一样，防止编号重复和丢掉整任主库的写入；「谁最健康」只比 LSN。旧格式和缺失的 key 在全部节点上报后推断。新增历史代 `pg-ha.generation` 与运维强制参选 `pg-ha.accept_timeline_loss`：旧代数据不参选、不启动、不跟随、不 rewind，只能 reinitialize。第 9 节相应调整 |
| 2026-10-27 | #45 | 第 9 节登记「`/timeline` 偏移后带标记节点永远不能参选」（只登记，代码未改），operations-guide 增加「场景 4a」人工恢复步骤 |
| 2026-10-27 | #45 | 成员发布的 timeline 改为 `wal_position` 所在的 timeline（R2）。此前副本发布 `pg_control_checkpoint()` 的 timeline，failover 后最多落后一个 `checkpoint_timeout`；选举先比 timeline，于是一直流复制、WAL 最多的副本会输给刚 rewind、WAL 更少但控制文件已是新 timeline 的节点，多出的 WAL 被丢弃（2026-10-26 选举改为先比 timeline 后引入）。现在主库取 `pg_walfile_name(pg_current_wal_lsn())`，副本取 receiver 的 `received_tli`；receiver 停掉后沿用本次运行中最后报告的值，拿不到精确值时发布只会偏低的下界。第 9 节改为登记下界情形 |
| 2026-10-26 | #43 | 选举先比成员发布的 timeline，再比 LSN：timeline 更高者赢，更低者的 LSN 不参加比较；没发布 timeline 的成员不能靠 LSN 赢过已发布者。`/timeline` 绝对门槛仍只用于带 rewind 检查标记的节点。第 9 节改为登记检查点 timeline 落后于正在回放的 timeline |
| 2026-10-26 | #42 | 闭合「switchover 释放锁失败被忽略」：PostgreSQL 已停且视图里锁仍是自己的，`delete_leader` 返回错误时不启动，下一轮重试。CAS 表明锁已不是自己的，或删除成功之后，才以备库启动。避免锁还在自己手里时以备库起来再被 promote，撤销 switchover。启动规则与迟到续锁的说明同步；第 9 节删除该项 |
| 2026-10-26 | #41 | 闭合「无 candidate 的 switchover 不排除旧 leader」：选举在没有可参选的 candidate 时排除 `/failover.leader`，其他节点也不把该节点算进「谁最健康」（它的 WAL 最高，且 timeline 仍等于 `/timeline`，rewind 检查标记拦不住）。指定 candidate 且其仍可参选时行为不变；手动 failover 不写 `leader`，不排除。没有其他合格节点时 `POST /switchover` 在降级前拒绝，避免写下无人能完成的 `/failover`。S1 写明这条规则；第 9 节删除该项 |
| 2026-10-26 | #40 | 闭合「优雅关停收尾不受租约限制」和「关停时停库失败照样退出」：drain 之后 CHECKPOINT 和停库与最后一次续锁的租约赛跑（`Ha::graceful_shutdown`），截止时间先到即按租约到期围栏，不释放锁；停库先 `-m fast`，失败再试一次 `-m immediate`；PG 可能可写却停不掉时进程不退出，继续跑 HA 循环（续锁、每轮重试停库、每轮 ERROR 给出手工停库命令），再收到信号也只立即重试。H1 增加「且不在优雅关停中」：REST API 在关停期间继续服务，`/primary` 从信号起 503。关停开始后不再启动 PG，HA 循环发现 PG 已停时不释放锁也不启动，管理命令被拒绝；drain 期间 pause 下续锁失败不围栏（W1）。观测在 recovery 的 PG 停不掉时，只有不持锁且有 `standby.signal` 的备库允许退出；持锁的 recovery 和没有 `standby.signal` 的 recovery 设 `stop_pending`、不退出，关停中不持锁的周期只再停库（不参选、不跟随、不 promote）。L5 写明关停收尾受时间界约束，「不覆盖」补充 SIGKILL。第 9 节新增「停库一直失败时锁一直被占」「主库正常关停期间写不可用」 |
| 2026-10-26 | #39 | 降级 / 围栏在停库前、停库后各发布一次 API 状态，`/primary` 不晚于 PG 不可写变成 503（第 2 节） |
| 2026-10-25 | #38 | 闭合「`Request.now` 注释与实现不符」：Raft leader 在 `client_write` 之前用自己的时钟覆盖 `Set` 和 `ExpireKeys` 的 `now`，转发来的请求也覆盖。发起节点时钟偏快不再能把还在租约内的锁判成过期。本地读取仍用读取节点的墙钟；Raft leader 与锁持有者之间的时钟差仍受 `safety_margin` 约束，第 9 节改记为「TTL 过期仍受 Raft leader 墙钟影响」 |
| 2026-10-25 | #37 | 闭合「switchover 与优雅退出先释放锁再停库」和「关停 drain 期间不续锁」：switchover 与优雅关停都先停库，确认停掉后才 `delete_leader`；停库失败时锁留下，持锁的下一轮继续围栏。drain 期间每个 `loop_wait` 续锁，续锁失败则围栏且不释放锁。`handle_postgres_not_running` 仍忽略 `delete_leader` 的结果，第 9 节保留「switchover 释放锁失败被忽略」 |
| 2026-10-25 | #35 | R19（锁持有者兼 Raft leader 被分区时续锁挂起，实测双可写约 58 秒；锁持有者是 Raft follower 时由 10 秒转发超时限住，docker 配置下实测余量只有 0.67 秒）：L5 增加时间界；1a 降级增加租约到期围栏入口、DCS 写上限 `retry_timeout` 与迟到提交的安全性说明，新增「leader 租约」小节（锚点、判定、检查点、有界周期、参数约束 `ttl ≥ loop_wait + retry_timeout + safety_margin`、pause 豁免、优雅关停）；P4 补充「或租约到期」；W2 改为目标并写明 watchdog 未接入；第 9 节新增 5 项（watchdog 未接入、动态 `ttl` 不改变锁的 TTL、TTL 按墙钟判断、`Request.now` 注释、关停 drain 期间不续锁）。第 9 节原来没有 R19 和 follower 转发余量的条目，二者由本项关闭，不再登记。实现分 2 个提交：第 1 个提交 DCS 写上限、参数约束、HA 循环定时器不补发错过的 tick；第 2 个提交 leader 租约、租约到期围栏与优雅关停的处理。第 2 个提交完成前，租约相关的条目以本文为目标语义。第 2 个提交：优雅关停在收到信号时（drain 之前）检查租约，不在 drain 之后检查（drain 默认 30 秒，长于默认租约 25 秒，之后检查会让健康主库的正常关停几乎都走围栏）；drain 期间不续锁的既有缺口登记到第 9 节；补充检查点和关停的日志文本 |
| 2026-10-25 | #35 | 任务 3：1a 增加启动规则、降级先写 `standby.signal`（适用于所有停掉不持锁可写主的路径）、rewind 检查标记、`/timeline` 与带标记节点的选举规则、rewind 失败处理；R2 增加带标记节点 timeline 比较的例外说明；修正 P4 的 degraded 语义；第 9 节删除已闭合的「降级不写 standby.signal」，登记 5 项。实现分 5 个提交，完成前以本文为目标语义；第 5 个提交补充 rewind 失败日志里原因与数据目录大小的取法；并写明 pg_rewind 成功后 PG 启动失败进入保持时 rewind 检查标记已删除、删除保持文件后先以备库重试启动（连续 3 次失败后再 pg_rewind） |
| 2026-10-21 | #34 | 新增 1a 身份判定：「是否为主」以 `pg_is_in_recovery()` 观测为准；只 promote pg-ha 配置的备库，非 pg-ha 造成的恢复交运维；写明 H1 / H2 逐条判定与 `/health` 语义；第 9 节登记两个已知缺口 |
| 2026-10-21 | #34 | P4 闭合为持有：Raft 存储落盘失败返回 `StorageError`，节点 Raft 停止而非继续推进；写明 degraded 语义与人工恢复方式 |
| 2026-09-11 | #32 | S5 闭合为持有：sync 模式下 Failover/Switchover 强制 `/sync` 成员资格；空名单不晋升 |
| 2026-07-18 | — | 初稿：从架构 / 运维文档抽取闭环不变量，并标注持有 / 目标 / 待裁定 |
