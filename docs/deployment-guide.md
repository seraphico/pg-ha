# pg-ha 部署指南

[English](en/deployment-guide.md)

## 系统要求

| 组件 | 最低版本 | 说明 |
|------|---------|------|
| PostgreSQL | 16、18（测试过的版本，18 为主线） | 需要 `pg_ctl`、`pg_basebackup`、`pg_rewind`、`pg_controldata`、`psql`。Docker 使用官方 `postgres` 镜像标签；`make up` 默认 18 |
| Rust | 1.99.1 | 由 `rust-toolchain.toml` 固定。`edition = "2024"`，并使用已稳定的 if-let chains。不需要 nightly。Docker 构建镜像与 CI 使用同一版本 |
| Docker | 24.0+ | 容器化部署 |
| Docker Compose | v2.20+ | 多节点编排 |
| 操作系统 | Linux (amd64/arm64) / macOS | 生产环境推荐 Linux |

**硬件建议（每节点）：**

| 环境 | CPU | 内存 | 磁盘 |
|------|-----|------|------|
| 开发/测试 | 2 核 | 2 GB | 10 GB SSD |
| 生产 | 4+ 核 | 8+ GB | 根据数据量，SSD/NVMe |

**网络要求：**

- 集群节点间网络延迟 < 5ms（Raft 共识性能依赖低延迟）
- 节点间以下端口互通：2380（Raft RPC，HTTPS + mTLS，仅持有成员证书的节点能连入）、8008（REST API，配置了 `restapi.tls` 时为 HTTPS，否则明文 HTTP）、5432（PostgreSQL 复制）

---

## 快速开始

使用 `make up` 一键启动三节点开发集群：

```bash
# 克隆项目
git clone <repo-url> pg-ha && cd pg-ha

# 启动三节点集群（编译 Linux 二进制 + 构建镜像 + 启动，默认 PG 18）
make up

# 使用其他官方 postgres 镜像标签
make up PG_VERSION=16     # 兼容性验证
make up PG_VERSION=19rc1

# 验证集群拓扑（成员名、角色、复制上游）
curl -s http://localhost:8008/cluster | jq .

# 查看本节点详情（角色、状态、timeline、lag）
curl -s http://localhost:8008/node | jq .

# REST_TLS=tls：改用 HTTPS 并信任开发 CA；REST_TLS=mtls 再带客户端证书
curl -s --cacert docker/tls/ca.crt https://localhost:8008/cluster | jq .
curl -s --cacert docker/tls/ca.crt --cert docker/tls/client.crt --key docker/tls/client.key https://localhost:8008/cluster | jq .

# 连接 PostgreSQL（通过 Proxy RW 端口）
psql -h localhost -p 6432 -U postgres -d postgres
# 密码: secret
# 管理 API 的 Basic Auth 同样是 admin / secret（仅 /switchover、/config 等）

# 查看集群日志
make logs

# 停止并清除数据
make down
```

**启动后的端口映射（docker-compose）：**

| 节点 | PostgreSQL | REST API | Proxy RW | Proxy RO | Raft RPC |
|------|-----------|----------|----------|----------|----------|
| node1 | 5432 | 8008 | 6432 | 6433 | 2380 (内部) |
| node2 | 5433 | 8009 | 6434 | 6435 | 2380 (内部) |
| node3 | 5434 | 8010 | 6436 | 6437 | 2380 (内部) |

---

## 生产部署（裸机 3 节点）

### 前置条件

每台服务器上安装：

```bash
# 安装 PostgreSQL 18（主线版本；16 兼容）
sudo apt-get install postgresql-18 postgresql-client-18

# 确认 bin 路径
ls /usr/lib/postgresql/18/bin/pg_ctl

# 创建 pg-ha 用户和目录
sudo useradd -r -m -s /bin/bash pgha
sudo mkdir -p /var/lib/pg-ha/raft /var/lib/pg-ha/state /var/lib/postgresql/18/data /etc/pg-ha
sudo chown pgha:pgha /var/lib/pg-ha/raft /var/lib/pg-ha/state /var/lib/postgresql/18/data
sudo chmod 0700 /var/lib/pg-ha/state
```

把 `kernel.core_pattern` 设成 PGDATA 之外的绝对路径（或用 `LimitCORE=0` / `ulimit -c 0` 关闭 core 文件）。相对路径会把 core 文件写进数据目录，之后 `pg_basebackup` 克隆会把它一起复制。做基础备份前，先删掉 PGDATA 里残留的 `core*` 文件。

### 部署二进制

从 GitHub Release（`v*` tag 触发 `.github/workflows/release.yml`）下载对应平台的 `pg-ha-*.tar.gz`，或在本机编译。

Linux 上可以直接：

```bash
cargo build --release -p pg-ha -p pg-ha-ctl
sudo cp target/release/pg-ha target/release/pg-ha-ctl /usr/local/bin/
sudo chmod +x /usr/local/bin/pg-ha /usr/local/bin/pg-ha-ctl
```

要打出放进 Docker 镜像的 Linux 二进制，用仓库里的 `make build`。它按本机架构选择 `x86_64-unknown-linux-gnu` 或 `aarch64-unknown-linux-gnu`：本机已有 `cargo-zigbuild` 或 `cross` 时用它们，Linux 本机用 `cargo`，否则用 `docker-compose.build.yml` 里的 builder。产物在 `target/<target>/release/`。

```bash
make build
# 二进制在 target/$RUST_TARGET/release/，RUST_TARGET 可用 `make print-env` 查看
sudo cp target/x86_64-unknown-linux-gnu/release/pg-ha /usr/local/bin/   # 按 print-env 改目录
sudo cp target/x86_64-unknown-linux-gnu/release/pg-ha-ctl /usr/local/bin/
```

校验配置或生成样例（不启动进程）：

```bash
pg-ha --validate-config /etc/pg-ha/pg-ha.yml
pg-ha --generate-sample-config
```

### 配置文件

在每台节点创建 `/etc/pg-ha/pg-ha.yml`（根据节点修改 `name` 和 `raft.self_addr`）：

```yaml
name: node1                    # 每台不同: node1, node2, node3
scope: prod-cluster
namespace: service
loop_wait: 10
ttl: 30
retry_timeout: 10

postgresql:
  data_dir: /var/lib/postgresql/18/data
  bin_dir: /usr/lib/postgresql/18/bin
  listen: 0.0.0.0
  port: 5432
  superuser:
    username: postgres
    password: "CHANGE_ME_superuser_password"
    dbname: postgres
  replication:
    username: replicator
    password: "CHANGE_ME_replication_password"
    dbname: postgres
  parameters:
    max_connections: "200"
    wal_level: replica
    max_wal_senders: "10"
    max_replication_slots: "10"
    hot_standby: "on"
    shared_buffers: "2GB"
    effective_cache_size: "6GB"
    wal_keep_size: "1GB"

restapi:
  listen: 0.0.0.0
  port: 8008
  username: admin
  password: "CHANGE_ME_api_password"
  tls:                              # 可选。省略则 REST API 为明文 HTTP（与以往一致）
    cert: /etc/pg-ha/tls/server.crt # cert + key 同时设置即启用 HTTPS
    key: /etc/pg-ha/tls/server.key
    ca_cert: /etc/pg-ha/tls/ca.crt  # mTLS 用：校验客户端证书的 CA
    require_client_cert: true       # true 时强制 mTLS（需设置 ca_cert）；默认 false 为仅服务端 TLS
  # Basic Auth 凭据只有在启用 TLS 后才不会以明文在网络上传输。未配置 tls 时端口仍是明文 HTTP，
  # 不要暴露到公网。

state_dir: /var/lib/pg-ha/state  # 可选：pg-ha 自己的文件（rewind 标记、历史代）；默认是 raft.data_dir 同级的 state
raft:
  self_addr: "10.0.1.1:2380"  # 每台不同: .1, .2, .3
  partner_addrs:
    - "10.0.1.2:2380"         # 其他两台
    - "10.0.1.3:2380"
  data_dir: /var/lib/pg-ha/raft  # 必填：Raft 状态和节点身份（node_id、cluster_id）都存在这里
  tls:                              # 必填。Raft RPC 一律是 HTTPS + mTLS；缺少时校验失败、拒绝启动
    cert: /etc/pg-ha/tls/node1.crt  # 本节点的成员证书（每台一份，SAN 只含本节点主机）
    key: /etc/pg-ha/tls/node1.key
    ca_cert: /etc/pg-ha/tls/ca.crt  # 必填：校验对端证书的 CA
    # client_cert / client_key 省略时沿用 cert / key（成员证书同时用于服务端和出站客户端）

log_format: json                    # text（默认）或 json

shutdown:
  drain_timeout_secs: 30            # SIGTERM 后、CHECKPOINT 之前的等待秒数，期间每个 loop_wait 续锁

proxy:
  rw_listen: 0.0.0.0
  rw_port: 6432
  ro_listen: 0.0.0.0
  ro_port: 6433

watchdog:
  mode: "off"

bootstrap:
  initdb:
    - data-checksums
    - encoding: UTF8
  dcs:
    loop_wait: 10
    ttl: 30
    maximum_lag_on_failover: 1048576   # 选举拒绝落后集群最大 wal_position 超过 N 字节的候选；None/缺省=关闭
  post_bootstrap_sql:
    - "CREATE USER replicator WITH REPLICATION PASSWORD 'CHANGE_ME_replication_password'"
```

### systemd 服务文件

创建 `/etc/systemd/system/pg-ha.service`：

```ini
[Unit]
Description=pg-ha PostgreSQL High Availability Agent
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=pgha
Group=pgha
ExecStart=/usr/local/bin/pg-ha /etc/pg-ha/pg-ha.yml
Restart=on-failure
RestartSec=5s
# 必须大于 drain_timeout_secs（默认 30）+ CHECKPOINT + pg_ctl stop（持锁时不超过 ttl − safety_margin，
# 不持锁时最多约 2 × 60 秒）+ retry_timeout；否则 systemd SIGKILL pg-ha，关停的安全规则无法执行
# （见运维指南「Graceful Shutdown 流程」）
TimeoutStopSec=180s
KillMode=mixed
KillSignal=SIGTERM

# 环境变量
Environment=RUST_LOG=pg_ha=info
Environment=PG_HA_LOG_FORMAT=json

# 资源限制
LimitNOFILE=65536
LimitNPROC=4096

# 安全加固
ProtectSystem=full
ProtectHome=true
NoNewPrivileges=true
PrivateTmp=true

[Install]
WantedBy=multi-user.target
```

```bash
# 启用并启动服务
sudo systemctl daemon-reload
sudo systemctl enable pg-ha
sudo systemctl start pg-ha

# 检查状态
sudo systemctl status pg-ha
journalctl -u pg-ha -f
```

---

## 配置参考

### 完整 YAML Schema

```yaml
# ─── 必填字段 ───
name: <string>                     # 节点唯一名称 (必填)
scope: <string>                    # 集群名称/范围 (必填)

# ─── 可选顶层字段 ───
namespace: <string>                # DCS key 路径前缀 (默认: "service")
loop_wait: <u64>                   # HA 循环间隔秒数 (默认: 10)
ttl: <u64>                         # Leader Lock TTL 秒数 (默认: 30, 必须 > loop_wait, 且见下方约束)
retry_timeout: <u64>               # 每次 DCS 写的超时秒数, 超时按写失败处理; 也是重配上游后的宽限期 (默认: 10, 至少 1)
                                   # 约束: ttl >= loop_wait + retry_timeout + watchdog.safety_margin, 不满足时拒绝启动

# ─── PostgreSQL 配置 (必填) ───
postgresql:
  data_dir: <path>                 # PGDATA 路径 (必填)
  bin_dir: <path>                  # PG 工具目录 (必填, 须含 pg_ctl、pg_rewind、pg_basebackup、pg_controldata、psql；psql 用于 pg_rewind 前确认源以主库应答)
  listen: <string>                 # PG 监听地址 (默认: "0.0.0.0")
  port: <u16>                      # PG 端口 (默认: 5432)
  superuser:                       # 超级用户连接参数 (必填)
    username: <string>             # 用户名 (必填)
    password: <string>             # 密码 (可选；见下方「跨节点灾备凭据」——各节点须一致)
    dbname: <string>               # 数据库名 (默认: "postgres")
  replication:                     # 复制用户连接参数 (必填)
    username: <string>             # 用户名 (必填)
    password: <string>             # 密码 (可选)
    dbname: <string>               # 数据库名 (默认: "postgres")
  remove_data_directory_on_rewind_failure: <bool>  # pg_rewind 失败时删除数据目录并用 pg_basebackup 重建 (默认: false；false 时节点停库等运维，见运维指南场景 3)
  tool_stall_timeout: <u64>        # pg_rewind / pg_basebackup 连续这么多秒没有任何输出时，pg-ha 终止它并按失败处理 (默认: 600；不是总时限，持续输出进度的大库复制不受影响，见运维指南场景 3)
  parameters:                      # PG 参数 (可选, map<string, string>)
    <param_name>: <value>
```

> **跨节点灾备凭据（重要）**：超级用户密码**不写入 DCS/Raft**，成员 `conn_url` 只含 host/port/dbname/user。但三条灾备路径——`pg_rewind`、`pg_basebackup`（bootstrap 克隆与 rejoin 重建）、rewind 前的 `psql` 存活探测——需要以超级用户连到**对端**节点，它们改从本节点**本地**的 `postgresql.superuser.password` 取密码（经子进程 `PGPASSWORD` 传入，不落盘、不进 argv、日志脱敏）。因此 **`postgresql.superuser.username` / `postgresql.superuser.password` 必须在集群所有节点上完全一致**（集群同一 superuser）；否则跨节点 rewind / clone / 探测会因认证失败而失效。若 `superuser.password` 留空，则这些命令不设 `PGPASSWORD`，依赖 PostgreSQL 的 trust/peer/ident 或 `.pgpass` 等本机认证。

```yaml

# ─── REST API 配置 (必填) ───
restapi:
  listen: <string>                 # API 监听地址 (默认: "0.0.0.0")
  port: <u16>                      # API 端口 (默认: 8008)
  username: <string>               # Basic Auth 用户名 (可选; 与 password 一起设置，设置后管理端点要求认证)
  password: <string>               # Basic Auth 密码 (可选; 与 username 一起设置，只设置其中一个时启动被拒绝)
  tls:                             # 可选。省略则 REST API 为明文 HTTP（与以往一致）
    cert: <path>                   # 服务端证书 PEM (与 key 同时设置即启用 HTTPS)
    key: <path>                    # 服务端私钥 PEM
    ca_cert: <path>                # 可选。mTLS 用：校验客户端证书的 CA
    require_client_cert: <bool>    # true 时强制 mTLS（需设置 ca_cert），拒绝无证书/外部 CA 的连接；默认 false 为仅服务端 TLS
  # Basic Auth 凭据只有在启用 TLS 后才在传输中受保护；明文 HTTP 下凭据会以明文传输。

# ─── 状态目录（可选）───
state_dir: <path>                  # 绝对路径，属主为 pg-ha 用户，模式 0700，不能在 PGDATA 或 Raft 目录之内；默认是 raft.data_dir 同级的 state。见运维指南「状态目录」
# ─── Raft DCS 配置 (必填) ───
raft:
  self_addr: <string>              # 本节点 Raft RPC 地址 host:port (必填)
  partner_addrs:                   # 其他节点 Raft 地址列表 (必填, 至少1个, 不能包含 self_addr)
    - <string>
  data_dir: <path>                 # 持久化目录 (必填)。写入 raft_log.wal（含节点身份）、
                                   # hard_state.json、state_machine.json、membership.json、snapshot.json
  # node_id 已不再支持：填写会校验失败。节点 ID 在首次启动时随机生成，保存在 raft_log.wal 里
  allow_insecure_raft: <bool>      # 默认 false。仅在没有 tls 块时才生效：Raft RPC 退回明文 HTTP 且无认证，
                                   # 启动时记 WARN，且任何能连到 Raft 端口的主机都能绕过 REST 认证直接调用成员变更。
                                   # 仅限开发/测试，生产不要用。有 tls 块时忽略此项（mTLS 优先）
  tls:                             # 必填（除非 allow_insecure_raft: true）。Raft RPC 一律是 HTTPS + mTLS
    cert: <path>                   # 本节点成员证书 PEM (必填)
    key: <path>                    # 对应私钥 PEM (必填)
    ca_cert: <path>                # 校验对端证书的 CA (必填，缺失则校验失败)
    client_cert: <path>            # 出站客户端证书 (可选，默认 = cert；必须与 client_key 同时设置或同时省略)
    client_key: <path>             # 出站客户端私钥 (可选，默认 = key)
    # require_client_cert 已移除：mTLS 始终开启。旧配置写 true 无效果，写 false 会校验失败

# ─── TCP Proxy 配置 (必填) ───
proxy:
  rw_listen: <string>              # RW Proxy 监听地址 (默认: "0.0.0.0")
  rw_port: <u16>                   # RW Proxy 端口 (默认: 6432)
  ro_listen: <string>              # RO Proxy 监听地址 (默认: "0.0.0.0")
  ro_port: <u16>                   # RO Proxy 端口 (默认: 6433)

# ─── 日志与停机 (可选) ───
log_format: <string>               # "text"（默认）或 "json"。也可被 PG_HA_LOG_FORMAT 覆盖
shutdown:
  drain_timeout_secs: <u64>        # SIGTERM 后等待秒数，期间每个 loop_wait 续锁，然后才 CHECKPOINT (默认: 30)

# ─── Watchdog 配置 (可选) ───
watchdog:
  mode: <string>                   # "off" | "automatic" | "required" (默认: "off")
                                   # required: 设备不可用的节点不参选、不初始化集群 (发布 watchdog_failed)
                                   # Docker 入口: 环境变量 PG_HA_WATCHDOG_MODE (默认 off)
  device: <string>                 # 看门狗设备路径 (默认: "/dev/watchdog")
  safety_margin: <u64>             # 安全边际秒数 (默认: 5)。也用于 leader 租约: 锁持有者在最后一次续锁开始后
                                   # ttl - safety_margin 秒内没能再续锁就停掉 PostgreSQL。须大于节点间墙钟偏差

# ─── 节点标签 (可选) ───
tags:
  nofailover: <bool>               # 禁止本节点成为 Primary (默认: false)
  noloadbalance: <bool>            # 从 RO Proxy 排除本节点 (默认: false)
  noclone: <bool>                  # 禁止作为 clone 源 (默认: false)
  nosync: <bool>                   # 不参与同步复制 (默认: false)
  nostream: <bool>                 # 只解析，默认 false。HA 运行路径不读这个字段
  clonefrom: <bool>                # 优先作为 clone 源 (默认: false)
  replicatefrom: <string>          # 从指定节点复制 (级联复制, 可选)
  failover_priority: <u32>         # 故障转移优先级 (默认: 1, 0=等同 nofailover)
  sync_priority: <u32>             # 同步复制优先级 (默认: 0)

# ─── Bootstrap 配置 (可选, 仅首次初始化时使用) ───
bootstrap:
  initdb:                          # initdb 选项列表
    - <string>                     # 标志选项 (如 "data-checksums")
    - <key>: <value>               # 键值选项 (如 encoding: UTF8)
  dcs:                             # 初始动态配置 (写入 DCS /config)
    loop_wait: <u64>
    ttl: <u64>
    maximum_lag_on_failover: <u64>   # 选举拒绝落后集群最大 wal_position 超过 N 字节的候选；None/缺省=关闭
    synchronous_mode: <async|sync|quorum> # 复制模式 (默认: async)：async 异步复制 / sync 同步复制(按优先级) / quorum 法定人数同步复制；只接受这三个小写字符串，其它值（含 true/false）使启动失败；启用 quorum 要求所有节点使用相同版本的 pg-ha
    synchronous_mode_strict: <bool># 无同步备库时是否阻塞写 (默认: false)
    synchronous_node_count: <u32>  # 同步备库数量 (默认: 1)
  custom_command: <string>         # 自定义 bootstrap 命令 (替代 initdb)
  post_bootstrap_sql: [<string>]   # bootstrap 后执行的 SQL 语句
```

同步复制相关标签：`tags.nosync`（排除同步备库）、`tags.sync_priority`（同步优先级）。每个节点在每次心跳时把自己的 `tags` 写进 DCS 成员记录，`GET /node` 也会返回它们；其他节点用发布出来的值做选举、候选校验、同步备库选择和级联拓扑。运行时也可通过 `PATCH /config` 开关同步复制，详见 [运维指南](operations-guide.md#同步复制)。`synchronous_mode: "quorum"` 的要求、启用方法和已知限制见[法定人数同步复制](operations-guide.md#法定人数同步复制quorum)。

### 节点身份与首次引导

每个节点首次启动时随机生成一个非零的 64 位 `node_id`，写进 `raft.data_dir/raft_log.wal` 的第一条记录，之后不再改变。配置里不写 ID，也没有可以手改的 ID 文件。启动日志 `Raft node identity` 以 16 位十六进制显示 `node_id`，以及 `cluster_id`（32 位十六进制，节点还没有加入集群时是 `none`）。

- **`bootstrap.post_init` 已不再支持**：这个设置从未被执行过。配置里写了它（非空），校验失败、拒绝启动（`bootstrap.post_init is not supported: ...`）。需要在首次 bootstrap 后执行 SQL 时用 `bootstrap.post_bootstrap_sql`，并从配置里删除 `post_init`。
- **`raft.node_id` 已不再支持**：配置里写了它，校验失败、拒绝启动（`raft.node_id is no longer supported: ...`）。`raft.data_dir` 必填，`raft.self_addr` 不能出现在 `raft.partner_addrs` 里。
- **全新集群的首次引导需要配置里的所有节点同时在线**：每个节点向其他所有节点请求只读的 `GET /raft/identify`（和 Raft RPC 同一个 mTLS 端口）。全部应答、都没有 Raft 状态之后，ID 最小的节点生成 `cluster_id`、写进自己的 `raft_log.wal` 并 fsync，再只调用一次 `initialize`。其他节点等待，从 leader 的第一个 Raft RPC 里取得 `cluster_id`，写进自己的 `raft_log.wal` 之后才处理这个 RPC。ID 最小的节点只负责引导，不一定是 leader。启动流程最多等 30 秒，超时记 ERROR `Raft cluster not ready after 30s` 并继续运行，identify 轮询在后台继续（先记一条 WARN，之后每分钟一条），直到节点有了 Raft 状态。晚到的节点启动后集群照常建成，不需要重启其他节点；被拒绝（地址列表不一致、ID 冲突等）时进程退出。
- **地址集合不一致或 ID 重复时拒绝引导**：任意两个节点的 `self_addr` + `partner_addrs` 地址集合不同，或两个节点的 `node_id` 相同（通常是把数据目录拷到了另一台机器），进程记 ERROR `Raft first bootstrap refused: ...` 并以非零退出码退出，没有任何节点引导。
- **之后的重启不需要全部节点在线**：已有 Raft 状态的节点直接从本地恢复，多数派起来即可选出 leader。
- **身份与 Raft 状态不一致时拒绝启动**：有 Raft 状态但 `raft_log.wal` 里没有有效身份（文件被删或 `Header` 损坏），或有 Raft 状态却没有 `cluster_id`（`... has Raft state but raft_log.wal records no cluster_id; refusing to start`）。不会生成新的 `node_id`。
- **不要拷贝数据目录**。v0.2.0 及更早版本的数据目录不能给本版本用：旧格式的 `raft_log.wal` 被拒绝，不做迁移，需要重建集群（运维指南场景 5）。
- **每个 Raft RPC 都校验身份**：RPC 带 `x-pg-ha-cluster-id` 和 `x-pg-ha-target-id`（`/raft/identify` 除外），缺头、目标 ID 不是接收方、`cluster_id` 不同一律返回 409，接收方每个对端每 30 秒最多记一条 ERROR。拿着别的集群的数据目录、地址被别的节点占用、拷贝的数据目录，都会被挡住。
- **启动时的检查**：已有 `cluster_id` 的节点与可达的对端比对，`cluster_id` 不同则退出（`this data directory belongs to cluster <local> but <peer> reports cluster <remote>; refusing to start. Point raft.data_dir at the right directory or rebuild this node`），对端不可达不阻止重启；成员表里本节点 ID 对应的地址不是 `raft.self_addr` 时退出（`membership lists node <id> at <addr> but raft.self_addr is <addr2>; changing a node's address is not supported yet`）。
- 数据目录丢失的节点不会自己加回集群：它得到新的 `node_id`，等待被 `member add`，见运维指南场景 5a。
- **在线加入新节点**：新节点的 `scope`、`namespace` 与集群相同，用新的 `name` 和新的 `raft.self_addr`，`raft.partner_addrs` 写全部现有 Raft 节点，Raft 目录和 PGDATA 为空；启动后从日志 `Raft node identity` 取 `node_id`，再在任一现有成员上执行 `pg-ha-ctl member add`。加入者的配置要点：
  - `scope`、`namespace`、REST 凭据、`raft.tls.ca_cert` 与集群相同；`name` 和 `raft.self_addr` 是新的，不能与任何现有成员重名或同地址。
  - `raft.partner_addrs` 写此刻成员表里的每一个节点：mTLS 下加入者靠这份列表接受 leader 的证书。已经被移除的节点不再列出。
  - `raft.data_dir` 和 PGDATA 为空；有 Raft 状态的目录会被拒绝（`not_pristine`）。
  - 证书由同一个 CA 签发，SAN 只写本节点自己的主机，用途含 `serverAuth` 和 `clientAuth`。
  - 只读副本或异地节点在 `tags` 里设 `nosync: true` 和 `nofailover: true`；它以 learner 加入，需要时再提升。
  - 与集群运行相同版本的 pg-ha。
  启动后节点记「等待被加入」并保持运行；步骤和限制见运维指南「在线添加节点」，整体替换硬件见「在线替换节点」。

### 环境变量

二进制只覆盖下面这些字段（`Config::apply_env_overrides`，再加 `main` 里单独读取的日志格式）。没有列出的 `PG_HA_*` **不会**改 YAML。嵌套字段用双下划线 `__`。

| 环境变量 | 覆盖字段 |
|---------|---------|
| `PG_HA_NAME` | `name` |
| `PG_HA_SCOPE` | `scope` |
| `PG_HA_LOOP_WAIT` | `loop_wait` |
| `PG_HA_TTL` | `ttl` |
| `PG_HA_RETRY_TIMEOUT` | `retry_timeout` |
| `PG_HA_POSTGRESQL__PORT` | `postgresql.port` |
| `PG_HA_POSTGRESQL__LISTEN` | `postgresql.listen` |
| `PG_HA_RESTAPI__PORT` | `restapi.port` |
| `PG_HA_RAFT__SELF_ADDR` | `raft.self_addr` |
| `PG_HA_LOG_FORMAT` | 日志格式，优先于 YAML 的 `log_format`（`json` 为 JSON，其他值为文本） |
| `RUST_LOG` | `tracing` 过滤指令。程序总会在它之后追加 `pg_ha=info` 和 `openraft::replication=off`，同一目标的指令后者替换前者，所以 `pg_ha=debug` 改不了 `pg_ha` 的级别；要调级别写更具体的目标，如 `pg_ha_core::ha=debug` |

Docker 入口 `docker/entrypoint.sh` 是另一层：它用下面这些变量**生成** `/etc/pg-ha.yml`，不是调用上表的覆盖逻辑。`PG_HA_RAFT_SELF` 和 `PG_HA_RAFT__SELF_ADDR` 不是同一个变量。

| 入口变量 | 作用 |
|---------|------|
| `PG_HA_NAME` / `PG_HA_SCOPE` | 节点名、集群名（默认 hostname / `pg-ha-cluster`） |
| `POSTGRES_USER` / `POSTGRES_PASSWORD` | 超级用户和复制用户（复制用户与超级用户相同） |
| `PGDATA` / `PG_PORT` / `PG_HA_BIN_DIR` | 数据目录、端口、`bin_dir`（默认按镜像里的 `PG_MAJOR` 探测） |
| `PG_HA_API_PORT` / `PG_HA_PROXY_RW_PORT` / `PG_HA_PROXY_RO_PORT` | API 与代理端口 |
| `PG_HA_RAFT_SELF` / `PG_HA_RAFT_PARTNERS` / `PG_HA_RAFT_PORT` | 本节点地址，以及逗号分隔的对端列表。`PG_HA_RAFT_SELF` 缺省为 `<hostname>:<PG_HA_RAFT_PORT>`，`PG_HA_RAFT_PORT` 缺省 2380 |
| `PG_HA_LOOP_WAIT` / `PG_HA_TTL` / `PG_HA_RETRY_TIMEOUT` | 写入 YAML 的 `loop_wait` / `ttl` / `retry_timeout`，也写进 `bootstrap.dcs` 的 `loop_wait` / `ttl`。入口缺省 5 / 20 / 5（不是二进制自己的 10 / 30 / 10）；二进制启动时会再读一次同名变量（见上表） |
| `PG_HA_WATCHDOG_MODE` / `PG_HA_WATCHDOG_DEVICE` | `watchdog.mode`（缺省 `off`）；不是 `off` 且设备文件存在时，入口把设备的属主改成 `postgres`。设备路径缺省 `/dev/watchdog`，只用于这次 chown，不写进 YAML |
| `PG_HA_RAFT_TLS_CERT` 及 `_KEY` / `_CA_CERT` / `_CLIENT_CERT` / `_CLIENT_KEY` | 设置了 `PG_HA_RAFT_TLS_CERT` 就写入 `raft.tls`（Raft 一律 mTLS）。`_CLIENT_CERT` / `_CLIENT_KEY` 省略时沿用 `_CERT` / `_KEY` |
| `PG_HA_RAFT_ALLOW_INSECURE` | 设为 `true` 且未设置 `PG_HA_RAFT_TLS_CERT` 时写入 `raft.allow_insecure_raft: true`（明文 Raft，仅限开发）。两者都没设置时入口脚本报错并退出 |
| `PG_HA_TAG_NOFAILOVER` / `_NOLOADBALANCE` / `_NOCLONE` / `_NOSYNC` / `_NOSTREAM` / `_CLONEFROM`（`true` 或 `false`）、`PG_HA_TAG_FAILOVER_PRIORITY` / `_SYNC_PRIORITY`（整数）、`PG_HA_TAG_REPLICATEFROM`（成员名） | 设置了的变量写成 `tags:` 段里对应的键；一个都没设就不写 `tags:` 段（默认）。值不合法时容器启动即退出 |
| `PG_HA_RESTAPI_TLS_CERT` 及 `_KEY` / `_CA_CERT` / `_REQUIRE_CLIENT_CERT` | 设置了 `PG_HA_RESTAPI_TLS_CERT` 就写入 `restapi.tls`（REST API HTTPS/mTLS）；默认不设置即明文 HTTP |

开发集群 `docker-compose.yml` 默认启用 Raft mTLS（成员证书是 `docker/tls/server.crt`，SAN 覆盖 node1 到 node6 与容器名，同时作为服务端证书和出站客户端证书；它是开发用的共享证书，生产必须每节点一份），并把 `./docker/tls` 挂到 `/etc/pg-ha/tls`。REST API TLS 默认关闭（`PG_HA_RESTAPI_TLS_CERT` 为空即明文 HTTP）。推荐用 Makefile 开关切换：`make up REST_TLS=off|tls|mtls`（默认 `off`；也可用 `make up-tls` / `make up-mtls`），它会导出下面的 `PG_HA_RESTAPI_TLS_*` 变量；`make status` 与 `tests/e2e/*.sh` 读取同一个 `REST_TLS`（环境变量，默认 `off`；`tls`/`mtls` 时用 `docker/tls` 下的 CA 与客户端证书访问 HTTPS）。同一个端口只能是明文或 TLS 之一，不能同时监听；切换模式直接 `make up REST_TLS=<新模式>` 即可，不必先 `make down`：环境变量变了，`docker compose up -d` 会重建三个容器（Raft/PGDATA 卷保留），入口脚本在容器启动时重写 `/etc/pg-ha.yml`，新模式随之生效（已在 Docker 中实测 off→tls、tls→mtls）。注意 `make restart REST_TLS=...` 不会切换模式（只是重启现有容器，沿用创建时的环境变量）。想连数据一起清空时才用 `make down`。手动启用时，设置 `PG_HA_RESTAPI_TLS_CERT=/etc/pg-ha/tls/server.crt`，mTLS 再加 `PG_HA_RESTAPI_TLS_REQUIRE_CLIENT_CERT=true`（`ca_cert` 默认 `/etc/pg-ha/tls/ca.crt`）。入口生成的 HA 参数是 `loop_wait: 5`、`ttl: 20`、`retry_timeout: 5`（`watchdog.safety_margin` 用默认 5：20 >= 5 + 5 + 5，锁持有者续锁时大约还有 10 秒租约，见运维指南「HA 时序参数约束」），REST 认证为 `admin` / `secret`。

---

## TLS 配置

### 证书生成（自签名 CA 示例）

```bash
# 1. 生成 CA 私钥和证书
openssl genrsa -out ca.key 4096
openssl req -new -x509 -days 3650 -key ca.key -out ca.crt \
  -subj "/CN=pg-ha-ca/O=pg-ha"

# 2. 为每个节点生成成员证书（每个节点一份，SAN 只写该节点自己的主机）
#    以 node1 / 10.0.1.1 为例；node2、node3 重复一遍，换成各自的主机名和 IP
openssl genrsa -out node1.key 2048
openssl req -new -key node1.key -out node1.csr \
  -subj "/CN=node1/O=pg-ha"

cat > node1.ext << EOF
subjectAltName = DNS:node1, IP:10.0.1.1
extendedKeyUsage = serverAuth, clientAuth
EOF

openssl x509 -req -days 365 -in node1.csr -CA ca.crt -CAkey ca.key \
  -CAcreateserial -out node1.crt -extfile node1.ext

# 3. 为 REST / pg-ha-ctl / Prometheus 生成客户端证书（不带任何成员主机的 SAN，用于 restapi mTLS）
openssl genrsa -out client.key 2048
openssl req -new -key client.key -out client.csr \
  -subj "/CN=pg-ha-client/O=pg-ha"
openssl x509 -req -days 365 -in client.csr -CA ca.crt -CAkey ca.key \
  -CAcreateserial -out client.crt
```

### 证书文件分发

```
/etc/pg-ha/tls/
├── ca.crt         # CA 证书（所有节点相同）
├── node1.crt      # 本节点的成员证书（每节点独立，SAN 只含本节点主机）
└── node1.key      # 对应私钥（权限 600，不要拷到其它节点）
```

设置权限：

```bash
sudo chown pgha:pgha /etc/pg-ha/tls/*
sudo chmod 600 /etc/pg-ha/tls/*.key
sudo chmod 644 /etc/pg-ha/tls/*.crt
```

把路径写进每台节点的 `raft.tls`（见上面的生产 YAML）。Raft RPC（2380）一律是 HTTPS + mTLS，没有开关：服务端要求对端出示客户端证书，先针对 `ca_cert` 校验证书链、有效期和 `clientAuth` 用途，再做成员身份校验（见下）。`raft.tls` 缺失、`ca_cert` 缺失，或旧配置里写了 `require_client_cert: false`，`--validate-config` 和启动都会失败。`client_cert` / `client_key` 省略时沿用 `cert` / `key`，即同一份成员证书既当服务端证书也当出站客户端证书。

**成员身份规则。** 握手通过证书链校验后，叶证书的 DNS 或 IP SAN 必须匹配至少一个“成员主机”（只看 SAN，不看 CN），否则握手被拒绝。成员主机是下面两者的并集，每次握手都重新计算：

- 配置里 `raft.self_addr` 与 `raft.partner_addrs` 的主机部分；
- 当前 Raft 成员（membership）里每个节点地址的主机部分。

因此身份跟着成员关系走：新节点在加入成员后，它的证书立刻被接受；节点既不在配置列表里、也退出了成员关系后，它的证书不再被接受。配置列表这一半保证引导阶段（新节点还不知道成员关系）也能连通。启动时还会自检：出站证书（`client_cert`，默认 `cert`）必须带有与本节点 `self_addr` 主机一致的 DNS/IP SAN，否则对端会拒绝它，进程直接报错退出。

**证书要求与注意事项：**

- 每个节点一份证书，SAN 只写本节点的主机，EKU 同时含 `serverAuth` 和 `clientAuth`。这样一把节点私钥泄露，只能冒充这一个节点。
- 一份证书若列出多个节点的名字（例如开发用的 `docker/tls/server.crt`），只要任一 SAN 匹配任一成员主机就会被接受，无法绑定到某一个节点。开发环境（私有 compose 网络、同一信任域）可以接受，生产不要这样做。
- 不要用通配符 SAN（如 `*.db.example.com`）：它匹配该域下的每个成员主机。
- 证书的 SAN 要和 `self_addr` / `partner_addrs` 里写的主机形式一致（写 IP 就要 IP SAN，写主机名就要 DNS SAN）。
- Raft 建议使用独立的 CA。同一个 CA 签发的 REST、pg-ha-ctl、Prometheus 证书，只要不带成员主机的 SAN 就会被 Raft 拒绝；但带有成员 SAN 且含 `clientAuth` 用途的 REST 服务端证书会被接受。若共用 CA，请给 REST/ctl/Prometheus 签发不含成员 SAN 的证书。
- 扩容：Raft mTLS 的准入名单跟随实时成员表，所以只有新节点的 `partner_addrs` 需要列出当前所有节点；已有节点不用改配置，也不用重启。新节点需要同一个 CA 签发的证书，SAN 等于它自己的主机，用途包含 `serverAuth` 和 `clientAuth`。完整步骤见[在线添加节点](operations-guide.md#在线添加节点)，整体替换见[在线替换节点](operations-guide.md#在线替换节点)。目前不支持 CRL：节点被移除后，仍留在任意节点 `partner_addrs` 里的已退役主机，在其证书过期前依然会在 TLS 层被接受，请逐个节点更新 `partner_addrs` 并重启。换证书：证书启动时加载一次，没有热重载，逐个节点替换文件后重启进程。

**开发模式（仅限开发/测试）。** 不配 `raft.tls`、并设置 `raft.allow_insecure_raft: true`（容器里是 `PG_HA_RAFT_ALLOW_INSECURE=true`）时，Raft RPC 为明文 HTTP 且无任何认证，启动时记一条 WARN。生产环境不要用。没有 Raft TLS 时，任何能连到 Raft 端口的主机都可以直接在该端口上调用成员变更（`POST /raft/member-op`，包括添加节点、提升和回滚提升），绕过 REST 认证。所以不安全模式只能用于测试环境。

### REST API TLS / mTLS（8008）

REST 管理 API 也支持内建 HTTPS，配置形状与 `raft.tls` 的服务端部分一致（字段名相同），可复用同一套 CA，但证书最好分开签发（见上面的成员身份规则）：

- 在 `restapi.tls` 下设置 `cert` + `key` 即把 8008 从明文 HTTP 换成 HTTPS（仅服务端认证）。
- 再设置 `ca_cert` 并把 `require_client_cert` 设为 `true`，即开启 mTLS：服务端要求客户端出示由 `ca_cert` 签发的证书，拒绝无证书（TLS alert 116 `certificate_required`）或外部 CA 证书（TLS alert 48 `unknown_ca`）的连接。`require_client_cert=true` 时若 `ca_cert` 缺失/不可读/为空，启动即报错退出（fail-fast）。
- 省略整个 `restapi.tls` 时行为与以往完全一致：明文 HTTP，现有部署不受影响。

**Quorum 恢复端点与版本要求**：`GET`、`POST`、`DELETE /recovery`（`pg-ha-ctl recover` 使用）是管理端点，与 `/switchover` 使用同一套 Basic Auth / mTLS。`POST /recovery` 创建一次性 DCS 键 `/recovery`（TTL 等于 leader 锁 TTL），并且只有所有应答的节点运行相同版本的 pg-ha 时才被接受，所以请先完成滚动升级。见运维指南「法定人数同步复制」。

**Basic Auth 与 TLS 的关系**：Basic Auth 本身不变，启用 TLS 后依然生效。但 Basic Auth 凭据只有在 REST API 启用 TLS 后才在传输中受保护；在明文 HTTP 下，凭据与所有管理命令（switchover/failover/restart/reinitialize/config 等）都以明文传输。生产环境请务必为 REST API 启用 TLS。

代理对 `/primary`、`/replica` 的探活使用同一套 `restapi.tls`。未配置时走明文 `http://`。配置了 `cert` + `key` 后探活改为 `https://`，并用 `ca_cert` 校验服务器证书。`require_client_cert: true` 时，探活出示本节点自己的 REST 服务端证书。

**quorum 投票用同一套材料。** `synchronous_mode: "quorum"` 时，failover 候选节点用同一份 `restapi.tls` 向每个投票节点发 `POST /vote`（HTTPS 用 `ca_cert` 校验；mTLS 下出示自己的服务端证书作为客户端证书）。`POST /vote` 是修改类端点，配置了 `restapi.username` / `restapi.password` 时要求 Basic Auth，候选节点带上本节点自己的凭据，所以所有节点必须使用相同的 REST 凭据。只读的 `GET /wal` 不要求 Basic Auth。因此每个节点都必须能访问其它每个节点的 8008 端口，且每个节点的证书都要被其它每个节点接受（mTLS 下证书还要允许 `clientAuth`）。详见[运维指南](operations-guide.md#法定人数同步复制quorum)。

**所有节点的 REST TLS 模式必须一致**：要么全部明文，要么全部 HTTPS（server-auth），要么全部 mTLS。不支持混合集群。每个节点的代理都用自己的 `restapi.tls` 去探测所有成员，并把成员发布的 `api_url` 协议改写成本节点的协议；如果某个成员发布的协议与本节点不一致，日志里会对该成员告警一次（`All nodes must use the same restapi.tls mode`），但行为仍按本节点的协议继续，不会让混合集群真正可用。

**代理探活的证书要求**：
- `ca_cert` 同时也是代理探活用来信任服务器证书的 CA。只配 `cert` + `key`（server-auth TLS）而不配 `ca_cert` 时，探活只信任系统根证书；证书由私有 CA 签发时，所有后端会被标记为 DOWN，代理拒绝 6432/6433 的全部连接，而选主不受影响。启动时会有一条 `restapi.tls is set without ca_cert` 警告，探活失败的原因（URL 与 reqwest 错误链）也会以 `Health probe failed` 记录（同一后端持续失败时每 60 秒最多一条）。公共 CA 签发的证书不受此影响。
- 服务器证书的 SAN 必须覆盖 `raft.self_addr` 里使用的主机名（探活用成员发布的主机名访问，主机名不在 SAN 里会校验失败）。
- mTLS 探活出示本节点的 REST 服务端证书作为客户端证书，所以该证书的 Extended Key Usage 必须同时允许 `clientAuth`（只签发 `serverAuth` 的 CA 会让探活握手失败）。

`raft.tls` 不影响 REST API，`restapi.tls` 也不影响 Raft RPC（2380），二者各自独立配置。REST 的 `require_client_cert` 仍是可选项，只有 Raft 去掉了它。

---

## Docker 部署

### PostgreSQL 版本选择

镜像是官方 `postgres:${PG_VERSION}`。`make up` 把 `PG_VERSION` 传给 compose，默认 **18**（主线版本）；compose 文件和 `docker/Dockerfile` 的 `ARG` 默认值也都是 18。PG 16 保持兼容。

```bash
# 默认 PostgreSQL 18
make up

# 换官方镜像标签
make up PG_VERSION=18

PG_VERSION=17 docker compose build
docker compose up -d
```

entrypoint 按容器内的 `PG_MAJOR`（或 `PG_HA_BIN_DIR` / `PGDATA`）填写 `bin_dir` 和 `data_dir`。

**容器里必须有 init 进程作为 PID 1。** 镜像安装了 `tini`，以 `tini -- /entrypoint.sh` 启动，entrypoint 再 `exec` 到 pg-ha，所以 `docker stop` 的信号仍然直达 pg-ha。原因：postmaster 被杀（SIGKILL、内核 OOM killer）时，它的子进程会被过继给 PID 1；PID 1 是不回收子进程的 pg-ha 时，这些子进程成为僵尸，旧 `postmaster.pid` 里的 PID 对 `kill -0` 仍然「存活」，于是 `pg_ctl start` 拒绝启动（"another server might be running"），`pg_rewind` 之前的单用户崩溃恢复报 "lock file postmaster.pid already exists"，节点停在 rewind 保持状态，直到容器重启。仓库里的 compose 文件不设 `init: true`，因为镜像已经带了 init，再加一层没有意义。自建镜像或覆盖 `entrypoint` 时，用 `--init` 运行容器（compose：`init: true`），或在 pg-ha 前放 `tini` 之类的 init。systemd 部署不受影响，因为 systemd（PID 1）会回收孤儿进程。

仓库里的开发编排文件是 `docker-compose.yml`（三节点，Raft TLS、scope `test-cluster`）和 `docker-compose.5node.yml`（一主四备，容器名 `pg-ha5-*`）。两者共用宿主机端口，不能同时运行；5 节点集群用 `docker compose -f docker-compose.5node.yml up -d` 启动，需要先 `make build`。下面的生产示例不是仓库里的文件，需要另存后使用，并且应带上与开发集群相同的 TLS 变量，或改成挂载你自己的证书。

### 生产 docker-compose 示例

```yaml
# docker-compose.prod.yml（示例，仓库中没有这个文件）
services:
  node1:
    image: pg-ha:latest
    container_name: pg-ha-node1
    hostname: node1
    restart: unless-stopped
    environment:
      PG_HA_NAME: node1
      PG_HA_SCOPE: prod-cluster
      POSTGRES_PASSWORD: "${PG_PASSWORD}"
      PGDATA: /var/lib/postgresql/data
      PG_HA_RAFT_SELF: "node1:2380"
      PG_HA_RAFT_PARTNERS: "node2:2380,node3:2380"
      PG_HA_RAFT_TLS_CERT: /etc/pg-ha/tls/server.crt   # 成员证书，客户端证书默认沿用它
      PG_HA_RAFT_TLS_KEY: /etc/pg-ha/tls/server.key
      PG_HA_RAFT_TLS_CA_CERT: /etc/pg-ha/tls/ca.crt
      PG_HA_LOG_FORMAT: json
      RUST_LOG: "pg_ha=info"
    ports:
      - "5432:5432"
      - "8008:8008"
      - "6432:6432"
      - "6433:6433"
    volumes:
      - node1-raft:/var/lib/pg-ha/raft
      - node1-state:/var/lib/pg-ha/state
      - node1-pgdata:/var/lib/postgresql/data
      - ./docker/tls:/etc/pg-ha/tls:ro
    networks:
      - pg-ha-net
    healthcheck:
      # 镜像里没有 curl（官方 postgres 镜像不带），所以用镜像里的 pg-ha-ctl。明文 REST
      # （本示例未设置 PG_HA_RESTAPI_TLS_CERT）。启用 restapi.tls 后必须改成 HTTPS，
      # 否则健康检查永远失败（主机名要在服务端证书的 SAN 里）：
      #   server-auth TLS: ["CMD", "pg-ha-ctl", "--endpoint", "https://localhost:8008", "--cacert", "/etc/pg-ha/tls/ca.crt", "list"]
      #   mTLS 另加:      "--cert", "/etc/pg-ha/tls/client.crt", "--key", "/etc/pg-ha/tls/client.key"
      test: ["CMD", "pg-ha-ctl", "--endpoint", "http://localhost:8008", "list"]
      interval: 5s
      timeout: 3s
      retries: 3
      start_period: 30s

  node2:
    image: pg-ha:latest
    container_name: pg-ha-node2
    hostname: node2
    restart: unless-stopped
    environment:
      PG_HA_NAME: node2
      PG_HA_SCOPE: prod-cluster
      POSTGRES_PASSWORD: "${PG_PASSWORD}"
      PGDATA: /var/lib/postgresql/data
      PG_HA_RAFT_SELF: "node2:2380"
      PG_HA_RAFT_PARTNERS: "node1:2380,node3:2380"
      PG_HA_RAFT_TLS_CERT: /etc/pg-ha/tls/server.crt   # 成员证书，客户端证书默认沿用它
      PG_HA_RAFT_TLS_KEY: /etc/pg-ha/tls/server.key
      PG_HA_RAFT_TLS_CA_CERT: /etc/pg-ha/tls/ca.crt
      PG_HA_LOG_FORMAT: json
      RUST_LOG: "pg_ha=info"
    ports:
      - "5433:5432"
      - "8009:8008"
      - "6434:6432"
      - "6435:6433"
    volumes:
      - node2-raft:/var/lib/pg-ha/raft
      - node2-state:/var/lib/pg-ha/state
      - node2-pgdata:/var/lib/postgresql/data
      - ./docker/tls:/etc/pg-ha/tls:ro
    networks:
      - pg-ha-net
    healthcheck:
      # 镜像里没有 curl（官方 postgres 镜像不带），所以用镜像里的 pg-ha-ctl。明文 REST
      # （本示例未设置 PG_HA_RESTAPI_TLS_CERT）。启用 restapi.tls 后必须改成 HTTPS，
      # 否则健康检查永远失败（主机名要在服务端证书的 SAN 里）：
      #   server-auth TLS: ["CMD", "pg-ha-ctl", "--endpoint", "https://localhost:8008", "--cacert", "/etc/pg-ha/tls/ca.crt", "list"]
      #   mTLS 另加:      "--cert", "/etc/pg-ha/tls/client.crt", "--key", "/etc/pg-ha/tls/client.key"
      test: ["CMD", "pg-ha-ctl", "--endpoint", "http://localhost:8008", "list"]
      interval: 5s
      timeout: 3s
      retries: 3
      start_period: 30s

  node3:
    image: pg-ha:latest
    container_name: pg-ha-node3
    hostname: node3
    restart: unless-stopped
    environment:
      PG_HA_NAME: node3
      PG_HA_SCOPE: prod-cluster
      POSTGRES_PASSWORD: "${PG_PASSWORD}"
      PGDATA: /var/lib/postgresql/data
      PG_HA_RAFT_SELF: "node3:2380"
      PG_HA_RAFT_PARTNERS: "node1:2380,node2:2380"
      PG_HA_RAFT_TLS_CERT: /etc/pg-ha/tls/server.crt   # 成员证书，客户端证书默认沿用它
      PG_HA_RAFT_TLS_KEY: /etc/pg-ha/tls/server.key
      PG_HA_RAFT_TLS_CA_CERT: /etc/pg-ha/tls/ca.crt
      PG_HA_LOG_FORMAT: json
      RUST_LOG: "pg_ha=info"
    ports:
      - "5434:5432"
      - "8010:8008"
      - "6436:6432"
      - "6437:6433"
    volumes:
      - node3-raft:/var/lib/pg-ha/raft
      - node3-state:/var/lib/pg-ha/state
      - node3-pgdata:/var/lib/postgresql/data
      - ./docker/tls:/etc/pg-ha/tls:ro
    networks:
      - pg-ha-net
    healthcheck:
      # 镜像里没有 curl（官方 postgres 镜像不带），所以用镜像里的 pg-ha-ctl。明文 REST
      # （本示例未设置 PG_HA_RESTAPI_TLS_CERT）。启用 restapi.tls 后必须改成 HTTPS，
      # 否则健康检查永远失败（主机名要在服务端证书的 SAN 里）：
      #   server-auth TLS: ["CMD", "pg-ha-ctl", "--endpoint", "https://localhost:8008", "--cacert", "/etc/pg-ha/tls/ca.crt", "list"]
      #   mTLS 另加:      "--cert", "/etc/pg-ha/tls/client.crt", "--key", "/etc/pg-ha/tls/client.key"
      test: ["CMD", "pg-ha-ctl", "--endpoint", "http://localhost:8008", "list"]
      interval: 5s
      timeout: 3s
      retries: 3
      start_period: 30s

networks:
  pg-ha-net:
    driver: bridge

volumes:
  node1-raft:
  node2-raft:
  node3-raft:
  node1-state:
  node2-state:
  node3-state:
  node1-pgdata:
  node2-pgdata:
  node3-pgdata:
```

启动前先 `make build` 再构建镜像（`docker/Dockerfile` 复制的是已经编好的 Linux 二进制，不会在镜像构建时编译 Rust）：

```bash
export PG_PASSWORD="your-secure-password"
make build
docker compose -f docker-compose.prod.yml build
docker compose -f docker-compose.prod.yml up -d
curl -s http://localhost:8008/cluster | jq .
# 若启用了 restapi.tls，改用：
# curl -s --cacert docker/tls/ca.crt https://localhost:8008/cluster | jq .
# （mTLS 再加 --cert docker/tls/client.crt --key docker/tls/client.key）
```

开发集群直接 `make up`，不要套这份示例。`make down` 会删掉 Raft 和 PGDATA 卷。

### 长时间浸泡测试（soak）

发版前可以用 `tests/e2e/test_soak.sh` 让开发集群连续跑几个小时（例如过夜）。它同时跑一个写入器（经 RW 代理逐条插入，记录每个已确认的 id）、一个读取器（经 RO 代理）和一个双主采样器（每次采样至多一个节点对 `/primary` 返回 200、至多一个 PostgreSQL 可写），并且每次只注入一个随机故障，给集群一个有上限的恢复时间：kill -9 主库或备库的 postmaster、`docker kill` 后再 `docker start`、`docker pause`、对 postmaster 发 SIGSTOP/SIGCONT（长于租约和短于租约两种）、REST 切换、断开主库的 Docker 网络。故障从打乱的袋子里抽取，长时间运行会覆盖每一种。同时周期性采样资源：测试连接在主库上的数量、每个容器里 pg-ha 的 CPU、容器启动时间（用来发现容器被重启；开发集群没有重启策略，`RestartCount` 永远是 0）、各节点自本次运行开始每小时 ERROR 行数（只记录，没有阈值）。

结束时等集群稳定，从最终主库读出所有已确认的 id（读取失败记为 INVALID，不会掩盖已记录的 FAIL；没有最终主库见下）。判定：在 `sync` 或 `quorum` 模式下已确认的 id 缺失（`async` 不保证已确认的提交在 failover 后保留，见下）、任何一次两个节点同时对 `/primary` 返回 200 或两个 PostgreSQL 同时可写（已知限制除外，见下）、某个故障没有在上限内恢复、连接泄漏、CPU 持续打满、读取器最后两分钟没有成功读过一次、故障之后写入器在 `SOAK_WRITE_GAP_MAX`（默认 `SOAK_FAILOVER_BOUND` + 60 秒）内没有恢复确认写入或结束前最后一次确认超过 `SOAK_WRITER_STALE`（默认 60 秒）、除 `docker kill` 故障之外容器被重新启动，都是 FAIL；前提不成立（起点集群不健康、采样为空、已确认 id 太少）是 INVALID，不算通过。按模式区分的规则：

- **已确认 id（`SYNC_MODE`）**：`sync` / `quorum` 下缺失的 id 是 FAIL，并列出 id 和对应的故障。`async` 下缺失的 id 不是 FAIL，单独一行 `expected_async_loss` 报告数量、id 和对应的故障（按确认时间归到当时最近开始的故障）。
- **两个 PostgreSQL 同时可写**：只有同时满足以下条件才记为“已知限制命中”（`known_limitation` 一行写出次数和时间戳，总结论写成 `PASS (with known-limitation hits: N)`），否则是 FAIL：watchdog 关闭（`SOAK_WATCHDOG=off`，默认；REST 不暴露 watchdog 模式，所以用环境变量声明，开启 watchdog 的集群设为 `on`，此时不再有已知限制）；最近的故障是冻结类（`pause_primary`、`pause_replica`、`sigstop_primary_long`、`sigstop_replica_long`），采样发生在该节点解冻之后至多 `SOAK_RESUME_WINDOW` 秒内（默认 5 秒，实测窗口约 0.5 秒）；恰好两个 PostgreSQL 可写，其中之一是刚解冻的节点，且它没有对 `/primary` 返回 200；窗口内没有两个节点同时对 `/primary` 返回 200；窗口内没有一次已确认的写入由刚解冻的节点处理（写入器随每次确认记录 `inet_server_addr()`，对应不上任何节点的也算不通过）。唯一的例外：故障开始之前就已发出、且其 id 在最终主库上的 INSERT 的回复。冻结只是耽误了回复，提交在冻结前已经完成并到达了胜出的节点（写入器记录每条 INSERT 的发出时间）。两个节点同时对 `/primary` 返回 200 永远是 FAIL，冻结窗口之外的双可写也是 FAIL。
- **集群没有主库（已知限制）**：failover 之后 `q` 暂时等于 |V|（`docs/invariants.md` S6），新主库在这个窗口内丢掉租约，集群就没有候选能当选，需要 `pg-ha-ctl recover`（S7）。soak 从 API 快照里识别它，三个条件同时成立才算：`GET /cluster` 里没有 `role` 为 `primary` 的成员、`sync.quorum >= len(sync.voters)`、`election.leaderless_stuck` 为 true。命中时写一行 INFO 检查 `known_limitation_leaderless`（快照名、节点、q、|V|，以及日志里 `Leader lease expired` 和 `DCS write timed out` 的行数），并写入 `leaderless_limitation.tsv`，这样它能和未知故障区分开。总结论写成 `LIMITATION`（不是通过，退出码 4），条件是失败的检查只有它能解释的那几项，而且要在时间上对得上：`fault_recovery`（没有恢复的故障行必须是拍到无主快照的那个故障，即快照时间落在该故障的执行期或恢复等待期内；`final` / `aborted` 快照对应开始时间不晚于快照的最后一个故障，且该故障本身没有在 settle 上限内恢复）、`reader` 和 `writer_available`（中断必须从该故障开始之后才出现，开始得更早的中断算别的问题）、`final_state`、`run_aborted`，以及因为没有最终主库而 INVALID 的 `acked_ids`。只要还有别的 FAIL（例如双主、已确认 id 缺失、早于无主故障的失败故障或读写中断、没有对应无主快照的失败故障行），总结论仍是 FAIL。快照开始时间记在 `snapshots/<名字>/taken.at`。soak 照旧停止，不会自己执行 `pg-ha-ctl recover`。
- **没有最终主库时的 `acked_ids`**：不再是 FAIL。soak 改为只读地比对 replay LSN 最高的备库，并明确标注：没有缺失记为 INFO（不是 PASS，因为这不是对最终主库的检查），有缺失记为 INVALID（没有主库时分不清是丢失还是备库落后），没有任何可读的备库也是 INVALID。
- **API 快照**：运行结束时、运行中止时，以及某个故障没有恢复、在手工撤销故障之前，soak 把每个节点的 `GET /cluster`、`/recovery`（用 `admin:secret`）、`/wal` 存成 JSON，放在结果目录的 `snapshots/<标签>/<节点>.<名称>.json`（标签 `final`、`aborted`、`fault<N>-unhealthy`），同目录的 `<节点>.log_evidence.json` 是该节点日志里 `Leader lease expired` / `DCS write timed out` 的最近 20 行。没有响应的节点存成 `{"unavailable": true}`，不影响其他节点。这样集群删掉之后也能判断一次失败。

过夜运行建议使用 `quorum` 模式（`SYNC_MODE=quorum`）：`async` 下 failover 本来就可能丢掉已确认的提交，只能给出信息，不能当作验收依据。watchdog 关闭时（默认），被冻结的主库（容器 pause、SIGSTOP、虚拟机冻结）在解冻后、pg-ha 发现租约过期并停库之前，有一个很短的窗口（实测约 0.5 秒）仍可写，这是文档化的限制，见 `docs/invariants.md`。

直接运行 `test_soak.sh` 时退出码 0 通过、1 失败、3 INVALID、4 LIMITATION；`run_tests.sh` 会把所有非零退出码变成 1，经过它运行时请看摘要里的结论。摘要写成 Markdown 和 JSON，放在 `SOAK_RESULTS_DIR`（默认 `/tmp/pg-ha-soak`，不能在仓库内）。

```bash
make up
# 8 小时，quorum 模式；种子会打印出来，SOAK_SEED=<种子> 可重复同一串故障
SOAK_DURATION=8h SYNC_MODE=quorum ./tests/e2e/run_tests.sh --no-build --no-setup --no-teardown soak
# 5 节点：先手动启动 docker-compose.5node.yml，再加 SOAK_NODES=5
# 负向对照：向记录的副本里注入缺失的 id、第二个主库、过慢的恢复等缺陷，检查器必须逐项 FAIL，数据太少的副本必须得到 INVALID；另外还验证上面两条按模式区分的规则两个方向都成立（`async` 的丢失不是 FAIL、`quorum` / `sync` 的丢失是 FAIL，已知限制命中，以及每个条件被违反时的 FAIL）；有缺陷没抓到就退出 1，否则按真实运行的结论退出，并单独打印该结论（建议先跑一次）
SOAK_SELFTEST=1 ./tests/e2e/run_tests.sh --no-build --no-setup --no-teardown soak
```

租约 ttl：开发集群默认 ttl 20（entrypoint 的默认值），产品默认值是 30。用默认值做一轮 soak：先 `PG_HA_TTL=30 make up`（`docker-compose.yml` 和 `docker-compose.5node.yml` 把 `PG_HA_TTL` 传给 entrypoint，不设置就是 20），再照常运行 soak。soak 从 `GET /config` 读出 ttl 并写进摘要；“长于租约”的冻结时长 `SOAK_LONG_FREEZE` 默认取 ttl + 15 秒（ttl 20 时 35 秒，ttl 30 时 45 秒），需要时可以显式设置。

其他参数：`SOAK_FAULT_MIN`/`SOAK_FAULT_MAX`（两次故障之间的静默秒数，默认 30/120）、`SOAK_FAULTS`（只跑指定的几种故障，逗号分隔）、`SOAK_FAILOVER_BOUND`（到新主库的上限，默认 90 秒）、`SOAK_SETTLE_BOUND`（故障结束到全部节点健康的上限，默认 300 秒），其余见脚本开头的注释。必须带 `--no-teardown`：否则运行器结束时会执行 `docker compose down -v`，把集群删掉。脚本不在默认测试集里，只能按名字运行。过夜之前，先对每种故障各做一次短跑（例如 `SOAK_DURATION=10m SOAK_FAULTS=partition_primary`），因为采集部分依赖 Docker 环境。容器暂停、断网和被冻结的 postmaster 在冻结期间从宿主机看不到，采样器在这段时间看不到该节点。

---

## 端口说明

| 端口 | 协议 | 方向 | 用途 |
|------|------|------|------|
| 5432 | TCP | 入站 | PostgreSQL 客户端连接（直连） |
| 8008 | HTTP 或 HTTPS | 入站 | REST API（健康检查和只读的 `GET /wal` 无需认证；管理端点（含 quorum 投票的 `POST /vote`）在配置了 `restapi.username` 和 `restapi.password` 时要 Basic Auth）。可配置 `restapi.tls` 启用 HTTPS / mTLS，未配置时为明文 HTTP |
| 2380 | HTTPS（mTLS） | 节点间 | Raft RPC。一律 mTLS，只接受 SAN 匹配集群成员主机的证书。`allow_insecure_raft: true` 时才退回明文 HTTP（仅限开发） |
| 6432 | TCP | 入站 | Proxy RW（路由到 Primary） |
| 6433 | TCP | 入站 | Proxy RO（负载均衡到 Replica） |

**防火墙规则建议：**

```bash
# 客户端访问（从应用层到 pg-ha）
ufw allow 6432/tcp   # Proxy RW
ufw allow 6433/tcp   # Proxy RO
ufw allow 8008/tcp   # API（仅管理网络）

# 集群内通信（节点间）
ufw allow from 10.0.1.0/24 to any port 2380  # Raft RPC（mTLS；不要对外网开放）
ufw allow from 10.0.1.0/24 to any port 5432  # PG 复制
ufw allow from 10.0.1.0/24 to any port 8008  # Proxy 健康检查
```

---

## 安全说明

**Raft 端口 2380 不要在没有 mTLS 的情况下暴露。** 一个能连上 2380 且不受认证约束的对端，可以写入任意 DCS 键（包括 leader 锁）、向 Raft 日志注入条目、用快照整体替换状态、干扰选举。这等于接管整个集群，包括决定谁是主库。因此 Raft RPC 现在强制 mTLS 并校验成员身份（见“TLS 配置”），不再有可选的单向 TLS 或明文默认值。

- 用防火墙只允许集群节点之间访问 2380，即使有 mTLS 也建议如此。
- 每个节点单独一份证书，Raft 使用独立 CA，节点私钥权限 600。
- `allow_insecure_raft: true` 只用于开发和测试，生产配置里出现它就是缺陷：没有 Raft TLS 时，能连到 Raft 端口的任何主机都能绕过 REST 认证直接调用成员变更。
- 升级须知：这是破坏性变更，旧配置需补 `raft.tls`（含 `ca_cert`）和成员证书，并删除 `require_client_cert`，各节点需同时升级（见发布说明）。
