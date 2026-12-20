# pg-ha

[English](README.md)

<p align="center">
  <a href="https://github.com/seraphico/pg-ha/releases"><img alt="版本" src="https://img.shields.io/github/v/release/seraphico/pg-ha?label=release"></a>
  <img alt="PostgreSQL 16 – 18" src="https://img.shields.io/badge/PostgreSQL-16%20%E2%80%93%2018-336791">
  <img alt="Rust 2024 edition" src="https://img.shields.io/badge/Rust-2024%20edition-b7410e">
  <a href="LICENSE"><img alt="License Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
  <a href="https://github.com/seraphico/pg-ha/wiki"><img alt="wiki" src="https://img.shields.io/badge/wiki-GitHub-lightgrey"></a>
</p>
<p align="center">
  <a href="docs/deployment-guide.md">文档</a> ·
  <a href="https://github.com/seraphico/pg-ha/wiki/Quick-Start">快速开始</a> ·
  <a href="https://github.com/seraphico/pg-ha/releases">版本发布</a> ·
  <a href="https://github.com/seraphico/pg-ha/wiki">Wiki</a>
</p>

带内置 Raft 共识和负载均衡的 PostgreSQL 高可用。

## 概述

pg-ha 是用 Rust 写的 PostgreSQL 高可用方案，对标 [Patroni](https://github.com/patroni/patroni) 那类能力：自动故障切换和同步复制，同时去掉 etcd、ZooKeeper、Consul 和 HAProxy。不实现 Patroni 的每一个开关。还没做的缺口列在 TODO 里。

![pg-ha 概览：三个节点各跑 PostgreSQL 和一个 pg-ha 进程，客户端连任意代理，主库停止后集群自动选出新主](docs/assets/architecture.zh.svg)

- **没有 etcd/ZooKeeper/Consul** — 用 [openraft](https://github.com/databendlabs/openraft) 做嵌入式 Raft
- **没有 HAProxy** — 进程内 TCP 代理，带主动健康检查
- **单二进制** — 每个节点一个进程，不依赖外部服务
- **TLS** — Raft RPC（2380）一律是双向 TLS：必须配置 `raft.tls`（`cert` + `key` + `ca_cert`），且只接受 SAN 匹配集群成员主机的证书（明文需显式设置 `allow_insecure_raft: true`，仅限开发）。REST 可选：`restapi.tls` 的 `cert` + `key` 是 HTTPS，再加 `ca_cert` 和 `require_client_cert: true` 才要求客户端证书；省略则 REST 保持明文（默认）。REST 的 Basic Auth 只有在 REST TLS 打开后才在传输中受保护
- **优雅关停** — 排空期间续锁，CHECKPOINT 和停库受 leader 租约限制，PostgreSQL 停掉之后才释放锁

## 文档

| 文档 | 中文 | English |
|------|------|---------|
| 架构 | [架构](docs/pg-ha-architecture.md) | [Architecture](docs/en/pg-ha-architecture.md) |
| 部署 | [部署指南](docs/deployment-guide.md) | [Deployment Guide](docs/en/deployment-guide.md) |
| 运维 | [运维指南](docs/operations-guide.md) | [Operations Guide](docs/en/operations-guide.md) |
| 不变量 | [不变量](docs/invariants.md) | [Invariants](docs/en/invariants.md) |
| 待办 | [待办](docs/TODO.md) | [TODO](docs/en/TODO.md) |

## 架构

每个节点跑一个 `pg-ha` 进程，里面有：

1. **HA Engine** — 周期性决策，负责 failover 和 promote
2. **Raft DCS** — 嵌入式共识，保存选主和集群状态
3. **REST API** — 健康检查（HAProxy 能用的那种）和管理接口
4. **TCP Proxy** — 把读写流量分到对应的 PostgreSQL

## 快速开始

```bash
# 克隆并启动 3 节点开发集群（需要 Docker；先编译 Linux 二进制，默认 PostgreSQL 18）
git clone https://github.com/seraphico/pg-ha.git && cd pg-ha
make up

# 看集群
curl -s http://localhost:8008/cluster | jq .

# 经代理连主库（读写端口）；开发环境密码是 `secret`
psql -h localhost -p 6432 -U postgres

# 停掉集群
make down
```

在真实的 3 节点开发集群上跑出来的效果（录制的输出，PostgreSQL 18）：

![pg-ha 终端演示：集群、读写分离、switchover、quorum 同步复制、kill -9 主库、自动故障转移且已确认写入不丢](docs/assets/demo.zh.svg)


## Workspace

| Crate | 作用 |
|-------|------|
| `pg-ha` | 主程序，把各子系统装在一起 |
| `pg-ha-core` | HA 逻辑、PG 生命周期、集群类型、配置 |
| `pg-ha-dcs` | Raft 状态机、网络、DCS trait |
| `pg-ha-proxy` | 带健康检查的 PostgreSQL TCP 代理 |
| `pg-ha-api` | axum REST：健康检查和管理 |
| `pg-ha-ctl` | 集群管理 CLI |

## 许可证

Apache-2.0
