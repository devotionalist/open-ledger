# 测试用例分类

[English](../../deploy/test-taxonomy.md) | [中文](./test-taxonomy.md)

open-ledger 验证的规范分类。矩阵与脚本见 [failure-tests.md](./failure-tests.md)。最近跑批：[results-20261203.md](./results-20261203.md)。

## 分层

| 层 | 流量 | 位置 |
|---|---|---|
| **Host** | 无 | 开发机（`cargo`、本地 `--smoke`） |
| **Cluster** | **一律**先持续 Go append+read 再注障 | Colima k3s `open-ledger`，默认 `E=3,Qw=3,Qa=2` |

## 集群四支柱

| 支柱 | 问题 | ID 前缀 |
|---|---|---|
| **故障 Fault** | 注入进程/网络损伤；存活与耐久信号 | `F*`、`C*` |
| **可用性 Availability** | 负载下仍可用，或有界黑窗后恢复 | `A*` |
| **可恢复性 Recoverability** | 故障后数据/仲裁语义正确 | `R*`、`RC*`、`M3` |
| **性能 Performance** | 负载下吞吐/延迟 | `P*` |

```text
Host:     U* 单测 · S* smoke
Cluster:  故障(F/C) · 可用性(A) · 可恢复性(R/RC/M3) · 性能(P)
          └──────────── 全部带持续 R/W 流量 ────────────┘
```

## Host

### 单测 `U*` — `cargo test --workspace`

| ID | 焦点 |
|---|---|
| U01–U04 | Journal 回放、撕裂尾、cookie、删除 |
| U05–U06 | 内存空洞 / 未知 ledger fence |
| U07–U13 | Client recover / fence / 洞 / coverage |
| U14–U17 | Ensemble / 慢盘 / 分区 / 踢旧成员 |
| U18–U21 | 进程内 AR 补副本 / 预算续传 / E=1 原地收尾 / E=1 跳过（默认开） |

### Smoke `S*` — 本机二进制

| ID | 步骤 |
|---|---|
| S01 | `--smoke` |
| S02 | `--ready` |
| S03 | 错误 `--bookie-id` 打开失败 |

## 故障 `F*` / `C*`（带 R/W）

| ID | 注入 |
|---|---|
| F01 | 基线 Ready + R/W live |
| F02 | 删 `bookie-0` |
| F03 | 删最后一个 ordinal |
| F04 | 连删两个 bookie |
| F05 | PVC cookie 与 ordinal 一致 |
| C06 | 流量中杀 bookie |
| C07 | 单 bookie `tc netem delay` |
| C12 | 单 bookie `iptables` 隔离 |

## 可用性 `A*`（带 R/W）

| ID | 注入 |
|---|---|
| A01 | 滚动重启全部 bookie |
| A02 | 负载下 SIGTERM 排水 |
| A03 | 并发杀 `Qa-1` |
| A04 | 并发杀 `Qw`（愈合后 R/W） |
| A05 | 删 `oxia-0` |
| A06 | 同 bookie 快速删建 ×2 |

记录：流量中断秒数、Pod Ready 时延、注障期 err%。

## 可恢复性 `R*` / `RC*` / `M3`（带 R/W）

| ID | 场景 |
|---|---|
| R01–R06 | Quorum recover integration 矩阵 |
| RC01 | 流量中杀 Pod → 同 ledger 继续 |
| RC02 | 杀 → Recover/fence；另一 ledger 保流量 |
| RC03 | 分区愈合后读校验 |
| RC04 | 短 grace 类崩溃杀 → 可读 |
| RC05 / M3 | AR 换 ensemble + 后台流量 |

标准：Qa 数据愈合后可读；fence 防分叉；不跨洞封尾；成员不足 → `IN_RECOVERY`。

## 性能 `P*`

| ID | 设置 |
|---|---|
| P01 | 稳态 64B |
| P02 | 4KiB payload |
| P03 | 单 bookie +80ms netem |
| P04 | journal/entries 攒批 `5ms/64` vs `0/1` |

采集 append/s、read/s、p50/p99、err%。仅基线（v1 无硬 SLO）。

## ID 索引

| 前缀 | 支柱/层 |
|---|---|
| U | Host 单测 |
| S | Host smoke |
| F | 故障·进程 |
| C | 故障·流量/网络 |
| A | 可用性 |
| R | 可恢复性（integration） |
| RC | 可恢复性（集群+流量） |
| M3 | 可恢复性（AutoRecovery） |
| P | 性能 |

## 脚本（目标）

| 脚本 | ID |
|---|---|
| `cargo test --workspace` | U* |
| `scripts/k8s-smoke.sh` | S* |
| `scripts/k8s-fault.sh` | F*（+R/W） |
| `scripts/k8s-traffic-fault.sh` | C06 |
| `scripts/k8s-netem-fault.sh` | C07、C12 |
| `scripts/k8s-recover-fault.sh` | R*（+R/W） |
| `scripts/k8s-recoverability.sh` | RC* |
| `scripts/k8s-ar-e2e.sh` | M3（+R/W） |
| `scripts/k8s-avail-fault.sh` | A* |
| `scripts/k8s-perf.sh` | P* |
| `scripts/lib/k8s-traffic.sh` | 共用 R/W |
