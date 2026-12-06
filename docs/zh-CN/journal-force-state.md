# `JournalForceState` — journal group commit

[English](../journal-force-state.md) | [中文](./journal-force-state.md)

OLJ1 **合批提交（group commit）** 的共享控制面：协调 append 提交方、`ol-journal-flush` 线程，以及等待方（`JournalTicket::wait` / `GroupJournal::force_all`）。挂在 `JournalShared.force: Mutex<JournalForceState>`。偏移是跨 `journal-{start}.log` 的**全局字节坐标**。

**代码：** `crates/open-ledger/src/journal.rs`（`JournalForceState`、`GroupJournal`、`flush_loop`、`write_and_force_batch`）；合批辅助在 `flush_coalesce.rs`。

总览：[write-path.md](./write-path.md)、[finish-mutation.md](./finish-mutation.md)、[async-threading.md](./async-threading.md)。

---

## 作用

| 诉求 | `JournalForceState` 如何满足 |
| --- | --- |
| 提交与 fsync 解耦 | `append_submit` 只入队；写池不跨 `sync_data` |
| 合批耐久 | flusher 把 `pending` 攒成一批 → 一次写 + 一次耐久同步 |
| Ack 覆盖 | 每张 ticket 等到本条全局 `end_off` 已 durable |
| 分段布局 | `active_start` + `written_off` 定位；rotate 更新 `active_start` |
| 关闭追平 | `kick` + `shutdown` 强制追平后 flusher 退出 |

成功路径不变量：`forced_off ≤ written_off`。`pending` 空且二者相等 → 没有未耐久的 journal 数据。

---

## 字段

| 字段 | 含义 |
| --- | --- |
| `written_off` | 逻辑 tip：已分配/已写的全局末尾（含正在组批的字节） |
| `forced_off` | 已 `sync_data` 的最高全局偏移（耐久水位） |
| `active_start` | 当前 `journal-{start}.log` 的全局起点；本地 offset = `global − active_start` |
| `pending` | 已 submit、尚未被 flusher drain 的 `JournalAppendReq` |
| `waiters` | 尚未 `wait` 完的票数（指标/记账；合批上限看 **`pending.len()`**） |
| `kick` | 下一轮跳过 `max_delay`（`force_all` / Drop） |
| `shutdown` | flusher 追平后退出 |
| `last_err` | 本批失败，供 `force_all` 读取 |

---

## 谁读写

```mermaid
flowchart LR
  subgraph Producers["提交方 — 写池"]
    AS["append_submit<br/>pending.push / waiters++ / notify"]
  end

  subgraph State["Mutex JournalForceState + Condvar"]
    JFS["written_off / forced_off<br/>active_start / pending<br/>waiters / kick / shutdown / last_err"]
  end

  subgraph Flusher["ol-journal-flush"]
    FL["flush_loop<br/>合批 → drain<br/>write_and_force_batch<br/>forced_off↑ / 唤醒 ticket"]
  end

  subgraph Waiters["等待方 — 等待池 / 关闭"]
    TW["JournalTicket::wait<br/>req.outcome；waiters--"]
    FA["force_all<br/>kick；等到 forced≥written 且 pending 空"]
  end

  AS --> JFS
  JFS <--> FL
  FL -->|"outcome + cv"| TW
  JFS <--> FA
  TW --> JFS
```

---

## 工作流程

### 1. Submit（调用方不堵 fsync）

```text
append_submit(encoded)
  → JournalAppendReq { outcome: None, … }
  → 锁 force：pending.push_back，waiters += 1，last_err = None
  → cv.notify（叫醒 flusher）
  → 立刻返回 JournalTicket
```

### 2. Flusher 合批 + 一刷

```mermaid
flowchart TD
  A[flush_loop] --> B{pending 空?}
  B -->|是| C[cv.wait]
  C --> B
  B -->|否| D[coalesce_group_commit<br/>max_records / max_delay / 静默 ~1ms / kick / shutdown]
  D --> E[drain pending → batch]
  E --> F[短暂持 force 锁：算全局 end<br/>推进 written_off；必要时 rotate]
  F --> G[释放 force 锁]
  G --> H[write_all_and_sync_data — 整批一次耐久同步]
  H --> I{成功?}
  I -->|是| J[forced_off = max written<br/>finish_append_batch Ok ends]
  I -->|否| K[last_err；finish_append_batch Err]
  J --> L[cv.notify_all]
  K --> L
  L --> A
```

**为何按 `pending.len()` 合批而不是 `waiters`：** `waiters` 要等到各 `ticket.wait` 返回才减；若按 waiters 封顶，fsync 期间 waiters 居高会把批次切碎。`pending` 长度才是「尚未写出的记录数」。

**为何 write+fdatasync 不握 force 锁：** 避免 hung I/O 堵死所有 `append_submit`、写池堆满。

`coalesce_group_commit`（与 entries 共用）：`kick` / `shutdown` / `max_delay==0` / 达到 `max_records` 立即返回；否则等至多 `max_delay`，到达静默（约 1ms）可提前刷。

### 3. Ticket 等待（ack 耐久）

```text
ticket.wait()
  → 在 req.outcome 上 cv.wait，直到 Ok(end_off) 或 Err
  → force.waiters -= 1
  → 返回 end_off → finish_mutation
```

未 wait 的 ticket 在 `Drop` 时也会 wait，避免已入队记录无人收尾。

### 4. `force_all` / shutdown

```text
force_all：kick = true → notify → 等到 pending 空且 forced_off ≥ written_off（或 last_err）
Drop：     shutdown = true + kick → flusher 追平 → join（GC 线程另行关闭）
```

---

## 偏移示意

```text
全局 journal 字节轴
|------- 已封 journal-0.log -------|---- 活跃 journal-S.log ----|
0                                  S (= active_start)    written_off
                                                         ▲
                                  forced_off ────────────┘
                                  （追平时二者重合）

pending：仍在队列、尚未进入本轮写批的 req
```

Rotate（`rotate_locked`）：对封存 FD `sync_all`，打开 `journal-{written_off}.log`，`active_start = written_off`。

---

## 与 mutate 热路径的关系

| 阶段 | 与 `JournalForceState` |
| --- | --- |
| `prepare` / `append_submit` | 只入队，**不等** force |
| `JournalTicket::wait` | 阻塞直到本条被耐久批次覆盖 |
| `finish_mutation` | 消费 `end_off`；通常不再碰 journal force |
| 优雅关闭 | `journal.force_all()` 再 `entries.force_all()` |

RPC ack 常见的耐久等待就是 journal **`ticket.wait`**；`JournalForceState` 是让合批与这次等待正确的状态机。

---

## 相关类型

| 类型 | 角色 |
| --- | --- |
| `JournalAppendReq` | 一帧（prefix + 可选 payload）+ `outcome` / 每请求 cv |
| `JournalTicket` | submit 返回句柄；`wait` → 全局 `end_off` |
| `JournalBatch` | `max_delay`、`max_records`、`max_segment_bytes` |
| `GroupJournal` | 拥有共享状态、flusher、GC 线程 |
| `coalesce_group_commit` | 共用的延时/上限/kick 辅助（journal + entries） |
