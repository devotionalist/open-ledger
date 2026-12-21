# 写入路径控制流

> Language: **中文** | [English](../en/write-path.md)

一条耐久变更（`AddEntry`，以及 create / fence 等同一套 `react_write`）从客户端到 ack 的控制流。线程角色见 [async-threading.md](./async-threading.md)；仲裁 / Qa 见 [design.md](./design.md)。

**Ack 边界：** journal 合批 `sync_data` 覆盖本条记录。entries / index force 与 journal GC 在 Finish 之后异步进行。

```mermaid
flowchart TB
  subgraph Client["Client"]
    C1[PipelineWriter / Writer]
    C2[Async AddEntry gRPC]
    C1 --> C2
  end

  subgraph Reactor["openledgerd receive — tonic"]
    R1[BookieService::add_entry]
    R2[react_write]
    R1 --> R2
  end

  subgraph WritePool["bookie-write-*"]
    W1[prepare_add_entry]
    W2[encode OLJ1 + Bytes payload]
    W3[journal.append_submit]
    W4[enqueue wait-pool completer]
    W1 --> W2 --> W3 --> W4
  end

  subgraph JournalFlusher["ol-journal-flush"]
    J1[coalesce pending ≤ batch-ms / max]
    J2[write + fdatasync / io_uring]
    J3[wake tickets / set outcome]
    J1 --> J2 --> J3
  end

  subgraph WaitPool["bookie-wait-*"]
    V1[JournalTicket::wait]
    V2[finish_mutation]
    V3[per-ledger apply + persist]
    V4[entries.mark_dirty]
    V5[ckpt.advance 非阻塞 drain]
    V1 --> V2 --> V3 --> V4 --> V5
  end

  subgraph EntriesFlusher["ol-entries-flush — 异步"]
    E1[coalesce dirty paths]
    E2[fdatasync entries/index 或 shared logs]
    E3[disk ckpt / journal GC]
    E1 --> E2 --> E3
  end

  subgraph Finish["Finish RPC"]
    F1[tonic 回 Ok]
    F2[客户端 Confirm / Qa]
  end

  C2 --> R2
  R2 -->|"投递 prepare"| W1
  W3 -->|"pending + notify"| J1
  W4 -->|"prepare 返回前入队"| V1
  J3 -->|"覆盖本条 offset"| V1
  V5 -->|"journal 已耐久"| F1
  F1 --> F2
  V4 -.->|"不等待 ack"| E1
```

## `react_write` 控制流

`grpc.rs` 里所有耐久 mutate（`AddEntry` / `CreateLedger` / `Fence` / …）都走同一套：reactor 只建 oneshot、投递、await；**不**做 journal I/O。

```mermaid
flowchart TD
  A[react_write] --> B[oneshot tx/rx]
  B --> C[write_pool.run prepare]
  C --> D{prepare 结果}
  D -->|Err| E[tx.send Err]
  D -->|Ok None 幂等无活| F[tx.send Ok]
  D -->|Ok Some pending+ticket| G[wait_pool.spawn]
  G --> H[写池立刻返回]
  H --> I[ticket.wait]
  I --> J[finish_mutation]
  J --> K[tx.send 结果]
  E --> L[reactor await rx]
  F --> L
  K --> L
  L --> M[observe + 映射 Status]
  M --> N[Finish RPC]
```

| 分支 | 含义 | 谁 `tx.send` |
|---|---|---|
| `Err` | prepare 失败（fence / conflict / I/O…） | **写池**立刻回 |
| `Ok(None)` | 幂等无活，无需 journal | **写池**立刻回 |
| `Ok(Some)` | 已 `append_submit` | **等待池**在 wait+finish 后回 |

关键约束（一眼能记）：

1. **`Ok(Some)` 时先 `wait_pool.spawn` 再结束写池任务** — ticket/pending 已交给等待池，写池不跨 `sync_data`。
2. **reactor 先 await 写池 join，再 await `rx`** — prepare 阶段错误马上结束；有 ticket 时等 journal force + finish。
3. **completer 在 prepare 返回前已入队** — RPC cancel 也跑完 wait+finish，避免 journal 已耐久却未 apply/ckpt。

## 步骤

1. **接收** — tonic 解析 unary RPC，进入 `react_write`（reactor 上不做 journal I/O）。
2. **写池 prepare** — 编码 OLJ1（Add payload 保持共享 `Bytes`），`append_submit` 入 journal pending，并在 prepare 返回前把 wait-pool completer 入队。
3. **Journal flusher** — 攒批至 `--journal-batch-ms` / `--journal-batch-max`，一次 write + 耐久同步，唤醒 ticket。状态机见 [journal-force-state.md](./journal-force-state.md)。
4. **等待池** — `JournalTicket::wait`，再 `finish_mutation`：按 ledger FIFO 的 apply + persist、`entries.mark_dirty`、非阻塞 `ckpt.advance`。逐步说明见 [finish-mutation.md](./finish-mutation.md)。
5. **Finish** — RPC 返回 Ok；客户端计入 Qa / Confirm。
6. **Entries flusher（异步）** — 合批 `fdatasync`（先 clone FD；`files` pair 或 `shared-log` 路径）；entries 耐久后再盘上 checkpoint / journal GC。

## 不变量

| 规则 | 原因 |
|---|---|
| 写池线程不跨 `sync_data` 阻塞 | 保持 prepare 吞吐以填满 group commit |
| completer 在 prepare 返回前入队 | cancel 不得留下已耐久却未 finish 的 journal 记录 |
| checkpoint drain 不阻塞等待池线程 | 同一次 force 唤醒的并行 finish 不得 FIFO 死锁 |
| entries force 不在 ack 路径上 | journal 是 WAL 耐久边界 |

## 代码入口

| 部分 | 位置 |
|---|---|
| `react_write` / 工作池 | `crates/openledgerd/src/grpc.rs`、`work_pool.rs` |
| `JournalTicket`、flusher、`finish_mutation` | `journal.rs` / `local_bookie.rs` — [finish-mutation.md](./finish-mutation.md)、[journal-force-state.md](./journal-force-state.md) |
| 耐久写辅助 | `crates/open-ledger/src/durable_io.rs` |
| 帧编码 | `crates/open-ledger/src/journal.rs` |
