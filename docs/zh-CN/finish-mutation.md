# `finish_mutation` 逐步说明

[English](../finish-mutation.md) | [中文](./finish-mutation.md)

在 journal 已耐久（[`JournalTicket::wait`](../../crates/open-ledger/src/journal.rs) → `end_off`）之后、mutate RPC ack 之前，于 **wait 池**上执行的步骤。总览：[write-path.md](./write-path.md)；线程角色：[async-threading.md](./async-threading.md)。

**代码：** `crates/open-ledger/src/local_bookie.rs` 中的 `LocalBookie::finish_mutation`。

**为何 ack 前还要跑：** journal force 保证崩溃可 replay；本函数让**活着的** bookie 能服务该记录（内存 apply + ledger 文件），并推进 checkpoint / GC。

**耐久边界：** ack 的耐久边界是 **journal** `sync_data`。entries/index 合批 force 通常**不**挡 ack（只 `mark_dirty`）。meta 类 mutate 可能在步骤 ② 内 `sync_all`。

---

## 流程

```mermaid
flowchart TB
  IN["输入<br/>PendingMutation.rec / rec_len<br/>end_off ← ticket.wait"] --> S1

  subgraph S1["① 算区间 — 无 I/O"]
    A1["start_off = end_off − rec_len<br/>数据: journal 全局字节区间<br/>[start_off, end_off)"]
  end

  S1 --> S2

  subgraph S2["② FIFO + apply_and_persist"]
    B0["ledger_apply.begin(ledger_id, start_off)<br/>数据: 每 ledger 等待集合<br/>阻塞: 同 ledger 更早 offset 未 end → condvar"]
    B1["state.apply(rec)<br/>数据: 内存 LedgerMem"]
    B2{"rec 类型?"}
    B3["Add: append_entry<br/>数据: entries.bin + index.bin<br/>写: write_all<br/>刷盘: 否"]
    B4["Create / Fence / LAC / Delete<br/>persist_meta / remove<br/>数据: meta.json 等<br/>刷盘: 是 — atomic_write sync_all"]
    B5["ledger_apply.end → 放行同 ledger 下一笔"]
    B0 --> B1 --> B2
    B2 -->|Add| B3 --> B5
    B2 -->|其它| B4 --> B5
  end

  S2 --> S3

  subgraph S3["③ mark_dirty — 仅 Add"]
    C1["entries.mark_dirty(entries_path)<br/>数据: GroupEntries.dirty<br/>刷盘: 否 — 只叫醒 flusher"]
  end

  S3 --> S4

  subgraph S4["④ ckpt.advance"]
    D1["deferred[start_off] = end_off, needs_entries"]
    D2["连续 drain: next_off ← end_off"]
    D3{"非 Add 且<br/>next − disk ≥ 阈值?"}
    D4["write_to → checkpoint 文件<br/>刷盘: 是"]
    D5["Add: needs_entries=true<br/>暂不写盘 ckpt"]
    D1 --> D2 --> D3
    D3 -->|是| D4
    D3 -->|否 / Add| D5
  end

  S4 --> S5

  subgraph S5["⑤ GC / rotate catch-up"]
    E0{"next_off > disk<br/>且 journal.active_start > disk?"}
    E1["entries.force_all<br/>数据: 所有 dirty entries/index<br/>刷盘: 是 — 等 fdatasync"]
    E2["ckpt.write_to(next_off)<br/>刷盘: 是"]
    E3["journal.schedule_gc(disk)<br/>刷盘: 否 — 异步投递"]
    E0 -->|catch-up 慢路径| E1 --> E2 --> E3
    E0 -->|常态| E3
  end

  S5 --> OUT["Ok → oneshot → RPC ack<br/>entries 异步 force 不挡 ack"]
```

---

## 每步：数据与阻塞

| 步 | 操作数据 | 同步等待 / 锁 | **耐久刷盘阻塞？** |
| --- | --- | --- | --- |
| ① 算区间 | `rec_len`、`end_off` → `[start_off, end_off)` | 无 | **否** |
| ② FIFO | `LedgerApplyGate` 每 ledger 的 offset 集合 | 同 ledger 更早未完成时 **condvar** | **否**（只排队） |
| ② `state.apply` | 内存 `LedgerMem` | shard 锁 | **否** |
| ② persist **Add** | `entries.bin` / `index.bin` | FD 锁 + `write_all` | **否**（无 fsync） |
| ② persist **meta** | `meta.json`（atomic tmp→rename） | 文件 I/O | **是**（`sync_all` + 目录） |
| ③ `mark_dirty` | `GroupEntries.dirty` | 短锁 + notify | **否** |
| ④ `ckpt.advance` | `deferred` / `next_off` | `ckpt` 锁 | 一般 **否**；阈值触发时 **是**（`write_to`） |
| ⑤ 常态 GC | `ckpt.disk` → GC 队列 | 短锁 | **否**（`schedule_gc`） |
| ⑤ catch-up | dirty entries + checkpoint 文件 | 等 entries flusher | **是**（`force_all`，可能 `write_to`） |

---

## Add 热路径 vs 慢路径

```text
Add（journal wait 之后的典型 ack 路径）
  ① 算术
  ② 可能 FIFO 等待 → apply 内存 → write_all entries/index （不 fsync）
  ③ mark_dirty
  ④ 插入 deferred / 推进 next_off          （通常不写 ckpt 文件）
  ⑤ schedule_gc(disk)                       （不等待）

仍可能在 finish_mutation 内挡住 ack
  · ② 同 ledger FIFO condvar（排序，非第二道 WAL）
  · ② meta 类: atomic_write sync_all
  · ④ 偶发 checkpoint 重写（非 Add 合批）
  · ⑤ 旋转 catch-up: force_all + write_to
```

进入本函数之前的 journal **`ticket.wait()`** 才是常见的 ack 耐久等待。entries 合批 `fdatasync` 由 `ol-entries-flush` 在 ack 后做，除非步骤 ⑤ catch-up 把它拉到 wait 池线程上。

---

## 相关代码

| 模块 | 位置 |
| --- | --- |
| `finish_mutation` / `apply_and_persist` | `crates/open-ledger/src/local_bookie.rs` |
| `LedgerApplyGate` | `checkpoint.rs` |
| `CheckpointState::advance` / `write_to` | `checkpoint.rs` |
| `GroupEntries::mark_dirty` / `force_all` | `entries.rs` |
| `append_entry` / `atomic_write` | `crates/open-ledger/src/ledger_disk.rs` |
| `react_write` wait 池 completer | `crates/openledgerd/src/grpc.rs` |
