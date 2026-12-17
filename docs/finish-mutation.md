# `finish_mutation` step by step

[English](./finish-mutation.md) | [中文](./zh-CN/finish-mutation.md)

What happens after journal durability ([`JournalTicket::wait`](../crates/open-ledger/src/journal.rs) → `end_off`), on the **wait pool**. For **AddEntry**, the mutate RPC Finishes after journal wait and this runs in the background; for create/fence/explicit LAC/delete it still runs before Finish. Parent flow: [write-path.md](./write-path.md). Threading: [async-threading.md](./async-threading.md).

**Code:** `LocalBookie::finish_mutation` in `crates/open-ledger/src/local_bookie.rs`.

**Why finish still runs:** journal force means the record survives crash/replay; `finish_mutation` makes the live bookie **serve** it (memory apply + ledger files) and advances checkpoint/GC. AddEntry moves it off the Qa critical path so per-ledger FIFO apply does not cap produce QPS.

**Durability boundary reminder:** ack durability is the **journal** `sync_data`. Entries/index group force is usually **off** the ack path (`mark_dirty` only). Meta mutates may `sync_all` inside step ②.

---

## Flow

```mermaid
flowchart TB
  IN["Inputs<br/>PendingMutation.rec / rec_len<br/>end_off ← ticket.wait"] --> S1

  subgraph S1["① Range — no I/O"]
    A1["start_off = end_off − rec_len<br/>Data: journal global byte range<br/>[start_off, end_off)"]
  end

  S1 --> S2

  subgraph S2["② FIFO + apply_and_persist"]
    B0["ledger_apply.begin(ledger_id, start_off)<br/>Data: per-ledger waiting offsets<br/>Wait: earlier offset not ended → condvar"]
    B1["state.apply(rec)<br/>Data: in-memory LedgerMem"]
    B2{"rec kind?"}
    B3["Add: append_entry<br/>Data: entries.bin + index.bin<br/>Write: write_all<br/>Durable flush: no"]
    B4["Create / Fence / LAC / Delete<br/>persist_meta / remove<br/>Data: meta.json …<br/>Durable flush: yes — atomic_write sync_all"]
    B5["ledger_apply.end — next same-ledger finish"]
    B0 --> B1 --> B2
    B2 -->|Add| B3 --> B5
    B2 -->|other| B4 --> B5
  end

  S2 --> S3

  subgraph S3["③ mark_dirty — Add only"]
    C1["entries.mark_dirty(entries_path)<br/>Data: GroupEntries.dirty<br/>Durable flush: no — wake flusher only"]
  end

  S3 --> S4

  subgraph S4["④ ckpt.advance"]
    D1["deferred[start_off] = end_off, needs_entries"]
    D2["Drain consecutive: next_off ← end_off"]
    D3{"non-Add and<br/>next − disk ≥ threshold?"}
    D4["write_to → checkpoint file<br/>Durable flush: yes"]
    D5["Add: needs_entries=true<br/>skip disk ckpt for now"]
    D1 --> D2 --> D3
    D3 -->|yes| D4
    D3 -->|no / Add| D5
  end

  S4 --> S5

  subgraph S5["⑤ GC / rotate catch-up"]
    E0{"next_off > disk<br/>and journal.active_start > disk?"}
    E1["entries.force_all<br/>Data: all dirty entries/index<br/>Durable flush: yes — wait fdatasync"]
    E2["ckpt.write_to(next_off)<br/>Durable flush: yes"]
    E3["journal.schedule_gc(disk)<br/>Durable flush: no — async enqueue"]
    E0 -->|catch-up slow path| E1 --> E2 --> E3
    E0 -->|common| E3
  end

  S5 --> OUT["Ok → oneshot → RPC ack<br/>async entries force does not block ack"]
```

---

## Per step: data and blocking

| Step | Operates on | Sync wait / lock | **Durable flush blocks?** |
| --- | --- | --- | --- |
| ① Derive range | `rec_len`, `end_off` → `[start_off, end_off)` | none | **No** |
| ② FIFO gate | `LedgerApplyGate` waiting set per ledger | **condvar** if same ledger has an earlier unfinished offset | **No** (queue only) |
| ② `state.apply` | in-memory `LedgerMem` (entries, fence, LAC, …) | shard lock | **No** |
| ② persist **Add** | `entries.bin` / `index.bin` via open FDs | FD cache lock + `write_all` | **No** (no `fsync` / `sync_data`) |
| ② persist **meta** path | `meta.json` (`atomic_write` tmp → rename) | file I/O | **Yes** (`sync_all` + parent dir) |
| ③ `mark_dirty` | `GroupEntries` dirty set | short lock + notify | **No** |
| ④ `ckpt.advance` | `CheckpointState.deferred` / `next_off` | `ckpt` mutex | usually **No**; **Yes** when threshold triggers `write_to` |
| ⑤ common GC | `ckpt.disk` → journal GC queue | short lock | **No** (`schedule_gc`) |
| ⑤ catch-up | dirty entries + checkpoint file | wait entries flusher | **Yes** (`force_all`, maybe `write_to`) |

---

## Hot path (Add) vs slow paths

```text
Add (typical ack path after journal wait)
  ① arithmetic
  ② maybe FIFO wait → apply RAM → write_all entries/index  (no fsync)
  ③ mark_dirty
  ④ insert deferred / bump next_off          (usually no ckpt file write)
  ⑤ schedule_gc(disk)                       (no wait)

May still block ack inside finish_mutation
  · ② same-ledger FIFO condvar (ordering, not disk durability)
  · ② meta mutates: atomic_write sync_all
  · ④ occasional checkpoint rewrite (non-Add coalesce)
  · ⑤ rotate catch-up: force_all + write_to
```

Journal **`ticket.wait()`** (before this function) is the usual ack durability wait. Entries group `fdatasync` runs on `ol-entries-flush` after ack unless step ⑤ catch-up pulls it onto the wait-pool thread.

---

## Related code

| Piece | Location |
| --- | --- |
| `finish_mutation` / `apply_and_persist` | `crates/open-ledger/src/local_bookie.rs` |
| `LedgerApplyGate` | `checkpoint.rs` |
| `CheckpointState::advance` / `write_to` | `checkpoint.rs` |
| `GroupEntries::mark_dirty` / `force_all` | `entries.rs` |
| `append_entry` / `atomic_write` | `crates/open-ledger/src/ledger_disk.rs` |
| `react_write` wait-pool completer | `crates/openledgerd/src/grpc.rs` |
