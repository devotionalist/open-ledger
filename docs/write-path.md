# Write path control flow

[English](./write-path.md) | [中文](./zh-CN/write-path.md)

How one durable mutate (`AddEntry` and the same `react_write` shape for create / fence / …) moves from client to ack. Threading roles: [async-threading.md](./async-threading.md). Quorum / Qa: [design.md](./design.md).

**Ack boundary:** journal group `sync_data` covers the record. Entries / index force and journal GC run asynchronously after Finish.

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
    V5[ckpt.advance non-blocking drain]
    V1 --> V2 --> V3 --> V4 --> V5
  end

  subgraph EntriesFlusher["ol-entries-flush — async"]
    E1[coalesce dirty paths]
    E2[fdatasync entries/index]
    E3[disk ckpt / journal GC]
    E1 --> E2 --> E3
  end

  subgraph Finish["Finish RPC"]
    F1[tonic Ok]
    F2[client Confirm / Qa]
  end

  C2 --> R2
  R2 -->|"schedule prepare"| W1
  W3 -->|"pending + notify"| J1
  W4 -->|"enqueued before prepare returns"| V1
  J3 -->|"covers this offset"| V1
  V5 -->|"journal durable"| F1
  F1 --> F2
  V4 -.->|"does not block ack"| E1
```

## `react_write` control flow

All durable mutates in `grpc.rs` (`AddEntry` / `CreateLedger` / `Fence` / …) share this shape: the reactor only builds a oneshot, schedules work, and awaits — **no** journal I/O on the receive thread.

```mermaid
flowchart TD
  A[react_write] --> B[oneshot tx/rx]
  B --> C[write_pool.run prepare]
  C --> D{prepare result}
  D -->|Err| E[tx.send Err]
  D -->|Ok None idempotent no-op| F[tx.send Ok]
  D -->|Ok Some pending+ticket| G[wait_pool.spawn]
  G --> H[write pool returns]
  H --> I[ticket.wait]
  I --> J[finish_mutation]
  J --> K[tx.send result]
  E --> L[reactor await rx]
  F --> L
  K --> L
  L --> M[observe + map Status]
  M --> N[Finish RPC]
```

| Branch | Meaning | Who `tx.send`s |
|---|---|---|
| `Err` | prepare failed (fence / conflict / I/O…) | **write pool** immediately |
| `Ok(None)` | idempotent no-op; no journal | **write pool** immediately |
| `Ok(Some)` | already `append_submit` | **wait pool** after wait+finish |

Remember:

1. **On `Ok(Some)`, `wait_pool.spawn` before the write job ends** — ticket/pending owned by the wait pool; write workers never block across `sync_data`.
2. **Reactor awaits write-pool join, then `rx`** — prepare errors finish early; with a ticket, wait for journal force + finish.
3. **Completer is enqueued before prepare returns** — RPC cancel still runs wait+finish so a durable journal record cannot skip apply/ckpt.

## Steps

1. **Receive** — tonic parses the unary RPC and enters `react_write` (no journal I/O on the reactor).
2. **Write pool prepare** — encode OLJ1 (Add payload stays shared `Bytes`), `append_submit`, enqueue the wait-pool completer before prepare returns.
3. **Journal flusher** — coalesce up to `--journal-batch-ms` / `--journal-batch-max`, one write + durable sync, wake tickets. State machine: [journal-force-state.md](./journal-force-state.md).
4. **Wait pool** — `JournalTicket::wait`, then `finish_mutation`: per-ledger FIFO apply + persist, `entries.mark_dirty`, non-blocking `ckpt.advance`. Step detail: [finish-mutation.md](./finish-mutation.md).
5. **Finish** — RPC returns Ok; the client counts toward Qa / Confirm.
6. **Entries flusher (async)** — batch fdatasync; disk checkpoint / journal GC after entries are durable.

## Invariants

| Rule | Why |
|---|---|
| Write workers never block across `sync_data` | Keep prepare throughput for group commit |
| Wait completer enqueued before prepare returns | Cancel must not leave a durable journal record unfinished |
| Checkpoint drain is non-blocking on the wait pool | Parallel finishes from one force batch must not FIFO-deadlock the pool |
| Entries force is off the ack path | Journal is the WAL durability boundary |

## Code map

| Piece | Location |
|---|---|
| `react_write` / pools | `crates/openledgerd/src/grpc.rs`, `work_pool.rs` |
| `JournalTicket`, flusher, `finish_mutation` | `journal.rs` / `local_bookie.rs` — [finish-mutation.md](./finish-mutation.md), [journal-force-state.md](./journal-force-state.md) |
| Durable write helpers | `crates/open-ledger/src/durable_io.rs` |
| Frame encode | `crates/open-ledger/src/journal.rs` |
