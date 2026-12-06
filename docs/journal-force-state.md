# `JournalForceState` — journal group commit

[English](./journal-force-state.md) | [中文](./zh-CN/journal-force-state.md)

Shared control plane for OLJ1 **group commit**: coordinates append submitters, the `ol-journal-flush` thread, and waiters (`JournalTicket::wait` / `GroupJournal::force_all`). Lives under `JournalShared.force: Mutex<JournalForceState>`. Offsets are **global** across `journal-{start}.log` segments.

**Code:** `crates/open-ledger/src/journal.rs` (`JournalForceState`, `GroupJournal`, `flush_loop`, `write_and_force_batch`); coalesce helper in `flush_coalesce.rs`.

Parent flows: [write-path.md](./write-path.md), [finish-mutation.md](./finish-mutation.md), [async-threading.md](./async-threading.md).

---

## Role

| Concern | How `JournalForceState` helps |
| --- | --- |
| Decouple submit from fsync | `append_submit` only enqueues; write pool does not block on `sync_data` |
| Batch durability | Flusher coalesces `pending` → one write + one durable sync |
| Ack coverage | Each ticket waits until its record’s global `end_off` is durable |
| Segment layout | `active_start` + `written_off` place bytes; rotate updates `active_start` |
| Shutdown / drain | `kick` + `shutdown` force catch-up then flusher exit |

Invariant (normal success path): `forced_off ≤ written_off`. When `pending` is empty and they are equal, there is no undurable journal data.

---

## Fields

| Field | Meaning |
| --- | --- |
| `written_off` | Logical tip: highest global end assigned/written (including the batch being assembled) |
| `forced_off` | Highest global offset known durable after `sync_data` |
| `active_start` | Global start of the active `journal-{start}.log`; local offset = `global − active_start` |
| `pending` | `JournalAppendReq`s submitted but not yet drained by the flusher |
| `waiters` | Tickets not yet finished `wait` (metrics / accounting; coalesce cap uses **`pending.len()`**) |
| `kick` | Skip `max_delay` on the next coalesce (`force_all` / Drop) |
| `shutdown` | Flusher exits once caught up |
| `last_err` | Sticky batch failure for `force_all` readers |

---

## Who touches it

```mermaid
flowchart LR
  subgraph Producers["Submitters — write pool"]
    AS["append_submit<br/>pending.push / waiters++ / notify"]
  end

  subgraph State["Mutex JournalForceState + Condvar"]
    JFS["written_off / forced_off<br/>active_start / pending<br/>waiters / kick / shutdown / last_err"]
  end

  subgraph Flusher["ol-journal-flush"]
    FL["flush_loop<br/>coalesce → drain<br/>write_and_force_batch<br/>forced_off↑ / wake tickets"]
  end

  subgraph Waiters["Waiters — wait pool / shutdown"]
    TW["JournalTicket::wait<br/>req.outcome; waiters--"]
    FA["force_all<br/>kick; wait forced≥written ∧ pending empty"]
  end

  AS --> JFS
  JFS <--> FL
  FL -->|"outcome + cv"| TW
  JFS <--> FA
  TW --> JFS
```

---

## Workflow

### 1. Submit (no fsync on caller)

```text
append_submit(encoded)
  → JournalAppendReq { outcome: None, … }
  → lock force: pending.push_back, waiters += 1, last_err = None
  → cv.notify (wake flusher)
  → return JournalTicket immediately
```

### 2. Flusher coalesce + one force

```mermaid
flowchart TD
  A[flush_loop] --> B{pending empty?}
  B -->|yes| C[cv.wait]
  C --> B
  B -->|no| D[coalesce_group_commit<br/>max_records / max_delay / quiet ~1ms / kick / shutdown]
  D --> E[drain pending → batch]
  E --> F[Brief force lock: assign global ends<br/>bump written_off; rotate if needed]
  F --> G[Drop force lock]
  G --> H[write_all_and_sync_data — one durable sync]
  H --> I{Ok?}
  I -->|yes| J[forced_off = max written<br/>finish_append_batch Ok ends]
  I -->|no| K[last_err; finish_append_batch Err]
  J --> L[cv.notify_all]
  K --> L
  L --> A
```

**Why coalesce on `pending.len()` not `waiters`:** `waiters` stays high until each `ticket.wait` returns. Capping on waiters during an in-flight sync would force thin batches. Pending length is the true “records not yet written” count.

**Why release `force` across durable I/O:** so a hung `fdatasync` / io_uring path cannot stall every `append_submit` and fill the write WorkPool.

`coalesce_group_commit` (shared with entries) returns early on `kick`, `shutdown`, `max_delay == 0`, or `pending.len() >= max_records`; otherwise waits up to `max_delay`, with an early flush if arrivals go quiet (~1ms).

### 3. Ticket wait (ack durability)

```text
ticket.wait()
  → condvar on req.outcome until Ok(end_off) or Err
  → force.waiters -= 1
  → return end_off → finish_mutation
```

`Drop` on an unwaited ticket also waits, so a durable/enqueued record is not abandoned.

### 4. `force_all` / shutdown

```text
force_all: kick = true → notify → wait until pending empty ∧ forced_off ≥ written_off (or last_err)
Drop:      shutdown = true + kick → flusher drains → join flusher (+ GC thread separately)
```

---

## Offset picture

```text
Global journal byte axis
|------- sealed journal-0.log -------|---- active journal-S.log ----|
0                                    S (= active_start)      written_off
                                                             ▲
                                    forced_off ──────────────┘
                                    (equal when durable catch-up is complete)

pending: reqs still in the queue (not yet in the current write batch)
```

Rotate (`rotate_locked`): `sync_all` the sealed FD, open `journal-{written_off}.log`, set `active_start = written_off`.

---

## Relation to the mutate hot path

| Stage | Interaction with `JournalForceState` |
| --- | --- |
| `prepare` / `append_submit` | Enqueue only; **no** wait on force |
| `JournalTicket::wait` | Blocks until this record is covered by a durable batch |
| `finish_mutation` | Consumes `end_off`; does not normally touch force (unless catch-up elsewhere uses entries `force_all`) |
| Graceful shutdown | `journal.force_all()` then `entries.force_all()` |

Journal **`ticket.wait`** is the usual RPC ack durability wait. `JournalForceState` is the machinery that makes group commit + that wait correct.

---

## Related types

| Type | Role |
| --- | --- |
| `JournalAppendReq` | One frame (prefix + optional payload) + `outcome` / per-req cv |
| `JournalTicket` | Handle returned by submit; `wait` → global `end_off` |
| `JournalBatch` | `max_delay`, `max_records`, `max_segment_bytes` |
| `GroupJournal` | Owns shared state, flusher, GC thread |
| `coalesce_group_commit` | Shared delay/cap/kick helper (journal + entries) |
