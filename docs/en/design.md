# open-ledger Design

> Language: [中文](../zh/design.md) | **English**

Entry summary: [architecture.md](./architecture.md).

This document describes **open-ledger**: how a Bookie stores entries, and how the client completes quorum writes and tail recovery across multiple Bookies.

## 1. Boundaries

```text
Client (this repo's client module, or an external library with the same semantics)
        │  Bookie API (in-process / gRPC)
        ▼
Bookie (this repo)     stores only local entry bytes, fenced, explicit LAC
Metadata (external)    E/Qw/Qa, fragment, CLOSED.lastEntryId, master key
```

| In scope | Out of scope |
|---|---|
| Bookie: Journal + ledger storage | Topic, subscription, cursor, ownership |
| Single-bookie add / read / fence / recoveryAdd | Treating "local max entryId" as the ledger tail |
| Quorum write, fence coverage, recover, graceful close | Topic-layer ledger-rolling policy |
| AutoRecovery (Auditor + ReplicationWorker) | Compatibility layers for other systems' storage protocols |
| `MemoryBookie` (test / embed) | |

This repo's `client` module is tested in-process with `LocalBookie` / `MemoryBookie`. `openledgerd` exposes **Callback-model** gRPC on a local directory (receive schedules WorkPool I/O; see [async-threading.md](./async-threading.md)); `openledger-autorecovery` connects as a sidecar to Oxia and the local bookie. External clients implement `Bookie` / `BookieAsync`; the algorithms stay the same.

## 2. Replication parameters

Constraint: `E >= Qw >= Qa >= 1`.

| Symbol | Meaning |
|---|---|
| E | Number of bookies in a fragment |
| Qw | Number of bookies each entry is written to |
| Qa | Number of journal acks required before confirmation |

Write set for entry `i`: on the current fragment's ensemble, `Qw` consecutive bookies starting at index `i % E` (wrap-around). Therefore when `E > Qw`, entryIds on a single bookie **have holes**. The Bookie does not require `entryId == last + 1`.

The Bookie does not know E/Qw/Qa and does not store the ensemble. Those live only in metadata.

## 3. Two kinds of state

### 3.1 Metadata (authoritative, not on bookie disk)

```text
LedgerMeta {
  ledgerId
  E, Qw, Qa
  state: OPEN | IN_RECOVERY | CLOSED
  lastEntryId          // pinned after CLOSED; -1 for an empty ledger
  fragments[]: { firstEntryId, ensemble[] }
  masterKey
  metaVersion          // CAS
  offloadLocation?     // optional URI; only meaningful when CLOSED (M3 upload)
  createdAtMs?         // for orphan GC aging
  orphanMarked?        // upper layer abandoned unindexed Create
}
```

The first fragment's `firstEntryId` is 0. Changing the ensemble only appends a fragment; `firstEntryId` must be greater than the previous segment's, and historical fragments are not modified.

**ledgerId allocation (authoritative in this repo):** Client calls [`LedgerMetaStore::allocate_ledger_id`] (monotonic sequence at `/open-ledger/seq/ledger_id`) then writes `LedgerMeta` OPEN — prefer [`create_open_ledger_allocated`]. `OxiaMetaStore` reserves ids in batches of 32 per coordination CAS to absorb create storms. Upstream brokers (e.g. open-message) **must not** mint conflicting ids. Create sets `createdAtMs`; `MarkOrphan` sets `orphanMarked`.
`MemoryMetaStore` is an in-process CAS for tests. Production uses Oxia (`OxiaMetaStore`): `LedgerMeta.meta_version` ↔ Oxia's `version_id`. Key layout is in `open_ledger::keys` (`/open-ledger/ledgers/{id}`, bookie registry, underreplicated, election, `/open-ledger/idx/by-bookie/{bookie}/{ledger}`).

### 3.2 Bookie-local

```text
LedgerLocal {
  masterKey
  fenced: bool
  explicitLac: i64     // unset is -1
  entries: map<entryId, { lac, payload }>
}
```

The Bookie has no OPEN / CLOSED. CLOSED exists only in metadata. After fence, ordinary add fails; `recoveryAdd` can still write, for read-repair.

`readLastConfirmed` = `max(explicitLac, piggyback lac on the entry with the highest local entryId)`. If there are no entries and explicit LAC is unset, it is -1. This value is not the local highest entryId.

## 4. Bookie API

```text
createLedger(ledgerId, masterKey)
addEntry(ledgerId, entryId, lac, payload, masterKey)
recoveryAdd(ledgerId, entryId, lac, payload, masterKey)
readEntry(ledgerId, entryId)
readEntries(ledgerId, from, max)          // entries present locally, skipping holes
listEntries(ledgerId)
fenceLedger(ledgerId, masterKey)
setExplicitLac(ledgerId, lac, masterKey)
readLastConfirmed(ledgerId) -> i64
lastEntryId(ledgerId) -> i64
deleteLedger(ledgerId)
```

Rules:

1. `masterKey` must be non-empty. For an existing ledger, a mismatched key is rejected.
2. `createLedger` is idempotent for the same key, and does not reopen an already-fenced ledger.
3. When `fenceLedger` hits a ledger that does not exist locally, it creates an **already-fenced empty ledger**, blocking a late write from an old writer.
4. The same `(ledgerId, entryId, payload)` is idempotent. Same entryId with a different payload is a conflict.
5. `lac < -1` is rejected.
6. `setExplicitLac` is rejected after fence.
7. When `addEntry` / `recoveryAdd` / `fenceLedger` return success, the corresponding journal record has already been `fsync`ed.

## 5. Journal and checkpoint

Directory layout:

```text
{data_dir}/
  bookie_id                         # cookie; must match the process bookie id
  storage_mode                      # files | shared-log; must match --ledger-storage
  journal/journal-{globalStart}.log # BookKeeper-style segments (legacy journal.log → journal-0.log)
  journal/checkpoint                # u64 little-endian global offset; ledger storage covered [0, checkpoint)
  ledgers/{ledgerId}/meta.json      # master_key, fenced, explicit_lac
  # files:
  ledgers/{ledgerId}/entries.bin    # local entry append log in order; holes allowed
  ledgers/{ledgerId}/index.bin      # OLI1: entryId → entries.bin offset (+ lac)
  # shared-log (default):
  index-rocksdb/                    # RocksDB: e/{ledger}/{entry} → log_id|offset|lac
  entrylog/{id}.log                 # OLSL shared append log
```

Journal record (little-endian):

```text
magic "OLJ1" | body_len u32 | body
body.tag:
  1 create        ledgerId, masterKey
  2 add           recovery flag, ledgerId, entryId, lac, masterKey, payload
  3 fence         ledgerId, masterKey
  4 explicit LAC  ledgerId, lac, masterKey
  5 delete        ledgerId
```

Single-body size limit is 32MiB. An incomplete record at end of file is treated as a tear and truncated on open. A bad magic on a complete header refuses open. The checkpoint must fall on a record boundary and must not exceed the journal's valid length.

A successful mutation is persisted in this order:

```text
prepare (in-memory validation)
→ append to journal + group fsync   ← ack durability boundary
→ per-ledger FIFO apply + write ledger directory (parallel across different ledgers):
     create / fence / explicit LAC → write meta.json (create empty entries.bin / index.bin if needed)
     add → append one OLE2 record to entries.bin and one OLI1 record to index.bin (no fsync yet)
     delete → remove the directory
→ for adds: schedule entries.bin + index.bin group fsync (do not block ack)
→ global ordered advance of the in-memory checkpoint past the journal record;
  rewrite the checkpoint file only after entries are durable when lag reaches ~1 MiB
  (or on flush / rotate-driven GC catch-up, which force entries first)
```

Ack returns once the journal force covers the record; journal is the WAL. Entries/index catch up asynchronously so add latency is one group fsync, not two. Disk checkpoint (and thus journal segment GC) must not advance past a record until that ledger’s entries/index force has completed — otherwise a crash after GC could lose data that lived only in the journal. If the process crashes after journal fsync but before the checkpoint file catches up, restart replays from the on-disk checkpoint (possibly a longer suffix); replay of add / fence / delete is idempotent. Delete removes `ledgers/{id}` before the checkpoint file may catch up: open loads only directories that still exist, and skips Add / explicit LAC for a missing ledger when the suffix still has a later Delete for that id before any later Create. A missing directory with no matching Delete in the suffix still fails open. On open, if replay needs it, a **one-shot** rewrite of `entries.bin` and `index.bin` is allowed: offset-only slots **stream-copy** OLE2 bytes from the existing file (no full payload hydrate); the hot path must not rewrite whole ledgers.

**Journal rotate + GC (BookKeeper-style):** when the active segment reaches `JournalBatch::max_segment_bytes` (default **64 MiB**; `0` disables), the bookie rolls a new `journal-{globalTip}.log`. Segment GC uses the **on-disk** checkpoint only (never the ahead-of-file memory cursor). Sealed segments whose end offset is `<=` that value are deleted. Only fully checkpointed bytes are dropped — they already live under `ledgers/`. Configure via `openledgerd --journal-max-segment-bytes`.

Because GC’d segment prefixes are discarded, wiping `ledgers/` and replaying remaining journal files cannot rebuild history that lived only in deleted segments; ledger storage is authoritative for that range.

Journal and `entries.bin` (+ `index.bin`) each use **group commit** with **independent** knobs and each runs a **dedicated flusher thread**. Journal callers **submit** then wait on a [`JournalTicket`](../../crates/open-ledger/src/journal.rs); gRPC write workers release the pool between submit and wait so other prepares can fill the batch. Add paths only mark entries dirty and return after the journal force. The journal flusher **coalesces appends into one write** then durable sync (`fdatasync`; on Linux **io_uring** linked `WRITE`+`FSYNC(DATASYNC)` when the ring is available). Each flusher thread keeps its own ring. Entries force batches `fdatasync` for dirty `files` pairs or `shared-log` paths the same way (cloned FDs; cache locks are dropped across the sync). Reads use positioned I/O (`pread`, Linux io_uring Read when available) so concurrent readers of one FD do not serialize on seek. Both flushers coalesce up to `max_delay` (default **5ms**) or `max_records` (default **64**), and flush early after a ~1ms quiet slice when arrivals pause. `max_delay=0` forces as soon as the flusher runs (lowest serial latency). Ack waits for the covering **journal** force only — that must not be relaxed. Configure via `JournalBatch` / `EntriesBatch` and `openledgerd --journal-batch-ms|max` / `--entries-batch-ms|max`. Traffic `--writers=N` plus larger `--journal-batch-max` raises `writes_ok / journal_force`.

**O_DIRECT** is off by default. Enable with `openledgerd --o-direct` or `OPENLEDGER_O_DIRECT=1`. Journal, `entries.bin` / `index.bin`, and shared-log data FDs then use Linux `O_DIRECT` (macOS `F_NOCACHE`). Variable-length OLJ1 / OLE2 / OLSL records go through a 4 KiB-aligned bounce buffer; after each write the file is truncated to the logical length. Replay truncates a trailing `0xFF` pad left by a crash between the aligned write and that truncate. Durability still waits for `fdatasync`. Leave the switch off on filesystems that reject `O_DIRECT` (some virtiofs mounts).

Prefer **`PipelineWriter`** (or async clients with multiple in-flight adds) so a single writer can fill batches; `submit` schedules the write-set append on a **shared worker pool**, and `confirm` joins Qa. Quorum `append_entry` / recoveryAdd **race** for Qa (conclude once enough acks arrive); ensemble `createLedger`, recovery fence (early-exit once every fragment has write-quorum coverage), `readLastConfirmed`, and probes contact bookies **in parallel**. One-at-a-time `LedgerWriter` is correct but coalesces only within each force window.

Bookie hot path shards in-memory ledger state and keeps a **process-wide capped LRU** of open `entries.bin` / `index.bin` FDs (also used for positioned reads). Cache locks are sharded by ledger id; the cap itself is global. Default cap is **1024** ledgers (`openledgerd --ledger-fd-cache-max`; `0` = unbounded). When the cap is reached, one least-recently used pair closes; the next append or read reopens it. Force of an evicted pair opens, `sync_data`s, and closes without putting it back in the cache. Cached pairs are cloned and shard locks released before `fdatasync`. On open, torn-tail scan and index rebuild **stream** `entries.bin` (headers plus skip/seek) so a large ledger is not loaded whole into RAM. Journal segment GC runs on a background thread off the mutate ack path. `openledgerd` runs mutate RPCs on a write WorkPool and reads on a separate read pool; memory-only RPCs finish on the reactor. AutoRecovery keeps one gRPC channel per bookie address and copies with `ReadEntries` batches.

`entries.bin` starts with `OLE2`, then appends in order `entryId u64 | lac i64 | len u32 | payload`. The same `entryId` may appear multiple times (e.g. lac-only updates); on load, later writes override earlier ones. A tear at the end is truncated after a streaming scan. It is not a second WAL: durable authority for the uncheckpointed suffix remains the journal; `entries.bin` is checkpointed local entry storage and must be written sequentially.

`index.bin` starts with `OLI1`, then fixed 24-byte little-endian records `entryId u64 | offset u64 | lac i64`, where `offset` is the byte offset of the matching OLE2 record in `entries.bin`. Same `entryId` may appear more than once; **last record wins** on load. If the index is missing or corrupt, open scans `entries.bin` and rebuilds it. **LocalBookie** keeps offset (+ lac) in memory after a durable add and reads with positioned I/O; it does not retain every payload in RAM. **MemoryBookie** keeps full payloads and does not use the index.

**Ledger storage modes** (`openledgerd --ledger-storage`, default `shared-log`):

| Mode | Entry bytes | Durable index |
|---|---|---|
| `files` | Per-ledger `entries.bin` | Per-ledger `index.bin`, loaded into RAM |
| `shared-log` | Shared `{data_dir}/entrylog/{id}.log` (roll at 256 MiB) | RocksDB `{data_dir}/index-rocksdb` |

The mode is written to `{data_dir}/storage_mode` on first open. Later opens refuse a mismatched flag. When `--ledger-storage` is omitted, open keeps an existing cookie; cookie-less directories that already have ledgers stay `files`; empty / new directories use `shared-log`. An explicit `--ledger-storage=shared-log` on a cookie-less files directory is refused. Bookie gRPC stays `ledgerId + entryId`; open-message does not change. Journal ack rules are unchanged. In `shared-log`, delete rewrites live records into a new log (compaction) so dropped ledgers do not keep occupying the shared files. Old logs stay readable during that rewrite; the same process reloads remaining in-memory slots and only then removes the old files, otherwise concurrent reads return `ENOENT`. Default k8s deploy uses `shared-log`. A disk with a `files` cookie cannot be opened as shared-log in place.

## 6. Client

### 6.1 Writes

Single writer. Metadata must be OPEN.

```text
entryId = next++
send in parallel to the write set: addEntry(ledgerId, entryId, lac, payload, masterKey)
acks >= Qa  →  this entry can be confirmed
else if any replica returns fenced  →  ErrFenced
else  →  NotEnoughBookies
```

The `lac` sent to bookies is the largest entryId **already confirmed before writing this entry**; the first entry uses -1. Only after this entry reaches Qa does the writer's LAC become this entryId.

Under pipelining, LAC advances only along a contiguous prefix: if entry 3 reaches Qa first while 2 has not, LAC stays at 1. External Receipts are released according to that LAC.

`LedgerWriter` is the simple sync handle: the next entry is sent only after the previous reaches Qa. Prefer **`PipelineWriter`** for throughput (and so bookie journal group commit sees concurrent waiters). Lower-level pipelining can also call `append_entry` and merge completions with `advance_lac`.

Entries that did not reach Qa may already be written on a minority of bookies. Retrying the same entryId with the same payload is idempotent.

`PipelineWriter`: `submit` records the entry as pending and starts the write-set append on a background thread; `confirm` joins Qa then removes it from pending. `change_ensemble` **must** run when pending is empty, with `next` as the new fragment start; otherwise it is rejected (BK #4194 / #4924, avoiding entries already sent to the old write set being hung onto a new ensemble in metadata). Synchronous `LedgerWriter::append` = submit+confirm, so it has no such race by nature.

### 6.2 Ensemble change

Append a fragment only while OPEN. New bookies need `createLedger` (idempotent for the same key). `change_ensemble` only updates metadata; `ChangeEnsemble` on the writer also creates on the new ensemble.

An entry lands on the last fragment whose `firstEntryId <= entryId`.

### 6.3 Graceful close

After the writer stops writing, CAS metadata to `CLOSED(lastEntryId = writer LAC)`. Do not fence bookies. Already CLOSED with the same `lastEntryId` is idempotent; a different value is a conflict. `IN_RECOVERY` cannot take this path; call `recover` first.

### 6.4 Recover

```text
already CLOSED → return the existing lastEntryId

CAS OPEN → IN_RECOVERY
send fenceLedger in parallel to every bookie that appears in any fragment
every fragment must satisfy fence coverage; otherwise stay in IN_RECOVERY

read readLastConfirmed in parallel from the last fragment's ensemble
  NotFound is treated as LAC = -1, counting as one valid response
  if valid responses >= Qa, take the maximum among them as maxLac

from entryId = maxLac + 1 forward (**fenced recovery read**, BK #2614 / RecoveryReadsFence):
  fence the fragment ensemble, then ReadEntries batches (merged across members); repair contiguous hits with recoveryAdd (Qa race)
  when the next id is not in the batch: probe the write set (fenceLedger then readEntry) for a definitive miss / late hit
  if one complete entry exists → recoveryAdd to the write set; if successes >= Qa, last = that id, continue
  if the entire write set explicitly answers "missing" → stop (those replicas are already fenced, so an old writer cannot flip "missing" into a successful add)
  if some bookie does not respond and no copy of the entry exists → NotEnoughBookies, do not CLOSED

CAS IN_RECOVERY → CLOSED(lastEntryId = last)
```

Fence coverage: at least `(Qw - Qa) + 1` bookies in each write-set window are already fenced. An old writer can still get at most `Qa - 1` valid acks in each window. Coverage allows a minority of replicas to remain unfenced; fence-on-read during the forward scan also pins those uncovered members, avoiding the race of "answer NoSuchEntry first, then get written by an old writer."

For `E = Qw = 3, Qa = 2`, 2 fences are required. When `Qa = Qw`, 1 fence per window is enough. For `E = 5, Qw = 3, Qa = 2`, one missing bookie can still cover all windows.

The forward scan stops at the first entryId that does not exist on the write set. Even if later entries exist (e.g. 1 is missing but 5 is on some bookie), it does not skip over that hole. Bytes after the hole remain on bookies; metadata `lastEntryId` does not include them. Readers only trust the CLOSED tail.

A read entry must be repaired to at least Qa replicas before it counts in the tail. If repair cannot reach Qa, stay in `IN_RECOVERY`.

Concurrent recover: CAS, one wins and one loses. The loser seeing CLOSED adopts the other's `lastEntryId`. fence and recoveryAdd are idempotent.

## 7. Failures

| Situation | Outcome |
|---|---|
| Bookie crashes after journal fsync, before checkpoint | Restart replays the journal; the entry is still there |
| Tear at end of journal | Truncate, then open on complete records |
| cookie mismatches `--bookie-id` | Refuse to open that directory |
| Confirmed entry (once reached Qa) | recover can read it from surviving replicas and repair |
| Written to only 1 replica, crash before Qa | If that entry can still be read, it is repaired into the CLOSED tail; otherwise it is truncated. The caller never got success |
| Old writer keeps adding after coverage is met | Cannot gather Qa; returns fenced. The one unfenced replica may retain a dirty entry |
| A hole in the middle, with later bytes present | Scan stops at the hole; CLOSED tail excludes entries after the hole |
| Not enough bookies during recover | Metadata stays `IN_RECOVERY`; retry when bookies return |
| Same entryId, two different payloads | Conflict; recover fails; do not close a fork as CLOSED |
| Oxia session death (`session no longer exists`) | Bridge thread rebuilds `OxiaClient` and retries that request once |

Entries confirmed to the caller were, at confirmation time, in at least Qa bookies' journals. After recover, every entry in the CLOSED tail has been recoveryAdd'ed to at least Qa replicas.

## 8. Milestones

| Milestone | Status |
|---|---|
| M0 | Bookie semantics in this doc, journal replay, in-process quorum client. Done |
| M1 | gRPC for `openledgerd` (done); k8s bookie STS |
| M2 | Multi-process ensemble; fault injection on fragment changes |
| M3 | Oxia metadata + AutoRecovery (Auditor / ReplicationWorker sidecar). Cluster gRPC e2e covered |

## 9. AutoRecovery (M3)

Isomorphic to BookKeeper; all coordination state lives in Oxia:

| Component | Behavior |
|---|---|
| Bookie registry | Each sidecar writes ephemeral `/open-ledger/bookies/{id}` JSON: `bookie_id`, `address`, `state` (`Writable`/`Readonly`), optional `disk_*_bytes`, `isolation_groups[]`. Disk watermark / `--readonly` flips state; empty isolation = all groups. |
| Auditor election | ephemeral `/open-ledger/election/auditor`; only the leader scans for lost bookies |
| Bookie→ledger index | `/open-ledger/idx/by-bookie/{bookieId}/{ledgerId}` maintained by OM create/CAS/delete and by OL `OxiaMetaStore`. After one backfill at process start, Auditor scans the index only. An empty registry skips the tick and is not treated as every bookie dying |
| Under-replicated queue | `/open-ledger/underreplicated/{ledgerId}`; process after `lostBookieRecoveryDelay`. On worker failure or incomplete copy, `attempts++` and `not_before` is delayed by `min(2^attempts, 60)` seconds |
| ReplicationWorker | Grab ephemeral lock, `readEntry` from surviving ensemble members, `recoveryAdd` to the local bookie, CAS replace missing with local id. Entries already on the **local** bookie are skipped and do not consume the byte budget. |
| OPEN tail segment | Wait for grace first, then fence, then replicate; do not change entryId / payload |
| Backpressure | `max_tasks_per_tick` caps tasks per round; `entry_interval` throttles `recoveryAdd`; `max_copy_bytes_per_tick` caps **new** payload bytes copied per round. When the budget is exhausted, leave the task; the next tick resumes after the prefix already stored on that worker's bookie (prevents #3408-class storms). |
| E=1 / no surviving source | There is no other ensemble member to copy from. The **in-place** worker (`local == missing`) completes the task when the returned bookie already holds the CLOSED tail (or the OPEN ledger exists locally). A spare worker cannot invent the missing replica and leaves `NotEnoughBookies`. |
| E=1 skip | `--e1-skip-underreplicated` / `E1_SKIP_UNDERREPLICATED` is **on by default**. Auditor does not enqueue `E=1` ledgers and Worker drops leftover `E=1` tasks. Set the flag to `false` to restore E=1 enqueue / in-place repair. `E > 1` always rereplicates. If the original bookie later returns with disk, old data is still readable there; a disk that never returns is lost. Upper layers roll a new ledger for new traffic. |

The Worker **only repairs the local bookie** (same Pod). k8s: Oxia STS×1 + bookie STS×3 (each Pod runs `openledgerd` + `openledger-autorecovery`).

M0 allows callers to use `E = Qw = Qa = 1`; the API and metadata still carry E/Qw/Qa.

## 10. Orphan ledger GC

Upper layers (e.g. open-message `LedgerIndex`) may fail after `Create` succeeds, leaving a ledger in OL Metadata that is **never referenced**. Orphan GC lives **in open-ledger** (not the broker):

1. **Primary path:** [`mark_orphan`] → `orphanMarked=true` → after grace ([`DEFAULT_ORPHAN_GRACE_MS`], 1h) [`reap_orphans`] fences ensembles, closes meta, deletes bookie dirs, drops meta. The AutoRecovery leader runs a pass every 60s by default (`--orphan-gc-secs`) and first migrates leftover `/open-ledger/orphan/{id}` keys onto LedgerMeta. An empty registry skips the tick. Listing `ledgers/` / `orphan/` uses an unbounded prefix scan plus prefix filter, and collects via stream so the Oxia client 30s bulk timeout cannot drop the pass. Each tick logs `orphan GC tick` (`listed` / `reaped` / `skipped`). A single get/reap failure skips that id and does not stall the tick.
2. **Reconciliation path:** [`reap_orphans`] with a **complete** upper-layer reference `HashSet` (no sampling): aged ledgers absent from the snapshot may be reaped without a prior mark.  
3. **Default:** do **not** reclaim orphans back into an Index; upper layer Creates a new ledger.  
4. Never delete a ledger still listed in a same-generation full Index export.

API: `open_ledger::{mark_orphan, reap_orphans}`. Detail: `open-message/docs/en/develop/design/22-orphan-gc.md`.
