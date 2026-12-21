# Async threading model (Callback API)

> Language: [中文](../zh/async-threading.md) | **English**

open-ledger Bookie gRPC follows the same **Callback / async reaction** discipline as OpenKV (`CallbackService` + WorkPool): the receive path only schedules work; disk I/O and journal fsync run off the reactor; completion finishes the RPC.

Write-path control flow (prepare → journal force → finish): [write-path.md](./write-path.md).

Official gRPC C++ background: [Callback API Tutorial](https://grpc.io/docs/languages/cpp/callback/).

## Roles

| Role | Who | Allowed | Forbidden |
|---|---|---|---|
| **Receive / reaction** | tonic poll thread (Rust); gRPC callback CQ (C++ OpenKV) | Parse request, post WorkPool / run cheap RPC, return future / reactor | Journal fsync, sleep, sync downstream RPC wait |
| **Work pool** | dedicated `bookie-write-*` / `bookie-read-*` threads (openledgerd); OpenKV `WorkPool` | Journal + ledger I/O, fill response | Blocking the reactor |
| **Finish / callback** | future completion → tonic response; client `Done` callback | Send status, continue state machine | Nested sync RPC on the receive thread |

```text
Client Async* / Sync adapter
        │  unary gRPC
        ▼
openledgerd BookieService (tonic async_trait)
  receive → write WorkPool | read WorkPool | cheap inline → Finish response
```

## Server (`openledgerd`)

- Service: `crates/openledgerd/src/grpc.rs` — mutate RPCs use `react_write`: write-pool **prepare** (encode + journal submit) → wait-pool **ticket wait**; **AddEntry Finishes after journal durability** and runs `finish_mutation` in the background; create/fence/LAC/delete still wait for finish before Finish. Completer is enqueued before prepare returns so cancel cannot skip finish after a durable submit. Write workers are not held across `sync_data`. `ReadEntry` / `ReadEntries` use `react_read` on a separate read pool. Pools use `crossbeam_channel` (no shared `Mutex` on dequeue). Sizes: `--work-pool-write-size` / `--work-pool-read-size` (`0` = auto). **Process OS WorkPool budget = `max(2×CPU, 24)`**, split write≈wait≈`budget/3`, read=remainder; each pool hard-capped at `⌊budget/3⌋` (floor 2; `--work-pool-size` is a write-pool alias). Tokio runtime: `workers=1×CPU`, `max_blocking_threads=2×CPU`. Memory-only RPCs (`IsFenced`, `ReadLastConfirmed`, `LastEntryId`, `ListEntries`) use `react_cheap` inline.
- Listen default `:3181`. Log field `model=callback/async-reaction+work-pool`.
- Hot path must not call blocking stubs or wait on the receive future beyond awaiting the work-pool join.
- **Graceful shutdown**: SIGTERM / SIGINT → `serve_with_shutdown` stops accept and drains in-flight RPCs (up to `--shutdown-grace-secs`, default 25) → `LocalBookie::flush` → exit. Align k8s `terminationGracePeriodSeconds` above this value.
- **Group commit**: journal and entries each use a dedicated flusher thread — journal callers wait on tickets; add paths mark entries dirty without waiting. The journal flusher **coalesces the batch into one write** then durable sync (`fdatasync`; Linux **io_uring** linked write+datasync when available). Each flusher thread keeps a thread-local ring. Entries force batches `fdatasync` for `files` pairs or `shared-log` paths; FDs are cloned and cache locks dropped before the sync. Reads clone a cached FD and use positioned I/O. Both coalesce up to `--journal-batch-ms` / `--entries-batch-ms` (deploy journal **5ms**) and `--*-batch-max` (default 64); a ~1ms quiet pause with no new arrivals flushes early at any waiter count below cap (`0` delay = force immediately). Apply+persist is FIFO **per ledger** (parallel across ledgers); `BookieState` and the entry FD cache are **sharded** by ledger id; the FD cache is a capped LRU (`--ledger-fd-cache-max`, default 1024, `0` unbounded); memory checkpoint advance stays globally ordered; disk checkpoint / journal GC wait until entries are durable (flush / rotate catch-up). Entry/index FDs are reused for reads until evicted. **AddEntry** Finishes after the covering **journal** force; `finish_mutation` is re-queued on the wait pool so the wait worker can take another ticket immediately. Prefer `PipelineWriter` and/or traffic `--writers=N` so concurrent prepares fill the batch (`submit` uses a shared pool; `confirm` joins Qa). Go [DialBookie](https://github.com/devotionalist/open-ledger-client-go) keeps one HTTP/2 conn per bookie (keepalive + 1 MiB windows); openledgerd mirrors window/keepalive. Add journal frames keep payload as shared `Bytes` (no encode-buffer copy). O_DIRECT stays off unless `--o-direct` / `OPENLEDGER_O_DIRECT=1`; when on, writes use a 4 KiB bounce and replay drops a trailing `0xFF` pad.

## Go client (`open-ledger-client-go`)

| Surface | Use |
|---|---|
| `BookieAsync` + `*Async` methods | Callback API: schedule RPC, return immediately; completion on `Done` / typed callbacks |
| `GRPCBookie` | Implements `BookieAsync`; blocking `Bookie` methods are thin sync adapters |
| `SyncBookie` / `NewSyncBookie` | Explicit async→sync adapter |
| `AsyncFromSync` | Wrap `MemoryBookie` (or any sync `Bookie`) as `BookieAsync` |

Do not perform further synchronous RPCs or sleep inside a completion callback.

## Equivalence

| OpenKV / gRPC C++ | open-ledger |
|---|---|
| `CallbackService` + `ServerUnaryReactor` | tonic `async_trait` + dedicated WorkPool + await Finish |
| Client async / reactor `OnDone` | Go `BookieAsync` callbacks |
| Sync stub (edge only) | `Bookie` / `SyncBookie` |

Java / TypeScript clients remain in-process `Bookie` until a gRPC stub lands; then prefer async stubs / `StreamObserver` with the same receive-vs-work split.
