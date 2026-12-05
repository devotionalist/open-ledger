# Async threading model (Callback API)

[English](./async-threading.md) | [中文](./zh-CN/async-threading.md)

open-ledger Bookie gRPC follows the same **Callback / async reaction** discipline as OpenKV (`CallbackService` + WorkPool): the receive path only schedules work; disk I/O and journal fsync run off the reactor; completion finishes the RPC.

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

- Service: `crates/openledgerd/src/grpc.rs` — mutate RPCs use `react_write` on a write [`WorkPool`](../crates/openledgerd/src/work_pool.rs); `ReadEntry` / `ReadEntries` use `react_read` on a separate read pool so journal waiters cannot starve readers. Both pools use `crossbeam_channel` (no shared `Mutex` on dequeue). Sizes: `--work-pool-write-size` / `--work-pool-read-size` (`0` = auto `2×CPU`, min 4; `--work-pool-size` is a write-pool alias). Memory-only RPCs (`IsFenced`, `ReadLastConfirmed`, `LastEntryId`, `ListEntries`) use `react_cheap` inline.
- Listen default `:3181`. Log field `model=callback/async-reaction+work-pool`.
- Hot path must not call blocking stubs or wait on the receive future beyond awaiting the work-pool join.
- **Graceful shutdown**: SIGTERM / SIGINT → `serve_with_shutdown` stops accept and drains in-flight RPCs (up to `--shutdown-grace-secs`, default 25) → `LocalBookie::flush` → exit. Align k8s `terminationGracePeriodSeconds` above this value.
- **Group commit**: journal and entries each use a dedicated flusher thread — journal callers wait on tickets; add paths mark entries dirty without waiting. The journal flusher **batches appends** then one `sync_data`. Both coalesce up to `--journal-batch-ms` / `--entries-batch-ms` (default 5) and `--*-batch-max` (default 64), with an early flush after a ~1ms quiet period (`0` delay = force immediately). Apply+persist is FIFO **per ledger** (parallel across ledgers); `BookieState` and the entry FD cache are **sharded** by ledger id; memory checkpoint advance stays globally ordered; disk checkpoint / journal GC wait until entries are durable (flush / rotate catch-up). Entry/index FDs are reused for reads; forces use `sync_data`. Each durable RPC waits for the covering **journal** force before Finish. Prefer `PipelineWriter` / async clients so one writer can fill batches (`submit` uses a shared pool; `confirm` joins Qa).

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
