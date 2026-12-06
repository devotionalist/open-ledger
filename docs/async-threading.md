# Async threading model (Callback API)

[English](./async-threading.md) | [中文](./zh-CN/async-threading.md)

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

- Service: `crates/openledgerd/src/grpc.rs` — mutate RPCs use `react_write`: write-pool **prepare** (encode + journal submit) → wait-pool **ticket wait + finish** (apply/persist/ckpt). Completer is enqueued before prepare returns so cancel cannot skip finish after a durable submit. Write workers are not held across `sync_data`. `ReadEntry` / `ReadEntries` use `react_read` on a separate read pool. Pools use `crossbeam_channel` (no shared `Mutex` on dequeue). Sizes: `--work-pool-write-size` / `--work-pool-read-size` (`0` = auto `2×CPU`, min 4; wait pool matches write size; `--work-pool-size` is a write-pool alias). Memory-only RPCs (`IsFenced`, `ReadLastConfirmed`, `LastEntryId`, `ListEntries`) use `react_cheap` inline.
- Listen default `:3181`. Log field `model=callback/async-reaction+work-pool`.
- Hot path must not call blocking stubs or wait on the receive future beyond awaiting the work-pool join.
- **Graceful shutdown**: SIGTERM / SIGINT → `serve_with_shutdown` stops accept and drains in-flight RPCs (up to `--shutdown-grace-secs`, default 25) → `LocalBookie::flush` → exit. Align k8s `terminationGracePeriodSeconds` above this value.
- **Group commit**: journal and entries each use a dedicated flusher thread — journal callers wait on tickets; add paths mark entries dirty without waiting. The journal flusher **coalesces the batch into one write** then durable sync (`fdatasync`; Linux **io_uring** linked write+datasync when available). Entries force batches per-ledger fdatasync the same way. Both coalesce up to `--journal-batch-ms` / `--entries-batch-ms` (default 5) and `--*-batch-max` (default 64), with an early flush after a ~1ms quiet period (`0` delay = force immediately). Apply+persist is FIFO **per ledger** (parallel across ledgers); `BookieState` and the entry FD cache are **sharded** by ledger id; memory checkpoint advance stays globally ordered; disk checkpoint / journal GC wait until entries are durable (flush / rotate catch-up). Entry/index FDs are reused for reads. Each durable RPC waits for the covering **journal** force before Finish. Prefer `PipelineWriter` and/or traffic `--writers=N` so concurrent prepares fill the batch (`submit` uses a shared pool; `confirm` joins Qa). Go [DialBookie](https://github.com/devotionalist/open-ledger-client-go) keeps one HTTP/2 conn per bookie (keepalive + 1 MiB windows); openledgerd mirrors window/keepalive. Add journal frames keep payload as shared `Bytes` (no encode-buffer copy). O_DIRECT is a follow-up (aligned bounce + padding).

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
