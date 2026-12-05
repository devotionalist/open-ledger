# 异步线程模型（Callback API）

[English](../async-threading.md) | [中文](./async-threading.md)

open-ledger Bookie gRPC 与 OpenKV 相同，采用 **Callback / 异步 reaction** 纪律（`CallbackService` + WorkPool）：接收路径只投递；Journal fsync / 盘 I/O 在工作池；纯内存 RPC 可内联完成；完成后再 Finish RPC。

gRPC C++ 背景：[Callback API Tutorial](https://grpc.io/docs/languages/cpp/callback/)。

## 角色

| 角色 | 谁 | 允许 | 禁止 |
|---|---|---|---|
| **接收 / reaction** | tonic poll（Rust）；gRPC callback CQ（C++ OpenKV） | 解析请求、投递 WorkPool / 运行 cheap RPC、返回 future / reactor | Journal fsync、睡眠、在接收线程同步等下游 RPC |
| **工作池** | 专用 `bookie-write-*` / `bookie-read-*` 线程（openledgerd）；OpenKV `WorkPool` | Journal + ledger I/O、填响应 | 阻塞 reactor |
| **Finish / 回调** | future 完成 → tonic 回包；客户端 `Done` | 发送 status、续跑状态机 | 在接收线程嵌套同步 RPC |

```text
Client Async* / Sync 适配
        │  unary gRPC
        ▼
openledgerd BookieService (tonic async_trait)
  receive → write WorkPool | read WorkPool | cheap 内联 → Finish response
```

## 服务端（`openledgerd`）

- 实现：`crates/openledgerd/src/grpc.rs` — 变更 RPC 经 `react_write` 投递写 [`WorkPool`](../../crates/openledgerd/src/work_pool.rs)；`ReadEntry` / `ReadEntries` 经 `react_read` 走独立读池，避免 journal 等待饿死读。两池均用 `crossbeam_channel`（取任务不共享 `Mutex`）。大小：`--work-pool-write-size` / `--work-pool-read-size`（`0` = 自动 `2×CPU`，最少 4；`--work-pool-size` 为写池别名）。纯内存 RPC（`IsFenced` / `ReadLastConfirmed` / `LastEntryId` / `ListEntries`）走 `react_cheap` 内联。
- 默认监听 `:3181`；日志 `model=callback/async-reaction+work-pool`。
- 热路径禁止在接收线程上同步 stub / 睡眠。
- **优雅关机**：SIGTERM / SIGINT → `serve_with_shutdown` 停接新连接并排空进行中 RPC（最长 `--shutdown-grace-secs`，默认 25）→ `LocalBookie::flush` → 退出。k8s `terminationGracePeriodSeconds` 应大于该值。
- **Group commit**：journal 与 entries 各有独立 flusher 线程——journal 调用方等 ticket；add 路径只把 entries 标脏不等待。journal flusher **合批 append** 再一次 `sync_data`。两者攒到 `--journal-batch-ms` / `--entries-batch-ms`（默认 5）与 `--*-batch-max`（默认 64），约 1ms 静默则提前 flush（`0` delay = 立即 force）。apply+persist 按 **ledger FIFO**（不同 ledger 可并行）；`BookieState` 与 entry FD 缓存按 ledger id **分片**；内存 checkpoint 仍全局有序；盘上 checkpoint / journal GC 等 entries 耐久（flush / 轮转追赶）。读路径复用缓存 FD；force 走 `sync_data`。每个耐久 RPC 等覆盖本条的 **journal** force 后再 Finish。客户端优先 `PipelineWriter` / 异步多 in-flight（`submit` 走共享线程池，`confirm` 等 Qa），才能填满合批窗口。

## Go 客户端（`open-ledger-client-go`）

| 表面 | 用途 |
|---|---|
| `BookieAsync` + `*Async` | Callback API：投递即返回，完成走 `Done` / 类型化回调 |
| `GRPCBookie` | 实现 `BookieAsync`；阻塞 `Bookie` 方法为薄 sync 适配 |
| `SyncBookie` / `NewSyncBookie` | 显式 async→sync |
| `AsyncFromSync` | 把 `MemoryBookie`（或任意 sync `Bookie`）包成 `BookieAsync` |

完成回调内禁止再同步 RPC 或睡眠。

## 对照

| OpenKV / gRPC C++ | open-ledger |
|---|---|
| `CallbackService` + `ServerUnaryReactor` | tonic `async_trait` + 专用 WorkPool + await Finish |
| Client async / reactor `OnDone` | Go `BookieAsync` 回调 |
| Sync stub（仅边缘） | `Bookie` / `SyncBookie` |

Java / TypeScript 在接入 gRPC stub 前仍用进程内 `Bookie`；接入后优先 async stub / `StreamObserver`，同样区分接收与工作路径。
