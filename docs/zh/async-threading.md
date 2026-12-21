# 异步线程模型（Callback API）

> Language: **中文** | [English](../en/async-threading.md)

open-ledger Bookie gRPC 与 OpenKV 相同，采用 **Callback / 异步 reaction** 纪律（`CallbackService` + WorkPool）：接收路径只投递；Journal fsync / 盘 I/O 在工作池；纯内存 RPC 可内联完成；完成后再 Finish RPC。

写入控制流（prepare → journal force → finish）：[write-path.md](./write-path.md)。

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

- 实现：`crates/openledgerd/src/grpc.rs` — 变更 RPC 经 `react_write`：写池 **prepare**（编码 + journal submit）→ 等待池 **等 ticket**；AddEntry 在 journal 耐久后 Finish，`finish_mutation` 后台执行；create/fence/LAC/delete 仍先 finish 再 Finish。completer 在 prepare 返回前入队，避免取消导致 journal 已耐久却未 finish。写池线程不占用 `sync_data` 窗口。`ReadEntry` / `ReadEntries` 经 `react_read` 走独立读池。池用 `crossbeam_channel`（取任务不共享 `Mutex`）。大小：`--work-pool-write-size` / `--work-pool-read-size`（`0` = 自动）。**进程 OS WorkPool 预算 = `max(2×CPU, 24)`**，写≈等≈`budget/3`、读=剩余；每池硬上限 `⌊budget/3⌋`（至少 2；`--work-pool-size` 为写池别名）。Tokio：`workers=1×CPU`，`max_blocking_threads=2×CPU`。纯内存 RPC（`IsFenced` / `ReadLastConfirmed` / `LastEntryId` / `ListEntries`）走 `react_cheap` 内联。
- 默认监听 `:3181`；日志 `model=callback/async-reaction+work-pool`。
- 热路径禁止在接收线程上同步 stub / 睡眠。
- **优雅关机**：SIGTERM / SIGINT → `serve_with_shutdown` 停接新连接并排空进行中 RPC（最长 `--shutdown-grace-secs`，默认 25）→ `LocalBookie::flush` → 退出。k8s `terminationGracePeriodSeconds` 应大于该值。
- **Group commit**：journal 与 entries 各有独立 flusher 线程——journal 调用方等 ticket；add 路径只把 entries 标脏不等待。journal flusher **把合批拼成一次 write** 再耐久同步（`fdatasync`；Linux 可用 **io_uring** 链接 write+datasync）。每个 flusher 线程持有 thread-local ring。Entries force 对 `files` pair 或 `shared-log` 路径合批 `fdatasync`；先 clone FD 再释放缓存锁。读路径 clone 缓存 FD 后做定位 I/O。两者攒到 `--journal-batch-ms` / `--entries-batch-ms`（默认 5）与 `--*-batch-max`（默认 64），约 1ms 静默则提前 flush（`0` delay = 立即 force）。apply+persist 按 **ledger FIFO**（不同 ledger 可并行）；`BookieState` 与 entry FD 缓存按 ledger id **分片**；FD 缓存是带上限的 LRU（`--ledger-fd-cache-max`，默认 1024，`0` 不限制）；内存 checkpoint 仍全局有序；盘上 checkpoint / journal GC 等 entries 耐久（flush / 轮转追赶）。读路径在未被淘汰前复用缓存 FD。每个耐久 RPC 等覆盖本条的 **journal** force 后再 Finish。客户端优先 `PipelineWriter` 和/或 traffic `--writers=N`，让并发 prepare 填满合批（`submit` 走共享线程池，`confirm` 等 Qa）。Go DialBookie 每 bookie 一条 HTTP/2 连接（keepalive + 1MiB window）；openledgerd 对齐 window/keepalive。Add 的 journal 帧用共享 `Bytes` 挂 payload（编码缓冲不再拷贝 payload）。O_DIRECT 默认关闭；`--o-direct` / `OPENLEDGER_O_DIRECT=1` 打开后走 4 KiB bounce，回放丢掉尾部 `0xFF` 填充。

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
