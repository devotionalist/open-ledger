# open-ledger 设计

> Language: **中文** | [English](../en/design.md)


入口摘要：[architecture.md](./architecture.md)。

本文写 **open-ledger**：一个 Bookie 怎么存 entry，以及 client 如何在多个 Bookie 上完成 quorum 写和尾部恢复。

## 1. 边界

```text
Client（本仓库 client 模块，或外部同语义库）
        │  Bookie API（进程内 / gRPC）
        ▼
Bookie（本仓库）     只存本机 entry 字节、fenced、explicit LAC
Metadata（外部）     E/Qw/Qa、fragment、CLOSED.lastEntryId、master key
```

| 在这里 | 不在这里 |
|---|---|
| Bookie：Journal + ledger storage | Topic、订阅、cursor、ownership |
| 单 bookie 的 add / read / fence / recoveryAdd | 把「本机最大 entryId」当成账本尾部 |
| Quorum 写、fence coverage、recover、优雅 close | Topic 层滚本策略 |
| AutoRecovery（Auditor + ReplicationWorker） | 其它系统的存储协议兼容层 |
| `MemoryBookie`（测试 / 嵌入） | |

本仓库 `client` 模块与 `LocalBookie` / `MemoryBookie` 同进程测试。`openledgerd` 在本地目录上提供 **Callback 模型** gRPC（接收只投递，WorkPool 做盘 I/O；见 [async-threading.md](./async-threading.md)）；`openledger-autorecovery` 以 sidecar 连 Oxia 与本机 bookie。外部 client 实现 `Bookie` / `BookieAsync`，算法不变。

## 2. 复制参数

约束：`E >= Qw >= Qa >= 1`。

| 符号 | 含义 |
|---|---|
| E | 一个 fragment 里的 bookie 数 |
| Qw | 每条 entry 写入的 bookie 数 |
| Qa | 确认前需要的 journal ack 数 |

Entry `i` 的 write set：当前 fragment 的 ensemble 上，从下标 `i % E` 起连续 `Qw` 个 bookie（环状）。因此 `E > Qw` 时，单个 bookie 上的 entryId **有空洞**。Bookie 不要求 `entryId == last + 1`。

Bookie 不知道 E/Qw/Qa，也不保存 ensemble。这些只在 metadata。

## 3. 两套状态

### 3.1 Metadata（权威，不在 Bookie 盘上）

```text
LedgerMeta {
  ledgerId
  E, Qw, Qa
  state: OPEN | IN_RECOVERY | CLOSED
  lastEntryId          // CLOSED 后钉死；空账本为 -1
  fragments[]: { firstEntryId, ensemble[] }
  masterKey
  metaVersion          // CAS
  offloadLocation?     // 可选冷层 URI；仅 CLOSED 有意义（M3 上传）
  createdAtMs?         // orphan GC 老化
  orphanMarked?        // 上层放弃未挂链 Create
}
```

第一个 fragment 的 `firstEntryId` 为 0。换 ensemble 只追加 fragment，`firstEntryId` 必须大于上一段，历史 fragment 不改。

**ledgerId 发号（本仓权威）**：Client 调 [`LedgerMetaStore::allocate_ledger_id`]（`/open-ledger/seq/ledger_id` 单调序列）再写 `LedgerMeta` OPEN——优先 [`create_open_ledger_allocated`]。`OxiaMetaStore` 每次协调 CAS 预留 32 个 id，吸收创建风暴。上游 Broker（如 open-message）**不得**另发冲突号。Create 写 `createdAtMs`；`MarkOrphan` 置 `orphanMarked`。

`MemoryMetaStore` 是测试用的进程内 CAS。生产环境用 Oxia（`OxiaMetaStore`）：`LedgerMeta.meta_version` ↔ Oxia `version_id`。键布局见 `open_ledger::keys`（`/open-ledger/ledgers/{id}`、bookie registry、underreplicated、election、`/open-ledger/idx/by-bookie/{bookie}/{ledger}`）。

### 3.2 Bookie 本地

```text
LedgerLocal {
  masterKey
  fenced: bool
  explicitLac: i64     // 未设置为 -1
  entries: map<entryId, { lac, payload }>
}
```

Bookie 没有 OPEN / CLOSED。CLOSED 只存在于 metadata。Fence 之后普通 add 失败；`recoveryAdd` 仍可写，供读修。

`readLastConfirmed` = `max(explicitLac, 本机最高 entryId 那条 entry 上的 piggyback lac)`。没有 entry 且未设置 explicit LAC 时为 -1。这个值不是本机最高 entryId。

## 4. Bookie API

```text
createLedger(ledgerId, masterKey)
addEntry(ledgerId, entryId, lac, payload, masterKey)
recoveryAdd(ledgerId, entryId, lac, payload, masterKey)
readEntry(ledgerId, entryId)
readEntries(ledgerId, from, max)          // 本机已有的 entry，跳过空洞
listEntries(ledgerId)
fenceLedger(ledgerId, masterKey)
setExplicitLac(ledgerId, lac, masterKey)
readLastConfirmed(ledgerId) -> i64
lastEntryId(ledgerId) -> i64
deleteLedger(ledgerId)
```

规则：

1. `masterKey` 非空。已存在的账本，key 不一致则拒绝。
2. `createLedger` 对相同 key 幂等，且不会把已 fence 的账本重新打开。
3. `fenceLedger` 遇到本机没有的账本时，创建一份 **已经 fence 的空账本**，挡住旧 writer 事后补写。
4. 相同 `(ledgerId, entryId, payload)` 幂等。相同 entryId、不同 payload 是冲突。
5. `lac < -1` 拒绝。
6. `setExplicitLac` 在 fence 之后拒绝。
7. `addEntry` / `recoveryAdd` / `fenceLedger` 返回成功时，对应 journal 记录已经 `fsync`。

## 5. Journal 与 checkpoint

目录：

```text
{data_dir}/
  bookie_id                         # cookie，必须与进程 bookie id 一致
  storage_mode                      # files | shared-log；必须与 --ledger-storage 一致
  journal/journal-{globalStart}.log # BookKeeper 风格分段（旧 journal.log → journal-0.log）
  journal/checkpoint                # u64 小端全局偏移；ledger storage 已覆盖 [0, checkpoint)
  ledgers/{ledgerId}/meta.json      # master_key, fenced, explicit_lac
  # files：
  ledgers/{ledgerId}/entries.bin    # 本机 entry 顺序追加日志，允许空洞
  ledgers/{ledgerId}/index.bin      # OLI1：entryId → entries.bin offset（+ lac）
  # shared-log（默认）：
  index-rocksdb/                    # RocksDB：e/{ledger}/{entry} → log_id|offset|lac
  entrylog/{id}.log                 # OLSL 共享追加日志
```

Journal 记录（小端）：

```text
magic "OLJ1" | body_len u32 | body
body.tag:
  1 create        ledgerId, masterKey
  2 add           recovery 标志, ledgerId, entryId, lac, masterKey, payload
  3 fence         ledgerId, masterKey
  4 explicit LAC  ledgerId, lac, masterKey
  5 delete        ledgerId
```

单条 body 上限 32MiB。文件末尾不完整的记录视为撕裂，打开时截掉。完整头部上的 magic 错误则拒绝打开。checkpoint 必须落在记录边界上，且不能超过 journal 有效长度。

一次成功的变更按这个顺序落盘：

```text
prepare（内存校验）
→ journal 追加 + group fsync   ← ack 耐久边界
→ 按 ledger FIFO 应用并写 ledger 目录（不同 ledger 可并行）：
     create / fence / explicit LAC → 写 meta.json（必要时建空 entries.bin / index.bin）
     add → 向 entries.bin 追加一条 OLE2，并向 index.bin 追加一条 OLI1（此时尚未 fsync）
     delete → 删目录
→ add：调度 entries.bin + index.bin group fsync（不阻塞 ack）
→ 全局有序推进内存 checkpoint 越过该 journal 记录；
  仅在 entries 已耐久后，当相对上次 fsync 的滞后达到约 1 MiB
  （或 flush / 轮转驱动的 GC 追赶，追赶前会先 force entries）时才重写 checkpoint 文件
```

Ack 在 journal force 覆盖本条后即可返回；journal 是 WAL。entries/index 异步追赶，因此 add 延迟是一次 group fsync 而非两次。盘上 checkpoint（以及 journal 段 GC）不得越过 entries/index 尚未 force 的记录——否则 GC 后崩溃可能丢掉只存在于 journal 中的数据。若在 journal fsync 之后、checkpoint 文件尚未追上时崩溃，重启从**盘上** checkpoint 回放（可能更长一段后缀）；add / fence / delete 的回放是幂等的。Delete 会先删掉 `ledgers/{id}`，盘上 checkpoint 仍可能停在该 Delete 之前：打开时只装还在的目录，若后缀里同一 ledger 在下一次 Create 之前还有 Delete，则跳过该 ledger 上缺失目录的 Add / explicit LAC。目录缺失且后缀里没有对应 Delete 时，打开仍失败。打开时回放若需要，允许 **一次性** 重写 `entries.bin` 与 `index.bin`：仅有 offset 的 slot **流式拷贝** 原文件中的 OLE2 字节（不必整库 hydrate）；热路径禁止整 ledger 重写。

**Journal 轮转 + GC（BookKeeper 风格）：** 当活动段达到 `JournalBatch::max_segment_bytes`（默认 **64 MiB**；`0` 关闭）时，bookie 滚动新的 `journal-{globalTip}.log`。段 GC **只看盘上 checkpoint**（不用超前于文件的内存游标）。末端偏移 `<=` 该值的已密封段会被删除。只丢已完全 checkpoint 的字节——它们已在 `ledgers/`。配置：`openledgerd --journal-max-segment-bytes`。

因已 GC 的段前缀被丢弃，wipe `ledgers/` 再只靠剩余 journal 回放，无法重建只存在于已删段中的历史；该区间以 ledger 目录为准。

Journal 与 `entries.bin`（+ `index.bin`）各自做 **group commit**，参数**独立**，且各有 **独立 flusher 线程**。Journal 调用方先 **submit** 再等 [`JournalTicket`](../../crates/open-ledger/src/journal.rs)；gRPC 写池在 submit 与 wait 之间释放线程，便于其他 prepare 填满合批。add 路径只把 entries 标脏，等 journal force 后返回。Journal flusher **把合批拼成一次 write** 再耐久同步（`fdatasync`；Linux 上可用 **io_uring** 链接 `WRITE`+`FSYNC(DATASYNC)`）。每个 flusher 线程持有自己的 ring。Entries force 对 `files` 脏 pair 或 `shared-log` 脏路径同样合批 `fdatasync`（clone FD，同步期间不持缓存锁）。读路径用定位 I/O（`pread`，Linux 可用时走 io_uring Read），同一 FD 上的并发读不再因 seek 串行。两者在有工作后攒到 `max_delay`（默认 **5ms**）或 `max_records`（默认 **64**），若约 1ms 无新到达则提前 flush。`max_delay=0` 则 flusher 就绪即 force（串行延迟最低）。Ack 只等覆盖本条的 **journal** force——这条不能放宽。配置：`JournalBatch` / `EntriesBatch` 与 `openledgerd --journal-batch-ms|max` / `--entries-batch-ms|max`。traffic `--writers=N` 加大 `--journal-batch-max` 可提高 `writes_ok / journal_force`。

**O_DIRECT** 默认关闭。用 `openledgerd --o-direct` 或 `OPENLEDGER_O_DIRECT=1` 打开。打开后 journal、`entries.bin` / `index.bin` 与 shared-log 数据 FD 在 Linux 上走 `O_DIRECT`（macOS 为 `F_NOCACHE`）。OLJ1 / OLE2 / OLSL 变长记录经 4 KiB 对齐 bounce 写入，每次写完把文件截到逻辑长度。回放会截掉 aligned write 与 truncate 之间崩溃留下的 `0xFF` 填充。耐久仍等 `fdatasync`。拒绝 `O_DIRECT` 的文件系统（部分 virtiofs）应保持关闭。

吞吐优先用 **`PipelineWriter`**（或异步多 in-flight）：`submit` 把 write-set 追加投到**共享线程池**后立即返回，`confirm` 再等 Qa。`append_entry` / recoveryAdd 对 Qa **竞速结束**（够 ack 即结论）；ensemble `createLedger`、recovery fence（每个 fragment 达到 write-quorum coverage 即可提前结束）、`readLastConfirmed`、probe 均对 bookie **并行** 联系。单线程 `LedgerWriter` 语义正确，合批只发生在每个 force 窗口内。

Bookie 热路径对内存 ledger 状态按 ledger **分片**，并用**进程级带上限的 LRU** 缓存打开的 `entries.bin` / `index.bin` FD（读路径复用）。缓存锁按 ledger id 分片，上限按整个进程计。默认最多缓存 **1024** 个 ledger（`openledgerd --ledger-fd-cache-max`；`0` = 不限制）。达到上限时关闭一对最久未用的 FD，下次追加或读取再打开。已被淘汰的 pair 在 force 时临时打开、`sync_data` 后关闭，不重新放入缓存。缓存 pair 会先 clone 再释放分片锁，然后 `fdatasync`。打开时对 `entries.bin` 做**流式**撕裂扫描和索引重建（读头并 skip/seek），避免把大 ledger 整文件读进 RAM。journal 段 GC 在后台线程，不挡 mutate ack。`openledgerd` 变更 RPC 走写 WorkPool、读走独立读池；纯内存 RPC 在 reactor 内联完成。AutoRecovery 按地址复用 gRPC channel，并用 `ReadEntries` 批量复制。

`entries.bin` 以 `OLE2` 开头，后面顺序追加 `entryId u64 | lac i64 | len u32 | payload`。同一 `entryId` 可出现多次（例如只更新 lac），加载时后写覆盖先写。末尾撕裂经流式扫描后截断。它不是第二份 WAL：未 checkpoint 后缀的权威耐久仍是 journal；`entries.bin` 是已 checkpoint 的本机 entry 存储，必须顺序写。

`index.bin` 以 `OLI1` 开头，后面是定长 24 字节小端记录 `entryId u64 | offset u64 | lac i64`，`offset` 为对应 OLE2 记录在 `entries.bin` 中的字节偏移。同一 `entryId` 可出现多次，加载时 **后写覆盖**。索引缺失或损坏时，打开会扫描 `entries.bin` 并重建。**LocalBookie** 在耐久追加后只保留 offset（+ lac），读路径用定位 I/O，不在 RAM 中保留全部 payload；**MemoryBookie** 始终保留 payload，不使用索引。

**Ledger 存储模式**（`openledgerd --ledger-storage`，默认 `shared-log`）：

| 模式 | Entry 字节 | 耐久索引 |
|---|---|---|
| `files` | 每 ledger 一份 `entries.bin` | 每 ledger 一份 `index.bin`，加载进 RAM |
| `shared-log` | 共享 `{data_dir}/entrylog/{id}.log`（256 MiB 滚动） | RocksDB `{data_dir}/index-rocksdb` |

首次打开写入 `{data_dir}/storage_mode`。之后打开若 flag 不一致则拒绝。省略 `--ledger-storage` 时：已有 cookie 则沿用 cookie；没有 cookie 但已有 ledger 的目录保持 `files`；空目录 / 新目录用 `shared-log`。对没有 cookie 的 files 目录显式 `--ledger-storage=shared-log` 会拒绝。Bookie gRPC 仍是 `ledgerId + entryId`，open-message 不用改。Journal ack 规则不变。`shared-log` 下 delete 会把仍存活的记录重写进新 log（compaction），避免已删 ledger 继续占共享文件。改写期间旧 log 仍保留；同一进程重载剩余内存槽之后才删旧文件，否则并发读会 `ENOENT`。K8s 默认用 `shared-log`。已有 `files` cookie 的盘不能原地改成共享模式。

## 6. Client

### 6.1 写

单 writer。Metadata 必须是 OPEN。

```text
entryId = next++
并行发给 write set：addEntry(ledgerId, entryId, lac, payload, masterKey)
acks >= Qa  →  该 entry 可确认
否则若任一副本返回 fenced  →  ErrFenced
否则  →  NotEnoughBookies
```

发给 bookie 的 `lac` 是 **写这条之前** 已经确认的最大 entryId，首条为 -1。本条达到 Qa 之后，writer 的 LAC 才变成这条 entryId。

Pipeline 时，LAC 只沿连续前缀前进：entry 3 先达到 Qa，而 2 还没有，则 LAC 停在 1。对外 Receipt 按这个 LAC 释放。

`LedgerWriter` 是简单同步句柄：上一条达到 Qa 才发下一条。吞吐（以及让 bookie journal 合批看到并发 waiter）优先用 **`PipelineWriter`**。更底层也可直接 `append_entry`，再用 `advance_lac` 合并完成集合。

未达 Qa 的 entry 可能已经写进少数 bookie。用相同 payload 重试同一 entryId 是幂等的。

`PipelineWriter`：`submit` 把 entry 记入 pending 并在后台线程发起 write-set 追加；`confirm` 等待 Qa 后再从 pending 去掉。`change_ensemble` **必须**在 pending 为空时、以 `next` 为新 fragment 起点；否则拒绝（BK #4194 / #4924，避免已发往旧 write set 的 entry 被 metadata 挂到新 ensemble）。同步 `LedgerWriter::append` = submit+confirm，天然无此竞态。

### 6.2 换 ensemble

只在 OPEN 下追加 fragment。新 bookie 需要 `createLedger`（相同 key 幂等）。`change_ensemble` 只改 metadata；writer 上的 `ChangeEnsemble` 会顺便在新 ensemble 上 create。

Entry 落在 `firstEntryId <= entryId` 的最后一段 fragment 上。

### 6.3 优雅 close

Writer 停写之后，把 metadata CAS 成 `CLOSED(lastEntryId = writer LAC)`。不 fence bookie。已经 CLOSED 且 `lastEntryId` 相同则幂等；不同则冲突。`IN_RECOVERY` 不能走这条路径，要先 `recover`。

### 6.4 Recover

```text
已是 CLOSED → 返回已有 lastEntryId

CAS OPEN → IN_RECOVERY
对所有 fragment 里出现过的 bookie **并行** 发 fenceLedger
每个 fragment 都要满足 fence coverage，否则停在 IN_RECOVERY

向最后一个 fragment 的 ensemble **并行** 读 readLastConfirmed
  NotFound 视为 LAC = -1，算一次有效响应
  有效响应 >= Qa，取其中最大值 maxLac

从 entryId = maxLac + 1 向前（**fenced recovery read**，BK #2614 / RecoveryReadsFence）：
  先 fence fragment ensemble，再 ReadEntries 合批（跨成员合并）；连续命中用 recoveryAdd（Qa 竞速）修补
  下一条不在 batch 内时：对 write set probe（fenceLedger 再 readEntry）做确定性缺失 / 补读
  有一份完整 entry → recoveryAdd 到 write set，成功数 >= Qa，last = 该 id，继续
  write set 全部明确回答「没有」→ 停止（此时这些副本已 fenced，旧 writer 不能再把「没有」翻成成功 add）
  有 bookie 无响应，且没有任何一份 entry → NotEnoughBookies，不 CLOSED

CAS IN_RECOVERY → CLOSED(lastEntryId = last)
```

Fence coverage：每个 write set 窗口里至少 `(Qw - Qa) + 1` 个 bookie 已经 fence。旧 writer 在每个窗口里最多还能拿到 `Qa - 1` 个有效 ack。Coverage 允许少数副本仍未 fence；向前扫描的 fence-on-read 把这些未覆盖成员也钉死，避免「先答 NoSuchEntry、后被旧 writer 写入」的竞态。

`E = Qw = 3, Qa = 2` 时需要 2 个 fence。`Qa = Qw` 时每个窗口 1 个 fence 就够。`E = 5, Qw = 3, Qa = 2` 时可以缺 1 个 bookie 仍然盖住全部窗口。

向前扫描停在第一个写集上不存在的 entryId。后面即使还有 entry（例如缺了 1，但 5 在某个 bookie 上），也不跨过这个洞。洞后面的字节留在 bookie 上，metadata 的 `lastEntryId` 不包含它们。读者只认 CLOSED 的尾部。

读到的 entry 要补到至少 Qa 个副本才把它算进尾部。补不齐则保持 `IN_RECOVERY`。

并发 recover：CAS 一胜一败。败者看到 CLOSED 就采用对方的 `lastEntryId`。fence 和 recoveryAdd 幂等。

## 7. 故障

| 情况 | 结果 |
|---|---|
| Bookie 在 journal fsync 之后、checkpoint 之前崩溃 | 重启回放 journal，entry 还在 |
| Journal 末尾撕裂 | 截断后按完整记录打开 |
| cookie 与 `--bookie-id` 不一致 | 拒绝打开该目录 |
| 已确认 entry（达到过 Qa） | recover 能从仍存活的副本读到并补齐 |
| 只写到 1 个副本、未达 Qa 就崩溃 | 该 entry 若还能读到，会被读修进 CLOSED 尾部；读不到则截掉。调用方未拿到成功 |
| 旧 writer 在 coverage 达成后继续 add | 凑不齐 Qa，返回 fenced。未 fence 的那一个副本可能留下脏 entry |
| 中间缺 entry、更后面还有字节 | 扫描停在洞上，CLOSED 尾部不含洞后的 entry |
| recover 时 bookie 不够 | metadata 留在 `IN_RECOVERY`，bookie 回来后可重试 |
| 同一 entryId 两份不同 payload | 冲突，recover 失败，不把分叉收成 CLOSED |
| Oxia session 死亡（`session no longer exists`） | 桥线程重建 `OxiaClient` 并重试该请求一次 |

已向调用方确认的 entry，在确认当时至少在 Qa 个 bookie 的 journal 里。Recover 之后，CLOSED 尾部里的每条 entry 至少被 recoveryAdd 到 Qa 个副本。

## 8. 阶段

| 阶段 | 状态 |
|---|---|
| M0 | 本文的 Bookie 语义、journal 回放、进程内 quorum client。已落地 |
| M1 | `openledgerd` Callback gRPC（已落地）；k8s bookie STS |
| M2 | 多进程 ensemble，对换 fragment 做故障注入 |
| M3 | Oxia metadata + AutoRecovery（Auditor / ReplicationWorker sidecar）。集群 gRPC e2e 已覆盖 |

## 9. AutoRecovery（M3）

与 BookKeeper 同构，协调状态全部在 Oxia：

| 组件 | 行为 |
|---|---|
| Bookie registry | 每个 sidecar 写 ephemeral `/open-ledger/bookies/{id}`（含 `state`/`disk_usage_pct`/`isolation`）；Create 只选 Writable；读可含 Readonly |
| Auditor election | ephemeral `/open-ledger/election/auditor`；仅 leader 扫丢 bookie |
| Bookie→ledger 索引 | `/open-ledger/idx/by-bookie/{bookieId}/{ledgerId}`。OM create/CAS/delete 与 OL `OxiaMetaStore` 都维护。Auditor 进程启动后做一次回填，之后只扫索引；空 registry 跳过本轮，不当成全部 bookie 宕 |
| Under-replicated queue | `/open-ledger/underreplicated/{ledgerId}`；`lostBookieRecoveryDelay` 后再处理。Worker 失败或未完成则 `attempts++`，`not_before` 推迟 `min(2^attempts, 60)` 秒 |
| ReplicationWorker | 抢 ephemeral lock，从仍存活的 ensemble 成员 `readEntry`，对本机 bookie `recoveryAdd`，CAS 把 missing 换成 local id。本机 bookie **已有** 的 entry 跳过，不计入字节预算 |
| OPEN 尾段 | 先等 grace，再 fence 再复制；不改 entryId / payload |
| 背压 | `max_tasks_per_tick` 限制每轮任务数；`entry_interval` 节流 `recoveryAdd`；`max_copy_bytes_per_tick` 限制每轮**新写入**的 payload 字节。预算耗尽则留下 task；下一轮从该 worker 本机 bookie 已有前缀之后继续（防 #3408 类风暴） |
| E=1 / 无存活源 | ensemble 没有其它成员可拷。**原地** worker（`local == missing`）在回归 bookie 已持有 CLOSED 尾（或 OPEN 本已在本机）时完成任务。spare worker 无法凭空造出缺失副本，保持 `NotEnoughBookies` |
| E=1 跳过 | `--e1-skip-underreplicated` / `E1_SKIP_UNDERREPLICATED` **默认开启**。Auditor 不为 `E=1` 入队，Worker 丢掉残留的 `E=1` 任务。设为 `false` 可恢复 E=1 入队 / 原地修复。`E > 1` 仍走欠副本修复。原 bookie 带着盘回来，旧数据仍可读；盘永不回来则视为丢失。新流量由上层滚动新 ledger。 |

Worker **只补本机 bookie**（同 Pod）。k8s：Oxia STS×1 + bookie STS×3（每 Pod `openledgerd` + `openledger-autorecovery`）。

M0 允许调用方使用 `E = Qw = Qa = 1`，API 和 metadata 仍然携带 E/Qw/Qa。

## 10. Orphan ledger GC

上层（如 open-message `LedgerIndex`）可能在 `Create` 成功后失败，留下 **从未被引用** 的 ledger。Orphan GC **在 open-ledger**（不在 broker）：

1. **主路径：** [`mark_orphan`] → `orphanMarked=true` → grace（[`DEFAULT_ORPHAN_GRACE_MS`]，1h）后 [`reap_orphans`]：fence ensemble、关 meta、删 bookie 目录、删 meta。AutoRecovery leader 默认每 60s（`--orphan-gc-secs`）跑一轮；先把遗留 `/open-ledger/orphan/{id}` 迁到 LedgerMeta。空 registry 跳过。列举 `ledgers/` / `orphan/` 使用无上界 prefix scan + 前缀过滤，并用 stream 收集，避免 Oxia client 30s 整批超时。每轮打 `orphan GC tick`（listed / reaped / skipped）。单本 get/reap 失败跳过该 id，不堵整轮。
2. **对账路径：** [`reap_orphans`] 传入 **完整** 上层引用 `HashSet`（禁止抽样）：快照中不存在且已过龄的 ledger 可不经 mark 回收。  
3. **默认：** 不把 orphan 回收进 Index；上层重新 Create。  
4. 同代完整 Index 导出中仍列出的 ledger 不得删除。

API：`open_ledger::{mark_orphan, reap_orphans}`。细节见 `open-message/docs/zh/develop/design/22-orphan-gc.md`。
