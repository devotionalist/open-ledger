# open-ledger

Rust **primary store** for [open-message](../open-message): BookKeeper-style ledgers with **Journal (WAL) + ledger storage**.

Broker / Metadata / subscriptions stay in open-message. This repo is only the **Bookie / LedgerStore** role — no topic concept, only `ledgerId + entryId`.

## Design alignment

| open-message | open-ledger |
|---|---|
| `LedgerStore` API | `open_ledger::LedgerStore` trait |
| Journal before Receipt | `Append` fsyncs Journal before `Ok` |
| E / Qw / Qa | `Quorum { e, qw, qa }` |
| Fence + Recover | `fence` / `recover` |
| Metadata holds LedgerMeta/Index | **Not** stored here (cluster meta is open-message / OpenKV) |

Canonical design: `open-message/docs/design/01-ledger.md`, `17-storage-vs-bookkeeper.md`.

## Crates

| Crate | Role |
|---|---|
| `open-ledger` | Library: types, `MemoryBookie`, `LocalBookie`, in-process quorum client |
| `open-ledger-oxia` | Oxia / OpenKV coordination, Auditor, Worker |
| `openledgerd` | Bookie process: Callback gRPC `:3181` (write / wait / read WorkPools) |
| `openledger-autorecovery` | AutoRecovery sidecar (`:3183`) |
| `openledger-admin` | Cluster UI + gauges (`:8080`) |

[中文 README](README.zh-CN.md) has the fuller capability / deploy / client-repo map.

## Quick start

```bash
cargo test -p open-ledger
cargo run -p openledgerd -- --data-dir /tmp/ol-data --bookie-id bookie-0 --smoke
```

## Layout (LocalBookie)

```text
{data_dir}/
  bookie_id
  journal/journal-{start}.log   # segmented WAL (BK-style)
  journal/checkpoint
  ledgers/{ledgerId}/meta.json
  ledgers/{ledgerId}/entries.bin   # OLE2 payloads
  ledgers/{ledgerId}/index.bin     # OLI1 entryId → offset (+ lac)
```

## Documentation

English defaults under [`docs/`](docs/); Chinese mirrors under [`docs/zh-CN/`](docs/zh-CN/).

| Doc | Contents |
|---|---|
| [docs/architecture.md](docs/architecture.md) | Boundaries, repo map, invariants |
| [docs/design.md](docs/design.md) | E/Qw/Qa, Bookie API, recover, AutoRecovery |
| [docs/async-threading.md](docs/async-threading.md) | Callback gRPC + WorkPools (write / wait / read) |
| [docs/write-path.md](docs/write-path.md) | Write-path control flow (prepare → journal force → finish) |
| [docs/finish-mutation.md](docs/finish-mutation.md) | `finish_mutation` steps, data touched, flush blocking |
| [docs/journal-force-state.md](docs/journal-force-state.md) | `JournalForceState` group-commit control plane |
| [docs/development.md](docs/development.md) | Dev norms and test layers |
| [docs/deploy/local-k8s.md](docs/deploy/local-k8s.md) | Build images, import to k3s, deploy |
| [docs/deploy/failure-tests.md](docs/deploy/failure-tests.md) | Fault matrix and pass criteria |

## License

Apache-2.0
