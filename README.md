# open-ledger

[![ci](https://github.com/devotionalist/open-ledger/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/devotionalist/open-ledger/actions/workflows/ci.yml?query=branch%3Amain)

> Language: [中文](./README-zh.md) | **English**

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

Canonical design: `open-message/docs/en/develop/design/01-ledger.md`, `17-storage-vs-bookkeeper.md`.

## Crates

| Crate | Role |
|---|---|
| `open-ledger` | Library: types, `MemoryBookie`, `LocalBookie`, in-process quorum client |
| `open-ledger-oxia` | Oxia / OpenKV coordination, Auditor, Worker |
| `openledgerd` | Bookie process: Callback gRPC `:3181` (write / wait / read WorkPools) |
| `openledger-autorecovery` | AutoRecovery sidecar (`:3183`); per-node registry / AR metrics |

[中文 README](README-zh.md) has the fuller capability / deploy / client-repo map.

## Quick start

```bash
cargo test -p open-ledger
cargo run -p openledgerd -- --data-dir /tmp/ol-data --bookie-id bookie-0 --smoke
```

## Layout (LocalBookie)

```text
{data_dir}/
  bookie_id
  storage_mode                     # shared-log (default) | files
  journal/journal-{start}.log   # segmented WAL (BK-style)
  journal/checkpoint
  ledgers/{ledgerId}/meta.json
  # files:
  ledgers/{ledgerId}/entries.bin   # OLE2 payloads
  ledgers/{ledgerId}/index.bin     # OLI1 entryId → offset (+ lac)
  # shared-log:
  index-rocksdb/
  entrylog/{id}.log
```

Select with `openledgerd --ledger-storage=shared-log|files`. New directories default to `shared-log`. When the flag is omitted, an existing cookie is kept; cookie-less directories that already have ledgers stay `files`.

## Documentation

Language picker: [`docs/README.md`](docs/README.md). English (default): [`docs/en/`](docs/en/README.md). Chinese: [`docs/zh/`](docs/zh/README.md).

| Doc | Contents |
|---|---|
| [docs/en/architecture.md](docs/en/architecture.md) | Boundaries, repo map, invariants |
| [docs/en/design.md](docs/en/design.md) | E/Qw/Qa, Bookie API, recover, AutoRecovery |
| [docs/en/async-threading.md](docs/en/async-threading.md) | Callback gRPC + WorkPools (write / wait / read) |
| [docs/en/write-path.md](docs/en/write-path.md) | Write-path control flow (prepare → journal force → finish) |
| [docs/en/finish-mutation.md](docs/en/finish-mutation.md) | `finish_mutation` steps, data touched, flush blocking |
| [docs/en/journal-force-state.md](docs/en/journal-force-state.md) | `JournalForceState` group-commit control plane |
| [docs/en/development.md](docs/en/development.md) | Dev norms and test layers |
| [docs/en/deploy/local-k8s.md](docs/en/deploy/local-k8s.md) | Build images, import to k3s, deploy |
| [docs/en/deploy/failure-tests.md](docs/en/deploy/failure-tests.md) | Fault matrix and pass criteria |

## License

Apache-2.0
