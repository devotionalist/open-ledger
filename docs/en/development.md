# Development

> Language: [中文](../zh/development.md) | **English**

Design semantics are defined by [design.md](./design.md). Docs live under `docs/en/` (default) and `docs/zh/` (Chinese mirror).

Product-wide development, test, and release rules (including this repo, OM, and the client libraries: versions and the compatibility matrix) live in open-message [42-dev-test-release.md](https://github.com/devotionalist/open-message/blob/main/docs/en/develop/design/42-dev-test-release.md). This file only constrains in-repo implementation and test layers.

## 1. Boundaries

| In scope | Out of scope for this repo |
|---|---|
| Bookie-local state, Journal, checkpoint, disk layout | Topics / subscriptions / ownership |
| In-process quorum client (`append_entry` / `recover_ledger`) | Production Metadata service implementation |
| `openledgerd` process and deploy manifests | Compatibility layers for other storage protocols |

A single bookie **does not know** the ensemble. `E/Qw/Qa`, fragments, `CLOSED.lastEntryId`, and the master key are authoritative in Metadata. Do not treat “highest local entry id” as the ledger tail.

Payloads use `bytes::Bytes`. In-process client tests against `LocalBookie` must share the same semantics.

## 2. Durability and errors

1. Before `addEntry` / `recoveryAdd` / `fence` returns Ok, that replica’s journal **must be fsynced**. Entries/index may force asynchronously after ack; disk checkpoint / journal GC must not pass a record until its entries are durable. Group commit may coalesce forces; it must not weaken the journal rule.
2. Same `(ledgerId, entryId)`: same payload → idempotent; different payload → `Conflict`.
3. After fence, ordinary add fails; `recoveryAdd` is still allowed.
4. Cookie (`bookie_id`) mismatch with `--bookie-id`, or `storage_mode` mismatch with the requested / inferred layout → refuse to open. When `--ledger-storage` is omitted, keep an existing cookie, keep cookie-less directories that already have ledgers on `files`, otherwise use `shared-log`.
5. MessageID `(ledgerId, entryId)` is never reused.
6. Use existing `Error` variants; never swallow `Fenced` / `NotEnoughBookies` / `Conflict`.

## 3. Style

```bash
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Default-branch CI (`.github/workflows/ci.yml`) runs `cargo fmt --all -- --check`, clippy `-D warnings`, and `cargo test --workspace`.

- Public APIs keep `#![deny(missing_docs)]`. Comments/docs are English; see `.cursor/rules/standard-comments.mdc`.
- `OpenOptions::create(true)` must set `.truncate(false)` explicitly (or document intentional truncate).
- Prefer `match` on error variants over `unwrap_err()` that depends on `Debug`.
- Do not `git init` / commit / push unless the user asks.
- Bookie `/metrics` exports unlabeled `openledger_tokio_*` runtime samples. `OPENLEDGER_TOKIO_CONSOLE=1` serves tokio-console on `OPENLEDGER_TOKIO_CONSOLE_ADDR` (default `127.0.0.1:6670`). A non-empty `OTEL_EXPORTER_OTLP_ENDPOINT` exports OTLP spans. Both faces default off.

## 4. Disk layout

`LocalBookie` puts journal and ledgers under one `--data-dir`. In k8s one PVC mounts `/data`. Splitting journal/ledgers into two mounts requires code and design changes first.

```text
{data_dir}/
  bookie_id
  storage_mode                     # files | shared-log
  journal/journal-{start}.log
  journal/checkpoint
  ledgers/{ledgerId}/meta.json
  # --ledger-storage=files:
  ledgers/{ledgerId}/entries.bin   # sequential append; never rewrite whole file on hot path
  ledgers/{ledgerId}/index.bin     # OLI1 entryId → offset; LocalBookie positioned reads
  # --ledger-storage=shared-log (default):
  index-rocksdb/
  entrylog/{id}.log
```

`--ledger-storage` selects the layout (default `shared-log`, or `files`). When the flag is omitted, open follows the cookie / legacy-files / shared-log rule above. The cookie must match on later opens. In `files` mode, open FDs for `entries.bin` + `index.bin` are cached with a process-wide LRU (locks sharded by ledger id). Default `--ledger-fd-cache-max` is 1024 ledgers (`0` keeps every opened pair). Force clones cached FDs and drops shard locks before `fdatasync`; reads use positioned I/O. `shared-log` force batches dirty logs the same way and reuses write FDs. Open streams each `entries.bin` for a torn tail instead of reading the whole file. `--o-direct` / `OPENLEDGER_O_DIRECT=1` enables aligned direct I/O on journal and ledger data files (default off).

## 5. Local process and images

```bash
cargo run -p openledgerd -- --data-dir /tmp/ol-data --bookie-id bookie-0 --smoke
```

`--ready` only checks the cookie (for probes); it does not open the journal.

Building Linux images on macOS: static musl + `scratch`, link with `rust-lld`. Steps in [deploy/local-k8s.md](./deploy/local-k8s.md).

## 6. Test layers

| Layer | Entry | Coverage |
|---|---|---|
| Unit | `cargo test --workspace` | Journal, fence, gaps, recover, striping |
| Process smoke | `openledgerd --smoke` | Open dir, write one entry, exit |
| K8s process faults | [deploy/failure-tests.md](./deploy/failure-tests.md) | Kill Pod, PVC retained, cookie still matches |
| Ensemble-change faults | M2 | Covered by unit U17 + cluster scripts |

Every failure mode in design §7 must appear in a unit test or the fault matrix. Change tests before changing semantics.

## 7. Milestone gates

| Milestone | Merge criteria |
|---|---|
| M0 | Units green; clippy `-D warnings`; design matches code |
| M1 | Callback gRPC against multiple `openledgerd` ([async-threading.md](./async-threading.md)); kill 1 bookie, Qa writes still succeed (Qa≥2) |
| M2 | Ensemble-change fault scenarios green |
| M3 | AutoRecovery does not alter entryId/payload; OPEN-tail rereplicate does not bypass fence |
