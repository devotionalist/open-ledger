# open-ledger docs

> Language: [中文](../zh/README.md) | **English**

Language picker: [../README.md](../README.md). Repo overview: [../../README.md](../../README.md).  
English is the default entry. Chinese peer: [`../zh/`](../zh/README.md).

| Doc | Contents |
|---|---|
| [architecture.md](./architecture.md) | Boundaries, repo map, invariants |
| [design.md](./design.md) | E/Qw/Qa, Bookie API, recover, AutoRecovery |
| [async-threading.md](./async-threading.md) | Callback gRPC + WorkPools (write / wait / read) |
| [write-path.md](./write-path.md) | Write-path control flow (prepare → journal force → finish) |
| [finish-mutation.md](./finish-mutation.md) | `finish_mutation` steps, data touched, flush blocking |
| [journal-force-state.md](./journal-force-state.md) | `JournalForceState` group-commit control plane |
| [development.md](./development.md) | Dev norms and test layers |
| [deploy/local-k8s.md](./deploy/local-k8s.md) | Build images, import to k3s, deploy |
| [deploy/failure-tests.md](./deploy/failure-tests.md) | Fault matrix and pass criteria |
| [deploy/test-taxonomy.md](./deploy/test-taxonomy.md) | Verification taxonomy |
