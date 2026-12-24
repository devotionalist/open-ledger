//! Coordination-backed metadata, bookie registry, and BookKeeper-style AutoRecovery.
//!
//! Backends:
//! - **Oxia** ([`OxiaCoord`]): [`oxia-client`](https://github.com/oxia-db/oxia-client-rust) 0.2
//!   on a dedicated compio thread.
//! - **OpenKV** ([`OpenKvCoord`]): Gateway gRPC (`KVService` + `DSService` Set indexes)
//!   on a dedicated tokio thread.
//!
//! Pick with [`CoordBackend`] / [`connect_coord`]. The rest of the process stays on
//! blocking worker threads talking through [`CoordStore`].

#![deny(missing_docs)]

/// Auditor: detect lost bookies and enqueue under-replicated tasks.
pub mod auditor;
/// Select Oxia or OpenKV as the coordination backend.
pub mod backend;
/// Coordination store abstraction (get/put/delete/range).
pub mod coord;
/// Shared fragment copy / budget resume for AutoRecovery.
pub(crate) mod copy;
/// E=1 loss policy (default on): skip under-replicated copy.
pub mod e1_policy;
/// Auditor leader election via an ephemeral key.
pub mod election;
/// Blocking gRPC client for AutoRecovery bookie RPCs.
pub mod grpc_bookie;
/// Ledger metadata store over a [`CoordStore`].
pub mod meta_store;
/// Optional AutoRecovery observation hooks (metrics / tracing).
pub mod observe;
/// [`CoordStore`] bridge to OpenKV Gateway.
pub mod openkv_bridge;
/// Leader-scheduled orphan ledger GC.
pub mod orphan_reaper;
/// [`CoordStore`] bridge to Oxia.
pub mod oxia_bridge;
/// Ephemeral bookie registry (alive bookies).
pub mod registry;
/// In-process rereplicate helpers (unit e2e / bookie-agnostic core).
pub mod rereplicate;
/// Under-replicated recovery task queue and locks.
pub mod task;
/// Replication worker: lock tasks, copy to local bookie, CAS ensemble.
pub mod worker;

pub use auditor::{Auditor, AuditorConfig};
pub use backend::{connect_coord, AnyCoord, CoordBackend};
pub use coord::{CoordStore, KvRecord, MemoryCoordStore, PutExpect};
pub use e1_policy::skip_e1_underreplicated;
pub use election::AuditorElection;
pub use grpc_bookie::RemoteBookie;
pub use meta_store::OxiaMetaStore;
pub use observe::{noop_observer, ArObserver, NoopObserver, SharedObserver};
pub use openkv_bridge::{OpenKvCoord, OpenKvOptions};
pub use orphan_reaper::{OrphanReaper, DEFAULT_ORPHAN_GC_SECS};
pub use oxia_bridge::OxiaCoord;
pub use registry::{bookie_state, BookieInfo, BookieRegistry};
pub use rereplicate::rereplicate_task;
pub use task::{
    bump_retry, delete_task, enqueue_task, list_tasks, try_lock, unlock, RereplicateTask,
};
pub use worker::{ReplicationWorker, WorkerConfig};
