//! open-ledger: BookKeeper-style primary store for open-message.
//!
//! Bookie has **no topic concept** — only `ledgerId + entryId`.
//! Topic / subscription / ownership live in open-message Metadata + Broker.
//!
//! Hard rule: an entry must be durable on Journal (WAL) before Append returns
//! success (Receipt / LAC path in the broker). Ledger bytes live in per-ledger
//! files or a shared entry log, selected by [`LedgerStorageMode`]. Journal and
//! entries each use a dedicated flusher thread for group commit. Prefer
//! [`PipelineWriter`] so one client can fill batches.

#![deny(missing_docs)]

mod bookie_state;
mod checkpoint;
mod durable_io;
mod entries;
mod error;
mod flush_coalesce;
mod journal;
#[path = "meta_keys.rs"]
pub mod keys;
mod ledger_disk;
mod ledger_meta;
mod ledger_storage;
mod local_bookie;
mod memory_bookie;
mod orphan_gc;
mod quorum;
mod rocks_index;
mod shared_log;
mod storage_mode;
mod store;
mod striping;
mod types;
mod writer;

pub use durable_io::{o_direct_enabled, set_o_direct};
pub use entries::EntriesBatch;
pub use error::{Error, Result};
pub use journal::{JournalBatch, JournalTicket, PendingMutation};
pub use ledger_disk::DEFAULT_LEDGER_FD_CACHE_MAX;
pub use ledger_meta::{unix_now_ms, LedgerMeta, LedgerMetaStore, MemoryMetaStore};
pub use local_bookie::{AdminSnapshot, LedgerSummary, LocalBookie};
pub use memory_bookie::MemoryBookie;
pub use orphan_gc::{
    mark_orphan, reap_orphans, reap_orphans_report, ReapReport, DEFAULT_ORPHAN_GRACE_MS,
};
pub use quorum::{
    advance_lac, append_entry, change_ensemble, close_ledger, create_ledger_on_ensemble,
    create_open_ledger, create_open_ledger_allocated, read_entry_quorum, recover_ledger,
};
pub use storage_mode::{infer_unspecified_mode, LedgerStorageMode};
pub use store::{Bookie, LedgerStore};
pub use striping::{fragment_for, write_quorum_covered, write_set};
pub use types::{
    BookieId, Ensemble, Entry, EntryId, Fragment, LedgerId, LedgerState, MetaState, Quorum,
    WriteQuorum,
};
pub use writer::{LedgerWriter, PipelineWriter};
