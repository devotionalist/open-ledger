//! open-ledger: BookKeeper-style primary store for open-message.
//!
//! Bookie has **no topic concept** — only `ledgerId + entryId`.
//! Topic / subscription / ownership live in open-message Metadata + Broker.
//!
//! Hard rule: an entry must be durable on Journal (WAL) and local `entries.bin`
//! before Append returns success (Receipt / LAC path in the broker). Both use
//! independent group-commit batching; every ack still waits for covering forces.

#![deny(missing_docs)]

mod disk;
mod error;
mod journal;
mod local;
mod memory;
mod state;
mod store;
mod types;

pub use error::{Error, Result};
pub use local::{AdminSnapshot, EntriesBatch, JournalBatch, LedgerSummary, LocalBookie};
pub use memory::MemoryBookie;
pub use store::LedgerStore;
pub use types::{
    BookieId, Ensemble, Entry, EntryId, Fragment, LedgerId, LedgerState, Quorum, WriteQuorum,
};
