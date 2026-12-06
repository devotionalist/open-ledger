//! Ledger metadata store (owned by the metadata service).
//!
//! [`MemoryMetaStore`] is an in-process stand-in so recovery can be tested here.
//! Production metadata is provided by an external service.

use std::collections::{BTreeMap, HashSet};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::types::{Ensemble, Fragment, LedgerId, MetaState, Quorum};

/// Authoritative ledger metadata. Not stored as the bookie's source of truth.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerMeta {
    /// Ledger id.
    pub ledger_id: LedgerId,
    /// Replication parameters. Fixed for the life of the ledger.
    pub quorum: Quorum,
    /// `OPEN` / `IN_RECOVERY` / `CLOSED`.
    pub state: MetaState,
    /// Final tail once [`MetaState::Closed`]. `-1` if the ledger has no entries.
    pub last_entry_id: i64,
    /// Ensemble history. The first fragment starts at entry 0.
    pub fragments: Vec<Fragment>,
    /// Ledger master key. Sent to bookies on add and fence.
    pub master_key: Vec<u8>,
    /// CAS version. The store assigns this.
    pub meta_version: u64,
    /// Cold-tier URI after offload. Only meaningful when [`MetaState::Closed`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offload_location: Option<String>,
    /// Unix millis when the ledger was created (orphan GC aging). Optional for old records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at_ms: Option<u64>,
    /// Set when upper layer abandons an unindexed Create (orphan GC).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orphan_marked: Option<bool>,
}

impl LedgerMeta {
    /// Open ledger with a single fragment covering entry 0 onward.
    ///
    /// Sets [`Self::created_at_ms`] to wall-clock now for orphan GC aging.
    pub fn new_open(
        ledger_id: LedgerId,
        quorum: Quorum,
        ensemble: Ensemble,
        master_key: impl Into<Vec<u8>>,
    ) -> Result<Self> {
        quorum
            .validate()
            .map_err(|e| Error::InvalidArgument(e.into()))?;
        let master_key = master_key.into();
        if master_key.is_empty() {
            return Err(Error::InvalidArgument(
                "master key must not be empty".into(),
            ));
        }
        validate_ensemble(&ensemble, quorum)?;
        Ok(Self {
            ledger_id,
            quorum,
            state: MetaState::Open,
            last_entry_id: -1,
            fragments: vec![Fragment {
                first_entry_id: 0,
                ensemble,
            }],
            master_key,
            meta_version: 0,
            offload_location: None,
            created_at_ms: Some(unix_now_ms()),
            orphan_marked: None,
        })
    }

    /// Whether orphan GC has marked this ledger for reclamation.
    pub fn is_orphan_marked(&self) -> bool {
        self.orphan_marked == Some(true)
    }
}

/// Unix epoch millis (0 if the clock is before the epoch).
pub fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Require `ensemble.len() == E` with unique, non-empty bookie ids.
pub(crate) fn validate_ensemble(ensemble: &[String], quorum: Quorum) -> Result<()> {
    if ensemble.len() != quorum.e as usize {
        return Err(Error::InvalidArgument(
            "ensemble length must equal E".into(),
        ));
    }
    let mut seen = HashSet::new();
    for id in ensemble {
        if id.is_empty() || !seen.insert(id.clone()) {
            return Err(Error::InvalidArgument(
                "ensemble bookie ids must be unique and non-empty".into(),
            ));
        }
    }
    Ok(())
}

/// CAS store for [`LedgerMeta`]. Production uses an external metadata service.
pub trait LedgerMetaStore: Send + Sync {
    /// Fetch metadata.
    fn get(&self, ledger_id: LedgerId) -> Result<LedgerMeta>;

    /// Insert a new ledger. Fails if the id exists.
    ///
    /// Implementations should advance the ledger-id sequence to at least `meta.ledger_id`
    /// so later [`Self::allocate_ledger_id`] cannot collide.
    fn create(&self, meta: LedgerMeta) -> Result<LedgerMeta>;

    /// Replace the record when `expected_version` is current. Stores `expected_version + 1`.
    fn compare_and_swap(&self, expected_version: u64, meta: LedgerMeta) -> Result<LedgerMeta>;

    /// Allocate a unique monotonic ledger id (OL Metadata sequence).
    fn allocate_ledger_id(&self) -> Result<LedgerId>;

    /// List all ledger ids present in metadata (orphan GC / admin).
    fn list_ledger_ids(&self) -> Result<Vec<LedgerId>>;

    /// Remove ledger metadata after bookie deletes (orphan GC).
    fn delete(&self, ledger_id: LedgerId) -> Result<()>;
}

/// Process-local metadata. Tests and single-process recovery use this.
#[derive(Debug, Default)]
pub struct MemoryMetaStore {
    inner: Mutex<MemoryMetaInner>,
}

#[derive(Debug, Default)]
struct MemoryMetaInner {
    ledgers: BTreeMap<LedgerId, LedgerMeta>,
    /// Last allocated / observed ledger id (next allocate returns `seq + 1`).
    seq: u64,
}

impl MemoryMetaStore {
    /// Empty store.
    pub fn new() -> Self {
        Self::default()
    }
}

impl LedgerMetaStore for MemoryMetaStore {
    fn get(&self, ledger_id: LedgerId) -> Result<LedgerMeta> {
        self.inner
            .lock()
            .expect("meta")
            .ledgers
            .get(&ledger_id)
            .cloned()
            .ok_or(Error::NotFound(ledger_id))
    }

    fn create(&self, mut meta: LedgerMeta) -> Result<LedgerMeta> {
        let mut g = self.inner.lock().expect("meta");
        if g.ledgers.contains_key(&meta.ledger_id) {
            return Err(Error::AlreadyExists(meta.ledger_id));
        }
        if meta.created_at_ms.is_none() {
            meta.created_at_ms = Some(unix_now_ms());
        }
        meta.meta_version = 1;
        g.seq = g.seq.max(meta.ledger_id);
        g.ledgers.insert(meta.ledger_id, meta.clone());
        Ok(meta)
    }

    fn compare_and_swap(&self, expected_version: u64, mut meta: LedgerMeta) -> Result<LedgerMeta> {
        let mut g = self.inner.lock().expect("meta");
        let cur = g
            .ledgers
            .get(&meta.ledger_id)
            .ok_or(Error::NotFound(meta.ledger_id))?;
        if cur.meta_version != expected_version {
            return Err(Error::VersionConflict(meta.ledger_id));
        }
        meta.meta_version = expected_version + 1;
        g.ledgers.insert(meta.ledger_id, meta.clone());
        Ok(meta)
    }

    fn allocate_ledger_id(&self) -> Result<LedgerId> {
        let mut g = self.inner.lock().expect("meta");
        g.seq = g.seq.saturating_add(1);
        Ok(g.seq)
    }

    fn list_ledger_ids(&self) -> Result<Vec<LedgerId>> {
        Ok(self
            .inner
            .lock()
            .expect("meta")
            .ledgers
            .keys()
            .copied()
            .collect())
    }

    fn delete(&self, ledger_id: LedgerId) -> Result<()> {
        let mut g = self.inner.lock().expect("meta");
        if g.ledgers.remove(&ledger_id).is_none() {
            return Err(Error::NotFound(ledger_id));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Quorum;

    #[test]
    fn allocate_skips_past_explicit_creates() {
        let store = MemoryMetaStore::new();
        assert_eq!(store.allocate_ledger_id().unwrap(), 1);
        let meta = LedgerMeta::new_open(5, Quorum::ONE, vec!["b0".into()], b"k").unwrap();
        store.create(meta).unwrap();
        assert_eq!(store.allocate_ledger_id().unwrap(), 6);
        assert_eq!(store.list_ledger_ids().unwrap(), vec![5]);
    }
}
