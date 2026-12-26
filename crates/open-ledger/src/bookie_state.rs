//! In-memory bookie ledger map and prepare/apply rules.
//!
//! `prepare` is the user-path check. `apply` is the committed mutation and is
//! what journal replay runs. A normal add is journaled only while the ledger
//! is unfenced; replay still applies that record after a later fence record.
//!
//! [`EntrySlot`] may omit payload when [`crate::LocalBookie`] stores only an
//! `entries.bin` offset (BookKeeper-style index); [`crate::MemoryBookie`] keeps
//! payloads in RAM.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};

use bytes::Bytes;

use crate::error::{Error, Result};
use crate::types::{Entry, EntryId, LedgerId};

/// Shard count for per-ledger map locks (different ledgers avoid contending).
const STATE_SHARDS: usize = 32;

/// One stored entry: optional payload and/or durable file offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EntrySlot {
    /// Piggybacked LastAddConfirmed on this entry.
    pub lac: i64,
    /// Byte offset of the record (`None` for memory-only).
    pub offset: Option<u64>,
    /// Shared-log id for storage mode 3; `0` means this ledger's `entries.bin`.
    pub log_id: u64,
    /// Payload bytes when retained in RAM (`None` ⇒ read via [`Self::offset`]).
    pub payload: Option<Bytes>,
}

impl EntrySlot {
    /// Memory-backed slot (MemoryBookie / just after apply).
    pub(crate) fn with_payload(lac: i64, payload: Bytes) -> Self {
        Self {
            lac,
            offset: None,
            log_id: 0,
            payload: Some(payload),
        }
    }

    /// Index-backed slot after LocalBookie open or post-persist clear.
    pub(crate) fn with_offset(lac: i64, offset: u64) -> Self {
        Self::with_loc(lac, 0, offset)
    }

    /// Index-backed slot with an explicit shared-log id (`0` = `entries.bin`).
    pub(crate) fn with_loc(lac: i64, log_id: u64, offset: u64) -> Self {
        Self {
            lac,
            offset: Some(offset),
            log_id,
            payload: None,
        }
    }

    /// Build an [`Entry`] when payload is present.
    pub(crate) fn to_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Option<Entry> {
        self.payload
            .as_ref()
            .map(|p| Entry::new(ledger_id, entry_id, self.lac, p.clone()))
    }

    /// File offset for a seek read, or an error when neither payload nor offset is set.
    pub(crate) fn require_offset(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<u64> {
        self.offset.ok_or_else(|| {
            Error::InvalidArgument(format!(
                "entry {entry_id} on ledger {ledger_id} has no payload or offset"
            ))
        })
    }
}

/// In-memory ledger fragment held by a bookie.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LedgerMem {
    /// Master key authorizing adds and fences.
    pub master_key: Vec<u8>,
    /// Whether the ledger is fenced on this bookie.
    pub fenced: bool,
    /// Explicit LAC override; `-1` when unset.
    pub explicit_lac: i64,
    /// Stored entries keyed by id.
    pub entries: BTreeMap<EntryId, EntrySlot>,
}

/// Durable journal record applied to [`BookieState`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Rec {
    /// Create (or idempotently re-create) a ledger with `master_key`.
    Create {
        /// Target ledger.
        ledger_id: LedgerId,
        /// Key that must match on later ops.
        master_key: Vec<u8>,
    },
    /// Append or refresh an entry (normal or recovery).
    Add {
        /// Target ledger.
        ledger_id: LedgerId,
        /// Entry id within the ledger.
        entry_id: EntryId,
        /// Piggybacked LastAddConfirmed hint.
        lac: i64,
        /// Opaque payload bytes.
        payload: Bytes,
        /// When `true`, ignore fence and allow recovery adds.
        recovery: bool,
        /// Key that must match the ledger's master key.
        master_key: Vec<u8>,
    },
    /// Fence the ledger so normal adds fail.
    Fence {
        /// Target ledger.
        ledger_id: LedgerId,
        /// Key that must match the ledger's master key.
        master_key: Vec<u8>,
    },
    /// Store an explicit LAC without writing an entry.
    ExplicitLac {
        /// Target ledger.
        ledger_id: LedgerId,
        /// New explicit LAC value (`>= -1`).
        lac: i64,
        /// Key that must match the ledger's master key.
        master_key: Vec<u8>,
    },
    /// Delete all local state for the ledger.
    Delete {
        /// Target ledger.
        ledger_id: LedgerId,
    },
}

impl Rec {
    /// Ledger id carried by this record.
    pub(crate) fn ledger_id(&self) -> LedgerId {
        match *self {
            Rec::Create { ledger_id, .. }
            | Rec::Add { ledger_id, .. }
            | Rec::Fence { ledger_id, .. }
            | Rec::ExplicitLac { ledger_id, .. }
            | Rec::Delete { ledger_id } => ledger_id,
        }
    }
}

/// Map of ledger ids to in-memory fragment state (sharded mutexes).
#[derive(Debug)]
pub(crate) struct BookieState {
    shards: Box<[Mutex<BTreeMap<LedgerId, LedgerMem>>]>,
}

impl Default for BookieState {
    fn default() -> Self {
        Self::new()
    }
}

impl BookieState {
    /// Empty bookie state.
    pub(crate) fn new() -> Self {
        let shards = (0..STATE_SHARDS)
            .map(|_| Mutex::new(BTreeMap::new()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self { shards }
    }

    fn shard_idx(ledger_id: LedgerId) -> usize {
        (ledger_id as usize) % STATE_SHARDS
    }

    fn lock_shard(&self, ledger_id: LedgerId) -> MutexGuard<'_, BTreeMap<LedgerId, LedgerMem>> {
        self.shards[Self::shard_idx(ledger_id)]
            .lock()
            .expect("state shard")
    }

    /// Run `f` with a shared borrow of the ledger (shard locked for the call).
    pub(crate) fn with_ledger<R>(
        &self,
        ledger_id: LedgerId,
        f: impl FnOnce(&LedgerMem) -> R,
    ) -> Result<R> {
        let g = self.lock_shard(ledger_id);
        let led = g.get(&ledger_id).ok_or(Error::NotFound(ledger_id))?;
        Ok(f(led))
    }

    /// Run `f` with a mutable borrow of the ledger.
    pub(crate) fn with_ledger_mut<R>(
        &self,
        ledger_id: LedgerId,
        f: impl FnOnce(&mut LedgerMem) -> R,
    ) -> Result<R> {
        let mut g = self.lock_shard(ledger_id);
        let led = g.get_mut(&ledger_id).ok_or(Error::NotFound(ledger_id))?;
        Ok(f(led))
    }

    /// Clone a ledger snapshot (tests / rebuild helpers).
    pub(crate) fn get_cloned(&self, ledger_id: LedgerId) -> Option<LedgerMem> {
        self.lock_shard(ledger_id).get(&ledger_id).cloned()
    }

    /// Whether `ledger_id` is present in memory.
    pub(crate) fn contains(&self, ledger_id: LedgerId) -> bool {
        self.lock_shard(ledger_id).contains_key(&ledger_id)
    }

    /// Visit every ledger (shards locked in index order to avoid deadlock).
    pub(crate) fn for_each(&self, mut f: impl FnMut(LedgerId, &LedgerMem)) {
        for shard in self.shards.iter() {
            let g = shard.lock().expect("state shard");
            for (id, led) in g.iter() {
                f(*id, led);
            }
        }
    }

    /// Ledger count across shards.
    pub(crate) fn ledger_count(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.lock().expect("state shard").len())
            .sum()
    }

    /// Insert a ledger loaded from disk (no journal prepare).
    pub(crate) fn insert_loaded(&self, ledger_id: LedgerId, ledger: LedgerMem) {
        self.lock_shard(ledger_id).insert(ledger_id, ledger);
    }

    /// Install payload into an offset-only slot (hydrate after disk read outside the lock).
    pub(crate) fn install_payload(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        payload: Bytes,
    ) -> Result<()> {
        self.with_ledger_mut(ledger_id, |led| {
            if let Some(slot) = led.entries.get_mut(&entry_id) {
                if slot.payload.is_none() {
                    slot.payload = Some(payload);
                }
            }
        })
    }

    /// Durable location for hydrate (`log_id`, offset), or `None` if payload is present / entry absent.
    pub(crate) fn hydrate_loc(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
    ) -> Result<Option<(u64, u64)>> {
        let g = self.lock_shard(ledger_id);
        let led = g.get(&ledger_id).ok_or(Error::NotFound(ledger_id))?;
        let Some(slot) = led.entries.get(&entry_id) else {
            return Ok(None);
        };
        if slot.payload.is_some() {
            return Ok(None);
        }
        Ok(Some((
            slot.log_id,
            slot.require_offset(ledger_id, entry_id)?,
        )))
    }

    /// `Ok(true)` means the caller must persist `rec`. `Ok(false)` is an idempotent no-op.
    ///
    /// For [`Rec::Add`] conflict checks, the existing slot must already carry a payload
    /// ([`crate::LocalBookie`] hydrates from disk before calling prepare).
    pub(crate) fn prepare(&self, rec: &Rec) -> Result<bool> {
        let g = self.lock_shard(rec.ledger_id());
        match rec {
            Rec::Create { master_key, .. } => {
                require_key(master_key)?;
                match g.get(&rec.ledger_id()) {
                    None => Ok(true),
                    Some(led) if led.master_key == *master_key => Ok(false),
                    Some(_) => Err(Error::Unauthorized(rec.ledger_id())),
                }
            }
            Rec::Add {
                ledger_id,
                entry_id,
                lac,
                payload,
                recovery,
                master_key,
            } => {
                require_key(master_key)?;
                require_lac(*lac)?;
                let led = g.get(ledger_id).ok_or(Error::NotFound(*ledger_id))?;
                if led.master_key != *master_key {
                    return Err(Error::Unauthorized(*ledger_id));
                }
                if !*recovery && led.fenced {
                    return Err(Error::Fenced(*ledger_id));
                }
                if let Some(existing) = led.entries.get(entry_id) {
                    let Some(existing_payload) = existing.payload.as_ref() else {
                        return Err(Error::InvalidArgument(
                            "entry payload not hydrated for conflict check".into(),
                        ));
                    };
                    if existing_payload.as_ref() != payload.as_ref() {
                        return Err(Error::Conflict {
                            ledger_id: *ledger_id,
                            entry_id: *entry_id,
                        });
                    }
                    return Ok(existing.lac != *lac);
                }
                Ok(true)
            }
            Rec::Fence {
                ledger_id,
                master_key,
            } => {
                require_key(master_key)?;
                match g.get(ledger_id) {
                    None => Ok(true),
                    Some(led) if led.master_key != *master_key => {
                        Err(Error::Unauthorized(*ledger_id))
                    }
                    Some(led) if led.fenced => Ok(false),
                    Some(_) => Ok(true),
                }
            }
            Rec::ExplicitLac {
                ledger_id,
                lac,
                master_key,
            } => {
                require_key(master_key)?;
                require_lac(*lac)?;
                let led = g.get(ledger_id).ok_or(Error::NotFound(*ledger_id))?;
                if led.master_key != *master_key {
                    return Err(Error::Unauthorized(*ledger_id));
                }
                if led.fenced {
                    return Err(Error::Fenced(*ledger_id));
                }
                Ok(led.explicit_lac != *lac)
            }
            Rec::Delete { ledger_id } => {
                if g.contains_key(ledger_id) {
                    Ok(true)
                } else {
                    Err(Error::NotFound(*ledger_id))
                }
            }
        }
    }

    /// Apply a committed [`Rec`] (journal replay and post-journal hot path).
    pub(crate) fn apply(&self, rec: Rec) -> Result<()> {
        let mut g = self.lock_shard(rec.ledger_id());
        match rec {
            Rec::Create {
                ledger_id,
                master_key,
            } => {
                if let Some(led) = g.get(&ledger_id) {
                    if led.master_key != master_key {
                        return Err(Error::Unauthorized(ledger_id));
                    }
                    return Ok(());
                }
                g.insert(ledger_id, empty_ledger(master_key, false));
                Ok(())
            }
            Rec::Add {
                ledger_id,
                entry_id,
                lac,
                payload,
                ..
            } => {
                let led = g.get_mut(&ledger_id).ok_or(Error::NotFound(ledger_id))?;
                if let Some(existing) = led.entries.get(&entry_id) {
                    if let Some(ep) = existing.payload.as_ref() {
                        if ep.as_ref() != payload.as_ref() {
                            return Err(Error::Conflict {
                                ledger_id,
                                entry_id,
                            });
                        }
                    }
                }
                led.entries
                    .insert(entry_id, EntrySlot::with_payload(lac, payload));
                Ok(())
            }
            Rec::Fence {
                ledger_id,
                master_key,
            } => {
                match g.get_mut(&ledger_id) {
                    Some(led) => {
                        if led.master_key != master_key {
                            return Err(Error::Unauthorized(ledger_id));
                        }
                        led.fenced = true;
                    }
                    None => {
                        g.insert(ledger_id, empty_ledger(master_key, true));
                    }
                }
                Ok(())
            }
            Rec::ExplicitLac { ledger_id, lac, .. } => {
                let led = g.get_mut(&ledger_id).ok_or(Error::NotFound(ledger_id))?;
                led.explicit_lac = lac;
                Ok(())
            }
            Rec::Delete { ledger_id } => {
                g.remove(&ledger_id);
                Ok(())
            }
        }
    }

    /// List stored entry ids in ascending order.
    pub(crate) fn list_entries(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
        self.with_ledger(ledger_id, |led| led.entries.keys().copied().collect())
    }

    /// Read one entry that already has a payload in RAM (MemoryBookie).
    pub(crate) fn read_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
        self.with_ledger(ledger_id, |led| {
            let slot = led.entries.get(&entry_id).ok_or(Error::NoSuchEntry {
                ledger_id,
                entry_id,
            })?;
            slot.to_entry(ledger_id, entry_id).ok_or_else(|| {
                Error::InvalidArgument(format!(
                    "entry {entry_id} on ledger {ledger_id} has no in-memory payload"
                ))
            })
        })?
    }

    /// Entries with `entry_id >= from`, gaps skipped, at most `max` (payload required).
    pub(crate) fn read_entries(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: usize,
    ) -> Result<Vec<Entry>> {
        self.with_ledger(ledger_id, |led| {
            led.entries
                .range(from_entry_id..)
                .filter_map(|(id, slot)| slot.to_entry(ledger_id, *id))
                .take(max)
                .collect()
        })
    }

    /// Max of piggybacked LAC on the last entry and explicit LAC (`-1` if empty).
    pub(crate) fn read_last_confirmed(&self, ledger_id: LedgerId) -> Result<i64> {
        self.with_ledger(ledger_id, |led| {
            let piggy = led
                .entries
                .iter()
                .next_back()
                .map(|(_, e)| e.lac)
                .unwrap_or(-1);
            piggy.max(led.explicit_lac)
        })
    }

    /// Highest stored entry id, or `-1` if the ledger has no entries.
    pub(crate) fn last_entry_id(&self, ledger_id: LedgerId) -> Result<i64> {
        self.with_ledger(ledger_id, |led| {
            led.entries
                .iter()
                .next_back()
                .map(|(id, _)| *id as i64)
                .unwrap_or(-1)
        })
    }

    /// Whether the ledger is fenced on this bookie.
    pub(crate) fn is_fenced(&self, ledger_id: LedgerId) -> Result<bool> {
        self.with_ledger(ledger_id, |led| led.fenced)
    }

    /// Record durable location after persist (`log_id` `0` = per-ledger `entries.bin`).
    pub(crate) fn set_entry_disk_log(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        log_id: u64,
        offset: u64,
        lac: i64,
    ) -> Result<()> {
        self.with_ledger_mut(ledger_id, |led| {
            led.entries
                .insert(entry_id, EntrySlot::with_loc(lac, log_id, offset));
        })
    }

    /// Master key clone for LedgerStore bridge.
    pub(crate) fn master_key(&self, ledger_id: LedgerId) -> Result<Vec<u8>> {
        self.with_ledger(ledger_id, |led| led.master_key.clone())
    }
}

/// Build an empty [`LedgerMem`] with the given fence flag.
fn empty_ledger(master_key: Vec<u8>, fenced: bool) -> LedgerMem {
    LedgerMem {
        master_key,
        fenced,
        explicit_lac: -1,
        entries: BTreeMap::new(),
    }
}

/// Reject an empty master key.
fn require_key(key: &[u8]) -> Result<()> {
    if key.is_empty() {
        Err(Error::InvalidArgument(
            "master key must not be empty".into(),
        ))
    } else {
        Ok(())
    }
}

/// Reject LAC values below `-1`.
fn require_lac(lac: i64) -> Result<()> {
    if lac < -1 {
        Err(Error::InvalidArgument("lac must be >= -1".into()))
    } else {
        Ok(())
    }
}
