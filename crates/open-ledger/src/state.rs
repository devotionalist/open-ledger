//! In-memory bookie ledger state.
//!
//! `prepare` is the user-path check. `apply` is the committed mutation and is
//! what journal replay runs. A normal add is journaled only while the ledger
//! is unfenced; replay still applies that record after a later fence record.
//!
//! [`EntrySlot`] may omit payload when [`crate::LocalBookie`] stores only an
//! `entries.bin` offset (BookKeeper-style index); [`crate::MemoryBookie`] keeps
//! payloads in RAM.

use std::collections::BTreeMap;

use bytes::Bytes;

use crate::error::{Error, Result};
use crate::types::{Entry, EntryId, LedgerId};

/// One stored entry: optional payload and/or durable file offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EntrySlot {
    /// Piggybacked LastAddConfirmed on this entry.
    pub lac: i64,
    /// Byte offset of the OLE2 record in `entries.bin` (`None` for memory-only).
    pub offset: Option<u64>,
    /// Payload bytes when retained in RAM (`None` ⇒ read via [`Self::offset`]).
    pub payload: Option<Bytes>,
}

impl EntrySlot {
    /// Memory-backed slot (MemoryBookie / just after apply).
    pub(crate) fn with_payload(lac: i64, payload: Bytes) -> Self {
        Self {
            lac,
            offset: None,
            payload: Some(payload),
        }
    }

    /// Index-backed slot after LocalBookie open or post-persist clear.
    pub(crate) fn with_offset(lac: i64, offset: u64) -> Self {
        Self {
            lac,
            offset: Some(offset),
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

/// Map of ledger ids to in-memory fragment state.
#[derive(Debug, Default)]
pub(crate) struct BookieState {
    ledgers: BTreeMap<LedgerId, LedgerMem>,
}

impl BookieState {
    /// Empty bookie state.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Borrow the ledger if present.
    pub(crate) fn get(&self, ledger_id: LedgerId) -> Option<&LedgerMem> {
        self.ledgers.get(&ledger_id)
    }

    /// Mutable borrow of the ledger if present.
    pub(crate) fn get_mut(&mut self, ledger_id: LedgerId) -> Option<&mut LedgerMem> {
        self.ledgers.get_mut(&ledger_id)
    }

    /// Iterate all ledgers.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&LedgerId, &LedgerMem)> {
        self.ledgers.iter()
    }

    /// Insert a ledger loaded from disk (no journal prepare).
    pub(crate) fn insert_loaded(&mut self, ledger_id: LedgerId, ledger: LedgerMem) {
        self.ledgers.insert(ledger_id, ledger);
    }

    /// `Ok(true)` means the caller must persist `rec`. `Ok(false)` is an idempotent no-op.
    ///
    /// For [`Rec::Add`] conflict checks, the existing slot must already carry a payload
    /// ([`crate::LocalBookie`] hydrates from disk before calling prepare).
    pub(crate) fn prepare(&self, rec: &Rec) -> Result<bool> {
        match rec {
            Rec::Create { master_key, .. } => {
                require_key(master_key)?;
                match self.ledgers.get(&rec.ledger_id()) {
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
                let led = self
                    .ledgers
                    .get(ledger_id)
                    .ok_or(Error::NotFound(*ledger_id))?;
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
                match self.ledgers.get(ledger_id) {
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
                let led = self
                    .ledgers
                    .get(ledger_id)
                    .ok_or(Error::NotFound(*ledger_id))?;
                if led.master_key != *master_key {
                    return Err(Error::Unauthorized(*ledger_id));
                }
                if led.fenced {
                    return Err(Error::Fenced(*ledger_id));
                }
                Ok(led.explicit_lac != *lac)
            }
            Rec::Delete { ledger_id } => {
                if self.ledgers.contains_key(ledger_id) {
                    Ok(true)
                } else {
                    Err(Error::NotFound(*ledger_id))
                }
            }
        }
    }

    /// Apply a committed [`Rec`] (journal replay and post-journal hot path).
    pub(crate) fn apply(&mut self, rec: Rec) -> Result<()> {
        match rec {
            Rec::Create {
                ledger_id,
                master_key,
            } => {
                if let Some(led) = self.ledgers.get(&ledger_id) {
                    if led.master_key != master_key {
                        return Err(Error::Unauthorized(ledger_id));
                    }
                    return Ok(());
                }
                self.ledgers
                    .insert(ledger_id, empty_ledger(master_key, false));
                Ok(())
            }
            Rec::Add {
                ledger_id,
                entry_id,
                lac,
                payload,
                ..
            } => {
                let led = self
                    .ledgers
                    .get_mut(&ledger_id)
                    .ok_or(Error::NotFound(ledger_id))?;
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
                match self.ledgers.get_mut(&ledger_id) {
                    Some(led) => {
                        if led.master_key != master_key {
                            return Err(Error::Unauthorized(ledger_id));
                        }
                        led.fenced = true;
                    }
                    None => {
                        self.ledgers
                            .insert(ledger_id, empty_ledger(master_key, true));
                    }
                }
                Ok(())
            }
            Rec::ExplicitLac { ledger_id, lac, .. } => {
                let led = self
                    .ledgers
                    .get_mut(&ledger_id)
                    .ok_or(Error::NotFound(ledger_id))?;
                led.explicit_lac = lac;
                Ok(())
            }
            Rec::Delete { ledger_id } => {
                self.ledgers.remove(&ledger_id);
                Ok(())
            }
        }
    }

    /// Read one entry when payload is retained in memory.
    pub(crate) fn read_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
        let led = self
            .ledgers
            .get(&ledger_id)
            .ok_or(Error::NotFound(ledger_id))?;
        let slot = led.entries.get(&entry_id).ok_or(Error::NoSuchEntry {
            ledger_id,
            entry_id,
        })?;
        slot.to_entry(ledger_id, entry_id)
            .ok_or(Error::InvalidArgument(
                "entry payload not in memory; use LocalBookie disk read".into(),
            ))
    }

    /// Read up to `max` entries starting at `from_entry_id` (memory payloads only).
    pub(crate) fn read_entries(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: usize,
    ) -> Result<Vec<Entry>> {
        let led = self
            .ledgers
            .get(&ledger_id)
            .ok_or(Error::NotFound(ledger_id))?;
        let mut out = Vec::new();
        for (id, slot) in led.entries.range(from_entry_id..).take(max) {
            let Some(e) = slot.to_entry(ledger_id, *id) else {
                return Err(Error::InvalidArgument(
                    "entry payload not in memory; use LocalBookie disk read".into(),
                ));
            };
            out.push(e);
        }
        Ok(out)
    }

    /// List stored entry ids in ascending order.
    pub(crate) fn list_entries(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
        let led = self
            .ledgers
            .get(&ledger_id)
            .ok_or(Error::NotFound(ledger_id))?;
        Ok(led.entries.keys().copied().collect())
    }

    /// Max of piggybacked LAC on the last entry and explicit LAC (`-1` if empty).
    pub(crate) fn read_last_confirmed(&self, ledger_id: LedgerId) -> Result<i64> {
        let led = self
            .ledgers
            .get(&ledger_id)
            .ok_or(Error::NotFound(ledger_id))?;
        let piggy = led
            .entries
            .iter()
            .next_back()
            .map(|(_, e)| e.lac)
            .unwrap_or(-1);
        Ok(piggy.max(led.explicit_lac))
    }

    /// Highest stored entry id, or `-1` if the ledger has no entries.
    pub(crate) fn last_entry_id(&self, ledger_id: LedgerId) -> Result<i64> {
        let led = self
            .ledgers
            .get(&ledger_id)
            .ok_or(Error::NotFound(ledger_id))?;
        Ok(led
            .entries
            .iter()
            .next_back()
            .map(|(id, _)| *id as i64)
            .unwrap_or(-1))
    }

    /// Whether the ledger is fenced on this bookie.
    pub(crate) fn is_fenced(&self, ledger_id: LedgerId) -> Result<bool> {
        let led = self
            .ledgers
            .get(&ledger_id)
            .ok_or(Error::NotFound(ledger_id))?;
        Ok(led.fenced)
    }

    /// After LocalBookie persists an add, record offset and drop payload from RAM.
    pub(crate) fn set_entry_disk_loc(
        &mut self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        offset: u64,
        lac: i64,
    ) -> Result<()> {
        let led = self
            .ledgers
            .get_mut(&ledger_id)
            .ok_or(Error::NotFound(ledger_id))?;
        led.entries
            .insert(entry_id, EntrySlot::with_offset(lac, offset));
        Ok(())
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
