//! In-memory bookie. Same add / fence / recovery-add rules as [`crate::LocalBookie`], without a journal.

use bytes::Bytes;

use crate::error::{Error, Result};
use crate::state::{BookieState, Rec};
use crate::store::Bookie;
use crate::types::{BookieId, Ensemble, Entry, EntryId, LedgerId, Quorum};

/// Process-local bookie. State does not survive a restart.
///
/// Uses the same sharded [`BookieState`] as [`crate::LocalBookie`] (no outer map lock).
#[derive(Debug, Default)]
pub struct MemoryBookie {
    state: BookieState,
}

impl MemoryBookie {
    /// Empty bookie.
    pub fn new() -> Self {
        Self::default()
    }

    fn submit(&self, rec: Rec) -> Result<()> {
        if self.state.prepare(&rec)? {
            self.state.apply(rec)?;
        }
        Ok(())
    }
}

impl Bookie for MemoryBookie {
    fn create_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        self.submit(Rec::Create {
            ledger_id,
            master_key: master_key.to_vec(),
        })
    }

    fn add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: Bytes,
        master_key: &[u8],
    ) -> Result<()> {
        self.submit(Rec::Add {
            ledger_id,
            entry_id,
            lac,
            payload,
            recovery: false,
            master_key: master_key.to_vec(),
        })
    }

    fn recovery_add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: Bytes,
        master_key: &[u8],
    ) -> Result<()> {
        self.submit(Rec::Add {
            ledger_id,
            entry_id,
            lac,
            payload,
            recovery: true,
            master_key: master_key.to_vec(),
        })
    }

    fn read_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
        self.state.read_entry(ledger_id, entry_id)
    }

    fn read_entries(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: usize,
    ) -> Result<Vec<Entry>> {
        self.state.read_entries(ledger_id, from_entry_id, max)
    }

    fn list_entries(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
        self.state.list_entries(ledger_id)
    }

    fn fence_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        self.submit(Rec::Fence {
            ledger_id,
            master_key: master_key.to_vec(),
        })
    }

    fn set_explicit_lac(&self, ledger_id: LedgerId, lac: i64, master_key: &[u8]) -> Result<()> {
        self.submit(Rec::ExplicitLac {
            ledger_id,
            lac,
            master_key: master_key.to_vec(),
        })
    }

    fn read_last_confirmed(&self, ledger_id: LedgerId) -> Result<i64> {
        self.state.read_last_confirmed(ledger_id)
    }

    fn last_entry_id(&self, ledger_id: LedgerId) -> Result<i64> {
        self.state.last_entry_id(ledger_id)
    }

    fn is_fenced(&self, ledger_id: LedgerId) -> Result<bool> {
        self.state.is_fenced(ledger_id)
    }

    fn delete_ledger(&self, ledger_id: LedgerId) -> Result<()> {
        self.submit(Rec::Delete { ledger_id })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;

    const KEY: &[u8] = b"k";

    #[test]
    fn gaps_fence_and_explicit_lac() {
        let b = MemoryBookie::new();
        b.create_ledger(1, KEY).unwrap();
        b.add_entry(1, 0, -1, Bytes::from_static(b"a"), KEY)
            .unwrap();
        b.add_entry(1, 2, 0, Bytes::from_static(b"c"), KEY).unwrap();
        assert!(matches!(
            b.read_entry(1, 1),
            Err(Error::NoSuchEntry { entry_id: 1, .. })
        ));
        assert_eq!(b.list_entries(1).unwrap(), vec![0, 2]);
        assert_eq!(b.read_last_confirmed(1).unwrap(), 0);
        assert_eq!(b.last_entry_id(1).unwrap(), 2);

        b.set_explicit_lac(1, 2, KEY).unwrap();
        assert_eq!(b.read_last_confirmed(1).unwrap(), 2);

        b.add_entry(1, 0, -1, Bytes::from_static(b"a"), KEY)
            .unwrap();
        assert!(matches!(
            b.add_entry(1, 0, -1, Bytes::from_static(b"nope"), KEY),
            Err(Error::Conflict { entry_id: 0, .. })
        ));

        b.fence_ledger(1, KEY).unwrap();
        assert!(matches!(
            b.add_entry(1, 3, 2, Bytes::from_static(b"x"), KEY),
            Err(Error::Fenced(1))
        ));
        assert!(matches!(
            b.set_explicit_lac(1, 3, KEY),
            Err(Error::Fenced(1))
        ));
        b.recovery_add_entry(1, 4, 2, Bytes::from_static(b"r"), KEY)
            .unwrap();
        assert_eq!(b.read_entry(1, 4).unwrap().payload.as_ref(), b"r");
        b.recovery_add_entry(1, 4, 2, Bytes::from_static(b"r"), KEY)
            .unwrap();

        assert!(matches!(
            b.fence_ledger(1, b"other"),
            Err(Error::Unauthorized(1))
        ));
        assert!(b.is_fenced(1).unwrap());
    }

    #[test]
    fn fence_unknown_ledger_blocks_later_add() {
        let b = MemoryBookie::new();
        b.fence_ledger(9, KEY).unwrap();
        b.create_ledger(9, KEY).unwrap();
        assert!(b.is_fenced(9).unwrap());
        assert!(matches!(
            b.add_entry(9, 0, -1, Bytes::from_static(b"a"), KEY),
            Err(Error::Fenced(9))
        ));
    }

    #[test]
    fn concurrent_creates_across_ledgers() {
        let b = MemoryBookie::new();
        std::thread::scope(|scope| {
            for id in 1..=64u64 {
                let b = &b;
                scope.spawn(move || {
                    b.create_ledger(id, KEY).unwrap();
                    b.add_entry(id, 0, -1, Bytes::from_static(b"x"), KEY)
                        .unwrap();
                });
            }
        });
        for id in 1..=64u64 {
            assert_eq!(b.last_entry_id(id).unwrap(), 0);
        }
    }
}

const LEDGER_STORE_KEY: &[u8] = b"ledger-store-key";

impl crate::store::LedgerStore for MemoryBookie {
    fn create(
        &self,
        ledger_id: LedgerId,
        quorum: Quorum,
        ensemble: Ensemble,
        this_bookie: &BookieId,
    ) -> Result<()> {
        quorum
            .validate()
            .map_err(|e| Error::InvalidArgument(e.into()))?;
        if !ensemble.iter().any(|b| b == this_bookie) {
            return Err(Error::InvalidArgument(
                "this_bookie not in ensemble".into(),
            ));
        }
        if ensemble.len() != quorum.e as usize {
            return Err(Error::InvalidArgument(
                "ensemble len must equal E".into(),
            ));
        }
        self.create_ledger(ledger_id, LEDGER_STORE_KEY)
    }

    fn append(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: Bytes,
    ) -> Result<()> {
        self.add_entry(ledger_id, entry_id, lac, payload, LEDGER_STORE_KEY)
    }

    fn fence(&self, ledger_id: LedgerId) -> Result<()> {
        self.fence_ledger(ledger_id, LEDGER_STORE_KEY)
    }

    fn recover(&self, ledger_id: LedgerId) -> Result<i64> {
        self.fence_ledger(ledger_id, LEDGER_STORE_KEY)?;
        self.last_entry_id(ledger_id)
    }

    fn close(&self, ledger_id: LedgerId, last_entry_id: i64) -> Result<()> {
        let last = self.last_entry_id(ledger_id)?;
        if last_entry_id < -1 || last_entry_id > last {
            return Err(Error::InvalidArgument(
                "last_entry_id out of range".into(),
            ));
        }
        Ok(())
    }

    fn read(&self, ledger_id: LedgerId, from_entry_id: EntryId, max: usize) -> Result<Vec<Entry>> {
        self.read_entries(ledger_id, from_entry_id, max)
    }

    fn delete(&self, ledger_id: LedgerId) -> Result<()> {
        self.delete_ledger(ledger_id)
    }
}
