//! [`LedgerMetaStore`] backed by a [`CoordStore`] (Oxia or memory).

use open_ledger::keys;
use open_ledger::{Error, LedgerMeta, LedgerMetaStore, Result};

use crate::coord::{CoordStore, PutExpect};

/// Ledger metadata in Oxia (or any [`CoordStore`]).
///
/// `LedgerMeta::meta_version` is the Oxia record `version_id`.
pub struct OxiaMetaStore<C: CoordStore> {
    coord: C,
}

impl<C: CoordStore> OxiaMetaStore<C> {
    /// Wrap a coordination store.
    pub fn new(coord: C) -> Self {
        Self { coord }
    }

    /// Borrow the underlying store (registry / recovery share it).
    pub fn coord(&self) -> &C {
        &self.coord
    }

    fn put_meta(
        &self,
        ledger_id: u64,
        mut meta: LedgerMeta,
        expect: PutExpect,
    ) -> Result<LedgerMeta> {
        let bytes = encode_meta(&meta)?;
        let version = self
            .coord
            .put(&keys::ledger_key(ledger_id), &bytes, expect, false)
            .map_err(|e| remap_put(e, ledger_id, expect))?;
        meta.meta_version = version_u64(version)?;
        Ok(meta)
    }

    /// Advance `/open-ledger/seq/ledger_id` so the next allocate is `> id`.
    fn bump_seq_at_least(&self, id: u64) -> Result<()> {
        let key = keys::ledger_id_seq_key();
        loop {
            match self.coord.get(key) {
                Err(Error::NotFound(_)) => {
                    match self
                        .coord
                        .put(key, &id.to_le_bytes(), PutExpect::NotExists, false)
                    {
                        Ok(_) => return Ok(()),
                        Err(Error::AlreadyExists(_)) => continue,
                        Err(e) => return Err(e),
                    }
                }
                Ok(rec) => {
                    let cur = decode_seq(&rec.value)?;
                    if cur >= id {
                        return Ok(());
                    }
                    match self.coord.put(
                        key,
                        &id.to_le_bytes(),
                        PutExpect::Version(rec.version_id),
                        false,
                    ) {
                        Ok(_) => return Ok(()),
                        Err(Error::VersionConflict(_)) => continue,
                        Err(e) => return Err(e),
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }
}

impl<C: CoordStore> LedgerMetaStore for OxiaMetaStore<C> {
    fn get(&self, ledger_id: u64) -> Result<LedgerMeta> {
        let rec = self
            .coord
            .get(&keys::ledger_key(ledger_id))
            .map_err(|e| remap_not_found(e, ledger_id))?;
        let mut meta: LedgerMeta = decode_meta(&rec.value)?;
        meta.ledger_id = ledger_id;
        meta.meta_version = version_u64(rec.version_id)?;
        Ok(meta)
    }

    fn create(&self, meta: LedgerMeta) -> Result<LedgerMeta> {
        let ledger_id = meta.ledger_id;
        let mut stored = meta;
        stored.meta_version = 0;
        let out = self.put_meta(ledger_id, stored, PutExpect::NotExists)?;
        self.bump_seq_at_least(ledger_id)?;
        Ok(out)
    }

    fn compare_and_swap(&self, expected_version: u64, meta: LedgerMeta) -> Result<LedgerMeta> {
        let ledger_id = meta.ledger_id;
        let expected = version_i64(expected_version)?;
        let mut stored = meta;
        stored.meta_version = expected_version;
        self.put_meta(ledger_id, stored, PutExpect::Version(expected))
    }

    fn allocate_ledger_id(&self) -> Result<u64> {
        let key = keys::ledger_id_seq_key();
        loop {
            match self.coord.get(key) {
                Err(Error::NotFound(_)) => {
                    match self
                        .coord
                        .put(key, &1u64.to_le_bytes(), PutExpect::NotExists, false)
                    {
                        Ok(_) => return Ok(1),
                        Err(Error::AlreadyExists(_)) => continue,
                        Err(e) => return Err(e),
                    }
                }
                Ok(rec) => {
                    let cur = decode_seq(&rec.value)?;
                    let next = cur.checked_add(1).ok_or_else(|| {
                        Error::InvalidArgument("ledger id sequence overflow".into())
                    })?;
                    match self.coord.put(
                        key,
                        &next.to_le_bytes(),
                        PutExpect::Version(rec.version_id),
                        false,
                    ) {
                        Ok(_) => return Ok(next),
                        Err(Error::VersionConflict(_)) => continue,
                        Err(e) => return Err(e),
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn list_ledger_ids(&self) -> Result<Vec<u64>> {
        let recs = self
            .coord
            .range_scan(keys::ledgers_prefix(), keys::ledgers_prefix_end())?;
        let mut ids = Vec::with_capacity(recs.len());
        for rec in recs {
            if let Some(id) = keys::parse_ledger_id_suffix(&rec.key, keys::ledgers_prefix()) {
                ids.push(id);
            }
        }
        ids.sort_unstable();
        Ok(ids)
    }

    fn delete(&self, ledger_id: u64) -> Result<()> {
        self.coord
            .delete(&keys::ledger_key(ledger_id), None)
            .map_err(|e| remap_not_found(e, ledger_id))
    }
}

fn encode_meta(meta: &LedgerMeta) -> Result<Vec<u8>> {
    serde_json::to_vec(meta).map_err(|e| Error::Codec(format!("ledger meta json: {e}")))
}

fn decode_meta(bytes: &[u8]) -> Result<LedgerMeta> {
    serde_json::from_slice(bytes).map_err(|e| Error::Codec(format!("ledger meta json: {e}")))
}

fn decode_seq(bytes: &[u8]) -> Result<u64> {
    let arr: [u8; 8] = bytes
        .try_into()
        .map_err(|_| Error::Codec("ledger id seq must be 8 bytes".into()))?;
    Ok(u64::from_le_bytes(arr))
}

fn version_u64(v: i64) -> Result<u64> {
    u64::try_from(v).map_err(|_| Error::InvalidArgument(format!("oxia version_id {v}")))
}

fn version_i64(v: u64) -> Result<i64> {
    i64::try_from(v).map_err(|_| Error::InvalidArgument(format!("meta_version {v} too large")))
}

fn remap_not_found(err: Error, ledger_id: u64) -> Error {
    match err {
        Error::NotFound(_) => Error::NotFound(ledger_id),
        other => other,
    }
}

fn remap_put(err: Error, ledger_id: u64, expect: PutExpect) -> Error {
    match (expect, err) {
        (PutExpect::NotExists, Error::AlreadyExists(_) | Error::VersionConflict(_)) => {
            Error::AlreadyExists(ledger_id)
        }
        (PutExpect::Version(_), Error::NotFound(_)) => Error::NotFound(ledger_id),
        (PutExpect::Version(_), Error::VersionConflict(_)) => Error::VersionConflict(ledger_id),
        (_, other) => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coord::MemoryCoordStore;
    use open_ledger::{MetaState, Quorum};

    #[test]
    fn create_get_cas_roundtrip() {
        let store = OxiaMetaStore::new(MemoryCoordStore::new());
        let meta = LedgerMeta::new_open(7, Quorum::ONE, vec!["b0".into()], b"k").unwrap();
        let created = store.create(meta).unwrap();
        assert!(created.meta_version > 0);
        let got = store.get(7).unwrap();
        assert_eq!(got.ledger_id, 7);
        assert_eq!(got.meta_version, created.meta_version);

        let mut next = got.clone();
        next.state = MetaState::Closed;
        next.last_entry_id = 3;
        let swapped = store
            .compare_and_swap(created.meta_version, next)
            .unwrap();
        assert_eq!(swapped.state, MetaState::Closed);
        assert_ne!(swapped.meta_version, created.meta_version);

        assert!(matches!(
            store.compare_and_swap(created.meta_version, swapped.clone()),
            Err(Error::VersionConflict(7))
        ));
    }

    #[test]
    fn allocate_is_monotonic_and_avoids_create_collision() {
        let store = OxiaMetaStore::new(MemoryCoordStore::new());
        assert_eq!(store.allocate_ledger_id().unwrap(), 1);
        assert_eq!(store.allocate_ledger_id().unwrap(), 2);
        let meta = LedgerMeta::new_open(10, Quorum::ONE, vec!["b0".into()], b"k").unwrap();
        store.create(meta).unwrap();
        assert_eq!(store.allocate_ledger_id().unwrap(), 11);
        assert_eq!(store.list_ledger_ids().unwrap(), vec![10]);
        store.delete(10).unwrap();
        assert!(store.list_ledger_ids().unwrap().is_empty());
    }
}
