//! [`LedgerMetaStore`] backed by a [`CoordStore`] (Oxia or memory).

use std::collections::HashSet;
use std::sync::Mutex;

use open_ledger::keys;
use open_ledger::{Error, LedgerMeta, LedgerMetaStore, Result};

use crate::coord::{CoordStore, PutExpect};

/// How many ledger ids to reserve per coordination CAS (create storms).
const SEQ_BATCH: u64 = 32;

/// Local reservation over `/open-ledger/seq/ledger_id` as half-open `[next, end)`.
#[derive(Debug, Default)]
struct SeqCache {
    /// Next id to hand out.
    next: u64,
    /// Exclusive end of the reserved range (`next == end` ⇒ empty).
    end: u64,
}

impl SeqCache {
    fn take(&mut self) -> Option<u64> {
        if self.next >= self.end {
            return None;
        }
        let id = self.next;
        self.next = self.next.saturating_add(1);
        Some(id)
    }

    fn is_empty(&self) -> bool {
        self.next >= self.end
    }

    /// Replace the local reservation. Caller must uphold `next <= end`.
    fn install(&mut self, next: u64, end: u64) {
        debug_assert!(next <= end, "SeqCache range must be half-open [next, end)");
        self.next = next;
        self.end = end;
    }

    /// Install only when empty so a concurrent refill cannot drop a live batch.
    fn install_if_empty(&mut self, next: u64, end: u64) {
        if self.is_empty() {
            self.install(next, end);
        }
    }

    /// Align with coordination high-water `cur` (value stored on the seq key).
    ///
    /// When `bump_floor` is set (explicit create), also ensure the next allocate is
    /// `> bump_floor` without discarding a still-valid reserved suffix.
    fn observe(&mut self, cur: u64, bump_floor: Option<u64>) {
        let coord_next = cur.saturating_add(1);
        // Reservation owns `[next, end)` after a CAS that stored `end - 1`. If coord
        // advanced past that, drop the stale suffix.
        if self.end > 0 && coord_next > self.end {
            self.install(coord_next, coord_next);
        }
        if let Some(id) = bump_floor {
            self.next = self.next.max(id.saturating_add(1));
            self.end = self.end.max(self.next);
        }
    }
}

/// Ledger metadata in Oxia (or any [`CoordStore`]).
///
/// `LedgerMeta::meta_version` is the Oxia record `version_id`.
/// Maintains `/open-ledger/idx/by-bookie/{bookie}/{ledger}` for Auditor lookups.
pub struct OxiaMetaStore<C: CoordStore> {
    coord: C,
    seq: Mutex<SeqCache>,
}

impl<C: CoordStore> OxiaMetaStore<C> {
    /// Wrap a coordination store.
    pub fn new(coord: C) -> Self {
        Self {
            coord,
            seq: Mutex::new(SeqCache::default()),
        }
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
        old: Option<&LedgerMeta>,
        key: &str,
    ) -> Result<LedgerMeta> {
        let bytes = encode_meta(&meta)?;
        let version = self
            .coord
            .put(key, &bytes, expect, false)
            .map_err(|e| remap_put(e, ledger_id, expect))?;
        meta.meta_version = version_u64(version)?;
        self.sync_bookie_index(old, Some(&meta))?;
        Ok(meta)
    }

    /// Resolve the Oxia key that holds meta for `ledger_id` (canonical or OM WireMeta).
    fn resolve_ledger_rec(&self, ledger_id: u64) -> Result<(String, crate::coord::KvRecord)> {
        match self.coord.get(&keys::ledger_key(ledger_id)) {
            Ok(rec) => Ok((keys::ledger_key(ledger_id), rec)),
            Err(Error::NotFound(_)) => {
                let key = keys::om_wire_ledger_key(ledger_id);
                let rec = self
                    .coord
                    .get(&key)
                    .map_err(|e| remap_not_found(e, ledger_id))?;
                Ok((key, rec))
            }
            Err(e) => Err(remap_not_found(e, ledger_id)),
        }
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
                        Ok(_) => {
                            self.observe_seq(id, Some(id));
                            return Ok(());
                        }
                        Err(Error::AlreadyExists(_)) => continue,
                        Err(e) => return Err(e),
                    }
                }
                Ok(rec) => {
                    let cur = decode_seq(&rec.value)?;
                    if cur >= id {
                        // Skip past the explicit create id; keep a still-valid local batch.
                        self.observe_seq(cur, Some(id));
                        return Ok(());
                    }
                    match self.coord.put(
                        key,
                        &id.to_le_bytes(),
                        PutExpect::Version(rec.version_id),
                        false,
                    ) {
                        Ok(_) => {
                            self.observe_seq(id, Some(id));
                            return Ok(());
                        }
                        Err(Error::VersionConflict(_)) => continue,
                        Err(e) => return Err(e),
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn observe_seq(&self, cur: u64, bump_floor: Option<u64>) {
        self.seq.lock().expect("seq cache").observe(cur, bump_floor);
    }

    /// Reserve `[cur+1, cur+SEQ_BATCH]` on the coordination sequence key.
    fn refill_seq_batch(&self) -> Result<()> {
        let key = keys::ledger_id_seq_key();
        loop {
            match self.coord.get(key) {
                Err(Error::NotFound(_)) => {
                    let end = SEQ_BATCH;
                    match self
                        .coord
                        .put(key, &end.to_le_bytes(), PutExpect::NotExists, false)
                    {
                        Ok(_) => {
                            self.seq
                                .lock()
                                .expect("seq cache")
                                .install_if_empty(1, end.saturating_add(1));
                            return Ok(());
                        }
                        Err(Error::AlreadyExists(_)) => continue,
                        Err(e) => return Err(e),
                    }
                }
                Ok(rec) => {
                    let cur = decode_seq(&rec.value)?;
                    let end = cur.checked_add(SEQ_BATCH).ok_or_else(|| {
                        Error::InvalidArgument("ledger id sequence overflow".into())
                    })?;
                    match self.coord.put(
                        key,
                        &end.to_le_bytes(),
                        PutExpect::Version(rec.version_id),
                        false,
                    ) {
                        Ok(_) => {
                            // Another thread may have filled the cache while we CAS'd;
                            // keep that batch and abandon this claim locally.
                            self.seq
                                .lock()
                                .expect("seq cache")
                                .install_if_empty(cur.saturating_add(1), end.saturating_add(1));
                            return Ok(());
                        }
                        Err(Error::VersionConflict(_)) => continue,
                        Err(e) => return Err(e),
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn sync_bookie_index(&self, old: Option<&LedgerMeta>, new: Option<&LedgerMeta>) -> Result<()> {
        let Some(ledger_id) = new.or(old).map(|m| m.ledger_id) else {
            return Ok(());
        };
        let before = ensemble_bookies(old);
        let after = ensemble_bookies(new);
        for bookie in before.difference(&after) {
            // Best-effort: stale index rows are filtered again via ledger meta load.
            let _ = self
                .coord
                .delete(&keys::bookie_ledger_key(bookie, ledger_id), None);
        }
        for bookie in after.difference(&before) {
            self.coord.put(
                &keys::bookie_ledger_key(bookie, ledger_id),
                &[],
                PutExpect::Any,
                false,
            )?;
        }
        Ok(())
    }
}

impl<C: CoordStore> LedgerMetaStore for OxiaMetaStore<C> {
    fn get(&self, ledger_id: u64) -> Result<LedgerMeta> {
        let (_key, rec) = self.resolve_ledger_rec(ledger_id)?;
        let mut meta: LedgerMeta = decode_meta(&rec.value)?;
        meta.ledger_id = ledger_id;
        meta.meta_version = version_u64(rec.version_id)?;
        Ok(meta)
    }

    fn create(&self, meta: LedgerMeta) -> Result<LedgerMeta> {
        let ledger_id = meta.ledger_id;
        let mut stored = meta;
        stored.meta_version = 0;
        let out = self.put_meta(
            ledger_id,
            stored,
            PutExpect::NotExists,
            None,
            &keys::ledger_key(ledger_id),
        )?;
        self.bump_seq_at_least(ledger_id)?;
        Ok(out)
    }

    fn compare_and_swap(&self, expected_version: u64, meta: LedgerMeta) -> Result<LedgerMeta> {
        let ledger_id = meta.ledger_id;
        let (key, rec) = self.resolve_ledger_rec(ledger_id)?;
        let mut old: LedgerMeta = decode_meta(&rec.value)?;
        old.ledger_id = ledger_id;
        old.meta_version = version_u64(rec.version_id)?;
        if old.meta_version != expected_version {
            return Err(Error::VersionConflict(ledger_id));
        }
        let expected = version_i64(expected_version)?;
        let mut stored = meta;
        stored.meta_version = expected_version;
        // CAS back to the same key (canonical `ledgers/` or legacy OM `led/`).
        self.put_meta(
            ledger_id,
            stored,
            PutExpect::Version(expected),
            Some(&old),
            &key,
        )
    }

    fn allocate_ledger_id(&self) -> Result<u64> {
        loop {
            if let Some(id) = self.seq.lock().expect("seq cache").take() {
                return Ok(id);
            }
            self.refill_seq_batch()?;
        }
    }

    fn list_ledger_ids(&self) -> Result<Vec<u64>> {
        let mut ids = Vec::new();
        for (prefix, end) in [
            (keys::ledgers_prefix(), keys::ledgers_prefix_end()),
            (
                keys::om_wire_ledgers_prefix(),
                keys::om_wire_ledgers_prefix_end(),
            ),
        ] {
            for rec in self.coord.range_scan(prefix, end)? {
                if let Some(id) = keys::parse_ledger_id_suffix(&rec.key, prefix) {
                    ids.push(id);
                }
            }
        }
        ids.sort_unstable();
        ids.dedup();
        Ok(ids)
    }

    fn delete(&self, ledger_id: u64) -> Result<()> {
        let old = match self.get(ledger_id) {
            Ok(m) => Some(m),
            Err(Error::NotFound(_)) => None,
            Err(e) => return Err(e),
        };
        // Delete whichever key exists (canonical and/or legacy OM WireMeta).
        for key in [
            keys::ledger_key(ledger_id),
            keys::om_wire_ledger_key(ledger_id),
        ] {
            match self.coord.delete(&key, None) {
                Ok(()) | Err(Error::NotFound(_)) => {}
                Err(e) => return Err(e),
            }
        }
        if let Some(meta) = old.as_ref() {
            self.sync_bookie_index(Some(meta), None)?;
        }
        Ok(())
    }
}

fn ensemble_bookies(meta: Option<&LedgerMeta>) -> HashSet<String> {
    let Some(meta) = meta else {
        return HashSet::new();
    };
    meta.fragments
        .iter()
        .flat_map(|frag| frag.ensemble.iter().cloned())
        .collect()
}

fn encode_meta(meta: &LedgerMeta) -> Result<Vec<u8>> {
    serde_json::to_vec(meta).map_err(|e| Error::Codec(format!("ledger meta json: {e}")))
}

fn decode_meta(bytes: &[u8]) -> Result<LedgerMeta> {
    match serde_json::from_slice::<LedgerMeta>(bytes) {
        Ok(meta) => Ok(meta),
        Err(native_err) => decode_om_wire_meta(bytes).map_err(|om_err| {
            Error::Codec(format!(
                "ledger meta json: native={native_err}; om-wire={om_err}"
            ))
        }),
    }
}

/// Flat WireMeta historically written by open-message brokers under `/open-ledger/led/`.
#[derive(serde::Deserialize)]
struct OmWireMeta {
    ledger_id: u64,
    e: u32,
    qw: u32,
    qa: u32,
    state: String,
    last_entry_id: i64,
    fragments: Vec<OmWireFragment>,
    master_key_b64: String,
    #[serde(default)]
    meta_version: u64,
    #[serde(default)]
    created_at_ms: Option<u64>,
    #[serde(default)]
    orphan_marked: Option<bool>,
}

#[derive(serde::Deserialize)]
struct OmWireFragment {
    first_entry_id: u64,
    ensemble: Vec<String>,
}

fn decode_om_wire_meta(bytes: &[u8]) -> Result<LedgerMeta> {
    use base64::{engine::general_purpose::STANDARD as B64, Engine};
    use open_ledger::{Fragment, MetaState, Quorum};

    let wire: OmWireMeta = serde_json::from_slice(bytes)
        .map_err(|e| Error::Codec(format!("om wire meta json: {e}")))?;
    let state = match wire.state.as_str() {
        "OPEN" | "Open" => MetaState::Open,
        "IN_RECOVERY" | "InRecovery" => MetaState::InRecovery,
        "CLOSED" | "Closed" => MetaState::Closed,
        other => {
            return Err(Error::Codec(format!("om wire meta unknown state {other}")));
        }
    };
    let master_key = B64
        .decode(wire.master_key_b64.as_bytes())
        .map_err(|e| Error::Codec(format!("om wire meta master key: {e}")))?;
    Ok(LedgerMeta {
        ledger_id: wire.ledger_id,
        quorum: Quorum {
            e: wire.e,
            qw: wire.qw,
            qa: wire.qa,
        },
        state,
        last_entry_id: wire.last_entry_id,
        fragments: wire
            .fragments
            .into_iter()
            .map(|f| Fragment {
                first_entry_id: f.first_entry_id,
                ensemble: f.ensemble,
            })
            .collect(),
        master_key,
        meta_version: wire.meta_version,
        offload_location: None,
        created_at_ms: wire.created_at_ms,
        orphan_marked: wire.orphan_marked,
    })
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
        let swapped = store.compare_and_swap(created.meta_version, next).unwrap();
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

    #[test]
    fn allocate_batches_reduce_coord_puts() {
        let coord = MemoryCoordStore::new();
        let store = OxiaMetaStore::new(coord);
        for i in 1..=SEQ_BATCH {
            assert_eq!(store.allocate_ledger_id().unwrap(), i);
        }
        // Next id requires a refill CAS.
        assert_eq!(store.allocate_ledger_id().unwrap(), SEQ_BATCH + 1);
    }

    #[test]
    fn bookie_index_tracks_ensemble() {
        let store = OxiaMetaStore::new(MemoryCoordStore::new());
        let meta = LedgerMeta::new_open(
            1,
            Quorum { e: 2, qw: 2, qa: 1 },
            vec!["b0".into(), "b1".into()],
            b"k",
        )
        .unwrap();
        store.create(meta).unwrap();
        let prefix = keys::bookie_ledgers_prefix("b0");
        let end = keys::bookie_ledgers_prefix_end("b0");
        let recs = store.coord().range_scan(&prefix, &end).unwrap();
        assert_eq!(recs.len(), 1);
        assert!(recs[0].key.ends_with("/1"));

        store.delete(1).unwrap();
        assert!(store.coord().range_scan(&prefix, &end).unwrap().is_empty());
    }
}
