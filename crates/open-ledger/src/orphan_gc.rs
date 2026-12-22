//! Orphan ledger GC (design §10).
//!
//! Primary path: [`mark_orphan`] → grace → [`reap_orphans`].
//! Optional reconciliation: pass a **complete** upper-layer reference set so aged,
//! unmarked ledgers absent from the snapshot can also be reaped.

use std::collections::{HashMap, HashSet};

use crate::error::{Error, Result};
use crate::ledger_meta::{unix_now_ms, LedgerMeta, LedgerMetaStore};
use crate::store::Bookie;
use crate::types::{BookieId, LedgerId, MetaState};

/// Default grace before a marked (or unreferenced) orphan may be deleted: 1 hour.
pub const DEFAULT_ORPHAN_GRACE_MS: u64 = 60 * 60 * 1000;

/// CAS `orphanMarked=true` on an existing ledger (idempotent).
pub fn mark_orphan(metas: &dyn LedgerMetaStore, ledger_id: LedgerId) -> Result<LedgerMeta> {
    let mut meta = metas.get(ledger_id)?;
    if meta.is_orphan_marked() {
        return Ok(meta);
    }
    meta.orphan_marked = Some(true);
    metas.compare_and_swap(meta.meta_version, meta)
}

/// Outcome of one [`reap_orphans`] pass, including per-ledger failures.
#[derive(Debug, Default)]
pub struct ReapReport {
    /// Ledger ids whose meta and bookie copies were deleted.
    pub reaped: Vec<LedgerId>,
    /// Ledgers skipped because get/reap failed this tick (retried next tick).
    pub skipped: usize,
}

/// Delete marked orphans (and optionally unreferenced aged ledgers) after `grace_ms`.
///
/// When `referenced` is `Some`, it must be a **complete** same-generation Index export:
/// any ledger not in the set whose `created_at_ms` is older than grace may be reaped
/// even without [`mark_orphan`]. Never pass a sampled / partial set.
///
/// Steps:
/// 1. List every ledger id in metadata.
/// 2. Load meta; skip missing ids.
/// 3. Keep ids that [`should_reap`] accepts.
/// 4. [`reap_one`] each candidate. A single get/reap error skips that id so one
///    stuck ledger cannot stall the rest of the tick.
///
/// Returns [`ReapReport`]. Listing failure still fails the whole pass.
/// If every candidate was skipped and none reaped, returns the last skip error.
pub fn reap_orphans(
    metas: &dyn LedgerMetaStore,
    bookies: &HashMap<BookieId, &dyn Bookie>,
    grace_ms: u64,
    referenced: Option<&HashSet<LedgerId>>,
) -> Result<Vec<LedgerId>> {
    Ok(reap_orphans_report(metas, bookies, grace_ms, referenced)?.reaped)
}

/// Same as [`reap_orphans`], but also reports how many ledgers were skipped.
pub fn reap_orphans_report(
    metas: &dyn LedgerMetaStore,
    bookies: &HashMap<BookieId, &dyn Bookie>,
    grace_ms: u64,
    referenced: Option<&HashSet<LedgerId>>,
) -> Result<ReapReport> {
    let now = unix_now_ms();
    let mut report = ReapReport::default();
    let mut last_err: Option<Error> = None;
    let mut candidates = 0usize;
    for ledger_id in metas.list_ledger_ids()? {
        let meta = match metas.get(ledger_id) {
            Ok(m) => m,
            Err(Error::NotFound(_)) => continue,
            Err(e) => {
                report.skipped += 1;
                last_err = Some(e);
                continue;
            }
        };
        if !should_reap(&meta, now, grace_ms, referenced) {
            continue;
        }
        candidates += 1;
        match reap_one(metas, bookies, meta) {
            Ok(true) => report.reaped.push(ledger_id),
            Ok(false) => {}
            Err(e) => {
                report.skipped += 1;
                last_err = Some(e);
            }
        }
    }
    if report.reaped.is_empty() && candidates > 0 && report.skipped == candidates {
        if let Some(e) = last_err {
            return Err(e);
        }
    }
    Ok(report)
}

fn should_reap(
    meta: &LedgerMeta,
    now_ms: u64,
    grace_ms: u64,
    referenced: Option<&HashSet<LedgerId>>,
) -> bool {
    let created = meta.created_at_ms.unwrap_or(0);
    if now_ms.saturating_sub(created) < grace_ms {
        return false;
    }
    if meta.is_orphan_marked() {
        return true;
    }
    match referenced {
        Some(refs) => !refs.contains(&meta.ledger_id),
        None => false,
    }
}

/// Fence ensembles, close metadata, delete bookie copies, drop meta.
fn reap_one(
    metas: &dyn LedgerMetaStore,
    bookies: &HashMap<BookieId, &dyn Bookie>,
    mut meta: LedgerMeta,
) -> Result<bool> {
    let ledger_id = meta.ledger_id;
    let key = meta.master_key.clone();

    let mut bookie_ids = HashSet::new();
    for frag in &meta.fragments {
        for id in &frag.ensemble {
            bookie_ids.insert(id.clone());
        }
    }

    for id in &bookie_ids {
        let Some(bookie) = bookies.get(id) else {
            continue;
        };
        match bookie.fence_ledger(ledger_id, &key) {
            Ok(()) | Err(Error::NotFound(_)) => {}
            Err(Error::Unauthorized(_)) => return Err(Error::Unauthorized(ledger_id)),
            Err(_) => {}
        }
    }

    if meta.state != MetaState::Closed {
        let ver = meta.meta_version;
        meta.state = MetaState::Closed;
        if meta.last_entry_id < -1 {
            meta.last_entry_id = -1;
        }
        match metas.compare_and_swap(ver, meta) {
            Ok(_) => {}
            Err(Error::VersionConflict(_)) => {
                let latest = metas.get(ledger_id)?;
                if !should_still_delete(&latest) {
                    return Ok(false);
                }
            }
            Err(Error::NotFound(_)) => return Ok(false),
            Err(e) => return Err(e),
        }
    }

    for id in &bookie_ids {
        let Some(bookie) = bookies.get(id) else {
            continue;
        };
        match bookie.delete_ledger(ledger_id) {
            Ok(()) | Err(Error::NotFound(_)) => {}
            Err(e) => return Err(e),
        }
    }

    match metas.delete(ledger_id) {
        Ok(()) | Err(Error::NotFound(_)) => Ok(true),
        Err(e) => Err(e),
    }
}

fn should_still_delete(meta: &LedgerMeta) -> bool {
    meta.is_orphan_marked() || meta.state == MetaState::Closed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ledger_meta::MemoryMetaStore;
    use crate::memory_bookie::MemoryBookie;
    use crate::store::Bookie;

    #[test]
    fn mark_and_reap_after_grace() {
        let metas = MemoryMetaStore::new();
        let id = metas.allocate_ledger_id().unwrap();
        let mut meta =
            LedgerMeta::new_open(id, crate::types::Quorum::ONE, vec!["b0".into()], b"k").unwrap();
        meta.created_at_ms = Some(1); // ancient
        let meta = metas.create(meta).unwrap();
        let bookie = MemoryBookie::new();
        bookie.create_ledger(id, b"k").unwrap();
        let map: HashMap<BookieId, &dyn Bookie> = [("b0".into(), &bookie as &dyn Bookie)]
            .into_iter()
            .collect();

        assert!(reap_orphans(&metas, &map, DEFAULT_ORPHAN_GRACE_MS, None)
            .unwrap()
            .is_empty());

        mark_orphan(&metas, id).unwrap();
        let reaped = reap_orphans(&metas, &map, 0, None).unwrap();
        assert_eq!(reaped, vec![id]);
        assert!(matches!(metas.get(id), Err(Error::NotFound(_))));
        assert!(bookie.read_entry(id, 0).is_err());
        let _ = meta;
    }

    #[test]
    fn reconciliation_requires_complete_snapshot() {
        let metas = MemoryMetaStore::new();
        let id = metas.allocate_ledger_id().unwrap();
        let mut meta =
            LedgerMeta::new_open(id, crate::types::Quorum::ONE, vec!["b0".into()], b"k").unwrap();
        meta.created_at_ms = Some(1);
        metas.create(meta).unwrap();
        let bookie = MemoryBookie::new();
        bookie.create_ledger(id, b"k").unwrap();
        let map: HashMap<BookieId, &dyn Bookie> = [("b0".into(), &bookie as &dyn Bookie)]
            .into_iter()
            .collect();

        let empty_refs = HashSet::new();
        let reaped = reap_orphans(&metas, &map, 0, Some(&empty_refs)).unwrap();
        assert_eq!(reaped, vec![id]);
    }

    #[test]
    fn marked_past_one_hour_grace_is_eligible() {
        let mut meta =
            LedgerMeta::new_open(10001, crate::types::Quorum::ONE, vec!["b0".into()], b"k")
                .unwrap();
        meta.created_at_ms = Some(1_797_906_654_622);
        meta.orphan_marked = Some(true);
        let now = 1_797_906_654_622 + DEFAULT_ORPHAN_GRACE_MS + 1;
        assert!(should_reap(&meta, now, DEFAULT_ORPHAN_GRACE_MS, None));
        let too_soon = 1_797_906_654_622 + DEFAULT_ORPHAN_GRACE_MS - 1;
        assert!(!should_reap(&meta, too_soon, DEFAULT_ORPHAN_GRACE_MS, None));
    }
}
