//! In-process rereplicate helpers (M3 unit e2e; no gRPC).

use std::collections::HashMap;
use std::thread;
use std::time::Duration;

use open_ledger::{Bookie, Error, LedgerMetaStore, MetaState, Result};

use crate::copy::{copy_fragment, fragment_end, CopyProgress};
use crate::task::RereplicateTask;

/// Copy missing-bookie fragments onto `local` and CAS ensemble ids (or repair in place).
///
/// Used by unit tests and as the bookie-agnostic core of AutoRecovery.
///
/// Spare path (`local_bookie_id != missing`): copy then CAS-replace the slot.
/// In-place path (`local_bookie_id == missing`): copy onto the returned bookie
/// and keep the ensemble membership unchanged.
///
/// Returns `Ok(true)` when spare ensemble no longer lists missing, or inplace
/// copy finished for all fragments that listed the missing bookie.
#[allow(clippy::too_many_arguments)]
pub fn rereplicate_task(
    metas: &dyn LedgerMetaStore,
    task: &RereplicateTask,
    local_bookie_id: &str,
    local: &dyn Bookie,
    bookies: &HashMap<String, &dyn Bookie>,
    open_ledger_grace: Duration,
    entry_interval: Duration,
    mut byte_budget: Option<usize>,
) -> Result<bool> {
    let inplace = local_bookie_id == task.missing_bookie;
    let mut meta = metas.get(task.ledger_id)?;
    // Ensure local storage exists (idempotent; same master key).
    local.create_ledger(task.ledger_id, &meta.master_key)?;
    let mut changed = false;
    let mut touched = false;

    for frag_idx in 0..meta.fragments.len() {
        let ensemble = &meta.fragments[frag_idx].ensemble;
        let has_missing = ensemble.iter().any(|b| b == &task.missing_bookie);
        if !has_missing {
            continue;
        }
        // Spare: skip if local already in ensemble. In-place: local == missing.
        if !inplace && ensemble.iter().any(|b| b == local_bookie_id) {
            continue;
        }
        touched = true;

        let is_last = frag_idx + 1 == meta.fragments.len();
        if meta.state == MetaState::Open && is_last {
            thread::sleep(open_ledger_grace);
            meta = metas.get(task.ledger_id)?;
            if meta.state == MetaState::Open {
                fence_open_sources(&meta, frag_idx, &task.missing_bookie, local, bookies);
            }
        }

        let end = fragment_end(&meta, frag_idx);
        let sources: Vec<&dyn Bookie> = meta.fragments[frag_idx]
            .ensemble
            .iter()
            .filter(|b| b.as_str() != task.missing_bookie)
            .filter_map(|b| bookies.get(b).copied())
            .collect();
        let mut copied_entries = 0u64;
        let mut copied_bytes = 0u64;
        if copy_fragment(
            &meta,
            frag_idx,
            end,
            local,
            &sources,
            inplace,
            entry_interval,
            &mut byte_budget,
            &mut copied_entries,
            &mut copied_bytes,
        )? == CopyProgress::BudgetHit
        {
            // Stop before CAS so a partial copy does not claim the ensemble slot.
            return Ok(false);
        }

        if inplace {
            changed = true;
            continue;
        }

        meta = metas.get(task.ledger_id)?;
        let mut next = meta.clone();
        for bookie in &mut next.fragments[frag_idx].ensemble {
            if bookie == &task.missing_bookie {
                *bookie = local_bookie_id.to_string();
            }
        }
        match metas.compare_and_swap(meta.meta_version, next) {
            Ok(updated) => {
                meta = updated;
                changed = true;
            }
            Err(Error::VersionConflict(_)) => return Ok(false),
            Err(err) => return Err(err),
        }
    }

    if inplace {
        return Ok(changed || !touched);
    }
    Ok(changed && !ledger_still_missing(&meta, &task.missing_bookie))
}

fn fence_open_sources(
    meta: &open_ledger::LedgerMeta,
    frag_idx: usize,
    missing: &str,
    local: &dyn Bookie,
    bookies: &HashMap<String, &dyn Bookie>,
) {
    for bookie_id in &meta.fragments[frag_idx].ensemble {
        if bookie_id == missing {
            continue;
        }
        if let Some(b) = bookies.get(bookie_id) {
            let _ = b.fence_ledger(meta.ledger_id, &meta.master_key);
        }
    }
    let _ = local.fence_ledger(meta.ledger_id, &meta.master_key);
}

fn ledger_still_missing(meta: &open_ledger::LedgerMeta, missing: &str) -> bool {
    meta.fragments
        .iter()
        .any(|f| f.ensemble.iter().any(|b| b == missing))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coord::MemoryCoordStore;
    use crate::meta_store::OxiaMetaStore;
    use crate::registry::{BookieInfo, BookieRegistry};
    use crate::task::{enqueue_task, list_tasks};
    use open_ledger::{
        append_entry, close_ledger, create_open_ledger, Bookie, MemoryBookie, Quorum,
    };
    use std::sync::Arc;

    #[test]
    fn auditor_style_rereplicate_replaces_missing_bookie() {
        let coord = Arc::new(MemoryCoordStore::new());
        let metas = OxiaMetaStore::new(Arc::clone(&coord));
        let b0 = MemoryBookie::new();
        let b1 = MemoryBookie::new();
        let b2 = MemoryBookie::new();
        let b3 = MemoryBookie::new(); // replacement target
        let map: HashMap<String, &dyn Bookie> = [
            ("b0".into(), &b0 as &dyn Bookie),
            ("b1".into(), &b1 as &dyn Bookie),
            ("b2".into(), &b2 as &dyn Bookie),
            ("b3".into(), &b3 as &dyn Bookie),
        ]
        .into_iter()
        .collect();

        let meta = create_open_ledger(
            &metas,
            &map,
            1,
            Quorum { e: 3, qw: 3, qa: 2 },
            vec!["b0".into(), "b1".into(), "b2".into()],
            b"k",
        )
        .unwrap();
        append_entry(&map, &meta, 0, -1, bytes::Bytes::from_static(b"e0")).unwrap();
        append_entry(&map, &meta, 1, 0, bytes::Bytes::from_static(b"e1")).unwrap();
        close_ledger(&metas, 1, 1).unwrap();

        let reg = BookieRegistry::new(Arc::clone(&coord));
        for id in ["b0", "b1", "b3"] {
            reg.register(&BookieInfo::new(id, format!("{id}:3181")))
                .unwrap();
        }

        let task = RereplicateTask {
            ledger_id: 1,
            missing_bookie: "b2".into(),
            from_entry_id: 0,
            to_entry_id: -1,
            attempts: 0,
            not_before_unix: 0,
        };
        enqueue_task(coord.as_ref(), &task).unwrap();
        assert_eq!(list_tasks(coord.as_ref()).unwrap().len(), 1);

        let done = rereplicate_task(
            &metas,
            &task,
            "b3",
            &b3,
            &map,
            Duration::ZERO,
            Duration::ZERO,
            None,
        )
        .unwrap();
        assert!(done);
        let updated = metas.get(1).unwrap();
        assert!(!updated.fragments[0].ensemble.iter().any(|b| b == "b2"));
        assert!(updated.fragments[0].ensemble.iter().any(|b| b == "b3"));
        assert_eq!(b3.read_entry(1, 0).unwrap().payload.as_ref(), b"e0");
        assert_eq!(b3.read_entry(1, 1).unwrap().payload.as_ref(), b"e1");
    }

    #[test]
    fn byte_budget_stops_mid_copy() {
        let coord = Arc::new(MemoryCoordStore::new());
        let metas = OxiaMetaStore::new(Arc::clone(&coord));
        let b0 = MemoryBookie::new();
        let b1 = MemoryBookie::new();
        let b2 = MemoryBookie::new();
        let b3 = MemoryBookie::new();
        let map: HashMap<String, &dyn Bookie> = [
            ("b0".into(), &b0 as &dyn Bookie),
            ("b1".into(), &b1 as &dyn Bookie),
            ("b2".into(), &b2 as &dyn Bookie),
            ("b3".into(), &b3 as &dyn Bookie),
        ]
        .into_iter()
        .collect();
        let meta = create_open_ledger(
            &metas,
            &map,
            2,
            Quorum { e: 3, qw: 3, qa: 2 },
            vec!["b0".into(), "b1".into(), "b2".into()],
            b"k",
        )
        .unwrap();
        // Two 4-byte payloads.
        append_entry(&map, &meta, 0, -1, bytes::Bytes::from_static(b"aaaa")).unwrap();
        append_entry(&map, &meta, 1, 0, bytes::Bytes::from_static(b"bbbb")).unwrap();
        close_ledger(&metas, 2, 1).unwrap();

        let task = RereplicateTask {
            ledger_id: 2,
            missing_bookie: "b2".into(),
            from_entry_id: 0,
            to_entry_id: -1,
            attempts: 0,
            not_before_unix: 0,
        };
        let done = rereplicate_task(
            &metas,
            &task,
            "b3",
            &b3,
            &map,
            Duration::ZERO,
            Duration::ZERO,
            Some(4), // only first entry fits cleanly; second zeroes budget
        )
        .unwrap();
        assert!(!done);
        // First entry copied; ensemble not swapped yet (budget hit before CAS).
        assert!(b3.read_entry(2, 0).is_ok());
        assert!(b3.read_entry(2, 1).is_err());
        let meta = metas.get(2).unwrap();
        assert!(meta.fragments[0].ensemble.iter().any(|b| b == "b2"));

        // Next tick: skip the local prefix and finish the remaining entry.
        let done = rereplicate_task(
            &metas,
            &task,
            "b3",
            &b3,
            &map,
            Duration::ZERO,
            Duration::ZERO,
            Some(4),
        )
        .unwrap();
        assert!(done);
        assert_eq!(b3.read_entry(2, 1).unwrap().payload.as_ref(), b"bbbb");
        let meta = metas.get(2).unwrap();
        assert!(!meta.fragments[0].ensemble.iter().any(|b| b == "b2"));
        assert!(meta.fragments[0].ensemble.iter().any(|b| b == "b3"));
    }

    #[test]
    fn e1_inplace_completes_when_local_holds_tail() {
        let coord = Arc::new(MemoryCoordStore::new());
        let metas = OxiaMetaStore::new(Arc::clone(&coord));
        let b0 = MemoryBookie::new();
        let spare = MemoryBookie::new();
        let map: HashMap<String, &dyn Bookie> =
            [("b0".into(), &b0 as &dyn Bookie)].into_iter().collect();

        let meta = create_open_ledger(
            &metas,
            &map,
            4,
            Quorum { e: 1, qw: 1, qa: 1 },
            vec!["b0".into()],
            b"k",
        )
        .unwrap();
        append_entry(&map, &meta, 0, -1, bytes::Bytes::from_static(b"e0")).unwrap();
        append_entry(&map, &meta, 1, 0, bytes::Bytes::from_static(b"e1")).unwrap();
        close_ledger(&metas, 4, 1).unwrap();

        let task = RereplicateTask {
            ledger_id: 4,
            missing_bookie: "b0".into(),
            from_entry_id: 0,
            to_entry_id: -1,
            attempts: 0,
            not_before_unix: 0,
        };
        let done = rereplicate_task(
            &metas,
            &task,
            "b0",
            &b0,
            &map,
            Duration::ZERO,
            Duration::ZERO,
            None,
        )
        .unwrap();
        assert!(done);
        assert!(metas.get(4).unwrap().fragments[0]
            .ensemble
            .iter()
            .any(|b| b == "b0"));

        let spare_map: HashMap<String, &dyn Bookie> = [
            ("b0".into(), &b0 as &dyn Bookie),
            ("spare".into(), &spare as &dyn Bookie),
        ]
        .into_iter()
        .collect();
        let err = rereplicate_task(
            &metas,
            &task,
            "spare",
            &spare,
            &spare_map,
            Duration::ZERO,
            Duration::ZERO,
            None,
        )
        .unwrap_err();
        assert!(matches!(err, open_ledger::Error::NotEnoughBookies));
    }

    #[test]
    fn repair_in_place_keeps_ensemble_and_restores_entries() {
        let coord = Arc::new(MemoryCoordStore::new());
        let metas = OxiaMetaStore::new(Arc::clone(&coord));
        let b0 = MemoryBookie::new();
        let b1 = MemoryBookie::new();
        let b2 = MemoryBookie::new();
        let map: HashMap<String, &dyn Bookie> = [
            ("b0".into(), &b0 as &dyn Bookie),
            ("b1".into(), &b1 as &dyn Bookie),
            ("b2".into(), &b2 as &dyn Bookie),
        ]
        .into_iter()
        .collect();

        let meta = create_open_ledger(
            &metas,
            &map,
            3,
            Quorum { e: 3, qw: 3, qa: 2 },
            vec!["b0".into(), "b1".into(), "b2".into()],
            b"k",
        )
        .unwrap();
        append_entry(&map, &meta, 0, -1, bytes::Bytes::from_static(b"e0")).unwrap();
        append_entry(&map, &meta, 1, 0, bytes::Bytes::from_static(b"e1")).unwrap();
        close_ledger(&metas, 3, 1).unwrap();

        // Simulate wipe: empty local storage for b2 while ensemble still lists it.
        let b2_empty = MemoryBookie::new();
        let map_repair: HashMap<String, &dyn Bookie> = [
            ("b0".into(), &b0 as &dyn Bookie),
            ("b1".into(), &b1 as &dyn Bookie),
            ("b2".into(), &b2_empty as &dyn Bookie),
        ]
        .into_iter()
        .collect();

        let task = RereplicateTask {
            ledger_id: 3,
            missing_bookie: "b2".into(),
            from_entry_id: 0,
            to_entry_id: -1,
            attempts: 0,
            not_before_unix: 0,
        };
        let done = rereplicate_task(
            &metas,
            &task,
            "b2",
            &b2_empty,
            &map_repair,
            Duration::ZERO,
            Duration::ZERO,
            None,
        )
        .unwrap();
        assert!(done);
        let updated = metas.get(3).unwrap();
        assert!(updated.fragments[0].ensemble.iter().any(|b| b == "b2"));
        assert_eq!(b2_empty.read_entry(3, 0).unwrap().payload.as_ref(), b"e0");
        assert_eq!(b2_empty.read_entry(3, 1).unwrap().payload.as_ref(), b"e1");
    }
}
