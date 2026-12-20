//! Shared fragment copy for AutoRecovery (in-process tests and gRPC worker).
//!
//! Resume rule: entries already stored on the **local** bookie are skipped and
//! do not consume `max_copy_bytes_per_tick`. Progress is therefore per worker
//! bookie, not a shared task cursor (two workers write different disks).

use std::collections::HashSet;
use std::thread;
use std::time::Duration;

use bytes::Bytes;
use open_ledger::{Bookie, Entry, EntryId, Error, LedgerId, LedgerMeta, MetaState, Result};

use crate::grpc_bookie::RemoteBookie;

/// Entries fetched per `read_entries` while copying a fragment.
pub(crate) const COPY_READ_BATCH: u32 = 64;

/// Outcome of copying one fragment's entries onto the local bookie.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CopyProgress {
    /// Fragment copy finished for this pass (reached end bound, or stopped at first hole).
    Done,
    /// Byte budget exhausted; stop before ensemble CAS.
    BudgetHit,
}

/// Bookie surface needed while copying a fragment onto the local replica.
pub(crate) trait ReplicaCopy {
    /// Entry ids stored on this bookie, ascending.
    fn list_entry_ids(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>>;

    /// Read one entry.
    fn read_one(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry>;

    /// Read up to `max` entries with `entry_id >= from_entry_id` (gaps skipped).
    fn read_batch(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: u32,
    ) -> Result<Vec<Entry>>;

    /// Recovery-add one entry onto this bookie.
    fn recovery_add(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: Bytes,
        master_key: &[u8],
    ) -> Result<()>;
}

impl ReplicaCopy for RemoteBookie {
    fn list_entry_ids(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
        self.list_entries(ledger_id)
    }

    fn read_one(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
        self.read_entry(ledger_id, entry_id)
    }

    fn read_batch(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: u32,
    ) -> Result<Vec<Entry>> {
        self.read_entries(ledger_id, from_entry_id, max)
    }

    fn recovery_add(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: Bytes,
        master_key: &[u8],
    ) -> Result<()> {
        self.recovery_add_entry(ledger_id, entry_id, lac, payload, master_key)
    }
}

impl ReplicaCopy for dyn Bookie + '_ {
    fn list_entry_ids(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
        Bookie::list_entries(self, ledger_id)
    }

    fn read_one(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
        Bookie::read_entry(self, ledger_id, entry_id)
    }

    fn read_batch(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: u32,
    ) -> Result<Vec<Entry>> {
        Bookie::read_entries(self, ledger_id, from_entry_id, max as usize)
    }

    fn recovery_add(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: Bytes,
        master_key: &[u8],
    ) -> Result<()> {
        Bookie::recovery_add_entry(self, ledger_id, entry_id, lac, payload, master_key)
    }
}

impl<T: ReplicaCopy + ?Sized> ReplicaCopy for &T {
    fn list_entry_ids(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
        (**self).list_entry_ids(ledger_id)
    }

    fn read_one(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
        (**self).read_one(ledger_id, entry_id)
    }

    fn read_batch(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: u32,
    ) -> Result<Vec<Entry>> {
        (**self).read_batch(ledger_id, from_entry_id, max)
    }

    fn recovery_add(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: Bytes,
        master_key: &[u8],
    ) -> Result<()> {
        (**self).recovery_add(ledger_id, entry_id, lac, payload, master_key)
    }
}

/// Copy one fragment onto `local`, skipping entry ids already stored there.
///
/// Purpose: Repair a missing replica without recopying a prefix after a byte
/// budget stop, and finish E=1 in-place tasks when the returned bookie already
/// holds the data.
///
/// Steps:
/// 1. List local entry ids and advance across the contiguous local prefix.
/// 2. If that prefix already covers the fragment end, return [`CopyProgress::Done`].
/// 3. If no surviving source remains: in-place succeeds when local already covers
///    the CLOSED tail (OPEN in-place completes because E=1 has no other copy);
///    a spare returns [`Error::NotEnoughBookies`].
/// 4. Read batches from `sources`, skip ids already local, charge the byte budget
///    only for newly written payloads, then `recoveryAdd`.
/// 5. Return [`CopyProgress::BudgetHit`] when the budget cannot take the next new
///    entry; otherwise [`CopyProgress::Done`].
///
/// Failure: source/local RPC errors propagate. Empty sources on the spare path
/// return `NotEnoughBookies`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn copy_fragment<L, S>(
    meta: &LedgerMeta,
    frag_idx: usize,
    end_inclusive: Option<u64>,
    local: &L,
    sources: &[&S],
    inplace: bool,
    entry_interval: Duration,
    byte_budget: &mut Option<usize>,
    copied_entries: &mut u64,
    copied_bytes: &mut u64,
) -> Result<CopyProgress>
where
    L: ReplicaCopy + ?Sized,
    S: ReplicaCopy + ?Sized,
{
    let start = meta.fragments[frag_idx].first_entry_id;
    let present: HashSet<EntryId> = local.list_entry_ids(meta.ledger_id)?.into_iter().collect();

    let mut entry_id = start;
    while !copy_done(meta, entry_id, end_inclusive) && present.contains(&entry_id) {
        entry_id = entry_id.saturating_add(1);
    }
    if copy_done(meta, entry_id, end_inclusive) {
        return Ok(CopyProgress::Done);
    }

    if sources.is_empty() {
        if inplace && inplace_local_covers(meta, end_inclusive, &present) {
            return Ok(CopyProgress::Done);
        }
        return Err(Error::NotEnoughBookies);
    }

    while !copy_done(meta, entry_id, end_inclusive) {
        let batch = read_batch_from_sources(sources, meta.ledger_id, entry_id);
        if batch.is_empty() {
            if end_inclusive.is_some() {
                // Gap inside a known closed range: skip and keep scanning.
                entry_id += 1;
                continue;
            }
            break;
        }

        for entry in batch {
            if entry.entry_id < entry_id {
                continue;
            }
            // Past end, or a hole on the open tail: stop (do not skip ahead).
            if end_inclusive.is_some_and(|end| entry.entry_id > end)
                || (entry.entry_id > entry_id && end_inclusive.is_none())
            {
                return Ok(CopyProgress::Done);
            }
            if present.contains(&entry.entry_id) {
                entry_id = entry.entry_id.saturating_add(1);
                continue;
            }
            let nbytes = entry.payload.len();
            if charge_byte_budget(byte_budget, nbytes) {
                return Ok(CopyProgress::BudgetHit);
            }
            local.recovery_add(
                meta.ledger_id,
                entry.entry_id,
                entry.lac,
                entry.payload,
                &meta.master_key,
            )?;
            *copied_entries = copied_entries.saturating_add(1);
            *copied_bytes = copied_bytes.saturating_add(nbytes as u64);
            if !entry_interval.is_zero() {
                thread::sleep(entry_interval);
            }
            entry_id = entry.entry_id.saturating_add(1);
        }

        // Safety bound for open ledgers without end.
        if end_inclusive.is_none() && entry_id.saturating_sub(start) > 1_000_000 {
            break;
        }
    }
    Ok(CopyProgress::Done)
}

/// Whether the returned bookie already holds enough local data to finish in place.
///
/// CLOSED: local stores the fragment end entry (empty CLOSED tail is covered).
/// OPEN: E=1 has no surviving source; the replica is whatever the returned
/// bookie still stores, so in-place completes without copying.
fn inplace_local_covers(
    meta: &LedgerMeta,
    end_inclusive: Option<u64>,
    present: &HashSet<EntryId>,
) -> bool {
    if meta.state == MetaState::Open {
        return true;
    }
    match end_inclusive {
        None => meta.last_entry_id < 0 && present.is_empty(),
        Some(end) => present.contains(&end),
    }
}

/// Inclusive last entry id of fragment `frag_idx`, if known.
pub(crate) fn fragment_end(meta: &LedgerMeta, frag_idx: usize) -> Option<u64> {
    if frag_idx + 1 < meta.fragments.len() {
        Some(
            meta.fragments[frag_idx + 1]
                .first_entry_id
                .saturating_sub(1),
        )
    } else if meta.state == MetaState::Closed && meta.last_entry_id >= 0 {
        Some(meta.last_entry_id as u64)
    } else {
        None
    }
}

/// Whether the scan has passed the fragment end.
pub(crate) fn copy_done(meta: &LedgerMeta, entry_id: u64, end_inclusive: Option<u64>) -> bool {
    if let Some(end) = end_inclusive {
        return entry_id > end;
    }
    match meta.state {
        MetaState::Open => false,
        _ if meta.last_entry_id < 0 => true,
        _ => entry_id > meta.last_entry_id as u64,
    }
}

/// Returns true when the budget is already exhausted (caller must not write).
/// Otherwise charges `nbytes`, allowing one oversized entry then zeroing the budget.
pub(crate) fn charge_byte_budget(budget: &mut Option<usize>, nbytes: usize) -> bool {
    let Some(left) = budget.as_mut() else {
        return false;
    };
    if *left == 0 {
        return true;
    }
    if nbytes > *left {
        *left = 0;
    } else {
        *left -= nbytes;
    }
    false
}

fn read_batch_from_sources<S: ReplicaCopy + ?Sized>(
    sources: &[&S],
    ledger_id: LedgerId,
    from_entry_id: EntryId,
) -> Vec<Entry> {
    for src in sources {
        if let Ok(batch) = src.read_batch(ledger_id, from_entry_id, COPY_READ_BATCH) {
            if !batch.is_empty() {
                return batch;
            }
        }
        if let Ok(entry) = src.read_one(ledger_id, from_entry_id) {
            return vec![entry];
        }
    }
    Vec::new()
}
