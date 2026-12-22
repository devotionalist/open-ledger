//! Periodic orphan GC for AutoRecovery (design §10).
//!
//! Migrates OM `orphan/{id}` side keys onto `LedgerMeta.orphan_marked`, then
//! runs [`open_ledger::reap_orphans`] against live bookies. Empty registry skips.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use bytes::Bytes;
use open_ledger::keys;
use open_ledger::{
    reap_orphans_report, Bookie, Entry, EntryId, Error, LedgerId, LedgerMetaStore, Result,
    DEFAULT_ORPHAN_GRACE_MS,
};
use tracing::{info, warn};

use crate::coord::CoordStore;
use crate::grpc_bookie::RemoteBookie;
use crate::meta_store::OxiaMetaStore;
use crate::registry::BookieRegistry;

/// Bookie adapter so [`reap_orphans`] can fence and delete via gRPC.
struct RemoteBookieAdapter(RemoteBookie);

impl Bookie for RemoteBookieAdapter {
    fn create_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        self.0.create_ledger(ledger_id, master_key)
    }

    fn add_entry(
        &self,
        _ledger_id: LedgerId,
        _entry_id: EntryId,
        _lac: i64,
        _payload: Bytes,
        _master_key: &[u8],
    ) -> Result<()> {
        Err(Error::InvalidArgument(
            "orphan GC does not add entries".into(),
        ))
    }

    fn recovery_add_entry(
        &self,
        _ledger_id: LedgerId,
        _entry_id: EntryId,
        _lac: i64,
        _payload: Bytes,
        _master_key: &[u8],
    ) -> Result<()> {
        Err(Error::InvalidArgument(
            "orphan GC does not recovery-add".into(),
        ))
    }

    fn read_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
        self.0.read_entry(ledger_id, entry_id)
    }

    fn read_entries(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: usize,
    ) -> Result<Vec<Entry>> {
        self.0
            .read_entries(ledger_id, from_entry_id, max.min(u32::MAX as usize) as u32)
    }

    fn list_entries(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
        self.0.list_entries(ledger_id)
    }

    fn fence_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        self.0.fence_ledger(ledger_id, master_key)
    }

    fn set_explicit_lac(&self, _ledger_id: LedgerId, _lac: i64, _master_key: &[u8]) -> Result<()> {
        Err(Error::InvalidArgument("orphan GC does not set LAC".into()))
    }

    fn read_last_confirmed(&self, _ledger_id: LedgerId) -> Result<i64> {
        Ok(-1)
    }

    fn last_entry_id(&self, _ledger_id: LedgerId) -> Result<i64> {
        Ok(-1)
    }

    fn is_fenced(&self, _ledger_id: LedgerId) -> Result<bool> {
        Ok(false)
    }

    fn delete_ledger(&self, ledger_id: LedgerId) -> Result<()> {
        self.0.delete_ledger(ledger_id)
    }
}

/// Leader-only orphan reaper.
pub struct OrphanReaper<C: CoordStore> {
    coord: Arc<C>,
    registry: BookieRegistry<C>,
    is_leader: Arc<AtomicBool>,
    interval: Duration,
    grace_ms: u64,
}

impl<C: CoordStore + 'static> OrphanReaper<C> {
    /// Create a reaper bound to the auditor leader flag.
    pub fn new(
        coord: Arc<C>,
        is_leader: Arc<AtomicBool>,
        interval: Duration,
        grace_ms: u64,
    ) -> Self {
        let registry = BookieRegistry::new(Arc::clone(&coord));
        Self {
            coord,
            registry,
            is_leader,
            interval,
            grace_ms,
        }
    }

    /// Spawn a background loop that reaps marked orphans while this node is auditor leader.
    pub fn spawn(self: Arc<Self>) {
        let this = Arc::clone(&self);
        thread::Builder::new()
            .name("orphan-gc".into())
            .spawn(move || loop {
                if this.is_leader.load(Ordering::SeqCst) {
                    if let Err(err) = this.tick() {
                        warn!(%err, "orphan GC tick failed");
                    }
                }
                thread::sleep(this.interval);
            })
            .expect("spawn orphan gc");
    }

    /// One GC pass: skip empty registry, migrate side-key marks, reap.
    pub fn tick(&self) -> Result<Vec<LedgerId>> {
        let alive = self.registry.list_alive()?;
        if alive.is_empty() {
            warn!("orphan GC skip: bookie registry is empty");
            return Ok(Vec::new());
        }
        info!("orphan GC tick start");
        let metas = OxiaMetaStore::new(Arc::clone(&self.coord));
        self.migrate_side_marks(&metas)?;
        let mut owned: HashMap<String, RemoteBookieAdapter> = HashMap::new();
        for b in &alive {
            match RemoteBookie::connect(&b.address) {
                Ok(remote) => {
                    owned.insert(b.bookie_id.clone(), RemoteBookieAdapter(remote));
                }
                Err(err) => {
                    warn!(%err, bookie_id = %b.bookie_id, "orphan GC dial failed");
                    return Ok(Vec::new());
                }
            }
        }
        let refs: HashMap<_, &dyn Bookie> = owned
            .iter()
            .map(|(id, b)| (id.clone(), b as &dyn Bookie))
            .collect();
        let listed = metas.list_ledger_ids()?.len();
        let report = reap_orphans_report(&metas, &refs, self.grace_ms, None)?;
        info!(
            listed,
            reaped = report.reaped.len(),
            skipped = report.skipped,
            "orphan GC tick"
        );
        for id in &report.reaped {
            let _ = self.coord.delete(&keys::orphan_key(*id), None);
        }
        Ok(report.reaped)
    }

    /// Copy OM `orphan/{id}` marks onto LedgerMeta so [`reap_orphans`] can see them.
    fn migrate_side_marks(&self, metas: &OxiaMetaStore<Arc<C>>) -> Result<()> {
        let recs = self.coord.range_scan(keys::orphans_prefix(), "")?;
        for rec in recs {
            if !rec.key.starts_with(keys::orphans_prefix()) {
                continue;
            }
            let Some(id_str) = rec.key.strip_prefix(keys::orphans_prefix()) else {
                continue;
            };
            let Ok(id) = id_str.parse::<u64>() else {
                continue;
            };
            match open_ledger::mark_orphan(metas, id) {
                Ok(mut meta) => {
                    if meta.created_at_ms.is_none() {
                        meta.created_at_ms = Some(open_ledger::unix_now_ms());
                        if let Err(err) = metas.compare_and_swap(meta.meta_version, meta) {
                            warn!(%err, ledger_id = id, "orphan created_at fill failed");
                        }
                    }
                }
                Err(Error::NotFound(_)) => {
                    let _ = self.coord.delete(&rec.key, None);
                }
                Err(err) => warn!(%err, ledger_id = id, "migrate orphan mark failed"),
            }
        }
        Ok(())
    }
}

/// Default GC interval (seconds).
pub const DEFAULT_ORPHAN_GC_SECS: u64 = 60;

/// Default grace matches [`DEFAULT_ORPHAN_GRACE_MS`].
pub fn default_grace_ms() -> u64 {
    DEFAULT_ORPHAN_GRACE_MS
}
