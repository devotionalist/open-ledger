//! Auditor: poll the bookie registry while leader, enqueue under-replicated ledgers.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use open_ledger::keys;
use open_ledger::{LedgerMeta, Result};
use tracing::{info, warn};

use crate::coord::CoordStore;
use crate::observe::SharedObserver;
use crate::registry::BookieRegistry;
use crate::task::{enqueue_task, RereplicateTask};

/// Auditor configuration.
#[derive(Clone)]
pub struct AuditorConfig {
    /// Delay before publishing tasks after a bookie disappears.
    pub lost_bookie_delay: Duration,
    /// How often to scan when leader.
    pub scan_interval: Duration,
    /// Metrics / tracing sink.
    pub observer: SharedObserver,
}

impl std::fmt::Debug for AuditorConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuditorConfig")
            .field("lost_bookie_delay", &self.lost_bookie_delay)
            .field("scan_interval", &self.scan_interval)
            .finish_non_exhaustive()
    }
}

impl Default for AuditorConfig {
    fn default() -> Self {
        Self {
            lost_bookie_delay: Duration::from_secs(30),
            scan_interval: Duration::from_secs(5),
            observer: crate::observe::noop_observer(),
        }
    }
}

/// Runs only while `is_leader` is true.
pub struct Auditor<C: CoordStore> {
    coord: Arc<C>,
    registry: BookieRegistry<C>,
    is_leader: Arc<AtomicBool>,
    config: AuditorConfig,
}

impl<C: CoordStore + 'static> Auditor<C> {
    /// Create an auditor.
    pub fn new(coord: Arc<C>, is_leader: Arc<AtomicBool>, config: AuditorConfig) -> Self {
        let registry = BookieRegistry::new(Arc::clone(&coord));
        Self {
            coord,
            registry,
            is_leader,
            config,
        }
    }

    /// Poll [`BookieRegistry`] on `scan_interval` while `is_leader` is true.
    pub fn spawn(self: &Arc<Self>) {
        let this = Arc::clone(self);
        thread::Builder::new()
            .name("auditor".into())
            .spawn(move || {
                let mut prev_alive = HashSet::new();
                loop {
                    if this.is_leader.load(Ordering::SeqCst) {
                        this.scan_once(&mut prev_alive);
                    }
                    thread::sleep(this.config.scan_interval);
                }
            })
            .expect("spawn auditor");
    }

    fn scan_once(&self, prev_alive: &mut HashSet<String>) {
        match self.registry.list_alive() {
            Ok(alive) => {
                let now: HashSet<String> = alive.into_iter().map(|b| b.bookie_id).collect();
                for lost in prev_alive.difference(&now) {
                    info!(bookie_id = %lost, "auditor detected lost bookie");
                    if let Err(err) = self.on_bookie_lost(lost) {
                        warn!(%err, bookie_id = %lost, "enqueue underreplicated failed");
                    }
                }
                *prev_alive = now;
            }
            Err(err) => warn!(%err, "auditor list_alive failed"),
        }
    }

    fn on_bookie_lost(&self, missing: &str) -> Result<()> {
        let not_before = now_unix() + self.config.lost_bookie_delay.as_secs() as i64;
        for ledger_id in self.ledgers_for_bookie(missing)? {
            let meta = match self.load_ledger(ledger_id) {
                Ok(m) => m,
                Err(err) => {
                    warn!(%err, ledger_id, "skip ledger after bookie loss");
                    continue;
                }
            };
            if !ledger_uses_bookie(&meta, missing) {
                continue;
            }
            let task = RereplicateTask {
                ledger_id: meta.ledger_id,
                missing_bookie: missing.to_string(),
                from_entry_id: 0,
                to_entry_id: -1,
                attempts: 0,
                not_before_unix: not_before,
            };
            enqueue_task(self.coord.as_ref(), &task)?;
            info!(
                ledger_id = meta.ledger_id,
                missing_bookie = %missing,
                "enqueued underreplicated task"
            );
            self.config.observer.task_enqueued(meta.ledger_id, missing);
        }
        Ok(())
    }

    /// Prefer bookie→ledger index; if that range is empty, scan all ledger metas
    /// (legacy rows created before the index existed; also the true-empty case).
    fn ledgers_for_bookie(&self, bookie_id: &str) -> Result<Vec<u64>> {
        let prefix = keys::bookie_ledgers_prefix(bookie_id);
        let end = keys::bookie_ledgers_prefix_end(bookie_id);
        let mut ids: Vec<u64> = self
            .coord
            .range_scan(&prefix, &end)?
            .into_iter()
            .filter_map(|rec| keys::parse_ledger_id_suffix(&rec.key, &prefix))
            .collect();
        if !ids.is_empty() {
            ids.sort_unstable();
            ids.dedup();
            return Ok(ids);
        }
        // Legacy fallback.
        Ok(self
            .scan_ledgers()?
            .into_iter()
            .filter(|meta| ledger_uses_bookie(meta, bookie_id))
            .map(|meta| meta.ledger_id)
            .collect())
    }

    fn load_ledger(&self, ledger_id: u64) -> Result<LedgerMeta> {
        let rec = self.coord.get(&keys::ledger_key(ledger_id))?;
        let mut meta = decode_ledger_meta(&rec.value)?;
        meta.ledger_id = ledger_id;
        apply_meta_version(&mut meta, rec.version_id);
        Ok(meta)
    }

    fn scan_ledgers(&self) -> Result<Vec<LedgerMeta>> {
        let recs = self
            .coord
            .range_scan(keys::ledgers_prefix(), keys::ledgers_prefix_end())?;
        let mut out = Vec::new();
        for rec in recs {
            match decode_ledger_meta(&rec.value) {
                Ok(mut meta) => {
                    apply_meta_version(&mut meta, rec.version_id);
                    out.push(meta);
                }
                Err(err) => warn!(%err, key = %rec.key, "skip bad ledger meta"),
            }
        }
        Ok(out)
    }
}

fn decode_ledger_meta(value: &[u8]) -> Result<LedgerMeta> {
    serde_json::from_slice(value)
        .map_err(|e| open_ledger::Error::Codec(format!("ledger meta json: {e}")))
}

fn apply_meta_version(meta: &mut LedgerMeta, version_id: i64) {
    if let Ok(v) = u64::try_from(version_id) {
        meta.meta_version = v;
    }
}

fn ledger_uses_bookie(meta: &LedgerMeta, bookie_id: &str) -> bool {
    meta.fragments
        .iter()
        .any(|f| f.ensemble.iter().any(|b| b == bookie_id))
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coord::MemoryCoordStore;
    use crate::meta_store::OxiaMetaStore;
    use crate::registry::BookieInfo;
    use open_ledger::{LedgerMetaStore, Quorum};

    #[test]
    fn lost_bookie_enqueues_task() {
        let coord = Arc::new(MemoryCoordStore::new());
        let metas = OxiaMetaStore::new(Arc::clone(&coord));
        let meta = open_ledger::LedgerMeta::new_open(
            1,
            Quorum { e: 3, qw: 3, qa: 2 },
            vec!["b0".into(), "b1".into(), "b2".into()],
            b"k",
        )
        .unwrap();
        metas.create(meta).unwrap();

        let reg = BookieRegistry::new(Arc::clone(&coord));
        for id in ["b0", "b1", "b2"] {
            reg.register(&BookieInfo {
                bookie_id: id.into(),
                address: format!("{id}:3181"),
            })
            .unwrap();
        }

        let leader = Arc::new(AtomicBool::new(true));
        let auditor = Auditor::new(
            Arc::clone(&coord),
            leader,
            AuditorConfig {
                lost_bookie_delay: Duration::from_secs(0),
                scan_interval: Duration::from_millis(1),
                ..AuditorConfig::default()
            },
        );
        auditor.on_bookie_lost("b1").unwrap();
        let tasks = crate::task::list_tasks(coord.as_ref()).unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].missing_bookie, "b1");
        assert_eq!(tasks[0].ledger_id, 1);
    }
}
