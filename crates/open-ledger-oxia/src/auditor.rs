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
use crate::e1_policy::skip_e1_underreplicated;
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
    /// When true, do not enqueue under-replicated tasks for `E=1` ledgers.
    ///
    /// Default `true`. `E > 1` is unchanged even when this is true.
    pub e1_skip_underreplicated: bool,
    /// Metrics / tracing sink.
    pub observer: SharedObserver,
}

impl std::fmt::Debug for AuditorConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuditorConfig")
            .field("lost_bookie_delay", &self.lost_bookie_delay)
            .field("scan_interval", &self.scan_interval)
            .field("e1_skip_underreplicated", &self.e1_skip_underreplicated)
            .finish_non_exhaustive()
    }
}

impl Default for AuditorConfig {
    fn default() -> Self {
        Self {
            lost_bookie_delay: Duration::from_secs(30),
            scan_interval: Duration::from_secs(5),
            e1_skip_underreplicated: true,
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
    /// Set after a successful by-bookie index backfill so later ticks skip full scans.
    index_ready: AtomicBool,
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
            index_ready: AtomicBool::new(false),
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
                    } else {
                        // Drop scan memory so the next leadership term runs
                        // cold-start ensemble gap detection (not only edges).
                        prev_alive.clear();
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
                // Empty registry is a Meta/session outage, not "every bookie died".
                if now.is_empty() {
                    warn!("auditor skip: bookie registry is empty");
                    return;
                }
                if !self.index_ready.load(Ordering::SeqCst) {
                    if let Err(err) = self.backfill_bookie_index() {
                        warn!(%err, "bookie index backfill failed");
                    }
                }
                // Edge: bookie disappeared since the last successful scan.
                for lost in prev_alive.difference(&now) {
                    info!(bookie_id = %lost, "auditor detected lost bookie");
                    if let Err(err) = self.on_bookie_lost(lost) {
                        warn!(%err, bookie_id = %lost, "enqueue underreplicated failed");
                    }
                }
                // Cold start / leader takeover: `prev_alive` is empty, so the
                // edge path never fires for a bookie that was already gone.
                // Scan ledger ensembles for members not in the alive set once.
                if prev_alive.is_empty() {
                    if let Err(err) = self.enqueue_absent_ensemble_bookies(&now) {
                        warn!(%err, "cold-start underreplicated scan failed");
                    }
                }
                *prev_alive = now;
            }
            Err(err) => warn!(%err, "auditor list_alive failed"),
        }
    }

    /// Enqueue under-replicated tasks for ensemble members absent from `alive`.
    ///
    /// Purpose: After auditor leadership moves (or process restart), recover
    /// tasks for bookies that were lost before this leader's first scan.
    ///
    /// Steps:
    /// 1. Scan all ledger metas.
    /// 2. Collect ensemble bookie ids not present in `alive`.
    /// 3. Call [`Self::on_bookie_lost`] once per missing id (enqueue is idempotent).
    fn enqueue_absent_ensemble_bookies(&self, alive: &HashSet<String>) -> Result<()> {
        let mut missing: HashSet<String> = HashSet::new();
        for meta in self.scan_ledgers()? {
            for frag in &meta.fragments {
                for bookie_id in &frag.ensemble {
                    if !alive.contains(bookie_id) {
                        missing.insert(bookie_id.clone());
                    }
                }
            }
        }
        for lost in missing {
            info!(
                bookie_id = %lost,
                "auditor cold-start: ensemble bookie not alive"
            );
            self.on_bookie_lost(&lost)?;
        }
        Ok(())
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
            // E=1 has no surviving replica to copy from. Optional policy: do not
            // publish a task that can only retry until the original disk returns.
            if skip_e1_underreplicated(self.config.e1_skip_underreplicated, &meta) {
                info!(
                    ledger_id = meta.ledger_id,
                    missing_bookie = %missing,
                    "skipping E=1 underreplicated mark"
                );
                self.config
                    .observer
                    .e1_underreplicated_skipped(meta.ledger_id, missing);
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

    /// Purpose: List ledger ids whose ensemble includes `bookie_id`.
    ///
    /// Steps:
    /// 1. Range-scan `/idx/by-bookie/{id}/`.
    /// 2. When the index is empty, fall back to one full ledger-meta scan (legacy
    ///    rows written before OM maintained the index).
    fn ledgers_for_bookie(&self, bookie_id: &str) -> Result<Vec<u64>> {
        let prefix = keys::bookie_ledgers_prefix(bookie_id);
        let end = keys::bookie_ledgers_prefix_end(bookie_id);
        let mut ids: Vec<u64> = self
            .coord
            .range_scan(&prefix, &end)?
            .into_iter()
            .filter_map(|rec| keys::parse_ledger_id_suffix(&rec.key, &prefix))
            .collect();
        if ids.is_empty() && !self.index_ready.load(Ordering::SeqCst) {
            for meta in self.scan_ledgers()? {
                if ledger_uses_bookie(&meta, bookie_id) {
                    ids.push(meta.ledger_id);
                }
            }
        }
        ids.sort_unstable();
        ids.dedup();
        Ok(ids)
    }

    /// Write missing `idx/by-bookie` rows for every ledger meta (canonical + OM WireMeta).
    ///
    /// Purpose: after this one-time (per process, per successful scan) backfill,
    /// [`Self::ledgers_for_bookie`] can stay on the index and skip a full table scan.
    fn backfill_bookie_index(&self) -> Result<()> {
        for meta in self.scan_ledgers()? {
            for frag in &meta.fragments {
                for bookie_id in &frag.ensemble {
                    let _ = self.coord.put(
                        &keys::bookie_ledger_key(bookie_id, meta.ledger_id),
                        &[],
                        crate::coord::PutExpect::Any,
                        false,
                    );
                }
            }
        }
        self.index_ready.store(true, Ordering::SeqCst);
        Ok(())
    }

    fn load_ledger(&self, ledger_id: u64) -> Result<LedgerMeta> {
        let rec = match self.coord.get(&keys::ledger_key(ledger_id)) {
            Ok(rec) => rec,
            Err(open_ledger::Error::NotFound(_)) => {
                self.coord.get(&keys::om_wire_ledger_key(ledger_id))?
            }
            Err(err) => return Err(err),
        };
        let mut meta = decode_ledger_meta(&rec.value)?;
        meta.ledger_id = ledger_id;
        apply_meta_version(&mut meta, rec.version_id);
        Ok(meta)
    }

    fn scan_ledgers(&self) -> Result<Vec<LedgerMeta>> {
        let mut out = Vec::new();
        for (prefix, end) in [
            (keys::ledgers_prefix(), keys::ledgers_prefix_end()),
            (
                keys::om_wire_ledgers_prefix(),
                keys::om_wire_ledgers_prefix_end(),
            ),
        ] {
            for rec in self.coord.range_scan(prefix, end)? {
                match decode_ledger_meta(&rec.value) {
                    Ok(mut meta) => {
                        apply_meta_version(&mut meta, rec.version_id);
                        out.push(meta);
                    }
                    Err(err) => warn!(%err, key = %rec.key, "skip bad ledger meta"),
                }
            }
        }
        Ok(out)
    }
}

fn decode_ledger_meta(value: &[u8]) -> Result<LedgerMeta> {
    // Prefer native open-ledger JSON; fall back to open-message WireMeta
    // (same decoder as OxiaMetaStore).
    match serde_json::from_slice::<LedgerMeta>(value) {
        Ok(meta) => Ok(meta),
        Err(_) => decode_om_wire_meta_bytes(value),
    }
}

fn decode_om_wire_meta_bytes(value: &[u8]) -> Result<LedgerMeta> {
    use base64::{engine::general_purpose::STANDARD as B64, Engine};
    use open_ledger::{Fragment, MetaState, Quorum};
    use serde::Deserialize;

    #[derive(Deserialize)]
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
    #[derive(Deserialize)]
    struct OmWireFragment {
        first_entry_id: u64,
        ensemble: Vec<String>,
    }

    let wire: OmWireMeta = serde_json::from_slice(value)
        .map_err(|e| open_ledger::Error::Codec(format!("om wire meta json: {e}")))?;
    let state = match wire.state.as_str() {
        "OPEN" | "Open" => MetaState::Open,
        "IN_RECOVERY" | "InRecovery" => MetaState::InRecovery,
        "CLOSED" | "Closed" => MetaState::Closed,
        other => {
            return Err(open_ledger::Error::Codec(format!(
                "om wire meta unknown state {other}"
            )));
        }
    };
    let master_key = B64
        .decode(wire.master_key_b64.as_bytes())
        .map_err(|e| open_ledger::Error::Codec(format!("om wire meta master key: {e}")))?;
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
            reg.register(&BookieInfo::new(id, format!("{id}:3181")))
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

    #[test]
    fn e1_loss_still_enqueues_when_policy_off() {
        let coord = Arc::new(MemoryCoordStore::new());
        let metas = OxiaMetaStore::new(Arc::clone(&coord));
        let meta =
            open_ledger::LedgerMeta::new_open(3, Quorum::ONE, vec!["b0".into()], b"k").unwrap();
        metas.create(meta).unwrap();

        let auditor = Auditor::new(
            Arc::clone(&coord),
            Arc::new(AtomicBool::new(true)),
            AuditorConfig {
                lost_bookie_delay: Duration::from_secs(0),
                scan_interval: Duration::from_millis(1),
                e1_skip_underreplicated: false,
                ..AuditorConfig::default()
            },
        );
        auditor.on_bookie_lost("b0").unwrap();
        let tasks = crate::task::list_tasks(coord.as_ref()).unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].ledger_id, 3);
    }

    #[test]
    fn e1_loss_skipped_by_default() {
        let coord = Arc::new(MemoryCoordStore::new());
        let metas = OxiaMetaStore::new(Arc::clone(&coord));
        let meta =
            open_ledger::LedgerMeta::new_open(6, Quorum::ONE, vec!["b0".into()], b"k").unwrap();
        metas.create(meta).unwrap();

        let auditor = Auditor::new(
            Arc::clone(&coord),
            Arc::new(AtomicBool::new(true)),
            AuditorConfig {
                lost_bookie_delay: Duration::from_secs(0),
                scan_interval: Duration::from_millis(1),
                ..AuditorConfig::default()
            },
        );
        auditor.on_bookie_lost("b0").unwrap();
        assert!(crate::task::list_tasks(coord.as_ref()).unwrap().is_empty());
    }

    #[test]
    fn e1_loss_skipped_when_policy_on() {
        let coord = Arc::new(MemoryCoordStore::new());
        let metas = OxiaMetaStore::new(Arc::clone(&coord));
        let meta =
            open_ledger::LedgerMeta::new_open(4, Quorum::ONE, vec!["b0".into()], b"k").unwrap();
        metas.create(meta).unwrap();

        let auditor = Auditor::new(
            Arc::clone(&coord),
            Arc::new(AtomicBool::new(true)),
            AuditorConfig {
                lost_bookie_delay: Duration::from_secs(0),
                scan_interval: Duration::from_millis(1),
                e1_skip_underreplicated: true,
                ..AuditorConfig::default()
            },
        );
        auditor.on_bookie_lost("b0").unwrap();
        assert!(crate::task::list_tasks(coord.as_ref()).unwrap().is_empty());
    }

    #[test]
    fn e3_loss_still_enqueues_when_e1_policy_on() {
        let coord = Arc::new(MemoryCoordStore::new());
        let metas = OxiaMetaStore::new(Arc::clone(&coord));
        let meta = open_ledger::LedgerMeta::new_open(
            5,
            Quorum { e: 3, qw: 3, qa: 2 },
            vec!["b0".into(), "b1".into(), "b2".into()],
            b"k",
        )
        .unwrap();
        metas.create(meta).unwrap();

        let auditor = Auditor::new(
            Arc::clone(&coord),
            Arc::new(AtomicBool::new(true)),
            AuditorConfig {
                lost_bookie_delay: Duration::from_secs(0),
                scan_interval: Duration::from_millis(1),
                e1_skip_underreplicated: true,
                ..AuditorConfig::default()
            },
        );
        auditor.on_bookie_lost("b1").unwrap();
        let tasks = crate::task::list_tasks(coord.as_ref()).unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].ledger_id, 5);
        assert_eq!(tasks[0].missing_bookie, "b1");
    }

    #[test]
    fn cold_start_enqueues_absent_ensemble_bookie() {
        let coord = Arc::new(MemoryCoordStore::new());
        let metas = OxiaMetaStore::new(Arc::clone(&coord));
        let meta = open_ledger::LedgerMeta::new_open(
            2,
            Quorum { e: 3, qw: 3, qa: 2 },
            vec!["b0".into(), "b1".into(), "b2".into()],
            b"k",
        )
        .unwrap();
        metas.create(meta).unwrap();

        let reg = BookieRegistry::new(Arc::clone(&coord));
        // Only b0/b1 alive — b2 already missing before this leader's first scan.
        for id in ["b0", "b1"] {
            reg.register(&BookieInfo::new(id, format!("{id}:3181")))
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
        let mut prev = HashSet::new();
        auditor.scan_once(&mut prev);
        let tasks = crate::task::list_tasks(coord.as_ref()).unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].missing_bookie, "b2");
        assert_eq!(tasks[0].ledger_id, 2);
    }

    #[test]
    fn empty_registry_does_not_treat_all_bookies_dead() {
        let coord = Arc::new(MemoryCoordStore::new());
        let metas = OxiaMetaStore::new(Arc::clone(&coord));
        let meta = open_ledger::LedgerMeta::new_open(
            8,
            Quorum { e: 3, qw: 3, qa: 2 },
            vec!["b0".into(), "b1".into(), "b2".into()],
            b"k",
        )
        .unwrap();
        metas.create(meta).unwrap();

        let auditor = Auditor::new(
            Arc::clone(&coord),
            Arc::new(AtomicBool::new(true)),
            AuditorConfig {
                lost_bookie_delay: Duration::from_secs(0),
                scan_interval: Duration::from_millis(1),
                ..AuditorConfig::default()
            },
        );
        let mut prev = HashSet::from(["b0".into(), "b1".into(), "b2".into()]);
        auditor.scan_once(&mut prev);
        assert_eq!(prev.len(), 3);
        assert!(crate::task::list_tasks(coord.as_ref()).unwrap().is_empty());
    }
}
