//! ReplicationWorker: lock tasks, copy entries to the **local** bookie, CAS ensemble.

use std::collections::HashMap;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use open_ledger::{Error, LedgerMeta, LedgerMetaStore, MetaState, Result};
use tracing::{info, warn};

use crate::coord::CoordStore;
use crate::copy::{copy_fragment, fragment_end, CopyProgress};
use crate::e1_policy::skip_e1_underreplicated;
use crate::grpc_bookie::RemoteBookie;
use crate::meta_store::OxiaMetaStore;
use crate::observe::SharedObserver;
use crate::registry::{BookieInfo, BookieRegistry};
use crate::task::{delete_task, list_tasks, try_lock, unlock, RereplicateTask};

/// Worker configuration.
#[derive(Clone)]
pub struct WorkerConfig {
    /// How often to poll the under-replicated queue.
    pub poll_interval: Duration,
    /// Grace before fencing an OPEN ledger's last fragment (BK open-ledger grace).
    pub open_ledger_grace: Duration,
    /// Local bookie id. Spare targets must not already be in the ensemble;
    /// when equal to `missing_bookie`, the worker repairs data in place.
    pub local_bookie_id: String,
    /// Local bookie gRPC address (usually `127.0.0.1:3181` in-pod).
    pub local_bookie_addr: String,
    /// Max tasks to lock and process in one poll tick (clamped to ≥1).
    pub max_tasks_per_tick: usize,
    /// Pause between `recoveryAdd` calls (`Duration::ZERO` disables).
    pub entry_interval: Duration,
    /// Max payload bytes copied per tick (`0` = unlimited). Stops mid-task to bound memory (#3408).
    pub max_copy_bytes_per_tick: usize,
    /// When true, drop historical under-replicated tasks for `E=1` ledgers.
    ///
    /// Default `true` in the AutoRecovery process. `E > 1` tasks still rereplicate.
    pub e1_skip_underreplicated: bool,
    /// Metrics / tracing sink.
    pub observer: SharedObserver,
}

impl std::fmt::Debug for WorkerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerConfig")
            .field("poll_interval", &self.poll_interval)
            .field("open_ledger_grace", &self.open_ledger_grace)
            .field("local_bookie_id", &self.local_bookie_id)
            .field("local_bookie_addr", &self.local_bookie_addr)
            .field("max_tasks_per_tick", &self.max_tasks_per_tick)
            .field("entry_interval", &self.entry_interval)
            .field("max_copy_bytes_per_tick", &self.max_copy_bytes_per_tick)
            .field("e1_skip_underreplicated", &self.e1_skip_underreplicated)
            .finish_non_exhaustive()
    }
}

/// BookKeeper-style worker: target is always the local bookie.
pub struct ReplicationWorker<C: CoordStore> {
    coord: Arc<C>,
    metas: OxiaMetaStore<Arc<C>>,
    registry: BookieRegistry<C>,
    config: WorkerConfig,
}

impl<C: CoordStore + 'static> ReplicationWorker<C> {
    /// Create a worker bound to one local bookie.
    pub fn new(coord: Arc<C>, config: WorkerConfig) -> Self {
        let metas = OxiaMetaStore::new(Arc::clone(&coord));
        let registry = BookieRegistry::new(Arc::clone(&coord));
        Self {
            coord,
            metas,
            registry,
            config,
        }
    }

    /// Background poll loop.
    pub fn spawn(self: &Arc<Self>) {
        let this = Arc::clone(self);
        thread::Builder::new()
            .name("replication-worker".into())
            .spawn(move || loop {
                if let Err(err) = this.tick() {
                    warn!(%err, "replication worker tick failed");
                }
                thread::sleep(this.config.poll_interval);
            })
            .expect("spawn replication worker");
    }

    /// Process ready tasks once.
    pub fn tick(&self) -> Result<()> {
        let now = now_unix();
        let local = RemoteBookie::connect(&self.config.local_bookie_addr)?;
        let by_id: HashMap<String, BookieInfo> = self
            .registry
            .list_alive()?
            .into_iter()
            .map(|b| (b.bookie_id.clone(), b))
            .collect();
        // Empty registry is a Meta/session outage; do not retry every task this tick.
        if by_id.is_empty() {
            warn!("replication worker skip: bookie registry is empty");
            return Ok(());
        }
        // One dial per source address for the whole tick (fence + copy).
        let mut remotes: HashMap<String, RemoteBookie> = HashMap::new();

        // Clamp so a misconfigured 0 still makes progress each tick.
        let limit = self.config.max_tasks_per_tick.max(1);
        let mut started = 0usize;
        let mut waiting = 0u64;
        let mut lock_busy = 0u64;
        let mut bytes_left = if self.config.max_copy_bytes_per_tick == 0 {
            None
        } else {
            Some(self.config.max_copy_bytes_per_tick)
        };
        let tasks = list_tasks(self.coord.as_ref())?;
        self.config.observer.worker_queue_seen(tasks.len() as u64);
        for task in tasks {
            if started >= limit {
                break;
            }
            if matches!(bytes_left, Some(0)) {
                break;
            }
            if task.not_before_unix > now {
                waiting += 1;
                continue;
            }
            if !try_lock(
                self.coord.as_ref(),
                task.ledger_id,
                &self.config.local_bookie_id,
            )? {
                lock_busy += 1;
                continue;
            }
            started += 1;
            // Historical E=1 tasks: drop instead of retrying a copy with no source.
            if self.config.e1_skip_underreplicated {
                match self.metas.get(task.ledger_id) {
                    Ok(meta)
                        if skip_e1_underreplicated(self.config.e1_skip_underreplicated, &meta) =>
                    {
                        unlock(self.coord.as_ref(), task.ledger_id);
                        delete_task(self.coord.as_ref(), task.ledger_id)?;
                        info!(
                            ledger_id = task.ledger_id,
                            missing_bookie = %task.missing_bookie,
                            "dropping E=1 underreplicated task"
                        );
                        self.config.observer.e1_task_dropped(task.ledger_id);
                        continue;
                    }
                    Ok(_) => {}
                    Err(err) => {
                        unlock(self.coord.as_ref(), task.ledger_id);
                        warn!(%err, ledger_id = task.ledger_id, "rereplicate failed");
                        self.config
                            .observer
                            .task_failed(task.ledger_id, &err.to_string());
                        let _ = crate::task::bump_retry(self.coord.as_ref(), &task);
                        continue;
                    }
                }
            }
            let started_at = std::time::Instant::now();
            let mut copied = CopyStats::default();
            let result = self.process_task(
                &task,
                &local,
                &by_id,
                &mut remotes,
                &mut bytes_left,
                &mut copied,
            );
            unlock(self.coord.as_ref(), task.ledger_id);
            match result {
                Ok(true) => {
                    delete_task(self.coord.as_ref(), task.ledger_id)?;
                    info!(
                        ledger_id = task.ledger_id,
                        local = %self.config.local_bookie_id,
                        entries = copied.entries,
                        bytes = copied.bytes,
                        "rereplicate task completed"
                    );
                    self.config.observer.task_completed(
                        task.ledger_id,
                        copied.entries,
                        copied.bytes,
                        started_at.elapsed().as_secs_f64(),
                    );
                }
                Ok(false) => {
                    self.config.observer.task_incomplete(task.ledger_id);
                    let _ = crate::task::bump_retry(self.coord.as_ref(), &task);
                }
                Err(err) => {
                    warn!(%err, ledger_id = task.ledger_id, "rereplicate failed");
                    self.config
                        .observer
                        .task_failed(task.ledger_id, &err.to_string());
                    let _ = crate::task::bump_retry(self.coord.as_ref(), &task);
                }
            }
        }
        self.config
            .observer
            .worker_tick(started as u64, waiting, lock_busy);
        Ok(())
    }

    /// Returns Ok(true) when this ledger no longer needs the task for `missing_bookie`.
    ///
    /// Purpose: Copy missing replica bytes onto the local bookie, then either
    /// CAS-replace the ensemble slot (spare) or keep the id (repair-in-place).
    ///
    /// Steps:
    /// 1. Ensure local ledger storage exists (`create_ledger`).
    /// 2. For each fragment that needs local work (spare or inplace), optionally
    ///    fence an OPEN tail, then copy entries from surviving ensemble members.
    /// 3. Spare path: CAS `missing_bookie` → `local_bookie_id` in the fragment.
    ///    In-place path (`local == missing`): skip CAS; data restore is enough.
    /// 4. Return true when spare ensemble no longer lists missing, or inplace
    ///    copy finished for all applicable fragments.
    ///
    /// Returns Ok(false) on byte-budget stop or CAS version conflict (retry later).
    fn process_task(
        &self,
        task: &RereplicateTask,
        local: &RemoteBookie,
        bookies: &HashMap<String, BookieInfo>,
        remotes: &mut HashMap<String, RemoteBookie>,
        bytes_left: &mut Option<usize>,
        copied: &mut CopyStats,
    ) -> Result<bool> {
        let inplace = self.config.local_bookie_id == task.missing_bookie;
        let mut meta = self.metas.get(task.ledger_id)?;
        // Match in-process rereplicate: ensure local storage exists before recoveryAdd.
        local.create_ledger(task.ledger_id, &meta.master_key)?;
        let mut changed = false;
        let mut touched = false;

        for frag_idx in 0..meta.fragments.len() {
            if !needs_local_rereplicate(&meta.fragments[frag_idx].ensemble, task, &self.config) {
                continue;
            }
            touched = true;

            let is_last = frag_idx + 1 == meta.fragments.len();
            if meta.state == MetaState::Open && is_last {
                meta = self.fence_open_tail(task, local, bookies, remotes, frag_idx)?;
            }

            let end = fragment_end(&meta, frag_idx);
            let sources = dial_fragment_sources(
                &meta.fragments[frag_idx].ensemble,
                &task.missing_bookie,
                bookies,
                remotes,
            );
            // Budget hit: stop before CAS and leave the task for the next tick.
            if copy_fragment(
                &meta,
                frag_idx,
                end,
                local,
                &sources,
                inplace,
                self.config.entry_interval,
                bytes_left,
                &mut copied.entries,
                &mut copied.bytes,
            )? == CopyProgress::BudgetHit
            {
                self.config.observer.budget_hit(task.ledger_id);
                return Ok(false);
            }

            if inplace {
                // Same bookie id stays in the ensemble; entries were repaired locally.
                changed = true;
                continue;
            }

            meta = self.metas.get(task.ledger_id)?;
            let mut next = meta.clone();
            for bookie in &mut next.fragments[frag_idx].ensemble {
                if bookie == &task.missing_bookie {
                    *bookie = self.config.local_bookie_id.clone();
                }
            }
            match self.metas.compare_and_swap(meta.meta_version, next) {
                Ok(updated) => {
                    meta = updated;
                    changed = true;
                }
                Err(Error::VersionConflict(_)) => {
                    self.config.observer.cas_conflict(task.ledger_id);
                    return Ok(false);
                }
                Err(err) => return Err(err),
            }
        }

        if inplace {
            // No fragment listed this bookie as missing → nothing to do; complete.
            return Ok(changed || !touched);
        }
        Ok(changed && !ledger_still_missing(&meta, &task.missing_bookie))
    }

    fn fence_open_tail(
        &self,
        task: &RereplicateTask,
        local: &RemoteBookie,
        bookies: &HashMap<String, BookieInfo>,
        remotes: &mut HashMap<String, RemoteBookie>,
        frag_idx: usize,
    ) -> Result<LedgerMeta> {
        // Grace then fence before touching the open tail (BK semantics).
        thread::sleep(self.config.open_ledger_grace);
        let meta = self.metas.get(task.ledger_id)?;
        if meta.state != MetaState::Open {
            return Ok(meta);
        }
        for bookie_id in &meta.fragments[frag_idx].ensemble {
            if bookie_id == &task.missing_bookie {
                continue;
            }
            if let Some(info) = bookies.get(bookie_id) {
                if let Some(remote) = remote_for(remotes, info) {
                    let _ = remote.fence_ledger(task.ledger_id, &meta.master_key);
                }
            }
        }
        let _ = local.fence_ledger(task.ledger_id, &meta.master_key);
        Ok(meta)
    }
}

/// Dial surviving ensemble members that can serve as copy sources.
///
/// Purpose: Build the source list for [`copy_fragment`]. Missing bookie and
/// unreachable registry rows are omitted.
///
/// Steps:
/// 1. Skip `missing` and ids absent from the alive registry.
/// 2. Dial each remaining address once per tick via `remotes`.
/// 3. Return the connected [`RemoteBookie`] handles (may be empty).
fn dial_fragment_sources<'a>(
    ensemble: &[String],
    missing: &str,
    bookies: &HashMap<String, BookieInfo>,
    remotes: &'a mut HashMap<String, RemoteBookie>,
) -> Vec<&'a RemoteBookie> {
    let mut addrs = Vec::new();
    for bookie_id in ensemble {
        if bookie_id == missing {
            continue;
        }
        let Some(info) = bookies.get(bookie_id) else {
            continue;
        };
        if remote_for(remotes, info).is_some() {
            addrs.push(info.address.clone());
        }
    }
    addrs.iter().filter_map(|addr| remotes.get(addr)).collect()
}

/// Per-task copy counters reported to the observer on completion.
#[derive(Debug, Default, Clone, Copy)]
struct CopyStats {
    /// Entries successfully recovery-added this task.
    entries: u64,
    /// Payload bytes copied this task.
    bytes: u64,
}

/// Whether this worker should copy a fragment for `task`.
///
/// Spare path: ensemble still lists `missing_bookie` and local is not a member
/// (classic BK rereplicate onto a new bookie).
/// In-place path: local **is** the missing bookie (returned empty after wipe
/// while still listed in the ensemble) — copy from peers, keep the ensemble id.
fn needs_local_rereplicate(
    ensemble: &[String],
    task: &RereplicateTask,
    config: &WorkerConfig,
) -> bool {
    if !ensemble.iter().any(|b| b == &task.missing_bookie) {
        return false;
    }
    if config.local_bookie_id == task.missing_bookie {
        return true;
    }
    !ensemble.iter().any(|b| b == &config.local_bookie_id)
}

fn remote_for<'a>(
    remotes: &'a mut HashMap<String, RemoteBookie>,
    info: &BookieInfo,
) -> Option<&'a RemoteBookie> {
    if !remotes.contains_key(&info.address) {
        remotes.insert(
            info.address.clone(),
            RemoteBookie::connect(&info.address).ok()?,
        );
    }
    remotes.get(&info.address)
}

fn ledger_still_missing(meta: &LedgerMeta, missing: &str) -> bool {
    meta.fragments
        .iter()
        .any(|f| f.ensemble.iter().any(|b| b == missing))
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
    use open_ledger::{LedgerMeta, Quorum};

    #[test]
    fn fragment_end_closed() {
        let mut meta = LedgerMeta::new_open(
            1,
            Quorum { e: 2, qw: 2, qa: 1 },
            vec!["a".into(), "b".into()],
            b"k",
        )
        .unwrap();
        meta.state = MetaState::Closed;
        meta.last_entry_id = 5;
        assert_eq!(fragment_end(&meta, 0), Some(5));
    }
}
