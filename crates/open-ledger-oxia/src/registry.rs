//! Bookie registry using Oxia ephemeral records (BK `/available` analogue).

use std::sync::Arc;
use std::thread;
use std::time::Duration;

use open_ledger::keys;
use open_ledger::{Error, Result};
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::coord::{CoordStore, PutExpect};
use crate::observe::{noop_observer, SharedObserver};

/// Bookie registration `state` values (Create candidates use Writable only).
pub mod bookie_state {
    /// Accepts new ledger creates / fragment placement.
    pub const WRITABLE: &str = "Writable";
    /// Alive for reads / repair sources; excluded from new ensembles.
    pub const READONLY: &str = "Readonly";
}

/// Bookie registration payload (ephemeral `/open-ledger/bookies/{id}`).
///
/// Older records may omit the new fields; serde defaults keep them Writable
/// with empty isolation tags so rolling upgrades stay compatible.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookieInfo {
    /// Bookie id (matches `--bookie-id` / pod name).
    pub bookie_id: String,
    /// Reachable gRPC address (`host:port`).
    pub address: String,
    /// [`bookie_state::WRITABLE`] or [`bookie_state::READONLY`].
    #[serde(default = "default_writable")]
    pub state: String,
    /// Free bytes on the bookie data volume (best-effort).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_free_bytes: Option<u64>,
    /// Total bytes on the bookie data volume (best-effort).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_total_bytes: Option<u64>,
    /// Isolation groups this bookie may serve; empty = all groups.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub isolation_groups: Vec<String>,
}

fn default_writable() -> String {
    bookie_state::WRITABLE.to_string()
}

impl BookieInfo {
    /// Minimal registration (Writable, no disk / isolation tags).
    pub fn new(bookie_id: impl Into<String>, address: impl Into<String>) -> Self {
        Self {
            bookie_id: bookie_id.into(),
            address: address.into(),
            state: bookie_state::WRITABLE.to_string(),
            disk_free_bytes: None,
            disk_total_bytes: None,
            isolation_groups: Vec::new(),
        }
    }

    /// Whether this bookie may be chosen for new Create / fragment ensembles.
    pub fn is_writable(&self) -> bool {
        self.state == bookie_state::WRITABLE
    }

    /// Used fraction in `[0,1]` when both disk fields are present and total > 0.
    pub fn disk_used_ratio(&self) -> Option<f64> {
        let free = self.disk_free_bytes?;
        let total = self.disk_total_bytes?;
        if total == 0 {
            return None;
        }
        Some(1.0 - (free as f64 / total as f64))
    }

    /// Match isolation preference: empty tags on the bookie = serve all groups.
    ///
    /// When `preferred` is `None` / empty, every bookie matches.
    /// When set, bookie matches if its tag list is empty or contains `preferred`.
    pub fn matches_isolation(&self, preferred: Option<&str>) -> bool {
        let Some(want) = preferred.map(str::trim).filter(|s| !s.is_empty()) else {
            return true;
        };
        self.isolation_groups.is_empty() || self.isolation_groups.iter().any(|g| g == want)
    }
}

/// Lists live bookies and can keep a local registration alive.
pub struct BookieRegistry<C: CoordStore> {
    coord: Arc<C>,
    observer: SharedObserver,
}

impl<C: CoordStore + 'static> BookieRegistry<C> {
    /// Share a coordination store.
    pub fn new(coord: Arc<C>) -> Self {
        Self::with_observer(coord, noop_observer())
    }

    /// Share a coordination store with metrics.
    pub fn with_observer(coord: Arc<C>, observer: SharedObserver) -> Self {
        Self { coord, observer }
    }

    /// Register / refresh this bookie as an ephemeral record.
    pub fn register(&self, info: &BookieInfo) -> Result<()> {
        let bytes = serde_json::to_vec(info).map_err(|e| Error::Codec(e.to_string()))?;
        let result = self.coord.put(
            &keys::bookie_key(&info.bookie_id),
            &bytes,
            PutExpect::Any,
            true,
        );
        let ok = result.is_ok();
        self.observer
            .registry_heartbeat_info(ok, ok && info.is_writable());
        result?;
        Ok(())
    }

    /// Spawn a background refresher with a fixed payload.
    pub fn spawn_heartbeat(self: &Arc<Self>, info: BookieInfo, every: Duration) {
        self.spawn_heartbeat_with(info, every, |_| {})
    }

    /// Spawn a refresher that can mutate [`BookieInfo`] each tick (disk / state).
    ///
    /// Steps each interval:
    /// 1. Call `refresh(&mut info)` (e.g. pull disk from openledgerd HTTP).
    /// 2. `register` the updated payload as ephemeral.
    pub fn spawn_heartbeat_with<F>(
        self: &Arc<Self>,
        mut info: BookieInfo,
        every: Duration,
        mut refresh: F,
    ) where
        F: FnMut(&mut BookieInfo) + Send + 'static,
    {
        let this = Arc::clone(self);
        thread::Builder::new()
            .name("bookie-registry".into())
            .spawn(move || loop {
                refresh(&mut info);
                if let Err(err) = this.register(&info) {
                    warn!(%err, bookie_id = %info.bookie_id, "bookie registry refresh failed");
                }
                thread::sleep(every);
            })
            .expect("spawn bookie registry");
    }

    /// Snapshot currently registered bookies (all states).
    pub fn list_alive(&self) -> Result<Vec<BookieInfo>> {
        let recs = self
            .coord
            .range_scan(keys::bookies_prefix(), keys::bookies_prefix_end())?;
        Ok(recs
            .into_iter()
            .filter_map(
                |rec| match serde_json::from_slice::<BookieInfo>(&rec.value) {
                    Ok(info) => Some(info),
                    Err(err) => {
                        warn!(%err, key = %rec.key, "skip bad bookie registry record");
                        None
                    }
                },
            )
            .collect())
    }

    /// Alive bookies that are Writable and match optional isolation preference.
    pub fn list_writable(&self, isolation: Option<&str>) -> Result<Vec<BookieInfo>> {
        Ok(self
            .list_alive()?
            .into_iter()
            .filter(|b| b.is_writable() && b.matches_isolation(isolation))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coord::MemoryCoordStore;

    #[test]
    fn register_and_list() {
        let coord = Arc::new(MemoryCoordStore::new());
        let reg = BookieRegistry::new(coord);
        reg.register(&BookieInfo::new("bookie-0", "127.0.0.1:3181"))
            .unwrap();
        let alive = reg.list_alive().unwrap();
        assert_eq!(alive.len(), 1);
        assert_eq!(alive[0].bookie_id, "bookie-0");
        assert!(alive[0].is_writable());
    }

    #[test]
    fn list_writable_filters_readonly_and_isolation() {
        let coord = Arc::new(MemoryCoordStore::new());
        let reg = BookieRegistry::new(coord);
        let mut a = BookieInfo::new("a", "a:1");
        a.isolation_groups = vec!["g1".into()];
        let mut b = BookieInfo::new("b", "b:1");
        b.state = bookie_state::READONLY.into();
        let mut c = BookieInfo::new("c", "c:1");
        c.isolation_groups = vec!["g2".into()];
        reg.register(&a).unwrap();
        reg.register(&b).unwrap();
        reg.register(&c).unwrap();
        let w = reg.list_writable(Some("g1")).unwrap();
        assert_eq!(w.len(), 1);
        assert_eq!(w[0].bookie_id, "a");
    }

    #[test]
    fn legacy_json_defaults_writable() {
        let raw = br#"{"bookie_id":"x","address":"x:1"}"#;
        let info: BookieInfo = serde_json::from_slice(raw).unwrap();
        assert!(info.is_writable());
        assert!(info.isolation_groups.is_empty());
    }
}
