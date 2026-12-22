//! Sync [`CoordStore`] backed by [`oxia::OxiaClient`] on a dedicated compio thread.
//!
//! `oxia-client` 0.2 is single-threaded (compio). Other threads talk to it through
//! a channel, matching the SDK guidance for embedding in tokio apps.

use std::sync::mpsc::{self, Receiver, SyncSender};
use std::thread;
use std::time::Duration;

use futures::TryStreamExt;
use open_ledger::Error;
use oxia::{GetResult, OxiaClient, OxiaError};
use tracing::{error, info};

use crate::coord::{CoordStore, KvRecord, PutExpect};

/// Request forwarded to the Oxia bridge (compio) thread.
enum Req {
    /// Point get.
    Get {
        key: String,
        resp: SyncSender<open_ledger::Result<KvRecord>>,
    },
    /// Conditional / ephemeral put.
    Put {
        key: String,
        value: Vec<u8>,
        expect: PutExpect,
        ephemeral: bool,
        resp: SyncSender<open_ledger::Result<i64>>,
    },
    /// Conditional delete.
    Delete {
        key: String,
        expect: Option<i64>,
        resp: SyncSender<open_ledger::Result<()>>,
    },
    /// Native Oxia range scan.
    RangeScan {
        min: String,
        max: String,
        resp: SyncSender<open_ledger::Result<Vec<KvRecord>>>,
    },
}

/// Thread-safe handle to an Oxia client living on a compio runtime.
#[derive(Clone)]
pub struct OxiaCoord {
    tx: SyncSender<Req>,
}

impl OxiaCoord {
    /// Connect to Oxia and spawn the bridge thread.
    pub fn connect(service_address: impl Into<String>) -> open_ledger::Result<Self> {
        let addr = service_address.into();
        // Depth absorbs create storms + auditor scans without blocking callers on the bridge.
        let (tx, rx) = mpsc::sync_channel(256);
        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        thread::Builder::new()
            .name("oxia-coord".into())
            .spawn(move || {
                if let Err(err) = run_bridge(addr, rx, ready_tx) {
                    error!(%err, "oxia bridge exited");
                }
            })
            .map_err(|e| Error::Io(std::io::Error::other(e)))?;
        ready_rx
            .recv_timeout(Duration::from_secs(30))
            .map_err(|_| Error::InvalidArgument("oxia bridge start timeout".into()))?
            .map_err(|e| Error::InvalidArgument(format!("oxia connect: {e}")))?;
        Ok(Self { tx })
    }

    fn call<T>(
        &self,
        make: impl FnOnce(SyncSender<open_ledger::Result<T>>) -> Req,
    ) -> open_ledger::Result<T> {
        let (resp_tx, resp_rx) = mpsc::sync_channel(1);
        self.tx.send(make(resp_tx)).map_err(|_| bridge_closed())?;
        resp_rx.recv().map_err(|_| bridge_closed())?
    }
}

impl CoordStore for OxiaCoord {
    fn get(&self, key: &str) -> open_ledger::Result<KvRecord> {
        self.call(|resp| Req::Get {
            key: key.to_string(),
            resp,
        })
    }

    fn put(
        &self,
        key: &str,
        value: &[u8],
        expect: PutExpect,
        ephemeral: bool,
    ) -> open_ledger::Result<i64> {
        self.call(|resp| Req::Put {
            key: key.to_string(),
            value: value.to_vec(),
            expect,
            ephemeral,
            resp,
        })
    }

    fn delete(&self, key: &str, expect: Option<i64>) -> open_ledger::Result<()> {
        self.call(|resp| Req::Delete {
            key: key.to_string(),
            expect,
            resp,
        })
    }

    fn range_scan(
        &self,
        min_inclusive: &str,
        max_exclusive: &str,
    ) -> open_ledger::Result<Vec<KvRecord>> {
        self.call(|resp| Req::RangeScan {
            min: min_inclusive.to_string(),
            max: max_exclusive.to_string(),
            resp,
        })
    }
}

fn bridge_closed() -> Error {
    Error::InvalidArgument("oxia bridge closed".into())
}

fn map_err(err: OxiaError) -> Error {
    match err {
        OxiaError::KeyNotFound => Error::NotFound(0),
        // expected_record_not_exists and expected_version_id both surface as this.
        OxiaError::UnexpectedVersionId => Error::VersionConflict(0),
        other => Error::InvalidArgument(format!("oxia: {other}")),
    }
}

fn kv_from_record(rec: GetResult) -> KvRecord {
    KvRecord {
        key: rec.key,
        value: rec.value.unwrap_or_default().to_vec(),
        version_id: rec.version.version_id,
    }
}

/// Collect a range scan without the 30s `.await` collect timeout.
///
/// Purpose: orphan GC and auditor listing must read every `/open-ledger/ledgers/` row.
/// `.await` on `range_scan` is bounded by the client request timeout and fails the
/// whole tick once the cluster holds tens of thousands of LedgerMeta records.
///
/// Steps:
/// 1. Open an incremental `range_scan` stream (`max` empty = unbounded).
/// 2. Pull records until the stream ends.
/// 3. Map Oxia errors through [`map_err`].
async fn collect_range_scan(
    client: &OxiaClient,
    min: String,
    max: String,
) -> open_ledger::Result<Vec<KvRecord>> {
    let mut stream = client
        .range_scan(min, max)
        .stream()
        .await
        .map_err(map_err)?;
    let mut out = Vec::new();
    while let Some(rec) = stream.try_next().await.map_err(map_err)? {
        out.push(kv_from_record(rec));
    }
    Ok(out)
}

/// True when an Oxia error means the client session is gone and must be rebuilt.
fn session_dead(err: &Error) -> bool {
    err.to_string().to_ascii_lowercase().contains("session")
}

/// Reconnect `OxiaClient` after session death. Retries until success.
async fn reconnect_client(addr: &str) -> OxiaClient {
    loop {
        match OxiaClient::connect(addr).await {
            Ok(c) => {
                info!("oxia coord bridge reconnected");
                return c;
            }
            Err(err) => {
                error!(%err, "oxia coord reconnect failed");
                compio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

fn run_bridge(
    addr: String,
    rx: Receiver<Req>,
    ready: SyncSender<Result<(), String>>,
) -> Result<(), String> {
    let rt = compio::runtime::Runtime::new().map_err(|e| e.to_string())?;
    rt.block_on(async move {
        let mut client = match OxiaClient::connect(addr.clone()).await {
            Ok(c) => c,
            Err(err) => {
                let _ = ready.send(Err(err.to_string()));
                return;
            }
        };
        info!("oxia coord bridge connected");
        let _ = ready.send(Ok(()));

        while let Ok(req) = rx.recv() {
            match req {
                Req::Get { key, resp } => {
                    let mut out = client
                        .get(key.clone())
                        .await
                        .map(kv_from_record)
                        .map_err(map_err);
                    if out.as_ref().err().is_some_and(session_dead) {
                        client = reconnect_client(&addr).await;
                        out = client.get(key).await.map(kv_from_record).map_err(map_err);
                    }
                    let _ = resp.send(out);
                }
                Req::Put {
                    key,
                    value,
                    expect,
                    ephemeral,
                    resp,
                } => {
                    let put_once = |client: &OxiaClient, key: String, value: Vec<u8>| {
                        let mut put = client.put(key, value);
                        match expect {
                            PutExpect::Any => {}
                            PutExpect::NotExists => put = put.expected_record_not_exists(),
                            PutExpect::Version(v) => put = put.expected_version_id(v),
                        }
                        if ephemeral {
                            put = put.ephemeral();
                        }
                        put
                    };
                    let mut out = put_once(&client, key.clone(), value.clone())
                        .await
                        .map(|r| r.version.version_id)
                        .map_err(map_err);
                    if out.as_ref().err().is_some_and(session_dead) {
                        client = reconnect_client(&addr).await;
                        out = put_once(&client, key, value)
                            .await
                            .map(|r| r.version.version_id)
                            .map_err(map_err);
                    }
                    let _ = resp.send(out);
                }
                Req::Delete { key, expect, resp } => {
                    let del_once = |client: &OxiaClient, key: String| {
                        let mut del = client.delete(key);
                        if let Some(v) = expect {
                            del = del.expected_version_id(v);
                        }
                        del
                    };
                    let mut out = del_once(&client, key.clone()).await.map_err(map_err);
                    if out.as_ref().err().is_some_and(session_dead) {
                        client = reconnect_client(&addr).await;
                        out = del_once(&client, key).await.map_err(map_err);
                    }
                    let _ = resp.send(out);
                }
                Req::RangeScan { min, max, resp } => {
                    let mut out = collect_range_scan(&client, min.clone(), max.clone()).await;
                    if out.as_ref().err().is_some_and(session_dead) {
                        client = reconnect_client(&addr).await;
                        out = collect_range_scan(&client, min, max).await;
                    }
                    let _ = resp.send(out);
                }
            }
        }
    });
    Ok(())
}
