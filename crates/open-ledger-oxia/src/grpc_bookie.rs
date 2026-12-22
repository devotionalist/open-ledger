//! Blocking gRPC helpers for AutoRecovery workers.
//!
//! Holds one [`Channel`] per [`RemoteBookie`] and reconnects only on transport failure.

use std::sync::Mutex;
use std::time::Duration;

use bytes::Bytes;
use open_ledger::{Entry, EntryId, Error, LedgerId, Result};
use tokio::runtime::Runtime;
use tonic::transport::Channel;
use tonic::{Code, Request, Status};

/// Generated Bookie gRPC types (docs omitted).
#[allow(missing_docs)]
pub mod pb {
    tonic::include_proto!("openledger.bookie.v1");
}

use pb::bookie_client::BookieClient;
use pb::{
    CreateLedgerRequest, DeleteLedgerRequest, FenceLedgerRequest, ListEntriesRequest,
    ReadEntriesRequest, ReadEntryRequest, RecoveryAddEntryRequest,
};

/// Thin blocking client for the RPCs AutoRecovery needs.
pub struct RemoteBookie {
    rt: Runtime,
    addr: String,
    channel: Mutex<Channel>,
}

impl RemoteBookie {
    /// Dial `http://host:port` and keep the channel for subsequent RPCs.
    pub fn connect(addr: impl Into<String>) -> Result<Self> {
        let addr = normalize_addr(addr.into());
        let rt = Runtime::new().map_err(Error::Io)?;
        let channel = rt.block_on(connect_channel(&addr))?;
        Ok(Self {
            rt,
            addr,
            channel: Mutex::new(channel),
        })
    }

    /// Run `op` on the cached channel; on transport failure, redial once and retry.
    fn call<T>(
        &self,
        mut op: impl FnMut(&mut BookieClient<Channel>) -> std::result::Result<T, Status>,
    ) -> Result<T> {
        let cached = self.channel.lock().expect("remote bookie channel").clone();
        match op(&mut BookieClient::new(cached)) {
            Ok(v) => return Ok(v),
            Err(status) if is_transport_err(&status) => {}
            Err(status) => return Err(map_status(status)),
        }
        let ch = self.rt.block_on(connect_channel(&self.addr))?;
        *self.channel.lock().expect("remote bookie channel") = ch.clone();
        op(&mut BookieClient::new(ch)).map_err(map_status)
    }

    /// Create ledger on this bookie (idempotent when already present with same key).
    pub fn create_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        let master_key = master_key.to_vec();
        match self.call(|c| {
            self.rt
                .block_on(c.create_ledger(Request::new(CreateLedgerRequest {
                    ledger_id,
                    master_key: master_key.clone(),
                })))
        }) {
            Ok(_) | Err(Error::AlreadyExists(_)) => Ok(()),
            Err(err) => Err(err),
        }
    }

    /// List entry ids on this bookie.
    pub fn list_entries(&self, ledger_id: LedgerId) -> Result<Vec<EntryId>> {
        let resp = self.call(|c| {
            self.rt
                .block_on(c.list_entries(Request::new(ListEntriesRequest { ledger_id })))
        })?;
        Ok(resp.into_inner().entry_ids)
    }

    /// Read one entry.
    pub fn read_entry(&self, ledger_id: LedgerId, entry_id: EntryId) -> Result<Entry> {
        let resp = self.call(|c| {
            self.rt
                .block_on(c.read_entry(Request::new(ReadEntryRequest {
                    ledger_id,
                    entry_id,
                })))
        })?;
        let e = resp
            .into_inner()
            .entry
            .ok_or_else(|| Error::Codec("empty ReadEntryResponse".into()))?;
        Ok(entry_from_pb(e))
    }

    /// Read up to `max` entries with `entry_id >= from_entry_id` (gaps skipped).
    pub fn read_entries(
        &self,
        ledger_id: LedgerId,
        from_entry_id: EntryId,
        max: u32,
    ) -> Result<Vec<Entry>> {
        let resp = self.call(|c| {
            self.rt
                .block_on(c.read_entries(Request::new(ReadEntriesRequest {
                    ledger_id,
                    from_entry_id,
                    max,
                })))
        })?;
        Ok(resp
            .into_inner()
            .entries
            .into_iter()
            .map(entry_from_pb)
            .collect())
    }

    /// Recovery add onto this bookie.
    pub fn recovery_add_entry(
        &self,
        ledger_id: LedgerId,
        entry_id: EntryId,
        lac: i64,
        payload: Bytes,
        master_key: &[u8],
    ) -> Result<()> {
        let master_key = master_key.to_vec();
        let payload = payload.to_vec();
        self.call(|c| {
            self.rt
                .block_on(c.recovery_add_entry(Request::new(RecoveryAddEntryRequest {
                    ledger_id,
                    entry_id,
                    lac,
                    payload: payload.clone(),
                    master_key: master_key.clone(),
                })))
        })
        .map(|_| ())
    }

    /// Drop ledger data on this bookie.
    pub fn delete_ledger(&self, ledger_id: LedgerId) -> Result<()> {
        match self.call(|c| {
            let mut req = Request::new(DeleteLedgerRequest { ledger_id });
            req.set_timeout(Duration::from_secs(10));
            self.rt.block_on(c.delete_ledger(req))
        }) {
            Ok(_) => Ok(()),
            Err(Error::NotFound(_)) => Ok(()),
            Err(err) => Err(err),
        }
    }

    /// Fence ledger on this bookie.
    pub fn fence_ledger(&self, ledger_id: LedgerId, master_key: &[u8]) -> Result<()> {
        let master_key = master_key.to_vec();
        self.call(|c| {
            let mut req = Request::new(FenceLedgerRequest {
                ledger_id,
                master_key: master_key.clone(),
            });
            req.set_timeout(Duration::from_secs(10));
            self.rt.block_on(c.fence_ledger(req))
        })
        .map(|_| ())
    }
}

fn entry_from_pb(e: pb::Entry) -> Entry {
    Entry::new(e.ledger_id, e.entry_id, e.lac, Bytes::from(e.payload))
}

fn normalize_addr(addr: String) -> String {
    if addr.starts_with("http://") || addr.starts_with("https://") {
        addr
    } else {
        format!("http://{addr}")
    }
}

async fn connect_channel(addr: &str) -> Result<Channel> {
    Channel::from_shared(addr.to_string())
        .map_err(|e| Error::InvalidArgument(format!("bookie addr: {e}")))?
        .timeout(Duration::from_secs(10))
        .http2_keep_alive_interval(Duration::from_secs(30))
        .keep_alive_timeout(Duration::from_secs(10))
        .keep_alive_while_idle(true)
        .initial_connection_window_size(1 << 20)
        .initial_stream_window_size(1 << 20)
        .connect()
        .await
        .map_err(|e| Error::InvalidArgument(format!("dial bookie: {e}")))
}

fn is_transport_err(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::Unavailable | Code::Cancelled | Code::DeadlineExceeded | Code::Unknown
    )
}

fn map_status(status: Status) -> Error {
    match status.code() {
        Code::NotFound => Error::NotFound(0),
        Code::AlreadyExists => Error::AlreadyExists(0),
        Code::FailedPrecondition if status.message().contains("fenced") => Error::Fenced(0),
        Code::Aborted if status.message().contains("conflict") => Error::Conflict {
            ledger_id: 0,
            entry_id: 0,
        },
        _ => Error::InvalidArgument(format!("bookie rpc: {status}")),
    }
}
