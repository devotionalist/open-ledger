//! Bookie gRPC service — **Callback / async reaction model**.
//!
//! Mirrors OpenKV's CallbackService discipline (Rust/tonic equivalent of
//! C++ `ServerUnaryReactor`):
//!
//! 1. **Receive thread** (tonic poll / reactor): parse request, schedule work, return a future.
//! 2. **Write pool**: journal prepare (`AddEntry`, fence, …) only.
//! 3. **Wait pool**: journal ticket wait (held across `sync_data`); AddEntry Finishes
//!    after journal durability and runs `finish_mutation` in the background; other
//!    mutates still wait for finish before Finish. Completer is enqueued before
//!    prepare returns so RPC cancel cannot skip finish.
//! 4. **Read pool**: seek / range reads (`ReadEntry`, `ReadEntries`).
//! 5. **Cheap path**: memory-only RPCs (`IsFenced`, `ReadLastConfirmed`, …) run inline on the reactor.
//! 6. **Finish**: the future completes → tonic sends the response (no sync wait on the receive path).
//!
//! Hot path must not call blocking gRPC stubs or sleep on the receive thread.

use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use open_ledger::{Error, JournalTicket, LocalBookie, PendingMutation};
use prost::Message;
use prost_types::Any;
use tokio::sync::oneshot;
use tonic::{Request, Response, Status};

use crate::metrics::Metrics;
use crate::work_pool::WorkPool;

/// Wire shape of `google.rpc.Status` (grpc-status-details-bin).
#[derive(Clone, PartialEq, Message)]
struct GoogleRpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<Any>,
}

/// Generated Bookie protobuf types (`openledger.bookie.v1`).
pub mod pb {
    tonic::include_proto!("openledger.bookie.v1");
}

use pb::bookie_error::Kind as ErrKind;
use pb::bookie_server::Bookie as BookieRpc;
use pb::*;

/// Async Bookie service over [`LocalBookie`].
pub struct BookieService {
    bookie: Arc<LocalBookie>,
    metrics: Arc<Metrics>,
    write_pool: Arc<WorkPool>,
    /// Journal wait + apply/persist (sized like the write pool).
    wait_pool: Arc<WorkPool>,
    read_pool: Arc<WorkPool>,
}

impl BookieService {
    /// Serve RPCs; prepare / wait+finish / read use separate [`WorkPool`]s.
    pub fn new(
        bookie: Arc<LocalBookie>,
        metrics: Arc<Metrics>,
        write_pool: Arc<WorkPool>,
        wait_pool: Arc<WorkPool>,
        read_pool: Arc<WorkPool>,
    ) -> Self {
        Self {
            bookie,
            metrics,
            write_pool,
            wait_pool,
            read_pool,
        }
    }

    async fn react_on<T, F>(
        &self,
        pool: &WorkPool,
        method: &'static str,
        bytes: Option<(u64, &'static str)>,
        f: F,
    ) -> Result<T, Status>
    where
        T: Send + 'static,
        F: FnOnce(&LocalBookie) -> open_ledger::Result<T> + Send + 'static,
    {
        let started = Instant::now();
        let bookie = Arc::clone(&self.bookie);
        let result = pool
            .run(move || f(&bookie))
            .await
            .map_err(|e| Status::internal(format!("work pool join: {e}")))?;
        observe(&self.metrics, method, bytes, started, &result);
        result.map_err(map_err)
    }

    /// Journal mutate path: write-pool prepare → wait-pool wait (+ finish).
    ///
    /// Completer owns [`PendingMutation`] / [`JournalTicket`] before the prepare job
    /// returns so RPC cancel cannot drop a durable journal record without advancing
    /// checkpoint. Write-pool threads stay free during journal `sync_data`.
    ///
    /// Steps:
    /// 1. Schedule prepare on the write pool (encode + `append_submit`).
    /// 2. On `Ok(Some)`, wait-pool runs `ticket.wait` (journal durable).
    /// 3. If [`PendingMutation::ack_after_journal_wait`] (AddEntry): `tx.send(Ok)`,
    ///    then re-queue `finish_mutation` on the wait pool (serve/ckpt off Qa;
    ///    wait worker free for the next ticket).
    /// 4. Else (create / fence / LAC / delete): `finish_mutation` then `tx.send`.
    /// 5. Reactor awaits `rx`, observes metrics, maps errors to tonic [`Status`].
    ///
    /// Failure: prepare / journal wait errors fail the RPC. Post-ack `finish_mutation`
    /// errors are logged; the record remains durable in the journal for replay.
    #[allow(clippy::result_large_err)]
    async fn react_write<F>(
        &self,
        method: &'static str,
        bytes: Option<(u64, &'static str)>,
        prepare: F,
    ) -> Result<(), Status>
    where
        F: FnOnce(
                &LocalBookie,
            ) -> open_ledger::Result<Option<(PendingMutation, JournalTicket)>>
            + Send
            + 'static,
    {
        let started = Instant::now();
        let bookie = Arc::clone(&self.bookie);
        let wait_pool = Arc::clone(&self.wait_pool);
        let (tx, rx) = oneshot::channel::<open_ledger::Result<()>>();

        self.write_pool
            .run(move || match prepare(&bookie) {
                Err(e) => {
                    let _ = tx.send(Err(e));
                }
                Ok(None) => {
                    let _ = tx.send(Ok(()));
                }
                Ok(Some((pending, ticket))) => {
                    let bookie = Arc::clone(&bookie);
                    let wait_pool_finish = Arc::clone(&wait_pool);
                    let early_ack = pending.ack_after_journal_wait();
                    wait_pool.spawn(move || {
                        let end = match ticket.wait() {
                            Ok(end) => end,
                            Err(e) => {
                                let _ = tx.send(Err(e));
                                return;
                            }
                        };
                        if early_ack {
                            // Ack at journal durability; re-queue finish so this
                            // worker can take another ticket.wait immediately.
                            let _ = tx.send(Ok(()));
                            let bookie = Arc::clone(&bookie);
                            wait_pool_finish.spawn(move || {
                                if let Err(e) = bookie.finish_mutation(pending, end) {
                                    tracing::error!(
                                        target: "openledgerd::grpc",
                                        error = %e,
                                        method,
                                        "finish_mutation after AddEntry ack failed; journal durable, will replay"
                                    );
                                }
                            });
                        } else if let Err(e) = bookie.finish_mutation(pending, end) {
                            let _ = tx.send(Err(e));
                        } else {
                            let _ = tx.send(Ok(()));
                        }
                    });
                }
            })
            .await
            .map_err(|e| Status::internal(format!("work pool join: {e}")))?;

        let result = rx
            .await
            .map_err(|_| Status::internal("journal completer dropped"))?;
        observe(&self.metrics, method, bytes, started, &result);
        result.map_err(|e| self.fail_rpc(method, bytes, started, e))
    }

    /// Record a failed mutate RPC and map to tonic [`Status`].
    fn fail_rpc(
        &self,
        method: &'static str,
        bytes: Option<(u64, &'static str)>,
        started: Instant,
        err: Error,
    ) -> Status {
        self.metrics.observe_rpc(
            method,
            false,
            Some(error_kind(&err)),
            bytes,
            started,
        );
        map_err(err)
    }

    /// Seek / range read path (`ReadEntry`, `ReadEntries`).
    #[allow(clippy::result_large_err)]
    async fn react_read<T, F>(
        &self,
        method: &'static str,
        bytes: Option<(u64, &'static str)>,
        f: F,
    ) -> Result<T, Status>
    where
        T: Send + 'static,
        F: FnOnce(&LocalBookie) -> open_ledger::Result<T> + Send + 'static,
    {
        self.react_on(&self.read_pool, method, bytes, f).await
    }

    /// Memory-only RPCs: run inline on the reactor (no disk / journal).
    #[allow(clippy::result_large_err)]
    fn react_cheap<T, F>(&self, method: &'static str, f: F) -> Result<T, Status>
    where
        F: FnOnce(&LocalBookie) -> open_ledger::Result<T>,
    {
        let started = Instant::now();
        let result = f(&self.bookie);
        observe(&self.metrics, method, None, started, &result);
        result.map_err(map_err)
    }
}

/// Map ledger [`Error`] to tonic [`Status`] with a packed `BookieError` detail.
fn map_err(err: Error) -> Status {
    let (code, kind, ledger_id, entry_id, message) = match &err {
        Error::AlreadyExists(id) => (
            tonic::Code::AlreadyExists,
            ErrKind::AlreadyExists,
            *id,
            0,
            err.to_string(),
        ),
        Error::NotFound(id) => (
            tonic::Code::NotFound,
            ErrKind::NotFound,
            *id,
            0,
            err.to_string(),
        ),
        Error::NoSuchEntry {
            ledger_id,
            entry_id,
        } => (
            tonic::Code::NotFound,
            ErrKind::NoSuchEntry,
            *ledger_id,
            *entry_id,
            err.to_string(),
        ),
        Error::Fenced(id) => (
            tonic::Code::FailedPrecondition,
            ErrKind::Fenced,
            *id,
            0,
            err.to_string(),
        ),
        Error::Sealed(id) => (
            tonic::Code::FailedPrecondition,
            ErrKind::Fenced,
            *id,
            0,
            err.to_string(),
        ),
        Error::Unauthorized(id) => (
            tonic::Code::PermissionDenied,
            ErrKind::Unauthorized,
            *id,
            0,
            err.to_string(),
        ),
        Error::Conflict {
            ledger_id,
            entry_id,
        } => (
            tonic::Code::Aborted,
            ErrKind::Conflict,
            *ledger_id,
            *entry_id,
            err.to_string(),
        ),
        Error::BadEntryId {
            ledger_id,
            expected: _,
            got,
        } => (
            tonic::Code::InvalidArgument,
            ErrKind::Conflict,
            *ledger_id,
            *got,
            err.to_string(),
        ),
        Error::InvalidArgument(msg) => (
            tonic::Code::InvalidArgument,
            ErrKind::InvalidArgument,
            0,
            0,
            msg.clone(),
        ),
        Error::VersionConflict(id) => (
            tonic::Code::Aborted,
            ErrKind::Conflict,
            *id,
            0,
            err.to_string(),
        ),
        Error::MetaConflict(msg) => (
            tonic::Code::Aborted,
            ErrKind::Conflict,
            0,
            0,
            msg.clone(),
        ),
        Error::NotEnoughBookies => (
            tonic::Code::Unavailable,
            ErrKind::Internal,
            0,
            0,
            err.to_string(),
        ),
        Error::Io(_) | Error::Codec(_) => (
            tonic::Code::Internal,
            ErrKind::Internal,
            0,
            0,
            err.to_string(),
        ),
    };
    let detail = BookieError {
        kind: kind.into(),
        ledger_id,
        entry_id,
        message: message.clone(),
    };
    let rpc = GoogleRpcStatus {
        code: code as i32,
        message: message.clone(),
        details: vec![Any {
            type_url: "type.googleapis.com/openledger.bookie.v1.BookieError".into(),
            value: detail.encode_to_vec(),
        }],
    };
    Status::with_details(code, message, rpc.encode_to_vec().into())
}

fn to_pb_entry(e: open_ledger::Entry) -> Entry {
    Entry {
        ledger_id: e.ledger_id,
        entry_id: e.entry_id,
        lac: e.lac,
        payload: e.payload.to_vec(),
    }
}

#[allow(clippy::result_large_err)]
fn require_key(key: &[u8]) -> Result<(), Status> {
    if key.is_empty() {
        Err(Status::invalid_argument("master key must not be empty"))
    } else {
        Ok(())
    }
}

fn observe<T>(
    metrics: &Metrics,
    method: &'static str,
    bytes: Option<(u64, &'static str)>,
    started: Instant,
    result: &open_ledger::Result<T>,
) {
    metrics.observe_rpc(
        method,
        result.is_ok(),
        result.as_ref().err().map(error_kind),
        bytes,
        started,
    );
}

fn error_kind(err: &Error) -> &'static str {
    match err {
        Error::AlreadyExists(_) => "already_exists",
        Error::NotFound(_) => "not_found",
        Error::NoSuchEntry { .. } => "no_such_entry",
        Error::Fenced(_) => "fenced",
        Error::Sealed(_) => "sealed",
        Error::Unauthorized(_) => "unauthorized",
        Error::Conflict { .. } => "conflict",
        Error::BadEntryId { .. } => "bad_entry_id",
        Error::VersionConflict(_) => "version_conflict",
        Error::MetaConflict(_) => "meta_conflict",
        Error::NotEnoughBookies => "not_enough_bookies",
        Error::InvalidArgument(_) => "invalid_argument",
        Error::Io(_) => "io",
        Error::Codec(_) => "codec",
    }
}

#[tonic::async_trait]
impl BookieRpc for BookieService {
    async fn create_ledger(
        &self,
        req: Request<CreateLedgerRequest>,
    ) -> Result<Response<CreateLedgerResponse>, Status> {
        let r = req.into_inner();
        require_key(&r.master_key)?;
        self.react_write("CreateLedger", None, move |b| {
            b.prepare_create_ledger(r.ledger_id, &r.master_key)
        })
        .await?;
        Ok(Response::new(CreateLedgerResponse {}))
    }

    async fn add_entry(
        &self,
        req: Request<AddEntryRequest>,
    ) -> Result<Response<AddEntryResponse>, Status> {
        let r = req.into_inner();
        require_key(&r.master_key)?;
        let nbytes = r.payload.len() as u64;
        self.react_write("AddEntry", Some((nbytes, "in")), move |b| {
            b.prepare_add_entry(
                r.ledger_id,
                r.entry_id,
                r.lac,
                Bytes::from(r.payload),
                &r.master_key,
            )
        })
        .await?;
        Ok(Response::new(AddEntryResponse {}))
    }

    async fn recovery_add_entry(
        &self,
        req: Request<RecoveryAddEntryRequest>,
    ) -> Result<Response<RecoveryAddEntryResponse>, Status> {
        let r = req.into_inner();
        require_key(&r.master_key)?;
        let nbytes = r.payload.len() as u64;
        self.react_write("RecoveryAddEntry", Some((nbytes, "in")), move |b| {
            b.prepare_recovery_add_entry(
                r.ledger_id,
                r.entry_id,
                r.lac,
                Bytes::from(r.payload),
                &r.master_key,
            )
        })
        .await?;
        Ok(Response::new(RecoveryAddEntryResponse {}))
    }

    async fn read_entry(
        &self,
        req: Request<ReadEntryRequest>,
    ) -> Result<Response<ReadEntryResponse>, Status> {
        let r = req.into_inner();
        let entry = self
            .react_read("ReadEntry", None, move |b| {
                b.read_entry(r.ledger_id, r.entry_id)
            })
            .await?;
        self.metrics
            .observe_bytes("ReadEntry", "out", entry.payload.len() as u64);
        Ok(Response::new(ReadEntryResponse {
            entry: Some(to_pb_entry(entry)),
        }))
    }

    async fn read_entries(
        &self,
        req: Request<ReadEntriesRequest>,
    ) -> Result<Response<ReadEntriesResponse>, Status> {
        let r = req.into_inner();
        let max = r.max as usize;
        let entries = self
            .react_read("ReadEntries", None, move |b| {
                b.read_entries(r.ledger_id, r.from_entry_id, max)
            })
            .await?;
        let nbytes: u64 = entries.iter().map(|e| e.payload.len() as u64).sum();
        self.metrics.observe_bytes("ReadEntries", "out", nbytes);
        Ok(Response::new(ReadEntriesResponse {
            entries: entries.into_iter().map(to_pb_entry).collect(),
        }))
    }

    async fn list_entries(
        &self,
        req: Request<ListEntriesRequest>,
    ) -> Result<Response<ListEntriesResponse>, Status> {
        let r = req.into_inner();
        let entry_ids = self.react_cheap("ListEntries", |b| b.list_entries(r.ledger_id))?;
        Ok(Response::new(ListEntriesResponse { entry_ids }))
    }

    async fn fence_ledger(
        &self,
        req: Request<FenceLedgerRequest>,
    ) -> Result<Response<FenceLedgerResponse>, Status> {
        let r = req.into_inner();
        require_key(&r.master_key)?;
        self.react_write("FenceLedger", None, move |b| {
            b.prepare_fence_ledger(r.ledger_id, &r.master_key)
        })
        .await?;
        Ok(Response::new(FenceLedgerResponse {}))
    }

    async fn set_explicit_lac(
        &self,
        req: Request<SetExplicitLacRequest>,
    ) -> Result<Response<SetExplicitLacResponse>, Status> {
        let r = req.into_inner();
        require_key(&r.master_key)?;
        self.react_write("SetExplicitLac", None, move |b| {
            b.prepare_set_explicit_lac(r.ledger_id, r.lac, &r.master_key)
        })
        .await?;
        Ok(Response::new(SetExplicitLacResponse {}))
    }

    async fn read_last_confirmed(
        &self,
        req: Request<ReadLastConfirmedRequest>,
    ) -> Result<Response<ReadLastConfirmedResponse>, Status> {
        let r = req.into_inner();
        let lac = self.react_cheap("ReadLastConfirmed", |b| {
            b.read_last_confirmed(r.ledger_id)
        })?;
        Ok(Response::new(ReadLastConfirmedResponse { lac }))
    }

    async fn last_entry_id(
        &self,
        req: Request<LastEntryIdRequest>,
    ) -> Result<Response<LastEntryIdResponse>, Status> {
        let r = req.into_inner();
        let entry_id = self.react_cheap("LastEntryId", |b| b.last_entry_id(r.ledger_id))?;
        Ok(Response::new(LastEntryIdResponse { entry_id }))
    }

    async fn is_fenced(
        &self,
        req: Request<IsFencedRequest>,
    ) -> Result<Response<IsFencedResponse>, Status> {
        let r = req.into_inner();
        let fenced = self.react_cheap("IsFenced", |b| b.is_fenced(r.ledger_id))?;
        Ok(Response::new(IsFencedResponse { fenced }))
    }

    async fn delete_ledger(
        &self,
        req: Request<DeleteLedgerRequest>,
    ) -> Result<Response<DeleteLedgerResponse>, Status> {
        let r = req.into_inner();
        self.react_write("DeleteLedger", None, move |b| {
            b.prepare_delete_ledger(r.ledger_id)
        })
        .await?;
        Ok(Response::new(DeleteLedgerResponse {}))
    }
}
