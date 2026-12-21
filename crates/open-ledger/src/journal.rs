//! OLJ1 journal: frame codec + segmented WAL with group commit.
//!
//! **Codec:** [`encode_record`] / [`scan`]. Add payloads stay as shared [`Bytes`] so the
//! flusher can write without copying into the encode buffer. A short torn tail (crash
//! during `write`) is truncated; bad magic on a complete header refuses open.
//!
//! **WAL:** [`GroupJournal`] / [`JournalTicket`] — submit, coalesce, one durable sync,
//! segment rotate/GC. Offsets are global across `journal-{start}.log` files.

use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use bytes::{Bytes, BytesMut};

use crate::bookie_state::Rec;
use crate::error::{Error, Result};
use crate::flush_coalesce::{
    coalesce_group_commit, validate_batch_max, HasGroupCommitFlags, DEFAULT_BATCH_DELAY,
    DEFAULT_BATCH_MAX_RECORDS,
};
use crate::types::LedgerId;

const MAGIC: [u8; 4] = *b"OLJ1";
const MAX_BODY: u32 = 32 * 1024 * 1024;

const TAG_CREATE: u8 = 1;
const TAG_ADD: u8 = 2;
const TAG_FENCE: u8 = 3;
const TAG_LAC: u8 = 4;
const TAG_DELETE: u8 = 5;

/// Journal scan result: complete records plus optional torn-tail metadata.
pub(crate) struct Scanned {
    /// `(byte_offset, record)` pairs for every complete frame.
    pub records: Vec<(u64, Rec)>,
    /// Bytes that form complete records. A torn suffix starts here.
    pub good_len: u64,
    /// `true` when a partial frame trails [`Self::good_len`].
    pub torn_tail: bool,
}

/// One OLJ1 frame: contiguous prefix plus optional Add payload (refcount share).
#[derive(Debug, Clone)]
pub(crate) struct EncodedRecord {
    /// Bytes through the payload length prefix (or the full frame when no suffix).
    pub prefix: Bytes,
    /// Add entry payload written immediately after [`Self::prefix`].
    pub payload: Option<Bytes>,
}

impl EncodedRecord {
    /// Total on-wire length of this frame.
    pub fn len(&self) -> usize {
        self.prefix.len() + self.payload.as_ref().map(|p| p.len()).unwrap_or(0)
    }

    /// Append the full frame into `out` (one payload copy into the coalesce buffer).
    #[cfg(test)]
    pub fn append_to(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.prefix);
        if let Some(p) = &self.payload {
            out.extend_from_slice(p);
        }
    }
}

/// Encode one [`Rec`] as an `OLJ1` framed journal record into a fresh buffer.
#[cfg(test)]
pub(crate) fn encode(rec: &Rec) -> Result<Vec<u8>> {
    let enc = encode_record(rec)?;
    let mut out = Vec::with_capacity(enc.len());
    enc.append_to(&mut out);
    Ok(out)
}

/// Encode `rec` without copying Add payloads into the prefix buffer.
pub(crate) fn encode_record(rec: &Rec) -> Result<EncodedRecord> {
    match rec {
        Rec::Add {
            ledger_id,
            entry_id,
            lac,
            payload,
            recovery,
            master_key,
        } => encode_add(
            *ledger_id,
            *entry_id,
            *lac,
            payload.clone(),
            *recovery,
            master_key,
        ),
        other => {
            let mut out = BytesMut::new();
            encode_non_add(other, &mut out)?;
            Ok(EncodedRecord {
                prefix: out.freeze(),
                payload: None,
            })
        }
    }
}

fn encode_add(
    ledger_id: LedgerId,
    entry_id: u64,
    lac: i64,
    payload: Bytes,
    recovery: bool,
    master_key: &[u8],
) -> Result<EncodedRecord> {
    let mut prefix = BytesMut::new();
    prefix.extend_from_slice(&MAGIC);
    prefix.extend_from_slice(&0u32.to_le_bytes());
    let body_start = prefix.len();
    prefix.extend_from_slice(&[TAG_ADD, u8::from(recovery)]);
    put_u64(&mut prefix, ledger_id);
    put_u64(&mut prefix, entry_id);
    put_i64(&mut prefix, lac);
    put_bytes(&mut prefix, master_key)?;
    let payload_len = u32::try_from(payload.len())
        .map_err(|_| Error::InvalidArgument("field exceeds u32 length".into()))?;
    prefix.extend_from_slice(&payload_len.to_le_bytes());
    // body = prefix[body_start..] + payload
    let body_len = (prefix.len() - body_start)
        .checked_add(payload.len())
        .ok_or_else(|| Error::InvalidArgument("journal record too large".into()))?;
    if body_len > MAX_BODY as usize {
        return Err(Error::InvalidArgument("journal record too large".into()));
    }
    prefix[4..8].copy_from_slice(&(body_len as u32).to_le_bytes());
    Ok(EncodedRecord {
        prefix: prefix.freeze(),
        payload: Some(payload),
    })
}

fn encode_non_add(rec: &Rec, out: &mut BytesMut) -> Result<()> {
    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&0u32.to_le_bytes());
    let body_start = out.len();
    match rec {
        Rec::Create {
            ledger_id,
            master_key,
        } => {
            out.extend_from_slice(&[TAG_CREATE]);
            put_u64(out, *ledger_id);
            put_bytes(out, master_key)?;
        }
        Rec::Add { .. } => unreachable!("Add uses encode_add"),
        Rec::Fence {
            ledger_id,
            master_key,
        } => {
            out.extend_from_slice(&[TAG_FENCE]);
            put_u64(out, *ledger_id);
            put_bytes(out, master_key)?;
        }
        Rec::ExplicitLac {
            ledger_id,
            lac,
            master_key,
        } => {
            out.extend_from_slice(&[TAG_LAC]);
            put_u64(out, *ledger_id);
            put_i64(out, *lac);
            put_bytes(out, master_key)?;
        }
        Rec::Delete { ledger_id } => {
            out.extend_from_slice(&[TAG_DELETE]);
            put_u64(out, *ledger_id);
        }
    }
    let body_len = out.len() - body_start;
    if body_len > MAX_BODY as usize {
        out.clear();
        return Err(Error::InvalidArgument("journal record too large".into()));
    }
    out[4..8].copy_from_slice(&(body_len as u32).to_le_bytes());
    Ok(())
}

/// Scan `buf` for complete frames; bad magic on a full header is corruption.
pub(crate) fn scan(buf: &[u8]) -> Result<Scanned> {
    let mut i = 0usize;
    let mut records = Vec::new();
    while i < buf.len() {
        // Crash after an aligned O_DIRECT write can leave a `0xFF` pad past the last frame.
        if crate::durable_io::is_align_pad(&buf[i..]) {
            return Ok(Scanned {
                records,
                good_len: i as u64,
                torn_tail: true,
            });
        }
        if buf.len() - i < 8 {
            return Ok(Scanned {
                records,
                good_len: i as u64,
                torn_tail: true,
            });
        }
        if buf[i..i + 4] != MAGIC {
            return Err(Error::Codec(format!("bad journal magic at offset {i}")));
        }
        let body_len = u32::from_le_bytes(buf[i + 4..i + 8].try_into().unwrap());
        if body_len > MAX_BODY {
            return Err(Error::Codec(format!(
                "journal record at {i} exceeds max length"
            )));
        }
        let total = 8 + body_len as usize;
        if buf.len() - i < total {
            return Ok(Scanned {
                records,
                good_len: i as u64,
                torn_tail: true,
            });
        }
        let body = &buf[i + 8..i + total];
        let rec = decode_body(body)?;
        records.push((i as u64, rec));
        i += total;
    }
    Ok(Scanned {
        records,
        good_len: i as u64,
        torn_tail: false,
    })
}

/// Decode a journal body (tag + fields); rejects unknown tags and trailing bytes.
fn decode_body(body: &[u8]) -> Result<Rec> {
    if body.is_empty() {
        return Err(Error::Codec("empty journal body".into()));
    }
    let mut r = Reader { s: body, i: 1 };
    let rec = match body[0] {
        TAG_CREATE => Rec::Create {
            ledger_id: r.u64()?,
            master_key: r.bytes()?,
        },
        TAG_ADD => {
            let flags = r.u8()?;
            Rec::Add {
                recovery: flags & 1 == 1,
                ledger_id: r.u64()?,
                entry_id: r.u64()?,
                lac: r.i64()?,
                master_key: r.bytes()?,
                payload: Bytes::from(r.bytes()?),
            }
        }
        TAG_FENCE => Rec::Fence {
            ledger_id: r.u64()?,
            master_key: r.bytes()?,
        },
        TAG_LAC => Rec::ExplicitLac {
            ledger_id: r.u64()?,
            lac: r.i64()?,
            master_key: r.bytes()?,
        },
        TAG_DELETE => Rec::Delete {
            ledger_id: r.u64()?,
        },
        tag => return Err(Error::Codec(format!("unknown journal tag {tag}"))),
    };
    if r.i != r.s.len() {
        return Err(Error::Codec("trailing bytes in journal record".into()));
    }
    Ok(rec)
}

/// Cursor over a journal body for typed field reads.
struct Reader<'a> {
    s: &'a [u8],
    i: usize,
}

impl Reader<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8]> {
        if self.s.len() - self.i < n {
            return Err(Error::Codec("truncated journal field".into()));
        }
        let out = &self.s[self.i..self.i + n];
        self.i += n;
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes(b.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<LedgerId> {
        let b = self.take(8)?;
        Ok(u64::from_le_bytes(b.try_into().unwrap()))
    }

    fn i64(&mut self) -> Result<i64> {
        let b = self.take(8)?;
        Ok(i64::from_le_bytes(b.try_into().unwrap()))
    }

    fn bytes(&mut self) -> Result<Vec<u8>> {
        let n = self.u32()? as usize;
        Ok(self.take(n)?.to_vec())
    }
}

fn put_u64(buf: &mut BytesMut, v: u64) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn put_i64(buf: &mut BytesMut, v: i64) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn put_bytes(buf: &mut BytesMut, bytes: &[u8]) -> Result<()> {
    let n = u32::try_from(bytes.len())
        .map_err(|_| Error::InvalidArgument("field exceeds u32 length".into()))?;
    buf.extend_from_slice(&n.to_le_bytes());
    buf.extend_from_slice(bytes);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn add(recovery: bool) -> Rec {
        Rec::Add {
            ledger_id: 7,
            entry_id: 3,
            lac: 1,
            payload: Bytes::from_static(b"xyz"),
            recovery,
            master_key: b"k".to_vec(),
        }
    }

    #[test]
    fn roundtrip_and_torn_tail() {
        let records = [
            Rec::Create {
                ledger_id: 7,
                master_key: b"k".to_vec(),
            },
            add(false),
            Rec::Fence {
                ledger_id: 7,
                master_key: b"k".to_vec(),
            },
            add(true),
            Rec::ExplicitLac {
                ledger_id: 7,
                lac: 3,
                master_key: b"k".to_vec(),
            },
            Rec::Delete { ledger_id: 7 },
        ];
        let mut buf = Vec::new();
        for rec in &records {
            buf.extend(encode(rec).unwrap());
        }
        let good = buf.len();
        buf.extend_from_slice(&[1, 2, 3]);
        let scanned = scan(&buf).unwrap();
        assert!(scanned.torn_tail);
        assert_eq!(scanned.good_len, good as u64);
        assert_eq!(scanned.records.len(), records.len());
        for ((_, got), want) in scanned.records.iter().zip(records.iter()) {
            assert_eq!(got, want);
        }
    }

    #[test]
    fn scan_treats_align_pad_as_torn_tail() {
        let rec = Rec::Create {
            ledger_id: 7,
            master_key: b"k".to_vec(),
        };
        let mut buf = encode(&rec).unwrap();
        let good = buf.len();
        buf.extend_from_slice(&[0xFF; 32]);
        let scanned = scan(&buf).unwrap();
        assert!(scanned.torn_tail);
        assert_eq!(scanned.good_len, good as u64);
        assert_eq!(scanned.records.len(), 1);
    }

    #[test]
    fn add_payload_stays_shared_bytes() {
        let payload = Bytes::from(vec![7u8; 64]);
        let ptr = payload.as_ptr();
        let rec = Rec::Add {
            ledger_id: 1,
            entry_id: 0,
            lac: -1,
            payload: payload.clone(),
            recovery: false,
            master_key: b"k".to_vec(),
        };
        let enc = encode_record(&rec).unwrap();
        let suffix = enc.payload.as_ref().expect("add payload suffix");
        assert_eq!(suffix.as_ptr(), ptr);
        assert_eq!(suffix.len(), 64);
        assert_eq!(enc.len(), enc.prefix.len() + 64);
    }
}

/// Default max size of one journal segment before rotate (64 MiB). `0` disables rotate/GC.
const DEFAULT_JOURNAL_MAX_SEGMENT: u64 = 64 * 1024 * 1024;

/// Journal group-commit batching for the dedicated flusher thread.
///
/// When work is pending, the flusher waits up to `max_delay` or until `max_records` waiters,
/// then one `sync_all`. `0` delay means force as soon as the flusher runs. Ack still returns
/// only after a covering `sync_all`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JournalBatch {
    /// Max time to coalesce after the first pending waiter (`0` = no time wait).
    pub max_delay: Duration,
    /// Force when at least this many waiters are pending (must be >= 1).
    pub max_records: usize,
    /// Roll to a new `journal-{start}.log` when the active segment reaches this size.
    ///
    /// `0` disables rotation and segment GC (single segment grows without bound).
    /// After checkpoint, sealed segments whose end offset is `<= checkpoint` are deleted.
    pub max_segment_bytes: u64,
}

impl Default for JournalBatch {
    fn default() -> Self {
        Self {
            // Enough to absorb concurrent RPC bursts without stacking solo-write latency too hard.
            max_delay: DEFAULT_BATCH_DELAY,
            max_records: DEFAULT_BATCH_MAX_RECORDS,
            max_segment_bytes: DEFAULT_JOURNAL_MAX_SEGMENT,
        }
    }
}

impl JournalBatch {
    fn validated(self) -> Result<Self> {
        validate_batch_max("journal", self.max_records)?;
        Ok(self)
    }
}
pub(crate) struct JournalAppendReq {
    /// OLJ1 prefix (through payload length) or full frame.
    prefix: Bytes,
    /// Add payload kept by refcount; written right after [`Self::prefix`].
    payload: Option<Bytes>,
    /// Set by the flusher after write + sync (`Ok(end_off)` or error message).
    outcome: Mutex<Option<std::result::Result<u64, String>>>,
    cv: Condvar,
}

impl JournalAppendReq {
    fn byte_len(&self) -> usize {
        self.prefix.len() + self.payload.as_ref().map(|p| p.len()).unwrap_or(0)
    }

    fn append_to(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.prefix);
        if let Some(p) = &self.payload {
            out.extend_from_slice(p);
        }
    }
}

/// Ticket for a journal record already queued for group commit.
///
/// Call [`Self::wait`] (or drop, which waits) to learn the durable end offset.
/// gRPC paths wait off the write WorkPool so workers stay free during `sync_data`.
pub struct JournalTicket {
    req: Arc<JournalAppendReq>,
    journal: Arc<JournalShared>,
    waited: bool,
}

impl JournalTicket {
    /// Block until the flusher's write + `sync_data` cover this record.
    pub fn wait(mut self) -> Result<u64> {
        self.wait_inner()
    }

    fn wait_inner(&mut self) -> Result<u64> {
        if self.waited {
            return Err(Error::Io(std::io::Error::other(
                "journal ticket already waited",
            )));
        }
        let mut outcome = self.req.outcome.lock().expect("append outcome");
        while outcome.is_none() {
            outcome = self.req.cv.wait(outcome).expect("append cv");
        }
        // Take the outcome so a later Drop (after `waited`) never re-blocks.
        let res = outcome.take().expect("append outcome set");
        drop(outcome);
        {
            let mut st = self.journal.force.lock().expect("journal force");
            st.waiters = st.waiters.saturating_sub(1);
        }
        self.waited = true;
        res.map_err(|msg| Error::Io(std::io::Error::other(msg)))
    }
}

impl Drop for JournalTicket {
    fn drop(&mut self) {
        if !self.waited {
            let _ = self.wait_inner();
        }
    }
}

/// Journal enqueued; call [`JournalTicket::wait`] then [`super::LocalBookie::finish_mutation`].
pub struct PendingMutation {
    pub(crate) rec: Rec,
    pub(crate) rec_len: u64,
}

impl PendingMutation {
    /// Whether gRPC may Finish after journal durability without waiting for apply.
    ///
    /// Steps:
    /// 1. Inspect the queued [`Rec`] kind.
    /// 2. Return `true` only for [`Rec::Add`] (normal / recovery): journal is the
    ///    ack durability boundary; `finish_mutation` may run after Finish so the
    ///    wait pool is not serialized on the Qa path.
    /// 3. Return `false` for create / fence / explicit LAC / delete so those
    ///    mutates stay visible (and fence takes effect) before the RPC returns.
    ///
    /// Invariant: callers that early-ack **must** still run `finish_mutation`
    /// (cancel-safe completer) so checkpoint / GC cannot skip a durable record.
    pub fn ack_after_journal_wait(&self) -> bool {
        matches!(self.rec, Rec::Add { .. })
    }
}

/// Shared force state for journal group commit (offsets are **global** across segments).
pub(crate) struct JournalForceState {
    /// Global byte end of all journal data.
    written_off: u64,
    /// Highest global offset known durable after `sync_data`.
    forced_off: u64,
    /// Global start offset of the active segment file.
    active_start: u64,
    /// Outstanding [`JournalTicket`]s not yet waited (batch-size accounting).
    waiters: usize,
    /// Records queued for the flusher to write then force.
    pending: VecDeque<Arc<JournalAppendReq>>,
    /// Skip the batch delay on the next flush (shutdown / [`GroupJournal::force_all`]).
    kick: bool,
    /// Flusher thread should exit once durable catch-up is done.
    shutdown: bool,
    /// Sticky flush failure shared with waiters in the batch.
    last_err: Option<String>,
}

impl HasGroupCommitFlags for JournalForceState {
    fn take_kick(&mut self) -> bool {
        std::mem::take(&mut self.kick)
    }
    fn peek_kick(&self) -> bool {
        self.kick
    }
    fn is_shutdown(&self) -> bool {
        self.shutdown
    }
}

pub(crate) fn segment_path(dir: &Path, start: u64) -> PathBuf {
    dir.join(format!("journal-{start}.log"))
}

fn parse_segment_start(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("journal-")?.strip_suffix(".log")?;
    rest.parse().ok()
}

/// List `(start_off, path)` ascending. Migrates legacy `journal.log` → `journal-0.log`.
pub(crate) fn list_journal_segments(dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let legacy = dir.join("journal.log");
    if legacy.exists() {
        let dest = segment_path(dir, 0);
        if dest.exists() {
            return Err(Error::Codec(
                "both journal.log and journal-0.log present; refuse ambiguous layout".into(),
            ));
        }
        fs::rename(&legacy, &dest)?;
    }
    let mut segs = Vec::new();
    if !dir.exists() {
        return Ok(segs);
    }
    for ent in fs::read_dir(dir)? {
        let ent = ent?;
        let name = ent.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if let Some(start) = parse_segment_start(name) {
            segs.push((start, ent.path()));
        }
    }
    segs.sort_by_key(|(s, _)| *s);
    Ok(segs)
}

/// Scan all segments into global `(offset, Rec)` plus durable tip length.
pub(crate) fn scan_journal_dir(dir: &Path) -> Result<(Vec<(u64, Rec)>, u64)> {
    let mut segs = list_journal_segments(dir)?;
    if segs.is_empty() {
        let path = segment_path(dir, 0);
        OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&path)?;
        segs.push((0, path));
    }

    let mut records = Vec::new();
    let mut expected_start = segs[0].0;
    let last_i = segs.len() - 1;
    for (i, (start, path)) in segs.iter().enumerate() {
        if *start != expected_start {
            return Err(Error::Codec(format!(
                "journal segment gap: expected start {expected_start}, found {start}"
            )));
        }
        let mut buf = fs::read(path)?;
        let scanned = scan(&buf)?;
        if scanned.torn_tail {
            let tail = &buf[scanned.good_len as usize..];
            let pad_only = crate::durable_io::is_align_pad(tail);
            if i != last_i && !pad_only {
                return Err(Error::Codec(format!(
                    "torn journal tail in sealed segment {}",
                    path.display()
                )));
            }
            buf.truncate(scanned.good_len as usize);
            let f = OpenOptions::new().write(true).open(path)?;
            f.set_len(scanned.good_len)?;
            f.sync_all()?;
        }
        for (local, rec) in scanned.records {
            records.push((start + local, rec));
        }
        expected_start = start + scanned.good_len;
    }
    Ok((records, expected_start))
}

/// Background journal segment GC cursor.
struct JournalGcState {
    /// Highest on-disk checkpoint the GC thread should reclaim up to.
    pending: u64,
    /// Last checkpoint the GC thread finished reclaiming.
    done: u64,
    shutdown: bool,
}

/// Shared journal I/O + force state for appenders and the flusher thread.
pub(crate) struct JournalShared {
    dir: PathBuf,
    file: Mutex<File>,
    force: Mutex<JournalForceState>,
    cv: Condvar,
    batch: JournalBatch,
    /// Completed journal force (`sync_data`) count.
    force_total: AtomicU64,
    /// Sum of waiter counts observed at each force (for average batch size).
    force_waiters_sum: AtomicU64,
    gc: Mutex<JournalGcState>,
    gc_cv: Condvar,
}

/// Append-only segmented journal with dedicated flusher + GC threads.
pub(crate) struct GroupJournal {
    inner: Arc<JournalShared>,
    /// Joined in [`Drop`] after signaling shutdown.
    flusher: Option<JoinHandle<()>>,
    gc_thread: Option<JoinHandle<()>>,
}

impl GroupJournal {
    pub(crate) fn open(
        dir: &Path,
        active_start: u64,
        tip: u64,
        batch: JournalBatch,
    ) -> Result<Self> {
        let batch = batch.validated()?;
        let path = segment_path(dir, active_start);
        let file = crate::durable_io::open_rw_data(&path, true)?;

        let inner = Arc::new(JournalShared {
            dir: dir.to_path_buf(),
            file: Mutex::new(file),
            force: Mutex::new(JournalForceState {
                written_off: tip,
                forced_off: tip,
                active_start,
                waiters: 0,
                pending: VecDeque::new(),
                kick: false,
                shutdown: false,
                last_err: None,
            }),
            cv: Condvar::new(),
            batch,
            force_total: AtomicU64::new(0),
            force_waiters_sum: AtomicU64::new(0),
            gc: Mutex::new(JournalGcState {
                pending: tip,
                done: tip,
                shutdown: false,
            }),
            gc_cv: Condvar::new(),
        });

        let worker = Arc::clone(&inner);
        let flusher = thread::Builder::new()
            .name("ol-journal-flush".into())
            .spawn(move || worker.flush_loop())
            .map_err(Error::Io)?;

        let gc_worker = Arc::clone(&inner);
        let gc_thread = thread::Builder::new()
            .name("ol-journal-gc".into())
            .spawn(move || gc_worker.gc_loop())
            .map_err(Error::Io)?;

        Ok(Self {
            inner,
            flusher: Some(flusher),
            gc_thread: Some(gc_thread),
        })
    }

    /// Enqueue an encoded frame; return a ticket (does not wait for `sync_data`).
    pub(crate) fn append_submit(&self, encoded: EncodedRecord) -> JournalTicket {
        let req = Arc::new(JournalAppendReq {
            prefix: encoded.prefix,
            payload: encoded.payload,
            outcome: Mutex::new(None),
            cv: Condvar::new(),
        });
        {
            let mut st = self.inner.force.lock().expect("journal force");
            st.pending.push_back(Arc::clone(&req));
            st.waiters += 1;
            st.last_err = None;
            self.inner.cv.notify_all();
        }
        JournalTicket {
            req,
            journal: Arc::clone(&self.inner),
            waited: false,
        }
    }

    /// Kick the flusher and wait until durable catch-up (graceful shutdown).
    pub(crate) fn force_all(&self) -> Result<()> {
        let mut st = self.inner.force.lock().expect("journal force");
        if st.forced_off >= st.written_off && st.pending.is_empty() {
            return Ok(());
        }
        st.kick = true;
        self.inner.cv.notify_all();
        loop {
            if let Some(msg) = st.last_err.clone() {
                return Err(Error::Io(std::io::Error::other(msg)));
            }
            if st.forced_off >= st.written_off && st.pending.is_empty() {
                return Ok(());
            }
            st = self.inner.cv.wait(st).expect("journal cv");
        }
    }

    pub(crate) fn force_total(&self) -> u64 {
        self.inner.force_total.load(Ordering::Relaxed)
    }

    pub(crate) fn force_waiters_sum(&self) -> u64 {
        self.inner.force_waiters_sum.load(Ordering::Relaxed)
    }

    pub(crate) fn written_off(&self) -> u64 {
        self.inner.force.lock().expect("journal force").written_off
    }

    pub(crate) fn active_start(&self) -> u64 {
        self.inner.force.lock().expect("journal force").active_start
    }

    /// Handle for scheduling GC from the entries flusher without owning [`GroupJournal`].
    pub(crate) fn gc_handle(&self) -> JournalGcHandle {
        JournalGcHandle {
            inner: Arc::clone(&self.inner),
        }
    }

    /// Ask the GC thread to reclaim sealed segments covered by `checkpoint` (non-blocking).
    pub(crate) fn schedule_gc(&self, checkpoint: u64) {
        self.gc_handle().schedule_gc(checkpoint);
    }

    /// Run GC up to `checkpoint` and wait until the GC thread catches up (flush / tests).
    pub(crate) fn gc_sync(&self, checkpoint: u64) -> Result<()> {
        if self.inner.batch.max_segment_bytes == 0 {
            return Ok(());
        }
        self.schedule_gc(checkpoint);
        let mut g = self.inner.gc.lock().expect("journal gc");
        while g.done < checkpoint && !g.shutdown {
            g = self.inner.gc_cv.wait(g).expect("journal gc cv");
        }
        Ok(())
    }
}

impl Drop for GroupJournal {
    fn drop(&mut self) {
        {
            let mut st = self.inner.force.lock().expect("journal force");
            st.shutdown = true;
            st.kick = true;
            self.inner.cv.notify_all();
        }
        if let Some(handle) = self.flusher.take() {
            let _ = handle.join();
        }
        {
            let mut g = self.inner.gc.lock().expect("journal gc");
            g.shutdown = true;
            self.inner.gc_cv.notify_all();
        }
        if let Some(handle) = self.gc_thread.take() {
            let _ = handle.join();
        }
    }
}

impl JournalShared {
    /// Roll to a new segment starting at the current global tip. Lock order: file then force.
    fn rotate_locked(file: &mut File, force: &mut JournalForceState, dir: &Path) -> Result<()> {
        file.sync_all()?;
        let new_start = force.written_off;
        if new_start < force.active_start {
            return Err(Error::Codec(
                "journal rotate: tip before active_start".into(),
            ));
        }
        // Already at a fresh empty segment.
        if new_start == force.active_start {
            let local = file.seek(SeekFrom::End(0))?;
            if local == 0 {
                return Ok(());
            }
        }
        let path = segment_path(dir, new_start);
        let new_file = crate::durable_io::create_rw_data(&path, true)?;
        *file = new_file;
        force.active_start = new_start;
        let _ = File::open(dir).and_then(|d| d.sync_all());
        Ok(())
    }

    /// Dedicated flusher: drain pending appends in a batch, then one `sync_data`.
    fn flush_loop(&self) {
        loop {
            let (batch, batch_len) = {
                let mut st = self.force.lock().expect("journal force");
                loop {
                    if st.shutdown && st.pending.is_empty() && st.written_off <= st.forced_off {
                        return;
                    }
                    if !st.pending.is_empty() {
                        break;
                    }
                    st = self.cv.wait(st).expect("journal cv");
                }

                // Cap on `pending.len()` (not outstanding tickets): waiters stay elevated
                // until ticket.wait, which would otherwise force thin batches mid-sync.
                st = coalesce_group_commit(
                    &self.cv,
                    st,
                    self.batch.max_delay,
                    self.batch.max_records,
                    |s| s.pending.len(),
                    |s| !s.pending.is_empty(),
                    |s| s.pending.len(),
                );

                let batch: Vec<Arc<JournalAppendReq>> = st.pending.drain(..).collect();
                // Metric is batch depth (records in this force), not outstanding tickets.
                let batch_len = batch.len() as u64;
                (batch, batch_len)
            };

            // Lock order: file then force (same as rotate). Coalesced write +
            // durable sync (Linux: io_uring linked WRITE+FSYNC DATASYNC).
            let force_res = self.write_and_force_batch(&batch);

            let mut st = self.force.lock().expect("journal force");
            match force_res {
                Ok(ends) => {
                    st.forced_off = st.written_off.max(st.forced_off);
                    self.force_total.fetch_add(1, Ordering::Relaxed);
                    self.force_waiters_sum
                        .fetch_add(batch_len, Ordering::Relaxed);
                    finish_append_batch(batch, Ok(ends));
                }
                Err(e) => {
                    st.last_err = Some(e.clone());
                    finish_append_batch(batch, Err(e));
                }
            }
            self.cv.notify_all();
        }
    }

    /// Coalesce queued records into segment-local buffers; one durable write per
    /// active segment (rotate syncs the sealed file). Returns each record's global end.
    ///
    /// Holds [`JournalForceState`] only while assigning offsets / rotating metadata —
    /// not across `write`+`fdatasync` — so `append_submit` cannot stall behind a hung
    /// durable I/O (virtiofs io_uring) and fill the write WorkPool until OOM.
    fn write_and_force_batch(
        &self,
        batch: &[Arc<JournalAppendReq>],
    ) -> std::result::Result<Vec<u64>, String> {
        let mut f = self.file.lock().expect("journal file");
        let mut ends = Vec::with_capacity(batch.len());
        let mut chunk = Vec::new();
        {
            let mut st = self.force.lock().expect("journal force");
            for req in batch {
                if self.batch.max_segment_bytes > 0 {
                    let local = f.seek(SeekFrom::End(0)).map_err(|e| e.to_string())?;
                    let pending = local + chunk.len() as u64;
                    if pending >= self.batch.max_segment_bytes {
                        // Write without an extra sync: rotate_locked sync_all's the sealed FD.
                        if !chunk.is_empty() {
                            crate::durable_io::append_bytes(&mut f, &chunk)
                                .map_err(|e| e.to_string())?;
                            chunk.clear();
                        }
                        Self::rotate_locked(&mut f, &mut st, &self.dir)
                            .map_err(|e| e.to_string())?;
                    }
                }
                let local_end = f.seek(SeekFrom::End(0)).map_err(|e| e.to_string())?
                    + chunk.len() as u64
                    + req.byte_len() as u64;
                req.append_to(&mut chunk);
                let end = st.active_start + local_end;
                st.written_off = end;
                ends.push(end);
            }
        }
        if !chunk.is_empty() {
            crate::durable_io::write_all_and_sync_data(&mut f, &chunk)
                .map_err(|e| e.to_string())?;
        }
        Ok(ends)
    }

    /// Background sealed-segment reclaim (off the mutate hot path).
    fn gc_loop(&self) {
        loop {
            let checkpoint = {
                let mut g = self.gc.lock().expect("journal gc");
                loop {
                    if g.shutdown && g.pending <= g.done {
                        return;
                    }
                    if g.pending > g.done {
                        break;
                    }
                    g = self.gc_cv.wait(g).expect("journal gc cv");
                }
                g.pending
            };
            let active = self.force.lock().expect("journal force").active_start;
            let _ = Self::gc_sealed_segments(&self.dir, active, checkpoint);
            let mut g = self.gc.lock().expect("journal gc");
            g.done = g.done.max(checkpoint);
            self.gc_cv.notify_all();
        }
    }

    /// Delete sealed segments fully covered by `checkpoint`. Keeps the active segment.
    fn gc_sealed_segments(dir: &Path, active: u64, checkpoint: u64) -> Result<usize> {
        let mut removed = 0usize;
        for (start, path) in list_journal_segments(dir)? {
            if start == active {
                continue;
            }
            let len = fs::metadata(&path)?.len();
            let end = start + len;
            if end <= checkpoint {
                fs::remove_file(&path)?;
                removed += 1;
            }
        }
        if removed > 0 {
            let _ = File::open(dir).and_then(|d| d.sync_all());
        }
        Ok(removed)
    }
}

/// Wake append waiters with per-record end offsets, or the same error for the whole batch.
fn finish_append_batch(
    batch: Vec<Arc<JournalAppendReq>>,
    result: std::result::Result<Vec<u64>, String>,
) {
    match result {
        Ok(ends) => {
            for (req, end) in batch.into_iter().zip(ends) {
                *req.outcome.lock().expect("append outcome") = Some(Ok(end));
                req.cv.notify_one();
            }
        }
        Err(e) => {
            for req in batch {
                *req.outcome.lock().expect("append outcome") = Some(Err(e.clone()));
                req.cv.notify_one();
            }
        }
    }
}

pub(crate) struct JournalGcHandle {
    inner: Arc<JournalShared>,
}

impl JournalGcHandle {
    pub(crate) fn schedule_gc(&self, checkpoint: u64) {
        if self.inner.batch.max_segment_bytes == 0 {
            return;
        }
        let mut g = self.inner.gc.lock().expect("journal gc");
        if checkpoint > g.pending {
            g.pending = checkpoint;
            self.inner.gc_cv.notify_all();
        }
    }
}
