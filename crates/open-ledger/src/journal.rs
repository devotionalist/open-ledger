//! Append-only journal encoding.
//!
//! A short torn tail (crash during `write`) is truncated. A bad magic on a
//! complete header is corruption and refuses open.
//!
//! [`encode_record`] keeps Add payloads as a separate [`Bytes`] so the flusher
//! can write the frame without copying payload into the encode buffer.

use bytes::{Bytes, BytesMut};

use crate::error::{Error, Result};
use crate::state::Rec;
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
