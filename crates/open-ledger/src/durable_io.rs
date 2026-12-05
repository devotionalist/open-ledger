//! Durable write helpers for journal / entries flushers.
//!
//! Default path: one `write(2)` for the coalesced buffer, then `fdatasync`.
//! On Linux, prefer **io_uring** linked `WRITE` + `FSYNC(DATASYNC)` in a single
//! submit/wait so the kernel orders durability without a userspace round-trip.
//!
//! Set `OPENLEDGER_IO_URING=0` to force the write+fdatasync path (needed on some
//! virtiofs / Colima setups where linked uring ops can stall the journal flusher).
//!
//! **O_DIRECT** is not enabled here: OLJ1 / OLE2 records are variable-length and
//! would need sector-aligned bounce buffers + padding (and replay rules for
//! pad). Tracked as a follow-up once the aligned writer lands.

use std::fs::File;
use std::io::{self, Write};

#[cfg(target_os = "linux")]
use std::io::{Seek, SeekFrom};

#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;

#[cfg(target_os = "linux")]
use std::sync::Mutex;

#[cfg(target_os = "linux")]
use io_uring::{opcode, squeue, types, IoUring};

/// Process-wide ring for journal/entries flush threads (lazy; falls back if unavailable).
#[cfg(target_os = "linux")]
static URING: Mutex<Option<IoUring>> = Mutex::new(None);

/// Whether Linux io_uring helpers may run (`OPENLEDGER_IO_URING=0/false/off` disables).
#[cfg(target_os = "linux")]
fn io_uring_enabled() -> bool {
    match std::env::var("OPENLEDGER_IO_URING") {
        Ok(v) => {
            let v = v.trim();
            !(v == "0" || v.eq_ignore_ascii_case("false") || v.eq_ignore_ascii_case("off"))
        }
        Err(_) => true,
    }
}

/// Write `buf` and make it durable with `fdatasync` semantics.
pub(crate) fn write_all_and_sync_data(file: &mut File, buf: &[u8]) -> io::Result<()> {
    if buf.is_empty() {
        return file.sync_data();
    }
    #[cfg(target_os = "linux")]
    {
        if io_uring_enabled() {
            // `Ok(false)` = ring unavailable; `Err` after a submitted write must not retry write_all.
            match try_uring_write_fdatasync(file, buf) {
                Ok(true) => return Ok(()),
                Ok(false) => {}
                Err(e) => return Err(e),
            }
        }
    }
    file.write_all(buf)?;
    file.sync_data()
}

/// `fdatasync` many open files (entries/index force). Parent-dir `fsync` stays separate.
pub(crate) fn sync_data_many(files: &mut [&mut File]) -> io::Result<()> {
    if files.is_empty() {
        return Ok(());
    }
    #[cfg(target_os = "linux")]
    {
        if io_uring_enabled() {
            match try_uring_fdatasync_many(files) {
                Ok(true) => return Ok(()),
                Ok(false) => {}
                Err(e) => return Err(e),
            }
        }
    }
    for f in files.iter_mut() {
        f.sync_data()?;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn with_ring<R>(f: impl FnOnce(&mut IoUring) -> io::Result<R>) -> io::Result<Option<R>> {
    let mut guard = URING.lock().unwrap_or_else(|e| e.into_inner());
    if guard.is_none() {
        match IoUring::new(64) {
            Ok(ring) => *guard = Some(ring),
            Err(_) => return Ok(None),
        }
    }
    let ring = guard.as_mut().expect("uring initialized");
    match f(ring) {
        Ok(v) => Ok(Some(v)),
        Err(e) => {
            // Drop a broken ring so the next call can rebuild or fall back.
            *guard = None;
            Err(e)
        }
    }
}

#[cfg(target_os = "linux")]
fn try_uring_write_fdatasync(file: &mut File, buf: &[u8]) -> io::Result<bool> {
    if buf.len() > u32::MAX as usize {
        return Ok(false);
    }
    let fd = types::Fd(file.as_raw_fd());
    let off = file.seek(SeekFrom::End(0))?;
    let used = with_ring(|ring| {
        let write = opcode::Write::new(fd, buf.as_ptr(), buf.len() as u32)
            .offset(off)
            .build()
            .flags(squeue::Flags::IO_LINK)
            .user_data(1);
        let sync = opcode::Fsync::new(fd)
            .flags(types::FsyncFlags::DATASYNC)
            .build()
            .user_data(2);
        unsafe {
            // Submission must keep `buf` alive until both CQEs complete.
            ring.submission()
                .push(&write)
                .map_err(|_| io::Error::other("io_uring submission queue full"))?;
            ring.submission()
                .push(&sync)
                .map_err(|_| io::Error::other("io_uring submission queue full"))?;
        }
        ring.submit_and_wait(2)?;
        let mut write_res = None;
        let mut sync_res = None;
        for cqe in ring.completion() {
            match cqe.user_data() {
                1 => write_res = Some(cqe.result()),
                2 => sync_res = Some(cqe.result()),
                _ => {}
            }
        }
        let w = write_res.ok_or_else(|| io::Error::other("io_uring missing write CQE"))?;
        if w < 0 {
            return Err(io::Error::from_raw_os_error(-w));
        }
        if w as usize != buf.len() {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                format!("io_uring short write: {w} of {}", buf.len()),
            ));
        }
        let s = sync_res.ok_or_else(|| io::Error::other("io_uring missing fsync CQE"))?;
        if s < 0 {
            return Err(io::Error::from_raw_os_error(-s));
        }
        Ok(())
    })?;
    if used.is_some() {
        // pwrite does not move the file offset; keep std::fs::File in sync for rotate.
        file.seek(SeekFrom::Start(off + buf.len() as u64))?;
        return Ok(true);
    }
    Ok(false)
}

#[cfg(target_os = "linux")]
fn try_uring_fdatasync_many(files: &mut [&mut File]) -> io::Result<bool> {
    if files.len() > 32 {
        // Keep SQ small; caller can fall back for huge batches.
        return Ok(false);
    }
    let fds: Vec<_> = files.iter().map(|f| types::Fd(f.as_raw_fd())).collect();
    let n = fds.len();
    let used = with_ring(|ring| {
        unsafe {
            for (i, fd) in fds.iter().enumerate() {
                let sync = opcode::Fsync::new(*fd)
                    .flags(types::FsyncFlags::DATASYNC)
                    .build()
                    .user_data(i as u64);
                ring.submission()
                    .push(&sync)
                    .map_err(|_| io::Error::other("io_uring submission queue full"))?;
            }
        }
        ring.submit_and_wait(n)?;
        let mut seen = 0usize;
        for cqe in ring.completion() {
            let res = cqe.result();
            if res < 0 {
                return Err(io::Error::from_raw_os_error(-res));
            }
            seen += 1;
        }
        if seen < n {
            return Err(io::Error::other("io_uring incomplete fsync batch"));
        }
        Ok(())
    })?;
    Ok(used.is_some())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use tempfile::NamedTempFile;

    #[test]
    fn write_all_and_sync_roundtrip() {
        let mut tmp = NamedTempFile::new().unwrap();
        write_all_and_sync_data(tmp.as_file_mut(), b"hello-durable").unwrap();
        let mut got = Vec::new();
        tmp.reopen().unwrap().read_to_end(&mut got).unwrap();
        assert_eq!(got, b"hello-durable");
    }
}
