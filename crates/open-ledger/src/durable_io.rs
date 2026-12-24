//! Durable write / positioned-read helpers for journal, entries, and ledger reads.
//!
//! Default write path: one `write(2)` for the coalesced buffer, then `fdatasync`.
//! On Linux, prefer **io_uring** linked `WRITE` + `FSYNC(DATASYNC)` in a single
//! submit/wait so the kernel orders durability without a userspace round-trip.
//! Each flusher / read worker keeps a thread-local ring so journal force and
//! entries force do not contend on one process-wide lock.
//!
//! Set `OPENLEDGER_IO_URING=0` to force the write+fdatasync / `pread` path (needed
//! on some virtiofs / Colima setups where linked uring ops can stall the journal
//! flusher).
//!
//! **O_DIRECT** is off by default. Enable with `OPENLEDGER_O_DIRECT=1` or
//! `openledgerd --o-direct`. Variable-length OLJ1 / OLE2 / OLSL records are then
//! written through a 4 KiB-aligned bounce buffer (read-modify-write of the first
//! and last sector). After each write the file is truncated to the logical length
//! so packed offsets stay valid. Replay treats a trailing `0xFF` pad as a crash
//! leftover and truncates it. Linux opens data FDs with `O_DIRECT`; macOS uses
//! `F_NOCACHE`. Durability still requires `fdatasync`.

use std::alloc::{alloc_zeroed, dealloc, Layout};
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;

#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(target_os = "linux")]
use std::os::unix::fs::OpenOptionsExt;
#[cfg(unix)]
use std::os::unix::io::AsRawFd;

#[cfg(target_os = "linux")]
use std::cell::RefCell;
#[cfg(target_os = "linux")]
use std::io::{Seek, SeekFrom};

#[cfg(target_os = "linux")]
use io_uring::{opcode, squeue, types, IoUring};

/// Sector alignment used for `O_DIRECT` bounce buffers (covers 512-byte disks).
const DIRECT_ALIGN: usize = 4096;

static O_DIRECT_OVERRIDE: AtomicBool = AtomicBool::new(false);
static O_DIRECT_ENV: OnceLock<bool> = OnceLock::new();

/// Submission queue depth (must be a power of two).
#[cfg(target_os = "linux")]
const URING_ENTRIES: u32 = 256;

#[cfg(target_os = "linux")]
thread_local! {
    /// Per-thread ring: journal flusher, entries flusher, and read workers never share one lock.
    static URING: RefCell<Option<IoUring>> = const { RefCell::new(None) };
}

/// Force `O_DIRECT` / aligned writes on for subsequent data-file opens.
pub fn set_o_direct(enabled: bool) {
    O_DIRECT_OVERRIDE.store(enabled, Ordering::Relaxed);
}

/// Whether aligned `O_DIRECT` writes are enabled (`OPENLEDGER_O_DIRECT=1/true/on` or [`set_o_direct`]).
pub fn o_direct_enabled() -> bool {
    if O_DIRECT_OVERRIDE.load(Ordering::Relaxed) {
        return true;
    }
    *O_DIRECT_ENV.get_or_init(|| match std::env::var("OPENLEDGER_O_DIRECT") {
        Ok(v) => {
            let v = v.trim();
            v == "1" || v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("on")
        }
        Err(_) => false,
    })
}

/// Pad byte written past the logical EOF of an aligned crash write.
///
/// `0xFF` cannot be confused with an empty OLE2 record (all zeros) or `OLJ1` magic.
pub(crate) const ALIGN_PAD_BYTE: u8 = 0xFF;

/// Whether `tail` is only alignment padding left by an aligned crash write.
pub(crate) fn is_align_pad(tail: &[u8]) -> bool {
    !tail.is_empty() && tail.iter().all(|&b| b == ALIGN_PAD_BYTE)
}

/// Open a data file for read+write, applying `O_DIRECT` / `F_NOCACHE` when enabled.
pub(crate) fn open_rw_data(path: &Path, create: bool) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.create(create).truncate(false).read(true).write(true);
    apply_direct_open_flags(&mut opts);
    let file = opts.open(path)?;
    apply_nocache(&file)?;
    Ok(file)
}

/// Create or replace a data file (magic headers, new journal segments).
pub(crate) fn create_rw_data(path: &Path, exclusive: bool) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.create(true)
        .read(true)
        .write(true)
        .truncate(!exclusive);
    if exclusive {
        opts.create_new(true);
    }
    apply_direct_open_flags(&mut opts);
    let file = opts.open(path)?;
    apply_nocache(&file)?;
    Ok(file)
}

fn apply_direct_open_flags(opts: &mut OpenOptions) {
    if !o_direct_enabled() {
        return;
    }
    #[cfg(target_os = "linux")]
    {
        opts.custom_flags(libc::O_DIRECT);
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = opts;
    }
}

fn apply_nocache(file: &File) -> io::Result<()> {
    if !o_direct_enabled() {
        return Ok(());
    }
    #[cfg(target_os = "macos")]
    {
        let rc = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_NOCACHE, 1) };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = file;
    }
    Ok(())
}

fn file_is_direct(file: &File) -> bool {
    if o_direct_enabled() {
        return true;
    }
    #[cfg(target_os = "linux")]
    {
        let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFL) };
        if flags >= 0 && (flags & libc::O_DIRECT) != 0 {
            return true;
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = file;
    }
    false
}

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
    if file_is_direct(file) {
        append_bytes(file, buf)?;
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

/// Append `buf` at the current logical EOF and return the start offset.
pub(crate) fn append_bytes(file: &mut File, buf: &[u8]) -> io::Result<u64> {
    let off = file_len(file)?;
    write_all_at(file, off, buf)?;
    Ok(off)
}

/// Write `buf` at `offset`. Direct FDs use an aligned bounce and restore logical EOF.
pub(crate) fn write_all_at(file: &File, offset: u64, buf: &[u8]) -> io::Result<()> {
    if buf.is_empty() {
        return Ok(());
    }
    if file_is_direct(file) {
        return direct_write_all_at(file, offset, buf);
    }
    file.write_all_at(buf, offset)
}

/// `fdatasync` many open files (entries/index/shared-log force). Parent-dir `fsync` stays separate.
pub(crate) fn sync_data_many(files: &[&File]) -> io::Result<()> {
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
    for f in files {
        f.sync_data()?;
    }
    Ok(())
}

/// Positioned read that does not move the file cursor (`pread` / io_uring Read).
pub(crate) fn read_exact_at(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    if buf.is_empty() {
        return Ok(());
    }
    if file_is_direct(file) {
        return direct_read_exact_at(file, offset, buf);
    }
    #[cfg(target_os = "linux")]
    {
        if io_uring_enabled() {
            match try_uring_read_exact_at(file, offset, buf) {
                Ok(true) => return Ok(()),
                Ok(false) => {}
                Err(e) => return Err(e),
            }
        }
    }
    file.read_exact_at(buf, offset)
}

fn file_len(file: &File) -> io::Result<u64> {
    Ok(file.metadata()?.len())
}

fn align_down(v: u64) -> u64 {
    v & !((DIRECT_ALIGN as u64) - 1)
}

fn align_up(v: u64) -> u64 {
    let a = DIRECT_ALIGN as u64;
    v.div_ceil(a) * a
}

/// 4 KiB-aligned bounce buffer for `O_DIRECT` transfers.
struct AlignedBuf {
    ptr: NonNull<u8>,
    len: usize,
    layout: Layout,
}

impl AlignedBuf {
    fn new(len: usize) -> io::Result<Self> {
        let len = len.max(DIRECT_ALIGN);
        let layout = Layout::from_size_align(len, DIRECT_ALIGN)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        let ptr = unsafe { alloc_zeroed(layout) };
        let ptr = NonNull::new(ptr).ok_or_else(|| io::Error::other("aligned alloc failed"))?;
        // Unread bounce tails must not look like empty OLE2 records (all zeros).
        unsafe { std::ptr::write_bytes(ptr.as_ptr(), ALIGN_PAD_BYTE, layout.size()) }
        Ok(Self { ptr, len, layout })
    }

    fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }

    fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        unsafe { dealloc(self.ptr.as_ptr(), self.layout) }
    }
}

fn direct_write_all_at(file: &File, offset: u64, buf: &[u8]) -> io::Result<()> {
    let end = offset
        .checked_add(buf.len() as u64)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "write past u64"))?;
    let aligned_start = align_down(offset);
    let aligned_end = align_up(end);
    let span = (aligned_end - aligned_start) as usize;
    let mut bounce = AlignedBuf::new(span)?;
    let file_len = file_len(file)?;
    if file_len > aligned_start {
        // Linux O_DIRECT requires an aligned transfer length. A short last
        // sector is fine; unread bounce bytes stay `0xFF` from [`AlignedBuf`].
        let n = read_aligned_at(file, aligned_start, bounce.as_mut_slice())?;
        if n < span {
            bounce.as_mut_slice()[n..].fill(ALIGN_PAD_BYTE);
        }
    }
    let start = (offset - aligned_start) as usize;
    bounce.as_mut_slice()[start..start + buf.len()].copy_from_slice(buf);
    write_aligned_at(file, aligned_start, bounce.as_slice())?;
    // Keep packed logical offsets; a crash before this truncate leaves a `0xFF` pad.
    file.set_len(end)?;
    Ok(())
}

fn direct_read_exact_at(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    let end = offset
        .checked_add(buf.len() as u64)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "read past u64"))?;
    let aligned_start = align_down(offset);
    let aligned_end = align_up(end);
    let span = (aligned_end - aligned_start) as usize;
    let mut bounce = AlignedBuf::new(span)?;
    let n = read_aligned_at(file, aligned_start, bounce.as_mut_slice())?;
    let start = (offset - aligned_start) as usize;
    if n < start + buf.len() {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "aligned read past EOF",
        ));
    }
    buf.copy_from_slice(&bounce.as_slice()[start..start + buf.len()]);
    Ok(())
}

fn read_aligned_at(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
    let mut done = 0usize;
    while done < buf.len() {
        match file.read_at(&mut buf[done..], offset + done as u64) {
            Ok(0) => break,
            Ok(n) => done += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(done)
}

fn write_aligned_at(file: &File, offset: u64, buf: &[u8]) -> io::Result<()> {
    let mut done = 0usize;
    while done < buf.len() {
        match file.write_at(&buf[done..], offset + done as u64) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "aligned write returned 0",
                ))
            }
            Ok(n) => done += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn with_ring<R>(f: impl FnOnce(&mut IoUring) -> io::Result<R>) -> io::Result<Option<R>> {
    URING.with(|slot| {
        let mut guard = slot.borrow_mut();
        if guard.is_none() {
            match IoUring::new(URING_ENTRIES) {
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
    })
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
fn try_uring_fdatasync_many(files: &[&File]) -> io::Result<bool> {
    let chunk = URING_ENTRIES as usize;
    for group in files.chunks(chunk) {
        let used = uring_fdatasync_chunk(group)?;
        if !used {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(target_os = "linux")]
fn uring_fdatasync_chunk(files: &[&File]) -> io::Result<bool> {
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

#[cfg(target_os = "linux")]
fn try_uring_read_exact_at(file: &File, mut offset: u64, buf: &mut [u8]) -> io::Result<bool> {
    let fd = types::Fd(file.as_raw_fd());
    let mut done = 0usize;
    while done < buf.len() {
        let remain = buf.len() - done;
        let n = remain.min(u32::MAX as usize) as u32;
        // Keep `rest` alive until the CQE; the SQE holds a raw pointer into it.
        let rest = &mut buf[done..];
        let used = with_ring(|ring| {
            let read = opcode::Read::new(fd, rest.as_mut_ptr(), n)
                .offset(offset)
                .build()
                .user_data(1);
            unsafe {
                ring.submission()
                    .push(&read)
                    .map_err(|_| io::Error::other("io_uring submission queue full"))?;
            }
            ring.submit_and_wait(1)?;
            let mut result = None;
            for cqe in ring.completion() {
                if cqe.user_data() == 1 {
                    result = Some(cqe.result());
                }
            }
            let r = result.ok_or_else(|| io::Error::other("io_uring missing read CQE"))?;
            if r < 0 {
                return Err(io::Error::from_raw_os_error(-r));
            }
            if r == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "io_uring read past EOF",
                ));
            }
            Ok(r as usize)
        })?;
        let Some(got) = used else {
            return Ok(false);
        };
        done += got;
        offset += got as u64;
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use tempfile::NamedTempFile;

    #[test]
    fn write_all_and_sync_roundtrip() {
        let mut tmp = NamedTempFile::new().unwrap();
        write_all_and_sync_data(tmp.as_file_mut(), b"hello-durable").unwrap();
        let mut got = Vec::new();
        tmp.reopen().unwrap().read_to_end(&mut got).unwrap();
        assert_eq!(got, b"hello-durable");
    }

    #[test]
    fn read_exact_at_does_not_need_seek() {
        let mut tmp = NamedTempFile::new().unwrap();
        tmp.write_all(b"abcdef").unwrap();
        tmp.flush().unwrap();
        let mut buf = [0u8; 3];
        read_exact_at(tmp.as_file(), 2, &mut buf).unwrap();
        assert_eq!(&buf, b"cde");
    }

    #[test]
    fn sync_data_many_two_files() {
        let mut a = NamedTempFile::new().unwrap();
        let mut b = NamedTempFile::new().unwrap();
        a.write_all(b"a").unwrap();
        b.write_all(b"b").unwrap();
        sync_data_many(&[a.as_file(), b.as_file()]).unwrap();
    }

    #[test]
    fn aligned_write_read_roundtrip() {
        let tmp = NamedTempFile::new().unwrap();
        let file = tmp.as_file();
        direct_write_all_at(file, 0, b"hello-direct").unwrap();
        assert_eq!(file.metadata().unwrap().len(), 12);
        direct_write_all_at(file, 12, b"-more").unwrap();
        let mut buf = [0u8; 17];
        direct_read_exact_at(file, 0, &mut buf).unwrap();
        assert_eq!(&buf, b"hello-direct-more");
        let mut mid = [0u8; 6];
        direct_read_exact_at(file, 6, &mut mid).unwrap();
        assert_eq!(&mid, b"direct");
    }

    #[test]
    fn align_pad_detects_crash_tail() {
        assert!(is_align_pad(&[0xFF, 0xFF, 0xFF]));
        assert!(!is_align_pad(&[0xFF, 0, 0xFF]));
        assert!(!is_align_pad(&[]));
        assert!(!is_align_pad(&[0, 0, 0]));
    }

    #[test]
    fn data_fd_append_read_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("direct.bin");
        let mut file = open_rw_data(&path, true).unwrap();
        append_bytes(&mut file, b"hello-direct").unwrap();
        append_bytes(&mut file, b"-more").unwrap();
        assert_eq!(file.metadata().unwrap().len(), 17);
        let mut buf = [0u8; 17];
        read_exact_at(&file, 0, &mut buf).unwrap();
        assert_eq!(&buf, b"hello-direct-more");
        let mut mid = [0u8; 6];
        read_exact_at(&file, 6, &mut mid).unwrap();
        assert_eq!(&mid, b"direct");
        file.sync_data().unwrap();
    }
}
