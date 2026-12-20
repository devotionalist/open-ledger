//! On-disk ledger storage layout selected at bookie open.
//!
//! The choice is written to `{data_dir}/storage_mode` and must match on later
//! opens. Existing directories without the cookie are treated as [`Self::Files`].

use std::fs;
use std::path::Path;
use std::str::FromStr;

use crate::error::{Error, Result};

/// Bookie-local ledger storage layout.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LedgerStorageMode {
    /// Per-ledger `entries.bin` + `index.bin`; index loaded into RAM.
    #[default]
    Files,
    /// Shared entry logs + RocksDB index.
    SharedLog,
}

impl LedgerStorageMode {
    /// Cookie / CLI spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Files => "files",
            Self::SharedLog => "shared-log",
        }
    }
}

impl FromStr for LedgerStorageMode {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim() {
            "files" => Ok(Self::Files),
            "shared-log" | "shared" => Ok(Self::SharedLog),
            other => Err(Error::InvalidArgument(format!(
                "unknown ledger storage mode {other:?} (files|shared-log)"
            ))),
        }
    }
}

impl std::fmt::Display for LedgerStorageMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Read the storage-mode cookie, or `None` when absent.
pub(crate) fn read_mode_cookie(root: &Path) -> Result<Option<LedgerStorageMode>> {
    let path = root.join("storage_mode");
    if !path.exists() {
        return Ok(None);
    }
    let raw = fs::read_to_string(path)?;
    Ok(Some(raw.parse()?))
}

/// Persist the storage-mode cookie.
pub(crate) fn write_mode_cookie(root: &Path, mode: LedgerStorageMode) -> Result<()> {
    fs::write(root.join("storage_mode"), mode.as_str())?;
    Ok(())
}

/// Resolve the mode for `root`: honor an existing cookie; otherwise persist `requested`.
///
/// A directory that already has ledgers and no cookie is `files`.
pub(crate) fn resolve_mode(root: &Path, requested: LedgerStorageMode) -> Result<LedgerStorageMode> {
    match read_mode_cookie(root)? {
        Some(existing) if existing != requested => Err(Error::InvalidArgument(format!(
            "storage_mode cookie is {existing}, process requested {requested}"
        ))),
        Some(existing) => Ok(existing),
        None => {
            let ledgers = root.join("ledgers");
            let has_ledgers = ledgers.exists()
                && fs::read_dir(&ledgers)?
                    .filter_map(|e| e.ok())
                    .any(|e| e.file_type().map(|t| t.is_dir()).unwrap_or(false));
            let mode = if has_ledgers {
                if requested != LedgerStorageMode::Files {
                    return Err(Error::InvalidArgument(format!(
                        "existing files-layout data dir cannot open as {requested}"
                    )));
                }
                LedgerStorageMode::Files
            } else {
                requested
            };
            write_mode_cookie(root, mode)?;
            Ok(mode)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn parse_files_and_shared_log() {
        assert_eq!(
            "files".parse::<LedgerStorageMode>().unwrap(),
            LedgerStorageMode::Files
        );
        assert_eq!(
            "shared-log".parse::<LedgerStorageMode>().unwrap(),
            LedgerStorageMode::SharedLog
        );
        assert!("rocksdb-index".parse::<LedgerStorageMode>().is_err());
    }

    #[test]
    fn existing_ledgers_without_cookie_stay_files() {
        let dir = tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("ledgers").join("1")).unwrap();
        let err = resolve_mode(dir.path(), LedgerStorageMode::SharedLog).unwrap_err();
        assert!(matches!(err, Error::InvalidArgument(_)));
        let mode = resolve_mode(dir.path(), LedgerStorageMode::Files).unwrap();
        assert_eq!(mode, LedgerStorageMode::Files);
        assert_eq!(
            read_mode_cookie(dir.path()).unwrap(),
            Some(LedgerStorageMode::Files)
        );
    }
}
