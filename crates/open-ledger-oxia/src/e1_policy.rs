//! Optional E=1 loss policy: skip under-replicated copy when a ledger has one replica.
//!
//! Default on in AutoRecovery. Only ledgers with `quorum.e == 1` are affected;
//! `E > 1` still uses the normal rereplicate path.

use open_ledger::LedgerMeta;

/// Whether AutoRecovery should skip failed-bookie rereplication for this ledger.
///
/// `enabled` is the process flag (`--e1-skip-underreplicated`). `E > 1` always
/// returns false so mixed clusters keep existing repair behaviour.
pub fn skip_e1_underreplicated(enabled: bool, meta: &LedgerMeta) -> bool {
    enabled && meta.quorum.e == 1
}

#[cfg(test)]
mod tests {
    use super::*;
    use open_ledger::Quorum;

    fn meta(e: u32, qw: u32, qa: u32) -> LedgerMeta {
        let ensemble: Vec<String> = (0..e).map(|i| format!("b{i}")).collect();
        LedgerMeta::new_open(1, Quorum { e, qw, qa }, ensemble, b"k").unwrap()
    }

    #[test]
    fn default_off_never_skips() {
        assert!(!skip_e1_underreplicated(false, &meta(1, 1, 1)));
        assert!(!skip_e1_underreplicated(false, &meta(3, 3, 2)));
    }

    #[test]
    fn enabled_skips_only_e1() {
        assert!(skip_e1_underreplicated(true, &meta(1, 1, 1)));
        assert!(!skip_e1_underreplicated(true, &meta(3, 3, 2)));
        assert!(!skip_e1_underreplicated(true, &meta(2, 2, 2)));
    }
}
