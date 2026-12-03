//! The single canonical shared-secret comparison (issue #2302).
//!
//! Every shared-secret check in the gateway (the cluster secret on `/cluster`,
//! the remote bearer token, console trigger tokens) goes through
//! [`secret_eq`], so a timing fix lands once instead of drifting across copies.

/// Compares a `presented` credential against the `expected` secret in time that
/// depends only on `expected.len()`.
///
/// Neither the position of the first differing byte nor the length of the
/// expected secret is observable through the comparison: it always walks the
/// whole expected secret, even when `presented` is shorter, longer, or empty,
/// and folds a length mismatch into the result instead of returning early.
pub fn secret_eq(presented: &[u8], expected: &[u8]) -> bool {
    let mut diff = u8::from(presented.len() != expected.len());
    for (i, e) in expected.iter().enumerate() {
        let p = presented.get(i).copied().unwrap_or(0);
        diff |= p ^ e;
    }
    std::hint::black_box(diff) == 0
}

#[cfg(test)]
mod tests {
    use super::secret_eq;

    #[test]
    fn equal_secrets_match() {
        assert!(secret_eq(b"s3cret", b"s3cret"));
        assert!(secret_eq(b"", b""));
    }

    #[test]
    fn any_difference_is_refused() {
        assert!(!secret_eq(b"s3creT", b"s3cret"));
        assert!(!secret_eq(b"", b"s3cret"));
        assert!(!secret_eq(b"s3cret", b""));
    }

    #[test]
    fn prefix_and_extension_are_refused() {
        // A zero-padded prefix must not compare equal: the length mismatch is
        // folded into the result, not ignored.
        assert!(!secret_eq(b"s3c", b"s3cret"));
        assert!(!secret_eq(b"s3cret\0", b"s3cret"));
        assert!(!secret_eq(b"ab", b"ab\0"));
        assert!(!secret_eq(b"s3cretXYZ", b"s3cret"));
    }
}
