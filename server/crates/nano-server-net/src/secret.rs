//! The single canonical shared-secret comparison (issue #2302).
//!
//! Every shared-secret check in the gateway (the cluster secret on `/cluster`,
//! the remote bearer token, console trigger tokens) goes through
//! [`secret_eq`], so a timing fix lands once instead of drifting across copies.

/// Compares a `presented` credential against the `expected` secret.
///
/// Both sides are reduced to fixed-size SHA-256 digests, which are compared
/// with `subtle`'s constant-time equality. The comparison itself is therefore
/// independent of where the inputs differ and of either length; only the
/// hashing cost scales (in 64-byte blocks) with the input sizes.
pub fn secret_eq(presented: &[u8], expected: &[u8]) -> bool {
    use sha2::{Digest, Sha256};
    use subtle::ConstantTimeEq;
    let p = Sha256::digest(presented);
    let e = Sha256::digest(expected);
    bool::from(p.as_slice().ct_eq(e.as_slice()))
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
