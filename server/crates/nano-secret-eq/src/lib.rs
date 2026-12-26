//! The single canonical shared-secret comparison (issue #2302).
//!
//! Every shared-secret check (the cluster secret, the remote bearer token,
//! console trigger tokens, document-link signatures) goes through
//! [`secret_eq`], so a timing fix lands once instead of drifting across
//! copies. The guard `nano-server-net/tests/single_secret_compare.rs` fails
//! if a local copy reappears.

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
