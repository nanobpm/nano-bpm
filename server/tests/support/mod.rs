//! Shared test support for the security provider epic (#2533).
//!
//! Include it from a `tests/security_<name>.rs` harness with `mod support;`.
//! `security_parity` is owned by the scaffold; `mock_idp` is the in-process
//! OIDC identity provider (filled by the OIDC slice).

pub mod mock_idp;
pub mod security_parity;
