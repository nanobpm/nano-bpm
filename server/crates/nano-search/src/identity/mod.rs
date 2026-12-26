//! The Camunda identity REST surface (#2702): users, groups, roles, tenants,
//! mapping rules, authorizations, memberships and `GET /authentication/me`.
//!
//! One implementation shared by the gateway server and the in-browser
//! `engine-wasm` `handle()` driver, so the two transports cannot drift:
//!
//! * [`commands`] turns a decoded request into the engine
//!   [`IdentityCommand`](nanobpmn_engine_core::identity::IdentityCommand) the
//!   transport applies (writes always go through engine commands, ADR 0071);
//! * [`results`] shapes the spec's response from the
//!   [`IdentityRecord`](nanobpmn_engine_core::identity::IdentityRecord) the
//!   command committed, or from the folded state for a get;
//! * [`search`] filters, sorts and pages the folded
//!   [`IdentityState`](nanobpmn_engine_core::identity::IdentityState) with the
//!   same query helpers every other search uses;
//! * [`me`] answers `GET /authentication/me` and
//!   `POST /authentication/me/authorizations/search` for a caller.

pub mod commands;
pub mod me;
pub mod results;
pub mod search;

use nanobpmn_engine_core::ProblemKind;

/// A rejected identity request, before transport shaping: the problem class
/// (status and title come from the shared engine mapping) and its detail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentityProblem {
    pub kind: ProblemKind,
    pub detail: String,
}

impl IdentityProblem {
    pub fn invalid(detail: impl Into<String>) -> Self {
        IdentityProblem {
            kind: ProblemKind::InvalidArgument,
            detail: detail.into(),
        }
    }

    pub fn not_found(detail: impl Into<String>) -> Self {
        IdentityProblem {
            kind: ProblemKind::NotFound,
            detail: detail.into(),
        }
    }
}

impl From<crate::query::InvalidCursor> for IdentityProblem {
    fn from(e: crate::query::InvalidCursor) -> Self {
        IdentityProblem::invalid(e.detail())
    }
}

impl std::fmt::Display for IdentityProblem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.detail)
    }
}
