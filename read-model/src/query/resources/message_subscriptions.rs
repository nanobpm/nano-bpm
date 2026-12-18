//! `message_subscriptions` family declarations (ADR 0072, seam (b)).
//!
//! The family's migration task owns this file: it declares the family's
//! searchable resources (fields, operators, sortability) and, next to them,
//! the indexes that serve them. Stub until that migration lands.

use crate::query::{IndexDecl, ResourceDecl};

/// The family's searchable resources.
pub const RESOURCES: &[ResourceDecl] = &[];

/// Indexes the family's fields need; applied idempotently at store open.
pub const INDEXES: &[IndexDecl] = &[];
