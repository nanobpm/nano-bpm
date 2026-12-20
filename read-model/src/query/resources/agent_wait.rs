//! `agent_wait` family declarations (ADR 0073, seam (b)).
//!
//! The family's migration task owns this file: it declares the family's
//! searchable resources (fields, operators, sortability) and, next to them,
//! the indexes that serve them.
//!
//! Wait states (#3756) combine four source tables, so they are not one
//! declared resource; their keyset reader is `ReadStore::open_waits_page`
//! (`store/open_waits.rs`). The indexes below serve it: each source's OPEN
//! rows ordered by the page order `(element_instance_key, source key)`, so a
//! page walks O(page) index entries. The partial-index predicates are spelled
//! exactly as the reader's open-row predicates (pinned by a test).

use crate::query::{IndexDecl, ResourceDecl};

/// The family's searchable resources.
pub const RESOURCES: &[ResourceDecl] = &[];

/// Indexes the family's fields need; applied idempotently at store open.
pub const INDEXES: &[IndexDecl] = &[
    IndexDecl {
        name: "qx_jobs_open_wait_order",
        table: "jobs",
        columns: &["element_instance_key", "key"],
        where_clause: Some("state IN (0, 1)"),
    },
    IndexDecl {
        name: "qx_user_tasks_open_wait_order",
        table: "user_tasks",
        columns: &["element_instance_key", "key"],
        where_clause: Some("state = 0"),
    },
    IndexDecl {
        name: "qx_message_subscriptions_wait_order",
        table: "message_subscriptions",
        columns: &["element_instance_key", "subscription_key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_event_waits_wait_order",
        table: "event_waits",
        columns: &["element_instance_key", "wait_key"],
        where_clause: None,
    },
];
