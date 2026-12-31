//! The tests of `standby_go_live_e2e.rs`, one file per concern, on a shared
//! [`harness`].
//!
//! A new test goes into the file of its concern, with the helpers only that
//! file needs; a helper that several files need goes into the harness.

pub(crate) mod harness;

mod continuation;
pub(crate) mod crash;
mod cross_release;
mod documents;
mod drain;
mod history;
mod move_node;
mod rollback;
mod source;
mod store_layout;
mod under_load;
