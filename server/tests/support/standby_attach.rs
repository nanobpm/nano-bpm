//! The crash points of `standby attach`, shared by the same-build sweep
//! (`standby_attach_e2e.rs`, #4424) and the sweep across a real version
//! upgrade (`upgrade_e2e.rs`, #4670), so both kill the attach at the same
//! points.
//!
//! Include with `#[path = "support/standby_attach.rs"] mod standby_attach;`.

/// The crash points of `standby attach` once the pull has every byte, in
/// the order it passes them: the end of the pull, the adoption of the copy
/// (with its history archive), the recovery (snapshot format migration
/// included), opening the read model (its migrations), each backfill, and
/// removing the recovery record.
pub const RECOVERY_POINTS: [&str; 13] = [
    "recovery record",
    "pull state removed",
    "pull marker removed",
    "adoption marker staged",
    "adoption marker",
    "manifest retired",
    "archive provenance translated",
    "adoption marker removed",
    "copy recovered",
    "read model opened",
    "definition versions backfilled",
    "event waits backfilled",
    "recovery record removed",
];

/// The last durable step of an attach: once it is passed nothing resumes.
pub const LAST_POINT: &str = "recovery record removed";

/// What a resumed attach prints when no byte moved again.
pub const ZERO_TRANSFER: &str = "pulled (0 bytes this run";
