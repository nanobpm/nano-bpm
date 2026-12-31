//! `jobs` family declarations (ADR 0073, seam (b)).
//!
//! `POST /v2/jobs/search` reads through [`JOBS`]: the gateway translates the
//! request filter into predicates on the declared fields (each one implied by
//! the filter, so SQL only ever narrows to a superset), decides whatever SQL
//! cannot express with the shared in-memory matcher as a residual over
//! [`job_on`], and fetches the wide rows of the returned page only.
//!
//! Every filterable field is served by an index below (or by the rowid /
//! an open-jobs partial index); every sortable field is a `NOT NULL` column whose
//! SQLite order is the reference `sort_items` order.

use nanobpmn_engine_core::JobState;
use rusqlite::{Connection, OptionalExtension};

use crate::JobRow;
use crate::query::{
    ColumnType, FieldDecl, IndexDecl, LiteralGuard, MixedArms, Op, ReadModelError, ResourceDecl,
};

/// Operators on an engine-key or exact-text field.
const EXACT: &[Op] = &[Op::Eq, Op::Neq, Op::In, Op::NotIn];

/// [`EXACT`] plus the range a `$like` literal prefix narrows to (#3983).
const EXACT_PREFIX: &[Op] = &[Op::Eq, Op::Neq, Op::In, Op::NotIn, Op::Gte, Op::Lt];

/// The `jobs` table as a searchable resource. Field names are the REST
/// filter / sort field names.
pub const JOBS: ResourceDecl = ResourceDecl {
    name: "jobs",
    table: "jobs",
    key_column: "key",
    identity: &[],
    fields: &[
        FieldDecl {
            name: "jobKey",
            column: "key",
            ty: ColumnType::Key,
            ops: EXACT,
            sortable: true,
        },
        FieldDecl {
            name: "processInstanceKey",
            column: "instance_key",
            ty: ColumnType::Key,
            ops: EXACT,
            sortable: true,
        },
        FieldDecl {
            name: "elementInstanceKey",
            column: "element_instance_key",
            ty: ColumnType::Key,
            ops: EXACT,
            sortable: true,
        },
        FieldDecl {
            name: "processDefinitionKey",
            column: "process_definition_key",
            ty: ColumnType::Text,
            ops: EXACT,
            sortable: false,
        },
        FieldDecl {
            name: "type",
            column: "job_type",
            ty: ColumnType::Text,
            ops: EXACT_PREFIX,
            sortable: true,
        },
        FieldDecl {
            name: "elementId",
            column: "element_id",
            ty: ColumnType::Text,
            ops: EXACT_PREFIX,
            sortable: true,
        },
        FieldDecl {
            name: "processDefinitionId",
            column: "process_definition_id",
            ty: ColumnType::Text,
            ops: EXACT,
            sortable: true,
        },
        // Stored state code (see [`state_code`]); not sortable: REST sorts
        // by the state's NAME, which orders differently from the code.
        FieldDecl {
            name: "state",
            column: "state",
            ty: ColumnType::Integer,
            ops: EXACT,
            sortable: false,
        },
        // The REST filter treats `0` as "absent": the gateway adds a
        // `> 0` term to every value operator and spells `$exists` as
        // `= 0` / `> 0` (#3983), so no null test is declared here (and
        // `IsNotNull` stays residual: the gateway's forced-residual marker).
        FieldDecl {
            name: "creationTime",
            // Clamped as `map_job` reads it, so the SQL order, the index and
            // a cursor's position (taken from the mapped row) all agree.
            column: CREATED_AT_SORT,
            ty: ColumnType::Integer,
            ops: RANGE,
            sortable: true,
        },
        // Nullable timestamp (#3983), clamped as `map_job` reads it
        // (`MAX(NULL, 0)` is NULL, so absent stays absent). Filter only:
        // a sort key must be NOT NULL.
        FieldDecl {
            name: "lastUpdateTime",
            column: "MAX(last_update_ms, 0)",
            ty: ColumnType::Integer,
            ops: NULLABLE_RANGE,
            sortable: false,
        },
        // Read NOT NULL (#4577): clamped as `map_job` reads it, an absent end
        // as [`END_TIME_ABSENT`], below every present value. So it is a sort
        // key ordering exactly as the reference (`SortVal::Null` first
        // ascending), and one index serves its filters and its sort. The
        // gateway spells "absent" as `= END_TIME_ABSENT`, "present" as
        // `>= 0`, and adds `>= 0` to every value operator.
        FieldDecl {
            name: "endTime",
            column: END_TIME,
            ty: ColumnType::Integer,
            ops: RANGE,
            sortable: true,
        },
        // `map_job` reads `deadline_ms` unclamped.
        FieldDecl {
            name: "deadline",
            column: "deadline_ms",
            ty: ColumnType::Integer,
            ops: NULLABLE_RANGE,
            sortable: false,
        },
        // Nullable texts (#3983). `Gte`/`Lt` carry a `$like` literal
        // prefix as a range (the matcher still decides the pattern).
        FieldDecl {
            name: "errorCode",
            column: "error_code",
            ty: ColumnType::Text,
            ops: NULLABLE_TEXT,
            sortable: false,
        },
        FieldDecl {
            name: "errorMessage",
            column: "error_message",
            ty: ColumnType::Text,
            ops: NULLABLE_TEXT,
            sortable: false,
        },
        // Stored 0/1. `= 1` emits [`RETRIES_LEFT_GUARD`], so it reads the
        // partial index of the (few) jobs that failed with retries left;
        // `= 0` on its own reads [`NO_RETRIES_LEFT_GUARD`]'s (#4218).
        FieldDecl {
            name: "hasFailedWithRetriesLeft",
            column: "has_failed_with_retries_left",
            ty: ColumnType::Integer,
            ops: &[Op::Eq],
            sortable: false,
        },
        // Nullable (#4663): a job that ended before the column existed has no
        // stored priority, and Camunda excludes it from a priority filter.
        FieldDecl {
            name: "priority",
            column: "priority",
            ty: ColumnType::Integer,
            ops: NULLABLE_RANGE,
            sortable: false,
        },
    ],
    prefix_guards: &[],
    seeds: &[],
    guards: &[
        OPEN_GUARD,
        CLOSED_GUARD,
        RETRIES_LEFT_GUARD,
        NO_RETRIES_LEFT_GUARD,
    ],
};

/// Operators on a NOT NULL time field.
const RANGE: &[Op] = &[Op::Eq, Op::Neq, Op::Gt, Op::Gte, Op::Lt, Op::Lte, Op::In];

/// Operators on a nullable time field.
const NULLABLE_RANGE: &[Op] = &[
    Op::Eq,
    Op::Neq,
    Op::Gt,
    Op::Gte,
    Op::Lt,
    Op::Lte,
    Op::In,
    Op::IsNull,
    Op::IsNotNull,
];

/// Operators on a nullable text field (`Gte`/`Lt`: a `$like` prefix range).
const NULLABLE_TEXT: &[Op] = &[
    Op::Eq,
    Op::Neq,
    Op::In,
    Op::NotIn,
    Op::Gte,
    Op::Lt,
    Op::IsNull,
    Op::IsNotNull,
];

/// `hasFailedWithRetriesLeft = true` also emits the literal
/// `has_failed_with_retries_left IN (1)`, so it reads
/// [`RETRIES_LEFT_WHERE`]'s partial index (#3983).
pub const RETRIES_LEFT_GUARD: LiteralGuard = LiteralGuard {
    field: "hasFailedWithRetriesLeft",
    values: &[1],
    mixed: MixedArms::Whole,
    sole: false,
};

/// The retries-left partial-index predicate: exactly
/// `RETRIES_LEFT_GUARD.sql(..)` (pinned by `partial_indexes_match_a_guard`).
pub const RETRIES_LEFT_WHERE: &str = "has_failed_with_retries_left IN (1)";

/// `hasFailedWithRetriesLeft = false` on its own, in key order, also emits
/// the literal `has_failed_with_retries_left IN (0, 0)`, so its page and its
/// count read [`NO_RETRIES_LEFT_WHERE`]'s partial index and never walk the
/// jobs that failed with retries left (#4218). Beside another filter or
/// under another sort it emits nothing: nearly every job matches it, so that
/// filter's (or sort's) own index is the better one.
pub const NO_RETRIES_LEFT_GUARD: LiteralGuard = LiteralGuard {
    field: "hasFailedWithRetriesLeft",
    // Twice on purpose: SQLite rewrites a one-element `IN (0)` to `= 0`, which
    // it then proves from the bound value of `= ?` with no literal term, so
    // the index would be eligible beside every other filter despite `sole`.
    // Only the literal term itself implies the two-element list.
    values: &[0, 0],
    mixed: MixedArms::Whole,
    sole: true,
};

/// The no-retries-left partial-index predicate: exactly
/// `NO_RETRIES_LEFT_GUARD.sql(..)` (pinned by `partial_indexes_match_a_guard`).
pub const NO_RETRIES_LEFT_WHERE: &str = "has_failed_with_retries_left IN (0, 0)";

/// Stored codes of the open job states (REST `CREATED`, which covers
/// created and activated jobs).
pub const OPEN_STATES: &[i64] = &[
    state_code(JobState::Created),
    state_code(JobState::Activated),
];

/// An open-state filter (`state` = / IN only open codes) also emits the
/// literal `state IN (0, 1)`, so it reads [`OPEN_WHERE`]'s partial indexes:
/// its cost is O(open jobs), not O(every job ever completed) (#3978).
pub const OPEN_GUARD: LiteralGuard = LiteralGuard {
    field: "state",
    values: OPEN_STATES,
    mixed: MixedArms::Together,
    sole: false,
};

/// The open-jobs partial-index predicate: exactly `OPEN_GUARD.sql("state")`
/// (pinned by a test, since a partial index is only usable when the query
/// carries the same predicate).
pub const OPEN_WHERE: &str = "state IN (0, 1)";

/// The one spelling of the `endTime` expression (see the field).
macro_rules! end_time {
    () => {
        "IFNULL(MAX(end_ms, 0), -1)"
    };
}

/// The `endTime` column: `end_ms` clamped as `map_job` reads it, an absent
/// end read as [`END_TIME_ABSENT`] (#4577).
pub const END_TIME: &str = end_time!();

/// [`END_TIME`] as a descending index term.
const END_TIME_DESC: &str = concat!(end_time!(), " DESC");

/// The value [`END_TIME`] reads for a job with no end (pinned by a test):
/// below every present (clamped, so non-negative) end.
pub const END_TIME_ABSENT: i64 = -1;

/// The `endTime` sort / cursor value of a job's (clamped) end instant.
pub fn end_time_value(end_ms: Option<u64>) -> i64 {
    end_ms.map_or(END_TIME_ABSENT, |v| i64::try_from(v).unwrap_or(i64::MAX))
}

/// The one spelling of the clamped creation-time expression.
macro_rules! created_at_sort {
    () => {
        "MAX(created_at_ms, 0)"
    };
}

/// Stored codes of the closed job states: every state not in
/// [`OPEN_STATES`] (pinned by a test, so a new state lands in one or the
/// other).
pub const CLOSED_STATES: &[i64] = &[
    state_code(JobState::Failed),
    state_code(JobState::Errored),
    state_code(JobState::Completed),
    state_code(JobState::Canceled),
];

/// A closed-state filter (`state` = / IN only closed codes) also emits the
/// literal `state IN (2, 3, 4, 5)`, so it reads [`CLOSED_WHERE`]'s
/// state-leading partial index: `state = FAILED` seeks its own rows instead
/// of walking the key order past every other job (#3880). Partial, so the
/// open-wait readers' `state IN (0, 1)` scans can never pick it.
pub const CLOSED_GUARD: LiteralGuard = LiteralGuard {
    field: "state",
    values: CLOSED_STATES,
    mixed: MixedArms::PerValue,
    sole: false,
};

/// The closed-jobs partial-index predicate: exactly
/// `CLOSED_GUARD.sql("state")` (pinned by a test).
pub const CLOSED_WHERE: &str = "state IN (2, 3, 4, 5)";

/// `created_at_ms` as `crate::store::map_job` reads it: a negative stored
/// value is clamped to 0.
const CREATED_AT_SORT: &str = created_at_sort!();

/// [`CREATED_AT_SORT`] as a descending index term (derived, so the two can
/// never drift apart).
const CREATED_AT_SORT_DESC: &str = concat!(created_at_sort!(), " DESC");

/// The family's searchable resources.
pub const RESOURCES: &[ResourceDecl] = &[JOBS];

/// Indexes the family's fields need; applied idempotently at store open.
///
/// The layer orders by unsigned key, `(key < 0), key`, so every index ends in
/// those two terms: an equality filter (or a text / time sort) then reads its
/// rows already in page order and stops after `limit + 1`, instead of sorting
/// every match in a temp B-tree. Engine-key sorts order the same way, so they
/// get a fully unsigned-ordered index each.
///
/// `state` has no full index of its own: a leading `state` index wins the
/// planner's (statistics-free) choice for the open-wait readers' `state IN
/// (0, 1)` scans and makes them sort (pinned by their plan tests). Open
/// states read the open partial indexes; closed states seek the
/// state-leading closed partial index (`qx_jobs_closed_state`), which those
/// readers cannot use. A mixed open/closed `state IN` in key order (and its
/// count) is split into an open arm and one arm per closed state, each on
/// its partial index, and merged (#4190; see [`MixedArms`]). Under any other
/// sort it stays one term and walks that sort's index.
pub const INDEXES: &[IndexDecl] = &[
    IndexDecl {
        name: "qx_jobs_key_order",
        table: "jobs",
        columns: &["(key < 0)", "key", "state"],
        where_clause: None,
    },
    // Open jobs only (#3978): an open-state search walks these, O(open jobs)
    // whatever the completed history. Partial, so the open-wait readers'
    // instance-keyed scans keep `qx_jobs_open_instance`.
    IndexDecl {
        name: "qx_jobs_open_key_order",
        table: "jobs",
        // Covers `state` too, like `qx_jobs_key_order`, so the bound
        // `state IN (?, ?)` is decided from index entries.
        columns: &["(key < 0)", "key", "state"],
        where_clause: Some(OPEN_WHERE),
    },
    IndexDecl {
        name: "qx_jobs_open_type",
        table: "jobs",
        columns: &["job_type", "(key < 0)", "key", "state"],
        where_clause: Some(OPEN_WHERE),
    },
    // One instance's jobs in a closed state (#4182): what an SLA check reads
    // next to its open lookup (FAILED, ERROR_THROWN). A job is written here
    // once, when it closes. It took the slot of `idx_jobs_instance`, a prefix
    // of `qx_jobs_instance`.
    IndexDecl {
        name: "qx_jobs_closed_instance",
        table: "jobs",
        columns: &["instance_key", "state", "(key < 0)", "key"],
        where_clause: Some(CLOSED_WHERE),
    },
    // Closed jobs only, state-leading (#3880): `state = <closed>` seeks its
    // rows in key order.
    IndexDecl {
        name: "qx_jobs_closed_state",
        table: "jobs",
        columns: &["state", "(key < 0)", "key"],
        where_clause: Some(CLOSED_WHERE),
    },
    // Closed jobs by state, then a time (#4577): `state = <closed>` with a
    // one-sided time range seeks its matches instead of walking every job
    // of that state in key order (`qx_jobs_closed_state` gives key order
    // for free, so the planner prefers it). The `endTime` pair also serves
    // a closed-state search sorted by `endTime`, both directions.
    IndexDecl {
        name: "qx_jobs_closed_end",
        table: "jobs",
        columns: &["state", END_TIME, "(key < 0)", "key"],
        where_clause: Some(CLOSED_WHERE),
    },
    IndexDecl {
        name: "qx_jobs_closed_end_desc",
        table: "jobs",
        columns: &["state", END_TIME_DESC, "(key < 0)", "key"],
        where_clause: Some(CLOSED_WHERE),
    },
    IndexDecl {
        name: "qx_jobs_closed_last_update",
        table: "jobs",
        columns: &["state", "MAX(last_update_ms, 0)", "(key < 0)", "key"],
        where_clause: Some(CLOSED_WHERE),
    },
    IndexDecl {
        name: "qx_jobs_closed_created",
        table: "jobs",
        columns: &["state", CREATED_AT_SORT, "(key < 0)", "key"],
        where_clause: Some(CLOSED_WHERE),
    },
    // A `$eq` plus a time range (#4657): "jobs of type X updated since T"
    // and "this instance's jobs created since T" seek their matches instead
    // of walking every job of the `$eq` value. (`type` with `creationTime`
    // is already flat.)
    IndexDecl {
        name: "qx_jobs_type_last_update",
        table: "jobs",
        columns: &["job_type", "MAX(last_update_ms, 0)", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_instance_created",
        table: "jobs",
        columns: &["instance_key", CREATED_AT_SORT, "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_instance",
        table: "jobs",
        columns: &["instance_key", "(key < 0)", "key"],
        where_clause: None,
    },
    // One instance's open jobs (#4182), what a watchdog polls (REST `CREATED`
    // is both open states): its closed jobs are never walked, and the cold
    // twin, always empty, answers without reading the instance's archived
    // jobs. It replaced the schema's `idx_jobs_open`. The trailing
    // columns make it covering, also with the `elementId` an SLA check adds:
    // that is why the planner prefers it over the full `qx_jobs_instance`.
    IndexDecl {
        name: "qx_jobs_open_instance",
        table: "jobs",
        columns: &["instance_key", "(key < 0)", "key", "state", "element_id"],
        where_clause: Some(OPEN_WHERE),
    },
    IndexDecl {
        name: "qx_jobs_element_instance",
        table: "jobs",
        columns: &["element_instance_key", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_definition_key",
        table: "jobs",
        columns: &["process_definition_key", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_type",
        table: "jobs",
        columns: &["job_type", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_element_id",
        table: "jobs",
        columns: &["element_id", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_definition_id",
        table: "jobs",
        columns: &["process_definition_id", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_created",
        table: "jobs",
        columns: &[CREATED_AT_SORT, "(key < 0)", "key"],
        where_clause: None,
    },
    // Residual job filters pushed into SQL (#3983). The nullable texts are
    // partial (`IS NOT NULL`, implied by every value comparison), so they
    // cost nothing for the jobs that never failed.
    IndexDecl {
        name: "qx_jobs_last_update",
        table: "jobs",
        columns: &["MAX(last_update_ms, 0)", "(key < 0)", "key"],
        where_clause: None,
    },
    // On the NOT NULL `endTime` expression (#4577; it replaced the
    // `MAX(end_ms, 0)` shape, rebuilt at open): its filters and its sort.
    IndexDecl {
        name: "qx_jobs_end",
        table: "jobs",
        columns: &[END_TIME, "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_deadline",
        table: "jobs",
        columns: &["deadline_ms", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_priority",
        table: "jobs",
        columns: &["priority", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_error_code",
        table: "jobs",
        columns: &["error_code", "(key < 0)", "key"],
        where_clause: Some("error_code IS NOT NULL"),
    },
    IndexDecl {
        name: "qx_jobs_error_message",
        table: "jobs",
        columns: &["error_message", "(key < 0)", "key"],
        where_clause: Some("error_message IS NOT NULL"),
    },
    IndexDecl {
        name: "qx_jobs_retries_left",
        table: "jobs",
        // Flag-leading (#3994), so `= 1` is a seek on the flag; a store
        // with the older `(key < 0), key` shape rebuilds it at open.
        columns: &["has_failed_with_retries_left", "(key < 0)", "key"],
        where_clause: Some(RETRIES_LEFT_WHERE),
    },
    // The flag's other side (#4218). Partial, not one full index over both
    // values: only a `sole` guard keeps the planner from choosing it over a
    // selective filter's index.
    IndexDecl {
        name: "qx_jobs_no_retries_left",
        table: "jobs",
        columns: &["has_failed_with_retries_left", "(key < 0)", "key"],
        where_clause: Some(NO_RETRIES_LEFT_WHERE),
    },
    IndexDecl {
        name: "qx_jobs_instance_order",
        table: "jobs",
        columns: &["(instance_key < 0)", "instance_key", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_element_instance_order",
        table: "jobs",
        columns: &[
            "(element_instance_key < 0)",
            "element_instance_key",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    // Mixed-direction twins (#3880): a `DESC` sort breaks ties by ASCENDING
    // key, which the ascending indexes above cannot give without a temp
    // B-tree over every tie. Each twin serves the `DESC` sort forwards and
    // its `searchBefore` backwards (pinned by
    // `every_sortable_field_is_index_ordered`).
    IndexDecl {
        name: "qx_jobs_type_desc",
        table: "jobs",
        columns: &["job_type DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_element_id_desc",
        table: "jobs",
        columns: &["element_id DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_definition_id_desc",
        table: "jobs",
        columns: &["process_definition_id DESC", "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_created_desc",
        table: "jobs",
        columns: &[CREATED_AT_SORT_DESC, "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_end_desc",
        table: "jobs",
        columns: &[END_TIME_DESC, "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_instance_order_desc",
        table: "jobs",
        columns: &[
            "(instance_key < 0) DESC",
            "instance_key DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_element_instance_order_desc",
        table: "jobs",
        columns: &[
            "(element_instance_key < 0) DESC",
            "element_instance_key DESC",
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    // `ADMITTED_SHAPES` (#3994): a low-cardinality `$eq` filter under its
    // admitted sorts. Ties stay by ascending key (the `DESC` twins put the
    // direction on the sort term only).
    IndexDecl {
        name: "qx_jobs_type_created",
        table: "jobs",
        columns: &["job_type", CREATED_AT_SORT, "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_type_created_desc",
        table: "jobs",
        columns: &["job_type", CREATED_AT_SORT_DESC, "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_element_id_created",
        table: "jobs",
        columns: &["element_id", CREATED_AT_SORT, "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_element_id_created_desc",
        table: "jobs",
        columns: &["element_id", CREATED_AT_SORT_DESC, "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_definition_id_created",
        table: "jobs",
        columns: &["process_definition_id", CREATED_AT_SORT, "(key < 0)", "key"],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_definition_id_created_desc",
        table: "jobs",
        columns: &[
            "process_definition_id",
            CREATED_AT_SORT_DESC,
            "(key < 0)",
            "key",
        ],
        where_clause: None,
    },
    IndexDecl {
        name: "qx_jobs_retries_left_created",
        table: "jobs",
        columns: &[
            "has_failed_with_retries_left",
            CREATED_AT_SORT,
            "(key < 0)",
            "key",
        ],
        where_clause: Some(RETRIES_LEFT_WHERE),
    },
    IndexDecl {
        name: "qx_jobs_retries_left_created_desc",
        table: "jobs",
        columns: &[
            "has_failed_with_retries_left",
            CREATED_AT_SORT_DESC,
            "(key < 0)",
            "key",
        ],
        where_clause: Some(RETRIES_LEFT_WHERE),
    },
];

/// The stored code of a job state: the value the `state` field compares.
pub const fn state_code(s: JobState) -> i64 {
    crate::store::job_state_code(s)
}

/// The cold twin of [`JOBS`] (#3979): completed / canceled jobs that ended
/// more than the retention window ago live in `jobs_cold`, which has the same
/// columns. A search reads both tables and merges their keyset pages (a key
/// lives in exactly one), so results are those of one `jobs` table.
pub const JOBS_COLD: ResourceDecl = ResourceDecl {
    name: "jobs_cold",
    table: "jobs_cold",
    ..JOBS
};

/// The cost guard's twins of this family (#3982): search pages and counts
/// read `jobs_cold` too, so it is measured with [`JOBS`]' gaps and ratchet.
pub const COST_TWINS: &[(&str, ResourceDecl)] = &[(JOBS.name, JOBS_COLD)];

/// The tables holding job rows: hot first, then cold (#3979).
pub const JOB_TABLES: &[&str] = &[JOBS.table, JOBS_COLD.table];

/// [`INDEXES`] retargeted at `jobs_cold` (#3979), so a cold read is
/// index-ordered exactly like a hot one. Derived, never declared twice: each
/// is `(name, CREATE INDEX IF NOT EXISTS DDL, stored sqlite_master SQL)`.
pub fn cold_indexes() -> Vec<(String, String, String)> {
    INDEXES
        .iter()
        .map(|idx| {
            let name = idx.name.replacen("qx_jobs_", "qx_jobs_cold_", 1);
            let mut tail = format!(
                "\"{name}\" ON \"{}\" ({})",
                JOBS_COLD.table,
                idx.columns.join(", ")
            );
            if let Some(w) = idx.where_clause {
                tail.push_str(" WHERE ");
                tail.push_str(w);
            }
            (
                name,
                format!("CREATE INDEX IF NOT EXISTS main.{tail}"),
                format!("CREATE INDEX {tail}"),
            )
        })
        .collect()
}

/// One job row read through `conn` (the residual matcher's row source: it
/// runs on the connection the phase-1 read holds), hot or cold (#3979).
pub fn job_on(conn: &Connection, key: i64) -> Result<Option<JobRow>, ReadModelError> {
    for table in JOB_TABLES {
        let sql = format!(
            "SELECT {} FROM {table} WHERE key = ?1",
            crate::store::JOB_COLS
        );
        if let Some(row) = conn
            .query_row(&sql, [key], crate::store::map_job)
            .optional()?
        {
            return Ok(Some(row));
        }
    }
    Ok(None)
}

/// One group of [`created_job_aggregates`]: the jobs created in one
/// `(type, bucket)` group, and the latest creation instant among them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatedJobAgg {
    /// The group's job type; `None` when the read was not grouped by type.
    pub job_type: Option<String>,
    /// The time bucket; `0` when the read was not bucketed.
    pub bucket: u64,
    /// Jobs in the group.
    pub count: u64,
    /// `MAX(created_at_ms)` over the group.
    pub last_ms: u64,
}

/// How [`created_job_aggregates`] groups the jobs it counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CreatedJobGrouping {
    /// `GROUP BY job_type`.
    pub by_type: bool,
    /// `GROUP BY` the time bucket `min((created - from) / resolution, last)`:
    /// `(resolution_ms, last_bucket)`. The last bucket is `to`-inclusive.
    pub buckets: Option<(u64, u64)>,
}

/// `COUNT(*)` and `MAX(created_at_ms)` of the jobs (hot and cold, #3979)
/// created within `[from_ms, to_ms]` (inclusive; an unknown creation instant,
/// `0`, never counts) whose type is `job_type` (any when `None`), grouped as
/// `grouping` says (#3949). One SQL aggregate: it visits no rows in Rust and
/// has no row budget, and as one statement it reads one snapshot, so a job
/// the archiver moves from hot to cold is counted exactly once.
pub fn created_job_aggregates(
    conn: &Connection,
    from_ms: u64,
    to_ms: u64,
    job_type: Option<&str>,
    grouping: CreatedJobGrouping,
) -> Result<Vec<CreatedJobAgg>, ReadModelError> {
    let (sql, params) = created_job_aggregates_sql(from_ms, to_ms, job_type, grouping);
    let mut stmt = conn.prepare(&sql)?;
    let bound: Vec<(&str, &dyn rusqlite::ToSql)> = params
        .iter()
        .map(|(n, v)| (*n, v as &dyn rusqlite::ToSql))
        .collect();
    let rows = stmt.query_map(bound.as_slice(), |r| {
        let n = |i: usize| r.get::<_, i64>(i).map(|v| u64::try_from(v).unwrap_or(0));
        Ok(CreatedJobAgg {
            job_type: r.get::<_, Option<String>>(0)?,
            bucket: n(1)?,
            count: n(2)?,
            last_ms: n(3)?,
        })
    })?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(out)
}

/// The statement and named parameters of [`created_job_aggregates`]. Only the
/// active grouping terms reach `GROUP BY`; with none, the read is one ungrouped
/// aggregate (no sorter over every matching row), and `HAVING COUNT(*) > 0`
/// drops the one all-`NULL` row an empty window would otherwise yield.
pub(crate) fn created_job_aggregates_sql(
    from_ms: u64,
    to_ms: u64,
    job_type: Option<&str>,
    grouping: CreatedJobGrouping,
) -> (String, Vec<(&'static str, rusqlite::types::Value)>) {
    let to_i = |v: u64| i64::try_from(v).unwrap_or(i64::MAX);
    let mut params: Vec<(&str, rusqlite::types::Value)> = vec![
        (
            ":from",
            rusqlite::types::Value::Integer(to_i(from_ms.max(1))),
        ),
        (":to", rusqlite::types::Value::Integer(to_i(to_ms))),
    ];
    let type_where = match job_type {
        Some(t) => {
            params.push((":type", rusqlite::types::Value::Text(t.to_string())));
            " AND job_type = :type"
        }
        None => "",
    };
    let type_col = if grouping.by_type { "job_type" } else { "NULL" };
    let bucket_col = match grouping.buckets {
        Some((resolution, last)) => {
            params.push((
                ":res",
                rusqlite::types::Value::Integer(to_i(resolution.max(1))),
            ));
            params.push((":last", rusqlite::types::Value::Integer(to_i(last))));
            // The window's own `from` (not the `>= 1` clamp of `:from`).
            params.push((":origin", rusqlite::types::Value::Integer(to_i(from_ms))));
            "MIN((c - :origin) / :res, :last)"
        }
        None => "0",
    };
    let inner = |table: &str| {
        format!(
            "SELECT job_type, {CREATED_AT_SORT} AS c FROM {table} \
             WHERE {CREATED_AT_SORT} >= :from AND {CREATED_AT_SORT} <= :to{type_where}"
        )
    };
    let group_by = match (grouping.by_type, grouping.buckets.is_some()) {
        (true, true) => " GROUP BY 1, 2",
        (true, false) => " GROUP BY 1",
        (false, true) => " GROUP BY 2",
        (false, false) => " HAVING COUNT(*) > 0",
    };
    let sql = format!(
        "SELECT {type_col}, {bucket_col}, COUNT(*), MAX(c) FROM ({} UNION ALL {}){group_by}",
        inner(JOBS.table),
        inner(JOBS_COLD.table)
    );
    (sql, params)
}

/// The job rows for `keys` read through `conn`, in `keys` order (absent keys
/// are skipped). Keys bind in chunks of at most [`crate::PUSHDOWN_MAX_IN`], so
/// every statement stays key-constrained and under SQLite's bind-parameter
/// limit however many keys a page carries.
pub fn jobs_on(conn: &Connection, keys: &[i64]) -> Result<Vec<JobRow>, ReadModelError> {
    let mut by_key: std::collections::HashMap<i64, JobRow> =
        std::collections::HashMap::with_capacity(keys.len());
    for chunk in keys.chunks(crate::PUSHDOWN_MAX_IN) {
        let marks = vec!["?"; chunk.len()].join(",");
        // Hot and cold (#3979); a key lives in exactly one of them.
        let sql = format!(
            "SELECT {cols} FROM jobs WHERE key IN ({marks}) \
             UNION ALL SELECT {cols} FROM jobs_cold WHERE key IN ({marks})",
            cols = crate::store::JOB_COLS
        );
        let chunk: Vec<i64> = chunk.iter().chain(chunk.iter()).copied().collect();
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(
            rusqlite::params_from_iter(chunk.iter()),
            crate::store::map_job,
        )?;
        for row in rows {
            let row = row?;
            by_key.insert(row.key as i64, row);
        }
    }
    Ok(keys.iter().filter_map(|k| by_key.remove(k)).collect())
}

/// This family's resources with an explicitly declared admitted filter ×
/// sort shape list (#3887); see [`Family::admitted`](super::Family::admitted).
pub const ADMITTED: &[(&str, &[crate::query::testing::QueryShape])] = &[("jobs", ADMITTED_SHAPES)];

/// A shape admitted for jobs (#3994): `filter` `$eq`, sorted by `sort`
/// (`None`: the default key order) in `descending`.
const fn admit(
    filter: &'static str,
    sort: Option<&'static str>,
    descending: bool,
) -> crate::query::testing::QueryShape {
    crate::query::testing::QueryShape {
        filter: Some(filter),
        sort,
        descending,
    }
}

/// The filter × sort shapes jobs admit beyond the ones every `INDEXES`
/// entry already serves (#3994). Every unfiltered sort is already bounded,
/// in both directions. Admitted: the retries-left flag in key order and by
/// creation time, and a `$eq` on a low-cardinality text (`type`,
/// `elementId`, `processDefinitionId`: one worker type or task can own most
/// jobs) by creation time, each in both directions. Each is served by an
/// index with no temp sort; the plan guard in `resources/mod.rs` pins it.
/// High-cardinality filters (instance keys, times, error texts) match few
/// rows, and text / key sorts under a filter are rare, so those shapes stay
/// in the guard's ratchet. `state` is not admitted: open states read the
/// open partial indexes (O(open jobs)), and a state-leading open index would
/// take the open-wait readers' `state IN (0, 1)` plans (pinned by their
/// plan tests) and make them sort.
pub const ADMITTED_SHAPES: &[crate::query::testing::QueryShape] = &[
    admit("hasFailedWithRetriesLeft", None, false),
    admit("hasFailedWithRetriesLeft", Some("jobKey"), false),
    admit("hasFailedWithRetriesLeft", Some("jobKey"), true),
    admit("hasFailedWithRetriesLeft", Some("creationTime"), false),
    admit("hasFailedWithRetriesLeft", Some("creationTime"), true),
    admit("type", Some("creationTime"), false),
    admit("type", Some("creationTime"), true),
    admit("elementId", Some("creationTime"), false),
    admit("elementId", Some("creationTime"), true),
    admit("processDefinitionId", Some("creationTime"), false),
    admit("processDefinitionId", Some("creationTime"), true),
];

/// This family's entries of the plan-guard ratchet (#3887); see
/// [`Family::unbounded_ratchet`](super::Family::unbounded_ratchet).
///
/// #3983 raised it from 81 to 168: the error, time and retries-left fields
/// it pushed into SQL add `$eq` shapes that walk a sort index and filter
/// (each was a full residual scan before, so none is a regression).
/// #3994 lowered it to 157 with [`ADMITTED_SHAPES`].
///
/// #4577 raised it to 185: `endTime` became sortable, adding its sorts
/// under each `$eq` filter (each was the in-memory fallback before, which
/// loads every match; closed-state searches sorted by `endTime` are served
/// by the closed-state end indexes, pinned by their own test).
///
/// #4657 lowered it to 184: `qx_jobs_type_last_update` serves `type` sorted
/// by `lastUpdateTime`.
///
/// #4663 raised it to 198: `priority` $eq under each of the other sorts, a
/// full residual scan before.
pub const UNBOUNDED_SHAPE_RATCHET: &[(&str, usize, &str)] = &[(
    "jobs",
    198,
    "https://github.com/nanobpm/nano-bpm/issues/3994",
)];

/// This family's entries of the cost-scaling allow-list (#3982); see
/// [`Family::cost_gaps`](super::Family::cost_gaps).
pub const COST_GAPS: &[crate::query::cost_scaling::CostGap] = &[
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter jobKey Neq",
        reason: "only one row of a unique column can fail `!=`: the match set is the table",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter jobKey NotIn",
        reason: "only one row of a unique column can fail `!=`: the match set is the table",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter processInstanceKey Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter processInstanceKey NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter elementInstanceKey Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter elementInstanceKey NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter processDefinitionKey Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter processDefinitionKey NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter type Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter type NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter elementId Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter elementId NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter processDefinitionId Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter processDefinitionId NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter state Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter state NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter creationTime Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter lastUpdateTime Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter lastUpdateTime IsNotNull",
        reason: "no index seeks the predicate: the page and the count walk every job",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4194",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter endTime Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter deadline Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter deadline IsNotNull",
        reason: "no index seeks the predicate: the page and the count walk every job",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4194",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter priority Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter priority IsNotNull",
        reason: "no index seeks the predicate: the page and the count walk every job",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4194",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter errorCode Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter errorCode NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter errorCode IsNull",
        reason: "no index seeks the predicate: the page and the count walk every job",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4194",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter errorCode IsNotNull",
        reason: "no index seeks the predicate: the page and the count walk every job",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4194",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter errorMessage Neq",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter errorMessage NotIn",
        reason: "SQLite cannot seek a negated operator: it walks every index entry",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4180",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter errorMessage IsNull",
        reason: "no index seeks the predicate: the page and the count walk every job",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4194",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter errorMessage IsNotNull",
        reason: "no index seeks the predicate: the page and the count walk every job",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4194",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter state Eq",
        reason: "the other open state's rows sit inside the open-jobs partial index: the walk grows with them",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4208",
    },
    crate::query::cost_scaling::CostGap {
        resource: "jobs",
        shape: "filter state In",
        reason: "the other open state's rows sit inside the open-jobs partial index: the walk grows with them",
        issue: "https://github.com/nanobpm/nano-bpm/issues/4208",
    },
];

/// This family's entries of the two-field cost ratchet (#3982); see
/// [`Family::pair_cost_ratchet`](super::Family::pair_cost_ratchet).
///
/// #4577 raised it from 87 to 88: the guard now also measures a guarded
/// field's other side, and `hasFailedWithRetriesLeft = 0` with `creationTime`
/// cannot use the retries-left partial index (it grew before, unmeasured).
/// #4657 lowered it to 86 with the `$eq` x time composite indexes.
///
/// #4663 added 14 with the `priority` filter, a full residual scan before.
///
/// #4182 serves the job searches clients send: `type` or
/// `processInstanceKey` with the open states (REST `CREATED`), and
/// `processInstanceKey` with a closed state, each also with more filters.
/// `processInstanceKey` + `state` still counts here: the guard also measures
/// one open code against the other, which REST cannot ask for (`CREATED` is
/// both), and a code that does not exist. The `*_do_not_scale_with_*` tests
/// in `jobs_tests.rs` measure the real shapes. Accepted as residual cost:
/// - `type` + a closed `state`: no client sends it, and its index would be
///   written for every job that ever closes.
/// - any other filter beside `processInstanceKey` or `elementInstanceKey`:
///   costs that instance's jobs.
/// - `processDefinitionKey`, `processDefinitionId`, `type` or `elementId`
///   with each other or with an error, retry or time field: ad-hoc
///   questions, bounded by the search's row budget.
/// - pairs of times, deadlines and errors: nobody filters on two of them.
pub const PAIR_COST_RATCHET: &[(&str, usize, &str)] = &[(
    "jobs",
    100,
    "https://github.com/nanobpm/nano-bpm/issues/4182",
)];

/// This family's entries of the `$eq` × range cost ratchet (#4577); see
/// [`Family::eq_range_cost_ratchet`](super::Family::eq_range_cost_ratchet).
///
/// #4657 serves the pairs real requests use (`type` with `creationTime` or
/// `lastUpdateTime`, `processInstanceKey` with `creationTime`; pinned by
/// `served_eq_range_pairs_do_not_scale_with_history`) and accepts the rest:
/// a range on a text column (`type`, `elementId`, `errorCode`,
/// `errorMessage`) is not a request anyone makes, an open `state` is read
/// through the open partial indexes (O(open jobs), not history), a closed
/// `state` with a time is served since #4577, and an index per remaining
/// `$eq` x time pair would tax every job write, the hottest path, for
/// filters no client sends.
///
/// #4663 raised it from 292 to 372 with the `priority` filter, a full residual
/// scan before.
pub const EQ_RANGE_COST_RATCHET: &[(&str, usize, &str)] = &[(
    "jobs",
    372,
    "https://github.com/nanobpm/nano-bpm/issues/4657",
)];

#[cfg(test)]
#[path = "jobs_tests.rs"]
mod tests;
