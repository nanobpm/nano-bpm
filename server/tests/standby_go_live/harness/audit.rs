//! Checks that every acknowledged write is there once, over the API and in the
//! durable state.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use nano_server_storage::seglog;
use nanobpmn_engine_core::{Engine, Event, JobState, ProcessInstanceState, State};

use super::*;

/// Every acknowledged instance has one of `found` (the key of a `what`, and its
/// instance), and no key or instance is there twice. An instance that is not
/// in `acked` is fine: its create was committed, but the reply was lost with
/// the source. Totals alone would let such an instance hide a lost one.
pub(crate) fn one_each(what: &str, found: &[(String, String)], acked: &BTreeSet<String>) {
    let (mut keys, mut instances) = (BTreeSet::new(), BTreeSet::new());
    for (key, instance) in found {
        assert!(keys.insert(key), "{what} {key} is there twice");
        assert!(instances.insert(instance), "{instance} has two {what}s");
    }
    for instance in acked {
        assert!(instances.contains(instance), "{instance} has no {what}");
    }
}

/// What a server would recover from `dir`, read from a copy: a recovery may
/// write (it replaces a snapshot it cannot read), and that would repair what
/// the next server on `dir` must cope with by itself.
pub(crate) fn recover_copy(dir: &Path) -> (Engine, seglog::SegRecovery) {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    // Next to `dir`, so it is removed with its `Pair`.
    let n = SEQ.fetch_add(1, Ordering::Relaxed);
    let copy = dir.with_extension(format!("audit-{n}"));
    copy_dir(dir, &copy);
    seglog::recover(&copy).unwrap()
}

/// The durable state in `dir`, on which no server runs, is what [`audit`]
/// asks for. The API alone does not show that: a server may answer from memory
/// what it never wrote, and an activation leaves out a job that is still locked,
/// so it would miss a second, locked one.
pub(crate) fn holds_one_job_each(dir: &Path, acked: &BTreeSet<String>, others: Others) {
    audit(recover_copy(dir).0.state(), acked, &[], others);
}

/// Whether instances other than the acknowledged ones may exist.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Others {
    /// Every create was acknowledged, so another instance is a duplicate.
    None,
    /// A create got no key back, yet it may have been committed.
    Unacknowledged,
}

/// Each instance in `acked` waits for work: it is active and has one job, which
/// a worker can still do. A row alone does not show that, as a canceled job and
/// an ended instance keep theirs for a while. Each of `done`, a completed job
/// and its instance, has ended, so the job is not handed out again.
pub(crate) fn audit(
    state: &State,
    acked: &BTreeSet<String>,
    done: &[(String, String)],
    others: Others,
) {
    if others == Others::None {
        for instance in state.instances.keys() {
            let known = acked.contains(&instance.to_string());
            assert!(known, "nobody created instance {instance}");
        }
    }
    let mut jobs = Vec::new();
    for job in state.jobs.values() {
        let instance = job.instance_key;
        let Some(owner) = state.instances.get(&instance) else {
            panic!("job {} has no instance {instance}", job.key);
        };
        let (key, instance) = (job.key.to_string(), instance.to_string());
        if acked.contains(&instance) {
            let (at, until, of) = (job.state, job.deadline, owner.state);
            // A lock without a deadline never ends, so no worker gets the job.
            let usable = match at {
                JobState::Created => true,
                JobState::Activated => until.is_some(),
                _ => false,
            };
            assert!(
                usable && of == ProcessInstanceState::Active,
                "job {key} is {at:?} until {until:?} and its instance {instance} {of:?}"
            );
        }
        jobs.push((key, instance));
    }
    one_each("job", &jobs, acked);
    for (job, instance) in done {
        let at = state.jobs.get(&job.parse().unwrap()).map(|j| j.state);
        let of = state.instances.get(&instance.parse().unwrap());
        let of = of.map(|i| i.state);
        // An ended instance is removed after a while, and its jobs with it.
        assert!(
            matches!(at, None | Some(JobState::Completed))
                && matches!(of, None | Some(ProcessInstanceState::Completed)),
            "completed job {job} is {at:?} and its instance {instance} {of:?}"
        );
    }
}

/// For a test whose every create was acknowledged (`create_n`): `node` hands
/// out one job for each instance in `acked`, and no other. It is then stopped,
/// and `dir`, which it served, holds the same.
pub(crate) fn hands_out_one_job_each(node: Node, dir: &Path, acked: &BTreeSet<String>) {
    let jobs = activate_all(node.port);
    one_each("job", &jobs, acked);
    assert_eq!(jobs.len(), acked.len(), "a job of an unknown instance");
    drop(node);
    holds_one_job_each(dir, acked, Others::None);
}

/// Every acknowledged instance is found, and nothing is listed twice.
pub(crate) fn holds_all(port: u16, acked: &BTreeSet<String>) {
    until("the search lists every acknowledged instance", || {
        let found: BTreeSet<String> = searched(port).into_iter().collect();
        acked.is_subset(&found)
    });
    let found = searched(port);
    let distinct: BTreeSet<&String> = found.iter().collect();
    assert_eq!(found.len(), distinct.len(), "an instance is listed twice");
}

/// The node on `port` holds every write in `acked`, then takes a new one. In
/// this order: a node that lost writes may give their keys out again, and
/// would then seem to hold them. Returns what a create it had to repeat may
/// have left.
pub(crate) fn holds_all_and_serves(port: u16, acked: &mut BTreeSet<String>) -> Others {
    holds_all(port, acked);
    let mut others = Others::None;
    until("it takes a new write", || {
        let Some(key) = create(port) else {
            others = Others::Unacknowledged;
            return false;
        };
        assert!(acked.insert(key), "a key was given out twice");
        true
    });
    holds_all(port, acked);
    others
}

/// The fenced source answers 503 and names the new leader.
pub(crate) fn is_fenced(port: u16) {
    let (status, raw) = request(port, "POST", "/v2/process-instances", "{}").unwrap();
    assert_eq!(status, 503, "{raw}");
    assert!(
        raw.contains(&format!("x-nano-new-leader: {LEADER}")),
        "{raw}"
    );
}

/// A create whose reply was lost may leave a job. A lost job, and a second one
/// for the same instance or under the same key, still fail the test.
#[test]
fn only_acknowledged_creates_must_have_a_job() {
    let check = |jobs: &[(&str, &str)]| {
        let own = |(job, instance): &(&str, &str)| (job.to_string(), instance.to_string());
        let jobs: Vec<_> = jobs.iter().map(own).collect();
        let acked = BTreeSet::from(["a".to_string(), "b".to_string()]);
        std::panic::catch_unwind(|| one_each("job", &jobs, &acked))
            .map_err(|e| *e.downcast::<String>().unwrap())
    };
    assert_eq!(check(&[("1", "a"), ("2", "b")]), Ok(()));
    assert_eq!(check(&[("1", "a"), ("2", "b"), ("3", "unacked")]), Ok(()));
    // As many jobs as acknowledged creates, yet one of those has none.
    for (jobs, why) in [
        ([("1", "a"), ("2", "unacked")], "b has no job"),
        ([("1", "a"), ("2", "a")], "a has two jobs"),
        ([("1", "a"), ("1", "b")], "job 1 is there twice"),
    ] {
        assert_eq!(check(&jobs), Err(why.to_string()));
    }
}

/// A row for a job is not enough: one that no worker can do any more is a lost
/// job, and a completed one that is live again would be done twice.
#[test]
fn a_job_must_be_in_the_state_its_client_left_it_in() {
    let pair = Pair::new("job-states");
    let dir = pair.source_dir();
    let node = Node::boot(&dir, &[]);
    let mut acked = create_n(node.port, 2);
    let (job, instance) = activate(node.port, 1, 600_000).remove(0);
    drop(node);
    let state = recover_copy(&dir).0.state().clone();
    let (job_key, instance_key) = (job.parse().unwrap(), instance.parse().unwrap());
    let with = |at: JobState, instance: ProcessInstanceState| {
        let mut state = state.clone();
        let job = state.jobs.get_mut(&job_key).unwrap();
        job.state = at;
        job.deadline = (at == JobState::Activated).then_some(u64::MAX);
        state.instances.get_mut(&instance_key).unwrap().state = instance;
        state
    };
    let passes_with = |state: &State, acked: &BTreeSet<String>, done: &[_], others| {
        let audit = || audit(state, acked, done, others);
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(audit)).is_ok()
    };
    let passes = |state: &State, acked: &BTreeSet<String>, done: &[_]| {
        passes_with(state, acked, done, Others::Unacknowledged)
    };
    use ProcessInstanceState::{Active, Completed, Terminated};
    assert!(passes(&with(JobState::Created, Active), &acked, &[]));
    assert!(passes(&with(JobState::Activated, Active), &acked, &[]));
    let mut endless = with(JobState::Activated, Active);
    endless.jobs.get_mut(&job_key).unwrap().deadline = None;
    assert!(!passes(&endless, &acked, &[]), "its lock never ends");
    assert!(!passes(&with(JobState::Canceled, Active), &acked, &[]));
    assert!(!passes(&with(JobState::Created, Terminated), &acked, &[]));

    let locked = with(JobState::Activated, Active);
    assert!(passes_with(&locked, &acked, &[], Others::None));
    acked.remove(&instance);
    // An instance nobody created, whose job is locked: a copy of another one,
    // unless a create went without a reply.
    assert!(passes(&locked, &acked, &[]));
    assert!(!passes_with(&locked, &acked, &[], Others::None));
    let done = [(job, instance)];
    assert!(passes(&with(JobState::Completed, Completed), &acked, &done));
    // The completion was answered with 204, then lost.
    assert!(!passes(&with(JobState::Created, Active), &acked, &done));
}

/// Every row of every table of a read model, sorted.
pub(crate) fn rows(db: &Path) -> std::collections::BTreeMap<String, Vec<String>> {
    let conn =
        rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let tables: Vec<String> = conn
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let dump = |table: &String| {
        let mut stmt = conn.prepare(&format!("SELECT * FROM \"{table}\"")).unwrap();
        let columns = stmt.column_count();
        let mut rows: Vec<String> = stmt
            .query_map([], |r| {
                (0..columns)
                    .map(|i| {
                        r.get::<_, rusqlite::types::Value>(i)
                            .map(|v| format!("{v:?}"))
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .map(|v| v.join("|"))
            })
            .unwrap()
            .map(Result::unwrap)
            .collect();
        rows.sort();
        rows
    };
    tables.iter().map(|t| (t.clone(), dump(t))).collect()
}

/// Every event of `dir` from the first: go-live moves the ones before its
/// checkpoint to the cold archive.
pub(crate) fn whole_journal(dir: &Path) -> Vec<Event> {
    let (mut events, archived) = seglog::read_cold_prefix(dir).unwrap();
    let (_, hot) = recover_copy(dir);
    let first = hot.total_events - hot.events.len() as u64;
    assert!(first <= archived || first == 0, "a gap in the journal");
    events.truncate(first as usize);
    events.extend(hot.events);
    assert_eq!(events.len() as u64, hot.total_events, "the whole journal");
    events
}
