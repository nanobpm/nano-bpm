//! One side dies at a named point of the handover, or cannot make a step durable,
//! and the documented recovery ends with one leader.

use std::collections::BTreeSet;
use std::path::Path;
use std::time::{Duration, Instant};

use nano_server_storage::handover::Record;

use super::harness::*;

/// Runs one crash and its documented recovery. `on_source` picks the side
/// that dies at `point`; `fenced` is whether the fence was on disk by then.
pub(super) fn crash(point: &str, on_source: bool, fenced: bool) {
    crash_on(&Pair::new(point), point, on_source, fenced);
}

/// With documents too, unless the source is an older build: one without #4548
/// refuses to hand over a local document store.
pub(super) fn crash_on(pair: &Pair, point: &str, on_source: bool, fenced: bool) {
    let documents = pair.source_bin.is_none();
    let (ours, theirs) = stores(pair);
    let (ours, theirs) = if documents {
        (local(&ours).to_vec(), local(&theirs).to_vec())
    } else {
        (Vec::new(), Vec::new())
    };
    let mut env = ours.clone();
    env.push((DRAIN_TIMEOUT, "3000"));
    if on_source {
        env.push((CRASH, point));
    }
    let mut source = pair.source(&env);
    let mut acked = create_n(source.port, 5);
    let mut known = Known::new();
    if documents {
        for id in ["kept", "gone", "reused"] {
            put(source.port, &mut known, id, "before the copy");
        }
    }
    pair.attach();
    if documents {
        remove(source.port, &mut known, "gone");
        remove(source.port, &mut known, "reused");
        put(source.port, &mut known, "reused", "after the copy");
    }
    add_new(&mut acked, create_n(source.port, 5));

    let first = if on_source {
        let go_live = pair.start_go_live(&theirs);
        source.died();
        // The reply is lost with the source; the standby must not lead.
        let (_, standby) = pair.leaders();
        assert!(
            !standby,
            "{point}: no fence proof, yet the standby may lead"
        );
        assert_eq!(
            matches!(pair.record(&pair.source_dir()), Some(Record::Fenced { .. })),
            fenced,
            "{point}"
        );
        // The standby has applied everything and only lacks the proof. The
        // source stays down until the go-live gave up, so that no answer can
        // hide a standby that leads once its wait is over. The other points
        // cover a source that is back while the go-live still asks.
        let gives_up = matches!(point, "source-before-fence" | "source-fenced");
        if !gives_up {
            source = pair.source(&ours);
        }
        until("the go-live ends", || go_live.exited().is_some());
        let code = go_live.exited().unwrap().code();
        if gives_up {
            assert_eq!(code, Some(5), "{point}");
            let record = pair.record(&pair.standby_dir());
            assert!(matches!(record, Some(Record::Applied { .. })), "{record:?}");
            refuses_to_serve(&pair.standby_dir(), &theirs);
            // The documented recovery: start the source again.
            source = pair.source(&ours);
        }
        code
    } else {
        let (code, _, err) = pair.go_live(&[&theirs[..], &[(CRASH, point)]].concat());
        assert_eq!(code, -1, "{point}: killed, {err}");
        None
    };

    let (on_a, on_b) = pair.leaders();
    assert!(!(on_a && on_b), "{point}: two nodes may lead");
    assert_eq!(on_a, !fenced && first != Some(0), "{point}");
    if !on_b {
        refuses_to_serve(&pair.standby_dir(), &theirs);
    }
    let mut others = Others::None;
    if on_a {
        // Before the fence the source returns to service by itself.
        others = holds_all_and_serves(source.port, &mut acked);
        if documents {
            until("the source takes documents again", || {
                upload(source.port, "later", "after the crash").is_some_and(|(s, _)| s == 201)
            });
            known.insert("later".into(), Some("after the crash".into()));
        }
    }

    finish_go_live(
        pair,
        &mut source,
        &theirs,
        (acked, others),
        &known,
        point,
        on_source && on_a,
    );
}

/// The documented recovery of an interrupted go-live, with the source running:
/// run the command again until exactly one node leads, with every write in
/// `acked` and one job for each. `may_reattach` is whether the source restarted
/// without a fence, so that the answer may also be a new copy.
pub(crate) fn finish_go_live(
    pair: &Pair,
    source: &mut Node,
    theirs: &[(&str, &str)],
    (mut acked, mut others): (BTreeSet<String>, Others),
    known: &Known,
    point: &str,
    may_reattach: bool,
) {
    // Run the command again: exactly one node leads.
    let mut all = String::new();
    let mut code = -1;
    for _ in 0..3 {
        let (c, _, err) = pair.go_live(theirs);
        code = c;
        all += &err;
        match c {
            0 => break,
            // An aborted attempt is told so once, then tails again.
            1 => {}
            // A source that restarted without a fence keeps no segments for
            // the old copy, and cannot prove that it is not a backup of a
            // fenced one: the documented answer is a new copy.
            3 | 5 => {
                assert!(may_reattach, "{point}: {err}");
                std::fs::remove_dir_all(pair.standby_dir()).unwrap();
                pair.attach();
            }
            _ => panic!("{point}: {c} {err}"),
        }
    }
    let err = all;
    assert_eq!(code, 0, "{point}: {err}");
    assert_eq!(pair.leaders(), (false, true), "{point}");
    let started = Instant::now();
    loop {
        while let Ok(port) = source.ports.try_recv() {
            source.port = port;
        }
        let last = match ask(source.port, "GET", "/v2/topology", "", BUDGET) {
            Ok((503, _)) => break,
            Ok((status, _)) => format!("status {status}"),
            Err(e) => e.to_string(),
        };
        if source.has_exited() || started.elapsed() >= BUDGET {
            panic!("{point}: {}", source.report("the source is fenced", &last));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    is_fenced(source.port);
    let mut env: Vec<_> = pair.shared_env().collect();
    env.extend_from_slice(theirs);
    holds_one_job_each(&pair.standby_dir(), &acked, others);
    let leader = Node::boot(&pair.standby_dir(), &env);
    serves_documents(leader.port, known);
    if holds_all_and_serves(leader.port, &mut acked) != Others::None {
        others = Others::Unacknowledged;
    }
    // Not `hands_out_one_job_each`: `holds_all_and_serves` retries a create
    // without a reply, and that one may have left an instance with a job.
    one_each("job", &activate_all(leader.port), &acked);
    drop(leader);
    holds_one_job_each(&pair.standby_dir(), &acked, others);
}

#[test]
fn source_killed_while_draining() {
    crash("source-draining", true, false);
}

#[test]
fn source_killed_before_the_fence_write() {
    crash("source-before-fence", true, false);
}

/// Also the lost fence reply: the fence is durable, the answer never left.
#[test]
fn source_killed_after_the_fence_before_the_reply() {
    crash("source-fenced", true, true);
}

/// The fence is visible, but its name may not be on disk yet.
#[test]
fn source_killed_before_the_fence_is_synced() {
    crash("handover-renamed", true, true);
}

/// A restarted source that finds such a fence must not prove it before it is
/// on disk: a power loss could still take it back, with the standby leading.
#[test]
fn a_fence_that_cannot_be_synced_is_not_proven() {
    let pair = Pair::new("unsynced");
    let mut source = pair.source(&[(CRASH, "handover-renamed")]);
    let acked = create_n(source.port, 5);
    pair.attach();
    let go_live = pair.start_go_live(&[]);
    source.died();
    let internal = format!("127.0.0.1:{}", pair.internal);
    let restarted = Node::spawn(
        None,
        &pair.source_dir(),
        &[
            ("NANOBPMN_STANDBY_SOURCE", "1"),
            ("NANOBPMN_INTERNAL_ADDR", internal.as_str()),
            (CRASH, "handover-unsynced"),
        ],
    );
    until("the source refuses to start", || {
        restarted.exited().is_some()
    });
    assert_eq!(pair.leaders(), (false, false));
    source = pair.source(&[]);
    until("the go-live ends", || go_live.exited().is_some());
    // It may have given up waiting for the source; then it is run again.
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    assert_eq!(pair.leaders(), (false, true));
    is_fenced(source.port);
    let leader = Node::boot(&pair.standby_dir(), &[]);
    holds_all(leader.port, &acked);
    hands_out_one_job_each(leader, &pair.standby_dir(), &acked);
}

#[test]
fn standby_killed_while_draining() {
    crash("standby-draining", false, false);
}

#[test]
fn standby_killed_after_it_applied() {
    crash("standby-applied", false, false);
}

#[test]
fn standby_killed_with_the_fence_proof() {
    crash("standby-fence-proof", false, true);
}

#[test]
fn standby_killed_after_it_recorded_the_lead() {
    crash("standby-leading", false, true);
}

/// A recorded fence proof is enough while the source is down.
#[test]
fn a_standby_with_the_proof_leads_without_the_source() {
    let pair = Pair::new("proof");
    let mut source = pair.source(&[]);
    let acked = create_n(source.port, 5);
    pair.attach();
    pair.go_live(&[(CRASH, "standby-fence-proof")]);
    source.kill();
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    let leader = Node::boot(&pair.standby_dir(), &[]);
    holds_all(leader.port, &acked);
    hands_out_one_job_each(leader, &pair.standby_dir(), &acked);
}

/// A standby that cannot make its recovered journal durable must not count on
/// it: neither go-live path records anything, and the next run succeeds.
#[test]
fn a_journal_that_cannot_be_synced_stops_the_go_live() {
    let unsynced = [(CRASH, "standby-journal-unsynced")];
    for unreachable in [false, true] {
        let pair = Pair::new("journal-unsynced");
        let mut source = pair.source(&[]);
        let mut acked = create_n(source.port, 5);
        pair.attach();
        let mut args = vec!["--new-leader", LEADER, "--ready-ms", "50"];
        if unreachable {
            source.kill();
            args.extend(["--source-unreachable", "--confirm-source-stopped"]);
        }
        let go = |env: &[(&str, &str)]| run(pair.command("go-live", &args, env));
        let (code, out, err) = go(&unsynced);
        assert_eq!(code, 1, "{err}");
        assert!(err.contains("the journal sync failed"), "{err}");
        assert!(!out.contains("STANDBY_LAG"), "before the first tail: {out}");
        assert_eq!(pair.record(&pair.standby_dir()), None);
        assert_eq!(pair.leaders(), (true, false));
        if !unreachable {
            // The source serves on.
            add_new(&mut acked, create_n(source.port, 1));
        }
        let (code, _, err) = go(&[]);
        assert_eq!(code, 0, "{err}");
        assert_eq!(pair.leaders(), (unreachable, true));
        let leader = Node::boot(&pair.standby_dir(), &[]);
        holds_all(leader.port, &acked);
        hands_out_one_job_each(leader, &pair.standby_dir(), &acked);
    }
}

/// Where a rename cannot be made durable (Windows), a power loss could take a
/// fence or a release back. So nothing is handed over there, on any of the
/// three nodes, and the source serves on.
#[test]
fn a_platform_without_durable_renames_hands_nothing_over() {
    let no_sync = [(CRASH, "handover-platform")];
    let pair = Pair::new("platform");
    let mut source = pair.source(&no_sync);
    create_n(source.port, 1);
    pair.attach();
    let refused = |(code, _, err): (i32, String, String)| {
        assert_eq!(code, 1, "{err}");
        assert!(err.contains("not supported on this platform"), "{err}");
    };
    refused(pair.go_live(&[]));
    create_n(source.port, 1);
    source.kill();
    let mut source = pair.source(&[]);
    std::fs::remove_dir_all(pair.standby_dir()).unwrap();
    pair.attach();
    refused(pair.go_live(&no_sync));
    assert_eq!(pair.leaders(), (true, false));

    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    source.kill();
    let rollback = |sub: &str, dir: &Path, env: &[(&str, &str)]| pair.rollback(sub, dir, env);
    refused(rollback("rollback-release", &pair.standby_dir(), &no_sync));
    assert_eq!(pair.leaders(), (false, true));
    let (code, _, err) = rollback("rollback-release", &pair.standby_dir(), &[]);
    assert_eq!(code, 0, "{err}");
    refused(rollback("rollback-resume", &pair.source_dir(), &no_sync));
    assert_eq!(pair.leaders(), (false, false));
}
