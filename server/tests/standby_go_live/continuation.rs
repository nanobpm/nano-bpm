//! State that no record shows: a standby without it does not lead (#4339).

use super::harness::*;

/// Runs a go-live that must be refused with `why`, then shows that the source
/// serves on, and that a go-live without the fault moves everything.
fn refused_then_moves(pair: &Pair, source: &mut Node, env: &[(&str, &str)], why: &str) {
    let (code, _, err) = pair.go_live(env);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains(why), "{err}");
    assert_eq!(pair.leaders(), (true, false));
    let acked = create_n(source.port, 1);
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    assert_eq!(pair.leaders(), (false, true));
    let leader = Node::boot(&pair.standby_dir(), &[]);
    holds_all(leader.port, &acked);
}

/// #4339, continuation metadata: a standby at the fence position with every
/// entity, whose key allocator is behind, would issue a key twice. It does not
/// lead. Commands the source rejected leave its allocator where replay puts it.
#[test]
fn a_standby_whose_key_allocator_is_behind_is_refused() {
    let pair = Pair::new("allocator");
    let mut source = pair.source(&[]);
    create_n(source.port, 2);
    let job = activate(source.port, 1, 600_000).remove(0).0;
    assert_eq!(complete(source.port, &job), Some(204));
    pair.attach();
    let again = complete(source.port, &job).unwrap();
    assert_ne!(again, 204, "completed already");
    let unknown = r#"{"processDefinitionId":"unknown"}"#;
    let (status, body) = request(source.port, "POST", "/v2/process-instances", unknown).unwrap();
    assert!((400..500).contains(&status), "{status} {body}");
    assert!(
        body.contains("unknown"),
        "not a refusal by the engine: {body}"
    );
    let hook = [(CRASH, "standby-allocator-behind")];
    refused_then_moves(&pair, &mut source, &hook, "continuation metadata");
}

/// #4339, soft activation grants: a standby at the fence position without a
/// lock a worker holds on the source would hand the job out again. It does not
/// lead. A lock that ended before the drain, which no record says, is no
/// difference.
#[test]
fn a_standby_without_the_sources_job_locks_is_refused() {
    let pair = Pair::new("locks");
    let mut source = pair.source(&[]);
    create_n(source.port, 2);
    pair.attach();
    assert_eq!(activate(source.port, 1, 600_000).len(), 1);
    assert_eq!(activate(source.port, 1, 1).len(), 1);
    let hook = [(CRASH, "standby-lock-lost")];
    refused_then_moves(&pair, &mut source, &hook, "set of job locks");
}
