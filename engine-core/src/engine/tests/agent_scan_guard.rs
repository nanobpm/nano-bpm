//! #3123: `PATCH /v2/agent-instances/{key}` (`Command::UpdateAgentInstance`)
//! must not scan every resident process instance (or every job) per call.
//! The engine counts full scans on the agent-instance paths in test builds
//! (`agent_instance::scan_guard`); these tests drive the update path at load
//! and fail if any call falls back to a scan.

use super::*;
use crate::engine::agent_instance::scan_guard;

/// Resident instances in the load fixture: enough that a per-call scan is the
/// dominant cost, small enough for a fast unit test.
const INSTANCES: usize = 500;

/// Deploy `agent-proc` (one job-backed agent task), start `INSTANCES`
/// instances and register one agent per instance. Returns the engine and the
/// `(process_instance_key, agent_instance_key, element_instance_key)` triples.
fn loaded_engine() -> (Engine, Vec<(Key, Key, Key)>) {
    let (mut engine, _, _) = external_agent_instance();
    for _ in 1..INSTANCES {
        engine
            .apply_command(Command::create_instance("agent-proc"))
            .unwrap();
    }
    let mut agents = Vec::with_capacity(INSTANCES);
    for _ in 0..INSTANCES {
        let ai = register_job_backed_agent(&mut engine, "agent");
        agents.push((
            ai.process_instance_key,
            ai.agent_instance_key,
            ai.element_instance_key,
        ));
    }
    (engine, agents)
}

#[test]
fn update_agent_instance_never_scans_resident_instances() {
    let (mut engine, agents) = loaded_engine();
    let before = scan_guard::full_scans();
    for (i, &(pi, aik, eik)) in agents.iter().enumerate() {
        // The gateway's ownership resolution, then the UPDATE itself — a
        // history-bearing one, so the job context and history paths run too.
        assert_eq!(
            engine.agent_instance_ownership(aik),
            Some(("agent".to_string(), pi))
        );
        let history = vec![worker_history_turn(
            1,
            i as u64,
            crate::agent::AgentHistoryRole::Assistant,
        )];
        let cmd = update_agent(
            &engine,
            aik,
            eik,
            pi,
            crate::agent::AgentInstanceStatus::Thinking,
            Default::default(),
            history,
        );
        engine.apply_command(cmd).unwrap();
        assert_eq!(
            stored_agent_instance(&engine, pi, aik).status,
            crate::agent::AgentInstanceStatus::Thinking
        );
    }
    assert_eq!(
        scan_guard::full_scans() - before,
        0,
        "UpdateAgentInstance fell back to a full scan of resident instances"
    );
}

#[test]
fn unknown_agent_instance_still_resolves_not_found() {
    let (mut engine, agents) = loaded_engine();
    let (pi, _, eik) = agents[0];
    let unknown = Key::MAX;
    assert_eq!(engine.agent_instance_ownership(unknown), None);
    let cmd = update_agent(
        &engine,
        unknown,
        eik,
        pi,
        crate::agent::AgentInstanceStatus::Thinking,
        Default::default(),
        Vec::new(),
    );
    assert!(matches!(
        engine.apply_command(cmd),
        Err(EngineError::AgentInstanceNotFound { .. })
    ));
}

/// The owner index is derived state: after the workload, and after a rebuild
/// from `instances` (the snapshot-restore path), it names exactly the
/// instance holding each agent instance.
#[test]
fn agent_instance_owner_index_matches_instances() {
    let (mut engine, _) = loaded_engine();
    let derived = |state: &crate::state::State| -> BTreeMap<Key, Key> {
        state
            .instances
            .values()
            .flat_map(|inst| inst.agent_instances.keys().map(|k| (*k, inst.key)))
            .collect()
    };
    let expected = derived(&engine.state);
    assert_eq!(expected.len(), INSTANCES);
    assert_eq!(engine.state.agent_instance_owners, expected.clone().into());
    engine.state.agent_instance_owners.clear();
    engine.state.rebuild_children_index();
    assert_eq!(engine.state.agent_instance_owners, expected.clone().into());
    // Removing an instance drops its agents from the index.
    let (&aik, &pi) = expected.iter().next().unwrap();
    engine.state.remove_instance(pi);
    assert!(!engine.state.agent_instance_owners.contains_key(&aik));
}

/// Overwriting an instance with a copy holding fewer agent instances (the
/// snapshot-restore path) must drop the removed agents from the owner index,
/// so a later eviction leaves no stale owner behind.
#[test]
fn overwriting_instance_drops_stale_agent_owners() {
    let (mut engine, _) = loaded_engine();
    let (&aik, &pi) = engine.state.agent_instance_owners.iter().next().unwrap();
    let mut replacement = engine.state.instances[&pi].clone();
    replacement.agent_instances.remove(&aik);
    engine.state.insert_instance(replacement);
    assert!(!engine.state.agent_instance_owners.contains_key(&aik));
    engine.state.remove_instance(pi);
    assert!(engine
        .state
        .agent_instance_owners
        .values()
        .all(|o| *o != pi));
}
