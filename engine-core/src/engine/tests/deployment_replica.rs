//! #2224: a Raft replica of the DEPLOYING partition must hold the same
//! deployment state as its owner (message-start subscriptions included), or a
//! leadership change of that partition makes a message start silently start
//! nothing while the replicas diverge.
use super::*;

fn starter() -> ProcessDefinition {
    ProcessBuilder::new("starter")
        .message_start_event("ms", "go")
        .end_event("end")
        .connect("ms", "end")
        .build()
        .unwrap()
}

fn deliver() -> Command {
    Command::CorrelateMessage {
        message_name: "go".into(),
        correlation_key: String::new(),
        variables: BTreeMap::new(),
        business_id: None,
        message_key: None,
        time_to_live: None,
        message_id: None,
        deadline: None,
    }
}

#[test]
fn replica_of_the_deploying_partition_mirrors_the_owner_and_starts_messages() {
    let mut owner = Engine::with_partition(0);
    let events = owner
        .apply_command_at(Command::DeployProcess(starter()), 1)
        .unwrap();
    let mut replica = Engine::with_partition(0);
    replica.install_deployment_replica(&events, 0);
    assert_eq!(replica.state(), owner.state());

    // A replicated publication applies identically on both.
    let on_owner = owner.apply_command_at(deliver(), 2).unwrap();
    let on_replica = replica.apply_command_at(deliver(), 2).unwrap();
    assert_eq!(on_replica, on_owner);
    assert!(on_replica
        .iter()
        .any(|e| matches!(e, Event::ProcessInstanceCreated { .. })));
    assert_eq!(replica.state(), owner.state());
}

#[test]
fn replica_of_another_partition_keeps_the_filtered_install() {
    let mut owner = Engine::with_partition(0);
    let events = owner
        .apply_command_at(Command::DeployProcess(starter()), 1)
        .unwrap();
    let mut filtered = Engine::with_partition(1);
    filtered.install_deployment(&events);
    let mut replica = Engine::with_partition(1);
    replica.install_deployment_replica(&events, 0);
    assert_eq!(replica.state(), filtered.state());
    assert!(replica.state().message_start_subscriptions.is_empty());
}
