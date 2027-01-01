//! #4295: a leadership change between `LatchableGates::gather` and
//! `client_write`. The batch's gate verdicts are stale by then, so its caller
//! must get the retryable [`ProposeError::Leader`], never a permanent
//! rejection and never a commit under the stale verdicts, and a retry on the
//! leader that latched the capabilities must succeed with them on.

use futures_util::future::BoxFuture;
use nano_falcon_protocol::cluster_join::{
    FEATURE_ADHOC_SCRIPT_TOOLS, FEATURE_CALLER_ATTRIBUTION, FEATURE_MESSAGE_CORRELATION_ACK,
    FEATURE_REPLICA_DIGEST,
};
use tokio::sync::oneshot;

use super::*;
use crate::raft_net::{LocalCluster, RaftRpcRequest, RaftRpcResponse, TransportError, sender_of};

/// Asked by the batcher right after the gather, before any pre-log rejection.
const AFTER_GATHER: &str = FEATURE_MESSAGE_CORRELATION_ACK;
/// Asked by the batcher after its pre-log rejections, before `client_write`.
const BEFORE_PROPOSE: &str = FEATURE_REPLICA_DIGEST;

/// Holds the first capability question about `feature` until released.
struct Park {
    feature: &'static str,
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

/// An in-process transport that can isolate one node in both directions, close
/// every latchable gate, and park a batcher at a known point of a batch.
#[derive(Clone, Default)]
struct RaceTransport {
    inner: LocalCluster,
    isolated: Arc<Mutex<Option<NodeId>>>,
    gates_closed: Arc<AtomicBool>,
    park: Arc<Mutex<Option<Park>>>,
}

impl RaceTransport {
    fn isolate(&self, node: Option<NodeId>) {
        *self.isolated.lock().unwrap() = node;
    }

    /// Arms the park; returns its "entered" and "release" ends.
    fn arm(&self, feature: &'static str) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, on_entered) = oneshot::channel();
        let (release_tx, release) = oneshot::channel();
        *self.park.lock().unwrap() = Some(Park {
            feature,
            entered,
            release,
        });
        (on_entered, release_tx)
    }
}

impl RaftTransport for RaceTransport {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: RaftRpcRequest,
    ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
        let isolated = *self.isolated.lock().unwrap();
        if isolated.is_some() && (isolated == Some(target) || isolated == sender_of(&req)) {
            return Box::pin(async { Err(TransportError("isolated".to_string())) });
        }
        self.inner.send(target, partition, req)
    }

    fn peer_supports<'a>(&'a self, _target: NodeId, feature: &'static str) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let parked = self
                .park
                .lock()
                .unwrap()
                .take_if(|park| park.feature == feature);
            if let Some(park) = parked {
                park.entered.send(()).expect("the test awaits the park");
                park.release.await.expect("the test releases the park");
            }
            !(self.gates_closed.load(Ordering::SeqCst) && is_latchable(feature))
        })
    }
}

/// Elects `id` while `old`, the current leader, is isolated, then heals the
/// group. The members have no election timer, so `id` is the only candidate;
/// its votes are refused until the old leader's lease lapses, hence the loop.
/// `id` first catches up, else a member with a longer log would refuse it.
async fn move_leadership(
    transport: &RaceTransport,
    parts: &[RaftPartition],
    old: NodeId,
    id: NodeId,
) {
    let part = &parts[id as usize];
    assert!(applied_at_least(part, last_log_index(&parts[old as usize])).await);
    transport.isolate(Some(old));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        part.raft
            .trigger()
            .elect(false)
            .await
            .expect("trigger election");
        let won = wait_until(500, || {
            part.raft.metrics().borrow_watched().state == openraft::ServerState::Leader
        })
        .await;
        if won {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "node {id} wins the election"
        );
    }
    transport.isolate(None);
    assert!(
        wait_until(10_000, || parts.iter().all(|p| p
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(id)))
        .await,
        "every member follows node {id}"
    );
}

/// A deploy whose stale verdict (`adhoc-script-tools-v1` closed) is a
/// permanent pre-log rejection. Proposed without a caller: the caller gate
/// refuses an attributed command on a deposed leader before that rejection.
fn script_tool_deploy() -> Command {
    let xml = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                      xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
      <bpmn:process id="agentic">
        <bpmn:startEvent id="s" />
        <bpmn:adHocSubProcess id="agent">
          <bpmn:scriptTask id="tool">
            <bpmn:extensionElements>
              <zeebe:script expression="=1" resultVariable="r" />
            </bpmn:extensionElements>
          </bpmn:scriptTask>
        </bpmn:adHocSubProcess>
        <bpmn:endEvent id="e" />
        <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
        <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
      </bpmn:process>
    </bpmn:definitions>"#;
    let def = nanobpmn_engine_core::bpmn::parse_bpmn(xml)
        .expect("valid model")
        .remove(0);
    assert!(def.has_adhoc_script_tools());
    Command::DeployProcess(def)
}

fn alice() -> Option<nanobpmn_engine_core::CallerClaims> {
    Some(nanobpmn_engine_core::CallerClaims::user("oidc:corp:alice"))
}

/// Node 0 gathers closed, unlatched gates for `deploy` and is parked at
/// `park_at`; node 1 takes over and latches every capability; with
/// `re_elected`, node 0 then leads again in a later term, so Raft itself would
/// accept the stale batch. Only then does node 0's batcher go on.
async fn stale_gates_are_refused_retryably(
    park_at: &'static str,
    deploy: Command,
    caller: Option<nanobpmn_engine_core::CallerClaims>,
    re_elected: bool,
) {
    let transport = RaceTransport::default();
    super::super::partition::TEST_DISABLE_ELECTIONS.with(|f| f.set(true));
    let (parts, exports) = latch_group(&transport.inner, Arc::new(transport.clone())).await;
    super::super::partition::TEST_DISABLE_ELECTIONS.with(|f| f.set(false));

    transport.gates_closed.store(true, Ordering::SeqCst);
    for feature in [FEATURE_ADHOC_SCRIPT_TOOLS, FEATURE_CALLER_ATTRIBUTION] {
        assert!(
            !parts[0].latchable_gate_open(feature).await,
            "precondition: {feature} is closed and unlatched"
        );
    }
    let gathered_term = parts[0].raft.metrics().borrow_watched().current_term;
    let (entered, release) = transport.arm(park_at);

    let race = async {
        entered.await.expect("the batcher reaches the park");
        // The member is back, and the new leader latches every capability.
        transport.gates_closed.store(false, Ordering::SeqCst);
        move_leadership(&transport, &parts, 0, 1).await;
        parts[1]
            .propose(Command::TriggerTimers { now: 1_000 }, 1_000)
            .await
            .expect("activation entry");
        let leader = if re_elected {
            move_leadership(&transport, &parts, 1, 0).await;
            0
        } else {
            1
        };
        let idx = last_log_index(&parts[leader]);
        for (id, p) in parts.iter().enumerate() {
            assert!(applied_at_least(p, idx).await, "node {id} catches up");
            for feature in LATCHABLE_FEATURES {
                assert!(
                    p.sm_engine()
                        .with(move |j| j.capability_activated(feature))
                        .await,
                    "node {id}: {feature} is latched"
                );
            }
        }
        assert!(parts[leader].raft.metrics().borrow_watched().current_term > gathered_term);
        release.send(()).expect("the batcher is still parked");
        leader
    };
    let submitted = parts[0].propose_result_caller_ref(deploy.clone(), 2_000, None, caller.clone());
    let (stale, leader) = tokio::join!(submitted, race);
    let err = stale.expect_err("the stale batch is neither committed nor permanently rejected");
    assert!(matches!(err, ProposeError::Leader), "{err:?}");
    assert_eq!(err.status(), 503);

    let attributed = usize::from(caller.is_some());
    let retried = parts[leader]
        .propose_result_caller_ref(deploy, 3_000, None, caller)
        .await
        .expect("the retry commits");
    assert_eq!(retried.error, None, "the retry is accepted");
    let idx = last_log_index(&parts[leader]);
    for (id, (p, rx)) in parts.iter().zip(&exports).enumerate() {
        assert!(
            applied_at_least(p, idx).await,
            "node {id} applies the retry"
        );
        assert_eq!(
            attributed_until_deploy(rx),
            attributed,
            "node {id}: the first deploy journaled is the retry, with the capability on"
        );
    }
    for p in &parts {
        p.raft.shutdown().await.expect("clean shutdown");
    }
}

#[tokio::test]
async fn deposed_leader_never_rejects_permanently_on_stale_gates() {
    stale_gates_are_refused_retryably(AFTER_GATHER, script_tool_deploy(), None, false).await;
}

#[tokio::test]
async fn re_elected_leader_never_rejects_permanently_on_stale_gates() {
    stale_gates_are_refused_retryably(AFTER_GATHER, script_tool_deploy(), None, true).await;
}

#[tokio::test]
async fn deposed_leader_never_proposes_on_stale_gates() {
    stale_gates_are_refused_retryably(BEFORE_PROPOSE, deploy_command(), alice(), false).await;
}

#[tokio::test]
async fn re_elected_leader_never_proposes_on_stale_gates() {
    stale_gates_are_refused_retryably(BEFORE_PROPOSE, deploy_command(), alice(), true).await;
}

/// #4902: node 0 decides on a job lock in one term; node 1 takes over, expires
/// the lock and gives the job to the next worker; node 0 leads again. The
/// command decided in the earlier term must not reach the log, although node 0
/// is the leader: the later lock has no token to protect it.
#[tokio::test]
async fn a_command_fenced_to_an_earlier_term_is_refused_after_re_election() {
    const LOCK_MS: u64 = 60_000;
    let transport = RaceTransport::default();
    super::super::partition::TEST_DISABLE_ELECTIONS.with(|f| f.set(true));
    let (parts, _exports) = latch_group(&transport.inner, Arc::new(transport.clone())).await;
    super::super::partition::TEST_DISABLE_ELECTIONS.with(|f| f.set(false));

    let process = ProcessBuilder::new("p")
        .start_event("s")
        .service_task("t", "work")
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .expect("valid process");
    let create = Command::CreateInstance {
        process_id: "p".into(),
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        process_definition_key: None,
        version: None,
    };
    for command in [Command::DeployProcess(process), create] {
        parts[0].propose(command, 1_000).await.expect("setup");
    }
    let job_key = parts[0]
        .sm_engine()
        .with(|j| *j.engine().state().jobs.keys().next().expect("the job"))
        .await;
    let activate = |worker: &str, now: u64| Command::ActivateJobsByKey {
        job_keys: vec![job_key],
        worker: worker.into(),
        timeout: LOCK_MS,
        now,
        fetch_variables: Vec::new(),
        with_lease: false,
    };
    let end_lock = || Command::UpdateJob {
        job_key,
        retries: None,
        timeout: Some(0),
        priority: None,
        lease_token: None,
    };
    let term = || parts[0].raft.metrics().borrow_watched().current_term;
    parts[0]
        .propose(activate("gone", 2_000), 2_000)
        .await
        .expect("first activation");
    let decided_in = term();

    move_leadership(&transport, &parts, 0, 1).await;
    let expired = 2_000 + LOCK_MS + 1;
    for command in [
        Command::ExpireJobs { now: expired },
        activate("next", expired),
    ] {
        parts[1].propose(command, expired).await.expect("takeover");
    }
    move_leadership(&transport, &parts, 1, 0).await;
    assert!(term() > decided_in);

    let before = last_log_index(&parts[0]);
    let stale = parts[0]
        .propose_result_in_term(end_lock(), expired + 1, decided_in)
        .await;
    assert_eq!(stale.err(), Some(ProposeError::Leader));
    assert_eq!(last_log_index(&parts[0]), before, "never logged");

    // The same command decided in the current term is applied.
    let current = parts[0]
        .propose_result_in_term(end_lock(), expired + 2, term())
        .await
        .expect("committed");
    assert_eq!(current.error, None);
    let last = last_log_index(&parts[0]);
    for (id, p) in parts.iter().enumerate() {
        assert!(applied_at_least(p, last).await, "node {id} catches up");
        let deadline = p
            .sm_engine()
            .with(move |j| {
                j.engine()
                    .state()
                    .jobs
                    .get(&job_key)
                    .and_then(|j| j.deadline)
            })
            .await;
        assert_eq!(deadline, Some(expired + 2), "node {id}: ended once");
    }
    for p in &parts {
        p.raft.shutdown().await.expect("clean shutdown");
    }
}
