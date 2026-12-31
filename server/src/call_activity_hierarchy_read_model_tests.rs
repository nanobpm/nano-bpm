//! Issue #977 (Zeebe/C8 parity): the process-instance and element-instance
//! read models surface the native call-activity hierarchy. A child spawned
//! by a call activity (#808) must report a non-null `parentProcessInstanceKey`
//! / `parentElementInstanceKey`, and every instance in a nested chain must
//! report `rootProcessInstanceKey` = the top-level ancestor. A single-track
//! (non-call-activity) instance self-roots and carries no parent — the
//! no-regression guard. Drives the actual gateway handlers end-to-end against
//! a real engine run, so the projection cannot silently regress.
use nanobpmn_search::{
    agent::{
        agent_history_metrics_result, agent_instance_result, agent_message_content,
        agent_system_prompt, match_agent_instance_filter,
    },
    convert::ms_to_datetime,
};

use super::*;

/// A start → parking service-task → end process. The service task never
/// completes in the test, so the instance (and, when it is a call-activity
/// child, every ancestor whose token is parked on it) stays ACTIVE and is
/// reliably projected into the read model.
fn parking_process(process_id: &str, task_id: &str) -> ProcessDefinition {
    ProcessBuilder::new(process_id)
        .start_event("s")
        .service_task(task_id, "work")
        .end_event("e")
        .connect("s", task_id)
        .connect(task_id, "e")
        .build()
        .expect("valid parking process")
}

/// A start → callActivity(`ca_id` → `callee`) → end process.
fn calling_process(process_id: &str, ca_id: &str, callee: &str) -> ProcessDefinition {
    ProcessBuilder::new(process_id)
        .start_event("s")
        .call_activity(ca_id, callee)
        .end_event("e")
        .connect("s", ca_id)
        .connect(ca_id, "e")
        .build()
        .expect("valid calling process")
}

/// A start → userTask → end process. The native user task parks the token
/// (a human completes it), so the instance — and, when it is a call-activity
/// child, its parked ancestors — stays ACTIVE and is reliably projected,
/// with an open user task carrying the hierarchy's root (issue #1095).
fn user_task_process(process_id: &str, task_id: &str) -> ProcessDefinition {
    ProcessBuilder::new(process_id)
        .start_event("s")
        .user_task(task_id)
        .end_event("e")
        .connect("s", task_id)
        .connect(task_id, "e")
        .build()
        .expect("valid user-task process")
}

async fn deploy(server: &ServerImpl, procs: Vec<ProcessDefinition>) {
    let mut names = std::collections::HashMap::new();
    for p in &procs {
        names.insert(p.id.clone(), format!("{}.bpmn", p.id));
    }
    server
        .deploy_resources_locally(
            procs,
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
}

/// Polls `search` (no filter) until at least `want` instances are projected.
async fn search_until(server: &ServerImpl, want: usize) -> Vec<models::ProcessInstanceResult> {
    use apis::process_instance::SearchProcessInstancesResponse as Resp;
    for _ in 0..200 {
        let body = Some(models::ProcessInstanceSearchQuery {
            page: None,
            sort: None,
            filter: None,
        });
        let Resp::Status200_TheProcessInstanceSearchResult(result) = server
            .search_process_instances_impl(&body)
            .await
            .expect("search returns")
        else {
            panic!("expected a 200 search result");
        };
        if result.items.len() >= want {
            return result.items;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("read model never projected {want} instances");
}

/// A TEXT content block carrying `t` (8.10 `contentType: TEXT`).
fn text_content(t: &str) -> models::AgentInstanceMessageContent {
    models::AgentInstanceMessageContent::AgentInstanceTextContent(
        models::AgentInstanceTextContent::new(t.to_owned()),
    )
}

/// Polls `search_agent_instances_impl` (no filter) until at least `want`
/// agent instances are projected.
async fn agent_search_until(server: &ServerImpl, want: usize) -> Vec<models::AgentInstanceResult> {
    use apis::agent_instance::SearchAgentInstancesResponse as Resp;
    for _ in 0..200 {
        let Resp::Status200_TheAgentInstanceSearchResult(r) = server
            .search_agent_instances_impl(&None)
            .await
            .expect("agent search returns")
        else {
            panic!("expected a 200 agent search result");
        };
        if r.items.len() >= want {
            return r.items;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("read model never projected {want} agent instances");
}

/// End-to-end contract test for the `/v2/agent-instances` REST channel (S5):
/// every endpoint round-trips the Camunda 8.10 schema field names and the
/// documented behaviours (create → INITIALIZING; PATCH appends turns and
/// advances status; GET; instance-search filters/sorts; history-search
/// returns the turns and defaults to COMMITTED).
#[tokio::test]
async fn rest_job_lease_is_opt_in_and_fences_lifecycle() {
    for mode in ["omitted", "null", "false", "true"] {
        let with_lease = mode == "true";
        let srv = build_server_in_memory(vec![Journal::in_memory()], cluster::Topology::single(1));
        let xml = include_str!("../../engine-core/tests/fixtures/external-agent-job-type.bpmn")
            .replace("<zeebe:agentDefinition agentType=\"external\"/>", "")
            .replace(
                "source=\"= route\"",
                "source=\"= &quot;senior:rebase&quot;\"",
            );
        deploy(&srv, parse_bpmn(&xml).unwrap()).await;
        srv.create_for_stream(
            Some("external-agent-routing".into()),
            None,
            Default::default(),
        )
        .await
        .unwrap();
        let mut request = serde_json::json!({
            "type": "senior:rebase", "timeout": 60000, "maxJobsToActivate": 1,
            "requestTimeout": -1,
        });
        if mode != "omitted" {
            request["withLease"] = if mode == "null" {
                serde_json::Value::Null
            } else {
                with_lease.into()
            };
        }
        let request: models::JobActivationRequest = serde_json::from_value(request).unwrap();
        let apis::job::ActivateJobsResponse::Status200_TheListOfActivatedJobs(result) =
            srv.activate_jobs_impl(&request).await.unwrap()
        else {
            panic!("expected activated jobs");
        };
        assert_eq!(result.jobs.len(), 1);
        let job = serde_json::to_value(&result.jobs[0]).unwrap();
        assert!(
            job.get("leaseToken").is_none(),
            "the deprecated activateJobs leaseToken alias is retired (#3230)"
        );
        assert!(
            job.get("jobLeaseToken").is_some(),
            "the canonical Camunda 8.10 jobLeaseToken is required, nullable (#1283)"
        );
        assert!(
            job.get("jobLease").is_none(),
            "jobLease belongs to agent requests only"
        );
        if with_lease {
            assert!(
                job["jobLeaseToken"]
                    .as_str()
                    .is_some_and(|token| !token.is_empty())
            );
            let update_path = models::UpdateJobPathParams {
                job_key: result.jobs[0].job_key.0.clone(),
            };
            let stale_empty = serde_json::from_value(serde_json::json!({
                "changeset": {}, "leaseToken": "stale-token",
            }))
            .unwrap();
            assert!(matches!(srv.update_job_impl(&update_path, &stale_empty).await.unwrap(),
                    apis::job::UpdateJobResponse::Status409_TheJobWithTheGivenKeyIsInTheWrongStateCurrently(_)),
                    "even an empty changeset validates a supplied lease token");
            for lease in [serde_json::Value::Null, serde_json::json!("")] {
                let operator = serde_json::from_value(serde_json::json!({
                    "changeset":{"retries":4}, "leaseToken":lease,
                }))
                .unwrap();
                assert!(matches!(
                    srv.update_job_impl(&update_path, &operator).await.unwrap(),
                    apis::job::UpdateJobResponse::Status204_TheJobWasUpdatedSuccessfully
                ));
            }
            let invalid_combination = serde_json::from_value(serde_json::json!({
                "changeset":{"retries":0,"timeout":120000}, "leaseToken":job["jobLeaseToken"],
            }))
            .unwrap();
            assert!(matches!(
                srv.update_job_impl(&update_path, &invalid_combination)
                    .await
                    .unwrap(),
                apis::job::UpdateJobResponse::Status400_TheProvidedDataIsNotValid(_)
            ));
            let job_key: Key = update_path.job_key.parse().unwrap();
            let (deadline, retries) = srv
                .engine
                .by_key(job_key)
                .with(move |journal| {
                    let job = &journal.state().jobs[&job_key];
                    (job.deadline, job.retries)
                })
                .await;
            assert_eq!(
                deadline.unwrap().to_string(),
                result.jobs[0].deadline.to_string(),
                "an invalid combined update cannot partially extend the deadline"
            );
            assert_eq!(retries, 4);
            let path = models::CompleteJobPathParams {
                job_key: result.jobs[0].job_key.0.clone(),
            };
            for body in [
                serde_json::json!({}),
                serde_json::json!({"leaseToken": ""}),
                serde_json::json!({"leaseToken": "stale-token"}),
            ] {
                let mut fail = body.clone();
                fail["retries"] = 1.into();
                let fail = Some(serde_json::from_value(fail).unwrap());
                assert!(matches!(
                    srv.fail_job_impl(
                        &models::FailJobPathParams {
                            job_key: path.job_key.clone()
                        },
                        &fail
                    )
                    .await
                    .unwrap(),
                    apis::job::FailJobResponse::Status409_TheJobWithTheGivenKeyIsInTheWrongState(_)
                ));
                let mut error = body.clone();
                error["errorCode"] = "ERR".into();
                let error = serde_json::from_value(error).unwrap();
                assert!(matches!(srv.throw_job_error_impl(&models::ThrowJobErrorPathParams {
                        job_key: path.job_key.clone() }, &error).await.unwrap(),
                        apis::job::ThrowJobErrorResponse::Status409_TheJobWithTheGivenKeyIsInTheWrongStateCurrently(_)));
                let request = Some(serde_json::from_value(body).unwrap());
                assert!(matches!(
                        srv.complete_job_impl(&path, &request).await.unwrap(),
                        apis::job::CompleteJobResponse::Status409_TheJobWithTheGivenKeyIsInTheWrongStateCurrently(_)
                    ), "a leased job rejects missing and stale tokens");
            }
            let request = Some(
                serde_json::from_value(serde_json::json!({
                    "leaseToken": job["jobLeaseToken"],
                }))
                .unwrap(),
            );
            assert!(matches!(
                srv.complete_job_impl(&path, &request).await.unwrap(),
                apis::job::CompleteJobResponse::Status204_TheJobWasCompletedSuccessfully
            ));
        } else {
            assert!(job["jobLeaseToken"].is_null());
        }
    }
}

/// The Camunda 8.10 rename of the job lease token (#1283) ships a
/// deprecation window on every leased job command. The canonical
/// `jobLeaseToken` name fences the lifecycle; the pre-8.10 `leaseToken`
/// name is still honored (so the running fleet keeps working and is *not*
/// silently ignored — the defect class the reconcile guards against); and
/// supplying both names with different values fails loudly with 400 on
/// every command endpoint rather than fencing on a stale value.
#[tokio::test]
async fn rest_job_lease_token_rename_deprecation_window() {
    let srv = build_server_in_memory(vec![Journal::in_memory()], cluster::Topology::single(1));
    let xml = include_str!("../../engine-core/tests/fixtures/external-agent-job-type.bpmn")
        .replace("<zeebe:agentDefinition agentType=\"external\"/>", "")
        .replace(
            "source=\"= route\"",
            "source=\"= &quot;senior:rebase&quot;\"",
        );
    deploy(&srv, parse_bpmn(&xml).unwrap()).await;

    // Activate one leased job per scenario, each from its own instance.
    let mut leased: Vec<(String, String)> = Vec::new();
    for _ in 0..6 {
        srv.create_for_stream(
            Some("external-agent-routing".into()),
            None,
            Default::default(),
        )
        .await
        .unwrap();
        let request: models::JobActivationRequest = serde_json::from_value(serde_json::json!({
            "type": "senior:rebase", "timeout": 60000, "maxJobsToActivate": 1,
            "requestTimeout": -1, "withLease": true,
        }))
        .unwrap();
        let apis::job::ActivateJobsResponse::Status200_TheListOfActivatedJobs(result) =
            srv.activate_jobs_impl(&request).await.unwrap()
        else {
            panic!("expected activated jobs");
        };
        assert_eq!(result.jobs.len(), 1);
        let job = serde_json::to_value(&result.jobs[0]).unwrap();
        let token = job["jobLeaseToken"].as_str().unwrap().to_owned();
        assert!(!token.is_empty());
        leased.push((result.jobs[0].job_key.0.clone(), token));
    }

    // 1. The canonical jobLeaseToken completes a leased job.
    let (key, token) = &leased[0];
    let path = models::CompleteJobPathParams {
        job_key: key.clone(),
    };
    let body = Some(serde_json::from_value(serde_json::json!({ "jobLeaseToken": token })).unwrap());
    assert!(
        matches!(
            srv.complete_job_impl(&path, &body).await.unwrap(),
            apis::job::CompleteJobResponse::Status204_TheJobWasCompletedSuccessfully
        ),
        "the canonical jobLeaseToken fences and completes a leased job (#1283)"
    );

    // 2. The deprecated legacy leaseToken is still honored, not silently
    //    dropped, and its use is counted so the window can be closed later.
    let (key, token) = &leased[1];
    let path = models::CompleteJobPathParams {
        job_key: key.clone(),
    };
    let before = legacy_lease_name_uses();
    let body = Some(serde_json::from_value(serde_json::json!({ "leaseToken": token })).unwrap());
    assert!(
        matches!(
            srv.complete_job_impl(&path, &body).await.unwrap(),
            apis::job::CompleteJobResponse::Status204_TheJobWasCompletedSuccessfully
        ),
        "the legacy leaseToken name is still honored, not silently ignored (#1283)"
    );
    assert!(
        legacy_lease_name_uses() > before,
        "using the deprecated legacy name is counted (#1283)"
    );

    // 3. Both names with conflicting values fail loudly (400), then the same
    //    still-leased job completes once given a single correct token, and a
    //    stale canonical token fences it (409).
    let (key, token) = &leased[2];
    let path = models::CompleteJobPathParams {
        job_key: key.clone(),
    };
    let conflicting = Some(
        serde_json::from_value(serde_json::json!({
            "jobLeaseToken": token, "leaseToken": "a-different-token",
        }))
        .unwrap(),
    );
    assert!(
        matches!(
            srv.complete_job_impl(&path, &conflicting).await.unwrap(),
            apis::job::CompleteJobResponse::Status400_TheProvidedDataIsNotValid(_)
        ),
        "conflicting lease-token names fail loudly rather than fencing on a stale value (#1283)"
    );
    let stale = Some(
        serde_json::from_value(serde_json::json!({ "jobLeaseToken": "stale-token" })).unwrap(),
    );
    assert!(
            matches!(
                srv.complete_job_impl(&path, &stale).await.unwrap(),
                apis::job::CompleteJobResponse::Status409_TheJobWithTheGivenKeyIsInTheWrongStateCurrently(_)
            ),
            "the canonical name fences a stale token (#1283)"
        );
    let correct =
        Some(serde_json::from_value(serde_json::json!({ "jobLeaseToken": token })).unwrap());
    assert!(
        matches!(
            srv.complete_job_impl(&path, &correct).await.unwrap(),
            apis::job::CompleteJobResponse::Status204_TheJobWasCompletedSuccessfully
        ),
        "a loud failure leaves the lease intact for the correct token (#1283)"
    );

    // 4. The reconcile is wired on every leased command endpoint: a
    //    conflicting name pair is a 400 on update, fail, and throw-error too.
    let (key, token) = &leased[3];
    let update_conflict = serde_json::from_value(serde_json::json!({
        "changeset": {"retries": 4}, "jobLeaseToken": token, "leaseToken": "other",
    }))
    .unwrap();
    assert!(
        matches!(
            srv.update_job_impl(
                &models::UpdateJobPathParams {
                    job_key: key.clone()
                },
                &update_conflict
            )
            .await
            .unwrap(),
            apis::job::UpdateJobResponse::Status400_TheProvidedDataIsNotValid(_)
        ),
        "update_job reconciles the lease-token names (#1283)"
    );

    let (key, token) = &leased[4];
    let fail_conflict = Some(
        serde_json::from_value(serde_json::json!({
            "retries": 1, "jobLeaseToken": token, "leaseToken": "other",
        }))
        .unwrap(),
    );
    assert!(
        matches!(
            srv.fail_job_impl(
                &models::FailJobPathParams {
                    job_key: key.clone()
                },
                &fail_conflict
            )
            .await
            .unwrap(),
            apis::job::FailJobResponse::Status400_TheProvidedDataIsNotValid(_)
        ),
        "fail_job reconciles the lease-token names (#1283)"
    );

    let (key, token) = &leased[5];
    let error_conflict = serde_json::from_value(serde_json::json!({
        "errorCode": "ERR", "jobLeaseToken": token, "leaseToken": "other",
    }))
    .unwrap();
    assert!(
        matches!(
            srv.throw_job_error_impl(
                &models::ThrowJobErrorPathParams {
                    job_key: key.clone()
                },
                &error_conflict
            )
            .await
            .unwrap(),
            apis::job::ThrowJobErrorResponse::Status400_TheProvidedDataIsNotValid(_)
        ),
        "throw_job_error reconciles the lease-token names (#1283)"
    );

    // 5. The deprecation-window counter is exposed on the Prometheus
    //    `/metrics` surface (#1283) — not just a test-only accessor — so
    //    operators can watch legacy-name usage drain to zero across the
    //    fleet before the aliases are dropped. Step 2 above recorded at
    //    least one legacy use.
    let scraped = metrics_body(&srv).await;
    assert!(
        scraped.contains("# TYPE nanobpm_legacy_lease_name_uses counter"),
        "the legacy-lease-name metric is exposed as a Prometheus counter"
    );
    assert!(
        scraped.contains(&format!(
            "nanobpm_legacy_lease_name_uses {}",
            legacy_lease_name_uses()
        )),
        "the /metrics counter reflects the recorded legacy-name uses"
    );
}

/// The per-replica Raft progress gauges (#2296) render one labelled series
/// per partition for applied and last-log index, and nothing without Raft.
#[test]
fn render_raft_progress_emits_per_partition_gauges() {
    assert_eq!(render_raft_progress(&[]), "");
    let body = render_raft_progress(&[
        RaftProgressRow {
            partition: 0,
            last_applied: 7,
            last_log: 9,
            committed: Some(8),
        },
        RaftProgressRow {
            partition: 11,
            last_applied: 0,
            last_log: 0,
            committed: None,
        },
    ]);
    assert!(body.contains("# TYPE nanobpm_raft_committed_index gauge\n"));
    assert!(body.contains("nanobpm_raft_committed_index{partition=\"0\"} 8\n"));
    assert!(!body.contains("nanobpm_raft_committed_index{partition=\"11\"}"));
    let follower_only = render_raft_progress(&[RaftProgressRow {
        partition: 0,
        last_applied: 1,
        last_log: 1,
        committed: None,
    }]);
    assert!(!follower_only.contains("nanobpm_raft_committed_index"));
    assert!(body.contains("# TYPE nanobpm_raft_last_applied_index gauge\n"));
    assert!(body.contains("# TYPE nanobpm_raft_last_log_index gauge\n"));
    assert!(body.contains("nanobpm_raft_last_applied_index{partition=\"0\"} 7\n"));
    assert!(body.contains("nanobpm_raft_last_applied_index{partition=\"11\"} 0\n"));
    assert!(body.contains("nanobpm_raft_last_log_index{partition=\"0\"} 9\n"));
    assert!(body.contains("nanobpm_raft_last_log_index{partition=\"11\"} 0\n"));
}

/// The deprecation-window counter must reflect *every* accepted request that
/// carried the legacy name — including a matching `jobLeaseToken` + `jobLease`
/// pair, which is accepted via the canonical arm. Undercounting the dual-send
/// case would let a fleet that keeps sending the alias make the migration
/// metric appear drained before the alias is safe to retire (#1283).
///
/// The counter is a process-global static shared with other tests running in
/// parallel, so this asserts only race-safe properties: the pure return value
/// of each reconciliation arm, and a strict lower-bound (`> before`) increment
/// for the arms that must count the legacy name (a monotonic counter can never
/// make a genuine increment fail this, whatever other tests do concurrently).
#[test]
fn reconcile_lease_token_counts_legacy_name_on_every_accepted_request() {
    let s = |v: &str| Some(v.to_string());

    // Canonical only: honoured (return value is race-free).
    assert_eq!(reconcile_lease_token(s("tok"), None).ok(), Some(s("tok")));

    // Legacy only: honoured and counted.
    let before = legacy_lease_name_uses();
    assert_eq!(reconcile_lease_token(None, s("tok")).ok(), Some(s("tok")));
    assert!(
        legacy_lease_name_uses() > before,
        "legacy-only is counted (#1283)"
    );

    // Matching dual-send: accepted via the canonical value AND counted, so the
    // alias cannot hide behind the canonical name. This is the regression the
    // fix closes — the previous `(Some(c), _)` arm skipped the count.
    let before = legacy_lease_name_uses();
    assert_eq!(
        reconcile_lease_token(s("tok"), s("tok")).ok(),
        Some(s("tok"))
    );
    assert!(
        legacy_lease_name_uses() > before,
        "a matching dual-send still counts the legacy name (#1283)"
    );

    // Conflicting dual-send: rejected loudly rather than fencing on a stale token.
    assert!(reconcile_lease_token(s("tok"), s("other")).is_err());

    // Neither present: nothing to reconcile.
    assert_eq!(reconcile_lease_token(None, None).ok(), Some(None));
}

/// The counting decision is a pure function of the (canonical, legacy) pair,
/// so it can be asserted deterministically (no dependency on the global
/// monotonic counter that concurrent tests also move). This is the
/// single source of truth that `reconcile_lease_token_counted` gates its
/// `record_legacy_lease_name_use()` on, and it is exactly what lets an
/// internal peer forward resolve/validate the token WITHOUT counting it a
/// second time (#1283): the same resolution, `legacy_used` reported
/// separately from the act of counting.
#[test]
fn resolve_lease_token_reports_legacy_use_without_counting() {
    let s = |v: &str| Some(v.to_string());

    // Canonical only: honoured, legacy NOT used → never counted.
    assert_eq!(
        resolve_lease_token(s("tok"), None).ok(),
        Some((s("tok"), false))
    );
    // Legacy only: honoured, legacy used.
    assert_eq!(
        resolve_lease_token(None, s("tok")).ok(),
        Some((s("tok"), true))
    );
    // Matching dual-send: canonical value honoured, legacy still flagged used.
    assert_eq!(
        resolve_lease_token(s("tok"), s("tok")).ok(),
        Some((s("tok"), true))
    );
    // Conflicting dual-send: rejected loudly.
    assert!(resolve_lease_token(s("tok"), s("other")).is_err());
    // Neither present: nothing to reconcile, legacy not used.
    assert_eq!(resolve_lease_token(None, None).ok(), Some((None, false)));
}

/// A forwarded (peer-side) reconcile must resolve/validate the lease token
/// EXACTLY as the client-edge reconcile, but with `count = false` it never
/// records a legacy-name use — the gateway already counted the client's use.
/// Carrying the legacy `jobLease` spelling on the forward (for mixed-version
/// peers) must therefore not double-count the migration metric (#1283). The
/// resolution equality is race-free; the no-count guarantee is proved
/// structurally by `resolve_lease_token_reports_legacy_use_without_counting`
/// (the count is gated on `count && legacy_used`).
#[test]
fn forwarded_reconcile_resolves_without_counting() {
    let s = |v: &str| Some(v.to_string());
    // count = false resolves identically to the counting client-edge path.
    assert_eq!(
        reconcile_lease_token_counted(None, s("tok"), false).ok(),
        reconcile_lease_token_counted(None, s("tok"), true).ok(),
    );
    assert_eq!(
        reconcile_lease_token_counted(s("tok"), s("tok"), false).ok(),
        Some(s("tok")),
    );
    assert_eq!(
        reconcile_lease_token_counted(s("tok"), None, false).ok(),
        Some(s("tok")),
    );
    // A conflicting pair is still rejected on the forwarded path.
    assert!(reconcile_lease_token_counted(s("tok"), s("other"), false).is_err());
}

#[tokio::test]
async fn agent_instances_rest_roundtrips_the_810_schema() {
    for agent_type in ["aiAgentTask", "external"] {
        agent_instances_rest_roundtrip(agent_type).await;
    }
}

#[test]
fn agent_job_attribution_requires_a_complete_valid_pair() {
    assert!(parse_agent_job_attribution(None, None).is_err());
    assert!(parse_agent_job_attribution(Some("0"), Some("0")).is_err());
    assert_eq!(
        parse_agent_job_attribution(Some("42"), Some("99")),
        Ok((42, "99".into()))
    );
    for (key, lease) in [
        (Some("42"), None),
        (None, Some("99")),
        (Some("0"), None),
        (None, Some("0")),
        (Some("invalid"), Some("99")),
    ] {
        assert!(parse_agent_job_attribution(key, lease).is_err());
    }
    assert_eq!(
        parse_agent_job_attribution(Some("42"), Some("opaque-token")),
        Ok((42, "opaque-token".into()))
    );
    assert_eq!(
        parse_agent_job_attribution(Some("42"), Some("")),
        Ok((42, String::new()))
    );
}

async fn agent_instances_rest_roundtrip(agent_type: &str) {
    let xml = include_str!("../../engine-core/tests/fixtures/external-agent-job-type.bpmn")
        .replace(
            "agentType=\"external\"",
            &format!("agentType=\"{agent_type}\""),
        )
        .replace("external-agent-routing", "agent-proc")
        .replace(
            "source=\"= route\"",
            "source=\"= &quot;senior:rebase&quot;\"",
        );
    let srv = build_server_in_memory(vec![Journal::in_memory()], cluster::Topology::single(1));
    deploy(&srv, parse_bpmn(&xml).expect("parse agent-proc")).await;

    // Start an instance and activate the ordinary job; registration is explicit.
    let instr = models::ProcessInstanceCreationInstruction::from(
        models::ProcessInstanceCreationInstructionById::new("agent-proc".to_string()),
    );
    let _created = srv
        .create_process_instance_impl(&instr)
        .await
        .expect("create process instance");

    assert!(agent_search_until(&srv, 0).await.is_empty());
    let mut activation = models::JobActivationRequest::new("senior:rebase".into(), 60_000, 1);
    activation.request_timeout = Some(-1);
    activation.with_lease = Some(types::Nullable::Present(true));
    let apis::job::ActivateJobsResponse::Status200_TheListOfActivatedJobs(activated) = srv
        .activate_jobs_impl(&activation)
        .await
        .expect("activate agent job")
    else {
        panic!("expected an activated agent job");
    };
    assert_eq!(activated.jobs.len(), 1);
    let job = &activated.jobs[0];
    let element_instance_key = job.element_instance_key.0.clone();
    let activation_json = serde_json::to_value(job).unwrap();
    let job_lease = activation_json["jobLeaseToken"]
        .as_str()
        .expect("REST activation must expose the agent job's lease token")
        .to_string();
    assert_ne!(
        job_lease,
        job.deadline.to_string(),
        "the lease is not the deadline"
    );

    // POST creates the configuration history and rejects duplicate registration.
    use apis::agent_instance::CreateAgentInstanceResponse as CResp;
    let mut configuration = models::AgentInstanceHistoryItem::new(
        "configuration".into(),
        1,
        models::AgentInstanceHistoryRoleEnum::Configuration,
        vec![],
        epoch(),
    );
    configuration.model = Some("gpt".into());
    configuration.provider = Some("openai".into());
    configuration.system_prompt = Some(types::Nullable::Present(vec![text_content("be helpful")]));
    let create_body = models::AgentInstanceCreationRequest {
        element_instance_key: models::ElementInstanceKey(element_instance_key.clone()),
        history: vec![configuration],
        job_key: job.job_key.clone(),
        job_lease_token: Some(job_lease.clone()),
        job_lease: None,
    };
    // `jobKey` is schema-required: a request missing it fails to deserialize.
    let mut without_key = serde_json::to_value(&create_body).unwrap();
    without_key.as_object_mut().unwrap().remove("jobKey");
    assert!(
        serde_json::from_value::<models::AgentInstanceCreationRequest>(without_key).is_err(),
        "CREATE must reject a request missing jobKey for {agent_type}"
    );
    // The lease token is handler-enforced across both the canonical and the
    // legacy name (either deserializes to `None`): a request carrying no
    // lease token at all is rejected with 400 rather than silently accepted
    // under a superseded activation (#1283).
    let mut without_lease = create_body.clone();
    without_lease.job_lease_token = None;
    without_lease.job_lease = None;
    assert!(
        matches!(
            srv.create_agent_instance_impl(&without_lease)
                .await
                .unwrap(),
            CResp::Status400_TheProvidedDataIsNotValid(_)
        ),
        "CREATE must reject a request with no lease token for {agent_type}"
    );
    let mut unknown_job_create = create_body.clone();
    unknown_job_create.job_key = models::JobKey("7788990011".into());
    assert!(
        matches!(
            srv.create_agent_instance_impl(&unknown_job_create)
                .await
                .unwrap(),
            CResp::Status404_TheElementInstanceKeyDoesNotCorrespondToAnActiveElementInstance(_)
        ),
        "CREATE must reject supplied unknown job attribution for {agent_type}"
    );
    let mut stale_lease_create = create_body.clone();
    stale_lease_create.job_lease_token = Some(format!("{job_lease}-stale"));
    assert!(
        matches!(
            srv.create_agent_instance_impl(&stale_lease_create)
                .await
                .unwrap(),
            CResp::Status404_TheElementInstanceKeyDoesNotCorrespondToAnActiveElementInstance(_)
        ),
        "CREATE must reject a stale lease for {agent_type}"
    );
    // Deprecation-window reconciliation on the CREATE path (#1283). Supplying
    // both the canonical and the legacy name with DIFFERING values fails
    // loudly (400) rather than fencing on a stale token.
    let mut conflicting_create = create_body.clone();
    conflicting_create.job_lease = Some(format!("{job_lease}-legacy"));
    assert!(
        matches!(
            srv.create_agent_instance_impl(&conflicting_create)
                .await
                .unwrap(),
            CResp::Status400_TheProvidedDataIsNotValid(_)
        ),
        "CREATE rejects conflicting jobLeaseToken/jobLease pair for {agent_type}"
    );
    // A legacy-only (`jobLease`) request is honored through reconcile — it is
    // not silently dropped — so a stale legacy token reaches the fence and
    // 404s exactly like a stale canonical one (rather than being ignored).
    let mut legacy_only_stale = create_body.clone();
    legacy_only_stale.job_lease_token = None;
    legacy_only_stale.job_lease = Some(format!("{job_lease}-stale"));
    assert!(
        matches!(
            srv.create_agent_instance_impl(&legacy_only_stale)
                .await
                .unwrap(),
            CResp::Status404_TheElementInstanceKeyDoesNotCorrespondToAnActiveElementInstance(_)
        ),
        "CREATE honors a legacy-only jobLease for {agent_type}"
    );
    // An EQUAL dual-send reconciles to a single token and reaches the fence
    // (here stale → 404), proving it is accepted rather than rejected as a
    // conflicting pair.
    let mut equal_dual_stale = create_body.clone();
    equal_dual_stale.job_lease_token = Some(format!("{job_lease}-stale"));
    equal_dual_stale.job_lease = Some(format!("{job_lease}-stale"));
    assert!(
        matches!(
            srv.create_agent_instance_impl(&equal_dual_stale)
                .await
                .unwrap(),
            CResp::Status404_TheElementInstanceKeyDoesNotCorrespondToAnActiveElementInstance(_)
        ),
        "CREATE accepts an equal jobLeaseToken/jobLease pair for {agent_type}"
    );
    let CResp::Status200_TheAgentInstanceWasCreated(created) = srv
        .create_agent_instance_impl(&create_body)
        .await
        .expect("create agent instance")
    else {
        panic!("expected a 200 create result");
    };
    let agent_key = created.agent_instance_key.0;
    assert_eq!(created.created_history.len(), 1);
    assert!(matches!(
        srv.create_agent_instance_impl(&create_body).await.unwrap(),
        CResp::Status409_AnAgentInstanceAlreadyExistsForTheGivenElementInstance(_)
    ));
    agent_search_until(&srv, 1).await;

    // GET returns it in INITIALIZING.
    use apis::agent_instance::GetAgentInstanceResponse as GResp;
    let gp = models::GetAgentInstancePathParams {
        agent_instance_key: agent_key.clone(),
    };
    let GResp::Status200_TheAgentInstanceIsSuccessfullyReturned(got) = srv
        .get_agent_instance_impl(&gp)
        .await
        .expect("get agent instance")
    else {
        panic!("expected a 200 get result");
    };
    assert_eq!(got.status, models::AgentInstanceStatusEnum::Initializing);

    // PATCH: append two history turns and advance status to THINKING.
    use apis::agent_instance::UpdateAgentInstanceResponse as UResp;
    let update_request = || {
        let mut req = models::AgentInstanceUpdateRequest::new(
            models::ElementInstanceKey(element_instance_key.clone()),
            job.job_key.clone(),
        );
        req.job_lease_token = Some(job_lease.clone());
        req
    };
    let mut upd = update_request();
    upd.status = Some(models::AgentInstanceUpdateStatusEnum::Thinking);
    upd.history = Some(types::Nullable::Present(vec![
        models::AgentInstanceHistoryItem::new(
            "h1".to_string(),
            1,
            models::AgentInstanceHistoryRoleEnum::User,
            vec![text_content("hello")],
            epoch(),
        ),
        models::AgentInstanceHistoryItem::new(
            "h2".to_string(),
            1,
            models::AgentInstanceHistoryRoleEnum::Assistant,
            vec![text_content("hi there")],
            epoch(),
        ),
    ]));
    let up = models::UpdateAgentInstancePathParams {
        agent_instance_key: agent_key.clone(),
    };
    // `jobKey` is schema-required even without history: a request missing
    // it fails to deserialize.
    let mut without_key = upd.clone();
    without_key.history = None;
    let mut without_key = serde_json::to_value(&without_key).unwrap();
    without_key.as_object_mut().unwrap().remove("jobKey");
    assert!(
        serde_json::from_value::<models::AgentInstanceUpdateRequest>(without_key).is_err(),
        "UPDATE must reject a request missing jobKey for {agent_type}"
    );
    // The lease token is handler-enforced (either name deserializes to
    // `None`): an update carrying no lease token is rejected with 400 rather
    // than silently accepted under a superseded activation (#1283).
    let mut without_lease = upd.clone();
    without_lease.history = None;
    without_lease.job_lease_token = None;
    without_lease.job_lease = None;
    assert!(
        matches!(
            srv.update_agent_instance_impl(&up, &without_lease)
                .await
                .unwrap(),
            UResp::Status400_TheProvidedDataIsNotValid(_)
        ),
        "UPDATE must reject a request with no lease token for {agent_type}"
    );
    let mut unattributed_history = upd.clone();
    unattributed_history.job_key = models::JobKey("0".into());
    unattributed_history.job_lease_token = Some(String::new());
    unattributed_history.job_lease = None;
    assert!(
        matches!(
            srv.update_agent_instance_impl(&up, &unattributed_history)
                .await
                .unwrap(),
            UResp::Status400_TheProvidedDataIsNotValid(_)
        ),
        "history must carry activated job attribution for {agent_type}"
    );
    let mut unknown_job_update = upd.clone();
    unknown_job_update.job_key = models::JobKey("7788990011".into());
    assert!(
        matches!(
            srv.update_agent_instance_impl(&up, &unknown_job_update)
                .await
                .unwrap(),
            UResp::Status404_TheAgentInstanceWithTheGivenKeyWasNotFound(_)
        ),
        "UPDATE must reject supplied unknown job attribution for {agent_type}"
    );
    // Deprecation-window reconciliation on the UPDATE path (#1283). These
    // cases carry no history, so they exercise the reconcile without
    // mutating the instance. Conflicting names fail loudly (400); a
    // legacy-only `jobLease` is honored through reconcile (a stale one
    // reaches the fence and 404s rather than being silently dropped); and an
    // equal dual-send is accepted (also reaching the fence).
    let mut conflicting_update = upd.clone();
    conflicting_update.history = None;
    conflicting_update.job_lease = Some(format!("{job_lease}-legacy"));
    assert!(
        matches!(
            srv.update_agent_instance_impl(&up, &conflicting_update)
                .await
                .unwrap(),
            UResp::Status400_TheProvidedDataIsNotValid(_)
        ),
        "UPDATE rejects conflicting jobLeaseToken/jobLease pair for {agent_type}"
    );
    let mut legacy_only_stale_update = upd.clone();
    legacy_only_stale_update.history = None;
    legacy_only_stale_update.job_lease_token = None;
    legacy_only_stale_update.job_lease = Some(format!("{job_lease}-stale"));
    assert!(
        matches!(
            srv.update_agent_instance_impl(&up, &legacy_only_stale_update)
                .await
                .unwrap(),
            UResp::Status404_TheAgentInstanceWithTheGivenKeyWasNotFound(_)
        ),
        "UPDATE honors a legacy-only jobLease for {agent_type}"
    );
    let mut equal_dual_stale_update = upd.clone();
    equal_dual_stale_update.history = None;
    equal_dual_stale_update.job_lease_token = Some(format!("{job_lease}-stale"));
    equal_dual_stale_update.job_lease = Some(format!("{job_lease}-stale"));
    assert!(
        matches!(
            srv.update_agent_instance_impl(&up, &equal_dual_stale_update)
                .await
                .unwrap(),
            UResp::Status404_TheAgentInstanceWithTheGivenKeyWasNotFound(_)
        ),
        "UPDATE accepts an equal jobLeaseToken/jobLease pair for {agent_type}"
    );
    let UResp::Status200_TheAgentInstanceWasUpdatedSuccessfully(updated) = srv
        .update_agent_instance_impl(&up, &upd)
        .await
        .expect("update agent instance")
    else {
        panic!("expected a 200 update result");
    };
    assert_eq!(
        updated.created_history.len(),
        2,
        "the update echoes one created-history entry per submitted turn"
    );
    assert_eq!(updated.created_history[0].history_item_id, "h1");
    assert!(!updated.created_history[0].is_duplicate);
    let h1_key = updated.created_history[0].history_item_key.0.clone();

    // Idempotent retry: re-submitting "h1" (same historyItemId) must NOT
    // create a second AGENT_HISTORY record; the response echoes
    // isDuplicate=true with the ORIGINAL turn's key.
    let mut retry = update_request();
    retry.history = Some(types::Nullable::Present(vec![
        models::AgentInstanceHistoryItem::new(
            "h1".to_string(),
            1,
            models::AgentInstanceHistoryRoleEnum::User,
            vec![text_content("hello")],
            epoch(),
        ),
    ]));
    let UResp::Status200_TheAgentInstanceWasUpdatedSuccessfully(retried) = srv
        .update_agent_instance_impl(&up, &retry)
        .await
        .expect("retry update agent instance")
    else {
        panic!("expected a 200 retry update result");
    };
    assert_eq!(retried.created_history.len(), 1);
    assert_eq!(retried.created_history[0].history_item_id, "h1");
    assert!(
        retried.created_history[0].is_duplicate,
        "a resubmitted historyItemId is reported as a duplicate"
    );
    assert_eq!(
        retried.created_history[0].history_item_key.0, h1_key,
        "the duplicate echoes the original turn's key, not a new one"
    );

    // GET now reports THINKING (poll: the read model projects asynchronously).
    let mut thinking = false;
    for _ in 0..200 {
        let GResp::Status200_TheAgentInstanceIsSuccessfullyReturned(got2) = srv
            .get_agent_instance_impl(&gp)
            .await
            .expect("get agent instance after update")
        else {
            panic!("expected a 200 get result after update");
        };
        if got2.status == models::AgentInstanceStatusEnum::Thinking {
            thinking = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        thinking,
        "the update advances the projected status to THINKING"
    );

    // instance-search filters by status THINKING.
    use apis::agent_instance::SearchAgentInstancesResponse as SResp;
    let filter = models::AgentInstanceFilter {
        status: Some(
            models::AgentInstanceStatusFilterProperty::AgentInstanceStatusEnum(
                models::AgentInstanceStatusEnum::Thinking,
            ),
        ),
        ..models::AgentInstanceFilter::new()
    };
    let sq = Some(models::AgentInstanceSearchQuery {
        page: None,
        sort: Some(vec![models::AgentInstanceSearchQuerySortRequest {
            field: "creationDate".to_string(),
            order: Some(models::SortOrderEnum::Asc),
        }]),
        filter: Some(filter),
    });
    let SResp::Status200_TheAgentInstanceSearchResult(sr) = srv
        .search_agent_instances_impl(&sq)
        .await
        .expect("search agent instances")
    else {
        panic!("expected a 200 search result");
    };
    assert_eq!(
        sr.items.len(),
        1,
        "the THINKING filter matches the one instance"
    );
    assert_eq!(sr.items[0].agent_instance_key.0, agent_key);

    // History remains pending until the worker completes its leased job.
    use apis::agent_instance::SearchAgentInstanceHistoryResponse as HResp;
    let hp = models::SearchAgentInstanceHistoryPathParams {
        agent_instance_key: agent_key.clone(),
    };
    let mut items = Vec::new();
    let pending = models::AgentInstanceHistoryCommitStatusFilterProperty::AgentInstanceHistoryCommitStatusEnum(
            models::AgentInstanceHistoryCommitStatusEnum::Pending);
    let pending_query = Some(models::AgentInstanceHistorySearchQuery {
        page: None,
        sort: None,
        filter: Some(models::AgentInstanceHistoryFilter {
            commit_status: Some(pending.clone()),
            ..models::AgentInstanceHistoryFilter::new()
        }),
    });
    for _ in 0..200 {
        let HResp::Status200_TheAgentInstanceHistorySearchResult(hr) = srv
            .search_agent_instance_history_impl(&hp, &pending_query)
            .await
            .expect("history search")
        else {
            panic!("expected a 200 history search result");
        };
        if hr.items.len() >= 3 {
            items = hr.items;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(
        items.len(),
        3,
        "history-search includes the pending configuration and message turns"
    );
    assert_eq!(
        items.remove(0).role,
        models::AgentInstanceHistoryRoleEnum::Configuration
    );
    assert_eq!(items[0].history_item_id, "h1");
    assert_eq!(items[0].role, models::AgentInstanceHistoryRoleEnum::User);
    assert!(
        matches!(items[0].metrics, types::Nullable::Null),
        "non-ASSISTANT (USER) history items carry null metrics, not zeroed metrics"
    );
    assert!(
        matches!(
            items[1].role,
            models::AgentInstanceHistoryRoleEnum::Assistant
        ) && matches!(items[1].metrics, types::Nullable::Null),
        "omitted ASSISTANT metrics stay null rather than becoming fabricated zeroes"
    );
    assert_eq!(
        items[0].commit_status,
        models::AgentInstanceHistoryCommitStatusEnum::Pending,
        "the worker's history remains PENDING while its job is active"
    );
    assert!(
        matches!(
            items[1].content[0],
            models::AgentInstanceMessageContent::AgentInstanceTextContent(_)
        ),
        "content round-trips the 8.10 TEXT contentType"
    );
    assert_eq!(items[1].job_key, job.job_key);
    assert_eq!(items[1].job_lease_token, job_lease);
    assert_eq!(
        items[1].job_lease.as_deref(),
        Some(job_lease.as_str()),
        "the deprecation-window dual-emit echoes the legacy jobLease too (#1283)"
    );
    for (field, value, expected_count) in [
        ("historyItemKey", items[0].history_item_key.0.clone(), 1),
        ("elementInstanceKey", element_instance_key.clone(), 3),
        ("jobKey", job.job_key.0.clone(), 3),
    ] {
        for (value, count) in [(value, expected_count), ("7788990011".into(), 0)] {
            let query = serde_json::from_value(serde_json::json!({
                "filter": {"commitStatus":"PENDING", field:{"$eq":value}}
            }))
            .unwrap();
            let HResp::Status200_TheAgentInstanceHistorySearchResult(found) = srv
                .search_agent_instance_history_impl(&hp, &Some(query))
                .await
                .unwrap()
            else {
                panic!("expected keyed history filter");
            };
            assert_eq!(found.items.len(), count, "{field} must constrain history");
        }
    }

    // --- Validation & filter behaviour (review-convergence coverage) ---

    // Malformed keys are 400 InvalidData (not 404), per the OpenAPI contract.
    let bad_get = models::GetAgentInstancePathParams {
        agent_instance_key: "not-a-key".to_string(),
    };
    assert!(
        matches!(
            srv.get_agent_instance_impl(&bad_get).await.unwrap(),
            GResp::Status400_TheProvidedDataIsNotValid(_)
        ),
        "GET with a malformed agentInstanceKey is 400"
    );
    let bad_create = models::AgentInstanceCreationRequest {
        element_instance_key: models::ElementInstanceKey("not-a-key".to_string()),
        ..create_body.clone()
    };
    assert!(
        matches!(
            srv.create_agent_instance_impl(&bad_create).await.unwrap(),
            CResp::Status400_TheProvidedDataIsNotValid(_)
        ),
        "POST create with a malformed elementInstanceKey is 400"
    );
    let bad_patch_path = models::UpdateAgentInstancePathParams {
        agent_instance_key: "not-a-key".to_string(),
    };
    let patch_body = update_request();
    assert!(
        matches!(
            srv.update_agent_instance_impl(&bad_patch_path, &patch_body)
                .await
                .unwrap(),
            UResp::Status400_TheProvidedDataIsNotValid(_)
        ),
        "PATCH with a malformed agentInstanceKey is 400"
    );
    let bad_hist_path = models::SearchAgentInstanceHistoryPathParams {
        agent_instance_key: "not-a-key".to_string(),
    };
    assert!(
        matches!(
            srv.search_agent_instance_history_impl(&bad_hist_path, &None)
                .await
                .unwrap(),
            HResp::Status400_TheProvidedDataIsNotValid(_)
        ),
        "history-search with a malformed agentInstanceKey is 400"
    );

    // A present-but-unparsable jobKey is rejected (not coerced to 0).
    let mut bad_job = update_request();
    bad_job.job_key = models::JobKey("not-a-number".to_string());
    assert!(
        matches!(
            srv.update_agent_instance_impl(&up, &bad_job).await.unwrap(),
            UResp::Status400_TheProvidedDataIsNotValid(_)
        ),
        "PATCH with a malformed jobKey is 400, not a silent 0"
    );

    // Exclusion predicates are evaluated rather than rejected or ignored.
    let unsupported_commit = models::AgentInstanceHistoryFilter {
            commit_status: Some(
                models::AgentInstanceHistoryCommitStatusFilterProperty::AdvancedAgentInstanceHistoryCommitStatusFilter(
                    models::AdvancedAgentInstanceHistoryCommitStatusFilter {
                        dollar_eq: None,
                        dollar_neq: Some(models::AgentInstanceHistoryCommitStatusEnum::Committed),
                        dollar_exists: None,
                        dollar_in: None,
                    },
                ),
            ),
            ..models::AgentInstanceHistoryFilter::new()
        };
    let unsupported_query = Some(models::AgentInstanceHistorySearchQuery {
        page: None,
        sort: None,
        filter: Some(unsupported_commit),
    });
    let HResp::Status200_TheAgentInstanceHistorySearchResult(excluded) = srv
        .search_agent_instance_history_impl(&hp, &unsupported_query)
        .await
        .unwrap()
    else {
        panic!("expected exclusion filter result");
    };
    assert_eq!(excluded.items.len(), 3);
    assert!(
        excluded
            .items
            .iter()
            .all(|item| item.commit_status
                != models::AgentInstanceHistoryCommitStatusEnum::Committed)
    );

    // An explicit empty inclusion set (`$in: []`) matches nothing — it must
    // NOT silently fall back to the COMMITTED-only default and return rows.
    let empty_in_commit = models::AgentInstanceHistoryFilter {
            commit_status: Some(
                models::AgentInstanceHistoryCommitStatusFilterProperty::AdvancedAgentInstanceHistoryCommitStatusFilter(
                    models::AdvancedAgentInstanceHistoryCommitStatusFilter {
                        dollar_eq: None,
                        dollar_neq: None,
                        dollar_exists: None,
                        dollar_in: Some(vec![]),
                    },
                ),
            ),
            ..models::AgentInstanceHistoryFilter::new()
        };
    let empty_in_query = Some(models::AgentInstanceHistorySearchQuery {
        page: None,
        sort: None,
        filter: Some(empty_in_commit),
    });
    let HResp::Status200_TheAgentInstanceHistorySearchResult(empty_in_result) = srv
        .search_agent_instance_history_impl(&hp, &empty_in_query)
        .await
        .unwrap()
    else {
        panic!("expected a 200 history search result");
    };
    assert!(
        empty_in_result.items.is_empty(),
        "commitStatus $in: [] must match nothing, not fall back to the COMMITTED default"
    );

    // producedAt filter is honoured, not silently ignored (defect class:
    // a filter declared in the contract must narrow results). A $gt far in
    // the future matches nothing; a $lte far in the future matches every
    // committed turn. If producedAt were a no-op, the $gt query would still
    // return the two committed rows and fail this assertion.
    let far_future = chrono::DateTime::from_timestamp_millis(32_503_680_000_000).unwrap();
    let produced_after_future = models::AgentInstanceHistoryFilter {
        commit_status: Some(pending.clone()),
        produced_at: Some(models::DateTimeFilterProperty::AdvancedDateTimeFilter(
            models::AdvancedDateTimeFilter {
                dollar_gt: Some(far_future),
                ..models::AdvancedDateTimeFilter::new()
            },
        )),
        ..models::AgentInstanceHistoryFilter::new()
    };
    let HResp::Status200_TheAgentInstanceHistorySearchResult(produced_future_result) = srv
        .search_agent_instance_history_impl(
            &hp,
            &Some(models::AgentInstanceHistorySearchQuery {
                page: None,
                sort: None,
                filter: Some(produced_after_future),
            }),
        )
        .await
        .unwrap()
    else {
        panic!("expected a 200 history search result");
    };
    assert!(
        produced_future_result.items.is_empty(),
        "producedAt $gt (far future) matches nothing — the filter must not be ignored"
    );
    let produced_before_future = models::AgentInstanceHistoryFilter {
        commit_status: Some(pending),
        produced_at: Some(models::DateTimeFilterProperty::AdvancedDateTimeFilter(
            models::AdvancedDateTimeFilter {
                dollar_lte: Some(far_future),
                ..models::AdvancedDateTimeFilter::new()
            },
        )),
        ..models::AgentInstanceHistoryFilter::new()
    };
    let HResp::Status200_TheAgentInstanceHistorySearchResult(produced_all_result) = srv
        .search_agent_instance_history_impl(
            &hp,
            &Some(models::AgentInstanceHistorySearchQuery {
                page: None,
                sort: None,
                filter: Some(produced_before_future),
            }),
        )
        .await
        .unwrap()
    else {
        panic!("expected a 200 history search result");
    };
    assert_eq!(
        produced_all_result.items.len(),
        3,
        "producedAt $lte (far future) matches every pending turn"
    );

    // Search now honours the previously-ignored filters: processDefinitionId,
    // processDefinitionVersion and elementInstanceKeys all narrow to the one
    // instance, and a non-matching value excludes it.
    let filter_by_pd_id = models::AgentInstanceFilter {
        process_definition_id: Some(models::StringFilterProperty::String(
            "agent-proc".to_string(),
        )),
        element_instance_keys: Some(vec![
            models::ElementInstanceKeyFilterProperty::ElementInstanceKey(
                models::ElementInstanceKey(element_instance_key.clone()),
            ),
        ]),
        ..models::AgentInstanceFilter::new()
    };
    // `elementInstanceKeys` is not a query-layer field, so this search runs
    // the fallback pipeline, which must record the route's metrics too (#3895).
    let route = "searchAgentInstances";
    let (scanned_before, returned_before, queries_before) =
        crate::metrics::search_query_totals(route);
    let SResp::Status200_TheAgentInstanceSearchResult(pd_sr) = srv
        .search_agent_instances_impl(&Some(models::AgentInstanceSearchQuery {
            page: None,
            sort: None,
            filter: Some(filter_by_pd_id),
        }))
        .await
        .unwrap()
    else {
        panic!("expected a 200 search result");
    };
    let (scanned_after, returned_after, queries_after) = crate::metrics::search_query_totals(route);
    assert!(
        queries_after > queries_before,
        "the fallback search is observed"
    );
    assert!(
        returned_after - returned_before >= pd_sr.items.len() as u64,
        "its returned rows are recorded"
    );
    assert!(
        scanned_after - scanned_before >= pd_sr.items.len() as u64,
        "its scanned rows are recorded"
    );
    assert_eq!(
        pd_sr.items.len(),
        1,
        "processDefinitionId + elementInstanceKeys filters match the instance"
    );
    let filter_no_match = models::AgentInstanceFilter {
        process_definition_id: Some(models::StringFilterProperty::String(
            "other-proc".to_string(),
        )),
        ..models::AgentInstanceFilter::new()
    };
    let SResp::Status200_TheAgentInstanceSearchResult(none_sr) = srv
        .search_agent_instances_impl(&Some(models::AgentInstanceSearchQuery {
            page: None,
            sort: None,
            filter: Some(filter_no_match),
        }))
        .await
        .unwrap()
    else {
        panic!("expected a 200 search result");
    };
    assert!(
        none_sr.items.is_empty(),
        "a non-matching processDefinitionId excludes the instance (filter is not ignored)"
    );

    // Tools are updated only by configuration history, with [] clearing them.
    let mut set_tools = update_request();
    let mut tools_history = models::AgentInstanceHistoryItem::new(
        "set-tools".into(),
        1,
        models::AgentInstanceHistoryRoleEnum::Configuration,
        vec![],
        epoch(),
    );
    tools_history.tools = Some(types::Nullable::Present(vec![models::AgentTool::new(
        "search".to_string(),
        types::Nullable::Null,
        types::Nullable::Null,
    )]));
    set_tools.history = Some(types::Nullable::Present(vec![tools_history.clone()]));
    assert!(
        matches!(
            srv.update_agent_instance_impl(&up, &set_tools)
                .await
                .expect("set tools"),
            UResp::Status200_TheAgentInstanceWasUpdatedSuccessfully(_)
        ),
        "setting tools succeeds"
    );
    let mut has_tool = false;
    for _ in 0..200 {
        let HResp::Status200_TheAgentInstanceHistorySearchResult(history) = srv
            .search_agent_instance_history_impl(&hp, &pending_query)
            .await
            .unwrap()
        else {
            panic!("expected 200");
        };
        if history
            .items
            .iter()
            .any(|item| item.history_item_id == "set-tools" && item.tools.len() == 1)
        {
            has_tool = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        has_tool,
        "the tool set was stored in pending configuration history"
    );
    let GResp::Status200_TheAgentInstanceIsSuccessfullyReturned(before_commit) =
        srv.get_agent_instance_impl(&gp).await.unwrap()
    else {
        panic!("expected agent result");
    };
    assert!(
        before_commit.tools.is_empty(),
        "pending configuration must not update committed tools"
    );

    let mut clear_tools = update_request();
    tools_history.history_item_id = "clear-tools".into();
    tools_history.provider = Some("updated-provider".into());
    tools_history.tools = Some(types::Nullable::Present(vec![]));
    clear_tools.history = Some(types::Nullable::Present(vec![tools_history]));
    assert!(
        matches!(
            srv.update_agent_instance_impl(&up, &clear_tools)
                .await
                .expect("clear tools"),
            UResp::Status200_TheAgentInstanceWasUpdatedSuccessfully(_)
        ),
        "clearing tools succeeds"
    );
    let HResp::Status200_TheAgentInstanceHistorySearchResult(before_completion) = srv
        .search_agent_instance_history_impl(&hp, &None)
        .await
        .unwrap()
    else {
        panic!("expected history result");
    };
    assert!(
        before_completion.items.is_empty(),
        "the default query excludes pending history"
    );
    srv.complete_job_for_stream_with_lease(
        job.job_key.0.parse().unwrap(),
        Some(job_lease),
        Default::default(),
        None,
        None,
        None,
    )
    .await
    .unwrap()
    .1
    .wait()
    .await;
    let mut committed = false;
    for _ in 0..200 {
        let HResp::Status200_TheAgentInstanceHistorySearchResult(history) = srv
            .search_agent_instance_history_impl(&hp, &None)
            .await
            .unwrap()
        else {
            panic!("expected history result");
        };
        if history.items.len() == 5 {
            assert!(history.items.iter().all(|item| item.commit_status
                == models::AgentInstanceHistoryCommitStatusEnum::Committed));
            committed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(committed, "job completion commits the lease's history");
    let GResp::Status200_TheAgentInstanceIsSuccessfullyReturned(after_commit) =
        srv.get_agent_instance_impl(&gp).await.unwrap()
    else {
        panic!("expected agent result");
    };
    assert_eq!(after_commit.definition.provider, "updated-provider");
    assert!(
        after_commit.tools.is_empty(),
        "committed configuration preserves explicit tools clearing"
    );
}

/// The `AgentInstanceResult` mapper must propagate the projected
/// `process_definition_version_tag` and the full `element_instance_keys` set
/// (not a hardcoded null / the owning key alone).
#[test]
fn agent_instance_result_maps_version_tag_and_all_element_keys() {
    fn row(tag: Option<&str>) -> readstore::AgentInstanceRow {
        readstore::AgentInstanceRow {
            agent_instance_key: 11,
            agent_definition_key: 7,
            element_instance_key: 1011,
            element_id: "agent".to_string(),
            process_instance_key: 42,
            root_process_instance_key: 42,
            process_definition_key: 99,
            process_definition_id: "proc".to_string(),
            process_definition_version: 3,
            tenant_id: "<default>".to_string(),
            status: agent_model::AgentInstanceStatus::Thinking,
            agent_type: "aiAgentTask".to_string(),
            model: Some("gpt".to_string()),
            provider: Some("openai".to_string()),
            system_prompt: Some(vec![agent_content_from(&text_content("be helpful"))]),
            max_tokens: 1000,
            max_model_calls: 10,
            max_tool_calls: 10,
            input_tokens: 1,
            output_tokens: 2,
            reasoning_token_count: 0,
            cache_creation_token_count: 0,
            cache_read_token_count: 0,
            model_calls: 1,
            tool_calls: 0,
            job_key: 0,
            job_lease: String::new(),
            tools_json: "[]".to_string(),
            creation_date_ms: 100,
            last_updated_date_ms: 200,
            completion_date_ms: None,
            process_definition_version_tag: tag.map(str::to_string),
            element_instance_keys: vec![1011, 2011, 3011],
        }
    }

    let tagged = agent_instance_result(&row(Some("v1.2.3"))).unwrap();
    for (field, value) in [
        ("agentDefinitionKey", "7"),
        ("rootProcessInstanceKey", "42"),
    ] {
        for (value, expected) in [(value, true), ("998877", false)] {
            let filter = serde_json::from_value(serde_json::json!({field:{"$eq":value}})).unwrap();
            assert_eq!(
                match_agent_instance_filter(&row(None), &filter),
                expected,
                "{field} must constrain agent instances"
            );
        }
    }
    assert!(
        matches!(&tagged.process_definition_version_tag, types::Nullable::Present(t) if t == "v1.2.3"),
        "a projected version tag surfaces in the result, not a hardcoded null"
    );
    assert_eq!(
        tagged.element_instance_keys,
        vec!["1011".to_string(), "2011".to_string(), "3011".to_string()],
        "every associated element instance key is reported, not just the owner"
    );

    let untagged = agent_instance_result(&row(None)).unwrap();
    assert!(
        matches!(
            untagged.process_definition_version_tag,
            types::Nullable::Null
        ),
        "an absent version tag maps to null"
    );
}

/// Defect class: rust-axum seeds a discriminated-`oneOf` member's tag with
/// its *schema name* (`AgentInstanceTextContent`, `JobWaitStateDetails`)
/// instead of the discriminator *mapping key* (`TEXT`, `JOB`) and forces it
/// onto the wire via `serialize_with`. Typed round-trips cannot see this, so
/// assert the serialized tag of members built through the generated `new()`.
#[test]
fn discriminated_union_members_serialize_their_mapping_key() {
    let tag = |v: serde_json::Value, prop: &str| v[prop].as_str().unwrap().to_string();
    let text = models::AgentInstanceMessageContent::AgentInstanceTextContent(
        models::AgentInstanceTextContent::new("hi".into()),
    );
    assert_eq!(
        tag(serde_json::to_value(&text).unwrap(), "contentType"),
        "TEXT"
    );
    let job: models::WaitStateDetails = models::JobWaitStateDetails::new(
        models::JobKey("1".into()),
        "t".into(),
        models::JobKindEnum::BpmnElement,
        types::Nullable::Null,
        types::Nullable::Present(1),
    )
    .into();
    assert_eq!(
        tag(serde_json::to_value(&job).unwrap(), "waitStateType"),
        "JOB"
    );
    let msg: models::WaitStateDetails =
        models::MessageWaitStateDetails::new("m".into(), types::Nullable::Null).into();
    assert_eq!(
        tag(serde_json::to_value(&msg).unwrap(), "waitStateType"),
        "MESSAGE"
    );
    let task: models::WaitStateDetails = models::UserTaskWaitStateDetails::new(
        models::UserTaskKey("2".into()),
        types::Nullable::Null,
    )
    .into();
    assert_eq!(
        tag(serde_json::to_value(&task).unwrap(), "waitStateType"),
        "USER_TASK"
    );
    // And the wire form deserializes back to the same member.
    let back: models::WaitStateDetails =
        serde_json::from_value(serde_json::to_value(&job).unwrap()).unwrap();
    assert_eq!(back, job);
}

#[test]
fn agent_content_union_roundtrips_without_string_encoding() {
    for value in [
        serde_json::json!({"contentType":"TEXT","text":"[{\"looks\":\"like JSON\"}]"}),
        serde_json::json!({"contentType":"OBJECT","object":{"nested":[1,2],"ok":true}}),
        serde_json::json!({"contentType":"DOCUMENT","documentReference":{
            "camunda.document.type":"camunda","storeId":"store","documentId":"doc",
            "contentHash":null,"metadata":{
                "contentType":"application/json","fileName":"document.json","size":12,
                "expiresAt":null,"processDefinitionId":null,"processInstanceKey":null,
                "customProperties":{}
            }
        }}),
    ] {
        let input: models::AgentInstanceMessageContent = serde_json::from_value(value).unwrap();
        let core = agent_content_from(&input);
        assert_eq!(agent_message_content(&core).unwrap(), input);
        assert_eq!(agent_system_prompt(&Some(vec![core])).unwrap(), vec![input]);
    }
}

#[test]
fn agent_history_requires_nonblank_ids_and_positive_int32_iterations() {
    let mut item = models::AgentInstanceHistoryItem::new(
        "id".into(),
        1,
        models::AgentInstanceHistoryRoleEnum::User,
        vec![],
        epoch(),
    );
    assert!(validate_agent_history(&[item.clone()]).is_ok());
    for iteration in [0, i32::MAX as u32 + 1, u32::MAX] {
        item.loop_iteration = iteration;
        assert!(validate_agent_history(&[item.clone()]).is_err());
    }
    item.loop_iteration = 1;
    item.history_item_id = " \n".into();
    assert!(validate_agent_history(&[item]).is_err());
}

#[test]
fn agent_history_metrics_preserve_outer_and_counter_nulls() {
    let mut item = models::AgentInstanceHistoryItem::new(
        "metrics".into(),
        1,
        models::AgentInstanceHistoryRoleEnum::Assistant,
        vec![],
        epoch(),
    );
    assert!(agent_history_turn_from(&item, 1, "").metrics.is_none());
    item.metrics = Some(types::Nullable::Null);
    assert!(agent_history_turn_from(&item, 1, "").metrics.is_none());
    // Every 8.10 per-turn counter survives request → engine → result; an
    // absent (`None`) or explicit-null counter both read back as null.
    let metrics = models::AgentInstanceHistoryItemMetricsRequest {
        input_tokens: Some(types::Nullable::Null),
        output_tokens: Some(types::Nullable::Present(0)),
        reasoning_token_count: Some(types::Nullable::Present(7)),
        cache_creation_token_count: Some(types::Nullable::Present(11)),
        cache_read_token_count: Some(types::Nullable::Present(13)),
        duration_ms: None,
    };
    item.metrics = Some(types::Nullable::Present(metrics));
    let mapped = agent_history_turn_from(&item, 1, "").metrics.unwrap();
    assert_eq!(
        agent_history_metrics_result(&mapped),
        models::AgentInstanceHistoryItemMetrics {
            input_tokens: types::Nullable::Null,
            output_tokens: types::Nullable::Present(0),
            reasoning_token_count: types::Nullable::Present(7),
            cache_creation_token_count: types::Nullable::Present(11),
            cache_read_token_count: types::Nullable::Present(13),
            duration_ms: types::Nullable::Null,
        }
    );
}

/// Runs `search` with a `parentProcessInstanceKey` filter, returning the keys.
async fn children_of(server: &ServerImpl, parent: Key) -> Vec<String> {
    use apis::process_instance::SearchProcessInstancesResponse as Resp;
    let filter = models::ProcessInstanceFilter {
        parent_process_instance_key: Some(
            models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey(
                models::ProcessInstanceKey(parent.to_string()),
            ),
        ),
        ..models::ProcessInstanceFilter::new()
    };
    let body = Some(models::ProcessInstanceSearchQuery {
        page: None,
        sort: None,
        filter: Some(filter),
    });
    let Resp::Status200_TheProcessInstanceSearchResult(result) = server
        .search_process_instances_impl(&body)
        .await
        .expect("search returns")
    else {
        panic!("expected a 200 search result");
    };
    let mut keys: Vec<String> = result
        .items
        .into_iter()
        .map(|i| i.process_instance_key.0)
        .collect();
    keys.sort();
    keys
}

/// The element instances belonging to one process instance.
async fn elements_of(server: &ServerImpl, pi_key: Key) -> Vec<models::ElementInstanceResult> {
    use apis::element_instance::SearchElementInstancesResponse as Resp;
    let filter = models::ElementInstanceFilter {
        process_instance_key: Some(models::ProcessInstanceKey(pi_key.to_string())),
        ..models::ElementInstanceFilter::new()
    };
    let query = models::ElementInstanceSearchQuery {
        page: None,
        sort: None,
        filter: Some(filter),
    };
    let Resp::Status200_TheElementInstanceSearchResult(result) = server
        .search_element_instances_impl(&Some(query))
        .await
        .expect("search returns")
    else {
        panic!("expected a 200 search result");
    };
    result.items
}

/// Runs `search` filtered by `parentElementInstanceKey`, returning the keys —
/// the second hierarchy matcher (a bare element-instance key enumerates the
/// children spawned by that specific call-activity element instance).
async fn children_by_element_of(
    server: &ServerImpl,
    parent_ei: &models::ElementInstanceKey,
) -> Vec<String> {
    use apis::process_instance::SearchProcessInstancesResponse as Resp;
    let filter = models::ProcessInstanceFilter {
        parent_element_instance_key: Some(
            models::ElementInstanceKeyFilterProperty::ElementInstanceKey(parent_ei.clone()),
        ),
        ..models::ProcessInstanceFilter::new()
    };
    let body = Some(models::ProcessInstanceSearchQuery {
        page: None,
        sort: None,
        filter: Some(filter),
    });
    let Resp::Status200_TheProcessInstanceSearchResult(result) = server
        .search_process_instances_impl(&body)
        .await
        .expect("search returns")
    else {
        panic!("expected a 200 search result");
    };
    let mut keys: Vec<String> = result
        .items
        .into_iter()
        .map(|i| i.process_instance_key.0)
        .collect();
    keys.sort();
    keys
}

/// Runs `search` for top-level instances only (`parentProcessInstanceKey`
/// `$exists: false`), returning the process-definition ids. A top-level
/// instance carries no parent linkage, so this must match it while excluding
/// every call-activity child.
async fn top_level_definition_ids(server: &ServerImpl) -> Vec<String> {
    use apis::process_instance::SearchProcessInstancesResponse as Resp;
    let filter = models::ProcessInstanceFilter {
        parent_process_instance_key: Some(
            models::ProcessInstanceKeyFilterProperty::AdvancedProcessInstanceKeyFilter(
                models::AdvancedProcessInstanceKeyFilter {
                    dollar_exists: Some(false),
                    ..models::AdvancedProcessInstanceKeyFilter::new()
                },
            ),
        ),
        ..models::ProcessInstanceFilter::new()
    };
    let body = Some(models::ProcessInstanceSearchQuery {
        page: None,
        sort: None,
        filter: Some(filter),
    });
    let Resp::Status200_TheProcessInstanceSearchResult(result) = server
        .search_process_instances_impl(&body)
        .await
        .expect("search returns")
    else {
        panic!("expected a 200 search result");
    };
    let mut ids: Vec<String> = result
        .items
        .into_iter()
        .map(|i| i.process_definition_id)
        .collect();
    ids.sort();
    ids
}

/// Polls the wait-state search (optionally filtered by `rootProcessInstanceKey`)
/// until at least `want` items are projected, returning them.
async fn wait_states_until(
    server: &ServerImpl,
    root_filter: Option<Key>,
    want: usize,
) -> Vec<models::ElementInstanceWaitStateResult> {
    use apis::element_instance::SearchElementInstanceWaitStatesResponse as Resp;
    let filter = root_filter.map(|root| models::ElementInstanceWaitStateFilter {
        root_process_instance_key: Some(
            models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey(
                models::ProcessInstanceKey(root.to_string()),
            ),
        ),
        ..models::ElementInstanceWaitStateFilter::new()
    });
    for _ in 0..200 {
        let resp = server
            .search_element_instance_wait_states_impl(&Some(
                models::ElementInstanceWaitStateQuery {
                    sort: None,
                    page: None,
                    filter: filter.clone(),
                },
            ))
            .await
            .expect("wait-state search returns");
        let Resp::Status200_TheElementInstanceWaitStateSearchResult(result) = resp else {
            panic!("expected a 200 wait-state result");
        };
        if result.items.len() >= want {
            return result.items;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("wait-state search never projected {want} items");
}

fn get_by_id<'a>(
    items: &'a [models::ProcessInstanceResult],
    process_id: &str,
) -> &'a models::ProcessInstanceResult {
    items
        .iter()
        .find(|i| i.process_definition_id == process_id)
        .unwrap_or_else(|| panic!("no instance of {process_id} projected"))
}

#[tokio::test]
async fn nested_call_activity_chain_surfaces_parent_and_root_keys() {
    let server = ServerImpl::default();
    // ca-top --c1--> ca-middle --m--> ca-leaf (parks on a job).
    deploy(
        &server,
        vec![
            parking_process("ca-leaf", "work"),
            calling_process("ca-middle", "m", "ca-leaf"),
            calling_process("ca-top", "c1", "ca-middle"),
        ],
    )
    .await;

    let (top_key, _) = server
        .create_for_stream(
            Some("ca-top".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("create ca-top");

    // The run spawns two native child instances (middle, leaf); poll until
    // all three are projected.
    let items = search_until(&server, 3).await;
    let top = get_by_id(&items, "ca-top");
    let middle = get_by_id(&items, "ca-middle");
    let leaf = get_by_id(&items, "ca-leaf");

    let top_key_s = top_key.to_string();
    let middle_key: Key = middle.process_instance_key.0.parse().unwrap();

    // Top-level instance: no parent, self-rooted (no-regression guard).
    assert_eq!(top.process_instance_key.0, top_key_s);
    assert_eq!(top.parent_process_instance_key, types::Nullable::Null);
    assert_eq!(top.parent_element_instance_key, types::Nullable::Null);
    assert_eq!(
        top.root_process_instance_key,
        types::Nullable::Present(models::ProcessInstanceKey(top_key_s.clone()))
    );

    // Direct child: parent = top, parentElementInstanceKey = top's `c1`
    // call-activity element instance, root = top.
    assert_eq!(
        middle.parent_process_instance_key,
        types::Nullable::Present(models::ProcessInstanceKey(top_key_s.clone()))
    );
    let top_c1 = elements_of(&server, top_key)
        .await
        .into_iter()
        .find(|e| e.element_id == "c1")
        .expect("top's c1 call-activity element instance");
    assert_eq!(
        middle.parent_element_instance_key,
        types::Nullable::Present(top_c1.element_instance_key.clone())
    );
    assert_eq!(
        middle.root_process_instance_key,
        types::Nullable::Present(models::ProcessInstanceKey(top_key_s.clone()))
    );

    // Grandchild (nested): parent = middle, but root is still the top-level
    // ancestor — not each level's own key.
    assert_eq!(
        leaf.parent_process_instance_key,
        types::Nullable::Present(models::ProcessInstanceKey(middle_key.to_string()))
    );
    let middle_m = elements_of(&server, middle_key)
        .await
        .into_iter()
        .find(|e| e.element_id == "m")
        .expect("middle's m call-activity element instance");
    assert_eq!(
        leaf.parent_element_instance_key,
        types::Nullable::Present(middle_m.element_instance_key.clone())
    );
    assert_eq!(
        leaf.root_process_instance_key,
        types::Nullable::Present(models::ProcessInstanceKey(top_key_s.clone())),
        "a nested descendant roots to the top-level instance, not its own key"
    );

    // GET by key returns the same parent/root keys as search.
    let got = {
        let path = models::GetProcessInstancePathParams {
            process_instance_key: leaf.process_instance_key.0.clone(),
        };
        use apis::process_instance::GetProcessInstanceResponse as GetResp;
        let GetResp::Status200_TheProcessInstanceIsSuccessfullyReturned(r) = server
            .get_process_instance_impl(&path)
            .await
            .expect("get returns")
        else {
            panic!("expected a 200 get result");
        };
        r
    };
    assert_eq!(
        got.parent_process_instance_key,
        leaf.parent_process_instance_key
    );
    assert_eq!(
        got.parent_element_instance_key,
        leaf.parent_element_instance_key
    );
    assert_eq!(
        got.root_process_instance_key,
        leaf.root_process_instance_key
    );

    // The console's instance detail reads the same relations by key (#4311):
    // the direct child only, and only the instance's own jobs.
    #[cfg(feature = "console")]
    {
        let leaf_key = leaf.process_instance_key.0.clone();
        for (key, child, jobs) in [
            (top_key_s.clone(), Some(middle_key.to_string()), 0),
            (middle_key.to_string(), Some(leaf_key.clone()), 0),
            (leaf_key, None, 1),
        ] {
            let Ok(Some(detail)) = nano_server_console::instance_detail(&server, &key).await else {
                panic!("instance {key} has a detail");
            };
            let detail = serde_json::to_value(detail).expect("detail serializes");
            let called = detail["called_instances"].as_array().expect("children");
            assert_eq!(called.len(), usize::from(child.is_some()), "{detail}");
            if let Some(child) = child {
                assert!(called[0].to_string().contains(&child), "{detail}");
            }
            assert_eq!(detail["jobs"].as_array().map(Vec::len), Some(jobs));
            assert_eq!(detail["incidents"].as_array().map(Vec::len), Some(0));
        }
    }

    // Filter parity: a search filtered by parentProcessInstanceKey enumerates
    // exactly the direct children — one level, not the whole subtree.
    assert_eq!(
        children_of(&server, top_key).await,
        vec![middle_key.to_string()]
    );
    assert_eq!(
        children_of(&server, middle_key).await,
        vec![leaf.process_instance_key.0.clone()]
    );

    // Second matcher parity: filtering by parentElementInstanceKey enumerates
    // the children spawned by that specific call-activity element instance.
    assert_eq!(
        children_by_element_of(&server, &top_c1.element_instance_key).await,
        vec![middle_key.to_string()],
        "top's c1 element instance spawned exactly the middle child"
    );
    assert_eq!(
        children_by_element_of(&server, &middle_m.element_instance_key).await,
        vec![leaf.process_instance_key.0.clone()],
        "middle's m element instance spawned exactly the leaf child"
    );

    // `$exists: false` on parentProcessInstanceKey selects only the top-level
    // instance — the call-activity children carry a parent and are excluded.
    assert_eq!(
        top_level_definition_ids(&server).await,
        vec!["ca-top".to_string()],
        "only the top-level instance has no parent linkage"
    );

    // Wait-state projection + filter parity: the leaf parks on its `work` job,
    // and that wait state must report the top-level root (not the leaf), on
    // both the unfiltered projection and a search filtered by that root.
    let all_waits = wait_states_until(&server, None, 1).await;
    let leaf_wait = all_waits
        .iter()
        .find(|w| w.process_instance_key.0 == leaf.process_instance_key.0)
        .expect("leaf's parked job is a projected wait state");
    assert_eq!(
        leaf_wait.root_process_instance_key,
        types::Nullable::Present(models::ProcessInstanceKey(top_key_s.clone())),
        "the leaf's wait state roots to the top-level instance"
    );
    let rooted_at_top = wait_states_until(&server, Some(top_key), 1).await;
    assert!(
        rooted_at_top
            .iter()
            .any(|w| w.process_instance_key.0 == leaf.process_instance_key.0),
        "filtering wait states by the top-level root includes the leaf's job"
    );

    // The wait-states route records its per-route metrics (#3830): one more
    // search adds a query, at least its returned rows, and the rows it read.
    let route = "searchElementInstanceWaitStates";
    let (scanned_before, returned_before, queries_before) =
        crate::metrics::search_query_totals(route);
    let once = wait_states_until(&server, None, 1).await;
    let (scanned_after, returned_after, queries_after) = crate::metrics::search_query_totals(route);
    assert!(queries_after > queries_before, "the search is observed");
    assert!(
        returned_after - returned_before >= once.len() as u64,
        "its returned rows are recorded"
    );
    assert!(
        scanned_after - scanned_before >= once.len() as u64,
        "its scanned rows are recorded"
    );

    // Element instances under the leaf child report the true root, not the
    // leaf's own instance key.
    let leaf_key: Key = leaf.process_instance_key.0.parse().unwrap();
    let leaf_elements = elements_of(&server, leaf_key).await;
    assert!(!leaf_elements.is_empty(), "leaf has projected elements");
    for e in &leaf_elements {
        assert_eq!(
            e.root_process_instance_key,
            types::Nullable::Present(models::ProcessInstanceKey(top_key_s.clone())),
            "element {} under the leaf child roots to the top-level instance",
            e.element_id
        );
        assert_eq!(e.process_instance_key.0, leaf_key.to_string());
    }
}

#[tokio::test]
async fn single_track_instance_self_roots_with_no_parent() {
    // No-regression guard: an ordinary (non-call-activity) instance carries
    // null parent keys and roots to its own key, on both search and get, and
    // its elements self-root.
    let server = ServerImpl::default();
    deploy(&server, vec![parking_process("solo", "work")]).await;
    let (solo_key, _) = server
        .create_for_stream(Some("solo".into()), None, std::collections::BTreeMap::new())
        .await
        .expect("create solo");

    let items = search_until(&server, 1).await;
    let solo = get_by_id(&items, "solo");
    let solo_key_s = solo_key.to_string();
    assert_eq!(solo.parent_process_instance_key, types::Nullable::Null);
    assert_eq!(solo.parent_element_instance_key, types::Nullable::Null);
    assert_eq!(
        solo.root_process_instance_key,
        types::Nullable::Present(models::ProcessInstanceKey(solo_key_s.clone()))
    );

    // A parent filter naming this top-level instance has no children.
    assert!(children_of(&server, solo_key).await.is_empty());

    for e in elements_of(&server, solo_key).await {
        assert_eq!(
            e.root_process_instance_key,
            types::Nullable::Present(models::ProcessInstanceKey(solo_key_s.clone()))
        );
    }
}

/// Polls `search_user_tasks` (no filter) until a user task on `instance_key`
/// is projected, returning it.
async fn user_task_on_instance_until(
    server: &ServerImpl,
    instance_key: &str,
) -> models::UserTaskResult {
    use apis::user_task::SearchUserTasksResponse as Resp;
    for _ in 0..200 {
        let Resp::Status200_TheUserTaskSearchResult(result) = server
            .search_user_tasks_impl(&None)
            .await
            .expect("user-task search returns")
        else {
            panic!("expected a 200 user-task search result");
        };
        if let Some(t) = result
            .items
            .into_iter()
            .find(|t| t.process_instance_key.0 == instance_key)
        {
            return t;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("user task on instance {instance_key} never projected");
}

#[tokio::test]
async fn user_task_on_a_call_activity_child_surfaces_the_root_key() {
    // Issue #1095 (mirrors #977 for user tasks): a user task parked on a
    // call-activity child instance must carry the resolved
    // `rootProcessInstanceKey` (the top-level parent) on both the REST search
    // and get-by-key surfaces — never the old hard-coded null — while a
    // top-level task self-roots. This is the correlation
    // nanobpm/nano-workforce#646 needs to tie a child-cell escalation back to
    // its epic. Drives the real gateway handlers end-to-end against a live
    // engine run so the projection cannot silently regress.
    let server = ServerImpl::default();
    deploy(
        &server,
        vec![
            user_task_process("ut-child", "review"),
            calling_process("ut-parent", "c1", "ut-child"),
            user_task_process("ut-solo", "solo-review"),
        ],
    )
    .await;

    let (parent_key, _) = server
        .create_for_stream(
            Some("ut-parent".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("create ut-parent");
    let (solo_key, _) = server
        .create_for_stream(
            Some("ut-solo".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("create ut-solo");

    // ut-parent spawns the ut-child instance; ut-solo is standalone.
    let items = search_until(&server, 3).await;
    let child_key = get_by_id(&items, "ut-child").process_instance_key.0.clone();
    let parent_key_s = parent_key.to_string();
    let solo_key_s = solo_key.to_string();
    assert_ne!(child_key, parent_key_s, "child is a distinct instance");

    // The child-cell task roots to the top-level parent, not null.
    let child_task = user_task_on_instance_until(&server, &child_key).await;
    assert_eq!(child_task.element_id, "review");
    assert_eq!(child_task.process_instance_key.0, child_key);
    assert_eq!(
        child_task.root_process_instance_key,
        types::Nullable::Present(models::ProcessInstanceKey(parent_key_s.clone())),
        "a child-cell user task roots to the top-level parent, not null"
    );

    // No-regression guard: a top-level (self-rooted) task reports
    // rootProcessInstanceKey == processInstanceKey.
    let solo_task = user_task_on_instance_until(&server, &solo_key_s).await;
    assert_eq!(
        solo_task.root_process_instance_key,
        types::Nullable::Present(models::ProcessInstanceKey(solo_key_s.clone())),
        "a top-level user task roots to its own instance key, not null"
    );

    // GET by key agrees with search on the resolved root.
    let path = models::GetUserTaskPathParams {
        user_task_key: child_task.user_task_key.0.clone(),
    };
    use apis::user_task::GetUserTaskResponse as GetResp;
    let GetResp::Status200_TheUserTaskIsSuccessfullyReturned(got) =
        server.get_user_task_impl(&path).await.expect("get returns")
    else {
        panic!("expected a 200 get result");
    };
    assert_eq!(
        got.root_process_instance_key, child_task.root_process_instance_key,
        "GET by key resolves the same root as search"
    );
}

#[tokio::test]
async fn batch_matcher_honours_the_parent_process_instance_filter() {
    // The incident-resolution batch matcher (and the `search` surface) reuse
    // `ProcessInstanceFilter` and promise the *same* filter algebra as
    // search. A batch scoped to a parent's direct children must therefore
    // select exactly those children — not silently ignore the parent filter
    // and match every instance (issue #977 hierarchy parity). Cancellation is
    // the exception, covered separately below.
    let server = ServerImpl::default();
    deploy(
        &server,
        vec![
            parking_process("bm-child", "work"),
            calling_process("bm-parent", "c1", "bm-child"),
        ],
    )
    .await;
    let (parent_key, _) = server
        .create_for_stream(
            Some("bm-parent".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("create bm-parent");

    // Both the parent and its spawned child must be projected before matching.
    let items = search_until(&server, 2).await;
    let child_key = get_by_id(&items, "bm-child").process_instance_key.0.clone();

    // Scoped to the parent's children: exactly the child.
    let child_filter = models::ProcessInstanceFilter {
        parent_process_instance_key: Some(
            models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey(
                models::ProcessInstanceKey(parent_key.to_string()),
            ),
        ),
        ..models::ProcessInstanceFilter::new()
    };
    let matched =
        server.batch_matched_process_instances(&child_filter, BatchHierarchyPolicy::HonourFilters);
    assert_eq!(
        matched,
        vec![child_key.parse::<u64>().unwrap()],
        "the batch matcher selects exactly the parent's direct child"
    );

    // `$exists: false` selects only the top-level parent, never the child.
    let top_filter = models::ProcessInstanceFilter {
        parent_process_instance_key: Some(
            models::ProcessInstanceKeyFilterProperty::AdvancedProcessInstanceKeyFilter(
                models::AdvancedProcessInstanceKeyFilter {
                    dollar_exists: Some(false),
                    ..models::AdvancedProcessInstanceKeyFilter::new()
                },
            ),
        ),
        ..models::ProcessInstanceFilter::new()
    };
    let top_matched =
        server.batch_matched_process_instances(&top_filter, BatchHierarchyPolicy::HonourFilters);
    assert_eq!(
        top_matched,
        vec![parent_key],
        "the batch matcher selects only the top-level parent for $exists:false"
    );

    // Cancellation ignores the supplied `parentProcessInstanceKey` by contract
    // **and** targets only ACTIVE root instances (spec §371-375): the same
    // child-scoped filter must NOT scope to the child, and — crucially — must
    // NOT enqueue the active child either. Only the top-level (root) parent is
    // a legal cancellation target. (issue #977 review: cancellation must not
    // inherit the new hierarchy predicates nor cancel active call-activity
    // children.)
    let cancel_matched =
        server.batch_matched_process_instances(&child_filter, BatchHierarchyPolicy::RootOnly);
    assert_eq!(
        cancel_matched,
        vec![parent_key],
        "cancellation ignores the parent filter and targets only the root instance"
    );
}

#[tokio::test]
async fn batch_matcher_overrides_the_state_filter_to_active() {
    // Every process-instance batch operation is ACTIVE-only by contract:
    // cancellation (only ACTIVE root instances are cancellable,
    // spec §371-375) and incident-resolution (only ACTIVE instances can have
    // unresolved incidents, spec §416-418) both promise that "any given
    // filters for state … are ignored and overridden". A caller-supplied
    // `state` that is NOT active must therefore neither exclude the ACTIVE
    // instances (state is ignored) nor be honoured — the matcher enforces
    // ACTIVE regardless. Guards the class for cancellation AND
    // incident-resolution (both honour-hierarchy modes).
    let server = ServerImpl::default();
    deploy(&server, vec![parking_process("bm-state", "work")]).await;
    let (instance_key, _) = server
        .create_for_stream(
            Some("bm-state".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("create bm-state");
    search_until(&server, 1).await;

    // A non-ACTIVE state filter must not suppress the ACTIVE instance: the
    // matcher overrides `state` to ACTIVE and still selects it. (Before the
    // fix, `state: COMPLETED` was honoured and this returned empty.)
    let completed_filter = models::ProcessInstanceFilter {
        state: Some(
            models::ProcessInstanceStateFilterProperty::ProcessInstanceStateEnum(
                models::ProcessInstanceStateEnum::Completed,
            ),
        ),
        ..models::ProcessInstanceFilter::new()
    };
    for honour_hierarchy in [
        BatchHierarchyPolicy::HonourFilters,
        BatchHierarchyPolicy::RootOnly,
    ] {
        let matched = server.batch_matched_process_instances(&completed_filter, honour_hierarchy);
        assert_eq!(
            matched,
            vec![instance_key],
            "batch matcher overrides state to ACTIVE and selects the active \
                 instance despite a COMPLETED filter (honour_hierarchy={honour_hierarchy:?})"
        );
    }
}

#[tokio::test]
async fn batch_matcher_honours_the_variables_filter() {
    // #1551 review: the batch matcher must evaluate `filter.variables`
    // against each instance's process-scoped (root) variables with the same
    // algebra as `search_process_instances_impl` — dropping it silently
    // *broadens* the batch (a migration filtered to `batch = "alpha"` would
    // also migrate every other eligible instance). Seeds the read model
    // directly (same pattern as the search-side variable-filter tests) and
    // drives the matcher both batch operations consume, so the join cannot
    // silently regress for cancellation / incident-resolution / migration.
    use nanobpmn_engine_core::{Event, Value};
    let created_with_vars =
        |instance_key: u64, vars: &[(&str, Value)]| Event::ProcessInstanceCreated {
            instance_key,
            process_id: "p".to_string(),
            variables: vars
                .iter()
                .map(|(n, v)| ((*n).to_string(), v.clone()))
                .collect(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        };
    let server = ServerImpl::default();
    let shard = &server.store.shards()[0].1;
    shard
        .export(&[
            &created_with_vars(1, &[("batch", Value::Str("alpha".into()))]),
            &created_with_vars(2, &[("batch", Value::Str("beta".into()))]),
            &created_with_vars(3, &[("batch", Value::Str("alpha".into()))]),
            // Carries no `batch` variable at all.
            &created_with_vars(4, &[("other", Value::Str("alpha".into()))]),
        ])
        .unwrap();

    let var_filter = |name: &str, json_value: &str| models::ProcessInstanceFilter {
        variables: Some(vec![models::VariableValueFilterProperty {
            name: name.to_string(),
            value: models::StringFilterProperty::String(json_value.to_string()),
        }]),
        ..models::ProcessInstanceFilter::new()
    };

    // Baseline: no variable filter selects every ACTIVE instance.
    for honour_hierarchy in [
        BatchHierarchyPolicy::HonourFilters,
        BatchHierarchyPolicy::RootOnly,
    ] {
        let all = server.batch_matched_process_instances(
            &models::ProcessInstanceFilter::new(),
            honour_hierarchy,
        );
        assert_eq!(all, vec![1, 2, 3, 4], "baseline selects all instances");

        // The variable filter narrows to exactly the instances whose
        // root-scope `batch` equals the JSON-encoded string "alpha" — not
        // the full set (the pre-fix matcher ignored `variables` and
        // returned all 4).
        let matched = server
            .batch_matched_process_instances(&var_filter("batch", "\"alpha\""), honour_hierarchy);
        assert_eq!(
            matched,
            vec![1, 3],
            "batch matcher honours the variables filter (honour_hierarchy={honour_hierarchy:?})"
        );

        // A filter on a variable no instance carries excludes everything
        // (matched against an absent value) rather than being ignored.
        let none = server
            .batch_matched_process_instances(&var_filter("ghost", "\"alpha\""), honour_hierarchy);
        assert!(
            none.is_empty(),
            "an absent variable name fails honestly (honour_hierarchy={honour_hierarchy:?})"
        );
    }
}

#[tokio::test]
async fn batch_matcher_honours_the_tags_filter() {
    // #1551 review: the batch matcher must evaluate `filter.tags` against
    // each instance's carried tags — dropping it silently *broadens* the
    // batch (a migration filtered to `tags = ["canary"]` would also migrate
    // every untagged ACTIVE instance). Seeds the read model directly (same
    // pattern as the variable-filter test above) and drives the matcher both
    // batch operations consume, so the predicate cannot silently regress for
    // cancellation / incident-resolution / migration.
    use nanobpmn_engine_core::Event;
    let created_with_tags = |instance_key: u64, tags: &[&str]| Event::ProcessInstanceCreated {
        instance_key,
        process_id: "p".to_string(),
        variables: std::collections::BTreeMap::new(),
        created_at: 0,
        tags: tags.iter().map(|t| (*t).to_string()).collect(),
        business_id: None,
        process_definition_key: 0,
        version: 0,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    };
    let server = ServerImpl::default();
    let shard = &server.store.shards()[0].1;
    shard
        .export(&[
            &created_with_tags(1, &["canary"]),
            &created_with_tags(2, &["canary", "blue"]),
            &created_with_tags(3, &["beta"]),
            // Carries no tags at all.
            &created_with_tags(4, &[]),
        ])
        .unwrap();

    let tag_filter = |tags: &[&str]| models::ProcessInstanceFilter {
        tags: Some(tags.iter().map(|t| models::Tag((*t).to_string())).collect()),
        ..models::ProcessInstanceFilter::new()
    };

    for honour_hierarchy in [
        BatchHierarchyPolicy::HonourFilters,
        BatchHierarchyPolicy::RootOnly,
    ] {
        // Baseline: no tag filter selects every ACTIVE instance.
        let all = server.batch_matched_process_instances(
            &models::ProcessInstanceFilter::new(),
            honour_hierarchy,
        );
        assert_eq!(all, vec![1, 2, 3, 4], "baseline selects all instances");

        // A single tag narrows to exactly the instances carrying it — not
        // the full set (the pre-fix matcher ignored `tags` and returned all
        // 4).
        let matched =
            server.batch_matched_process_instances(&tag_filter(&["canary"]), honour_hierarchy);
        assert_eq!(
            matched,
            vec![1, 2],
            "batch matcher honours the tags filter (honour_hierarchy={honour_hierarchy:?})"
        );

        // Multiple tags are ANDed: only the instance carrying the whole set
        // matches.
        let all_tags = server
            .batch_matched_process_instances(&tag_filter(&["canary", "blue"]), honour_hierarchy);
        assert_eq!(
            all_tags,
            vec![2],
            "multiple tags are ANDed (honour_hierarchy={honour_hierarchy:?})"
        );

        // A tag no instance carries excludes everything (matched against an
        // absent tag) rather than being ignored.
        let none =
            server.batch_matched_process_instances(&tag_filter(&["ghost"]), honour_hierarchy);
        assert!(
            none.is_empty(),
            "an absent tag fails honestly (honour_hierarchy={honour_hierarchy:?})"
        );
    }
}

#[tokio::test]
async fn batch_matcher_honours_inherited_cross_entity_filters() {
    // #1551 review: the inherited element / job / incident / batch-operation
    // filters (`elementId`, `elementInstanceState`,
    // `hasElementInstanceIncident`, `errorMessage`, `hasRetriesLeft`,
    // `incidentErrorHashCode`, `batchOperationId`/`Key`) must constrain the
    // batch: an otherwise-migratable ACTIVE instance without a `review`
    // element must NOT be selected by `elementId: "review"`.
    use nanobpmn_engine_core::Event;
    let created = |instance_key: u64| Event::ProcessInstanceCreated {
        instance_key,
        process_id: "p".to_string(),
        variables: std::collections::BTreeMap::new(),
        created_at: 0,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 0,
        version: 0,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    };
    let activated =
        |instance_key: u64, element_instance_key: u64, id: &str| Event::ElementActivated {
            instance_key,
            element_instance_key,
            element_id: id.into(),
            scope: 0,
        };
    let server = ServerImpl::default();
    let shard = &server.store.shards()[0].1;
    shard
        .export(&[
            &created(1),
            &created(2),
            &created(3),
            &activated(1, 11, "review"),
            &activated(2, 21, "approve"),
        ])
        .unwrap();
    let s = |v: &str| models::StringFilterProperty::String(v.to_string());

    for policy in [
        BatchHierarchyPolicy::HonourFilters,
        BatchHierarchyPolicy::RootOnly,
    ] {
        assert_eq!(
            server.batch_matched_process_instances(&models::ProcessInstanceFilter::new(), policy),
            vec![1, 2, 3],
            "baseline selects all instances"
        );
        // elementId narrows to the instance carrying that element; the
        // nonmatching (otherwise migratable) instances are excluded.
        assert_eq!(
            server.batch_matched_process_instances(
                &models::ProcessInstanceFilter {
                    element_id: Some(s("review")),
                    ..models::ProcessInstanceFilter::new()
                },
                policy
            ),
            vec![1],
            "elementId is honoured ({policy:?})"
        );
        // No incidents / failed jobs seeded: `true` excludes all, `false`
        // matches all.
        for want in [true, false] {
            let expect: Vec<u64> = if want { vec![] } else { vec![1, 2, 3] };
            assert_eq!(
                server.batch_matched_process_instances(
                    &models::ProcessInstanceFilter {
                        has_element_instance_incident: Some(want),
                        ..models::ProcessInstanceFilter::new()
                    },
                    policy
                ),
                expect,
                "hasElementInstanceIncident={want} ({policy:?})"
            );
            assert_eq!(
                server.batch_matched_process_instances(
                    &models::ProcessInstanceFilter {
                        has_retries_left: Some(want),
                        ..models::ProcessInstanceFilter::new()
                    },
                    policy
                ),
                expect,
                "hasRetriesLeft={want} ({policy:?})"
            );
        }
        // Unprojected / absent values fail closed on equality.
        for f in [
            models::ProcessInstanceFilter {
                error_message: Some(s("boom")),
                ..models::ProcessInstanceFilter::new()
            },
            models::ProcessInstanceFilter {
                batch_operation_id: Some(s("x")),
                ..models::ProcessInstanceFilter::new()
            },
            models::ProcessInstanceFilter {
                batch_operation_key: Some(s("x")),
                ..models::ProcessInstanceFilter::new()
            },
        ] {
            assert!(
                server
                    .batch_matched_process_instances(&f, policy)
                    .is_empty(),
                "absent-value filter fails closed ({policy:?})"
            );
        }
    }
}

#[tokio::test]
async fn batch_matcher_correlates_element_predicates_on_one_row() {
    // #1551 review (Copilot): the element predicates must hold of the SAME
    // element instance. An instance whose COMPLETED `review` and ACTIVE
    // `approve` are different rows must NOT satisfy
    // `elementId: "review", elementInstanceState: "ACTIVE"` — the pre-fix
    // matcher evaluated each predicate against an independent per-field
    // list, so it selected the instance (and would have migrated it) even
    // though no ACTIVE `review` exists.
    use nanobpmn_engine_core::Event;
    let created = |instance_key: u64| Event::ProcessInstanceCreated {
        instance_key,
        process_id: "p".to_string(),
        variables: std::collections::BTreeMap::new(),
        created_at: 0,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 0,
        version: 0,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    };
    let activated =
        |instance_key: u64, element_instance_key: u64, id: &str| Event::ElementActivated {
            instance_key,
            element_instance_key,
            element_id: id.into(),
            scope: 0,
        };
    let completed =
        |instance_key: u64, element_instance_key: u64, id: &str| Event::ElementCompleted {
            instance_key,
            element_instance_key,
            element_id: id.into(),
            ended_at: 0,
        };
    let server = ServerImpl::default();
    let shard = &server.store.shards()[0].1;
    shard
        .export(&[
            // Instance 1: `review` COMPLETED (historical), `approve` ACTIVE —
            // the split-rows trap.
            &created(1),
            &activated(1, 11, "review"),
            &completed(1, 11, "review"),
            &activated(1, 12, "approve"),
            // Instance 2: `review` genuinely ACTIVE — the positive control.
            &created(2),
            &activated(2, 21, "review"),
            // Instance 3: `review` COMPLETED only — historical, not active.
            &created(3),
            &activated(3, 31, "review"),
            &completed(3, 31, "review"),
        ])
        .unwrap();
    let s = |v: &str| models::StringFilterProperty::String(v.to_string());
    let active_state = || {
        models::ElementInstanceStateFilterProperty::ElementInstanceStateEnum(
            models::ElementInstanceStateEnum::Active,
        )
    };

    for policy in [
        BatchHierarchyPolicy::HonourFilters,
        BatchHierarchyPolicy::RootOnly,
    ] {
        // The correlated predicate selects ONLY instance 2: instance 1's
        // ACTIVE element is `approve` (its `review` is COMPLETED) and
        // instance 3's `review` is historical.
        assert_eq!(
            server.batch_matched_process_instances(
                &models::ProcessInstanceFilter {
                    element_id: Some(s("review")),
                    element_instance_state: Some(active_state()),
                    ..models::ProcessInstanceFilter::new()
                },
                policy
            ),
            vec![2],
            "elementId + elementInstanceState correlate on one row ({policy:?})"
        );
        // State alone still behaves existentially: instances 1 and 2 both
        // carry an ACTIVE element.
        assert_eq!(
            server.batch_matched_process_instances(
                &models::ProcessInstanceFilter {
                    element_instance_state: Some(active_state()),
                    ..models::ProcessInstanceFilter::new()
                },
                policy
            ),
            vec![1, 2],
            "elementInstanceState alone is existential ({policy:?})"
        );
        // Id alone matches historical rows too: instances 1, 2 and 3 all
        // carried a `review` element at some point.
        assert_eq!(
            server.batch_matched_process_instances(
                &models::ProcessInstanceFilter {
                    element_id: Some(s("review")),
                    ..models::ProcessInstanceFilter::new()
                },
                policy
            ),
            vec![1, 2, 3],
            "elementId alone matches historical rows ({policy:?})"
        );
    }
}

#[tokio::test]
async fn batch_matcher_honours_tenant_suspended_and_unprojected_filters() {
    // #1551 review: the batch matcher must evaluate `tenantId`,
    // `suspendedDate`, `processDefinitionName` and
    // `processDefinitionVersionTag` rather than silently dropping them — a
    // dropped constraint *broadens* a mutating batch to instances the caller
    // asked to exclude (e.g. `suspendedDate: { $exists: true }` must not
    // select ACTIVE instances, whose suspension timestamp is null). Seeds the
    // read model directly and drives the matcher both batch operations
    // consume, so the predicates cannot silently regress for cancellation /
    // incident-resolution / migration.
    use nanobpmn_engine_core::Event;
    let created = |instance_key: u64| Event::ProcessInstanceCreated {
        instance_key,
        process_id: "p".to_string(),
        variables: std::collections::BTreeMap::new(),
        created_at: 0,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 0,
        version: 0,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    };
    let server = ServerImpl::default();
    let shard = &server.store.shards()[0].1;
    shard.export(&[&created(1), &created(2)]).unwrap();

    let string_filter = |s: &str| models::StringFilterProperty::String(s.to_string());
    let exists_string = |exists: bool| {
        models::StringFilterProperty::AdvancedStringFilter(models::AdvancedStringFilter {
            dollar_exists: Some(exists),
            ..models::AdvancedStringFilter::new()
        })
    };
    let exists_date = |exists: bool| {
        models::DateTimeFilterProperty::AdvancedDateTimeFilter(models::AdvancedDateTimeFilter {
            dollar_exists: Some(exists),
            ..models::AdvancedDateTimeFilter::new()
        })
    };

    for honour_hierarchy in [
        BatchHierarchyPolicy::HonourFilters,
        BatchHierarchyPolicy::RootOnly,
    ] {
        // Baseline: no filter selects every ACTIVE instance.
        let all = server.batch_matched_process_instances(
            &models::ProcessInstanceFilter::new(),
            honour_hierarchy,
        );
        assert_eq!(all, vec![1, 2], "baseline selects all instances");

        // `suspendedDate: { $exists: true }` matches nothing: a batch is
        // ACTIVE-only, so no candidate carries a suspension timestamp (the
        // finding's exact example).
        let suspended_exists = server.batch_matched_process_instances(
            &models::ProcessInstanceFilter {
                suspended_date: Some(exists_date(true)),
                ..models::ProcessInstanceFilter::new()
            },
            honour_hierarchy,
        );
        assert!(
            suspended_exists.is_empty(),
            "suspendedDate $exists:true excludes ACTIVE instances (honour_hierarchy={honour_hierarchy:?})"
        );
        // `$exists: false` matches every (non-suspended) candidate.
        let not_suspended = server.batch_matched_process_instances(
            &models::ProcessInstanceFilter {
                suspended_date: Some(exists_date(false)),
                ..models::ProcessInstanceFilter::new()
            },
            honour_hierarchy,
        );
        assert_eq!(
            not_suspended,
            vec![1, 2],
            "suspendedDate $exists:false matches all (honour_hierarchy={honour_hierarchy:?})"
        );

        // `tenantId` is honoured against Nano's single `<default>` tenant: the
        // default matches, any other tenant excludes.
        let default_tenant = server.batch_matched_process_instances(
            &models::ProcessInstanceFilter {
                tenant_id: Some(string_filter("<default>")),
                ..models::ProcessInstanceFilter::new()
            },
            honour_hierarchy,
        );
        assert_eq!(
            default_tenant,
            vec![1, 2],
            "tenantId <default> matches (honour_hierarchy={honour_hierarchy:?})"
        );
        let other_tenant = server.batch_matched_process_instances(
            &models::ProcessInstanceFilter {
                tenant_id: Some(string_filter("acme")),
                ..models::ProcessInstanceFilter::new()
            },
            honour_hierarchy,
        );
        assert!(
            other_tenant.is_empty(),
            "a non-default tenantId excludes everything (honour_hierarchy={honour_hierarchy:?})"
        );

        // `processDefinitionName` / `processDefinitionVersionTag` are never
        // projected (always null), so an equality / `$exists: true` filter
        // excludes every candidate while `$exists: false` matches.
        for field_setter in [
            |f: &mut models::ProcessInstanceFilter, v: models::StringFilterProperty| {
                f.process_definition_name = Some(v)
            },
            |f: &mut models::ProcessInstanceFilter, v: models::StringFilterProperty| {
                f.process_definition_version_tag = Some(v)
            },
        ] {
            let mut eq = models::ProcessInstanceFilter::new();
            field_setter(&mut eq, string_filter("x"));
            let matched = server.batch_matched_process_instances(&eq, honour_hierarchy);
            assert!(
                matched.is_empty(),
                "equality on an unprojected field is not silently ignored (honour_hierarchy={honour_hierarchy:?})"
            );

            let mut absent = models::ProcessInstanceFilter::new();
            field_setter(&mut absent, exists_string(false));
            let matched = server.batch_matched_process_instances(&absent, honour_hierarchy);
            assert_eq!(
                matched,
                vec![1, 2],
                "$exists:false on an unprojected field matches (honour_hierarchy={honour_hierarchy:?})"
            );
        }
    }
}

#[test]
fn ms_to_datetime_clamps_out_of_range_stamps_to_the_epoch() {
    // An in-range stamp round-trips.
    assert_eq!(ms_to_datetime(0), epoch());
    assert_eq!(ms_to_datetime(1_000).timestamp_millis(), 1_000);

    // A `u64` past `i64::MAX` would wrap to a *negative* instant under an
    // `as i64` cast — which `from_timestamp_millis` happily accepts, so the
    // `unwrap_or_else(epoch)` fallback never fires and the mapper silently
    // emits a pre-epoch timestamp. The checked conversion must clamp instead.
    let overflow = (i64::MAX as u64) + 1;
    assert_eq!(
        ms_to_datetime(overflow),
        epoch(),
        "an out-of-i64-range epoch stamp must clamp to the epoch, not wrap negative"
    );
    assert_eq!(ms_to_datetime(u64::MAX), epoch());
}

/// The observer replication-lag gauge (#3591, ADR 0072) renders one series
/// per (partition, observer) and nothing when this node leads no partition
/// with an observer.
#[test]
fn render_observer_lag_emits_per_partition_per_observer_gauge() {
    assert_eq!(render_observer_lag(&[]), "");
    let body = render_observer_lag(&[
        ObserverLagRow {
            partition: 0,
            observer: 3,
            lag: 0,
        },
        ObserverLagRow {
            partition: 2,
            observer: 4,
            lag: 17,
        },
    ]);
    assert_eq!(
        body.matches("# TYPE nanobpm_observer_replication_lag_entries gauge\n")
            .count(),
        1
    );
    assert!(
        body.contains(
            "nanobpm_observer_replication_lag_entries{partition=\"0\",observer=\"3\"} 0\n"
        )
    );
    assert!(
        body.contains(
            "nanobpm_observer_replication_lag_entries{partition=\"2\",observer=\"4\"} 17\n"
        )
    );
}

/// #4583: the console's instance detail must let a client resolve every local
/// variable's `scope_key` to the element and run that owns it, for completed
/// runs too. Drives the generated `GET /console/api/instances/{key}` handler.
#[cfg(feature = "console")]
#[tokio::test]
async fn console_instance_detail_resolves_variable_scopes_to_runs() {
    use nanobpm_console_api::{apis as console_apis, models as console_models};

    let srv = build_server_in_memory(vec![Journal::in_memory()], cluster::Topology::single(1));
    // A multi-instance task: one body and one run per item.
    let xml = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
  xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI"
  xmlns:dc="http://www.omg.org/spec/DD/20100524/DC"
  xmlns:di="http://www.omg.org/spec/DD/20100524/DI"
  xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="d" targetNamespace="t">
  <bpmn:process id="scopes" isExecutable="true">
    <bpmn:startEvent id="s" />
    <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="review" />
    <bpmn:serviceTask id="review" name="Review PR">
      <bpmn:extensionElements><zeebe:taskDefinition type="review-work" /></bpmn:extensionElements>
      <bpmn:multiInstanceLoopCharacteristics>
        <bpmn:extensionElements>
          <zeebe:loopCharacteristics inputCollection="=[&quot;a&quot;, &quot;b&quot;]" inputElement="item" />
        </bpmn:extensionElements>
      </bpmn:multiInstanceLoopCharacteristics>
    </bpmn:serviceTask>
    <bpmn:sequenceFlow id="f2" sourceRef="review" targetRef="e" />
    <bpmn:endEvent id="e" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="dia">
    <bpmndi:BPMNPlane id="plane" bpmnElement="scopes">
      <bpmndi:BPMNShape id="s_di" bpmnElement="s"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="review_di" bpmnElement="review"><dc:Bounds x="190" y="78" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="e_di" bpmnElement="e"><dc:Bounds x="340" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="190" y="118" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f2_di" bpmnElement="f2"><di:waypoint x="290" y="118" /><di:waypoint x="340" y="118" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#;
    deploy(&srv, parse_bpmn(xml).unwrap()).await;
    let (pi_key, _) = srv
        .create_for_stream(Some("scopes".into()), None, Default::default())
        .await
        .unwrap();
    // A second instance, whose runs must not leak into the first one's detail.
    srv.create_for_stream(Some("scopes".into()), None, Default::default())
        .await
        .unwrap();

    // Complete one of the two runs.
    let request: models::JobActivationRequest = serde_json::from_value(serde_json::json!({
        "type": "review-work", "timeout": 60000, "maxJobsToActivate": 1, "requestTimeout": -1,
    }))
    .unwrap();
    let apis::job::ActivateJobsResponse::Status200_TheListOfActivatedJobs(jobs) =
        srv.activate_jobs_impl(&request).await.unwrap()
    else {
        panic!("expected activated jobs");
    };
    let job = serde_json::to_value(&jobs.jobs[0]).unwrap();
    let done_key = job["elementInstanceKey"].as_str().unwrap().to_string();
    let path = models::CompleteJobPathParams {
        job_key: job["jobKey"].as_str().unwrap().to_string(),
    };
    assert!(matches!(
        srv.complete_job_impl(&path, &None).await.unwrap(),
        apis::job::CompleteJobResponse::Status204_TheJobWasCompletedSuccessfully
    ));

    let host = headers::Host::from(http::uri::Authority::from_static("localhost"));
    let mut detail = serde_json::Value::Null;
    for _ in 0..200 {
        let response = console_apis::instances::Instances::get_instance(
            &srv,
            &http::Method::GET,
            &host,
            &axum_extra::extract::CookieJar::new(),
            &console_models::GetInstancePathParams {
                key: pi_key.to_string(),
            },
        )
        .await
        .unwrap();
        if let console_apis::instances::GetInstanceResponse::Status200_InstanceDetail(d) = response
        {
            detail = serde_json::to_value(&d).unwrap();
            let projected = detail["element_instances"].as_array().is_some_and(|runs| {
                runs.iter()
                    .any(|r| r["key"] == *done_key && r["state"] == "Completed")
            });
            if projected {
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    let runs = detail["element_instances"].as_array().unwrap();
    assert_eq!(detail["element_instances_total"], runs.len());
    // start, multi-instance body and its two runs: nothing of the other instance.
    assert_eq!(runs.len(), 4, "{runs:#?}");
    // The body carries the activity's own type: clients recognise it as the
    // parent scope of the element's runs.
    let body = runs
        .iter()
        .find(|r| r["element_id"] == "review" && r["parent_scope_key"].is_null())
        .expect("the body is listed");

    // Each `item` resolves to its own run of `review`, ended or not.
    let mut resolved: Vec<(String, String)> = detail["variables"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|v| v["name"] == "item")
        .map(|v| {
            let run = runs
                .iter()
                .find(|r| r["key"] == v["scope_key"])
                .expect("the scope resolves");
            assert_eq!(run["element_id"], "review");
            assert_eq!(run["element_name"], "Review PR");
            assert_eq!(run["element_type"], "SERVICE_TASK");
            assert_eq!(run["parent_scope_key"], body["key"]);
            assert_eq!(
                run["key"] == *done_key,
                run["state"] == "Completed",
                "only the completed job's run has ended"
            );
            (
                v["value"].as_str().unwrap().to_string(),
                run["state"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    resolved.sort();
    assert_eq!(
        resolved.iter().map(|(v, _)| v.as_str()).collect::<Vec<_>>(),
        ["\"a\"", "\"b\""]
    );
    assert_eq!(resolved.iter().filter(|(_, s)| s == "Completed").count(), 1);
}
