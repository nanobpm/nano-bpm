//! #3448: reconcilers respect the hard-pause held suffix.

use super::*;

async fn eventually(what: &str, mut ok: impl FnMut() -> bool) {
    for _ in 0..3000 {
        if ok() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for: {what}");
}

fn waiting() -> ProcessDefinition {
    ProcessBuilder::new("waiting")
        .start_event("s")
        .user_task("wait")
        .end_event("e")
        .connect("s", "wait")
        .connect("wait", "e")
        .build()
        .expect("valid process")
}

/// Finding 2: an Active instance cancelled while exporting is hard-paused
/// must not be retired as `Completed` by the orphan sweep (its cancel is in
/// the held suffix). After resume the held cancel projects `Terminated`.
#[tokio::test]
async fn orphan_sweep_skips_a_hard_paused_shard_and_resume_projects_the_cancel() {
    use nanobpmn_engine_core::ProcessInstanceState as S;
    let server = ServerImpl::default();
    let mut names = std::collections::HashMap::new();
    names.insert("waiting".to_string(), "waiting.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![waiting()],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    let key = server
        .create_for_stream(
            Some("waiting".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("create the instance")
        .0;
    eventually("instance projects Active", || {
        server
            .store
            .process_instance(key)
            .is_some_and(|r| r.state == S::Active)
    })
    .await;
    assert!(matches!(
        server
            .pause_exporting_impl(&models::PauseExportingQueryParams { soft: None })
            .await,
        Ok(apis::exporting::PauseExportingResponse::Status204_ExportingWasSuccessfullyPaused)
    ));
    let _ = server
        .cancel_process_instance_impl(
            &models::CancelProcessInstancePathParams {
                process_instance_key: key.to_string(),
            },
            &None,
        )
        .await
        .expect("cancel handled");
    assert_eq!(
        server.reconcile_orphans_once().await,
        0,
        "a hard-paused shard is not swept"
    );
    assert_eq!(
        server.store.process_instance(key).map(|r| r.state),
        Some(S::Active),
        "the held cancel has not projected and the sweep left the row alone"
    );
    assert!(matches!(
        server.resume_exporting_impl().await,
        Ok(apis::exporting::ResumeExportingResponse::Status204_ExportingWasSuccessfullyResumed)
    ));
    eventually("held cancel projects Terminated", || {
        server
            .store
            .process_instance(key)
            .is_some_and(|r| r.state == S::Terminated)
    })
    .await;
    eventually("held suffix signal clears", || {
        !server
            .store
            .export_signals(0)
            .is_some_and(|s| s.held_suffix_pending())
    })
    .await;
}

/// Finding 3: a hard pause is confirmed only once the exporter acknowledged
/// it in effect (every earlier export finished).
#[tokio::test]
async fn pause_confirmation_waits_for_the_exporter_acknowledgement() {
    let server = ServerImpl::default();
    let signals = server.store.export_signals(0).expect("shard 0");
    assert_eq!(signals.paused_ack(), 0);
    assert!(matches!(
        server
            .pause_exporting_impl(&models::PauseExportingQueryParams { soft: None })
            .await,
        Ok(apis::exporting::PauseExportingResponse::Status204_ExportingWasSuccessfullyPaused)
    ));
    assert!(signals.paused_ack() > 0, "acknowledged before the 204");
    assert!(signals.held_suffix_pending());
}

/// #3448 review: a hard pause without a revision is refused, since the
/// exporter's acknowledgement starts at 0 and would confirm it at once.
#[test]
fn revision_zero_hard_pause_is_not_confirmable() {
    use nanobpmn_engine_core::ExportingPhase as P;
    assert!(!hard_pause_revision_confirmable(P::Paused, 0));
    assert!(hard_pause_revision_confirmable(P::Paused, 1));
    assert!(hard_pause_revision_confirmable(P::Exporting, 0));
    assert!(hard_pause_revision_confirmable(P::SoftPaused, 0));
}

/// #3448 review: `GET /v2/exporting` reports `PAUSED` only once the local
/// exporter acknowledged the pause's revision.
#[test]
fn exporting_status_reports_paused_only_once_acknowledged() {
    use nanobpmn_engine_core::ExportingPhase as P;
    assert_eq!(
        exporting_status_confirmed(0, P::Paused, 5, Some(4)).map_err(|e| e.0),
        Err(503)
    );
    assert_eq!(
        exporting_status_confirmed(0, P::Paused, 5, Some(5)),
        Ok(P::Paused)
    );
    assert_eq!(
        exporting_status_confirmed(0, P::Paused, 5, None),
        Ok(P::Paused)
    );
    assert_eq!(
        exporting_status_confirmed(0, P::Exporting, 5, Some(0)),
        Ok(P::Exporting)
    );
}

/// #3448 review: a recovered legacy pause carries revision 0, which a fresh
/// acknowledgement (also 0) would otherwise confirm before quiescence.
#[test]
fn recovered_revision_zero_pause_is_never_reported_paused() {
    use nanobpmn_engine_core::ExportingPhase as P;
    assert_eq!(
        exporting_status_confirmed(0, P::Paused, 0, Some(0)).map_err(|e| e.0),
        Err(503)
    );
}

/// #3624: on a segmented journal the hard-paused suffix is re-read from the
/// journal on resume; every instance created during the pause projects, in
/// order, once exporting resumes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_re_reads_the_paused_suffix_from_a_segmented_journal() {
    use nanobpmn_engine_core::ProcessInstanceState as S;
    let dir = std::env::temp_dir().join(format!(
        "nano-3624-paused-suffix-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("temp dir");
    let (journal, _) = Journal::open_segmented(&dir).expect("open segmented");
    let pid = journal.partition_id();
    let shard = Arc::new(
        nano_server_storage::readstore::ReadStore::open(Some(&dir.join("read-model.sqlite")))
            .expect("store"),
    );
    let store = Arc::new(ReadModel::from_shards(vec![(pid, Arc::clone(&shard))]));
    let server = build_server(vec![journal], store, cluster::Topology::single(1));
    let mut names = std::collections::HashMap::new();
    names.insert("waiting".to_string(), "waiting.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![waiting()],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    assert!(matches!(
        server
            .pause_exporting_impl(&models::PauseExportingQueryParams { soft: None })
            .await,
        Ok(apis::exporting::PauseExportingResponse::Status204_ExportingWasSuccessfullyPaused)
    ));
    let mut keys = Vec::new();
    for _ in 0..20 {
        keys.push(
            server
                .create_for_stream(
                    Some("waiting".into()),
                    None,
                    std::collections::BTreeMap::new(),
                )
                .await
                .expect("create the instance")
                .0,
        );
    }
    assert!(
        keys.iter()
            .all(|k| server.store.process_instance(*k).is_none()),
        "nothing created during the pause has projected"
    );
    assert!(matches!(
        server.resume_exporting_impl().await,
        Ok(apis::exporting::ResumeExportingResponse::Status204_ExportingWasSuccessfullyResumed)
    ));
    eventually("every paused instance projects Active", || {
        keys.iter().all(|k| {
            server
                .store
                .process_instance(*k)
                .is_some_and(|r| r.state == S::Active)
        })
    })
    .await;
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Env var naming the durable directory the #3684 restart test's child
/// process boots, pauses and writes into before it exits.
const PAUSED_RESTART_CHILD_DIR: &str = "NANO_3684_PAUSED_RESTART_DIR";

/// The single-partition segmented boot of `main`: open the journal, then
/// catch the read model up from it (staging the unexported tail for the
/// exporter gate) before the server is built.
fn boot_segmented(
    dir: &std::path::Path,
) -> (ServerImpl, Arc<nano_server_storage::readstore::ReadStore>) {
    let (journal, recovery) = Journal::open_segmented(dir).expect("open segmented");
    let pid = journal.partition_id();
    let shard = Arc::new(
        nano_server_storage::readstore::ReadStore::open(Some(&dir.join("read-model.sqlite")))
            .expect("store"),
    );
    let store = Arc::new(ReadModel::from_shards(vec![(pid, Arc::clone(&shard))]));
    let surviving: Vec<&Event> = recovery.events.iter().collect();
    let route = ReadExporterCfg::from_env().tail_route();
    let phases = seglog::restore_pending_reseeds_before_tail(
        &shard,
        dir,
        pid,
        recovery.first_index,
        &surviving,
        route,
        Some(journal.engine_state()),
    )
    .expect("restore pending reseeds");
    store.stage_boot_phases(pid, phases);
    let tail = seglog::catch_up_shard(
        &shard,
        recovery.first_index,
        &surviving,
        Some(journal.engine_state()),
        route,
    )
    .expect("catch up the read model");
    store.stage_boot_redelivery(pid, tail);
    (
        build_server(vec![journal], store, cluster::Topology::single(1)),
        shard,
    )
}

async fn create_some(server: &ServerImpl, n: usize, keys: &mut Vec<Key>) {
    for _ in 0..n {
        keys.push(
            server
                .create_for_stream(
                    Some("waiting".into()),
                    None,
                    std::collections::BTreeMap::new(),
                )
                .await
                .expect("create the instance")
                .0,
        );
    }
}

/// Commits a fresh hard-pause revision and waits for this node's exporter to
/// acknowledge it: the gate acknowledges a revision only once every batch
/// committed before it was consumed (#3448), so negative "nothing projected"
/// checks made afterwards are conclusive rather than racing the exporter.
async fn await_fresh_pause_ack(server: &ServerImpl) {
    let signals = server.store.export_signals(0).expect("shard 0");
    let before = signals.paused_ack();
    assert!(matches!(
        server
            .pause_exporting_impl(&models::PauseExportingQueryParams { soft: None })
            .await,
        Ok(apis::exporting::PauseExportingResponse::Status204_ExportingWasSuccessfullyPaused)
    ));
    eventually("the exporter acknowledges the fresh pause", || {
        signals.paused_ack() > before
    })
    .await;
}

/// #3684, child half of
/// [`hard_pause_survives_a_restart_and_resume_exports_everything`]: boots a
/// durable node, hard-pauses it, writes held instances and records them, then
/// the process EXITS, so the restart below reopens a directory nothing else
/// holds (no lingering actor, journal writer or exporter). A no-op unless the
/// parent set [`PAUSED_RESTART_CHILD_DIR`].
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hard_pause_restart_child_phase() {
    let Some(dir) = std::env::var_os(PAUSED_RESTART_CHILD_DIR) else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    let (server, shard) = boot_segmented(&dir);
    let mut names = std::collections::HashMap::new();
    names.insert("waiting".to_string(), "waiting.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![waiting()],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    assert!(matches!(
        server
            .pause_exporting_impl(&models::PauseExportingQueryParams { soft: None })
            .await,
        Ok(apis::exporting::PauseExportingResponse::Status204_ExportingWasSuccessfullyPaused)
    ));
    let hold = shard.sync_compaction_watermark().expect("sync");
    let mut keys = Vec::new();
    create_some(&server, 10, &mut keys).await;
    await_fresh_pause_ack(&server).await;
    assert_eq!(
        shard.exporting_state().0,
        nanobpmn_engine_core::ExportingPhase::Paused
    );
    assert!(
        keys.iter()
            .all(|k| server.store.process_instance(*k).is_none()),
        "nothing created during the pause projected before the restart"
    );
    let keys: Vec<String> = keys.iter().map(|k| k.to_string()).collect();
    std::fs::write(
        dir.join("child-phase.txt"),
        format!("{hold}\n{}", keys.join(" ")),
    )
    .expect("record the child phase");
}

/// #3684: a hard pause survives a node restart. Instances created during the
/// pause, before AND after the restart, stay held (the restarted exporter
/// boots paused, its compaction watermark held at the pause); resume exports
/// every one of them, and the recovered held tail is delivered before a live
/// write submitted right after resume.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hard_pause_survives_a_restart_and_resume_exports_everything() {
    use nanobpmn_engine_core::ProcessInstanceState as S;
    if std::env::var_os(PAUSED_RESTART_CHILD_DIR).is_some() {
        return;
    }
    let dir = std::env::temp_dir().join(format!(
        "nano-3684-paused-restart-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("temp dir");

    // The first boot runs in a child process that exits before the restart:
    // a stopped node, not a second boot beside a still-running one.
    let status = std::process::Command::new(std::env::current_exe().expect("test binary path"))
        .args([
            "exporting_held_suffix_tests::hard_pause_restart_child_phase",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(PAUSED_RESTART_CHILD_DIR, &dir)
        .status()
        .expect("spawn the first-boot child process");
    assert!(status.success(), "the first boot (child process) failed");
    let recorded =
        std::fs::read_to_string(dir.join("child-phase.txt")).expect("the child recorded its phase");
    let (hold, recorded) = recorded.split_once('\n').expect("hold line");
    let hold: u64 = hold.parse().expect("hold watermark");
    let mut keys: Vec<Key> = recorded
        .split_whitespace()
        .map(|k| k.parse().expect("instance key"))
        .collect();
    assert_eq!(
        keys.len(),
        10,
        "the child created the pre-restart instances"
    );

    let (server, shard) = boot_segmented(&dir);
    assert_eq!(
        shard.exporting_state().0,
        nanobpmn_engine_core::ExportingPhase::Paused,
        "the restarted exporter boots paused"
    );
    create_some(&server, 10, &mut keys).await;
    // The restarted exporter consumed its boot tail and the new creates.
    await_fresh_pause_ack(&server).await;
    assert!(
        keys.iter()
            .all(|k| server.store.process_instance(*k).is_none()),
        "nothing created during the pause projected across the restart"
    );
    let watermark = shard.sync_compaction_watermark().expect("sync");
    assert!(
        watermark <= hold,
        "compaction watermark {watermark} outran the hold {hold}"
    );
    assert!(matches!(
        server.resume_exporting_impl().await,
        Ok(apis::exporting::ResumeExportingResponse::Status204_ExportingWasSuccessfullyResumed)
    ));
    // A live write submitted right away races the recovered tail's release:
    // once it is visible, every held instance must already be.
    let mut live = Vec::new();
    create_some(&server, 1, &mut live).await;
    eventually("the post-resume instance projects", || {
        server.store.process_instance(live[0]).is_some()
    })
    .await;
    assert!(
        keys.iter()
            .all(|k| server.store.process_instance(*k).is_some()),
        "a live post-resume write projected before the recovered held tail"
    );
    eventually("every paused instance projects Active", || {
        keys.iter().all(|k| {
            server
                .store
                .process_instance(*k)
                .is_some_and(|r| r.state == S::Active)
        })
    })
    .await;
    assert_eq!(
        shard.exporting_state(),
        (nanobpmn_engine_core::ExportingPhase::Exporting, None),
        "resume lifted the hold"
    );
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}
