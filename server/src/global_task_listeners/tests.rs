//! #3277: the global task listener REST surface over the replicated engine
//! registry — Zeebe validation, CRUD status codes, defaults, search, and the
//! fan-out of every write to every partition.
use models::GlobalTaskListenerEventTypeEnum as Ev;

use super::*;
use crate::{Journal, build_server_in_memory, cluster};

fn create_body(id: &str, ty: &str, events: Vec<Ev>) -> models::CreateGlobalTaskListenerRequest {
    models::CreateGlobalTaskListenerRequest {
        r_type: Some(ty.to_string()),
        retries: None,
        after_non_global: None,
        priority: None,
        event_types: Some(events),
        id: id.to_string(),
    }
}

async fn create(
    s: &ServerImpl,
    body: models::CreateGlobalTaskListenerRequest,
) -> apis::global_listener::CreateGlobalTaskListenerResponse {
    s.create_global_task_listener_impl(&body).await.unwrap()
}

async fn create_ok(s: &ServerImpl, body: models::CreateGlobalTaskListenerRequest) {
    assert!(matches!(
        create(s, body).await,
        apis::global_listener::CreateGlobalTaskListenerResponse::Status201_TheGlobalUserTaskListenerWasCreatedSuccessfully(_)
    ));
}

#[tokio::test]
async fn create_applies_zeebe_defaults_and_get_returns_it() {
    use apis::global_listener::CreateGlobalTaskListenerResponse as C;
    use apis::global_listener::GetGlobalTaskListenerResponse as G;
    let s = ServerImpl::default();
    match create(
        &s,
        create_body("audit", "audit-job", vec![Ev::Creating, Ev::Creating]),
    )
    .await
    {
        C::Status201_TheGlobalUserTaskListenerWasCreatedSuccessfully(r) => {
            assert_eq!(r.id, "audit");
            assert_eq!(r.r_type.as_deref(), Some("audit-job"));
            assert_eq!(r.retries, Some(3), "default retries");
            assert_eq!(r.priority, Some(DEFAULT_GLOBAL_LISTENER_PRIORITY));
            assert_eq!(r.after_non_global, Some(false));
            assert_eq!(r.event_types, Some(vec![Ev::Creating]), "deduplicated");
            assert_eq!(r.source, models::GlobalListenerSourceEnum::Api);
        }
        other => panic!("expected 201, got {other:?}"),
    }
    let path = models::GetGlobalTaskListenerPathParams {
        id: "audit".to_string(),
    };
    assert!(matches!(
        s.get_global_task_listener_impl(&path).await.unwrap(),
        G::Status200_TheGlobalUserTaskListenerIsSuccessfullyReturned(r) if r.id == "audit"
    ));
    let missing = models::GetGlobalTaskListenerPathParams {
        id: "nope".to_string(),
    };
    assert!(matches!(
        s.get_global_task_listener_impl(&missing).await.unwrap(),
        G::Status404_TheGlobalUserTaskListenerWithTheGivenIdWasNotFound(_)
    ));
}

#[tokio::test]
async fn create_rejects_duplicates_and_invalid_input() {
    use apis::global_listener::CreateGlobalTaskListenerResponse as C;
    let s = ServerImpl::default();
    assert!(matches!(
        create(&s, create_body("a", "job", vec![Ev::All])).await,
        C::Status201_TheGlobalUserTaskListenerWasCreatedSuccessfully(_)
    ));
    assert!(matches!(
        create(&s, create_body("a", "other", vec![Ev::Completing])).await,
        C::Status409_AGlobalListenerWithThisIdAlreadyExists(p) if p.status == 409
    ));
    // Blank type, no event types, non-positive retries: 400, nothing stored.
    let mut blank = create_body("b", "  ", vec![Ev::All]);
    assert!(matches!(
        create(&s, blank.clone()).await,
        C::Status400_TheProvidedDataIsNotValid(p) if p.status == 400
    ));
    blank.r_type = None;
    assert!(matches!(
        create(&s, blank).await,
        C::Status400_TheProvidedDataIsNotValid(_)
    ));
    assert!(matches!(
        create(&s, create_body("c", "job", vec![])).await,
        C::Status400_TheProvidedDataIsNotValid(_)
    ));
    let mut zero = create_body("d", "job", vec![Ev::All]);
    zero.retries = Some(0);
    assert!(matches!(
        create(&s, zero).await,
        C::Status400_TheProvidedDataIsNotValid(_)
    ));
    assert_eq!(s.global_task_listener_all().await.len(), 1);
}

#[tokio::test]
async fn update_and_delete_report_not_found_and_replace_the_definition() {
    use apis::global_listener::DeleteGlobalTaskListenerResponse as D;
    use apis::global_listener::UpdateGlobalTaskListenerResponse as U;
    let s = ServerImpl::default();
    let body = models::UpdateGlobalTaskListenerRequest {
        r_type: "new-job".to_string(),
        retries: Some(7),
        after_non_global: Some(true),
        priority: Some(-1),
        event_types: vec![Ev::Assigning, Ev::Canceling],
    };
    let path = models::UpdateGlobalTaskListenerPathParams {
        id: "x".to_string(),
    };
    assert!(matches!(
        s.update_global_task_listener_impl(&path, &body)
            .await
            .unwrap(),
        U::Status404_TheGlobalUserTaskListenerWasNotFound(_)
    ));
    create_ok(&s, create_body("x", "job", vec![Ev::All])).await;
    match s
        .update_global_task_listener_impl(&path, &body)
        .await
        .unwrap()
    {
        U::Status200_TheGlobalListenerWasUpdatedSuccessfully(r) => {
            assert_eq!(r.r_type.as_deref(), Some("new-job"));
            assert_eq!(r.retries, Some(7));
            assert_eq!(r.after_non_global, Some(true));
            assert_eq!(r.priority, Some(-1));
            assert_eq!(r.event_types, Some(vec![Ev::Assigning, Ev::Canceling]));
        }
        other => panic!("expected 200, got {other:?}"),
    }
    let del = models::DeleteGlobalTaskListenerPathParams {
        id: "x".to_string(),
    };
    assert!(matches!(
        s.delete_global_task_listener_impl(&del).await.unwrap(),
        D::Status204_TheGlobalListenerWasDeletedSuccessfully
    ));
    assert!(matches!(
        s.delete_global_task_listener_impl(&del).await.unwrap(),
        D::Status404_TheGlobalUserTaskListenerWasNotFound(_)
    ));
    assert!(s.global_task_listener_all().await.is_empty());
}

#[tokio::test]
async fn search_filters_sorts_and_paginates() {
    use apis::global_listener::SearchGlobalTaskListenersResponse as S;
    let s = ServerImpl::default();
    for (id, prio, events) in [
        ("a", 10, vec![Ev::Creating]),
        ("b", 30, vec![Ev::Completing, Ev::Creating]),
        ("c", 20, vec![Ev::All]),
    ] {
        let mut body = create_body(id, &format!("{id}-job"), events);
        body.priority = Some(prio);
        create_ok(&s, body).await;
    }
    let search = |q: Option<models::GlobalTaskListenerSearchQueryRequest>| {
        let s = &s;
        async move {
            match s.search_global_task_listeners_impl(&q).await.unwrap() {
                S::Status200_TheGlobalUserTaskListenerSearchResult(r) => (
                    r.items.iter().map(|i| i.id.clone()).collect::<Vec<_>>(),
                    r.page.total_items,
                ),
                other => panic!("expected 200, got {other:?}"),
            }
        }
    };
    assert_eq!(
        search(None).await,
        (vec!["a".into(), "b".into(), "c".into()], 3)
    );
    let by_event = models::GlobalTaskListenerSearchQueryRequest {
        page: None,
        sort: Some(vec![models::GlobalTaskListenerSearchQuerySortRequest {
            field: "priority".to_string(),
            order: Some(models::SortOrderEnum::Desc),
        }]),
        filter: Some(models::GlobalTaskListenerSearchQueryFilterRequest {
            id: None,
            r_type: None,
            retries: None,
            event_types: Some(vec![
                models::GlobalTaskListenerEventTypeFilterProperty::GlobalTaskListenerEventTypeEnum(
                    Ev::Creating,
                ),
            ]),
            after_non_global: None,
            priority: None,
            source: Some(
                models::GlobalListenerSourceFilterProperty::GlobalListenerSourceEnum(
                    models::GlobalListenerSourceEnum::Api,
                ),
            ),
        }),
    };
    assert_eq!(
        search(Some(by_event)).await,
        (vec!["b".into(), "a".into()], 2),
        "filtered on eventTypes, sorted by priority desc"
    );
}

/// Every write is a replicated command on EVERY partition (authoritative
/// partition 0 plus a distributed copy), so each partition's user-task
/// listener chains read the same registry.
#[tokio::test]
async fn writes_land_in_every_partition_engine_state() {
    let s = build_server_in_memory(
        vec![
            Journal::in_memory_partition(0),
            Journal::in_memory_partition(1),
        ],
        cluster::Topology::single(2),
    );
    create_ok(&s, create_body("g", "job", vec![Ev::All])).await;
    let path = models::UpdateGlobalTaskListenerPathParams {
        id: "g".to_string(),
    };
    let body = models::UpdateGlobalTaskListenerRequest {
        r_type: "job2".to_string(),
        retries: None,
        after_non_global: None,
        priority: None,
        event_types: vec![Ev::Completing],
    };
    assert!(matches!(
        s.update_global_task_listener_impl(&path, &body).await.unwrap(),
        apis::global_listener::UpdateGlobalTaskListenerResponse::Status200_TheGlobalListenerWasUpdatedSuccessfully(_)
    ));
    let states: Vec<Option<GlobalTaskListener>> = futures_util::future::join_all(
        s.engine
            .all()
            .iter()
            .map(|h| h.with(|j| j.engine().global_task_listeners().get("g").cloned())),
    )
    .await;
    assert_eq!(states.len(), 2);
    for st in &states {
        let l = st.as_ref().expect("fanned out to every partition");
        assert_eq!(l.job_type, "job2");
        assert_eq!(l.event_types, vec![GlobalTaskListenerEventType::Completing]);
    }
    let del = models::DeleteGlobalTaskListenerPathParams {
        id: "g".to_string(),
    };
    assert!(matches!(
        s.delete_global_task_listener_impl(&del).await.unwrap(),
        apis::global_listener::DeleteGlobalTaskListenerResponse::Status204_TheGlobalListenerWasDeletedSuccessfully
    ));
    let states: Vec<bool> = futures_util::future::join_all(
        s.engine
            .all()
            .iter()
            .map(|h| h.with(|j| j.engine().global_task_listeners().get("g").is_some())),
    )
    .await;
    assert_eq!(states, vec![false, false], "a delete clears every copy");
}

/// The submitted job type is a routing identity: validation must reject a
/// blank one but never rewrite it (#3363 review).
#[test]
fn validation_preserves_the_submitted_job_type_verbatim() {
    let events = [models::GlobalTaskListenerEventTypeEnum::Completing];
    let l = validate_global_task_listener(" l ", Some(" audit "), Some(&events), None, None, None)
        .expect("valid");
    assert_eq!(l.job_type, " audit ");
    assert!(
        validate_global_task_listener("l", Some("  \t"), Some(&events), None, None, None).is_err()
    );
}

/// Every job type the registry accepts must mint a job: a type longer than
/// `MAX_JOB_TYPE_LENGTH` is rejected for both literal shapes (a `=`-prefixed
/// literal is quoted as FEEL, whose result is capped), and the boundary
/// length is accepted (#3363 review).
#[test]
fn validation_caps_the_job_type_length_for_every_literal_shape() {
    use nanobpmn_engine_core::MAX_JOB_TYPE_LENGTH;
    let events = [models::GlobalTaskListenerEventTypeEnum::Creating];
    let check =
        |t: &str| validate_global_task_listener("l", Some(t), Some(&events), None, None, None);
    for prefix in ["", "="] {
        let at = format!("{prefix}{}", "x".repeat(MAX_JOB_TYPE_LENGTH - prefix.len()));
        assert!(check(&at).is_ok(), "{prefix:?} at the limit is accepted");
        let over = format!("{at}x");
        let err = check(&over).expect_err("over the limit is rejected");
        assert!(err.contains("at most"), "{err}");
    }
}

#[test]
fn an_engine_authorization_denial_keeps_the_forbidden_problem() {
    // Every write handler (create/update/delete) funnels engine errors through
    // `internal`; a 403 must survive so `engine_forbidden::guard` answers 403.
    let p = internal((403, "denied".to_string()));
    let body = serde_json::to_vec(&p).expect("serialize");
    assert!(crate::engine_forbidden::is_forbidden_problem(&body));
    let p = internal((500, "boom".to_string()));
    let body = serde_json::to_vec(&p).expect("serialize");
    assert!(!crate::engine_forbidden::is_forbidden_problem(&body));
}

/// #3607: cursors encode the listener id + sort values, not an ordinal, so a
/// create or delete between pages neither skips nor repeats rows — forward and
/// backward, under the default order and a custom sort.
#[tokio::test]
async fn cursor_paging_is_stable_across_mutations() {
    use apis::global_listener::SearchGlobalTaskListenersResponse as S;
    let s = ServerImpl::default();
    for (id, prio) in [("a", 40), ("b", 30), ("c", 20), ("d", 10)] {
        let mut body = create_body(id, "job", vec![Ev::All]);
        body.priority = Some(prio);
        create_ok(&s, body).await;
    }
    let search = |page: models::SearchQueryPageRequest, by_prio: bool| {
        let s = &s;
        async move {
            let q = Some(models::GlobalTaskListenerSearchQueryRequest {
                page: Some(page),
                sort: by_prio.then(|| {
                    vec![models::GlobalTaskListenerSearchQuerySortRequest {
                        field: "priority".to_string(),
                        order: Some(models::SortOrderEnum::Asc),
                    }]
                }),
                filter: None,
            });
            match s.search_global_task_listeners_impl(&q).await.unwrap() {
                S::Status200_TheGlobalUserTaskListenerSearchResult(r) => {
                    let cur = |c: &nanobpm_gateway_rest::types::Nullable<String>| match c {
                        nanobpm_gateway_rest::types::Nullable::Present(c) => c.clone(),
                        nanobpm_gateway_rest::types::Nullable::Null => String::new(),
                    };
                    (
                        r.items.iter().map(|i| i.id.clone()).collect::<Vec<_>>(),
                        cur(&r.page.start_cursor),
                        cur(&r.page.end_cursor),
                    )
                }
                other => panic!("expected 200, got {other:?}"),
            }
        }
    };
    let fwd = |after: Option<String>| {
        models::SearchQueryPageRequest::CursorForwardPagination(models::CursorForwardPagination {
            after,
            limit: Some(2),
        })
    };
    let back = |before: String| {
        models::SearchQueryPageRequest::CursorBackwardPagination(models::CursorBackwardPagination {
            before: Some(before),
            limit: Some(2),
        })
    };
    let delete = |id: &str| {
        let s = &s;
        let del = models::DeleteGlobalTaskListenerPathParams { id: id.to_string() };
        async move { s.delete_global_task_listener_impl(&del).await.unwrap() }
    };

    // Default (id) order: page 1 = a,b; delete `a` (before the cursor) and the
    // cursor row `b` itself; page 2 must still be c,d.
    let (items, _, end) = search(fwd(None), false).await;
    assert_eq!(items, vec!["a", "b"]);
    assert!(matches!(
        delete("a").await,
        apis::global_listener::DeleteGlobalTaskListenerResponse::Status204_TheGlobalListenerWasDeletedSuccessfully
    ));
    assert!(matches!(
        delete("b").await,
        apis::global_listener::DeleteGlobalTaskListenerResponse::Status204_TheGlobalListenerWasDeletedSuccessfully
    ));
    let (items, start, _) = search(fwd(Some(end)), false).await;
    assert_eq!(items, vec!["c", "d"], "no row skipped after deletes");

    // Backward from c after inserting `bb` before it: the row just before c.
    let mut bb = create_body("bb", "job", vec![Ev::All]);
    bb.priority = Some(50);
    create_ok(&s, bb).await;
    let (items, _, _) = search(back(start), false).await;
    assert_eq!(items, vec!["bb"]);

    // Custom sort (priority asc: d=10, c=20, bb=50): page 1 = d,c; insert a
    // row sorting before the cursor; page 2 must be bb only, nothing repeated.
    let (items, _, end) = search(fwd(None), true).await;
    assert_eq!(items, vec!["d", "c"]);
    let mut early = create_body("z", "job", vec![Ev::All]);
    early.priority = Some(1);
    create_ok(&s, early).await;
    let (items, _, _) = search(fwd(Some(end)), true).await;
    assert_eq!(items, vec!["bb"], "no row repeated after an insert");
}

/// #3606: a listener write committed on partition 0 whose fan-out never ran
/// stays pending there, and the resumer's distributor converges partition 1
/// (and a stale copy delivered afterwards does not undo it).
#[tokio::test]
async fn an_interrupted_listener_distribution_is_resumed() {
    let s = build_server_in_memory(
        vec![
            Journal::in_memory_partition(0),
            Journal::in_memory_partition(1),
        ],
        cluster::Topology::single(2),
    );
    let listener = |job: &str| GlobalTaskListener {
        id: "g".to_string(),
        job_type: job.to_string(),
        event_types: vec![GlobalTaskListenerEventType::All],
        retries: 3,
        after_non_global: false,
        priority: 0,
        source: GlobalListenerSource::Api,
    };
    s.commit_global_task_listener_local(
        0,
        Command::CreateGlobalTaskListener {
            listener: listener("job"),
            distributed: false,
            revision: 0,
        },
    )
    .await
    .expect("commit on partition 0");
    let on_p1 = |s: &ServerImpl| {
        let h = s.engine_handle_for(1).expect("hosted");
        async move {
            h.with(|j| {
                j.engine()
                    .global_task_listeners()
                    .get("g")
                    .map(|l| l.job_type.clone())
            })
            .await
        }
    };
    assert_eq!(on_p1(&s).await, None);
    assert_eq!(s.distribute_pending().await, Ok(1));
    assert_eq!(on_p1(&s).await.as_deref(), Some("job"));
    s.apply_global_task_listener_on(
        1,
        Command::CreateGlobalTaskListener {
            listener: listener("stale"),
            distributed: true,
            revision: 0,
        },
    )
    .await
    .expect("stale copy is a no-op");
    assert_eq!(on_p1(&s).await.as_deref(), Some("job"));
}
