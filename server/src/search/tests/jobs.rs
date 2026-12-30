//! Differential tests for the query-layer `searchJobs` (#3641): every
//! response must equal the in-memory reference (the pre-migration handler:
//! load, match, sort, paginate) in items, order, cursors and — where the
//! filter is exact in SQL — `totalItems`.

use apis::job::SearchJobsResponse as Resp;
use serde_json::json;

use super::*;

/// The reference page: keys, `totalItems`, start and end cursors.
type RefPage = (Vec<u64>, i64, Option<String>, Option<String>);

/// The pre-migration `searchJobs`: the reference the layer must reproduce.
fn reference(
    server: &ServerImpl,
    q: &models::JobSearchQuery,
) -> Result<RefPage, query::InvalidCursor> {
    let jobs = server.store.jobs();
    let filter = q.filter.as_ref();
    let mut matched: Vec<&readstore::JobRow> = jobs
        .iter()
        .filter(|job| filter.is_none_or(|f| job_matches_filter(f, job)))
        .collect();
    let sort = query::sort_keys(q.sort.as_ref(), |r: &models::JobSearchQuerySortRequest| {
        (r.field.clone(), r.order)
    });
    query::sort_items(
        &mut matched,
        &sort,
        |job, field| job_sort_val(job, field),
        |job| job.key,
    );
    let sorted: Vec<(u64, &readstore::JobRow)> =
        matched.into_iter().map(|job| (job.key, job)).collect();
    let page = query::paginate_pinned(sorted, q.page.as_ref(), &sort, "jobKey", |job, field| {
        job_sort_val(job, field)
    })?;
    Ok((
        page.items.iter().map(|j| j.key).collect(),
        page.response.total_items,
        cursor_of(&page.response.start_cursor),
        cursor_of(&page.response.end_cursor),
    ))
}

fn keys_of(r: &models::JobSearchQueryResult) -> Vec<u64> {
    r.items
        .iter()
        .map(|j| j.job_key.0.parse().expect("numeric job key"))
        .collect()
}

fn cursor_of(c: &types::Nullable<String>) -> Option<String> {
    match c {
        types::Nullable::Present(s) => Some(s.clone()),
        types::Nullable::Null => None,
    }
}

/// Runs `q` on the layer and the reference and asserts they agree; returns
/// the layer's result (or `None` when both reject the cursor).
async fn check(
    server: &ServerImpl,
    q: &models::JobSearchQuery,
    exact: bool,
) -> Option<models::JobSearchQueryResult> {
    let got = server
        .search_jobs_impl(&Some(q.clone()))
        .await
        .expect("runs");
    let want = reference(server, q);
    match (got, want) {
        (Resp::Status200_TheJobSearchResult(r), Ok((keys, total, start, end))) => {
            assert_eq!(keys_of(&r), keys, "items and order for {q:?}");
            // A handler that issued no (or a stale) cursor would let a walk
            // repeat a page and still pass on items alone.
            assert_eq!(
                cursor_of(&r.page.start_cursor),
                start,
                "startCursor for {q:?}"
            );
            assert_eq!(cursor_of(&r.page.end_cursor), end, "endCursor for {q:?}");
            if exact {
                assert_eq!(r.page.total_items, total, "totalItems for {q:?}");
                assert!(!r.page.has_more_total_items);
            } else {
                assert!(r.page.total_items <= total, "lower bound for {q:?}");
            }
            Some(r)
        }
        (Resp::Status400_TheProvidedDataIsNotValid(_), Err(_)) => None,
        (got, want) => panic!("layer {got:?} vs reference {want:?} for {q:?}"),
    }
}

/// Seeds `n` demo instances, activates `failed + activated` of their jobs
/// and fails the first `failed` with no retries left.
async fn seeded(n: usize, failed: usize, activated: usize) -> ServerImpl {
    let server = ServerImpl::default();
    for _ in 0..n {
        server
            .create_for_stream(Some("demo".into()), None, Default::default())
            .await
            .expect("create a demo instance");
    }
    for _ in 0..500 {
        if server.store.jobs().len() >= n {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(server.store.jobs().len(), n, "every job projected");
    let take = failed + activated;
    let activated_now = server
        .activate_for_stream("demo-work", "worker-a", take, 60_000, None)
        .await;
    assert_eq!(activated_now.len(), take, "activated");
    let mut keys: Vec<u64> = activated_now
        .iter()
        .map(|j| j.job_key.0.parse().expect("numeric job key"))
        .collect();
    keys.sort_unstable();
    for key in keys.into_iter().take(failed) {
        let mut fail = models::JobFailRequest::new();
        fail.retries = Some(0);
        fail.error_message = Some("boom".into());
        let failed_resp = server
            .fail_job_impl(
                &models::FailJobPathParams {
                    job_key: key.to_string(),
                },
                &Some(fail),
            )
            .await
            .expect("fail runs");
        assert!(matches!(
            failed_resp,
            apis::job::FailJobResponse::Status204_TheJobIsFailed
        ));
    }
    for _ in 0..500 {
        let n_failed = server
            .store
            .jobs()
            .iter()
            .filter(|j| j.state == nanobpmn_engine_core::JobState::Failed)
            .count();
        if n_failed == failed {
            return server;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("the {failed} failed jobs never projected");
}

fn sort(field: &str, desc: bool) -> Vec<models::JobSearchQuerySortRequest> {
    let mut s = models::JobSearchQuerySortRequest::new(field.to_string());
    s.order = Some(if desc {
        models::SortOrderEnum::Desc
    } else {
        models::SortOrderEnum::Asc
    });
    vec![s]
}

/// The filters the differential runs, with whether SQL selects them exactly
/// (so `totalItems` must equal the reference's).
fn filters(server: &ServerImpl) -> Vec<(Option<models::JobFilter>, bool)> {
    let jobs = server.store.jobs();
    let a = &jobs[0];
    let b = &jobs[1];
    let mut out: Vec<(Option<models::JobFilter>, bool)> = vec![(None, true)];
    let mut push = |f: models::JobFilter, exact: bool| out.push((Some(f), exact));

    let mut f = models::JobFilter::new();
    f.job_key = Some(models::JobKeyFilterProperty::JobKey(models::JobKey(
        a.key.to_string(),
    )));
    push(f, true);
    let mut adv = models::AdvancedJobKeyFilter::new();
    adv.dollar_in = Some(vec![
        models::JobKey(a.key.to_string()),
        models::JobKey(b.key.to_string()),
        models::JobKey("007".into()),
    ]);
    let mut f = models::JobFilter::new();
    f.job_key = Some(models::JobKeyFilterProperty::AdvancedJobKeyFilter(adv));
    push(f, true);
    let mut adv = models::AdvancedJobKeyFilter::new();
    adv.dollar_neq = Some(models::JobKey(a.key.to_string()));
    adv.dollar_not_in = Some(vec![models::JobKey(b.key.to_string())]);
    adv.dollar_exists = Some(true);
    let mut f = models::JobFilter::new();
    f.job_key = Some(models::JobKeyFilterProperty::AdvancedJobKeyFilter(adv));
    push(f, true);
    let mut adv = models::AdvancedJobKeyFilter::new();
    adv.dollar_exists = Some(false);
    let mut f = models::JobFilter::new();
    f.job_key = Some(models::JobKeyFilterProperty::AdvancedJobKeyFilter(adv));
    push(f, true);

    let mut f = models::JobFilter::new();
    f.process_instance_key = Some(
        models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey(models::ProcessInstanceKey(
            a.instance_key.to_string(),
        )),
    );
    push(f, true);
    let mut f = models::JobFilter::new();
    f.element_instance_key = Some(
        models::ElementInstanceKeyFilterProperty::ElementInstanceKey(models::ElementInstanceKey(
            b.element_instance_key.to_string(),
        )),
    );
    push(f, true);
    let mut f = models::JobFilter::new();
    f.process_definition_key = Some(
        models::ProcessDefinitionKeyFilterProperty::ProcessDefinitionKey(
            models::ProcessDefinitionKey(a.process_definition_key.clone()),
        ),
    );
    push(f, true);

    for (ty, el) in [
        ("demo-work", None),
        ("nope", None),
        ("demo-work", Some(a.element_id.clone())),
    ] {
        let mut f = models::JobFilter::new();
        f.r_type = Some(models::StringFilterProperty::String(ty.into()));
        f.element_id = el.map(models::StringFilterProperty::String);
        push(f, true);
    }
    let mut adv = models::AdvancedStringFilter::new();
    adv.dollar_like = Some("demo*".into());
    let mut f = models::JobFilter::new();
    f.r_type = Some(models::StringFilterProperty::AdvancedStringFilter(adv));
    push(f, false);
    let mut adv = models::AdvancedStringFilter::new();
    adv.dollar_neq = Some("demo-work".into());
    let mut f = models::JobFilter::new();
    f.r_type = Some(models::StringFilterProperty::AdvancedStringFilter(adv));
    push(f, true);

    for st in [
        models::JobStateEnum::Created,
        models::JobStateEnum::Failed,
        models::JobStateEnum::Completed,
    ] {
        let mut f = models::JobFilter::new();
        f.state = Some(models::JobStateFilterProperty::JobStateEnum(st));
        push(f, true);
    }
    let mut adv = models::AdvancedJobStateFilter::new();
    adv.dollar_in = Some(vec![
        models::JobStateEnum::Failed,
        models::JobStateEnum::Created,
    ]);
    adv.dollar_neq = Some(models::JobStateEnum::Failed);
    let mut f = models::JobFilter::new();
    f.state = Some(models::JobStateFilterProperty::AdvancedJobStateFilter(adv));
    push(f, true);

    // Error, retries-left and time filters (#3983): exact in SQL.
    let mut f = models::JobFilter::new();
    f.error_message = Some(models::StringFilterProperty::String("boom".into()));
    push(f, true);
    for adv in [
        {
            let mut a = models::AdvancedStringFilter::new();
            a.dollar_exists = Some(false);
            a
        },
        {
            let mut a = models::AdvancedStringFilter::new();
            a.dollar_exists = Some(true);
            a.dollar_neq = Some("nope".into());
            a
        },
        {
            let mut a = models::AdvancedStringFilter::new();
            a.dollar_in = Some(vec!["boom".into(), "x".into()]);
            a.dollar_not_in = Some(vec!["x".into()]);
            a
        },
    ] {
        let mut f = models::JobFilter::new();
        f.error_message = Some(models::StringFilterProperty::AdvancedStringFilter(
            adv.clone(),
        ));
        push(f, true);
        let mut f = models::JobFilter::new();
        f.error_code = Some(models::StringFilterProperty::AdvancedStringFilter(adv));
        push(f, true);
    }
    for priority in [
        json!(0),
        json!({}),
        json!({ "$exists": true }),
        json!({ "$exists": false }),
        json!({ "$gte": 0, "$neq": 1 }),
        json!({ "$in": [] }),
    ] {
        push(priority_filter(priority), true);
    }
    for want in [true, false] {
        let mut f = models::JobFilter::new();
        f.has_failed_with_retries_left = Some(want);
        push(f, true);
    }
    // `$like` pushes its prefix; the matcher decides the pattern.
    for pat in ["bo*", "b?om", "*m", "boom", "zz*"] {
        let mut a = models::AdvancedStringFilter::new();
        a.dollar_like = Some(pat.into());
        let mut f = models::JobFilter::new();
        f.error_message = Some(models::StringFilterProperty::AdvancedStringFilter(a));
        push(f, false);
        let mut a = models::AdvancedStringFilter::new();
        a.dollar_like = Some(pat.replace("boom", "demo-work").replace("bo", "de"));
        let mut f = models::JobFilter::new();
        f.r_type = Some(models::StringFilterProperty::AdvancedStringFilter(a));
        push(f, false);
    }
    // Time filters around a real timestamp, `0` (absent for creationTime)
    // and `$exists`, for every time field.
    let dt = |ms: i64| chrono::DateTime::from_timestamp_millis(ms).expect("valid");
    let created = a.created_at_ms as i64;
    let updated = jobs
        .iter()
        .filter_map(|j| j.last_update_ms)
        .max()
        .unwrap_or(0) as i64;
    let deadline = jobs.iter().filter_map(|j| j.deadline_ms).max().unwrap_or(0) as i64;
    for (field, t) in [
        ("creationTime", created),
        ("lastUpdateTime", updated),
        ("endTime", updated),
        ("deadline", deadline),
    ] {
        let mut advs: Vec<models::AdvancedDateTimeFilter> = Vec::new();
        for exists in [Some(true), Some(false)] {
            let mut a = models::AdvancedDateTimeFilter::new();
            a.dollar_exists = exists;
            advs.push(a);
        }
        // `-5`: below every stored instant, and below `endTime`'s absent
        // sentinel (#4577), which must still never match a value operator.
        for v in [-5, 0, t - 1, t, t + 1] {
            let mut a = models::AdvancedDateTimeFilter::new();
            a.dollar_gte = Some(dt(v));
            advs.push(a);
            let mut a = models::AdvancedDateTimeFilter::new();
            a.dollar_lt = Some(dt(v));
            advs.push(a);
            let mut a = models::AdvancedDateTimeFilter::new();
            a.dollar_gt = Some(dt(v));
            a.dollar_lte = Some(dt(v + 10_000_000));
            a.dollar_neq = Some(dt(t));
            advs.push(a);
            let mut a = models::AdvancedDateTimeFilter::new();
            a.dollar_eq = Some(dt(v));
            advs.push(a);
            let mut a = models::AdvancedDateTimeFilter::new();
            a.dollar_in = Some(vec![dt(v), dt(0)]);
            a.dollar_exists = Some(false);
            advs.push(a);
        }
        let mut props: Vec<models::DateTimeFilterProperty> = advs
            .into_iter()
            .map(models::DateTimeFilterProperty::AdvancedDateTimeFilter)
            .collect();
        props.push(models::DateTimeFilterProperty::DateTimeUtc(dt(t)));
        for p in props {
            let mut f = models::JobFilter::new();
            match field {
                "creationTime" => f.creation_time = Some(p),
                "lastUpdateTime" => f.last_update_time = Some(p),
                "endTime" => f.end_time = Some(p),
                _ => f.deadline = Some(types::Nullable::Present(p)),
            }
            push(f, true);
        }
    }
    let mut f = models::JobFilter::new();
    f.deadline = Some(types::Nullable::Null);
    push(f, true);

    // Residual-only filters: the matcher runs over every candidate.
    let mut f = models::JobFilter::new();
    f.worker = Some(models::StringFilterProperty::String("worker-a".into()));
    push(f, false);
    out
}

/// Every filter × every indexed sort (and two fallback sorts) × first page,
/// offset page, a full forward cursor walk and a backward walk equals the
/// in-memory reference.
#[tokio::test]
async fn query_layer_job_search_matches_the_in_memory_reference() {
    let server = seeded(9, 2, 3).await;
    matches_the_reference(&server).await;
}

/// Every filter x sort x pagination shape agrees with the reference.
async fn matches_the_reference(server: &ServerImpl) {
    let sorts: Vec<Option<Vec<models::JobSearchQuerySortRequest>>> = vec![
        None,
        Some(sort("jobKey", true)),
        Some(sort("processInstanceKey", false)),
        Some(sort("elementInstanceKey", true)),
        Some(sort("type", false)),
        Some(sort("elementId", true)),
        Some(sort("processDefinitionId", false)),
        // Indexed since #4577 (absent ends first ascending, last descending).
        Some(sort("endTime", false)),
        Some(sort("endTime", true)),
        Some(sort("state", false)),
        Some(sort("worker", true)),
    ];
    for (filter, exact) in filters(server) {
        for s in &sorts {
            let base = |page: Option<models::SearchQueryPageRequest>| {
                let mut q = models::JobSearchQuery::new();
                q.filter = filter.clone();
                q.sort = s.clone();
                q.page = page;
                q
            };
            check(server, &base(None), exact).await;
            let mut off = models::OffsetPagination::new();
            off.from = Some(2);
            off.limit = Some(3);
            check(
                server,
                &base(Some(models::SearchQueryPageRequest::OffsetPagination(off))),
                exact,
            )
            .await;

            // Forward walk, two rows a page, to the end.
            let mut after: Option<String> = None;
            let mut last_end = None;
            for _ in 0..20 {
                let mut p = models::CursorForwardPagination::new();
                p.after = after.clone();
                p.limit = Some(2);
                let r = check(
                    server,
                    &base(Some(
                        models::SearchQueryPageRequest::CursorForwardPagination(p),
                    )),
                    exact,
                )
                .await
                .expect("a cursor the search issued is accepted");
                if r.items.is_empty() {
                    break;
                }
                last_end = cursor_of(&r.page.end_cursor);
                after = last_end.clone();
            }
            // Backward walk from the last row.
            let mut before = last_end;
            for _ in 0..20 {
                let mut p = models::CursorBackwardPagination::new();
                p.before = before.clone();
                p.limit = Some(2);
                let r = check(
                    server,
                    &base(Some(
                        models::SearchQueryPageRequest::CursorBackwardPagination(p),
                    )),
                    exact,
                )
                .await
                .expect("a cursor the search issued is accepted");
                if r.items.is_empty() || before.is_none() {
                    break;
                }
                before = cursor_of(&r.page.start_cursor);
            }
        }
    }
}

/// #3979: completed jobs moved to the cold table are still searched, with
/// the same items, order, cursors and totals as before the move.
#[tokio::test]
async fn job_search_is_unchanged_when_completed_jobs_go_cold() {
    let server = seeded(9, 2, 3).await;
    let done = server
        .activate_for_stream("demo-work", "worker-b", 2, 60_000, None)
        .await;
    assert_eq!(done.len(), 2, "activated");
    for job in &done {
        let key: u64 = job.job_key.0.parse().expect("numeric job key");
        server
            .complete_job_for_stream(key, Default::default(), None, None)
            .await
            .expect("complete commits")
            .wait()
            .await;
    }
    let completed = || {
        server
            .store
            .jobs()
            .iter()
            .filter(|j| j.state == nanobpmn_engine_core::JobState::Completed)
            .count()
    };
    for _ in 0..500 {
        if completed() == 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(completed(), 2, "the completed jobs projected");
    let all = || async {
        match server
            .search_jobs_impl(&Some(models::JobSearchQuery::new()))
            .await
            .expect("runs")
        {
            Resp::Status200_TheJobSearchResult(r) => (keys_of(&r), r.page.total_items),
            other => panic!("{other:?}"),
        }
    };
    let before = all().await;
    // #4322: the archiver yields the shard between batches with no lock held,
    // so a read issued during the pause runs instead of waiting for the pass
    // (it would deadlock here if the pause held the shard's locks).
    let mut pauses = Vec::new();
    let pass = server.store.archive_cold_jobs_paced(u64::MAX, 1, 100, |d| {
        pauses.push((d, server.store.jobs().len()))
    });
    assert_eq!(pass.moved, 2);
    assert!(!pass.backlog, "the shard drained within the cap");
    assert_eq!(pauses.len(), 2, "a pause after each full batch: {pauses:?}");
    for (d, seen) in &pauses {
        assert!(*d >= crate::readstore::ColdJobPacing::DEFAULT.min);
        assert!(*seen >= 2, "the read during the pause saw every job");
    }
    assert_eq!(all().await, before);
    matches_the_reference(&server).await;
}

/// A cursor naming a job the search does not match (or no job) is rejected,
/// as the reference rejects it.
#[tokio::test]
async fn a_foreign_cursor_is_rejected_like_the_reference() {
    let server = seeded(3, 1, 1).await;
    let failed = server
        .store
        .jobs()
        .into_iter()
        .find(|j| j.state == nanobpmn_engine_core::JobState::Failed)
        .expect("a failed job");
    let mut f = models::JobFilter::new();
    f.state = Some(models::JobStateFilterProperty::JobStateEnum(
        models::JobStateEnum::Created,
    ));
    for key in [failed.key, 424_242] {
        let mut p = models::CursorForwardPagination::new();
        p.after = Some(<u64 as query::CursorKey>::encode(key));
        let mut q = models::JobSearchQuery::new();
        q.filter = Some(f.clone());
        q.page = Some(models::SearchQueryPageRequest::CursorForwardPagination(p));
        assert!(check(&server, &q, true).await.is_none(), "rejected");
    }
}

/// The filter → SQL mapping: exact fields push, residual ones flag, and a
/// contradiction (`$exists: false`, a non-canonical key) matches nothing.
#[test]
fn job_pushdown_classifies_each_filter_field() {
    let mut f = models::JobFilter::new();
    f.r_type = Some(models::StringFilterProperty::String("t".into()));
    let p = job_pushdown(&f).expect("satisfiable");
    assert!(p.exact);
    assert_eq!(p.predicates.len(), 1);

    // Error, retries-left and time filters push exactly (#3983); a `$like`
    // pushes its prefix range and stays residual.
    let mut f = models::JobFilter::new();
    f.error_code = Some(models::StringFilterProperty::String("E".into()));
    f.has_failed_with_retries_left = Some(true);
    f.creation_time = Some(models::DateTimeFilterProperty::DateTimeUtc(
        chrono::DateTime::from_timestamp_millis(5).expect("valid"),
    ));
    let p = job_pushdown(&f).expect("satisfiable");
    assert!(p.exact);
    assert_eq!(p.predicates.len(), 4, "{:?}", p.predicates);

    let mut adv = models::AdvancedStringFilter::new();
    adv.dollar_like = Some("ab\\*c*".into());
    let mut f = models::JobFilter::new();
    f.error_message = Some(models::StringFilterProperty::AdvancedStringFilter(adv));
    let p = job_pushdown(&f).expect("satisfiable");
    assert!(!p.exact);
    assert_eq!(
        p.predicates,
        vec![
            Predicate::new("errorMessage", Op::Lt, vec![Value::Text("ab*d".into())]),
            Predicate::new("errorMessage", Op::Gte, vec![Value::Text("ab*c".into())]),
        ]
    );

    let mut f = models::JobFilter::new();
    f.job_key = Some(models::JobKeyFilterProperty::JobKey(models::JobKey(
        "01".into(),
    )));
    assert!(job_pushdown(&f).is_none(), "no stored key spells 01");

    let mut adv = models::AdvancedStringFilter::new();
    adv.dollar_exists = Some(false);
    let mut f = models::JobFilter::new();
    f.element_id = Some(models::StringFilterProperty::AdvancedStringFilter(adv));
    assert!(job_pushdown(&f).is_none());
}

fn priority_filter(priority: serde_json::Value) -> models::JobFilter {
    serde_json::from_value(json!({ "priority": priority })).expect("a job filter")
}

/// #4663 (review): any `priority` filter excludes a job stored without a
/// priority (`spec/jobs.yaml`), in the matcher and in SQL.
#[test]
fn a_priority_filter_excludes_jobs_without_a_stored_priority() {
    for (filter, matches_zero) in [
        (json!({}), true),
        (json!({ "$exists": true }), true),
        (json!({ "$exists": false }), false),
        (json!(0), true),
        (json!({ "$neq": 0 }), false),
        (json!({ "$neq": 1 }), true),
        (json!({ "$in": [] }), false),
    ] {
        let f = priority_filter(filter.clone());
        assert!(f.priority.is_some(), "{filter} is a filter");
        assert!(!match_priority(&f.priority, None), "{filter}");
        assert_eq!(
            match_priority(&f.priority, Some(0)),
            matches_zero,
            "{filter}"
        );
        // No predicate at all would let SQL return the NULL rows.
        if let Some(p) = job_pushdown(&f) {
            assert!(p.exact && !p.predicates.is_empty(), "{filter}");
            assert!(
                p.predicates.iter().all(|p| p.op != Op::IsNull),
                "{filter}: {:?}",
                p.predicates
            );
        }
    }
    assert!(job_pushdown(&priority_filter(json!({ "$exists": false }))).is_none());
    assert!(match_priority(&None, None), "no filter matches every job");
}

/// A `$like` literal prefix stops at the first wildcard, unescapes `\`,
/// and its upper bound is the least string above every extension.
#[test]
fn like_prefix_and_its_upper_bound() {
    assert_eq!(like_prefix("abc"), "abc");
    assert_eq!(like_prefix("ab*c"), "ab");
    assert_eq!(like_prefix("a?c"), "a");
    assert_eq!(like_prefix("*x"), "");
    assert_eq!(like_prefix("a\\?b*"), "a?b");
    assert_eq!(like_prefix("a\\"), "a");
    assert_eq!(prefix_upper_bound("ab").as_deref(), Some("ac"));
    assert_eq!(
        prefix_upper_bound("a\u{D7FF}").as_deref(),
        Some("a\u{E000}")
    );
    assert_eq!(
        prefix_upper_bound("a\u{10FFFF}").as_deref(),
        Some("b"),
        "carries past char::MAX"
    );
    assert_eq!(prefix_upper_bound("\u{10FFFF}"), None);
    assert_eq!(prefix_upper_bound(""), None);
}

/// Every REST job state maps to at least one stored state code.
#[test]
fn every_rest_job_state_has_a_stored_code() {
    for s in all_job_states() {
        assert!(!state_values(&job_state_enum(s).to_string()).is_empty());
    }
}

/// With a lookahead match beyond the page, `totalItems` is the matches seen
/// and `hasMoreTotalItems` promises strictly more (spec/search-models.yaml).
#[test]
fn a_residual_lookahead_reports_only_the_matches_seen() {
    assert_eq!(residual_page_total(3, true, false), (3, true));
    assert_eq!(residual_page_total(3, false, false), (3, false));
    assert_eq!(residual_page_total(3, false, true), (3, true));
}

/// Filter lists whose values together exceed the bind cap leave the largest
/// lists to the residual matcher, so SQL never binds more than the cap.
#[test]
fn combined_filter_lists_over_the_bind_cap_go_residual() {
    let keys = |n: usize, base: u64| -> Vec<String> {
        (0..n as u64).map(|i| (base + i).to_string()).collect()
    };
    let third = MAX_FILTER_PARAMS / 3 + 1;
    let mut f = models::JobFilter::new();
    let mut jk = models::AdvancedJobKeyFilter::new();
    jk.dollar_in = Some(keys(third, 1).into_iter().map(models::JobKey).collect());
    f.job_key = Some(models::JobKeyFilterProperty::AdvancedJobKeyFilter(jk));
    let mut pi = models::AdvancedProcessInstanceKeyFilter::new();
    pi.dollar_not_in = Some(
        keys(third, 1)
            .into_iter()
            .map(models::ProcessInstanceKey)
            .collect(),
    );
    f.process_instance_key =
        Some(models::ProcessInstanceKeyFilterProperty::AdvancedProcessInstanceKeyFilter(pi));
    let mut ty = models::AdvancedStringFilter::new();
    ty.dollar_in = Some(keys(third, 1));
    f.r_type = Some(models::StringFilterProperty::AdvancedStringFilter(ty));
    let p = job_pushdown(&f).expect("satisfiable");
    let bound: usize = p.predicates.iter().map(|p| p.values.len()).sum();
    assert!(bound <= MAX_FILTER_PARAMS, "{bound} bound values");
    assert!(
        !p.exact,
        "dropped lists are decided by the residual matcher"
    );
    assert_eq!(p.predicates.len(), 2);
}

/// The read scope's process ids join the filter's under the same bind cap
/// (#2704): a filter just under the cap plus a large scope must not exceed
/// SQLite's bind limit; what is dropped goes residual.
#[test]
fn read_scope_ids_stay_under_the_bind_cap() {
    let mut f = models::JobFilter::new();
    let mut ty = models::AdvancedStringFilter::new();
    ty.dollar_in = Some((0..MAX_FILTER_PARAMS).map(|i| i.to_string()).collect());
    f.r_type = Some(models::StringFilterProperty::AdvancedStringFilter(ty));
    let p = job_pushdown(&f).expect("satisfiable");
    let ids = (0..MAX_FILTER_PARAMS + 1000)
        .map(|i| format!("p{i}"))
        .collect();
    let p = visible_pushdown(p, &ReadScope::Only(ids)).expect("non-empty scope");
    let bound: usize = p.predicates.iter().map(|p| p.values.len()).sum();
    assert!(bound <= MAX_FILTER_PARAMS, "{bound} bound values");
    assert!(
        !p.exact,
        "dropped lists are decided by the residual matcher"
    );
}

/// A read that exhausts the row budget is the caller's to fix (narrow the
/// filter, or use a cursor): 400, never 500/501. A storage fault stays 500,
/// and a vanished cursor row is the cursor's own 400 in its direction.
#[test]
fn read_failures_map_to_the_declared_statuses() {
    let budget = JobsReadError::Store(ReadModelError::RowBudgetExceeded { budget: 3 });
    match read_failed(budget, None) {
        Resp::Status400_TheProvidedDataIsNotValid(p) => {
            assert!(format!("{p:?}").contains("cursor"), "{p:?}");
        }
        other => panic!("row budget: {other:?}"),
    }
    let fault = JobsReadError::Store(ReadModelError::UnknownField {
        resource: "jobs",
        field: "x".into(),
    });
    assert!(matches!(
        read_failed(fault, None),
        Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(_)
    ));
    for dir in [PageDirection::After, PageDirection::Before] {
        match read_failed(JobsReadError::BadCursor, Some(dir)) {
            Resp::Status400_TheProvidedDataIsNotValid(p) => {
                let field = if dir == PageDirection::After {
                    "after"
                } else {
                    "before"
                };
                assert!(format!("{p:?}").contains(field), "{p:?}");
            }
            other => panic!("bad cursor: {other:?}"),
        }
    }
}

/// The candidate-row budget is per request, not per shard: two shards that
/// each fit the budget alone but exceed it together exhaust it, and the
/// error carries the request's limit and every row scanned.
#[test]
fn row_budget_is_shared_across_shards() {
    let mut b = SharedBudget::new(10);
    let read = |rows_scanned| QueryStats {
        rows_scanned,
        ..QueryStats::default()
    };
    assert_eq!(b.next_shard().budget, RowBudget(10));
    b.charge(&read(6)); // shard 1 fits on its own
    assert_eq!(
        b.next_shard().budget,
        RowBudget(4),
        "shard 2 gets only the rest"
    );
    // Shard 2 would need 6 more (fits alone, not together): it exhausts.
    match b.exhausted() {
        JobsReadError::RowBudget { budget, scanned } => {
            assert_eq!(budget, 10, "reported against the request's limit");
            assert_eq!(scanned, 10);
        }
        other => panic!("{other:?}"),
    }
    b.charge(&read(u64::MAX));
    assert_eq!(
        b.next_shard().budget,
        RowBudget(0),
        "saturates, never wraps"
    );
}

/// An exhausted budget is a 400 that still records the rows it scanned, on
/// both the indexed and the fallback path (a 400 with zero rows scanned
/// would hide the most expensive requests from the metrics).
#[tokio::test]
async fn exhausted_budget_reports_rows_scanned() {
    let server = seeded(3, 0, 0).await;
    let spec = QuerySpec {
        predicates: vec![force_residual()],
        limit: 10,
        ..Default::default()
    };
    let opts = ReadOptions {
        budget: RowBudget(2),
        explain: false,
        split: None,
    };
    let mut residual = |_: &nanobpmn_read_model::query::rusqlite::Connection,
                        keys: &[i64],
                        _: &[Predicate]|
     -> Result<Vec<bool>, ReadModelError> { Ok(vec![true; keys.len()]) };
    for skip_rows_on_more in [false, true] {
        match server.read_jobs(&spec, opts, &mut residual, None, None, skip_rows_on_more) {
            Err(e @ JobsReadError::RowBudget { budget: 2, .. }) => {
                assert_eq!(e.rows_scanned(), 2);
                assert!(matches!(
                    read_failed(e, None),
                    Resp::Status400_TheProvidedDataIsNotValid(_)
                ));
            }
            other => panic!("{:?}", other.map(|r| r.page.items)),
        }
    }
}

/// Threads `search_jobs_blocking` ran on (all tests, any order).
static SEARCH_THREADS: std::sync::Mutex<Vec<std::thread::ThreadId>> =
    std::sync::Mutex::new(Vec::new());

pub(super) fn record_search_thread() {
    SEARCH_THREADS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(std::thread::current().id());
}

/// A job search reads SQLite and waits for read-pool connections, so it must
/// run on a blocking worker, never on the Tokio worker driving the request: a
/// slow search would otherwise stall every other route on that worker.
#[tokio::test(flavor = "current_thread")]
async fn job_search_runs_off_the_tokio_worker() {
    let server = seeded(3, 0, 0).await;
    let me = std::thread::current().id();
    let (search, tick) = tokio::join!(server.search_jobs_impl(&None), async {
        // A lightweight task on the same (only) Tokio worker still progresses.
        tokio::task::yield_now().await;
        true
    });
    assert!(tick);
    assert!(matches!(search, Ok(Resp::Status200_TheJobSearchResult(_))));
    let threads = SEARCH_THREADS.lock().unwrap_or_else(|e| e.into_inner());
    assert!(!threads.is_empty());
    assert!(!threads.contains(&me), "search ran on the Tokio worker");
}

/// A count-only page (`limit: 0`) with a residual filter counts the matches
/// (within the row budget), ignoring the offset, and returns no jobs; a
/// supplied cursor is still validated.
#[tokio::test]
async fn a_count_only_residual_search_counts_the_matches() {
    let server = seeded(5, 3, 0).await;
    let mut f = models::JobFilter::new();
    f.error_message = Some(models::StringFilterProperty::String("boom".into()));
    for from in [None, Some(2)] {
        let mut p = models::OffsetPagination::new();
        p.limit = Some(0);
        p.from = from;
        let mut q = models::JobSearchQuery::new();
        q.filter = Some(f.clone());
        q.page = Some(models::SearchQueryPageRequest::OffsetPagination(p));
        match server.search_jobs_impl(&Some(q)).await.expect("runs") {
            Resp::Status200_TheJobSearchResult(r) => {
                assert!(r.items.is_empty(), "from {from:?}");
                assert_eq!(r.page.total_items, 3, "from {from:?}");
                assert!(!r.page.has_more_total_items, "from {from:?}");
            }
            other => panic!("{other:?}"),
        }
    }
    let mut p = models::CursorForwardPagination::new();
    p.limit = Some(0);
    p.after = Some("bm90LWEtY3Vyc29y".into());
    let mut q = models::JobSearchQuery::new();
    q.filter = Some(f);
    q.page = Some(models::SearchQueryPageRequest::CursorForwardPagination(p));
    assert!(matches!(
        server.search_jobs_impl(&Some(q)).await.expect("runs"),
        Resp::Status400_TheProvidedDataIsNotValid(_)
    ));
}

/// #3880: an exact search's total is a budgeted count: exact up to the cap,
/// and the cap flagged as a lower bound (`total_capped`, reported as
/// `hasMoreTotalItems`) beyond it. The residual reads its candidates in
/// batches, and pages like the exact path.
#[tokio::test]
async fn exact_totals_are_capped_and_flag_more() {
    let server = seeded(5, 0, 0).await;
    let spec = QuerySpec {
        limit: 2,
        ..Default::default()
    };
    let opts = ReadOptions {
        budget: RowBudget(JOB_SEARCH_ROW_BUDGET),
        explain: false,
        split: None,
    };
    let batches = std::cell::Cell::new(0usize);
    let mut residual =
        |_: &nanobpmn_read_model::query::rusqlite::Connection, keys: &[i64], _: &[Predicate]| {
            batches.set(batches.get() + 1);
            Ok(vec![true; keys.len()])
        };
    for (cap, total, capped) in [(10, 5, false), (5, 5, false), (4, 4, true), (0, 0, true)] {
        let read = server
            .read_jobs(&spec, opts, &mut residual, Some((&[], cap)), None, false)
            .unwrap_or_else(|_| panic!("cap {cap} reads"));
        assert_eq!(
            (read.total, read.total_capped),
            (total, capped),
            "cap {cap}"
        );
        assert_eq!(read.page.items.len(), 2);
        assert!(read.page.has_more);
    }
    // The exact path never consults the residual.
    assert_eq!(batches.get(), 0);
    // A residual spec asks for whole batches, not one call per candidate.
    let residual_spec = QuerySpec {
        predicates: vec![force_residual()],
        limit: 4,
        ..Default::default()
    };
    let read = server
        .read_jobs(&residual_spec, opts, &mut residual, None, None, false)
        .unwrap_or_else(|_| panic!("residual reads"));
    assert_eq!(read.page.items.len(), 4);
    let batches = batches.get();
    assert!(
        batches >= 1 && batches <= server.store.shards().len(),
        "{batches}"
    );
}

/// `server`'s jobs split over two fresh shards: the first `split` keys on
/// one, the rest on the other.
fn two_shard_jobs(server: &ServerImpl, split: usize) -> ServerImpl {
    use nanobpmn_read_model::query::rusqlite::types::Value as SqlValue;
    let (_, src) = server.store.shards().into_iter().next().expect("a shard");
    let rows: Vec<Vec<SqlValue>> = src
        .with_read_conn(|c| {
            let mut stmt = c.prepare("SELECT * FROM jobs ORDER BY rowid")?;
            let cols = stmt.column_count();
            let rows = stmt
                .query_map([], |r| {
                    (0..cols)
                        .map(|i| r.get::<_, SqlValue>(i))
                        .collect::<Result<Vec<_>, _>>()
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .expect("read jobs");
    let shard = |part: &[Vec<SqlValue>]| {
        let store = readstore::ReadStore::open(None).expect("open");
        store
            .with_read_conn(|c| {
                for row in part {
                    let marks = vec!["?"; row.len()].join(", ");
                    c.execute(
                        &format!("INSERT INTO jobs VALUES ({marks})"),
                        nanobpmn_read_model::query::rusqlite::params_from_iter(row.iter()),
                    )?;
                }
                Ok(())
            })
            .expect("insert jobs");
        std::sync::Arc::new(store)
    };
    ServerImpl {
        store: std::sync::Arc::new(readstore::ReadModel::from_shards(vec![
            (0, shard(&rows[..split])),
            (1, shard(&rows[split..])),
        ])),
        ..ServerImpl::default()
    }
}

/// #3904: the fallback's match cap holds over every shard, not per shard.
/// Two shards that each fit the cap alone but exceed it together overflow
/// (the 400 path), and no more than `cap + 1` rows are loaded; matches that
/// fit the cap together still read in full.
#[tokio::test]
async fn fallback_cap_is_combined_across_shards() {
    let server = two_shard_jobs(&seeded(6, 0, 0).await, 3);
    assert_eq!(server.store.shards().len(), 2);
    let opts = ReadOptions {
        budget: RowBudget(JOB_SEARCH_ROW_BUDGET),
        explain: false,
        split: None,
    };
    let mut residual = |_: &nanobpmn_read_model::query::rusqlite::Connection,
                        keys: &[i64],
                        _: &[Predicate]|
     -> Result<Vec<bool>, ReadModelError> { Ok(vec![true; keys.len()]) };
    for preds in [vec![], vec![force_residual()]] {
        for (cap, overflow) in [(3, true), (4, true), (5, true), (6, false), (7, false)] {
            let spec = QuerySpec {
                predicates: preds.clone(),
                limit: cap,
                ..Default::default()
            };
            let read = server
                .read_jobs(&spec, opts, &mut residual, None, None, true)
                .unwrap_or_else(|_| panic!("cap {cap} reads"));
            assert_eq!(read.page.has_more, overflow, "cap {cap}");
            assert!(read.rows.len() <= cap + 1, "cap {cap}: {}", read.rows.len());
            if !overflow {
                assert_eq!(read.page.items.len(), 6, "cap {cap}");
                assert_eq!(read.rows.len(), 6, "cap {cap}");
            }
        }
    }
}

/// `for_each_matching_job` (#3949 A) visits exactly the jobs the in-memory
/// matcher selects, once each, in key order, for every differential filter,
/// whatever the page size (one-row pages walk every keyset boundary).
#[tokio::test]
async fn bulk_job_read_equals_the_matcher_for_every_filter_and_page_size() {
    let server = seeded(9, 2, 3).await;
    let jobs = server.store.jobs();
    for (filter, _) in filters(&server) {
        let mut want: Vec<u64> = jobs
            .iter()
            .filter(|j| filter.as_ref().is_none_or(|f| job_matches_filter(f, j)))
            .map(|j| j.key)
            .collect();
        want.sort_unstable();
        let pushdown = match &filter {
            None => Some(JobPushdown {
                predicates: Vec::new(),
                exact: true,
            }),
            Some(f) => job_pushdown(f),
        };
        for page_rows in [1, 2, 4, JOB_BULK_PAGE_ROWS] {
            let mut got = Vec::new();
            if let Some(p) = pushdown.clone() {
                let matches = |j: &readstore::JobRow| {
                    filter.as_ref().is_none_or(|f| job_matches_filter(f, j))
                };
                server
                    .for_each_matching_job_paged(
                        p.predicates,
                        p.exact,
                        &matches,
                        page_rows,
                        JOB_SEARCH_ROW_BUDGET,
                        &mut |j| got.push(j.key),
                    )
                    .expect("bulk read");
            }
            got.sort_unstable();
            assert_eq!(got, want, "filter {filter:?}, page {page_rows}");
        }
    }
}

/// The job-statistics `created` groups the full-table filter computes:
/// `(type, bucket) -> (count, max created)`, for `grouping`.
fn created_groups_by_filter(
    jobs: &[readstore::JobRow],
    from: u64,
    to: u64,
    ty: Option<&str>,
    grouping: CreatedJobGrouping,
) -> Vec<CreatedJobAgg> {
    let mut m: std::collections::BTreeMap<(Option<String>, u64), (u64, u64)> =
        std::collections::BTreeMap::new();
    for j in jobs {
        let at = j.created_at_ms;
        if at == 0 || at < from || at > to || ty.is_some_and(|t| t != j.job_type) {
            continue;
        }
        let t = grouping.by_type.then(|| j.job_type.clone());
        let b = grouping
            .buckets
            .map_or(0, |(res, last)| ((at - from) / res).min(last));
        let slot = m.entry((t, b)).or_insert((0, 0));
        slot.0 += 1;
        slot.1 = slot.1.max(at);
    }
    m.into_iter()
        .map(|((job_type, bucket), (count, last_ms))| CreatedJobAgg {
            job_type,
            bucket,
            count,
            last_ms,
        })
        .collect()
}

/// The job-statistics `created` aggregates (#3949) equal the pre-migration
/// full-table filter for every window edge, type and grouping, on one shard
/// and split over two.
#[tokio::test]
async fn created_job_aggregates_equal_the_full_table_filter() {
    let one = seeded(6, 1, 2).await;
    let jobs = one.store.jobs();
    let two = two_shard_jobs(&one, jobs.len() / 2);
    let mut times: Vec<u64> = jobs.iter().map(|j| j.created_at_ms).collect();
    times.sort_unstable();
    let (lo, hi) = (times[0], times[times.len() - 1]);
    let windows = [
        (0, u64::MAX / 4),
        (lo, hi),
        (lo, lo),
        (hi, hi),
        (lo.saturating_add(1), hi),
        (0, lo.saturating_sub(1)),
        (hi.saturating_add(1), hi.saturating_add(10)),
    ];
    for (from, to) in windows {
        let span = to.saturating_sub(from);
        for ty in [None, Some("demo-work"), Some("no-such-type")] {
            for by_type in [false, true] {
                for buckets in [None, Some((1, span)), Some((3, span / 3)), Some((1, 0))] {
                    let grouping = CreatedJobGrouping { by_type, buckets };
                    let want = created_groups_by_filter(&jobs, from, to, ty, grouping);
                    for server in [&one, &two] {
                        let got = server
                            .created_job_aggregates(from, to, ty, grouping)
                            .expect("aggregate read");
                        assert_eq!(
                            got, want,
                            "window [{from}, {to}], type {ty:?}, grouping {grouping:?}"
                        );
                    }
                }
            }
        }
    }
}

/// The statistics routes never visit rows, so they have no row budget
/// (#3949): over a store where a bulk walk exceeds a (small, test) budget,
/// the global statistics still count every job.
#[tokio::test]
async fn job_statistics_succeed_over_more_rows_than_the_budget() {
    let server = seeded(12, 0, 0).await;
    let n = server.store.jobs().len();
    let small = n / 2;
    let walk =
        server.for_each_matching_job_paged(Vec::new(), true, &|_| true, 1, small, &mut |_| {});
    assert!(
        matches!(walk, Err(JobsReadError::RowBudget { .. })),
        "the bulk walk exceeds a budget of {small}: {walk:?}"
    );
    let r = server
        .get_global_job_statistics_impl(&models::GetGlobalJobStatisticsQueryParams {
            from: chrono::DateTime::<chrono::Utc>::from_timestamp_millis(0).expect("ts"),
            to: chrono::DateTime::<chrono::Utc>::from_timestamp_millis(i64::MAX / 4_000)
                .expect("ts"),
            job_type: None,
        })
        .await;
    let Ok(apis::job::GetGlobalJobStatisticsResponse::Status200_GlobalJobMetrics(m)) = r else {
        panic!("global statistics failed: {r:?}");
    };
    assert_eq!(m.created.count, n as i64);
}

/// The bulk read walks each shard with its own cursor (#3949 A): no shard
/// rereads rows that another shard's progress discarded, so the rows scanned
/// stay linear in the jobs visited whatever the page size and shard split.
#[tokio::test]
async fn bulk_job_read_does_not_reread_rows_across_shards() {
    let base = seeded(12, 0, 0).await;
    let n = base.store.jobs().len();
    let split = n / 2;
    let server = two_shard_jobs(&base, split);
    for page_rows in [1, 2, 3] {
        let mut got = Vec::new();
        let scanned = server
            .for_each_matching_job_paged(
                Vec::new(),
                true,
                &|_| true,
                page_rows,
                JOB_SEARCH_ROW_BUDGET,
                &mut |j| got.push(j.key),
            )
            .expect("bulk read");
        got.sort_unstable();
        got.dedup();
        assert_eq!(got.len(), n, "page {page_rows}");
        // Each page scans its rows plus at most one has-more probe, and each
        // shard ends on one more probe: linear, not pages × shards.
        let bound = 2 * n as u64 + 2;
        assert!(
            scanned <= bound,
            "page {page_rows}: scanned {scanned} rows for {n} jobs (bound {bound})"
        );
    }
}

/// The job-statistics and batch routes read SQLite on a blocking worker,
/// never on the Tokio worker driving the request.
#[tokio::test(flavor = "current_thread")]
async fn job_statistics_read_runs_off_the_tokio_worker() {
    let server = seeded(3, 0, 0).await;
    let me = std::thread::current().id();
    // No clear: the buffer is process-global and parallel tests record into
    // it (clearing it here races `job_search_runs_off_the_tokio_worker`).
    let r = server
        .get_global_job_statistics_impl(&models::GetGlobalJobStatisticsQueryParams {
            from: chrono::DateTime::<chrono::Utc>::from_timestamp_millis(0).expect("ts"),
            to: chrono::DateTime::<chrono::Utc>::from_timestamp_millis(i64::MAX / 4_000)
                .expect("ts"),
            job_type: None,
        })
        .await;
    assert!(matches!(
        r,
        Ok(apis::job::GetGlobalJobStatisticsResponse::Status200_GlobalJobMetrics(_))
    ));
    let threads = SEARCH_THREADS.lock().unwrap_or_else(|e| e.into_inner());
    assert!(!threads.is_empty(), "no bulk read recorded");
    assert!(
        !threads.contains(&me),
        "statistics read ran on the Tokio worker"
    );
}

/// Hot and cold jobs are walked with independent cursors (#3949 A): a
/// residual filter that rejects every hot job and keeps only cold ones must
/// not rescan the hot table on every page, so the rows scanned stay linear in
/// the jobs of the shard whatever the page size.
#[tokio::test]
async fn bulk_job_read_does_not_rescan_hot_rows_per_cold_page() {
    let server = seeded(24, 0, 0).await;
    let done = server
        .activate_for_stream("demo-work", "worker-b", 6, 60_000, None)
        .await;
    assert_eq!(done.len(), 6, "activated");
    for job in &done {
        let key: u64 = job.job_key.0.parse().expect("numeric job key");
        server
            .complete_job_for_stream(key, Default::default(), None, None)
            .await
            .expect("complete commits")
            .wait()
            .await;
    }
    let completed = || {
        server
            .store
            .jobs()
            .iter()
            .filter(|j| j.state == nanobpmn_engine_core::JobState::Completed)
            .count()
    };
    for _ in 0..500 {
        if completed() == 6 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(server.store.archive_cold_jobs(u64::MAX, 1, 100), 6);
    let n = server.store.jobs().len();
    let cold = |j: &readstore::JobRow| j.state == nanobpmn_engine_core::JobState::Completed;
    let mut got = Vec::new();
    let scanned = server
        .for_each_matching_job_paged(
            Vec::new(),
            false,
            &cold,
            1,
            JOB_SEARCH_ROW_BUDGET,
            &mut |j| got.push(j.key),
        )
        .expect("bulk read");
    assert_eq!(got.len(), 6, "every cold job visited");
    // Each table is scanned once, plus at most one has-more probe per page.
    let bound = 2 * n as u64 + 2 * 6 + 4;
    assert!(
        scanned <= bound,
        "scanned {scanned} rows for {n} jobs (bound {bound})"
    );
}

/// A job archived from hot to cold after the hot walk visited it, but before
/// the cold walk reaches it, is visited once, not twice (#3949 A).
#[tokio::test]
async fn bulk_job_read_visits_a_job_archived_between_walks_once() {
    let server = seeded(8, 0, 0).await;
    let done = server
        .activate_for_stream("demo-work", "worker-b", 4, 60_000, None)
        .await;
    assert_eq!(done.len(), 4, "activated");
    for job in &done {
        let key: u64 = job.job_key.0.parse().expect("numeric job key");
        server
            .complete_job_for_stream(key, Default::default(), None, None)
            .await
            .expect("complete commits")
            .wait()
            .await;
    }
    let completed = || {
        server
            .store
            .jobs()
            .iter()
            .filter(|j| j.state == nanobpmn_engine_core::JobState::Completed)
            .count()
    };
    for _ in 0..500 {
        if completed() == 4 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(completed(), 4, "completed jobs projected");
    let n = server.store.jobs().len();
    let mut got = Vec::new();
    let mut archived = false;
    server
        .for_each_matching_job_paged(
            Vec::new(),
            true,
            &|_| true,
            1,
            JOB_SEARCH_ROW_BUDGET,
            &mut |j| {
                got.push(j.key);
                if !archived {
                    archived = true;
                    // The archiver runs mid-walk, after hot jobs were visited.
                    assert_eq!(server.store.archive_cold_jobs(u64::MAX, 1, 100), 4);
                }
            },
        )
        .expect("bulk read");
    let unique: std::collections::HashSet<u64> = got.iter().copied().collect();
    assert_eq!(unique.len(), got.len(), "a job was visited twice: {got:?}");
    assert_eq!(got.len(), n, "every job visited");
}
