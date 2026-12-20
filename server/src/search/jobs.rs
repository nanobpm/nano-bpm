//! `jobs` search family handlers (ADR 0073, epic #3641).
//!
//! Moved verbatim out of `main.rs`; `main.rs` (and the generated API trait
//! impl in `stub_impls.rs`) only dispatch here. A family migration onto the
//! read-model query layer edits this file, never `main.rs`.

#[allow(
    unused_imports,
    reason = "handlers moved verbatim from main.rs share its imports"
)]
use crate::*;

impl ServerImpl {
    pub(crate) async fn search_jobs_impl(
        &self,
        body: &Option<models::JobSearchQuery>,
    ) -> Result<apis::job::SearchJobsResponse, ()> {
        use apis::job::SearchJobsResponse as Resp;

        let started = std::time::Instant::now();
        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        // Indexed candidates (#1890); the shared matcher still runs over them.
        let jobs = match filter {
            Some(f) => self
                .store
                .jobs_matching(&nanobpmn_search::pushdown::job_pushdown(f)),
            None => self.store.jobs(),
        };

        let mut matched: Vec<&readstore::JobRow> = jobs
            .iter()
            .filter(|job| filter.is_none_or(|f| job_matches_filter(f, job)))
            .collect();

        let roots = readstore::RootResolver::new(|k| self.store.process_instance(k));
        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::JobSearchQuerySortRequest| (r.field.clone(), r.order),
        );
        query::sort_items(
            &mut matched,
            &sort,
            |job, field| job_sort_val(job, field),
            |job| job.key,
        );

        let sorted: Vec<(u64, &readstore::JobRow)> =
            matched.into_iter().map(|job| (job.key, job)).collect();
        // Per-route metrics + slow-query WARN (#3641). Until this route moves
        // onto the query layer, its "scan" is every candidate row loaded. A
        // rejected cursor is observed too (zero rows returned): the candidates
        // were already loaded and sorted, so its cost must not go unrecorded.
        let observe = |returned: usize| {
            crate::search::observe_query(
                "searchJobs",
                &nanobpmn_read_model::query::QueryStats {
                    rows_scanned: jobs.len() as u64,
                    rows_returned: returned as u64,
                    ..Default::default()
                },
                started.elapsed(),
            );
        };
        let page = match query::paginate(sorted, body.as_ref().and_then(|q| q.page.as_ref())) {
            Ok(page) => page,
            Err(e) => {
                observe(0);
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                    crate::invalid_cursor_problem(&e),
                ));
            }
        };
        let items: Vec<models::JobSearchResult> = page
            .items
            .into_iter()
            .map(|job| job_search_result(job, &roots))
            .collect();
        observe(items.len());

        Ok(Resp::Status200_TheJobSearchResult(
            models::JobSearchQueryResult::new(page.response, items),
        ))
    }
}
