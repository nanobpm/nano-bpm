# ADR 0073 — Declarative, pushdown-first read-model query layer

Status: **Accepted**
Date: 2026-12-18
Relates to: epic https://github.com/nanobpm/nano-bpm/issues/3641 (this decision); the opt-in
pushdown layer, https://github.com/nanobpm/nano-bpm/issues/1890; ADR 0064 (separate cargo
workspaces).

## Context

The read model (`read-model/`, one SQLite database per partition) answers every search route of the
gateway and of engine-wasm. Today most search handlers call an unbounded full-table loader
(`element_instances()`, `jobs()`, `try_agent_instances()`, `message_subscriptions()`,
`decision_instances()`, `process_instances()`, `incidents()`, `user_tasks()`, …), and
`server/crates/nano-search` filters, sorts and pages the whole table in memory. The opt-in pushdown
layer (`nano-search/src/pushdown.rs`, #1890) narrows candidates by equality for a few endpoints only.
At production scale (about 1.5M element instances, 600k jobs, 20k agent instances of ~25KB each) a
single search reads and deserialises the whole table while it holds the store's only connection
lock, so one slow search stalls every other route.

Fixing routes one by one does not scale and drifts: each fix invents its own SQL, its own paging and
its own idea of which filters are "safe" to push down.

## Decision

### 1. One declarative layer, one compiler

Each searchable resource is **declared**, not hand-coded (`read-model/src/query/field.rs`):

- `ResourceDecl { name, table, key_column, identity, fields, … }` — one table, its unique integer key
  and, when that key is not the row's identity, the declared fields that are (#3759).
- `FieldDecl { name, column, ty, ops, sortable }` — the API field, the column (or deterministic
  expression) it reads, its type, the operators pushed into SQL, and whether it may be a sort key
  (a sort column must be NOT NULL, because row-value keyset comparison does not order NULLs).
- `IndexDecl { name, table, columns, where_clause }` — declared **next to the fields** it serves.

One compiler (`query::compile`) turns a `QuerySpec` (a conjunction of `Predicate`s, an ordered
list of `Sort`s, a cursor, a direction and a page size) into:

- `WHERE` — `=`, `IS NOT`, `<`/`<=`/`>`/`>=`, `IN`, null-safe `NOT IN`, `IS NULL`/`IS NOT NULL`.
  Values are type-checked against the field; NULL is only expressible as `IsNull`. Camunda `$like`
  never uses SQLite's `GLOB` (stops at an embedded NUL) or `LIKE` (case-insensitive), which disagree
  with the in-memory matcher. It compiles to a range over the pattern's literal prefix
  (`name >= 'ab' AND name < 'ac'`), which an index seeks. That is exact for a pattern with no wildcard
  or only trailing `*`; any other pattern also stays a residual predicate, and one that starts with a
  wildcard has no prefix to seek, so it reads every row, within the row budget. A prefix may match
  most rows or almost none, so a page first reads in its own order for a bounded trial and seeks the
  prefix only when that runs out and a bounded probe finds few enough matches (`query::negation`). A
  residual pattern is read in chunks, which at most `SPARSE_ROWS` matches drive. Fields of type
  `ColumnType::Key` (engine keys, `u64` stored as `i64`) compare and sort in unsigned order in SQL,
  in cursors and in the in-memory order (`value_cmp`), like the implicit key tie-breaker.
- `ORDER BY sort1 dir1, …, tie-breaker` — the declared `identity` fields break ties when the resource
  has them, otherwise the key does; tie-breakers are always ascending.
- keyset pagination — rows strictly beyond the cursor's sort values and tie-breaker, `LIMIT n + 1`
  (flipped and reversed for `searchBefore`), never SQL `OFFSET`. The extra row answers
  "has more" without a `COUNT`.

Unknown fields and unsortable sorts are **errors** (fail closed), never ignored.

### 2. In-memory matcher fallback, and the matcher stays the reference

A predicate whose operator a field does not push down is returned as the **residual**. The read API
evaluates it in memory over the pushed-down candidate set, in keyset chunks, until a page is full.
The existing nano-search matchers remain the reference semantics: every family migration proves the
layer equal to them with the differential harness (§7) before it switches a route.

### 3. Narrow, then fetch — under an explicit row budget

`query::select_page` reads in two phases. Phase 1 selects only `(key, sort)`. Phase 2 hands the
page's keys to the caller's `fetch`, so wide columns (agent-instance blobs, variables) are read for
the returned page only. Phase 1 runs under an explicit `RowBudget`: a search that would scan more
candidates than its budget fails with `ReadModelError::RowBudgetExceeded`; it never degrades into a
silent full scan.

### 4. No unbounded loaders on request paths

Once every family has migrated, the unbounded `Vec` loaders become unreachable from request and
non-test server code, and a CI guard fails any server path that calls one (task
`remove-loaders-guard`).

### 5. Indexes declared with fields, applied idempotently

Each family's `INDEXES` are created at every store open by `query::resources::apply_indexes`
(`CREATE INDEX IF NOT EXISTS`). They live outside `SCHEMA` and the migration list in `store.rs`,
so a family adds an index without editing either. Names carry the `qx_` prefix, so they can never
collide with a `SCHEMA` index.

### 6. Read-only WAL connection pool

The layer executes only through `ReadStore::with_read_conn` (`read-model/src/query/conn.rs`). On a
file-backed store it is backed by a bounded pool of read-only connections to the same WAL file,
separate from the writer connection, so a slow search blocks neither the exporter nor other
searches. Each call runs inside one read transaction (one consistent committed snapshot), rolled
back on return. The pool opens connections lazily up to `NANOBPMN_READ_POOL_SIZE` (default 4,
minimum 2) per store; a caller that finds them all busy waits for one rather than falling back to
the writer. A long reader only delays how far a checkpoint can advance; it never blocks the writer.
In-memory stores (engine-wasm, `:memory:`, `file:` URIs) keep reading through their single
connection.

The row loaders outside the layer follow the same rule (#4392). They used to lock the writer
connection, so one whole-table read, or a prune, stalled every other search until it ended. Now:

- a read bounded by a key or served by an index takes a connection from the read pool
  (`ReadStore::read_conn`);
- a read that may walk a whole table takes one from a separate pool of two
  (`ReadStore::scan_conn`), so scans wait for each other and never use up the read pool;
- the unfiltered process-instance total falls back to the count published by the last export
  commit when the writer is busy (`instance_total`).

Reads are synchronous, and the server calls them from async code. The rule (#4791):

- a short keyed read may run inline: if it has to wait, the Tokio worker's other tasks move on (#4988);
- a read under a deadline runs on a blocking worker (`store_read::read`), because a wait inside the
  task would also stop the deadline. The worker keeps its permit until the read ends, even when the
  caller gave up;
- a read that may walk a table runs on a blocking worker too, under scan admission.

Production deadlines are set with `store_read::within` / `within_at`, which a source guard enforces. A
store read made directly under one panics in debug builds.

### 7. Observability, harnesses and benchmark

- Every search returns `QueryStats` (rows scanned, rows returned, statements, residual predicates
  and, on request, the `EXPLAIN QUERY PLAN`). The `metrics-bench` task wires them into per-route
  rows-scanned/returned metrics and a slow-query WARN carrying the route and plan.
- The WARN is logged once per request by `search::observe_route`, which the generated stubs wrap
  around every search route (#4392). It splits `elapsed_ms` into `wait_ms` (queued for a permit, a
  blocking worker, a connection or a lock) and `query_ms`, and `longest_wait` names what the
  longest wait was for. Independently, a shared read-model connection or lock held for more than
  1 s logs a WARN with the holder's source location and route (`read-model/src/hold.rs`).
- `query::testing::differential_walk` compares the layer with the in-memory reference over every
  page, forwards and backwards (results, order, `has_more`), per operator.
- `query::testing::{explain_spec, plan_uses_index, plan_scans}` assert that each declared filter
  is served by its index and never by a scan (a full walk of an index with no seek counts as one).
- `query::cost_scaling` is the generic cost-scaling guard (#3982): for every declared filter field ×
  pushed operator, every sortable field in both directions and every two-field `$eq` combination,
  it seeds a fixed matching set plus N and 4N non-matching rows and asserts the SQLite VM steps of
  the phase-1 page (both directions) and the count stay flat. Shapes that grow sit on each
  family's `COST_GAPS` allow-list (reason + tracking issue) or `PAIR_COST_RATCHET` count; both are
  ratchets that fail when a shape regresses and when one is fixed but still listed.
- A `LiteralGuard` marked `sole` (#4218) emits its literal term only when its predicate is the whole
  filter and the rows are counted or read in key order. It is for the common side of a flag, whose
  partial index holds nearly every row: without statistics SQLite would otherwise choose it over a
  selective filter's index. The pair ratchet only counts growing pairs, so it does not see such a
  swap; `no_retries_left_index_never_displaces_a_selective_one` pins the plans.
- An nwf-scale CI benchmark pre-registers every search route with a latency budget.

### 8. engine-wasm parity through `source.rs`

`nano-search`'s `ReadSource` gains `select_keys` (phase 1). The gateway's sharded read model runs it
on every shard and merges the pages (`query::merge_key_pages`, proven equal to a single store);
engine-wasm's in-memory `ReadStore` runs it directly. Both keep one pipeline.

## Seams (shared by every task of the epic)

**(a) Connection contract.** The query layer executes only through

```rust
impl ReadStore {
    pub fn with_read_conn<R>(
        &self,
        f: impl FnOnce(&rusqlite::Connection) -> Result<R, ReadModelError>,
    ) -> Result<R, ReadModelError>;
}
```

Nothing in `read-model/src/query/` takes the writer lock directly.

**(b) Per-family declaration modules.**
`read-model/src/query/resources/{jobs,message_subscriptions,decisions,process,element_instances,remaining,agent_wait}.rs`
each own `pub const RESOURCES: &[ResourceDecl]` and `pub const INDEXES: &[IndexDecl]`, registered in
`read-model/src/query/resources/mod.rs` (`FAMILIES`).

**(c) Per-family handler modules.**
`server/src/search/{jobs,message_subscriptions,decisions,process,element_instances,remaining,agent_wait}.rs`
hold the handlers as `impl ServerImpl` blocks; `main.rs` only declares `mod search` and the
generated API trait impl dispatches to the `*_impl` methods. A family migration never edits
`main.rs`.

**(d) `pushdown.rs`.** Migrations stop calling it from their own handler module but never delete
its code; `remove-loaders-guard` removes what is dead.

**(e) Route registry and benchmark** live in the server workspace (`metrics-bench`). `server/`
is a binary-only package, so neither the test nor the bench imports the router:

- `server/benches/search_routes/{agent_wait,decisions,element_instances,jobs,message_subscriptions,process,remaining}.rs`
  (+ `mod.rs`) list each family's routes: `operationId`, method, path, `budget_ms`,
  `expected_over_budget` and a `probe` (the read the handler issues, run on the fixture). Shared
  by `#[path]` with the test and the bench. A family migration replaces its probes with the
  query-layer read and flips `expected_over_budget` off.
- `server/tests/search_route_registry.rs` derives the server's search route set from the OpenAPI
  spec (`spec/*.yaml`, which the generated router is built from) joined with the `*_impl` fns of
  each `server/src/search/<family>.rs` (operation `fooBar` dispatches to `foo_bar_impl`), and
  asserts it equals the registry per family.
- `server/benches/search_route_bench.rs` (`make bench-search-routes`, nightly workflow
  `search-route-bench-nightly.yml`) builds the deterministic fixture
  `read-model/benches/fixture/` (smoke-tested by `read-model/tests/nwf_fixture.rs`), checks each
  route's median against its budget, then re-checks every in-budget route and a keyed point read
  while the heaviest route runs on another thread.
- Handlers report each query through `crate::search::observe_query(operation_id, &QueryStats,
  elapsed)`: metrics `nanobpm_search_rows_scanned_total`, `nanobpm_search_rows_returned_total` and
  `nanobpm_search_query_seconds`, labelled `route`, plus a WARN with route and plan at or above
  `NANOBPMN_SLOW_QUERY_WARN_MS` (default 500 ms). `searchElementInstances` reports its
  total count and its in-memory fallback too, not just the page read (#4485).

### Handler-to-family table (as moved out of `server/src/main.rs`)

| File | Functions |
|---|---|
| `server/src/search/jobs.rs` | `search_jobs_impl` |
| `server/src/search/message_subscriptions.rs` | `search_message_subscriptions_impl`, `search_correlated_message_subscriptions_impl`, `matched_message_subscriptions` |
| `server/src/search/decisions.rs` | `search_decision_instances_impl`, `search_decision_definitions_impl`, `search_decision_requirements_impl` |
| `server/src/search/process.rs` | `search_process_instances_impl`, `search_process_definitions_impl` |
| `server/src/search/element_instances.rs` | `search_element_instances_impl`, `search_element_instance_incidents_impl`, `get_process_definition_statistics_impl`, `get_process_instance_statistics_impl` (flow-node statistics) |
| `server/src/search/remaining.rs` | `search_incidents_impl`, `search_user_tasks_impl`, `search_variables_impl`, `search_resources_impl`, `search_cluster_variables_impl`, `search_audit_logs_impl`, `search_user_task_audit_logs_impl`, `search_agent_instance_history_impl`, `search_batch_operations_impl`, `search_batch_operation_items_impl` |
| `server/src/search/agent_wait.rs` | `search_agent_instances_impl`, `search_element_instance_wait_states_impl`, `collect_wait_states` |

On `main` each of these had exactly one definition (no cfg-split variants), and there are no
separate event-wait or message-start-subscription search handlers. Two handlers stay in `main.rs`
on purpose: `list_secrets_impl` (reads the secret store, not the read model) and
`get_process_instance_wait_state_statistics_impl` (a statistics route that calls
`collect_wait_states`). Non-search loader callers (`created_jobs_in_window`,
`update_jobs_batch_operation_impl`, `resolve_incident_operator`, get-by-key,
`server/src/instance_collection.rs`, …) are not moved; `remove-loaders-guard` owns them.

## Consequences

- Every search route costs O(page + index seek) once migrated, and the cost is visible per route.
- A family migration is a change to three files (declarations, handler, route registry) plus tests,
  so seven migrations can run in parallel without conflicts.
- SQL semantics must match the matchers exactly; the differential harness is the gate, and a
  predicate the compiler cannot express exactly stays residual.
- Phase 1 on the sharded gateway runs once per shard and merges, so each shard reads at most one
  page (plus residual chunks) per request.

## Known limits (found while migrating the families, #3641)

Read these before planning a migration onto the layer.

- **`key_column` must be one unique `INTEGER` column (or `rowid`).** Phase 2 fetches by it. A table
  whose real key is a composite or `TEXT` declares those fields as `identity`; they must be unique
  together and NOT NULL. A `rowid` is only shard-local, so without an `identity`
  `merge_key_pages` would treat different rows of two shards as duplicates. With one, use
  `merge_key_pages_sourced` and fetch each row by `(page, key)`.
- **`select_page` does not compute `totalItems`; counting is a separate read.**
  `query::count_matching` is exact and `query::count_matching_capped` stops at a cap and reports a
  lower bound. Both reject a predicate with no exact SQL form (for example `$like: a*b`), so a route with
  residual predicates must count through a budgeted key read instead. An exact count can read every
  matching index entry, so it is not bounded by the page size.
- **Offset pages are bounded.** The layer has no offset in `QuerySpec`: a handler serves `page.from`
  by reading `from + limit` keys and dropping the first `from`, up to `query::MAX_RESULT_WINDOW`.
  Deeper pages need a cursor.
- **Sorts need sortable fields.** A multi-field sort is supported, but every field must be declared
  `sortable` (so NOT NULL) and may appear once. A sort without a matching index still reads every
  candidate row in SQLite.
- **`QuerySpec` does not express aggregations (statistics routes).** A `GROUP BY` route needs its own
  SQL over a declared index (as `element_instances::instance_statistics` has); it is not a
  by-product of the search migration.
- **Never write through `with_read_conn`.** On file stores it hands out pooled read-only
  connections; DDL such as `CREATE INDEX` goes through the writer at open
  (`resources::apply_indexes`).
