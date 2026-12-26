// Pure filter logic for the Process Instances Explorer, kept out of the React
// component so it can be unit-tested with the Node test runner (no DOM).
//
// The Explorer filters the instance list by lifecycle **state** and by whether
// an instance carries an open **incident**. Both are applied server-side (so the
// pager total stays correct) and both are reflected in the URL query string so a
// filtered view is deep-linkable / reload-stable.
//
// URL contract (mirrors the existing `?instance=` deep-link pattern):
//   - `state=Active|Suspended|Completed|Terminated`  (absent = All)
//   - `incident=1`                          (absent = no incident constraint)
//   - `process=<bpmnProcessId>`             (absent = every process)
//   - `version=<n>`                         (absent = All versions; only read
//                                            together with `process`)
//   - `archive=1`                           (absent = hot read model only;
//                                            present = include the history
//                                            archive, `include=archive`)
//   - `view=processes`                      (the process definitions list
//                                            instead of the instance list)

/**
 * The name of the deep-link query param that preselects — and, on a narrow
 * (mobile) viewport, navigates to — a single instance: `?instance=<key>`. This
 * is the live consumer end of the Urban → Console deep-link contract, so the
 * wire name lives in exactly one place that the Explorer and any standalone
 * `/console/explorer?instance=<key>` landing (unit A6) both read.
 */
export const INSTANCE_DEEP_LINK_PARAM = "instance";

/**
 * Read the `?instance=<key>` deep-link target from the URL, or `null` when it is
 * absent or blank. A whitespace-only value is treated as absent so a malformed
 * link degrades to the plain list rather than fetching a bogus key.
 */
export function readInstanceParam(params: URLSearchParams): string | null {
  const key = params.get(INSTANCE_DEEP_LINK_PARAM);
  if (key == null) return null;
  const trimmed = key.trim();
  return trimmed === "" ? null : trimmed;
}

/**
 * Which pane the *stacked* (mobile) Explorer shows: the instance **list** when
 * nothing is selected, or the **detail** once an instance is selected. This is
 * exactly what makes `?instance=<key>` land on the detail on mobile — the
 * deep-link sets the selection (see {@link readInstanceParam}), and a set
 * selection resolves to the detail view here, rather than merely preselecting a
 * row in an off-screen desktop pane. Unit A6's standalone
 * `/console/explorer?instance=<key>` landing relies on this behaviour.
 */
export function explorerStackView(selected: string | null): "list" | "detail" {
  return selected != null && selected !== "" ? "detail" : "list";
}

/** The lifecycle states the console can filter on (the console-api enum). */
export type InstanceStateFilter =
  "Active" | "Suspended" | "Completed" | "Terminated";

export const INSTANCE_STATE_FILTERS: readonly InstanceStateFilter[] = [
  "Active",
  "Suspended",
  "Completed",
  "Terminated",
];

/** The parsed, normalized filter selection driving the instance query. */
export type ExplorerFilters = {
  /** Selected state, or `undefined` for "All" (no state constraint). */
  state?: InstanceStateFilter;
  /** When true, restrict to instances with an open incident. */
  hasIncident: boolean;
  /** BPMN process id to restrict to (absent = every process). */
  processDefinitionId?: string;
  /** Version of {@link processDefinitionId} (absent = All versions). */
  processDefinitionVersion?: number;
  /** When true, the list also reads the history archive (#1783). This widens
   *  the result rather than constraining it, so it is not an "active filter". */
  includeArchive?: boolean;
};

/** `?archive=1` includes archived (evicted) history in the list. */
export const ARCHIVE_PARAM = "archive";

/** The URL params of the definition filters (#2874). */
export const PROCESS_FILTER_PARAM = "process";
export const VERSION_FILTER_PARAM = "version";
/** `?view=processes` shows the process definitions list. */
export const VIEW_PARAM = "view";
export type ExplorerView = "instances" | "processes";

/** Which list the Explorer shows: instances (default) or process definitions. */
export function parseExplorerView(params: URLSearchParams): ExplorerView {
  return params.get(VIEW_PARAM) === "processes" ? "processes" : "instances";
}

/** A positive integer version, or undefined for anything else. */
function parseVersion(value: string | null): number | undefined {
  if (value == null || !/^[1-9][0-9]{0,8}$/.test(value.trim())) {
    return undefined;
  }
  return Number(value.trim());
}

/** The `state` query param the console API accepts (undefined = All). */
function isStateFilter(value: string | null): value is InstanceStateFilter {
  return INSTANCE_STATE_FILTERS.includes(value as InstanceStateFilter);
}

/**
 * Derive the active filters from URL search params. Unknown / absent values
 * fall back to the unconstrained defaults (All states, no incident constraint),
 * so a malformed deep-link degrades to the full list rather than erroring.
 */
export function parseExplorerFilters(params: URLSearchParams): ExplorerFilters {
  const stateParam = params.get("state");
  const filters: ExplorerFilters = {
    state: isStateFilter(stateParam) ? stateParam : undefined,
    hasIncident: params.get("incident") === "1",
  };
  if (params.get(ARCHIVE_PARAM) === "1") filters.includeArchive = true;
  const process = params.get(PROCESS_FILTER_PARAM)?.trim();
  if (process) {
    filters.processDefinitionId = process;
    // A version means nothing without its process, so it is read only here.
    const version = parseVersion(params.get(VERSION_FILTER_PARAM));
    if (version !== undefined) filters.processDefinitionVersion = version;
  }
  return filters;
}

/** Whether any filter dimension is constrained. */
export function hasActiveFilters(filters: ExplorerFilters): boolean {
  return (
    filters.state !== undefined ||
    filters.hasIncident ||
    filters.processDefinitionId !== undefined
  );
}

/** Whether a definition (process / version) filter is constrained. */
export function hasDefinitionFilter(filters: ExplorerFilters): boolean {
  return filters.processDefinitionId !== undefined;
}

/** The `listInstances` query object shape for the filter dimensions. */
export type InstanceQueryFilters = {
  state?: InstanceStateFilter;
  hasIncident?: boolean;
  processDefinitionId?: string;
  processDefinitionVersion?: number;
  include?: "archive";
};

/**
 * Build the `query` filter fields passed to `listInstances`. Omits a dimension
 * entirely when unconstrained so "no param = current behaviour" holds on the
 * wire (an omitted param means no constraint, byte-for-byte the old request).
 */
export function toInstanceQuery(
  filters: ExplorerFilters,
): InstanceQueryFilters {
  const query: InstanceQueryFilters = {};
  if (filters.state) query.state = filters.state;
  if (filters.hasIncident) query.hasIncident = true;
  if (filters.processDefinitionId !== undefined) {
    query.processDefinitionId = filters.processDefinitionId;
    if (filters.processDefinitionVersion !== undefined) {
      query.processDefinitionVersion = filters.processDefinitionVersion;
    }
  }
  if (filters.includeArchive) query.include = "archive";
  return query;
}

/**
 * A stable, serializable representation of the filters for a React Query
 * `queryKey`, so each distinct filter combination caches (and refetches)
 * independently while sharing the `["instances"]` prefix that live SSE
 * invalidation targets.
 */
export function filtersQueryKey(
  filters: ExplorerFilters,
): [string | null, boolean, string | null, number | null, boolean] {
  return [
    filters.state ?? null,
    filters.hasIncident,
    filters.processDefinitionId ?? null,
    filters.processDefinitionVersion ?? null,
    filters.includeArchive === true,
  ];
}

/** A single change to one filter dimension. */
export type FilterChange =
  | { kind: "state"; state?: InstanceStateFilter }
  | { kind: "hasIncident"; hasIncident: boolean }
  /** Select a process (or none). Always clears the version: versions belong
   *  to one process. Also leaves the process definitions view. */
  | { kind: "process"; processDefinitionId?: string }
  | { kind: "version"; version?: number }
  | { kind: "includeArchive"; includeArchive: boolean };

/**
 * Apply a filter change to the current search params, returning the next params
 * to push. Callers pair this with a reset of the pager to page 0 (see
 * {@link shouldResetPageOnFilterChange}) so a narrowed set never leaves the user
 * stranded on an out-of-range page. Other params (e.g. `instance`) are
 * preserved untouched.
 */
export function applyFilterChange(
  current: URLSearchParams,
  change: FilterChange,
): URLSearchParams {
  const next = new URLSearchParams(current);
  if (change.kind === "state") {
    if (change.state) next.set("state", change.state);
    else next.delete("state");
  } else if (change.kind === "hasIncident") {
    if (change.hasIncident) next.set("incident", "1");
    else next.delete("incident");
  } else if (change.kind === "process") {
    next.delete(VERSION_FILTER_PARAM);
    next.delete(VIEW_PARAM);
    const id = change.processDefinitionId?.trim();
    if (id) next.set(PROCESS_FILTER_PARAM, id);
    else next.delete(PROCESS_FILTER_PARAM);
  } else if (change.kind === "includeArchive") {
    if (change.includeArchive) next.set(ARCHIVE_PARAM, "1");
    else next.delete(ARCHIVE_PARAM);
  } else {
    if (change.version !== undefined && change.version > 0) {
      next.set(VERSION_FILTER_PARAM, String(change.version));
    } else next.delete(VERSION_FILTER_PARAM);
  }
  return next;
}

/**
 * Whether a filter change should reset the pager to the first page. Always true
 * — the filtered set can be smaller than the current page offset — but exposed
 * as a named predicate so the intent is explicit and testable.
 */
export function shouldResetPageOnFilterChange(): boolean {
  return true;
}

/**
 * Switch between the instance list and the process definitions list, keeping
 * every other param.
 */
export function applyViewChange(
  current: URLSearchParams,
  view: ExplorerView,
): URLSearchParams {
  const next = new URLSearchParams(current);
  if (view === "processes") next.set(VIEW_PARAM, "processes");
  else next.delete(VIEW_PARAM);
  return next;
}

/**
 * The definition filters a data source cannot honour, as user-facing names.
 * A source that has no `definitions` capability would otherwise silently
 * ignore `?process=` / `?version=` and show an unfiltered list, so the Explorer
 * shows an error instead of the list whenever this is non-empty.
 */
export function unsupportedFilters(
  filters: ExplorerFilters,
  supportsDefinitions: boolean,
): string[] {
  if (supportsDefinitions || !hasDefinitionFilter(filters)) return [];
  const out = ["process"];
  if (filters.processDefinitionVersion !== undefined) out.push("version");
  return out;
}
