// Pure logic for the Variables panel's scope (#4583), kept out of the React
// component so the Node test runner can cover it.
//
// A variable's `scope_key` is either the process instance key (global) or the
// key of one element instance, i.e. one run of an element. The panel always
// shows exactly one scope and never mixes the runs of an element.
// `element_instances` on the instance detail maps a scope key to its element
// and run. It may be absent (an older server or another data source) or
// partial, so every scope also stays reachable by its raw key.

import type { ElementInstance, Variable } from "./gen";

/** What the operator selected. `scopeKey` is null while an element has several
 * runs and none is chosen, or none is known. `elementId` is null for a scope
 * opened by its raw key. */
export type ScopeSelection = null | {
  /** The process instance the selection was made on. */
  instanceKey: string;
  elementId: string | null;
  scopeKey: string | null;
};

/** The selection as it applies to `instanceKey`: one made on another instance
 * is void. The Explorer keeps the detail mounted and only swaps the key. */
export function selectionFor(
  selection: ScopeSelection,
  instanceKey: string,
): ScopeSelection {
  return selection?.instanceKey === instanceKey ? selection : null;
}

/** The listed runs of one element in start order (the server's order). A
 * multi-instance body is a scope of its own beside the runs it spawned. */
export function runsOfElement(
  elementId: string,
  elementInstances: readonly ElementInstance[] | undefined,
): ElementInstance[] {
  return (elementInstances ?? []).filter((e) => e.element_id === elementId);
}

/** Select an element, and with it its only run when it has exactly one. The
 * run is fixed here, so a run that starts later can't change the view. */
export function selectElement(
  instanceKey: string,
  elementId: string,
  elementInstances: readonly ElementInstance[] | undefined,
): NonNullable<ScopeSelection> {
  const runs = runsOfElement(elementId, elementInstances);
  return {
    instanceKey,
    elementId,
    scopeKey: runs.length === 1 ? runs[0].key : null,
  };
}

/** One entry of the run picker. */
export interface RunOption {
  key: string;
  /** "Run 3 of 20", or "Multi-instance body". */
  label: string;
  startDateMs: number;
  state: string;
}

/** Number an element's runs, leaving a multi-instance body out of the count.
 * The server reports a body with its activity's type, so it is recognised as
 * the parent scope of other runs of the same element. */
export function runOptions(runs: readonly ElementInstance[]): RunOption[] {
  const parents = new Set(runs.map((e) => e.parent_scope_key));
  const isBody = (e: ElementInstance) => parents.has(e.key);
  const total = runs.filter((e) => !isBody(e)).length;
  let n = 0;
  return runs.map((e) => ({
    key: e.key,
    label: isBody(e) ? "Multi-instance body" : `Run ${++n} of ${total}`,
    startDateMs: e.start_date_ms,
    state: e.state,
  }));
}

/** Why no scope is shown for a selected element. */
export type NoScopeReason =
  /** Several runs, none chosen. */
  | "choose-run"
  /** It has no run in this instance. */
  | "not-run"
  /** No run is listed, but the list is partial, so there may be some. */
  | "not-listed"
  /** The data source does not map scopes to elements. */
  | "unmapped";

export interface ScopeView {
  /** "Global", "Local to Review PR" or "Scope 123". */
  heading: string;
  isGlobal: boolean;
  /** The element to mark as selected, or null. */
  elementId: string | null;
  /** The one scope shown, or null with `noScope` saying why. */
  scopeKey: string | null;
  noScope: NoScopeReason | null;
  /** The selected element's runs, for the picker. */
  runs: RunOption[];
  /** The scope's variables, sorted by name. */
  variables: Variable[];
  /** Whether the scope can take writes: the engine refuses ended runs. */
  writable: boolean;
}

/** The scope the panel shows for a selection. */
export function resolveScope(input: {
  instanceKey: string;
  variables: readonly Variable[];
  elementInstances: readonly ElementInstance[] | undefined;
  elementInstancesTotal?: number;
  selection: ScopeSelection;
}): ScopeView {
  const { instanceKey, elementInstances } = input;
  const selection = selectionFor(input.selection, instanceKey);
  const isGlobal = selection === null || selection.scopeKey === instanceKey;

  // Every key goes through the list, so a raw key that does resolve is named.
  const own = elementInstances?.find((e) => e.key === selection?.scopeKey);
  const elementId = isGlobal
    ? null
    : (selection.elementId ?? own?.element_id ?? null);
  const listed = elementId ? runsOfElement(elementId, elementInstances) : [];
  // A run that starts after the element was selected is shown right away.
  const scopeKey = isGlobal
    ? instanceKey
    : (selection.scopeKey ?? (listed.length === 1 ? listed[0].key : null));

  let noScope: NoScopeReason | null = null;
  if (scopeKey === null) {
    if (listed.length > 1) noScope = "choose-run";
    else if (!elementInstances) noScope = "unmapped";
    else if (isPartial(elementInstances, input.elementInstancesTotal))
      noScope = "not-listed";
    else noScope = "not-run";
  }

  const name = elementId && elementName(elementId, listed);
  const run = listed.find((e) => e.key === scopeKey);
  return {
    heading: isGlobal
      ? "Global"
      : name
        ? `Local to ${name}`
        : `Scope ${scopeKey}`,
    isGlobal,
    elementId,
    scopeKey,
    noScope,
    runs: runOptions(listed),
    variables: input.variables
      .filter((v) => v.scope_key === scopeKey)
      .sort((a, b) => compareNames(a.name, b.name)),
    writable: scopeKey !== null && (!run || run.state === "Active"),
  };
}

/** An element's name, or its id when no run carries one. */
function elementName(
  elementId: string,
  runs: readonly ElementInstance[],
): string {
  return runs.find((e) => e.element_name)?.element_name ?? elementId;
}

/** Fix the selection on the run the panel resolved for it. An element selected
 * before it ran has no run yet; once its first one shows, a later run must not
 * send the panel back to "choose a run". Returns `selection` itself when there
 * is nothing to fix. */
export function pinScope(
  selection: ScopeSelection,
  view: Pick<ScopeView, "isGlobal" | "scopeKey">,
): ScopeSelection {
  // A void selection (another instance's) resolves to the global view.
  if (!selection || selection.scopeKey !== null || view.isGlobal)
    return selection;
  return view.scopeKey === null
    ? selection
    : { ...selection, scopeKey: view.scopeKey };
}

/** Case-insensitive name order, with a stable tie-break. */
function compareNames(a: string, b: string): number {
  return (
    a.localeCompare(b, undefined, { numeric: true, sensitivity: "base" }) ||
    (a < b ? -1 : a > b ? 1 : 0)
  );
}

/** Whether the server listed only some of the element instances. */
export function isPartial(
  elementInstances: readonly ElementInstance[] | undefined,
  total: number | undefined,
): boolean {
  return total !== undefined && total > (elementInstances?.length ?? 0);
}

/** The variables whose name contains `query`, ignoring case. */
export function filterByName(
  variables: readonly Variable[],
  query: string,
): Variable[] {
  const q = query.trim().toLowerCase();
  return variables.filter((v) => v.name.toLowerCase().includes(q));
}

/** How many variables are local, i.e. hidden in the global view. */
export function localCount(
  instanceKey: string,
  variables: readonly Variable[],
): number {
  return variables.filter((v) => v.scope_key !== instanceKey).length;
}

/** One local scope that owns variables. */
export interface LocalScope {
  key: string;
  /** "Review PR", "Review PR · Run 2 of 5", or "Scope 123" when the data
   * source does not map the key to an element. */
  label: string;
  /** How many variables it owns. */
  count: number;
}

/** Every local scope that owns variables: listed runs in start order, then the
 * unmapped ones by key. The panel offers them all, because neither the diagram
 * (no XML, no DI) nor the Process Trace (evicted) is sure to lead to one. */
export function localScopes(
  instanceKey: string,
  variables: readonly Variable[],
  elementInstances: readonly ElementInstance[] | undefined,
): LocalScope[] {
  const counts = new Map<string, number>();
  for (const { scope_key: key } of variables) {
    if (key !== instanceKey) counts.set(key, (counts.get(key) ?? 0) + 1);
  }

  const byElement = new Map<string, ElementInstance[]>();
  for (const e of elementInstances ?? []) {
    const runs = byElement.get(e.element_id);
    if (runs) runs.push(e);
    else byElement.set(e.element_id, [e]);
  }
  const labels = new Map<string, string>();
  for (const [elementId, runs] of byElement) {
    const name = elementName(elementId, runs);
    for (const { key, label } of runOptions(runs))
      labels.set(key, runs.length > 1 ? `${name} · ${label}` : name);
  }

  const mapped = (elementInstances ?? []).flatMap(({ key }) => {
    const count = counts.get(key);
    return count ? [{ key, label: labels.get(key) ?? key, count }] : [];
  });
  const unmapped = [...counts]
    .filter(([key]) => !labels.has(key))
    .map(([key, count]) => ({ key, label: `Scope ${key}`, count }))
    .sort((a, b) => compareNames(a.key, b.key));
  return [...mapped, ...unmapped];
}
