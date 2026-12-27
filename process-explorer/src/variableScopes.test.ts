import { test } from "node:test";
import assert from "node:assert/strict";
import type { ElementInstance, Variable } from "./gen";
import {
  filterByName,
  localCount,
  resolveScope,
  selectElement,
  selectionFor,
  unmappedScopes,
  type ScopeSelection,
} from "./variableScopes.ts";

const INSTANCE = "1";

const v = (name: string, scope_key: string = INSTANCE): Variable => ({
  name,
  value: "1",
  scope_key,
});

const run = (
  key: string,
  element_id: string,
  extra: Partial<ElementInstance> = {},
): ElementInstance => ({
  key,
  element_id,
  element_name: null,
  element_type: "SERVICE_TASK",
  state: "Active",
  start_date_ms: Number(key),
  parent_scope_key: null,
  ...extra,
});

const VARIABLES = [
  v("zeta"),
  v("Alpha"),
  v("item", "11"),
  v("item", "12"),
  v("note", "20"),
  v("orphan", "99"),
];
const RUNS = [
  run("10", "Loop"),
  run("11", "Loop", { state: "Completed", parent_scope_key: "10" }),
  run("12", "Loop", { parent_scope_key: "10" }),
  run("20", "Review", { element_name: "Review PR" }),
  run("30", "Quiet"),
];

const view = (
  selection: ScopeSelection,
  elementInstances: ElementInstance[] | undefined = RUNS,
  elementInstancesTotal?: number,
) =>
  resolveScope({
    instanceKey: INSTANCE,
    variables: VARIABLES,
    elementInstances,
    elementInstancesTotal,
    selection,
  });
const names = (s: { variables: Variable[] }) => s.variables.map((x) => x.name);
const byKey = (scopeKey: string, elementId: string | null = null) => ({
  instanceKey: INSTANCE,
  elementId,
  scopeKey,
});

test("nothing selected: only global variables, sorted by name", () => {
  const s = view(null);
  assert.equal(s.heading, "Global");
  assert.equal(s.scopeKey, INSTANCE);
  assert.deepEqual(names(s), ["Alpha", "zeta"]);
  assert.equal(s.writable, true);
  assert.equal(localCount(INSTANCE, VARIABLES), 4);
});

test("an element with one run: its local variables only", () => {
  const s = view(selectElement(INSTANCE, "Review", RUNS));
  assert.equal(s.heading, "Local to Review PR");
  assert.equal(s.isGlobal, false);
  assert.equal(s.scopeKey, "20");
  assert.deepEqual(names(s), ["note"]);
});

test("several runs: none shown until one is chosen, and never mixed", () => {
  const s = view(selectElement(INSTANCE, "Loop", RUNS));
  assert.equal(s.scopeKey, null);
  assert.equal(s.noScope, "choose-run");
  assert.deepEqual(names(s), []);
  assert.equal(s.writable, false);
  assert.deepEqual(
    s.runs.map((r) => [r.key, r.label]),
    [
      ["10", "Multi-instance body"],
      ["11", "Run 1 of 2"],
      ["12", "Run 2 of 2"],
    ],
  );

  const chosen = view(byKey("12", "Loop"));
  assert.deepEqual(chosen.variables, [v("item", "12")]);
  assert.equal(chosen.writable, true);
  assert.equal(chosen.runs.length, 3);
});

test("an ended run is readable but takes no writes", () => {
  const s = view(byKey("11", "Loop"));
  assert.deepEqual(names(s), ["item"]);
  assert.equal(s.writable, false);
});

test("a run that starts later does not change the shown run", () => {
  const selection = selectElement(INSTANCE, "Review", RUNS);
  const s = view(selection, [...RUNS, run("21", "Review")]);
  assert.equal(s.scopeKey, "20");
});

test("an element selected before it runs shows its first run", () => {
  const selection = selectElement(INSTANCE, "Later", RUNS);
  assert.equal(view(selection).noScope, "not-run");
  assert.equal(view(selection, [...RUNS, run("40", "Later")]).scopeKey, "40");
});

test("an element with no local variables is an empty, writable scope", () => {
  const s = view(selectElement(INSTANCE, "Quiet", RUNS));
  assert.equal(s.scopeKey, "30");
  assert.equal(s.noScope, null);
  assert.deepEqual(names(s), []);
  assert.equal(s.writable, true);
});

test("a partial list never claims that an element has not run", () => {
  const selection = selectElement(INSTANCE, "Later", RUNS);
  assert.equal(view(selection, RUNS, 5).noScope, "not-run");
  assert.equal(view(selection, RUNS, 5000).noScope, "not-listed");
});

test("an unknown scope key stays reachable by key", () => {
  assert.deepEqual(unmappedScopes(INSTANCE, VARIABLES, RUNS), [
    { key: "99", count: 1 },
  ]);
  const s = view(byKey("99"));
  assert.equal(s.heading, "Scope 99");
  assert.deepEqual(names(s), ["orphan"]);
});

test("missing field: global works, scopes are reachable by key, a trace row resolves", () => {
  const at = (selection: ScopeSelection) =>
    resolveScope({
      instanceKey: INSTANCE,
      variables: VARIABLES,
      elementInstances: undefined,
      selection,
    });
  assert.deepEqual(names(at(null)), ["Alpha", "zeta"]);
  assert.equal(
    at(selectElement(INSTANCE, "Review", undefined)).noScope,
    "unmapped",
  );
  assert.deepEqual(
    unmappedScopes(INSTANCE, VARIABLES, undefined).map((s) => s.key),
    ["11", "12", "20", "99"],
  );
  const fromTrace = at(byKey("20", "Review"));
  assert.equal(fromTrace.heading, "Local to Review");
  assert.deepEqual(names(fromTrace), ["note"]);
});

test("a selection made on another instance is void", () => {
  const selection = selectElement("other", "Review", RUNS);
  assert.equal(selectionFor(selection, INSTANCE), null);
  assert.equal(selectionFor(selection, "other"), selection);
  assert.equal(view(selection).heading, "Global");
});

test("filterByName is a case-insensitive substring match", () => {
  const list = [v("orderId"), v("ORDER_total"), v("amount")];
  assert.deepEqual(
    filterByName(list, " order ").map((x) => x.name),
    ["orderId", "ORDER_total"],
  );
  assert.equal(filterByName(list, "").length, 3);
  assert.equal(filterByName(list, "nope").length, 0);
});
