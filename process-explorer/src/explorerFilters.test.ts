import { test } from "node:test";
import assert from "node:assert/strict";
import {
  applyFilterChange,
  applyViewChange,
  hasActiveFilters,
  parseExplorerView,
  unsupportedFilters,
  explorerStackView,
  filtersQueryKey,
  INSTANCE_DEEP_LINK_PARAM,
  INSTANCE_STATE_FILTERS,
  parseExplorerFilters,
  readInstanceParam,
  shouldResetPageOnFilterChange,
  toInstanceQuery,
} from "./explorerFilters.ts";

test("parseExplorerFilters returns the unconstrained defaults for empty params", () => {
  const filters = parseExplorerFilters(new URLSearchParams());
  assert.deepEqual(filters, { state: undefined, hasIncident: false });
});

test("parseExplorerFilters reads a valid state and the incident flag", () => {
  const filters = parseExplorerFilters(
    new URLSearchParams("state=Active&incident=1"),
  );
  assert.deepEqual(filters, { state: "Active", hasIncident: true });
});

test("parseExplorerFilters ignores an unknown state value (falls back to All)", () => {
  const filters = parseExplorerFilters(new URLSearchParams("state=Bogus"));
  assert.equal(filters.state, undefined);
});

test("INSTANCE_STATE_FILTERS offers Suspended between Active and the terminal states", () => {
  // Drives both the desktop segmented group and the mobile chip row, so this is
  // the single source that makes "Suspended" a selectable filter option.
  assert.deepEqual(INSTANCE_STATE_FILTERS, [
    "Active",
    "Suspended",
    "Completed",
    "Terminated",
  ]);
});

test("parseExplorerFilters reads the Suspended state and round-trips it to the query", () => {
  const filters = parseExplorerFilters(new URLSearchParams("state=Suspended"));
  assert.deepEqual(filters, { state: "Suspended", hasIncident: false });
  assert.deepEqual(toInstanceQuery(filters), { state: "Suspended" });
  assert.deepEqual(filtersQueryKey(filters), [
    "Suspended",
    false,
    null,
    null,
    false,
  ]);
});

test("parseExplorerFilters treats any incident value other than '1' as unchecked", () => {
  assert.equal(
    parseExplorerFilters(new URLSearchParams("incident=true")).hasIncident,
    false,
  );
  assert.equal(
    parseExplorerFilters(new URLSearchParams("incident=0")).hasIncident,
    false,
  );
});

test("toInstanceQuery omits unconstrained dimensions (no param = current behaviour)", () => {
  assert.deepEqual(
    toInstanceQuery({ state: undefined, hasIncident: false }),
    {},
  );
});

test("toInstanceQuery includes only the constrained dimensions", () => {
  assert.deepEqual(
    toInstanceQuery({ state: "Completed", hasIncident: false }),
    {
      state: "Completed",
    },
  );
  assert.deepEqual(toInstanceQuery({ state: undefined, hasIncident: true }), {
    hasIncident: true,
  });
  assert.deepEqual(toInstanceQuery({ state: "Active", hasIncident: true }), {
    state: "Active",
    hasIncident: true,
  });
});

test("filtersQueryKey is stable and distinguishes combinations", () => {
  assert.deepEqual(filtersQueryKey({ state: undefined, hasIncident: false }), [
    null,
    false,
    null,
    null,
    false,
  ]);
  assert.deepEqual(filtersQueryKey({ state: "Active", hasIncident: true }), [
    "Active",
    true,
    null,
    null,
    false,
  ]);
  assert.deepEqual(
    filtersQueryKey({
      hasIncident: false,
      processDefinitionId: "order",
      processDefinitionVersion: 3,
    }),
    [null, false, "order", 3, false],
  );
});

test("applyFilterChange sets and clears the state param", () => {
  const set = applyFilterChange(new URLSearchParams(), {
    kind: "state",
    state: "Terminated",
  });
  assert.equal(set.get("state"), "Terminated");

  const cleared = applyFilterChange(set, { kind: "state", state: undefined });
  assert.equal(cleared.get("state"), null);
});

test("applyFilterChange sets incident=1 and removes it when unchecked", () => {
  const set = applyFilterChange(new URLSearchParams(), {
    kind: "hasIncident",
    hasIncident: true,
  });
  assert.equal(set.get("incident"), "1");

  const cleared = applyFilterChange(set, {
    kind: "hasIncident",
    hasIncident: false,
  });
  assert.equal(cleared.get("incident"), null);
});

test("applyFilterChange preserves unrelated params (e.g. instance deep-link)", () => {
  const next = applyFilterChange(new URLSearchParams("instance=42"), {
    kind: "state",
    state: "Active",
  });
  assert.equal(next.get("instance"), "42");
  assert.equal(next.get("state"), "Active");
});

test("a filter change always resets the pager to the first page", () => {
  assert.equal(shouldResetPageOnFilterChange(), true);
});

test("INSTANCE_DEEP_LINK_PARAM is the stable `instance` wire name", () => {
  assert.equal(INSTANCE_DEEP_LINK_PARAM, "instance");
});

test("readInstanceParam returns null when the param is absent", () => {
  assert.equal(readInstanceParam(new URLSearchParams()), null);
});

test("readInstanceParam returns the trimmed key when present", () => {
  assert.equal(
    readInstanceParam(new URLSearchParams("instance=abc-123")),
    "abc-123",
  );
  assert.equal(
    readInstanceParam(new URLSearchParams("instance=%20abc%20")),
    "abc",
  );
});

test("readInstanceParam treats a blank/whitespace-only value as absent", () => {
  assert.equal(readInstanceParam(new URLSearchParams("instance=")), null);
  assert.equal(readInstanceParam(new URLSearchParams("instance=%20%20")), null);
});

test("explorerStackView shows the list when nothing is selected", () => {
  assert.equal(explorerStackView(null), "list");
  assert.equal(explorerStackView(""), "list");
});

test("explorerStackView shows the detail once an instance is selected — this is the ?instance= mobile deep-link contract", () => {
  assert.equal(explorerStackView("inst-1"), "detail");
});

// --- definition filters (#2874) ---------------------------------------------

test("parseExplorerFilters reads ?process= and ?version=", () => {
  assert.deepEqual(
    parseExplorerFilters(new URLSearchParams("process=order&version=3")),
    {
      state: undefined,
      hasIncident: false,
      processDefinitionId: "order",
      processDefinitionVersion: 3,
    },
  );
});

test("parseExplorerFilters: process without version means All versions", () => {
  const f = parseExplorerFilters(new URLSearchParams("process=order"));
  assert.equal(f.processDefinitionId, "order");
  assert.equal(f.processDefinitionVersion, undefined);
});

test("parseExplorerFilters ignores a version without a process", () => {
  const f = parseExplorerFilters(new URLSearchParams("version=2"));
  assert.equal(f.processDefinitionId, undefined);
  assert.equal(f.processDefinitionVersion, undefined);
  assert.equal(hasActiveFilters(f), false);
});

test("parseExplorerFilters drops malformed versions and blank processes", () => {
  for (const v of ["0", "-1", "abc", "1.5", "", "1e3"]) {
    const f = parseExplorerFilters(
      new URLSearchParams(`process=order&version=${encodeURIComponent(v)}`),
    );
    assert.equal(f.processDefinitionVersion, undefined, `version=${v}`);
  }
  const blank = parseExplorerFilters(new URLSearchParams("process=%20%20"));
  assert.equal(blank.processDefinitionId, undefined);
});

test("toInstanceQuery carries the definition filters", () => {
  assert.deepEqual(
    toInstanceQuery({
      state: "Active",
      hasIncident: false,
      processDefinitionId: "order",
      processDefinitionVersion: 2,
    }),
    {
      state: "Active",
      processDefinitionId: "order",
      processDefinitionVersion: 2,
    },
  );
  assert.deepEqual(
    toInstanceQuery({ hasIncident: false, processDefinitionId: "order" }),
    { processDefinitionId: "order" },
  );
});

test("parse → serialise round-trips through the URL", () => {
  let params = new URLSearchParams("instance=7&state=Completed");
  params = applyFilterChange(params, {
    kind: "process",
    processDefinitionId: "order",
  });
  params = applyFilterChange(params, { kind: "version", version: 4 });
  assert.equal(
    params.toString(),
    "instance=7&state=Completed&process=order&version=4",
  );
  assert.deepEqual(parseExplorerFilters(params), {
    state: "Completed",
    hasIncident: false,
    processDefinitionId: "order",
    processDefinitionVersion: 4,
  });
});

test("changing the process clears the version and leaves the processes view", () => {
  const next = applyFilterChange(
    new URLSearchParams("view=processes&process=order&version=4"),
    { kind: "process", processDefinitionId: "invoice" },
  );
  assert.equal(next.get("process"), "invoice");
  assert.equal(next.get("version"), null);
  assert.equal(next.get("view"), null);
  const cleared = applyFilterChange(next, { kind: "process" });
  assert.equal(cleared.get("process"), null);
});

test("selecting All versions removes the version param", () => {
  const next = applyFilterChange(
    new URLSearchParams("process=order&version=4"),
    {
      kind: "version",
      version: undefined,
    },
  );
  assert.equal(next.get("version"), null);
  assert.equal(next.get("process"), "order");
});

test("view param switches between the instance and process lists", () => {
  assert.equal(parseExplorerView(new URLSearchParams()), "instances");
  assert.equal(
    parseExplorerView(new URLSearchParams("view=bogus")),
    "instances",
  );
  const processes = applyViewChange(
    new URLSearchParams("state=Active"),
    "processes",
  );
  assert.equal(parseExplorerView(processes), "processes");
  assert.equal(processes.get("state"), "Active");
  assert.equal(applyViewChange(processes, "instances").get("view"), null);
});

test("unsupportedFilters names the definition filters a source cannot honour", () => {
  const f = parseExplorerFilters(
    new URLSearchParams("process=order&version=2"),
  );
  assert.deepEqual(unsupportedFilters(f, false), ["process", "version"]);
  assert.deepEqual(unsupportedFilters(f, true), []);
  assert.deepEqual(
    unsupportedFilters(
      parseExplorerFilters(new URLSearchParams("state=Active")),
      false,
    ),
    [],
  );
});

test("archive=1 includes the history archive on the wire and in the cache key", () => {
  const filters = parseExplorerFilters(new URLSearchParams("archive=1"));
  assert.equal(filters.includeArchive, true);
  assert.deepEqual(toInstanceQuery(filters), { include: "archive" });
  assert.equal(filtersQueryKey(filters)[4], true);
  // Widening, not constraining: the empty-state copy stays "no instances yet".
  assert.equal(hasActiveFilters(filters), false);
  // Any other value is hot-only, and hot-only never sends `include`.
  const hot = parseExplorerFilters(new URLSearchParams("archive=true"));
  assert.equal(hot.includeArchive, undefined);
  assert.deepEqual(toInstanceQuery(hot), {});
});

test("applyFilterChange toggles the archive param and keeps the others", () => {
  const on = applyFilterChange(new URLSearchParams("instance=7"), {
    kind: "includeArchive",
    includeArchive: true,
  });
  assert.equal(on.get("archive"), "1");
  assert.equal(on.get("instance"), "7");
  const off = applyFilterChange(on, {
    kind: "includeArchive",
    includeArchive: false,
  });
  assert.equal(off.has("archive"), false);
});
