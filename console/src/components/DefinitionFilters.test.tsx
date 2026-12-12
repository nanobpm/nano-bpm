import { test } from "node:test";
import assert from "node:assert/strict";
import { createElement, type ReactElement, type ReactNode } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
// Import through the `file:` dep SYMLINK, never the package specifier (its
// barrel re-exports `BpmnViewer`, which drags bpmn-js into the node runner) —
// see TraceTimeline.test.tsx.
import {
  ProcessDefinitionsList,
  ProcessDefinitionsTable,
  ProcessFilterControls,
  findVersion,
  ProcessFilterFields,
  type ProcessFilterFieldsProps,
  versionPageFor,
} from "../../node_modules/@nanobpm/process-explorer/src/DefinitionFilters.tsx";
import { ExplorerDataProvider } from "../../node_modules/@nanobpm/process-explorer/src/dataSource.tsx";
import type { ExplorerDataSource } from "../../node_modules/@nanobpm/process-explorer/src/dataSource.tsx";
import {
  applyFilterChange,
  parseExplorerFilters,
  shouldResetPageOnFilterChange,
  type FilterChange,
} from "../../node_modules/@nanobpm/process-explorer/src/explorerFilters.ts";

// nano-bpm#2874: the process / version selectors and the processes list.

function fields(
  query: string,
  extra: Partial<ProcessFilterFieldsProps> = {},
): ProcessFilterFieldsProps {
  return {
    filters: parseExplorerFilters(new URLSearchParams(query)),
    processes: [
      {
        processDefinitionId: "order",
        name: "Order",
        latestVersion: 3,
        latestKey: "13",
        versionCount: 3,
      },
      {
        processDefinitionId: "invoice",
        latestVersion: 1,
        latestKey: "21",
        versionCount: 1,
      },
    ],
    processTotal: 2,
    processPage: 0,
    onProcessPage: () => {},
    processSearch: "",
    onProcessSearch: () => {},
    versions: [
      { key: "13", version: 3 },
      { key: "12", version: 2 },
      { key: "11", version: 1 },
    ],
    versionTotal: 3,
    versionPage: 0,
    onVersionPage: () => {},
    onChange: () => {},
    ...extra,
  };
}

/** Depth-first search of a rendered element tree for a matching element. */
function find(
  node: ReactNode,
  pred: (el: ReactElement<Record<string, unknown>>) => boolean,
): ReactElement<Record<string, unknown>> | undefined {
  if (node == null || typeof node !== "object") return undefined;
  if (Array.isArray(node)) {
    for (const child of node) {
      const hit = find(child, pred);
      if (hit) return hit;
    }
    return undefined;
  }
  const el = node as ReactElement<Record<string, unknown>>;
  if (typeof el.type === "function") {
    return find((el.type as (p: unknown) => ReactNode)(el.props), pred);
  }
  if (pred(el)) return el;
  return find(el.props?.children as ReactNode, pred);
}

const select = (props: ProcessFilterFieldsProps, label: string) => {
  const el = find(
    ProcessFilterFields(props),
    (e) => e.props["aria-label"] === label,
  );
  assert.ok(el, `no ${label} select`);
  return el;
};

test("without a process, the version selector is hidden and All processes is selected", () => {
  const html = renderToStaticMarkup(
    createElement(ProcessFilterFields, fields("")),
  );
  assert.match(html, /<option value="" selected="">All processes<\/option>/);
  assert.match(html, /Order \(order\)/);
  assert.doesNotMatch(html, /aria-label="Version"/);
});

test("with a process, the version selector defaults to All versions", () => {
  const html = renderToStaticMarkup(
    createElement(ProcessFilterFields, fields("process=order")),
  );
  assert.match(html, /<option value="order" selected="">/);
  assert.match(html, /<option value="" selected="">All versions<\/option>/);
  assert.match(html, /Version 2/);
});

test("a deep-linked process and version outside the loaded page stay selected", () => {
  const html = renderToStaticMarkup(
    createElement(ProcessFilterFields, fields("process=billing&version=9")),
  );
  assert.match(html, /<option value="billing" selected="">billing<\/option>/);
  assert.match(html, /<option value="9" selected="">Version 9<\/option>/);
});

test("the version selector pages when there are many versions", () => {
  const html = renderToStaticMarkup(
    createElement(
      ProcessFilterFields,
      fields("process=order", { versionTotal: 120, versionPage: 1 }),
    ),
  );
  assert.match(html, /aria-label="Versions: next page"/);
  assert.match(html, /2\/3/);
});

test("selecting a process emits a process change that clears the version and resets to page 0", () => {
  const changes: FilterChange[] = [];
  const props = fields("process=order&version=2", {
    onChange: (c) => changes.push(c),
  });
  const onChange = select(props, "Process").props.onChange as (
    e: unknown,
  ) => void;
  onChange({ target: { value: "invoice" } });
  onChange({ target: { value: "" } });
  assert.deepEqual(changes, [
    { kind: "process", processDefinitionId: "invoice" },
    { kind: "process", processDefinitionId: undefined },
  ]);
  const next = applyFilterChange(
    new URLSearchParams("process=order&version=2"),
    changes[0],
  );
  assert.equal(next.toString(), "process=invoice");
  assert.equal(shouldResetPageOnFilterChange(), true);
});

test("selecting a version emits the version, and All versions clears it", () => {
  const changes: FilterChange[] = [];
  const props = fields("process=order", { onChange: (c) => changes.push(c) });
  const onChange = select(props, "Version").props.onChange as (
    e: unknown,
  ) => void;
  onChange({ target: { value: "2" } });
  onChange({ target: { value: "" } });
  assert.deepEqual(changes, [
    { kind: "version", version: 2 },
    { kind: "version", version: undefined },
  ]);
});

test("the processes table shows name, id, latest version and version count", () => {
  const html = renderToStaticMarkup(
    createElement(ProcessDefinitionsTable, {
      items: fields("").processes,
      onSelect: () => {},
    }),
  );
  assert.match(html, /Order/);
  assert.match(html, /Version 3/);
  assert.match(html, /3 versions/);
  assert.match(html, /1 version</);
});

function withSource(source: ExplorerDataSource, child: ReactNode) {
  return createElement(
    QueryClientProvider,
    { client: new QueryClient() },
    createElement(ExplorerDataProvider, { source, children: child }),
  );
}

const noDefinitions = {
  listInstances: async () => ({ items: [], total: 0, page: 0, pageSize: 50 }),
  getInstance: async () => {
    throw new Error("unused");
  },
  getTrace: async () => undefined,
  getProcessXml: async () => null,
} as unknown as ExplorerDataSource;

test("a source without definitions renders no selectors and an explicit error for the list", () => {
  const filters = parseExplorerFilters(new URLSearchParams("process=order"));
  assert.equal(
    renderToStaticMarkup(
      withSource(
        noDefinitions,
        createElement(ProcessFilterControls, { filters, onChange: () => {} }),
      ),
    ),
    "",
  );
  assert.match(
    renderToStaticMarkup(
      withSource(
        noDefinitions,
        createElement(ProcessDefinitionsList, { onSelect: () => {} }),
      ),
    ),
    /cannot list process definitions/,
  );
});

test("the version page resets whenever the selected process changes, from any source", () => {
  const paging = { processDefinitionId: "order", page: 2 };
  assert.equal(versionPageFor(paging, "order"), 2);
  assert.equal(versionPageFor(paging, "invoice"), 0);
  assert.equal(versionPageFor(paging, undefined), 0);
});

test("process and version load errors are shown beside the selectors", () => {
  const html = renderToStaticMarkup(
    createElement(
      ProcessFilterFields,
      fields("process=order", {
        processError: new Error("boom-p"),
        versionError: new Error("boom-v"),
      }),
    ),
  );
  assert.match(html, /Failed to load processes: Error: boom-p/);
  assert.match(html, /Failed to load versions: Error: boom-v/);
  const none = renderToStaticMarkup(
    createElement(ProcessFilterFields, fields("process=order")),
  );
  assert.doesNotMatch(none, /Failed to load/);
});

// nano-bpm#2875 review: a deep-linked version outside the loaded options page
// must still resolve, so its delete action appears.
test("findVersion resolves a version beyond the first page", async () => {
  const all = Array.from({ length: 100 }, (_, i) => ({
    key: String(1000 + i),
    version: 100 - i,
    name: "Order",
  }));
  const pages: number[] = [];
  const listPage = async (page: number) => {
    pages.push(page);
    return { items: all.slice(page * 50, page * 50 + 50), total: 100 };
  };
  assert.equal((await findVersion(listPage as never, 1))?.key, "1099");
  assert.deepEqual(pages, [0, 1]);
  pages.length = 0;
  assert.equal(await findVersion(listPage as never, 101), null);
  assert.deepEqual(pages, [0], "stops once the page is older than the target");
  pages.length = 0;
  assert.equal(await findVersion(listPage as never, 0), null);
  assert.deepEqual(pages, [0, 1], "stops at the last page");
});
