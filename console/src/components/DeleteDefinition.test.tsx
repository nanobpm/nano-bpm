import { test } from "node:test";
import assert from "node:assert/strict";
import { createElement, type ReactNode } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
// Import through the `file:` dep SYMLINK, never the package specifier (see
// DefinitionFilters.test.tsx).
import {
  countRunningInstances,
  deleteActionState,
  DeleteDefinitionButton,
  DeleteDefinitionDialogView,
  type DeleteDefinitionDialogViewProps,
  DELETION_REFRESH_KEYS,
  dismissHandler,
  LIVE_REFRESH_KEYS,
  RUNNING_COUNT_QUERY_KEY,
  RUNNING_INSTANCES_REASON,
  runDefinitionDeletion,
} from "../../node_modules/@nanobpm/process-explorer/src/DeleteDefinition.tsx";
import {
  ExplorerDataProvider,
  type ExplorerDataSource,
  type InstanceListQuery,
} from "../../node_modules/@nanobpm/process-explorer/src/dataSource.tsx";
import { deleteProcessDefinitionVersion } from "../lib/definitionDeletion.ts";
import { ApiError } from "../lib/apiError.ts";
import { client as c8Client } from "../gen-c8/client.gen";

// nano-bpm#2875: delete one process definition version with its history.

const version = { key: "4242", version: 2, name: "Order" };

function source(extra: Partial<ExplorerDataSource["definitions"]> = {}) {
  return {
    listInstances: async () => ({ items: [], total: 0, page: 0, pageSize: 1 }),
    getInstance: async () => {
      throw new Error("unused");
    },
    getTrace: async () => undefined,
    getProcessXml: async () => null,
    definitions: {
      listProcesses: async () => ({
        items: [],
        total: 0,
        page: 0,
        pageSize: 50,
      }),
      listVersions: async () => ({
        items: [],
        total: 0,
        page: 0,
        pageSize: 50,
      }),
      deleteVersion: async () => ({}),
      ...extra,
    },
  } as unknown as ExplorerDataSource;
}

/** Render the button with the running count already in the (source) cache. */
function renderButton(src: ExplorerDataSource, running?: number): string {
  // ExplorerDataProvider gives each source a private cache inheriting the
  // host's defaults; seed it through a host-level `initialData` default.
  const host = new QueryClient({
    defaultOptions: {
      queries: running === undefined ? {} : { initialData: running },
    },
  });
  return renderToStaticMarkup(
    createElement(
      QueryClientProvider,
      { client: host },
      createElement(ExplorerDataProvider, {
        source: src,
        children: createElement(DeleteDefinitionButton, {
          processName: "Order",
          version,
          onOpen: () => {},
        }) as ReactNode,
      }),
    ),
  );
}

test("the action is disabled with Operate's tooltip while instances run", () => {
  assert.deepEqual(deleteActionState(3), {
    disabled: true,
    reason: RUNNING_INSTANCES_REASON,
  });
  assert.equal(deleteActionState(undefined).disabled, true);
  assert.deepEqual(deleteActionState(0), { disabled: false });

  const running = renderButton(source(), 1);
  assert.match(
    running,
    /title="Only process definitions without running instances can be deleted\."/,
  );
  assert.match(
    running,
    /<button[^>]*disabled=""[^>]*>Delete process definition/,
  );

  const idle = renderButton(source(), 0);
  assert.doesNotMatch(idle, /disabled=""/);
  assert.doesNotMatch(idle, /without running instances/);
});

test("a source that cannot delete shows no action", () => {
  const src = source();
  delete (src.definitions as { deleteVersion?: unknown }).deleteVersion;
  assert.equal(renderButton(src, 0), "");
});

test("the running count is active plus suspended, read from the instance search", async () => {
  const queries: InstanceListQuery[] = [];
  const src = {
    listInstances: async (q: InstanceListQuery) => {
      queries.push(q);
      return {
        items: [],
        total: q.state === "Active" ? 2 : 1,
        page: 0,
        pageSize: 1,
      };
    },
  } as unknown as ExplorerDataSource;
  assert.equal(await countRunningInstances(src, "4242"), 3);
  assert.deepEqual(
    queries.map((q) => [q.state, q.processDefinitionKey]).sort(),
    [
      ["Active", "4242"],
      ["Suspended", "4242"],
    ],
  );
});

function dialog(extra: Partial<DeleteDefinitionDialogViewProps> = {}) {
  return renderToStaticMarkup(
    createElement(DeleteDefinitionDialogView, {
      processName: "Order",
      version: 2,
      confirmed: false,
      pending: false,
      onConfirmedChange: () => {},
      onDelete: () => {},
      onClose: () => {},
      ...extra,
    }),
  );
}

const deleteButton = (html: string) =>
  /<button[^>]*>(Delete|Deleting…)<\/button>/.exec(html)?.[0] ?? "";

test("the dialog names process and version, warns, and requires confirmation", () => {
  const html = dialog();
  assert.match(html, /“Order”\s*version 2/);
  assert.match(html, /all its finished instances will be permanently/);
  assert.match(html, /aria-label="Confirm deletion"/);
  assert.match(deleteButton(html), /disabled=""/);
  assert.doesNotMatch(deleteButton(dialog({ confirmed: true })), /disabled=""/);
  assert.match(
    deleteButton(dialog({ confirmed: true, pending: true })),
    /disabled=""/,
  );
});

test("both dialog branches are labelled modal dialogs", () => {
  for (const html of [dialog(), dialog({ result: {} })]) {
    assert.match(html, /role="dialog"/);
    assert.match(html, /aria-modal="true"/);
    const id = /aria-labelledby="([^"]+)"/.exec(html)?.[1];
    assert.ok(id, "dialog is labelled");
    assert.match(
      html,
      new RegExp(`<h2 id="${id}"[^>]*>Delete process definition`),
    );
  }
});

test("the dialog cannot be dismissed while the deletion is pending", () => {
  const cancel = (html: string) =>
    /<button[^>]*>Cancel<\/button>/.exec(html)?.[0] ?? "";
  assert.match(
    cancel(dialog({ confirmed: true, pending: true })),
    /disabled=""/,
  );
  assert.doesNotMatch(cancel(dialog({ confirmed: true })), /disabled=""/);
  let closed = 0;
  dismissHandler(true, () => closed++)();
  assert.equal(closed, 0);
  dismissHandler(false, () => closed++)();
  assert.equal(closed, 1);
});

test("a rejection (409) is shown in the dialog", () => {
  const html = dialog({
    confirmed: true,
    error: "The process definition still has 1 running instances of it",
  });
  assert.match(html, /role="alert"[^>]*>The process definition still has 1/);
});

test("the result shows the deletion in progress with its batch key", () => {
  const html = dialog({ result: { batchOperationKey: "777" } });
  assert.match(html, /role="status"/);
  assert.match(html, /Batch operation[\s\S]*777[\s\S]*in progress/);
  const linked = dialog({
    result: { batchOperationKey: "777" },
    batchOperationHref: (k) => `/batch/${k}`,
  });
  assert.match(linked, /href="\/batch\/777"/);
  assert.doesNotMatch(dialog({ result: {} }), /Batch operation/);
});

test("a successful deletion refreshes the lists; a 409 is returned and does not", async () => {
  let refreshed = 0;
  const ok = await runDefinitionDeletion(
    async (key) => {
      assert.equal(key, "4242");
      return { batchOperationKey: "9" };
    },
    "4242",
    () => {
      refreshed++;
    },
  );
  assert.deepEqual(ok, { ok: true, result: { batchOperationKey: "9" } });
  assert.equal(refreshed, 1);

  const conflict = await runDefinitionDeletion(
    async () => {
      throw new ApiError("1 running instance", { status: 409 });
    },
    "4242",
    () => {
      refreshed++;
    },
  );
  assert.deepEqual(conflict, { ok: false, error: "1 running instance" });
  assert.equal(refreshed, 1);

  const forbidden = await runDefinitionDeletion(
    async () => {
      throw { status: 403, detail: "Insufficient permissions" };
    },
    "4242",
    () => {},
  );
  assert.deepEqual(forbidden, {
    ok: false,
    error: "Insufficient permissions",
  });
  // The refresh covers the instance list, both definition lists and the
  // running counts, the resolved selected-version identity, and everything
  // cached per definition or instance (nano-bpm#2897).
  assert.deepEqual([...DELETION_REFRESH_KEYS].sort(), [
    "ancestor-chain",
    "definition-running-count",
    "instance",
    "instances",
    "process-definition-selected-version",
    "process-definition-versions",
    "process-definitions",
    "process-xml",
    "trace",
  ]);
  assert.equal(RUNNING_COUNT_QUERY_KEY, "definition-running-count");
});

// nano-bpm#2887 review: the selected-version lookup walks version pages, so a
// live (per read-model change) invalidation of it would re-walk every page on
// every unrelated instance update. Only a deletion may invalidate it.
test("live invalidation excludes the selected-version lookup; deletion includes it", () => {
  assert.ok(
    !(LIVE_REFRESH_KEYS as readonly string[]).includes(
      "process-definition-selected-version",
    ),
  );
  assert.deepEqual([...LIVE_REFRESH_KEYS].sort(), [
    "definition-running-count",
    "instances",
    "process-definition-versions",
    "process-definitions",
  ]);
  for (const key of LIVE_REFRESH_KEYS) {
    assert.ok((DELETION_REFRESH_KEYS as readonly string[]).includes(key));
  }
});

test("the console client posts deleteHistory: true to the resource deletion endpoint", async () => {
  const g = globalThis as { fetch: typeof fetch };
  const saved = g.fetch;
  const seen: { url: string; method: string; body: string }[] = [];
  const respond = (status: number, body: unknown) =>
    new Response(JSON.stringify(body), {
      status,
      headers: { "Content-Type": "application/json" },
    });
  // node's Request needs an absolute URL; the app resolves `/v2` same-origin.
  const savedBase = c8Client.getConfig().baseUrl;
  c8Client.setConfig({ baseUrl: "http://console.test/v2" });
  try {
    g.fetch = (async (req: Request) => {
      seen.push({ url: req.url, method: req.method, body: await req.text() });
      return respond(200, {
        resourceKey: "4242",
        batchOperation: {
          batchOperationKey: "88",
          batchOperationType: "DELETE_PROCESS_INSTANCE",
        },
      });
    }) as typeof fetch;
    assert.deepEqual(await deleteProcessDefinitionVersion("4242"), {
      batchOperationKey: "88",
    });
    assert.equal(seen.length, 1);
    assert.equal(seen[0].method, "POST");
    assert.match(seen[0].url, /\/v2\/resources\/4242\/deletion$/);
    assert.deepEqual(JSON.parse(seen[0].body), { deleteHistory: true });

    g.fetch = (async () =>
      respond(200, {
        resourceKey: "4242",
        batchOperation: null,
      })) as typeof fetch;
    assert.deepEqual(await deleteProcessDefinitionVersion("4242"), {});

    g.fetch = (async () =>
      respond(409, { detail: "still running" })) as typeof fetch;
    await assert.rejects(deleteProcessDefinitionVersion("4242"));
  } finally {
    g.fetch = saved;
    c8Client.setConfig({ baseUrl: savedBase });
  }
});

// nano-bpm#2875 review: the Modal focus trap must use real Tab stops — a
// named radio group has one (its checked member, else its first member).
test("tabStopIndices keeps only the checked radio of a group", async () => {
  const { tabStopIndices } =
    await import("../../node_modules/@nanobpm/process-explorer/src/ui.tsx");
  const r = (checked: boolean) => ({ radioGroup: "type", checked });
  assert.deepEqual(tabStopIndices([r(false), r(true), r(false), {}]), [1, 3]);
  assert.deepEqual(tabStopIndices([r(false), r(false), {}]), [0, 2]);
  assert.deepEqual(
    tabStopIndices([{}, r(false), { radioGroup: "b" }, r(true)]),
    [0, 2, 3],
  );
});
