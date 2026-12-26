// DOM-level component tests for the definition delete action (nano-bpm#2897,
// review follow-ups of https://github.com/nanobpm/nano-bpm/pull/2887):
//   1. a delete followed by a redeploy never serves a stale cached resource;
//   2. closing a dialog returns keyboard focus to the control that opened it;
//   3. a deletion's error survives the responsive controls unmounting
//      (crossing the narrow breakpoint) while the request is in flight;
//   4. a deletion clears instance details even when the source has no live
//      subscription to do it.
import { after, test } from "node:test";
import assert from "node:assert/strict";
import { Window } from "happy-dom";

// Never pass DOM nodes to assert.equal/notEqual: on failure node:assert
// util.inspect()s both, which walks the whole document and React fiber tree
// (observed: >26 GB, OOM-killed host). Compare by identity, describe cheaply.
function describeNode(n: unknown): string {
  if (n === null || n === undefined) return String(n);
  const e = n as {
    tagName?: string;
    id?: string;
    getAttribute?: (a: string) => string | null;
  };
  const label = e.getAttribute?.("aria-label");
  return `<${(e.tagName ?? "?").toLowerCase()}${e.id ? `#${e.id}` : ""}${label ? ` aria-label="${label}"` : ""}>`;
}
function assertFocused(expected: unknown, message?: string): void {
  const actual = document.activeElement;
  assert.ok(
    actual === expected,
    `${message ?? "focus"}: expected ${describeNode(expected)}, got ${describeNode(actual)}`,
  );
}
function assertNotFocused(unexpected: unknown, message?: string): void {
  const actual = document.activeElement;
  assert.ok(
    actual !== unexpected,
    `${message ?? "focus"}: expected focus to leave ${describeNode(unexpected)}`,
  );
}

const win = new Window({ url: "http://localhost/" });
const g = globalThis as Record<string, unknown>;
for (const k of [
  "window",
  "document",
  "navigator",
  "HTMLElement",
  "Node",
  "Event",
  "MouseEvent",
  "KeyboardEvent",
  "getComputedStyle",
]) {
  if (!(k in g) || k === "navigator") {
    Object.defineProperty(g, k, {
      value: (win as unknown as Record<string, unknown>)[k],
      configurable: true,
      writable: true,
    });
  }
}
g.IS_REACT_ACT_ENVIRONMENT = true;
after(() => win.happyDOM.close());

const { createElement, act, useState } = await import("react");
const { createRoot } = await import("react-dom/client");
const { QueryClient, QueryClientProvider, useQueryClient } =
  await import("@tanstack/react-query");
const del =
  await import("../../node_modules/@nanobpm/process-explorer/src/DeleteDefinition.tsx");
const filtersMod =
  await import("../../node_modules/@nanobpm/process-explorer/src/DefinitionFilters.tsx");
const ds =
  await import("../../node_modules/@nanobpm/process-explorer/src/dataSource.tsx");
const ui =
  await import("../../node_modules/@nanobpm/process-explorer/src/ui.tsx");
const keys =
  await import("../../node_modules/@nanobpm/process-explorer/src/queryKeys.ts");

type Source =
  import("../../node_modules/@nanobpm/process-explorer/src/dataSource.tsx").ExplorerDataSource;

// No garbage-collection timers: they would keep the test process alive.
const newClient = () =>
  new QueryClient({
    defaultOptions: { queries: { retry: false, gcTime: Infinity } },
  });

const version = { key: "4242", version: 2, name: "Order" };

function source(deleteVersion: (k: string) => Promise<object>): Source {
  return {
    listInstances: async () => ({ items: [], total: 0, page: 0, pageSize: 1 }),
    getInstance: async () => {
      throw new Error("unused");
    },
    getTrace: async () => undefined,
    getProcessXml: async () => null,
    definitions: {
      listProcesses: async () => ({
        items: [{ processDefinitionId: "order", name: "Order" }],
        total: 1,
        page: 0,
        pageSize: 50,
      }),
      listVersions: async () => ({
        items: [version, { key: "4243", version: 3, name: "Order" }],
        total: 2,
        page: 0,
        pageSize: 50,
      }),
      deleteVersion,
    },
  } as unknown as Source;
}

function mount() {
  const el = document.createElement("div");
  document.body.appendChild(el);
  const root = createRoot(el as unknown as Element);
  return {
    el,
    render: (node: unknown) =>
      act(async () => root.render(node as Parameters<typeof root.render>[0])),
    unmount: () => act(async () => root.unmount()),
  };
}

const flush = () => act(async () => new Promise((r) => setTimeout(r, 10)));

function byText(el: Element, tag: string, text: string): HTMLElement {
  const found = [...el.querySelectorAll(tag)].find((n) =>
    (n.textContent ?? "").includes(text),
  );
  assert.ok(found, `no <${tag}> containing "${text}"`);
  return found as unknown as HTMLElement;
}

test("closing a dialog returns keyboard focus to the control that opened it", async () => {
  const m = mount();
  function Host() {
    const [open, setOpen] = useState(false);
    return createElement(
      "div",
      null,
      createElement(
        "button",
        { id: "opener", onClick: () => setOpen(true) },
        "Open",
      ),
      open &&
        createElement(ui.Modal, {
          title: "T",
          onClose: () => setOpen(false),
          children: createElement(
            "button",
            { onClick: () => setOpen(false) },
            "Close",
          ),
        }),
    );
  }
  await m.render(createElement(Host));
  const opener = document.getElementById("opener") as unknown as HTMLElement;
  opener.focus();
  await act(async () => opener.click());
  assertNotFocused(opener, "focus moves into the dialog");
  await act(async () =>
    byText(m.el as unknown as Element, "button", "Close").click(),
  );
  assertFocused(opener);
  await m.unmount();
});

test("closing a dialog whose opener unmounted focuses the opener's mounted twin", async () => {
  const m = mount();
  let setWide: (w: boolean) => void = () => {};
  function Host() {
    const [open, setOpen] = useState(false);
    const [wide, sw] = useState(true);
    setWide = sw;
    return createElement(
      "div",
      null,
      createElement(
        "button",
        {
          key: wide ? "wide" : "narrow",
          id: wide ? "wide" : "narrow",
          "aria-label": "Open it",
          onClick: () => setOpen(true),
        },
        "Open",
      ),
      open &&
        createElement(ui.Modal, {
          title: "T",
          onClose: () => setOpen(false),
          children: createElement(
            "button",
            { onClick: () => setOpen(false) },
            "Close",
          ),
        }),
    );
  }
  await m.render(createElement(Host));
  const wide = document.getElementById("wide") as unknown as HTMLElement;
  wide.focus();
  await act(async () => wide.click());
  await act(async () => setWide(false));
  assert.equal(wide.isConnected, false, "the opener unmounted");
  await act(async () =>
    byText(m.el as unknown as Element, "button", "Close").click(),
  );
  assertFocused(
    document.getElementById("narrow"),
    "focus lands on the mounted equivalent control, not <body>",
  );
  await m.unmount();
});

test("an asynchronous history deletion refreshes again once its batch completes", async () => {
  let refreshed = 0;
  let finish: () => void = () => {};
  const batchDone = new Promise<void>((r) => (finish = r));
  const outcome = await del.runDefinitionDeletion(
    async () => ({ batchOperationKey: "9" }),
    "4242",
    () => {
      refreshed++;
    },
    async (key) => {
      assert.equal(key, "9");
      await batchDone;
    },
  );
  assert.equal(outcome.ok, true);
  assert.equal(refreshed, 1, "refreshed once when the request resolves");
  finish();
  for (let i = 0; i < 10 && refreshed < 2; i++) await Promise.resolve();
  assert.equal(refreshed, 2, "refreshed again when the batch completes");

  // A failed batch wait still refreshes (state may have changed).
  let after = 0;
  await del.runDefinitionDeletion(
    async () => ({ batchOperationKey: "10" }),
    "4242",
    () => {
      after++;
    },
    async () => {
      throw new Error("lost");
    },
  );
  for (let i = 0; i < 10 && after < 2; i++) await Promise.resolve();
  assert.equal(after, 2);
});

test("a delete then redeploy refetches every cached resource of the version", async () => {
  // Cached before the delete: the running count, the definition's XML (cached
  // forever), the version lists, and the instance details.
  const qc = newClient();
  const seeded = [
    [del.RUNNING_COUNT_QUERY_KEY, version.key],
    [keys.PROCESS_XML_QUERY_KEY, version.key],
    [keys.VERSIONS_QUERY_KEY, "order", 0],
    [keys.SELECTED_VERSION_QUERY_KEY, "order", 2, 2],
    [keys.INSTANCE_QUERY_KEY, "77"],
    [keys.TRACE_QUERY_KEY, "77"],
    [keys.ANCESTOR_CHAIN_QUERY_KEY, "77"],
  ];
  for (const k of seeded) qc.setQueryData(k, { cached: true });
  await del.refreshAfterDeletion(qc);
  for (const k of seeded) {
    assert.equal(
      qc.getQueryState(k)?.isInvalidated,
      true,
      `${JSON.stringify(k)} is invalidated`,
    );
  }
});

test("a deletion's error survives the responsive controls unmounting mid-flight", async () => {
  let reject!: (e: unknown) => void;
  const src = source(() => new Promise((_, r) => (reject = r)));
  const host = newClient();
  const filters = {
    hasIncident: false,
    processDefinitionId: "order",
    processDefinitionVersion: 2,
  };
  let setNarrow!: (n: boolean) => void;
  function Explorer() {
    const [narrow, set] = useState(false);
    setNarrow = set;
    // Explorer renders the controls in two places, one per breakpoint.
    return createElement(
      del.DefinitionDeletionHost,
      null,
      createElement(filtersMod.ProcessFilterControls, {
        key: narrow ? "narrow" : "wide",
        filters,
        onChange: () => {},
      }),
    );
  }
  const m = mount();
  await m.render(
    createElement(
      QueryClientProvider,
      { client: host },
      createElement(ds.ExplorerDataProvider, {
        source: src,
        children: createElement(Explorer),
      }),
    ),
  );
  await flush();
  await flush();
  const root = m.el as unknown as Element;
  await act(async () =>
    (
      root.querySelector(
        '[aria-label="Delete process definition Order version 2"]',
      ) as unknown as HTMLElement
    ).click(),
  );
  await act(async () =>
    (
      root.querySelector(
        '[aria-label="Confirm deletion"]',
      ) as unknown as HTMLElement
    ).click(),
  );
  await act(async () => byText(root, "button", "Delete").click());
  await act(async () => setNarrow(true));
  await act(async () => reject(new Error("409: an instance started")));
  await flush();
  const alert = root.querySelector('[role="alert"]');
  assert.ok(alert, "the rejection is still shown");
  assert.match(alert!.textContent ?? "", /an instance started/);
  await m.unmount();
});

test("a deletion clears instance details without a live subscription", async () => {
  const src = source(async () => ({}));
  assert.equal(src.subscribe, undefined);
  const host = newClient();
  let qc!: InstanceType<typeof QueryClient>;
  function Grab() {
    qc = useQueryClient();
    return null;
  }
  const m = mount();
  await m.render(
    createElement(
      QueryClientProvider,
      { client: host },
      createElement(ds.ExplorerDataProvider, {
        source: src,
        children: [
          createElement(Grab, { key: "g" }),
          createElement(del.DeleteDefinitionDialog, {
            key: "d",
            target: {
              processName: "Order",
              processDefinitionId: "order",
              version,
              isLastVersion: false,
            },
            onClose: () => {},
          }),
        ],
      }),
    ),
  );
  qc.setQueryData([keys.INSTANCE_QUERY_KEY, "77"], { cached: true });
  const root = m.el as unknown as Element;
  await act(async () =>
    (
      root.querySelector(
        '[aria-label="Confirm deletion"]',
      ) as unknown as HTMLElement
    ).click(),
  );
  await act(async () => byText(root, "button", "Delete").click());
  await flush();
  assert.equal(
    qc.getQueryState([keys.INSTANCE_QUERY_KEY, "77"])?.isInvalidated,
    true,
  );
  await m.unmount();
});

test("a deletion during a pending initial fetch refetches after it settles", async () => {
  // The in-flight fetch read the server before the deletion; reusing it would
  // leave the pre-deletion XML cached forever.
  const qc = newClient();
  let calls = 0;
  let release: (v: string) => void = () => {};
  const key = [keys.PROCESS_XML_QUERY_KEY, version.key];
  const first = qc.fetchQuery({
    queryKey: key,
    queryFn: () => {
      calls++;
      return calls === 1
        ? new Promise<string>((r) => (release = r))
        : Promise.resolve("after");
    },
  });
  // Mount an observer so invalidation refetches the active query.
  const { QueryObserver } = await import("@tanstack/react-query");
  const obs = new QueryObserver(qc, {
    queryKey: key,
    queryFn: () => Promise.resolve("after"),
  });
  const unsub = obs.subscribe(() => {});
  const refresh = del.refreshAfterDeletion(qc);
  release("before");
  await first;
  await refresh;
  assert.equal(qc.getQueryData(key), "after", "post-deletion data, not stale");
  unsub();
});

test("focus restoration survives names with line breaks", async () => {
  const m = mount();
  let setWide: (w: boolean) => void = () => {};
  const label = "Delete Or\nder v2";
  function Host() {
    const [open, setOpen] = useState(false);
    const [wide, sw] = useState(true);
    setWide = sw;
    return createElement(
      "div",
      null,
      createElement(
        "button",
        {
          key: wide ? "wide" : "narrow",
          id: wide ? "wide" : "narrow",
          "aria-label": label,
          onClick: () => setOpen(true),
        },
        "Open",
      ),
      open &&
        createElement(ui.Modal, {
          title: "T",
          onClose: () => setOpen(false),
          children: createElement(
            "button",
            { onClick: () => setOpen(false) },
            "Close",
          ),
        }),
    );
  }
  await m.render(createElement(Host));
  const wide = document.getElementById("wide") as unknown as HTMLElement;
  wide.focus();
  await act(async () => wide.click());
  await act(async () => setWide(false));
  await act(async () =>
    byText(m.el as unknown as Element, "button", "Close").click(),
  );
  assertFocused(document.getElementById("narrow"));
  await m.unmount();
});

test("with no mounted twin, focus falls back to the view's stable control", async () => {
  // Explorer's narrow detail-only view has no filter controls, only its
  // "Instances" button (data-focus-fallback).
  const m = mount();
  let setWide: (w: boolean) => void = () => {};
  function Host() {
    const [open, setOpen] = useState(false);
    const [wide, sw] = useState(true);
    setWide = sw;
    return createElement(
      "div",
      null,
      wide
        ? createElement(
            "button",
            {
              id: "wide",
              "aria-label": "Delete",
              onClick: () => setOpen(true),
            },
            "Open",
          )
        : createElement(
            "span",
            null,
            createElement(
              "button",
              { id: "back", "data-focus-fallback": "" },
              "← Instances",
            ),
          ),
      open &&
        createElement(ui.Modal, {
          title: "T",
          onClose: () => setOpen(false),
          children: createElement(
            "button",
            { onClick: () => setOpen(false) },
            "Close",
          ),
        }),
    );
  }
  await m.render(createElement(Host));
  const wide = document.getElementById("wide") as unknown as HTMLElement;
  wide.focus();
  await act(async () => wide.click());
  await act(async () => setWide(false));
  assert.equal(wide.isConnected, false, "the opener unmounted");
  await act(async () =>
    byText(m.el as unknown as Element, "button", "Close").click(),
  );
  assertFocused(document.getElementById("back"));
  await m.unmount();
});

// Redeploy then delete (nano-bpm#2897 merge-review): the dialog captured the
// version when it opened; the delete must re-resolve it and never hit a stale
// or different definition.
function dialogSource(
  versions: () => { key: string; version: number; name?: string }[],
  deleted: string[],
): Source {
  const src = source(async (k) => {
    deleted.push(k);
    return {};
  });
  src.definitions!.listVersions = async () => {
    const items = versions();
    return { items, total: items.length, page: 0, pageSize: 50 };
  };
  return src;
}

async function confirmDelete(src: Source) {
  const m = mount();
  await m.render(
    createElement(
      QueryClientProvider,
      { client: newClient() },
      createElement(ds.ExplorerDataProvider, {
        source: src,
        children: createElement(del.DeleteDefinitionDialog, {
          target: {
            processName: "Order",
            processDefinitionId: "order",
            version,
            isLastVersion: false,
          },
          onClose: () => {},
        }),
      }),
    ),
  );
  const root = m.el as unknown as Element;
  await act(async () =>
    (
      root.querySelector(
        '[aria-label="Confirm deletion"]',
      ) as unknown as HTMLElement
    ).click(),
  );
  await act(async () => byText(root, "button", "Delete").click());
  await flush();
  return { m, root };
}

test("delete after a redeploy re-resolves the version and refuses a changed target", async () => {
  const deleted: string[] = [];
  // Version 2 was redeployed under a new definition key after the dialog opened.
  const src = dialogSource(
    () => [{ key: "5000", version: 2, name: "Order" }],
    deleted,
  );
  const { m, root } = await confirmDelete(src);
  assert.deepEqual(deleted, [], "nothing was deleted");
  assert.match(
    root.querySelector('[role="alert"]')?.textContent ?? "",
    /redeployed/,
  );
  await m.unmount();
});

test("delete refuses a target that no longer exists", async () => {
  const deleted: string[] = [];
  const src = dialogSource(() => [{ key: "4243", version: 3 }], deleted);
  const { m, root } = await confirmDelete(src);
  assert.deepEqual(deleted, []);
  assert.equal(
    root.querySelector('[role="alert"]')?.textContent,
    del.TARGET_GONE_MESSAGE,
  );
  await m.unmount();
});

test("delete of an unchanged target is sent for its definition key", async () => {
  const deleted: string[] = [];
  const src = dialogSource(() => [version], deleted);
  const { m } = await confirmDelete(src);
  assert.deepEqual(deleted, [version.key]);
  await m.unmount();
});

async function deleteThroughControls(
  versions: { key: string; version: number; name?: string }[],
  { switchBreakpoint = false } = {},
) {
  const deleted: string[] = [];
  const src = dialogSource(() => versions, deleted);
  let filters: Record<string, unknown> = {
    hasIncident: false,
    processDefinitionId: "order",
    processDefinitionVersion: 2,
  };
  let rerender: () => void = () => {};
  let setNarrow!: (n: boolean) => void;
  function Controls() {
    const [, tick] = useState(0);
    const [narrow, set] = useState(false);
    setNarrow = set;
    rerender = () => tick((n) => n + 1);
    // Like Explorer: one host above controls rendered once per breakpoint.
    return createElement(
      del.DefinitionDeletionHost,
      null,
      createElement(filtersMod.ProcessFilterControls, {
        key: narrow ? "narrow" : "wide",
        filters: filters as never,
        onChange: (c: { kind: string; processDefinitionId?: string }) => {
          filters =
            c.kind === "process"
              ? {
                  hasIncident: false,
                  processDefinitionId: c.processDefinitionId,
                }
              : { hasIncident: false, processDefinitionId: "order" };
          rerender();
        },
      }),
    );
  }
  const m = mount();
  await m.render(
    createElement(
      QueryClientProvider,
      { client: newClient() },
      createElement(ds.ExplorerDataProvider, {
        source: src,
        children: createElement(Controls),
      }),
    ),
  );
  await flush();
  await flush();
  const root = m.el as unknown as Element;
  const opener = root.querySelector(
    '[aria-label="Delete process definition Order version 2"]',
  ) as unknown as HTMLElement;
  opener.focus();
  await act(async () => opener.click());
  await act(async () =>
    (
      root.querySelector(
        '[aria-label="Confirm deletion"]',
      ) as unknown as HTMLElement
    ).click(),
  );
  await act(async () => byText(root, "button", "Delete").click());
  await flush();
  if (switchBreakpoint) await act(async () => setNarrow(true));
  await act(async () => byText(root, "button", "Close").click());
  await flush();
  assert.deepEqual(deleted, [version.key]);
  return { m, root };
}

test("after a successful delete, focus lands on the version selector", async () => {
  const { m, root } = await deleteThroughControls([
    version,
    { key: "4243", version: 3, name: "Order" },
  ]);
  assertFocused(root.querySelector('select[aria-label="Version"]'));
  await m.unmount();
});

test("after deleting a process's last version, focus lands on the process selector", async () => {
  const { m, root } = await deleteThroughControls([version]);
  assertFocused(root.querySelector('select[aria-label="Process"]'));
  await m.unmount();
});

test("after a delete across a breakpoint switch, focus lands on the mounted selector", async () => {
  const { m, root } = await deleteThroughControls(
    [version, { key: "4243", version: 3, name: "Order" }],
    { switchBreakpoint: true },
  );
  assertFocused(root.querySelector('select[aria-label="Version"]'));
  await m.unmount();
});

test("after deleting a last version across a breakpoint switch, focus lands on the process selector", async () => {
  const { m, root } = await deleteThroughControls([version], {
    switchBreakpoint: true,
  });
  assertFocused(root.querySelector('select[aria-label="Process"]'));
  await m.unmount();
});

// nano-bpm#3437: in the list layout (no detail "Instances" fallback), another
// client deletes the target, the delete button unmounts, and Cancel must not
// drop focus to <body>: it lands on the nearest list item, or the list itself.
async function cancelAfterConcurrentDelete(items: string[]) {
  const m = mount();
  let deleteElsewhere: () => void = () => {};
  function Host() {
    const [open, setOpen] = useState(false);
    const [present, setPresent] = useState(true);
    deleteElsewhere = () => setPresent(false);
    return createElement(
      "div",
      null,
      present &&
        createElement(
          "button",
          {
            id: "opener",
            "aria-label": "Delete Order version 2",
            onClick: () => setOpen(true),
          },
          "Delete",
        ),
      createElement(
        "ul",
        { id: "list", "data-focus-list": "", tabIndex: -1 },
        ...items.map((k) =>
          createElement(
            "li",
            { key: k },
            createElement("button", { id: `row-${k}` }, k),
          ),
        ),
      ),
      open &&
        createElement(ui.Modal, {
          title: "T",
          onClose: () => setOpen(false),
          children: createElement(
            "button",
            { onClick: () => setOpen(false) },
            "Cancel",
          ),
        }),
    );
  }
  await m.render(createElement(Host));
  const opener = document.getElementById("opener") as unknown as HTMLElement;
  opener.focus();
  await act(async () => opener.click());
  await act(async () => deleteElsewhere());
  assert.equal(opener.isConnected, false, "the opener unmounted");
  await act(async () =>
    byText(m.el as unknown as Element, "button", "Cancel").click(),
  );
  return m;
}

test("cancel after a concurrent delete focuses the nearest list item", async () => {
  const m = await cancelAfterConcurrentDelete(["a", "b"]);
  assertFocused(document.getElementById("row-a"));
  await m.unmount();
});

test("cancel after a concurrent delete focuses an empty list itself", async () => {
  const m = await cancelAfterConcurrentDelete([]);
  assertFocused(document.getElementById("list"));
  await m.unmount();
});
