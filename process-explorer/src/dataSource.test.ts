import { test } from "node:test";
import assert from "node:assert/strict";
import { createElement, type ReactNode } from "react";
import { renderToString } from "react-dom/server";
import {
  QueryClient,
  QueryClientProvider,
  QueryObserver,
  useQueryClient,
} from "@tanstack/react-query";
import {
  ExplorerDataProvider,
  createSourceQueryClient,
  invalidateOnLiveEdge,
  type ExplorerDataSource,
} from "./dataSource.tsx";

function source(): ExplorerDataSource {
  return {
    listInstances: async () => ({ items: [], total: 0 }) as never,
    getInstance: async () => ({}) as never,
    getTrace: async () => undefined,
    getProcessXml: async () => null,
  };
}

/** The QueryClient the Explorer's components see under a provider for `src`. */
function clientUnder(outer: QueryClient, src: ExplorerDataSource): QueryClient {
  let seen: QueryClient | undefined;
  function Probe(): ReactNode {
    seen = useQueryClient();
    return null;
  }
  renderToString(
    createElement(
      QueryClientProvider,
      { client: outer },
      createElement(ExplorerDataProvider, {
        source: src,
        children: createElement(Probe),
      }),
    ),
  );
  assert.ok(seen);
  return seen;
}

test("each data source gets a query cache isolated from the host and other sources", () => {
  const outer = new QueryClient();
  const a = clientUnder(outer, source());
  const b = clientUnder(outer, source());
  assert.notEqual(a, outer);
  assert.notEqual(a, b);
  // The same key in one source's cache is invisible to another's and the host's.
  a.setQueryData(["process-xml", "1"], "<a/>");
  assert.equal(b.getQueryData(["process-xml", "1"]), undefined);
  assert.equal(outer.getQueryData(["process-xml", "1"]), undefined);
});

test("a source's cache inherits the host's default query options", () => {
  const outer = new QueryClient({
    defaultOptions: { queries: { retry: 1, refetchOnWindowFocus: false } },
  });
  const c = createSourceQueryClient(outer);
  assert.equal(c.getDefaultOptions().queries?.retry, 1);
  assert.equal(c.getDefaultOptions().queries?.refetchOnWindowFocus, false);
});

// nano-bpm#3255: live edges arriving faster than a fetch resolves must not
// cancel and restart it (the agent history sat on "Loading…" forever).
test("live edges faster than the fetch do not livelock the query", async () => {
  const qc = new QueryClient();
  let calls = 0;
  const fetchMs = 30;
  const p = qc.fetchQuery({
    queryKey: ["agent-history", "1"],
    queryFn: async () => {
      calls++;
      await new Promise((r) => setTimeout(r, fetchMs));
      return ["item"];
    },
  });
  // Invalidation refetches active queries only, so mount an observer (the
  // open panel).
  const obs = new QueryObserver(qc, {
    queryKey: ["agent-history", "1"],
    queryFn: async () => {
      calls++;
      await new Promise((r) => setTimeout(r, fetchMs));
      return ["item"];
    },
  });
  const unsub = obs.subscribe(() => {});
  for (let i = 0; i < 10; i++) {
    invalidateOnLiveEdge(qc, ["agent-history"]);
    await new Promise((r) => setTimeout(r, fetchMs / 3));
  }
  await p;
  assert.deepEqual(qc.getQueryData(["agent-history", "1"]), ["item"]);
  assert.ok(calls <= 5, `fetch restarted ${calls} times`);
  unsub();
  qc.clear();
});

test("a filtered-out query is not invalidated on a live edge", () => {
  const qc = new QueryClient();
  qc.setQueryData(["agent-history", "settled"], ["a"]);
  qc.setQueryData(["agent-history", "live"], ["b"]);
  invalidateOnLiveEdge(qc, ["agent-history"], (k) => k[1] !== "settled");
  assert.equal(
    qc.getQueryState(["agent-history", "settled"])!.isInvalidated,
    false,
  );
  assert.equal(
    qc.getQueryState(["agent-history", "live"])!.isInvalidated,
    true,
  );
  qc.clear();
});

// An edge that lands mid-fetch must not be dropped: the running fetch may have
// read the server before the change, and its success clears the invalidation.
test("an edge during an in-flight fetch leads to a later fetch that sees the change", async () => {
  const qc = new QueryClient();
  let version = 0;
  const queryFn = async () => {
    const seen = version;
    await new Promise((r) => setTimeout(r, 20));
    return seen;
  };
  const obs = new QueryObserver(qc, {
    queryKey: ["agent-history", "1"],
    queryFn,
  });
  const unsub = obs.subscribe(() => {});
  await new Promise((r) => setTimeout(r, 5)); // first fetch in flight, read v0
  version = 1; // the change commits after that fetch read the server
  invalidateOnLiveEdge(qc, ["agent-history"]);
  // Afterwards the run settles: no later edge is admitted for this key.
  for (
    let i = 0;
    i < 20 && qc.getQueryData(["agent-history", "1"]) !== 1;
    i++
  ) {
    await new Promise((r) => setTimeout(r, 10));
  }
  assert.equal(qc.getQueryData(["agent-history", "1"]), 1);
  unsub();
  qc.clear();
});
