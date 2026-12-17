import { test } from "node:test";
import assert from "node:assert/strict";
import { QueryClient, QueryObserver } from "@tanstack/react-query";
import {
  createMountGuard,
  settleMarketListing,
  invalidateMarketplace,
  marketplaceGeneration,
  marketplaceBadgeEnabled,
  MARKETPLACE_QUERY_KEY,
  marketplaceBadgeQueryOptions,
  publishMarketplace,
  serialisedFetch,
  watchMarketplaceListing,
  awaitSupersedingListing,
} from "./marketplaceQuery.ts";
import { MARKETPLACE_POLL_MS } from "./marketplace.ts";

// nano-bpm#3257: the Extensions rail badge stayed stale for up to 5 min after
// an extension update, because only the poll fed it.

const listing = (updates: number) =>
  ({
    entries: Array.from({ length: 2 }, (_, i) => ({
      updateAvailable: i < updates,
    })),
  }) as never;

async function badge(fetchListing: () => Promise<never>) {
  const qc = new QueryClient();
  const obs = new QueryObserver(qc, marketplaceBadgeQueryOptions(fetchListing));
  const unsub = obs.subscribe(() => {});
  await qc.getQueryCache().find({ queryKey: MARKETPLACE_QUERY_KEY })!.promise;
  await new Promise((r) => setTimeout(r, 0));
  return { qc, obs, unsub };
}

test("an extension update published by the Extensions view clears the badge at once", async () => {
  const { qc, obs, unsub } = await badge(async () => listing(1));
  assert.equal(obs.getCurrentResult().data, 1);
  publishMarketplace(qc, listing(0));
  assert.equal(obs.getCurrentResult().data, 0);
  unsub();
  qc.clear();
});

test("invalidation (project template update) refetches without waiting for the poll", async () => {
  let n = 1;
  const { qc, obs, unsub } = await badge(async () => listing(n));
  assert.equal(obs.getCurrentResult().data, 1);
  n = 0;
  await invalidateMarketplace(qc);
  assert.equal(obs.getCurrentResult().data, 0);
  unsub();
  qc.clear();
});

test("invalidation never overlaps an in-flight fetch (#1330)", async () => {
  let live = 0;
  let maxLive = 0;
  const pending: Array<() => void> = [];
  let gated = false;
  const { qc, unsub } = await badge(() => {
    if (!gated) return Promise.resolve(listing(0));
    live++;
    maxLive = Math.max(maxLive, live);
    return new Promise((r) =>
      pending.push(() => {
        live--;
        r(listing(0));
      }),
    );
  });
  gated = true;
  const first = qc.refetchQueries({ queryKey: MARKETPLACE_QUERY_KEY });
  const second = invalidateMarketplace(qc);
  for (let i = 0; i < 20; i++) {
    await new Promise((r) => setTimeout(r, 0));
    pending.shift()?.();
  }
  await Promise.all([first, second]);
  assert.equal(maxLive, 1, `expected no overlapping fetch, got ${maxLive}`);
  unsub();
  qc.clear();
});

test("polling cadence is unchanged: 5 min, never in the background", () => {
  const o = marketplaceBadgeQueryOptions(async () => listing(0));
  assert.equal(o.refetchInterval, MARKETPLACE_POLL_MS);
  assert.equal(MARKETPLACE_POLL_MS, 5 * 60_000);
  assert.equal(o.refetchIntervalInBackground, false);
});

test("a stale in-flight poll never overwrites a published post-update listing", async () => {
  let release: () => void = () => {};
  let gated = false;
  const { qc, obs, unsub } = await badge(() => {
    if (!gated) return Promise.resolve(listing(1));
    return new Promise((r) => (release = () => r(listing(1))));
  });
  gated = true;
  void qc.refetchQueries({ queryKey: MARKETPLACE_QUERY_KEY });
  publishMarketplace(qc, listing(0));
  release();
  await new Promise((r) => setTimeout(r, 0));
  assert.equal(obs.getCurrentResult().data, 0);
  unsub();
  qc.clear();
});

test("the badge query is disabled while the tab is hidden or outside studio", () => {
  assert.equal(marketplaceBadgeEnabled(true, false), true);
  assert.equal(marketplaceBadgeEnabled(true, true), false);
  assert.equal(marketplaceBadgeEnabled(false, false), false);
});

test("a publish-cancelled GET still on the wire is never overlapped by a refresh (#1330)", async () => {
  let inFlight = 0;
  let maxInFlight = 0;
  const releases: Array<() => void> = [];
  let gated = false;
  const { qc, obs, unsub } = await badge(() => {
    if (!gated) return Promise.resolve(listing(1));
    inFlight++;
    maxInFlight = Math.max(maxInFlight, inFlight);
    return new Promise((r) =>
      releases.push(() => {
        inFlight--;
        r(listing(0));
      }),
    );
  });
  gated = true;
  void qc.refetchQueries({ queryKey: MARKETPLACE_QUERY_KEY });
  await new Promise((r) => setTimeout(r, 0));
  publishMarketplace(qc, listing(0));
  const refresh = invalidateMarketplace(qc);
  await new Promise((r) => setTimeout(r, 0));
  assert.equal(releases.length, 1, "second GET must wait for the first");
  releases[0]!();
  await new Promise((r) => setTimeout(r, 0));
  assert.equal(releases.length, 2, "the refresh runs once the first settles");
  releases[1]!();
  await refresh;
  assert.equal(maxInFlight, 1);
  assert.equal(obs.getCurrentResult().data, 0);
  unsub();
  qc.clear();
});

async function queuedBehindWire(opts: {
  signal?: AbortSignal;
  canStart?: () => boolean;
}) {
  let release: () => void = () => {};
  const first = serialisedFetch(
    () => new Promise<number>((r) => (release = () => r(1))),
  );
  let started = 0;
  const queued = serialisedFetch(async () => ++started, opts);
  return { first, queued, release: () => release(), started: () => started };
}

test("a queued GET cancelled by a later publish never starts (#3257)", async () => {
  const ctl = new AbortController();
  const q = await queuedBehindWire({ signal: ctl.signal });
  ctl.abort();
  q.release();
  await q.first;
  await assert.rejects(q.queued, { name: "AbortError" });
  assert.equal(q.started(), 0);
});

test("a queued GET never starts once the tab is hidden while it waits (#3257)", async () => {
  let visible = true;
  const q = await queuedBehindWire({ canStart: () => visible });
  visible = false;
  q.release();
  await q.first;
  await assert.rejects(q.queued, { name: "AbortError" });
  assert.equal(q.started(), 0);
});

test("post-action invalidation replaces a pre-action poll still in flight (#3261)", async () => {
  let n = 1;
  let release: () => void = () => {};
  let gated = false;
  const { qc, obs, unsub } = await badge(() => {
    if (!gated) return Promise.resolve(listing(n));
    gated = false;
    // The poll captured pre-action state (1 update) but settles late.
    return new Promise((r) => (release = () => r(listing(1))));
  });
  gated = true;
  void qc.refetchQueries({ queryKey: MARKETPLACE_QUERY_KEY });
  await new Promise((r) => setTimeout(r, 0));
  n = 0; // the action applied the update
  const done = invalidateMarketplace(qc);
  await new Promise((r) => setTimeout(r, 0));
  release();
  await done;
  assert.equal(obs.getCurrentResult().data, 0);
  unsub();
  qc.clear();
});

test("a mount guard reports the view unmounted (#3261)", () => {
  const g = createMountGuard();
  assert.equal(g.live, true);
  g.unmount();
  assert.equal(g.live, false);
});

test("settleMarketListing: publishes while mounted; after unmount a post-mutation reload still refreshes the badge (#3261)", async () => {
  const listing = {
    entries: [{ updateAvailable: true }],
  } as unknown as Parameters<typeof settleMarketListing>[2];
  const fresh = {
    entries: [],
  } as unknown as Parameters<typeof settleMarketListing>[2];
  // Mounted: published directly.
  {
    const qc = new QueryClient();
    const g = createMountGuard();
    assert.equal(settleMarketListing(qc, g, listing, false), "published");
    assert.deepEqual(qc.getQueryData(["marketplace"]), listing);
    qc.clear();
  }
  // Unmounted background poll: ignored, never published.
  {
    const qc = new QueryClient();
    const g = createMountGuard();
    g.unmount();
    assert.equal(settleMarketListing(qc, g, listing, false), "ignored");
    assert.equal(qc.getQueryData(["marketplace"]), undefined);
    qc.clear();
  }
  // Unmounted (navigated away during the mutation or its reload): the badge
  // query is invalidated and refetches the post-mutation listing.
  {
    const qc = new QueryClient();
    let calls = 0;
    const obs = new QueryObserver(qc, {
      queryKey: ["marketplace"],
      queryFn: async () => {
        calls += 1;
        return calls === 1 ? listing : fresh;
      },
      retry: false,
    });
    const unsub = obs.subscribe(() => {});
    await new Promise((r) => setTimeout(r, 0));
    assert.equal(calls, 1);
    const g = createMountGuard();
    g.unmount();
    assert.equal(settleMarketListing(qc, g, listing, true), "invalidated");
    for (let i = 0; i < 5 && calls < 2; i++) {
      await new Promise((r) => setTimeout(r, 0));
    }
    assert.equal(calls, 2);
    assert.deepEqual(qc.getQueryData(["marketplace"]), fresh);
    unsub();
    qc.clear();
  }
});

test("a post-unmount invalidation never overlaps the view's queued reload GET (#3261)", async () => {
  let inFlight = 0;
  let maxInFlight = 0;
  const releases: Array<() => void> = [];
  let gated = false;
  const get = () => {
    if (!gated) return Promise.resolve(listing(1));
    inFlight++;
    maxInFlight = Math.max(maxInFlight, inFlight);
    return new Promise<never>((r) =>
      releases.push(() => {
        inFlight--;
        r(listing(0));
      }),
    );
  };
  const { qc, unsub } = await badge(get);
  gated = true;
  const guard = createMountGuard();
  guard.unmount();
  // The finished post-mutation reload invalidates the badge after unmount ...
  assert.equal(settleMarketListing(qc, guard, listing(0), true), "invalidated");
  // ... while the view drains its queued reload through the same wire gate.
  const viewGet = serialisedFetch(get);
  for (let i = 0; i < 4; i++) {
    await new Promise((r) => setTimeout(r, 0));
    releases.splice(0).forEach((r) => r());
  }
  await viewGet;
  assert.equal(maxInFlight, 1);
  unsub();
  qc.clear();
});

test("a view listing started before an invalidation never cancels the badge's post-action refetch (#3261)", async () => {
  let serverUpdates = 1;
  const releases: Array<() => void> = [];
  let gated = false;
  const get = (): Promise<never> => {
    const snapshot = serverUpdates;
    if (!gated) return Promise.resolve(listing(snapshot));
    return new Promise<never>((r) => releases.push(() => r(listing(snapshot))));
  };
  const { qc, obs, unsub } = await badge(get);
  assert.equal(obs.getCurrentResult().data, 1);
  let viewShown: unknown = null;
  const unwatch = watchMarketplaceListing(qc, (d) => (viewShown = d));
  gated = true;
  const guard = createMountGuard();
  // The mounted view starts a listing (pre-update state) ...
  const startGen = marketplaceGeneration();
  const viewGet = serialisedFetch(get);
  // ... then a template update lands and invalidates the badge.
  serverUpdates = 0;
  const inv = invalidateMarketplace(qc);
  await new Promise((r) => setTimeout(r, 0));
  releases.splice(0).forEach((r) => r());
  const stale = await viewGet;
  assert.equal(
    settleMarketListing(qc, guard, stale, false, startGen),
    "superseded",
  );
  for (let i = 0; i < 4; i++) {
    await new Promise((r) => setTimeout(r, 0));
    releases.splice(0).forEach((r) => r());
  }
  await inv;
  await new Promise((r) => setTimeout(r, 0));
  assert.equal(obs.getCurrentResult().data, 0);
  // The view ends on the post-action listing, not the superseded one.
  assert.deepEqual(viewShown, listing(0));
  unwatch();
  unsub();
  qc.clear();
});

test("a superseded post-mutation reload awaits the pending replacement listing (#3261)", async () => {
  let serverUpdates = 1;
  const releases: Array<() => void> = [];
  let gated = false;
  const get = (): Promise<never> => {
    const snapshot = serverUpdates;
    if (!gated) return Promise.resolve(listing(snapshot));
    return new Promise<never>((r) => releases.push(() => r(listing(snapshot))));
  };
  const { qc, unsub } = await badge(get);
  gated = true;
  serverUpdates = 0;
  void invalidateMarketplace(qc);
  let settled: unknown = "pending";
  const wait = awaitSupersedingListing(qc).then((d) => (settled = d));
  for (let i = 0; i < 3; i++) await new Promise((r) => setTimeout(r, 0));
  // The replacement fetch is held pending: the reload must not resolve yet.
  assert.equal(settled, "pending");
  for (let i = 0; i < 4; i++) {
    await new Promise((r) => setTimeout(r, 0));
    releases.splice(0).forEach((r) => r());
  }
  await wait;
  assert.deepEqual(settled, listing(0));
  unsub();
  qc.clear();
});

test("a superseded post-mutation reload never returns stale data when the replacement fails or is skipped (#3261)", async () => {
  // Failed replacement.
  let fail = false;
  const get = (): Promise<never> =>
    fail ? Promise.reject(new Error("boom")) : Promise.resolve(listing(1));
  const { qc, unsub } = await badge(get);
  fail = true;
  void invalidateMarketplace(qc);
  assert.equal(await awaitSupersedingListing(qc), undefined);
  unsub();
  qc.clear();
  // Skipped replacement: no active (enabled) observer refetches.
  const qc2 = new QueryClient();
  qc2.setQueryData(MARKETPLACE_QUERY_KEY, listing(1));
  void invalidateMarketplace(qc2);
  assert.equal(await awaitSupersedingListing(qc2), undefined);
  qc2.clear();
});
