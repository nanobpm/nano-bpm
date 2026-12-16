import { test } from "node:test";
import assert from "node:assert/strict";
import { QueryClient, QueryObserver } from "@tanstack/react-query";
import {
  invalidateMarketplace,
  marketplaceBadgeEnabled,
  MARKETPLACE_QUERY_KEY,
  marketplaceBadgeQueryOptions,
  publishMarketplace,
  serialisedFetch,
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
  let calls = 0;
  let release: () => void = () => {};
  let gated = false;
  const { qc, unsub } = await badge(() => {
    if (!gated) return Promise.resolve(listing(0));
    calls++;
    return new Promise((r) => (release = () => r(listing(0))));
  });
  gated = true;
  const first = qc.refetchQueries({ queryKey: MARKETPLACE_QUERY_KEY });
  const second = invalidateMarketplace(qc);
  await new Promise((r) => setTimeout(r, 0));
  release();
  await Promise.all([first, second]);
  assert.ok(calls <= 1, `expected no overlapping fetch, got ${calls}`);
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
