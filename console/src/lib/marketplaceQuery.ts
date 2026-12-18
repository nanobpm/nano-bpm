// The ONE shared marketplace listing (#3257). The left-rail Extensions badge
// and the Extensions view both read the `["marketplace"]` React Query, so an
// install / update / removal (or a project template update) refreshes the
// badge at once instead of leaving it stale until the next 5-minute poll.
//
// - The badge subscribes with `marketplaceBadgeQueryOptions` — the count is a
//   derived `select`, never a parallel counter.
// - The Extensions view keeps its own single-flight gate (marketFetchGate.ts)
//   and PUBLISHES every listing it fetches (including the post-mutation
//   reload) into the shared query with `publishMarketplace` — no extra fetch.
// - Other state-changing actions call `invalidateMarketplace`, which never
//   stacks a fetch on an in-flight one (`cancelRefetch: false`), keeping the
//   no-overlap rule from #1330. The server re-derives `updateAvailable` from
//   the live pack store per response, so the refetch is served from its
//   metadata cache (no extra npm fan-out).
import type { QueryClient } from "@tanstack/react-query";
import type { GetMarketplaceResponse } from "../gen/types.gen.ts";
import { MARKETPLACE_POLL_MS } from "./marketplace.ts";

export const MARKETPLACE_QUERY_KEY = ["marketplace"] as const;

/** The badge's derived value: how many listed packs have an update. */
export function countMarketplaceUpdates(data: GetMarketplaceResponse): number {
  return data.entries.filter((e) => e.updateAvailable).length;
}

/**
 * The listing GET currently on the wire (settled or not), shared by every
 * badge query fetch. `publishMarketplace` cancels the query, which discards a
 * stale result and resets the query to idle — but the HTTP request itself
 * keeps running. Without this gate a visibility refetch or an invalidation
 * could then start a second GET on top of it, breaking #1330's no-overlap
 * rule. Each fetch waits for the previous one to actually settle first.
 */
let wireFetch: Promise<unknown> | null = null;

/** Live tab visibility: a hidden tab must never start a marketplace GET. */
export function tabVisible(): boolean {
  return typeof document === "undefined" || !document.hidden;
}

/**
 * Serialise listing GETs: wait for any request still on the wire (even one
 * whose query was cancelled) to settle, then start a fresh one, so at most one
 * marketplace GET is ever in flight and the result reflects post-wait state.
 *
 * Every start is re-checked AFTER the wait, since the world may have changed
 * while queued: a fetch whose query was cancelled meanwhile (`signal`, e.g. a
 * later `publishMarketplace`) or that may no longer start (`canStart`, e.g.
 * the tab was hidden) rejects without issuing a GET, so obsolete or
 * hidden-tab GETs never accumulate behind the gate.
 */
export async function serialisedFetch<T>(
  fetchListing: () => Promise<T>,
  opts: { signal?: AbortSignal; canStart?: () => boolean } = {},
): Promise<T> {
  const { signal, canStart = () => true } = opts;
  for (;;) {
    while (wireFetch) {
      const prev = wireFetch;
      await prev.then(
        () => undefined,
        () => undefined,
      );
      if (wireFetch === prev) wireFetch = null;
    }
    if (signal?.aborted || !canStart()) {
      throw new DOMException("marketplace fetch skipped", "AbortError");
    }
    if (!wireFetch) break;
  }
  const p = fetchListing();
  wireFetch = p;
  try {
    return await p;
  } finally {
    if (wireFetch === p) wireFetch = null;
  }
}

/**
 * Options for the rail badge's subscription. Polls every
 * `MARKETPLACE_POLL_MS` only while the tab is visible, refetches when it
 * becomes visible again, and — React Query's interval and focus refetches use
 * `cancelRefetch: false` — never starts a fetch while one is in flight. A
 * failed fetch keeps the last known count (no retry fan-out).
 */
export function marketplaceBadgeQueryOptions(
  fetchListing: () => Promise<GetMarketplaceResponse>,
  enabled = true,
) {
  return {
    queryKey: MARKETPLACE_QUERY_KEY,
    queryFn: ({ signal }: { signal: AbortSignal }) =>
      serialisedFetch(fetchListing, { signal, canStart: tabVisible }),
    enabled,
    refetchInterval: MARKETPLACE_POLL_MS,
    refetchIntervalInBackground: false,
    refetchOnWindowFocus: true,
    retry: false,
    select: countMarketplaceUpdates,
  } as const;
}

/**
 * Whether the badge query may fetch at all: studio-only, and never while the
 * tab is hidden. `refetchIntervalInBackground: false` only gates interval
 * ticks, not the initial fetch, so visibility must also gate `enabled`.
 */
export function marketplaceBadgeEnabled(
  isStudio: boolean,
  hidden: boolean,
): boolean {
  return isStudio && !hidden;
}

/**
 * Publish a listing the Extensions view just fetched into the shared query.
 * A fresher listing supersedes any in-flight badge poll: that poll may have
 * captured pre-update state, and its completion would otherwise overwrite this
 * listing with stale data. Cancelling it (synchronously, before the write)
 * discards its result.
 */
export function publishMarketplace(
  qc: QueryClient,
  data: GetMarketplaceResponse,
): void {
  void qc.cancelQueries({ queryKey: MARKETPLACE_QUERY_KEY });
  qc.setQueryData(MARKETPLACE_QUERY_KEY, data);
}

/**
 * Mark the listing stale and refetch it after a state-changing action, without
 * overlapping a GET on the wire (#1330, #3261).
 *
 * A poll already in flight may have captured PRE-action state, so reusing it
 * (`cancelRefetch: false`) would leave the badge stale until the next poll.
 * It is cancelled explicitly first — `invalidateQueries({ cancelRefetch: true })`
 * would still reuse a pending first fetch of a query with no data — so its
 * result is discarded, and the one final refetch waits behind
 * `serialisedFetch`'s wire gate, so the HTTP requests never overlap.
 */
export function invalidateMarketplace(qc: QueryClient): Promise<void> {
  invalidationGen += 1;
  const run = (async () => {
    await qc.cancelQueries({ queryKey: MARKETPLACE_QUERY_KEY });
    await qc.invalidateQueries({ queryKey: MARKETPLACE_QUERY_KEY });
  })();
  latestInvalidation = run.catch(() => undefined);
  return run;
}

let latestInvalidation: Promise<void> = Promise.resolve();

/**
 * Wait for the post-action refetch that superseded a view listing (#3261),
 * including any invalidation issued while waiting, and return the shared
 * listing it settled on. A post-mutation reload must not resolve before the
 * replacement lands: its caller re-enables Install/Update on resolve, and the
 * view would still hold the pre-action listing, permitting a duplicate action.
 * Resolves `undefined` when no successful post-action refresh landed.
 */
export async function awaitSupersedingListing(
  qc: QueryClient,
): Promise<GetMarketplaceResponse | undefined> {
  let gen: number;
  do {
    gen = invalidationGen;
    await latestInvalidation;
  } while (gen !== invalidationGen);
  // Only a SUCCESSFUL refetch clears `isInvalidated`. A failed refetch, or one
  // skipped because the badge query is disabled (hidden tab, non-studio),
  // leaves the pre-action listing marked invalidated: never hand that back as
  // the replacement, or the caller re-enables actions against stale data.
  const state = qc.getQueryState<GetMarketplaceResponse>(MARKETPLACE_QUERY_KEY);
  if (!state || state.isInvalidated || state.data === undefined)
    return undefined;
  return state.data;
}

/**
 * Shared invalidation generation (#3261). Bumped synchronously by every
 * `invalidateMarketplace`. A view listing whose request started under an
 * older generation may predate the action that invalidated, so it must not be
 * published: publishing would cancel the final post-action refetch and write
 * the pre-action listing over it.
 */
let invalidationGen = 0;

/** Capture when a view's listing request starts; pass to `settleMarketListing`. */
export function marketplaceGeneration(): number {
  return invalidationGen;
}

/**
 * Liveness of a mounted view (#3261): a listing fetched by a view that has
 * since unmounted is ignored rather than published, since it may predate a
 * state-changing action taken after the unmount and would otherwise overwrite
 * the badge's fresher listing.
 */
export interface MountGuard {
  readonly live: boolean;
  unmount(): void;
}

export function createMountGuard(): MountGuard {
  let live = true;
  return {
    get live() {
      return live;
    },
    unmount() {
      live = false;
    },
  };
}

/**
 * Hand a listing the Extensions view fetched to the shared query (#3261).
 * While the view is mounted it is published directly. After unmount it is
 * never published (it may predate a later action), but a POST-MUTATION reload
 * still owes the badge a refresh: the successful install/update/removal
 * changed server state, so the shared query is invalidated instead,
 * independently of the view's lifetime.
 */
export function settleMarketListing(
  qc: QueryClient,
  guard: MountGuard,
  listing: GetMarketplaceResponse,
  mutation: boolean,
  startGen: number = invalidationGen,
): "published" | "superseded" | "invalidated" | "ignored" {
  if (guard.live && startGen !== invalidationGen) {
    // Superseded by an invalidation issued after this request started: leave
    // the shared query (and its pending final refetch) alone.
    return "superseded";
  }
  if (guard.live) {
    publishMarketplace(qc, listing);
    return "published";
  }
  if (mutation) {
    void invalidateMarketplace(qc);
    return "invalidated";
  }
  return "ignored";
}

/**
 * Follow the shared listing from the Extensions view (#3261). A view listing
 * `settleMarketListing` reports as "superseded" predates an invalidating
 * action, so the view must not render it; instead it renders whatever the
 * shared query settles on next — the badge's post-action refetch — so the
 * list and the badge never disagree. Observes the cache only: never fetches.
 * Returns the unsubscribe function.
 */
export function watchMarketplaceListing(
  qc: QueryClient,
  onListing: (data: GetMarketplaceResponse) => void,
): () => void {
  return qc.getQueryCache().subscribe((ev) => {
    if (
      ev.type === "updated" &&
      ev.action.type === "success" &&
      ev.query.queryKey[0] === MARKETPLACE_QUERY_KEY[0]
    ) {
      onListing(ev.action.data as GetMarketplaceResponse);
    }
  });
}
