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
    queryFn: fetchListing,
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

/** Mark the listing stale and refetch it, without overlapping a fetch. */
export function invalidateMarketplace(qc: QueryClient): Promise<void> {
  return qc.invalidateQueries(
    { queryKey: MARKETPLACE_QUERY_KEY },
    { cancelRefetch: false },
  );
}
