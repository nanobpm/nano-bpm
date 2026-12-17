// The Process Explorer's one seam to the engine it shows.
//
// The Explorer renders the console API's wire model (`./gen`, generated from
// spec-console/console-api.yaml, and `./gen-c8`, the Camunda REST subset) but
// never fetches it itself: the host passes an `ExplorerDataSource`. The nano
// console's source wraps its generated `/console/api` + `/v2` clients; another
// host (e.g. an embedded engine) maps its own state onto the same shapes.
//
// Operator actions are optional. A host that can't suspend, resume, cancel,
// resolve or write variables leaves the method out and the Explorer hides the
// matching control, so a read-only host never renders a dead button.
import {
  createContext,
  useContext,
  useEffect,
  useMemo,
  useRef,
  type ReactNode,
} from "react";
import {
  QueryClient,
  QueryClientProvider,
  useQueryClient,
} from "@tanstack/react-query";
import type { Query } from "@tanstack/react-query";
import type {
  InstanceDetail,
  InstancePage,
  InstanceTrace,
  ListInstancesData,
  ListProcessDefinitionsData,
  ListProcessDefinitionVersionsData,
  ProcessDefinitionGroupPage,
  ProcessDefinitionVersionPage,
  SetInstanceVariablesRequest,
} from "./gen";
import type {
  AgentInstanceHistoryItemResult,
  AgentInstanceResult,
} from "./gen-c8/types.gen";
import type { TranscriptPage } from "./liveTranscript.ts";

/** The list query: paging plus the Explorer's state / incident / definition
 *  filters. */
export type InstanceListQuery = NonNullable<ListInstancesData["query"]>;
/** One page of processes, grouped by BPMN process id, with a text filter. */
export type ProcessListQuery = NonNullable<ListProcessDefinitionsData["query"]>;
/** One page of the versions of one process, newest first. */
export type ProcessVersionListQuery =
  ListProcessDefinitionVersionsData["query"];

/** An accepted definition deletion. History deletion runs asynchronously; a
 *  batch operation key is present when the server created one. */
export interface DefinitionDeletionResult {
  batchOperationKey?: string;
}

export interface ExplorerDataSource {
  /**
   * One page of process instances, newest first. Must honour every filter in
   * the query; the definition filters (`processDefinitionId`,
   * `processDefinitionVersion`) are only ever sent when `definitions` is
   * provided (see below).
   */
  listInstances(query: InstanceListQuery): Promise<InstancePage>;

  /**
   * Process definitions (#2874): the paged process list and each process's
   * versions. Providing this also declares that `listInstances` honours the
   * definition filters. Leave it out when the host cannot filter by
   * definition: the Explorer then hides the process selectors and the
   * processes view, and shows an error for a `?process=` deep link rather than
   * an unfiltered list that claims to be filtered.
   */
  definitions?: {
    listProcesses(query: ProcessListQuery): Promise<ProcessDefinitionGroupPage>;
    listVersions(
      query: ProcessVersionListQuery,
    ): Promise<ProcessDefinitionVersionPage>;
    /**
     * Delete one process definition version and all its finished instances
     * (#2875; on the nano server `POST /v2/resources/{key}/deletion` with
     * `deleteHistory: true`). Reject with the server's message when it refuses
     * (409 while instances run, 401/403). Leave it out when the host cannot
     * delete definitions: the Explorer then shows no delete action.
     */
    deleteVersion?(
      processDefinitionKey: string,
    ): Promise<DefinitionDeletionResult>;
    /**
     * Resolve once the batch operation a `deleteVersion` started has finished
     * (its history is deleted asynchronously). When provided, the Explorer
     * refreshes its caches again on completion, so a source without
     * `subscribe` never keeps a detail fetched before the batch removed it.
     * Leave it out when the host has no batch status (or relies on
     * `subscribe`).
     */
    awaitBatchOperation?(batchOperationKey: string): Promise<unknown>;
    /** Link to a batch operation's view, when the host has one. */
    batchOperationHref?(batchOperationKey: string): string | undefined;
  };
  /** An instance with its variables, jobs, incidents and live tokens. */
  getInstance(instanceKey: string): Promise<InstanceDetail>;
  /**
   * The instance's execution trace, or `undefined` when there is none (never
   * traced, or evicted). Reject only on a real failure: the Explorer shows an
   * error for a rejection and an empty state for `undefined`.
   */
  getTrace(instanceKey: string): Promise<InstanceTrace | undefined>;
  /** The deployed BPMN XML of a process definition, or `null` if unavailable. */
  getProcessXml(processDefinitionKey: string): Promise<string | null>;

  cancelInstance?(instanceKey: string): Promise<unknown>;
  suspendInstance?(instanceKey: string): Promise<unknown>;
  resumeInstance?(instanceKey: string): Promise<unknown>;
  resolveIncident?(instanceKey: string, incidentKey: string): Promise<unknown>;
  setVariables?(
    instanceKey: string,
    request: SetInstanceVariablesRequest,
  ): Promise<unknown>;

  /**
   * Call `onChange` whenever the engine's state may have moved on (and once
   * after a reconnect, to catch up). Returns an unsubscribe function. Without
   * it the Explorer shows what it fetched and refreshes only after its own
   * actions.
   */
  subscribe?(onChange: () => void): () => void;

  /** Agent sessions (#1314). Leave out when the engine runs no agents. */
  agents?: {
    /** Every AgentInstance run inside one process instance. */
    listAgentInstances(
      processInstanceKey: string,
    ): Promise<AgentInstanceResult[]>;
    /** The turn log of one AgentInstance (any order): COMMITTED and PENDING
     *  items, as selected by `AGENT_HISTORY_FILTER` (nano-bpm#1686). */
    getAgentHistory(
      agentInstanceKey: string,
    ): Promise<AgentInstanceHistoryItemResult[]>;
    /** Optional live tail of an in-flight run: the producer's transcript stream
     *  (Nano Workforce transcript format) from `from` on, or null when it has none.
     *  When given, the agent panel shows text and tool calls as they happen. */
    followTranscript?(
      agentInstanceKey: string,
      from: number,
    ): Promise<TranscriptPage | null>;
  };
}

const DataSourceContext = createContext<ExplorerDataSource | null>(null);

/**
 * A fresh query cache for one data source, inheriting the host's default query
 * options. Explorer query keys (`["instance", key]`, `["process-xml", def]`, …)
 * are not source-qualified, so sharing one cache across sources would show one
 * engine's data (XML is cached forever) while actions target another. Giving
 * each source its own cache removes that collision class for every key, present
 * and future, rather than namespacing each key by hand.
 */
export function createSourceQueryClient(parent?: QueryClient): QueryClient {
  return new QueryClient(
    parent ? { defaultOptions: parent.getDefaultOptions() } : undefined,
  );
}

/**
 * Makes `source` the data source of every Explorer component below it, with a
 * query cache private to that source (see `createSourceQueryClient`). Passing a
 * different `source` starts from an empty cache. Needs a host
 * `QueryClientProvider` above it, whose default options it inherits.
 */
export function ExplorerDataProvider({
  source,
  children,
}: {
  source: ExplorerDataSource;
  children: ReactNode;
}) {
  const parent = useQueryClient();
  const client = useMemo(
    () => createSourceQueryClient(parent),
    [parent, source],
  );
  useEffect(() => () => client.clear(), [client]);
  return (
    <QueryClientProvider client={client}>
      <DataSourceContext.Provider value={source}>
        {children}
      </DataSourceContext.Provider>
    </QueryClientProvider>
  );
}

export function useExplorerData(): ExplorerDataSource {
  const source = useContext(DataSourceContext);
  if (!source) {
    throw new Error(
      "Process Explorer components need an <ExplorerDataProvider source={…}> above them",
    );
  }
  return source;
}

/** Decides whether a cached query (its full key) may change on a live edge;
 *  `false` leaves it alone (e.g. a completed agent run's immutable history). */
export type LiveQueryFilter = (queryKey: readonly unknown[]) => boolean;

/**
 * Handles one live edge: invalidates every cached query under the given key
 * prefixes that `mayChange` admits (nano-bpm#3255).
 *
 * Never cancels an in-flight fetch. The live stream is engine-global and can
 * fire faster than a slow fetch resolves; cancelling and restarting on each
 * edge would livelock the query in loading forever. But an edge that lands
 * mid-fetch must not be lost either: that fetch may have read the server
 * before the change, and its success clears the invalidation. So such a query
 * is flagged and refetched exactly once after the running fetch settles
 * (edges during that wait coalesce into the one refetch).
 */
export function invalidateOnLiveEdge(
  queryClient: QueryClient,
  queryKeys: readonly string[],
  mayChange?: LiveQueryFilter,
): void {
  const cache = queryClient.getQueryCache();
  for (const key of queryKeys) {
    const admit = (q: Query) => !mayChange || mayChange(q.queryKey);
    for (const q of cache.findAll({ queryKey: [key] })) {
      if (q.state.fetchStatus === "fetching" && admit(q)) {
        refetchAfterSettle(queryClient, q);
      }
    }
    void queryClient.invalidateQueries(
      {
        queryKey: [key],
        predicate: (q) => admit(q) && q.state.fetchStatus !== "fetching",
      },
      { cancelRefetch: false },
    );
  }
}

/**
 * Invalidates every cached query under the given key prefixes and resolves once
 * each has been refetched with post-change data. Like `invalidateOnLiveEdge`, a
 * query whose fetch is already in flight is not reused (it may have read the
 * server before the change): it is refetched once that fetch settles, and the
 * returned promise waits for that refetch too (nano-bpm#2897).
 */
export async function invalidateAfterChange(
  queryClient: QueryClient,
  queryKeys: readonly string[],
): Promise<void> {
  const cache = queryClient.getQueryCache();
  const waits: Promise<unknown>[] = [];
  for (const key of queryKeys) {
    for (const q of cache.findAll({ queryKey: [key] })) {
      if (q.state.fetchStatus === "fetching") {
        waits.push(refetchAfterSettle(queryClient, q));
      }
    }
    waits.push(
      queryClient.invalidateQueries(
        {
          queryKey: [key],
          predicate: (q) => q.state.fetchStatus !== "fetching",
        },
        { cancelRefetch: false },
      ),
    );
  }
  await Promise.all(waits);
}

const pendingAfterSettle = new WeakMap<Query, Promise<void>>();

/** Refetches `query` once its in-flight fetch settles (coalesced per query);
 *  resolves when that refetch has completed (errors swallowed). */
function refetchAfterSettle(
  queryClient: QueryClient,
  query: Query,
): Promise<void> {
  const pending = pendingAfterSettle.get(query);
  if (pending) return pending;
  const cache = queryClient.getQueryCache();
  const done = new Promise<void>((resolve) => {
    const unsubscribe = cache.subscribe((event) => {
      if (event.query !== query) return;
      if (event.type === "removed") {
        pendingAfterSettle.delete(query);
        unsubscribe();
        resolve();
        return;
      }
      if (query.state.fetchStatus !== "idle") return;
      pendingAfterSettle.delete(query);
      unsubscribe();
      queryClient
        .invalidateQueries(
          { queryKey: query.queryKey, exact: true },
          { cancelRefetch: false },
        )
        .then(resolve, () => resolve());
    });
  });
  pendingAfterSettle.set(query, done);
  return done;
}

/**
 * Invalidates the given React Query key prefixes whenever the data source
 * reports a change. A no-op for a source without `subscribe`. `mayChange` is
 * read through a ref, so it may close over render state.
 */
export function useLiveInvalidation(
  queryKeys: string[],
  mayChange?: LiveQueryFilter,
) {
  const queryClient = useQueryClient();
  const source = useExplorerData();
  const filterRef = useRef(mayChange);
  filterRef.current = mayChange;
  useEffect(() => {
    if (!source.subscribe) return;
    return source.subscribe(() => {
      invalidateOnLiveEdge(queryClient, queryKeys, filterRef.current);
    });
    // queryKeys is a stable literal at the call sites; intentionally not a dep.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [queryClient, source]);
}
