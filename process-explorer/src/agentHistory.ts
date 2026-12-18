// Agent history scrubber: the pure state model behind the Process Explorer's
// agent-session panel (nano-bpm#1314).
//
// The source of truth is the engine's AgentHistory turn log (Camunda 8.10
// parity, `POST /agent-instances/{key}/history/search`). Every history item is
// one *step* on the scrubber. Items sharing a `loopIteration` (one pass through
// the agent loop: the model reasons, selects tools, evaluates results) form one
// *chapter*. The span timeline places model calls (ASSISTANT items, from their
// `metrics.durationMs`) and tool calls (from the ASSISTANT item that requested
// them to the TOOL_RESULT that answered them) on fixed lanes.
//
// "Live" is turn granularity: new items arrive with each refetch and the
// playhead follows the end when it was already there. A running agent's turns
// are PENDING until its job completes (nano-bpm#1686), so the history shows
// PENDING and COMMITTED items; PENDING ones are marked as in progress.
//
// Pure: no React, no fetch. Rendering lives in components/AgentHistoryPanel.tsx.
// Lane/chapter model after the Temporal Agent Harness console
// (ui/src/lib/state/{stepTimeline,scrubLane}.ts, MIT).

import type {
  AgentInstanceHistoryFilter,
  AgentInstanceHistoryItemResult,
  AgentInstanceResult,
  AgentInstanceStatusEnum,
} from "./gen-c8/types.gen";

export type HistoryItem = AgentInstanceHistoryItemResult;

// --- Commit status -------------------------------------------------------------

/** The history search filter a data source should send. A harness streams each
 *  turn into AgentHistory as it happens, as a PENDING item that commits only when
 *  the job completes, so a long-running agent would have no transcript at all
 *  under a COMMITTED-only filter (nano-bpm#1686). DISCARDED items (a failed or
 *  superseded attempt's turns) stay out. */
export const AGENT_HISTORY_FILTER = {
  commitStatus: { $in: ["PENDING", "COMMITTED"] },
} as const satisfies AgentInstanceHistoryFilter;

/** A turn that is not final yet: its job is still running (or its attempt has
 *  not been settled). */
export function isPendingItem(item: HistoryItem): boolean {
  return item.commitStatus === "PENDING";
}

// --- Ordering ----------------------------------------------------------------

/** Engine order: `(loopIteration, producedAt)`, then the minted key as the
 *  final tiebreak (engine-core `agent.rs`). Keys are decimal strings of a
 *  64-bit counter, so compare by length before lexically. */
export function compareHistoryItems(a: HistoryItem, b: HistoryItem): number {
  if (a.loopIteration !== b.loopIteration) {
    return a.loopIteration - b.loopIteration;
  }
  const ta = Date.parse(a.producedAt);
  const tb = Date.parse(b.producedAt);
  if (ta !== tb) return ta - tb;
  return compareKeys(a.historyItemKey, b.historyItemKey);
}

export function compareKeys(a: string, b: string): number {
  if (a.length !== b.length) return a.length - b.length;
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Ordered, de-duplicated by `historyItemKey`. A page refetch can return an
 *  item already held, and the later copy wins (its commitStatus may have moved
 *  on from PENDING). */
export function orderHistory(items: readonly HistoryItem[]): HistoryItem[] {
  const byKey = new Map<string, HistoryItem>();
  for (const item of items) byKey.set(item.historyItemKey, item);
  return [...byKey.values()].sort(compareHistoryItems);
}

// --- Chapters (one per loop iteration) -----------------------------------------

export interface Chapter {
  loopIteration: number;
  /** Index of the chapter's first step. */
  startIndex: number;
  /** Index of the chapter's last step (inclusive). */
  endIndex: number;
  /** Position on the scrub bar, in percent of the whole bar. */
  leftPct: number;
  widthPct: number;
}

export function chapters(items: readonly HistoryItem[]): Chapter[] {
  const out: Chapter[] = [];
  const n = items.length;
  items.forEach((item, i) => {
    const last = out[out.length - 1];
    if (last && last.loopIteration === item.loopIteration) {
      last.endIndex = i;
    } else {
      out.push({
        loopIteration: item.loopIteration,
        startIndex: i,
        endIndex: i,
        leftPct: 0,
        widthPct: 0,
      });
    }
  });
  for (const c of out) {
    c.leftPct = (c.startIndex / n) * 100;
    c.widthPct = ((c.endIndex - c.startIndex + 1) / n) * 100;
  }
  return out;
}

/** The chapter holding step `index`, or undefined for an empty history. */
export function chapterAt(
  list: readonly Chapter[],
  index: number,
): Chapter | undefined {
  return list.find((c) => index >= c.startIndex && index <= c.endIndex);
}

// --- Playhead ------------------------------------------------------------------

export interface Playhead {
  /** The step shown, `-1` when there is no history yet. */
  index: number;
  /** Follow the end as new items arrive (live). Cleared by any manual move
   *  away from the end; restored by moving back to it. */
  follow: boolean;
}

export type ScrubAction =
  | "stepBack"
  | "stepForward"
  | "previousChapter"
  | "nextChapter"
  | "start"
  | "end";

export function initialPlayhead(count: number): Playhead {
  return { index: count - 1, follow: true };
}

function settle(index: number, count: number): Playhead {
  const clamped = Math.max(count === 0 ? -1 : 0, Math.min(index, count - 1));
  return { index: clamped, follow: clamped === count - 1 };
}

/** Moves the playhead. Chapter moves land on a chapter's first step; going
 *  back from inside a chapter first rewinds to its start (media-player
 *  convention). */
export function scrub(
  head: Playhead,
  action: ScrubAction,
  list: readonly Chapter[],
  count: number,
): Playhead {
  switch (action) {
    case "stepBack":
      return settle(head.index - 1, count);
    case "stepForward":
      return settle(head.index + 1, count);
    case "start":
      return settle(0, count);
    case "end":
      return settle(count - 1, count);
    case "nextChapter": {
      const next = list.find((c) => c.startIndex > head.index);
      return settle(next ? next.startIndex : count - 1, count);
    }
    case "previousChapter": {
      const here = chapterAt(list, head.index);
      if (here && head.index > here.startIndex) {
        return settle(here.startIndex, count);
      }
      const prev = [...list].reverse().find((c) => c.endIndex < head.index);
      return settle(prev ? prev.startIndex : 0, count);
    }
  }
}

/** Jump to an absolute step (a click or drag on the scrub bar). */
export function seek(index: number, count: number): Playhead {
  return settle(index, count);
}

/** Reconcile the playhead with a refetched history of `count` items: a
 *  following playhead tracks the new end; a parked one stays put (clamped, in
 *  case retention or a DISCARD shrank the list). */
export function onHistoryChanged(head: Playhead, count: number): Playhead {
  if (head.follow) return { index: count - 1, follow: true };
  return { ...settle(head.index, count), follow: false };
}

// --- Spans (the timeline) --------------------------------------------------------

export type SpanKind = "model" | "tool";

export interface Span {
  id: string;
  kind: SpanKind;
  label: string;
  loopIteration: number;
  startMs: number;
  /** `null` while still running (a tool call with no result yet). */
  endMs: number | null;
  /** The step that opened the span, so a click can seek to it. */
  stepIndex: number;
  /** 0-based lane within the kind; overlapping same-kind spans stack. */
  lane: number;
}

/**
 * Model spans come from ASSISTANT items with a `durationMs` (the span ends at
 * `producedAt`). Tool spans run from the ASSISTANT item that requested the call
 * to the TOOL_RESULT that answered it. The canonical contract correlates by ID:
 * a TOOL_RESULT carries a single `toolCalls` entry whose `toolCallId` names the
 * originating call (spec/agent-instances.yaml `AgentInstanceToolCall`), so only
 * that pending span closes — concurrent calls from the same request stay open
 * until their own result arrives. A result that carries no correlation entry (an
 * empty `toolCalls`, as a legacy producer emits) closes every call its requesting
 * item still has open; a result naming an unknown id matches nothing, so those
 * spans stay open. A tool call with no result yet is open (`endMs: null`).
 */
export function spans(items: readonly HistoryItem[]): Span[] {
  const out: Span[] = [];
  // Open tool spans by `toolCallId`, so a result closes only the call it
  // answers. Order of insertion is request order, used for the fallback sweep.
  const pending = new Map<string, Span>();
  items.forEach((item, i) => {
    const at = Date.parse(item.producedAt);
    if (item.role === "TOOL_RESULT") {
      const ids = item.toolCalls.map((c) => c.toolCallId);
      if (ids.length > 0) {
        for (const id of ids) {
          const s = pending.get(id);
          if (s) {
            s.endMs = at;
            pending.delete(id);
          }
        }
      } else {
        // No correlation entry: answer every call still open.
        for (const s of pending.values()) s.endMs = at;
        pending.clear();
      }
    }
    if (item.role !== "ASSISTANT") return;
    const duration = item.metrics?.durationMs;
    if (duration != null && duration >= 0) {
      out.push({
        id: `model:${item.historyItemKey}`,
        kind: "model",
        label: item.model ?? "model",
        loopIteration: item.loopIteration,
        startMs: at - duration,
        endMs: at,
        stepIndex: i,
        lane: 0,
      });
    }
    if (item.toolCalls.length > 0) {
      const calls = item.toolCalls.map((call): Span => ({
        id: `tool:${item.historyItemKey}:${call.toolCallId}`,
        kind: "tool",
        label: call.toolName,
        loopIteration: item.loopIteration,
        startMs: at,
        endMs: null,
        stepIndex: i,
        lane: 0,
      }));
      out.push(...calls);
      for (let c = 0; c < calls.length; c++) {
        pending.set(item.toolCalls[c].toolCallId, calls[c]);
      }
    }
  });
  assignLanes(out);
  return out;
}

/** Greedy lane packing per kind: a span takes the lowest lane whose previous
 *  span has ended. An open span holds its lane for good. */
function assignLanes(list: Span[]): void {
  const laneEnds = new Map<SpanKind, number[]>();
  const ordered = [...list].sort((a, b) => a.startMs - b.startMs);
  for (const s of ordered) {
    const ends = laneEnds.get(s.kind) ?? [];
    let lane = ends.findIndex((end) => end <= s.startMs);
    if (lane === -1) lane = ends.length;
    ends[lane] = s.endMs ?? Number.POSITIVE_INFINITY;
    laneEnds.set(s.kind, ends);
    s.lane = lane;
  }
}

// --- Totals ------------------------------------------------------------------------

export interface Totals {
  inputTokens: number;
  outputTokens: number;
  reasoningTokens: number;
  cacheReadTokens: number;
  modelMs: number;
  modelCalls: number;
  toolCalls: number;
}

/** Totals over steps `0..=upTo` (the playhead), so the readout scrubs too. */
export function totals(items: readonly HistoryItem[], upTo: number): Totals {
  const t: Totals = {
    inputTokens: 0,
    outputTokens: 0,
    reasoningTokens: 0,
    cacheReadTokens: 0,
    modelMs: 0,
    modelCalls: 0,
    toolCalls: 0,
  };
  for (const item of items.slice(0, upTo + 1)) {
    const m = item.metrics;
    t.inputTokens += m?.inputTokens ?? 0;
    t.outputTokens += m?.outputTokens ?? 0;
    t.reasoningTokens += m?.reasoningTokenCount ?? 0;
    t.cacheReadTokens += m?.cacheReadTokenCount ?? 0;
    t.modelMs += m?.durationMs ?? 0;
    if (item.role === "ASSISTANT") {
      t.modelCalls += 1;
      // Only ASSISTANT items dispatch tool calls; a TOOL_RESULT's `toolCalls`
      // is a single-entry correlation reference back to the call it answers
      // (engine-core `agent_behavior.rs`), so counting it here would double
      // every completed call.
      t.toolCalls += item.toolCalls.length;
    }
  }
  return t;
}

// --- Agent instances on the diagram -------------------------------------------------

/** Statuses in which no turn is being produced (nano-bpm#3255).
 *
 *  `COMPLETED` is terminal, but the engine (like Camunda) only completes an
 *  AgentInstance when its process instance is cleaned up, so a finished run
 *  inside a still-running process rests at the worker-reported `IDLE` status
 *  indefinitely (e.g. every earlier round of a convergence loop). `IDLE` means
 *  "no job is working on this agent": nothing is in flight, so the explorer
 *  shows it as settled. Its history is still refetched on live edges (see
 *  `historyMayChange`): `IDLE` is not immutable, since settling a job can
 *  discard pending turns and a run can resume and return to `IDLE` between
 *  notifications. If a new
 *  job resumes the agent, the worker moves it out of `IDLE` (THINKING, …); the
 *  agent-instances query is still live, so the run turns active again. */
const SETTLED: ReadonlySet<AgentInstanceStatusEnum> = new Set([
  "COMPLETED",
  "UNKNOWN",
  "IDLE",
]);

export function isAgentActive(status: AgentInstanceStatusEnum): boolean {
  return !SETTLED.has(status);
}

/** Statuses after which a run's history can no longer change. A subset of
 *  `SETTLED`: `IDLE` reads as settled but its history may still change. */
const HISTORY_FINAL: ReadonlySet<AgentInstanceStatusEnum> = new Set([
  "COMPLETED",
  "UNKNOWN",
]);

/** Whether `status` is final for history (`COMPLETED`/`UNKNOWN`). */
function isHistoryFinal(status: AgentInstanceStatusEnum): boolean {
  return HISTORY_FINAL.has(status);
}

/** Whether a run's history must be refetched once because its status just
 *  became final (nano-bpm#3255). History and status are fetched independently,
 *  so the cached history may predate the completion edge that the live-edge
 *  filter (`historyMayChange`) will now skip: one refresh after observing the
 *  final status, started after it and cancelling any older in-flight fetch,
 *  seals the history at its final snapshot. `prev` is `undefined` when the
 *  panel first observes the run (e.g. on remount): its own fetch follows the
 *  status, UNLESS a history fetch started earlier (before an unmount, so
 *  possibly before completion) is still in flight — mounting reuses that
 *  request rather than refetching, so its stale snapshot would stick
 *  (nano-bpm#3261). `historyInFlight` reports such a fetch. */
export function needsFinalRefresh(
  prev: AgentInstanceStatusEnum | undefined,
  next: AgentInstanceStatusEnum,
  historyInFlight = false,
): boolean {
  if (!isHistoryFinal(next)) return false;
  if (prev === undefined) return historyInFlight;
  return !isHistoryFinal(prev);
}

/** The last status a mounted `useAgentHistory` observed for a run. */
export interface SeenStatus {
  key: string | undefined;
  status?: AgentInstanceStatusEnum;
}

/** A fresh mount has observed NO status yet, even when the run is already
 *  final: seeding it with the current status would make a remount onto a
 *  COMPLETED run look like a final→final no-op and skip refreshing an
 *  inherited in-flight (pre-completion) history fetch (nano-bpm#3261). */
export function initialSeenStatus(key: string | undefined): SeenStatus {
  return { key, status: undefined };
}

/** Record `status` for `key` in `seen` and decide whether the run's history
 *  needs its one final refresh. A key change counts as a first observation. */
export function observeStatus(
  seen: SeenStatus,
  key: string | undefined,
  status: AgentInstanceStatusEnum | undefined,
  historyInFlight: boolean,
): { seen: SeenStatus; refresh: boolean } {
  const prev = seen.key === key ? seen.status : undefined;
  const refresh =
    key !== undefined &&
    status !== undefined &&
    needsFinalRefresh(prev, status, historyInFlight);
  return { seen: { key, status }, refresh };
}

/** The slice of a React Query client that {@link refreshFinalHistory} uses. */
export interface HistoryRefresher {
  cancelQueries(filters: {
    queryKey: unknown[];
    exact: boolean;
  }): Promise<void>;
  invalidateQueries(filters: {
    queryKey: unknown[];
    exact: boolean;
  }): Promise<void>;
}

/** Refetch one run's history after its status turned final (nano-bpm#3255).
 *  Any in-flight fetch is cancelled first, explicitly: its snapshot may predate
 *  completion, and `invalidateQueries({ cancelRefetch: true })` does NOT cancel
 *  a pending first fetch of a query with no cached data — it reuses it. Since
 *  live edges skip a final run's history, that stale response would stick. */
export async function refreshFinalHistory(
  qc: HistoryRefresher,
  agentInstanceKey: string,
): Promise<void> {
  const filters = {
    queryKey: [AGENT_HISTORY_KEY, agentInstanceKey],
    exact: true,
  };
  await qc.cancelQueries(filters);
  await qc.invalidateQueries(filters);
}

/** React Query key prefix of one run's history (`[AGENT_HISTORY_KEY, key]`). */
export const AGENT_HISTORY_KEY = "agent-history";

/** Live-edge filter (nano-bpm#3255): whether the query under `queryKey` may
 *  change. Only an agent-history query (`[AGENT_HISTORY_KEY, agentInstanceKey]`)
 *  of a known run in a final status (`COMPLETED`/`UNKNOWN`, not `IDLE`) is
 *  excluded; every other query, and the history of
 *  a run not (yet) in `instances`, may change. */
export function historyMayChange(
  queryKey: readonly unknown[],
  instances: readonly AgentInstanceResult[] | undefined,
): boolean {
  if (queryKey[0] !== AGENT_HISTORY_KEY) return true;
  const run = instances?.find((i) => i.agentInstanceKey === queryKey[1]);
  return run === undefined || !isHistoryFinal(run.status);
}

export interface ElementAgents {
  elementId: string;
  /** Oldest first, so a loop's runs read in order. */
  instances: AgentInstanceResult[];
  active: boolean;
  /** Status for the badge: the newest *active* instance when one is running,
   *  otherwise the newest instance. */
  status: AgentInstanceStatusEnum;
}

/** Groups a process instance's agent instances by the BPMN element that ran
 *  them. An element that ran more than once (loop, multi-instance, retry) holds
 *  one AgentInstance per run. */
export function agentsByElement(
  instances: readonly AgentInstanceResult[],
): Map<string, ElementAgents> {
  const out = new Map<string, ElementAgents>();
  const sorted = [...instances].sort(
    (a, b) =>
      Date.parse(a.creationDate) - Date.parse(b.creationDate) ||
      compareKeys(a.agentInstanceKey, b.agentInstanceKey),
  );
  for (const inst of sorted) {
    const entry = out.get(inst.elementId) ?? {
      elementId: inst.elementId,
      instances: [],
      active: false,
      status: inst.status,
    };
    entry.instances.push(inst);
    // `status` tracks the newest active run while any run is live; once every
    // run has settled it falls back to the newest run's (settled) status. This
    // keeps the badge honest when runs overlap: an older still-active run must
    // not leave the badge pulsing "done" because a newer run already completed.
    if (isAgentActive(inst.status)) {
      entry.active = true;
      entry.status = inst.status;
    } else if (!entry.active) {
      entry.status = inst.status;
    }
    out.set(inst.elementId, entry);
  }
  return out;
}

export interface AgentBadge {
  label: string;
  title: string;
  tone: "active" | "settled";
}

const STATUS_WORD: Record<AgentInstanceStatusEnum, string> = {
  UNKNOWN: "unknown",
  COMPLETED: "done",
  IDLE: "idle",
  INITIALIZING: "starting",
  THINKING: "thinking",
  TOOL_CALLING: "calling tools",
  TOOL_DISCOVERY: "discovering tools",
};

/** The diagram pill for an element's agent sessions: what it's doing now (when
 *  active) or how many model calls it took, and the run count when it ran more
 *  than once. */
export function agentBadge(entry: ElementAgents): AgentBadge {
  const runs = entry.instances.length;
  const calls = entry.instances.reduce(
    (n, i) => n + (i.metrics?.modelCalls ?? 0),
    0,
  );
  const what = entry.active
    ? STATUS_WORD[entry.status]
    : `${calls} ${calls === 1 ? "call" : "calls"}`;
  const label = runs > 1 ? `✦ ${what} · ${runs} runs` : `✦ ${what}`;
  const title =
    `Agent session${runs > 1 ? `s (${runs} runs)` : ""} on ${entry.elementId}: ` +
    `${STATUS_WORD[entry.status]}, ${calls} model ${calls === 1 ? "call" : "calls"}. ` +
    "Open the scrubber.";
  return { label, title, tone: entry.active ? "active" : "settled" };
}

/** Scrubber hotkeys (TAH `replayHotkeys` convention): arrows step one item,
 *  Shift+arrows jump a chapter (loop iteration), Home/End go to the ends. */
export function scrubActionForKey(e: {
  key: string;
  shiftKey: boolean;
}): ScrubAction | null {
  switch (e.key) {
    case "ArrowLeft":
      return e.shiftKey ? "previousChapter" : "stepBack";
    case "ArrowRight":
      return e.shiftKey ? "nextChapter" : "stepForward";
    case "Home":
      return "start";
    case "End":
      return "end";
    default:
      return null;
  }
}

export interface TimeWindow {
  startMs: number;
  endMs: number;
}

/** The time window the timeline draws: earliest span start or item to the
 *  latest end. Open spans run to `nowMs` while the agent is active, else to
 *  the last item. Never zero-width, so percentages stay finite. */
export function timeWindow(
  items: readonly HistoryItem[],
  list: readonly Span[],
  active: boolean,
  nowMs: number,
): TimeWindow | null {
  if (items.length === 0) return null;
  const produced = items.map((i) => Date.parse(i.producedAt));
  const startMs = Math.min(...produced, ...list.map((s) => s.startMs));
  let endMs = Math.max(...produced, ...list.map((s) => s.endMs ?? -Infinity));
  if (active && list.some((s) => s.endMs === null)) {
    endMs = Math.max(endMs, nowMs);
  }
  return { startMs, endMs: Math.max(endMs, startMs + 1) };
}

/** `ms` as a percentage across `w`, clamped to the bar. */
export function pctIn(w: TimeWindow, ms: number): number {
  const p = ((ms - w.startMs) / (w.endMs - w.startMs)) * 100;
  return Math.max(0, Math.min(100, p));
}
