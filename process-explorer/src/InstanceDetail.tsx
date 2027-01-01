import {
  useEffect,
  useId,
  useMemo,
  useRef,
  useState,
  type ReactNode,
  type RefObject,
} from "react";
import { createPortal } from "react-dom";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import type {
  InstanceDetail as InstanceDetailData,
  InstanceTrace,
  TraceElement,
  Variable,
} from "./gen";
import { useExplorerData, useLiveInvalidation } from "./dataSource.tsx";
import {
  ANCESTOR_CHAIN_QUERY_KEY,
  INSTANCE_QUERY_KEY,
  PROCESS_XML_QUERY_KEY,
  TRACE_QUERY_KEY,
} from "./queryKeys.ts";
import {
  isCancellable,
  isResumable,
  isSuspendable,
  cancelConfirmMessage,
} from "./instanceActions";
import { usePaneResize } from "./usePaneResize";
import { ResizeHandle } from "./ResizeHandle";
import BpmnViewer from "./BpmnViewer";
import AgentSessionPanel from "./AgentSessionPanel";
import { agentBadge, agentsByElement, historyMayChange } from "./agentHistory";
import {
  AGENT_HISTORY_KEY,
  AGENT_INSTANCES_KEY,
  useAgentInstances,
} from "./useAgentSessions";
import { IncidentReason } from "./IncidentReason";
import { InstanceTimes } from "./InstanceTimes";
import { TraceTimeline, fmtClock, fmtDuration } from "./TraceTimeline";
import {
  Badge,
  Button,
  CardGrid,
  Input,
  NavCard,
  SectionLabel,
  inputClass,
  useIsNarrow,
} from "./ui";
import {
  VALUE_JSON_ERROR,
  scopeKeyOptions,
  validateNewVariable,
} from "./newVariableForm";
import {
  buildAncestorChain,
  breadcrumbHops,
  activateHop,
} from "./instanceBreadcrumb";
import {
  callActivityElementIds,
  groupCalledInstances,
  resolveElementClick,
  type CalledInstanceGroup,
} from "./calledInstances";
import {
  filterByName,
  isPartial,
  localCount,
  localScopes,
  pinScope,
  resolveScope,
  selectElement,
  type LocalScope,
  type NoScopeReason,
  type ScopeSelection,
  type ScopeView,
} from "./variableScopes";
import { stateTone } from "./stateTone";

export default function InstanceDetail({
  instanceKey,
  onNavigateInstance,
}: {
  instanceKey: string;
  /// Navigate the Explorer's detail pane to another instance. Optional so a
  /// caller that doesn't wire it still compiles and renders (no navigation
  /// offered — e.g. the call-activity breadcrumb hops become inert). Owned by
  /// this slice (#1116); the parent->child "Called Process Instances" slice
  /// (#1117) consumes the same seam.
  onNavigateInstance?: (instanceKey: string) => void;
}) {
  // Detail refetches on the same live signal as the list; the trace is folded
  // from the same event stream, so refresh it on the same signal too. Agent
  // sessions ride the same edge: a committed AgentHistory item advances the
  // exported position, so the scrubber is live at turn granularity (#1314).
  const narrow = useIsNarrow();
  // Which drill-down is open full-screen on mobile (Model / Variables / Trace).
  const [panel, setPanel] = useState<null | "model" | "variables" | "trace">(
    null,
  );
  const [busy, setBusy] = useState(false);
  const [actionError, setActionError] = useState<string | null>(null);

  // Whose variables are shown (#4583): null is the global scope.
  const [selection, setSelection] = useState<ScopeSelection>(null);
  const variablesSectionRef = useRef<HTMLElement>(null);

  // Parent->child "Called Process Instances" navigation state. Selecting a
  // call-activity cell filters the section to that cell's children;
  // `calledFilter` holds the calling element id (null = show every called
  // instance). Selecting a call activity that has not
  // spawned a child yet surfaces `noCalledNotice` (the cell's id) as a clear
  // "no called instance" affordance. The section is scrolled into view via
  // `calledSectionRef`.
  const [calledFilter, setCalledFilter] = useState<string | null>(null);
  const [noCalledNotice, setNoCalledNotice] = useState<string | null>(null);
  const calledSectionRef = useRef<HTMLElement>(null);

  // Agent sessions on the diagram (#1314): the engine's AgentInstances for this
  // process instance, grouped by BPMN element, drawn as badges; `agentElement`
  // is the element whose session scrubber is open.
  const { data: agentInstances } = useAgentInstances(instanceKey);
  // A final (COMPLETED/UNKNOWN) run's history is immutable: leave it out of live refetches
  // (nano-bpm#3255). Its status still refreshes via AGENT_INSTANCES_KEY, so a
  // resumed run becomes live again on the next edge.
  useLiveInvalidation(
    [
      INSTANCE_QUERY_KEY,
      TRACE_QUERY_KEY,
      AGENT_INSTANCES_KEY,
      AGENT_HISTORY_KEY,
    ],
    (queryKey) => historyMayChange(queryKey, agentInstances),
  );
  const qc = useQueryClient();
  const source = useExplorerData();
  const agentMap = useMemo(
    () => agentsByElement(agentInstances ?? []),
    [agentInstances],
  );
  const agentBadges = useMemo(
    () =>
      [...agentMap.values()].map((entry) => ({
        elementId: entry.elementId,
        ...agentBadge(entry),
      })),
    [agentMap],
  );
  const [agentElement, setAgentElement] = useState<string | null>(null);

  // Explorer keeps this component mounted (no `key` prop) and simply swaps the
  // `instanceKey`, so the parent->child navigation slice above would otherwise
  // carry over: a filter or "has not called" notice selected on one instance
  // would stay applied to the next. Reset it whenever the inspected instance
  // changes so each instance starts from the unfiltered, notice-free view.
  useEffect(() => {
    setCalledFilter(null);
    setNoCalledNotice(null);
    setAgentElement(null);
    setSelection(null);
    setPanel(null);
  }, [instanceKey]);

  // Resizable, reload-persistent model space. Dragging the divider below the
  // BPMN diagram taller gives the model more room and shrinks the variables/
  // detail area beneath it; the height is stored under `nano.explorer.modelHeight`.
  const modelResize = usePaneResize({
    storageKey: "nano.explorer.modelHeight",
    axis: "y",
    initial: 288, // matches the previous fixed h-72
    min: 144,
    max: () =>
      typeof window === "undefined"
        ? 640
        : Math.max(200, window.innerHeight - 280),
  });

  const { data, isLoading, error } = useQuery({
    queryKey: [INSTANCE_QUERY_KEY, instanceKey],
    queryFn: () => source.getInstance(instanceKey),
  });

  const defKey = data?.instance.process_definition_key;
  const { data: xml } = useQuery({
    queryKey: [PROCESS_XML_QUERY_KEY, defKey],
    queryFn: () => source.getProcessXml(defKey!),
    enabled: !!defKey,
    staleTime: Infinity,
  });

  // Call-activity child->parent breadcrumb: when this instance was spawned by a
  // call activity (`parent_process_instance_key` is non-null — the snake_case
  // wire field from #1113), climb the parent linkage hop-by-hop to the root and
  // render a clickable path. Each parent's summary comes from the same
  // `[INSTANCE_QUERY_KEY, key]` query the detail pane uses, so the climb reuses cache
  // and dedupes. Gated on the current instance having a parent so a top-level
  // instance issues no extra request.
  const hasParent = data?.instance.parent_process_instance_key != null;
  const { data: ancestors } = useQuery({
    queryKey: [ANCESTOR_CHAIN_QUERY_KEY, instanceKey],
    queryFn: () =>
      buildAncestorChain(instanceKey, async (key) => {
        // Reuse the detail-pane cache: the base `[INSTANCE_QUERY_KEY, key]` query has
        // no `staleTime`, so `fetchQuery` would treat every cached entry as
        // stale and refetch each hop (including the currently viewed
        // instance). Read the cache first and only hit the network for hops we
        // haven't loaded yet, so the climb dedupes as intended.
        const cached = qc.getQueryData<InstanceDetailData>([
          INSTANCE_QUERY_KEY,
          key,
        ]);
        const detail =
          cached ??
          (await qc.fetchQuery({
            queryKey: [INSTANCE_QUERY_KEY, key],
            queryFn: () => source.getInstance(key),
          }));
        return detail?.instance ?? null;
      }),
    enabled: !!instanceKey && hasParent,
  });
  const crumbs = breadcrumbHops(ancestors ?? []);

  // The BPMN ids of the call-activity cells in this model. `onElementSelect`
  // (from #1114) only reports an element id, not its type, so this set lets us
  // tell a call activity that simply hasn't spawned a child yet apart from an
  // ordinary element (which must never attempt navigation). Parsed once per XML.
  const callActivityIds = useMemo(() => callActivityElementIds(xml), [xml]);

  // The execution trace is folded from a bounded in-memory ring, so it may be
  // absent (never traced, or evicted). Only a 404 means "no trace" — surfaced as
  // an explicit empty state. Any other failure (network, 5xx) is a real error we
  // throw so the section can render an error state instead of hiding it.
  const {
    data: trace,
    isLoading: traceLoading,
    error: traceError,
  } = useQuery({
    queryKey: [TRACE_QUERY_KEY, instanceKey],
    queryFn: () => source.getTrace(instanceKey),
    enabled: !!instanceKey,
    retry: false,
  });

  // Operator actions refresh both detail queries so the diagram overlay, the
  // incident list, the variables and the Process Trace section all reflect the
  // new engine state right away rather than waiting for the next SSE signal.
  const refresh = () => {
    qc.invalidateQueries({ queryKey: [INSTANCE_QUERY_KEY, instanceKey] });
    qc.invalidateQueries({ queryKey: [TRACE_QUERY_KEY, instanceKey] });
  };

  const onResolve = (incidentKey: string) => {
    setBusy(true);
    setActionError(null);
    source.resolveIncident!(instanceKey, incidentKey)
      .then(refresh)
      .catch((e) => setActionError(String(e)))
      .finally(() => setBusy(false));
  };

  const onSetVariable = (scopeKey: string, name: string, value: unknown) => {
    setBusy(true);
    setActionError(null);
    return source.setVariables!(instanceKey, {
      scopeKey,
      variables: { [name]: value },
    })
      .then(refresh)
      .catch((e) => {
        setActionError(String(e));
        throw e;
      })
      .finally(() => setBusy(false));
  };

  // Creating a NEW variable is the same PUT as inline edit, but with
  // `local: true` so the value lands on EXACTLY the chosen scope. Without it the
  // engine's default merge would push a name matching an ancestor upward instead
  // of creating it here (Zeebe local semantics). Mirrors `onSetVariable`'s
  // busy/error/refresh flow so the new row appears via `refresh()`.
  const onCreateVariable = (scopeKey: string, name: string, value: unknown) => {
    setBusy(true);
    setActionError(null);
    return source.setVariables!(instanceKey, {
      scopeKey,
      variables: { [name]: value },
      local: true,
    })
      .then(refresh)
      .catch((e) => {
        setActionError(String(e));
        throw e;
      })
      .finally(() => setBusy(false));
  };
  // first because it cannot be undone; refreshes the detail so the state badge
  // flips to Terminated and the overlay clears.
  const onCancelInstance = (processId: string) => {
    if (!window.confirm(cancelConfirmMessage(processId, instanceKey))) return;
    setBusy(true);
    setActionError(null);
    source.cancelInstance!(instanceKey)
      .then(refresh)
      .catch((e) => setActionError(String(e)))
      .finally(() => setBusy(false));
  };

  // Suspend/resume are reversible (unlike cancel), so no confirm prompt: the
  // operator can undo either instantly. Refresh so the state badge and the
  // Suspend/Resume affordance flip to match the new engine state.
  const onSuspendInstance = () => {
    setBusy(true);
    setActionError(null);
    source.suspendInstance!(instanceKey)
      .then(refresh)
      .catch((e) => setActionError(String(e)))
      .finally(() => setBusy(false));
  };

  const onResumeInstance = () => {
    setBusy(true);
    setActionError(null);
    source.resumeInstance!(instanceKey)
      .then(refresh)
      .catch((e) => setActionError(String(e)))
      .finally(() => setBusy(false));
  };

  if (isLoading) return <p className="p-8 text-fg-muted">Loading…</p>;
  if (error)
    return <p className="p-8 text-danger">Failed to load: {String(error)}</p>;
  if (!data) return null;

  const { instance, variables, jobs, incidents, active_elements } = data;
  // The child instances this parent spawned through its call activities (#1115,
  // snake_case wire field). Default to an empty list so an older server payload
  // that predates the field renders as "no called instances" rather than
  // crashing. Grouped by calling cell for the section and the "View all" filter.
  const calledInstances = data.called_instances ?? [];
  const calledGroups = groupCalledInstances(calledInstances);

  const elementInstances = data.element_instances;
  const scope = resolveScope({
    instanceKey: instance.key,
    variables,
    elementInstances,
    elementInstancesTotal: data.element_instances_total,
    selection,
  });
  // Adjusted during render, so no refresh can land between showing an
  // element's first run and fixing the selection on it.
  const pinned = pinScope(selection, scope);
  if (pinned !== selection) setSelection(pinned);

  // Show a scope's variables. A call activity also filters the called
  // instances to its children, or says that it has none yet.
  const showScope = (
    next: NonNullable<ScopeSelection>,
    called: "filter" | "none" | null,
  ) => {
    setSelection(next);
    setCalledFilter(called === "filter" ? next.elementId : null);
    setNoCalledNotice(called === "none" ? next.elementId : null);
    if (narrow) {
      setPanel("variables");
      return;
    }
    // Next frame: the sections above may change height in this commit. The
    // called instances sit right above the variables, so both show.
    requestAnimationFrame(() =>
      (called === "filter"
        ? calledSectionRef
        : variablesSectionRef
      ).current?.scrollIntoView({ behavior: "smooth", block: "start" }),
    );
  };

  const elementClick = (elementId: string) =>
    resolveElementClick(elementId, {
      called: calledInstances,
      callActivityIds,
      agentElementIds: agentMap,
    });

  const onDiagramElementSelect = (elementId: string) => {
    const click = elementClick(elementId);
    showScope(
      selectElement(instance.key, elementId, elementInstances),
      click.called,
    );
    if (click.openAgentSession) setAgentElement(elementId);
  };

  // A trace row is one exact element instance, so no run has to be picked.
  const onTraceRowSelect = (el: TraceElement) =>
    showScope(
      {
        instanceKey: instance.key,
        elementId: el.elementId,
        scopeKey: el.elementInstanceKey,
      },
      elementClick(el.elementId).called,
    );

  const onBadgeClick = (elementId: string) => {
    if (narrow) setPanel(null);
    setAgentElement(elementId);
  };

  const onShowGlobal = () => {
    setSelection(null);
    setCalledFilter(null);
    setNoCalledNotice(null);
  };
  // Live token positions drive the overlay. Active element instances cover every
  // wait state — including catch events, timers, receive tasks and event-based
  // gateways that have no job — so an instance parked on one still shows a token.
  // Union with pending-job element ids (belt and suspenders) and dedupe.
  const jobEls = jobs
    .filter((j) => j.state === "Created" || j.state === "Activated")
    .map((j) => j.element_id);
  // An archived (evicted) instance has no live tokens or jobs (#1783).
  const activeEls = instance.archived
    ? []
    : Array.from(
        new Set([...jobEls, ...active_elements.map((e) => e.element_id)]),
      );
  const incidentEls = incidents
    .filter((i) => i.state === "Active")
    .map((i) => i.element_id);

  const header = (
    <header className="border-b border-edge px-4 py-4 sm:px-8">
      <div className="flex items-center gap-3">
        <h1 className="min-w-0 truncate text-xl font-semibold text-fg">
          {instance.process_id}
        </h1>
        <Badge tone="neutral">{instance.state}</Badge>
        {instance.archived && (
          <Badge tone="neutral" className="uppercase tracking-wide">
            Archived
          </Badge>
        )}
        {instance.has_incident && <Badge tone="danger">Incident</Badge>}
        <div className="ml-auto flex shrink-0 items-center gap-2">
          {source.suspendInstance && isSuspendable(instance.state) && (
            <Button
              size="sm"
              variant="secondary"
              disabled={busy}
              onClick={onSuspendInstance}
            >
              Suspend
            </Button>
          )}
          {source.resumeInstance && isResumable(instance.state) && (
            <Button
              size="sm"
              variant="primary"
              disabled={busy}
              onClick={onResumeInstance}
            >
              Resume
            </Button>
          )}
          {source.cancelInstance && isCancellable(instance.state) && (
            <Button
              size="sm"
              variant="danger"
              disabled={busy}
              onClick={() => onCancelInstance(instance.process_id)}
            >
              Cancel instance
            </Button>
          )}
        </div>
      </div>
      <div className="mt-1 font-mono text-xs break-all text-fg-faint">
        instance {instance.key} · definition {instance.process_definition_key} ·
        v{instance.version}
      </div>
      <div className="mt-1 font-mono text-xs text-fg-faint">
        <InstanceTimes
          startedAt={instance.start_date_ms}
          endedAt={trace?.endedAt ?? null}
          durationMs={trace?.durationMs ?? null}
          suspendedDate={instance.suspendedDate}
        />
      </div>
      {instance.archived && (
        <p role="status" className="mt-2 text-xs text-fg-muted">
          Read from the history archive (segment{" "}
          <span className="font-mono">{instance.archived.segment}</span>,
          archived {instance.archived.archivedAt}). It has been evicted from the
          live read model: no live tokens or jobs.
        </p>
      )}
    </header>
  );

  // Operate-style call-activity breadcrumb: root → … → current. Rendered only
  // for a child instance (a resolved chain of more than one hop); a top-level
  // instance shows nothing. When navigation is wired, every ancestor hop is a
  // button that navigates the detail pane to that instance via
  // `onNavigateInstance`; without a handler the hops render as plain text (no
  // focusable no-op controls). The current instance is inert (`aria-current`).
  const canNavigate = typeof onNavigateInstance === "function";
  const breadcrumbBar = crumbs.length > 0 && (
    <nav
      aria-label="Call chain"
      className="border-b border-edge px-4 py-2 sm:px-8"
    >
      <ol className="flex flex-wrap items-center gap-x-1 gap-y-1 text-xs">
        {crumbs.map((hop, i) => (
          <li key={hop.key} className="flex items-center gap-x-1">
            {i > 0 && (
              <span aria-hidden className="text-fg-faint">
                ›
              </span>
            )}
            {hop.isCurrent ? (
              <span aria-current="page" className="font-medium text-fg">
                {hop.label}
              </span>
            ) : canNavigate ? (
              <button
                type="button"
                title={`Instance ${hop.key}`}
                onClick={() => activateHop(hop, onNavigateInstance)}
                className="rounded text-accent-strong hover:underline focus:outline-none focus-visible:ring-2 focus-visible:ring-accent"
              >
                {hop.label}
              </button>
            ) : (
              <span title={`Instance ${hop.key}`} className="text-fg-muted">
                {hop.label}
              </span>
            )}
          </li>
        ))}
      </ol>
    </nav>
  );

  const actionBanner = actionError && (
    <p className="mb-4 rounded-md border border-danger/30 bg-danger/10 px-3 py-2 text-sm text-danger">
      {actionError}
    </p>
  );

  // bg-white is intentional: the BPMN diagram canvas is a physical white
  // "sheet" regardless of theme — and keeping it white is what keeps the
  // fixed-light `.nano-active` / `.nano-incident` overlay colours legible on a
  // phone (they are deliberately not theme-driven).
  const modelBody = (
    <div className="h-full w-full bg-white">
      <BpmnViewer
        xml={xml ?? null}
        activeElementIds={activeEls}
        incidentElementIds={incidentEls}
        selectedId={scope.elementId}
        onElementSelect={onDiagramElementSelect}
        badges={agentBadges}
        onBadgeClick={onBadgeClick}
        fitOnResize
      />
    </div>
  );

  const variablesBody = (
    <VariablesPanel
      key={instance.key}
      instanceKey={instance.key}
      variables={variables}
      scope={scope}
      locals={localScopes(instance.key, variables, elementInstances)}
      listed={
        isPartial(elementInstances, data.element_instances_total)
          ? {
              count: elementInstances?.length ?? 0,
              total: data.element_instances_total ?? 0,
            }
          : null
      }
      onShowGlobal={onShowGlobal}
      onSelectScope={(scopeKey) =>
        setSelection({
          instanceKey: instance.key,
          elementId: scope.elementId,
          scopeKey,
        })
      }
      busy={busy}
      onCreate={source.setVariables && onCreateVariable}
      onSetVariable={source.setVariables && onSetVariable}
    />
  );

  const traceBody = (
    <TraceContent
      trace={trace}
      isLoading={traceLoading}
      error={traceError}
      onSelectElement={onTraceRowSelect}
      selectedElementInstanceKey={scope.scopeKey}
    />
  );

  const incidentsSection = incidents.length > 0 && (
    <Section title="Incidents">
      <ScrollX>
        <Table head={["Element", "Kind", "State", "Reason", ""]}>
          {incidents.map((i) => (
            <tr key={i.key} className="border-b border-edge">
              <Td>{i.element_id}</Td>
              <Td>{i.kind}</Td>
              <Td>{i.state}</Td>
              <Td className="align-top" title={i.reason}>
                <IncidentReason reason={i.reason} />
              </Td>
              <Td className="text-right">
                {source.resolveIncident && i.state === "Active" && (
                  <Button
                    size="sm"
                    disabled={busy}
                    onClick={() => onResolve(i.key)}
                  >
                    Resolve
                  </Button>
                )}
              </Td>
            </tr>
          ))}
        </Table>
      </ScrollX>
    </Section>
  );

  const jobsSection = (
    <Section title="Jobs">
      {jobs.length === 0 ? (
        <Empty>No jobs.</Empty>
      ) : (
        <ScrollX>
          <Table
            head={[
              "Element",
              "Type",
              "State",
              "Retries",
              "Worker",
              "Job key",
              "Activated",
              "Timeout",
            ]}
          >
            {jobs.map((j) => (
              <tr key={j.key} className="border-b border-edge">
                <Td>{j.element_id}</Td>
                <Td className="font-mono">{j.job_type}</Td>
                <Td>{j.state}</Td>
                <Td>{j.retries}</Td>
                <Td className="text-fg-faint">{j.worker ?? "—"}</Td>
                <Td className="font-mono text-fg-faint">{j.key}</Td>
                <Td className="text-fg-faint">
                  {j.activated_at_ms != null
                    ? fmtClock(j.activated_at_ms)
                    : "—"}
                </Td>
                <Td className="text-fg-faint">
                  {j.timeout_ms != null ? fmtDuration(j.timeout_ms) : "—"}
                </Td>
              </tr>
            ))}
          </Table>
        </ScrollX>
      )}
    </Section>
  );

  // "Called Process Instances": the child instances this parent spawned through
  // its call activities, each row navigating to the child (Operate's Details-tab
  // "Called Process Instance"). Rendered only when there is at least one. The
  // optional `noCalledNotice` banner is shown when the operator selected a call
  // activity that has not spawned a child yet.
  const calledNotice = noCalledNotice != null && (
    <div
      role="status"
      className="mb-6 flex items-center gap-2 rounded-md border border-edge bg-panel px-3 py-2 text-sm text-fg-muted"
    >
      <span>
        The call activity{" "}
        <span className="font-mono text-fg">{noCalledNotice}</span> has not
        called a process instance yet.
      </span>
      <button
        type="button"
        className="ml-auto rounded text-xs text-accent-strong hover:underline focus:outline-none focus-visible:ring-2 focus-visible:ring-accent"
        onClick={() => setNoCalledNotice(null)}
      >
        Dismiss
      </button>
    </div>
  );

  const calledInstancesSection = calledInstances.length > 0 && (
    <CalledInstancesSection
      sectionRef={calledSectionRef}
      groups={calledGroups}
      filterElementId={calledFilter}
      onClearFilter={() => setCalledFilter(null)}
      onNavigate={onNavigateInstance}
    />
  );
  // The open agent session (null if none, or if its element no longer has one).
  const agentSession = agentElement ? agentMap.get(agentElement) : undefined;
  const agentSessionPanel = agentSession && (
    <AgentSessionPanel
      key={agentSession.elementId}
      elementId={agentSession.elementId}
      instances={agentSession.instances}
      onClose={() => setAgentElement(null)}
    />
  );

  if (narrow) {
    const panels = {
      model: { title: `${instance.process_id} · Model`, body: modelBody },
      variables: {
        title: "Variables",
        body: (
          <>
            {actionBanner}
            {calledNotice}
            {calledFilter !== null && calledInstancesSection}
            {variablesBody}
          </>
        ),
      },
      trace: { title: "Process Trace", body: traceBody },
    } as const;
    const openPanel = panel ? panels[panel] : null;

    return (
      <div className="flex h-full flex-col">
        {header}
        {breadcrumbBar}
        <div className="nano-safe-x min-h-0 flex-1 overflow-auto p-4">
          {actionBanner}
          <CardGrid className="mb-6">
            <NavCard
              label="Model"
              description="BPMN diagram"
              onClick={() => setPanel("model")}
            />
            <NavCard
              label="Variables"
              description={`${variables.length} variable${
                variables.length === 1 ? "" : "s"
              }`}
              onClick={() => setPanel("variables")}
            />
            <NavCard
              label="Process Trace"
              description="Execution timeline"
              onClick={() => setPanel("trace")}
            />
          </CardGrid>
          {incidentsSection}
          {calledNotice}
          {calledInstancesSection}
          {jobsSection}
        </div>
        {/* An agent session covers the panel; closing it returns there. */}
        {openPanel && !agentSession && (
          <FullScreenPanel
            title={openPanel.title}
            onClose={() => setPanel(null)}
            bodyClassName={
              panel === "model"
                ? "min-h-0 flex-1 overflow-hidden bg-white"
                : "min-h-0 flex-1 overflow-auto p-4"
            }
          >
            {openPanel.body}
          </FullScreenPanel>
        )}
        {agentSession && (
          <FullScreenPanel
            title={`Agent session · ${agentSession.elementId}`}
            onClose={() => setAgentElement(null)}
            bodyClassName="min-h-0 flex-1 overflow-hidden"
          >
            {agentSessionPanel}
          </FullScreenPanel>
        )}
      </div>
    );
  }

  return (
    <div className="flex h-full">
      <div className="flex min-w-0 flex-1 flex-col">
        {header}
        {breadcrumbBar}

        <div style={{ height: modelResize.size }} className="shrink-0 bg-white">
          <BpmnViewer
            xml={xml ?? null}
            activeElementIds={activeEls}
            incidentElementIds={incidentEls}
            selectedId={scope.elementId}
            onElementSelect={onDiagramElementSelect}
            badges={agentBadges}
            onBadgeClick={onBadgeClick}
          />
        </div>

        <ResizeHandle
          axis="y"
          label="Resize the model space"
          onPointerDown={modelResize.onPointerDown}
          onKeyDown={modelResize.onKeyDown}
          dragging={modelResize.dragging}
          size={modelResize.size}
          min={modelResize.min}
          max={modelResize.max}
        />

        <div className="min-h-0 flex-1 overflow-auto p-8">
          {actionBanner}
          {incidentsSection}
          {calledNotice}
          {calledInstancesSection}
          <Section title="Variables" sectionRef={variablesSectionRef}>
            {variablesBody}
          </Section>
          {jobsSection}
          <Section title="Process Trace">{traceBody}</Section>
        </div>
      </div>
      {agentSession && (
        <div className="w-[min(480px,45vw)] shrink-0">{agentSessionPanel}</div>
      )}
    </div>
  );
}

/** A horizontally-scrollable wrapper so a wide table (jobs, variables) scrolls
 * within its own box instead of forcing the whole page to scroll sideways on a
 * phone. Inert on desktop, where the table already fits. */
function ScrollX({ children }: { children: ReactNode }) {
  return <div className="overflow-x-auto">{children}</div>;
}

/** Renders the shared trace timeline for an instance, an explicit empty state
 * when no trace was captured (the trace ring is bounded and evicts), or an error
 * state when the trace fetch failed for a non-404 reason. */
function TraceContent({
  trace,
  isLoading,
  error,
  onSelectElement,
  selectedElementInstanceKey,
}: {
  trace: InstanceTrace | undefined;
  isLoading: boolean;
  error?: Error | null;
  onSelectElement: (el: TraceElement) => void;
  selectedElementInstanceKey: string | null;
}) {
  if (isLoading) return <p className="text-sm text-fg-muted">Loading…</p>;
  if (error)
    return (
      <Empty>
        Failed to load the trace for this instance. Please try again.
      </Empty>
    );
  if (!trace)
    return (
      <Empty>
        No trace captured for this instance. Traces are held in a bounded
        in-memory ring and are not persisted.
      </Empty>
    );
  return (
    <TraceTimeline
      trace={trace}
      onSelectElement={onSelectElement}
      selectedElementInstanceKey={selectedElementInstanceKey}
    />
  );
}

/** A full-screen overlay for a mobile drill-in (Model / Variables / Trace).
 * Portals to the document body, closes on Escape or the ✕, and clears the notch
 * with the shared safe-area helper. */
function FullScreenPanel({
  title,
  onClose,
  bodyClassName = "min-h-0 flex-1 overflow-auto p-4",
  children,
}: {
  title: ReactNode;
  onClose: () => void;
  bodyClassName?: string;
  children: ReactNode;
}) {
  const titleId = useId();
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") onClose();
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [onClose]);

  if (typeof document === "undefined") return null;

  return createPortal(
    <div
      role="dialog"
      aria-modal="true"
      aria-labelledby={titleId}
      className="fixed inset-0 z-50 flex flex-col bg-app"
    >
      <header className="nano-safe-top nano-safe-x flex shrink-0 items-center gap-2 border-b border-edge px-4 py-3">
        <h2
          id={titleId}
          className="min-w-0 flex-1 truncate text-sm font-semibold text-fg"
        >
          {title}
        </h2>
        <button
          type="button"
          className="nano-touch -mr-2 rounded p-2 text-fg-muted hover:bg-hover hover:text-fg"
          aria-label="Close"
          onClick={onClose}
        >
          ✕
        </button>
      </header>
      <div className={`nano-safe-bottom nano-safe-x ${bodyClassName}`}>
        {children}
      </div>
    </div>,
    document.body,
  );
}

/** How many variables render at first, and per "Show more". */
const VARIABLES_PAGE_SIZE = 50;

const NO_SCOPE_TEXT: Record<NoScopeReason, string> = {
  "choose-run":
    "This element has several runs. Choose one to see its variables.",
  "not-run": "This element has not run in this instance.",
  "not-listed":
    "No run of this element is listed. This instance has too many element instances to list them all. A Process Trace row can open an exact run.",
  unmapped:
    "This server does not report which variables belong to an element. A Process Trace row or a scope key can open them.",
};

/** The Variables section (#4583): the variables of exactly one scope, global
 * unless an element is selected, with a run picker, a name filter and an "Add
 * variable" form. Creating merges through `onCreate` (a `local: true` PUT) and
 * defaults to the viewed scope; editing a row writes to the row's own scope. */
function VariablesPanel({
  instanceKey,
  variables,
  scope,
  locals,
  listed,
  onShowGlobal,
  onSelectScope,
  busy,
  onCreate,
  onSetVariable,
}: {
  instanceKey: string;
  variables: Variable[];
  scope: ScopeView;
  /** Every local scope with variables, offered in the global view. */
  locals: LocalScope[];
  /** Set when only some element instances are listed. */
  listed: { count: number; total: number } | null;
  onShowGlobal: () => void;
  onSelectScope: (scopeKey: string) => void;
  busy: boolean;
  /** Both absent when the data source can't write variables (read-only). */
  onCreate?: (
    scopeKey: string,
    name: string,
    value: unknown,
  ) => Promise<unknown>;
  onSetVariable?: (
    scopeKey: string,
    name: string,
    value: unknown,
  ) => Promise<unknown>;
}) {
  // The scope the form was opened on: it closes when another one is shown, so
  // a draft can't land on a scope the operator is no longer looking at.
  const [addingTo, setAddingTo] = useState<string | null>(null);
  const [query, setQuery] = useState("");
  const { scopeKey } = scope;
  const adding = scopeKey !== null && addingTo === scopeKey;
  const matches = filterByName(scope.variables, query);
  const hidden = localCount(instanceKey, variables);

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center gap-2">
        <h3 className="min-w-0 break-words text-sm font-medium text-fg">
          {scope.heading}
        </h3>
        {!scope.isGlobal && (
          <Button size="sm" variant="ghost" onClick={onShowGlobal}>
            Show global
          </Button>
        )}
        {scope.runs.length > 1 && (
          <select
            aria-label="Run"
            className={`${inputClass} max-w-full text-xs`}
            value={scopeKey ?? ""}
            onChange={(e) => onSelectScope(e.target.value)}
          >
            {/* Also what shows for a run opened by key that isn't listed. */}
            {!scope.runs.some((r) => r.key === scopeKey) && (
              <option value={scopeKey ?? ""} disabled>
                {scopeKey ? `Run ${scopeKey}` : "Choose a run…"}
              </option>
            )}
            {scope.runs.map((r) => (
              <option key={r.key} value={r.key}>
                {`${r.label} · ${new Date(r.startDateMs).toLocaleString()} · ${r.state}`}
              </option>
            ))}
          </select>
        )}
        <div className="ml-auto flex flex-wrap items-center gap-2">
          {scope.variables.length > 0 && (
            <Input
              type="search"
              aria-label="Filter variables by name"
              placeholder="Filter by name"
              value={query}
              onChange={(e) => setQuery(e.target.value)}
            />
          )}
          {onCreate && scope.writable && !adding && (
            <Button
              size="sm"
              variant="secondary"
              disabled={busy}
              onClick={() => setAddingTo(scopeKey)}
            >
              Add variable
            </Button>
          )}
        </div>
      </div>
      {scope.isGlobal && hidden > 0 && (
        <div className="flex flex-wrap items-center gap-2 text-xs text-fg-faint">
          <span>
            {plural(hidden, "local variable")} hidden. Select an element on the
            diagram or in the Process Trace to see its own, or open a scope:
          </span>
          <select
            aria-label="Open a local scope"
            className={`${inputClass} max-w-full text-xs`}
            value=""
            onChange={(e) => onSelectScope(e.target.value)}
          >
            <option value="" disabled>
              Open a scope…
            </option>
            {locals.map((l) => (
              <option key={l.key} value={l.key}>
                {`${l.label} (${l.count})`}
              </option>
            ))}
          </select>
        </div>
      )}
      {!scope.isGlobal && listed && (
        <p className="text-xs text-fg-faint">
          Only {listed.count} of this instance&apos;s {listed.total} element
          instances are listed, so runs without variables may be missing here.
        </p>
      )}
      {adding && onCreate && scope.writable && (
        <NewVariableForm
          key={scopeKey}
          instanceKey={instanceKey}
          viewedScopeKey={scopeKey}
          viewedLabel={scope.heading}
          scopes={scopeKeyOptions(instanceKey, variables, scopeKey)}
          variables={variables}
          busy={busy}
          onCreate={onCreate}
          onDone={() => setAddingTo(null)}
        />
      )}
      {scope.noScope ? (
        <Empty>{NO_SCOPE_TEXT[scope.noScope]}</Empty>
      ) : scope.variables.length === 0 ? (
        <Empty>
          {scope.isGlobal
            ? "No global variables."
            : "This element has no local variables."}
        </Empty>
      ) : matches.length === 0 ? (
        <Empty>No variable name contains “{query.trim()}”.</Empty>
      ) : (
        <VariableTable
          key={`${scopeKey}:${query}`}
          variables={matches}
          busy={busy}
          onSetVariable={scope.writable ? onSetVariable : undefined}
        />
      )}
      {scopeKey !== null && !scope.writable && onSetVariable && (
        <p className="text-xs text-fg-faint">
          This run has ended, so its variables are read-only.
        </p>
      )}
    </div>
  );
}

function plural(n: number, noun: string): string {
  return `${n} ${noun}${n === 1 ? "" : "s"}`;
}

/** The variables of one scope, a page at a time so hundreds stay usable. */
function VariableTable({
  variables,
  busy,
  onSetVariable,
}: {
  variables: Variable[];
  busy: boolean;
  onSetVariable?: (
    scopeKey: string,
    name: string,
    value: unknown,
  ) => Promise<unknown>;
}) {
  const [limit, setLimit] = useState(VARIABLES_PAGE_SIZE);
  return (
    <>
      <ScrollX>
        <Table head={["Name", "Value", ""]}>
          {variables.slice(0, limit).map((v) => (
            <VariableRow
              key={v.name}
              name={v.name}
              value={v.value}
              busy={busy}
              onSave={
                onSetVariable &&
                ((parsed) => onSetVariable(v.scope_key, v.name, parsed))
              }
            />
          ))}
        </Table>
      </ScrollX>
      {variables.length > limit && (
        <div className="flex items-center gap-2 text-xs text-fg-faint">
          Showing {limit} of {variables.length}
          <Button
            size="sm"
            variant="ghost"
            onClick={() => setLimit(limit + VARIABLES_PAGE_SIZE)}
          >
            Show more
          </Button>
        </div>
      )}
    </>
  );
}

/** Inline form to create a NEW variable: name (text), value (JSON, parsed and
 * validated exactly like inline edit) and a scope selector (defaulting to the
 * viewed scope). Validation — blank name, duplicate-on-scope, invalid
 * JSON — runs client-side before the request; on success the parent's
 * `refresh()` surfaces the new row and the form closes. */
function NewVariableForm({
  instanceKey,
  viewedScopeKey,
  viewedLabel,
  scopes,
  variables,
  busy,
  onCreate,
  onDone,
}: {
  instanceKey: string;
  viewedScopeKey: string;
  viewedLabel: string;
  scopes: string[];
  variables: Variable[];
  busy: boolean;
  onCreate: (
    scopeKey: string,
    name: string,
    value: unknown,
  ) => Promise<unknown>;
  onDone: () => void;
}) {
  const [name, setName] = useState("");
  const [valueDraft, setValueDraft] = useState("");
  const [scopeKey, setScopeKey] = useState(viewedScopeKey);
  const [error, setError] = useState<string | null>(null);
  const nameId = useId();
  const valueId = useId();
  const scopeId = useId();

  const submit = () => {
    if (busy) return;
    const result = validateNewVariable({
      name,
      valueDraft,
      scopeKey,
      variables,
    });
    if (!result.ok) {
      setError(result.error);
      return;
    }
    setError(null);
    onCreate(result.scopeKey, result.name, result.value)
      .then(onDone)
      .catch(() => {
        /* surfaced by the parent's action error banner */
      });
  };

  return (
    <div className="rounded-md border border-edge bg-inset/40 p-3">
      <div className="grid gap-3 sm:grid-cols-[1fr_1fr_auto] sm:items-end">
        <label className="flex flex-col gap-1">
          <span className="text-xs font-medium text-fg-faint" id={nameId}>
            Name
          </span>
          <Input
            aria-labelledby={nameId}
            value={name}
            autoFocus
            placeholder="myVariable"
            onChange={(e) => setName(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter") submit();
              if (e.key === "Escape") onDone();
            }}
          />
        </label>
        <label className="flex flex-col gap-1">
          <span className="text-xs font-medium text-fg-faint" id={valueId}>
            Value (JSON)
          </span>
          <Input
            aria-labelledby={valueId}
            className="font-mono text-xs"
            value={valueDraft}
            placeholder='42, true, "text"'
            onChange={(e) => setValueDraft(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter") submit();
              if (e.key === "Escape") onDone();
            }}
          />
        </label>
        <label className="flex flex-col gap-1">
          <span className="text-xs font-medium text-fg-faint" id={scopeId}>
            Scope
          </span>
          <select
            aria-labelledby={scopeId}
            className={`${inputClass} font-mono text-xs`}
            value={scopeKey}
            onChange={(e) => setScopeKey(e.target.value)}
          >
            {scopes.map((s) => (
              <option key={s} value={s}>
                {s === instanceKey
                  ? `${s} (global)`
                  : s === viewedScopeKey
                    ? `${s} (${viewedLabel})`
                    : s}
              </option>
            ))}
          </select>
        </label>
      </div>
      {error && <span className="mt-2 block text-xs text-danger">{error}</span>}
      <p className="mt-2 text-xs text-fg-faint">
        Created on exactly the chosen scope (<code>local: true</code>), so a
        name matching an ancestor is not merged upward.
      </p>
      <div className="mt-3 flex justify-end gap-2">
        <Button size="sm" disabled={busy} onClick={submit}>
          Add
        </Button>
        <Button size="sm" variant="ghost" disabled={busy} onClick={onDone}>
          Cancel
        </Button>
      </div>
    </div>
  );
}

/** One variable row with inline edit. The stored `value` is a serialized-JSON
 * string (e.g. `"text"`, `42`, `true`); the editor is seeded with it and the
 * input is parsed as JSON on save so the engine receives a typed value. */
function VariableRow({
  name,
  value,
  busy,
  onSave,
}: {
  name: string;
  value: string;
  busy: boolean;
  /** Absent when the variable can't be written: no Edit button. */
  onSave?: (parsed: unknown) => Promise<unknown>;
}) {
  const [editing, setEditing] = useState(false);
  // Collapse the row whenever the underlying value changes (switching instances
  // or after a refresh). InstanceDetail stays mounted and VariableRow keys are
  // stable within a scope, so a bare boolean would persist across value
  // changes — and deriving `expanded` from the value itself breaks when a value
  // recurs (expand A → switch to B → back to A would auto-expand A). Instead we
  // remember the value we last rendered and reset `expanded` during render when
  // it changes: React's recommended "adjust state when a prop changes" pattern,
  // no effect flash, and correct even when a value recurs.
  const [expanded, setExpanded] = useState(false);
  const [renderedValue, setRenderedValue] = useState(value);
  if (renderedValue !== value) {
    setRenderedValue(value);
    setExpanded(false);
  }
  const [draft, setDraft] = useState(value);
  const [parseError, setParseError] = useState<string | null>(null);

  // A value worth collapsing: multi-line, or too long to sit on one row without
  // blowing out the panel (e.g. an LLM prompt). Short scalars render as-is with
  // no toggle so the common case stays quiet.
  const isLong = value.length > 80 || value.includes("\n");

  const start = () => {
    setDraft(value);
    setParseError(null);
    setEditing(true);
  };
  const cancel = () => {
    setEditing(false);
    setParseError(null);
  };
  const save = () => {
    if (busy || !onSave) return;
    let parsed: unknown;
    try {
      parsed = JSON.parse(draft);
    } catch {
      setParseError(VALUE_JSON_ERROR);
      return;
    }
    onSave(parsed)
      .then(() => setEditing(false))
      .catch(() => {
        /* surfaced by the parent's action error banner */
      });
  };

  // Losing `onSave` mid-edit (the run ended) makes the row read-only again.
  if (!editing || !onSave) {
    return (
      <tr className="border-b border-edge align-top">
        <Td className="font-medium">{name}</Td>
        <Td className="font-mono text-fg-muted">
          <div className="flex max-w-[36rem] items-start gap-1.5">
            {isLong && (
              <button
                type="button"
                aria-label={expanded ? "Collapse value" : "Expand value"}
                aria-expanded={expanded}
                onClick={() => setExpanded((v) => !v)}
                className="mt-px shrink-0 select-none text-fg-faint hover:text-fg"
              >
                {expanded ? "▼" : "▶"}
              </button>
            )}
            {expanded ? (
              <pre className="min-w-0 flex-1 whitespace-pre-wrap break-words">
                {value}
              </pre>
            ) : (
              <span
                className={`min-w-0 flex-1 ${
                  isLong ? "truncate" : "break-words"
                }`}
              >
                {value}
              </span>
            )}
          </div>
        </Td>
        <Td className="text-right">
          {onSave && (
            <Button size="sm" variant="ghost" disabled={busy} onClick={start}>
              Edit
            </Button>
          )}
        </Td>
      </tr>
    );
  }

  return (
    <tr className="border-b border-edge">
      <Td className="font-medium">{name}</Td>
      <Td>
        <Input
          className="w-full font-mono text-xs"
          value={draft}
          autoFocus
          onChange={(e) => setDraft(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === "Enter") save();
            if (e.key === "Escape") cancel();
          }}
        />
        {parseError && (
          <span className="mt-1 block text-xs text-danger">{parseError}</span>
        )}
      </Td>
      <Td className="text-right whitespace-nowrap">
        <Button size="sm" disabled={busy} onClick={save}>
          Save
        </Button>{" "}
        <Button size="sm" variant="ghost" disabled={busy} onClick={cancel}>
          Cancel
        </Button>
      </Td>
    </tr>
  );
}

function Section({
  title,
  sectionRef,
  children,
}: {
  title: string;
  sectionRef?: RefObject<HTMLElement>;
  children: ReactNode;
}) {
  return (
    <section ref={sectionRef} className="mb-8">
      <SectionLabel>{title}</SectionLabel>
      {children}
    </section>
  );
}

function Table({ head, children }: { head: string[]; children: ReactNode }) {
  return (
    <table className="w-full border-collapse text-sm">
      <thead>
        <tr className="border-b border-edge text-left text-fg-faint">
          {head.map((h, idx) => (
            <th key={h || `col-${idx}`} className="py-2 pr-4 font-medium">
              {h}
            </th>
          ))}
        </tr>
      </thead>
      <tbody>{children}</tbody>
    </table>
  );
}

function Td({
  children,
  className = "",
  colSpan,
  title,
}: {
  children: ReactNode;
  className?: string;
  colSpan?: number;
  title?: string;
}) {
  return (
    <td className={`py-2 pr-4 ${className}`} colSpan={colSpan} title={title}>
      {children}
    </td>
  );
}

function Empty({ children }: { children: ReactNode }) {
  return <p className="text-sm text-fg-faint">{children}</p>;
}

/**
 * The "Called Process Instances" section: the child instances this parent
 * spawned through its call activities, grouped by the calling cell. Each row is
 * keyboard-activatable and navigates to the child via `onNavigate`. When
 * `filterElementId` is set (the operator selected a multi-instance call-activity
 * cell — "View all"), only that cell's rows are shown, with a "Show all" control
 * to clear the filter.
 */
function CalledInstancesSection({
  sectionRef,
  groups,
  filterElementId,
  onClearFilter,
  onNavigate,
}: {
  sectionRef: RefObject<HTMLElement>;
  groups: CalledInstanceGroup[];
  filterElementId: string | null;
  onClearFilter: () => void;
  onNavigate?: (instanceKey: string) => void;
}) {
  const shown =
    filterElementId != null
      ? groups.filter((g) => g.elementId === filterElementId)
      : groups;
  const filterLabel =
    filterElementId != null
      ? (groups.find((g) => g.elementId === filterElementId)?.elementName ??
        filterElementId)
      : null;
  const canNavigate = typeof onNavigate === "function";
  const rows = shown.flatMap((g) => g.instances.map((c) => ({ group: g, c })));

  return (
    <section ref={sectionRef} className="mb-8">
      <div className="mb-2 flex flex-wrap items-center gap-2">
        <SectionLabel>Called Process Instances</SectionLabel>
        {filterElementId != null && (
          <div className="flex items-center gap-2 text-xs text-fg-muted">
            <span>
              Showing <span className="font-mono text-fg">{filterLabel}</span>
            </span>
            <Button size="sm" variant="ghost" onClick={onClearFilter}>
              Show all
            </Button>
          </div>
        )}
      </div>
      {rows.length === 0 ? (
        <Empty>No called process instances.</Empty>
      ) : (
        <ScrollX>
          <Table head={["Called from", "Process", "Instance", "State", ""]}>
            {rows.map(({ group, c }) => {
              return (
                <tr
                  key={c.key}
                  className={`border-b border-edge ${
                    canNavigate ? "hover:bg-hover" : ""
                  }`}
                >
                  <Td title={group.elementId ?? undefined}>
                    {group.elementName ?? group.elementId ?? "—"}
                  </Td>
                  <Td>
                    {c.process_id}
                    <span className="text-fg-faint"> · v{c.version}</span>
                  </Td>
                  <Td className="font-mono text-fg-faint">
                    {canNavigate ? (
                      <button
                        type="button"
                        onClick={() => onNavigate?.(c.key)}
                        aria-label={`Open called instance ${c.process_id} ${c.key}`}
                        className="rounded font-mono text-accent-strong hover:underline focus:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-accent"
                      >
                        {c.key}
                      </button>
                    ) : (
                      c.key
                    )}
                  </Td>
                  <Td>
                    <Badge tone={stateTone(c.state, c.has_incident)}>
                      {c.state}
                    </Badge>
                  </Td>
                  <Td className="text-right">
                    {c.has_incident && <Badge tone="danger">Incident</Badge>}
                  </Td>
                </tr>
              );
            })}
          </Table>
        </ScrollX>
      )}
    </section>
  );
}
