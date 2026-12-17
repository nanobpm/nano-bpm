// Process definitions in the Explorer (#2874): the paged processes list, and
// the process / version selectors that filter the instance list.
//
// Both read through the data source's optional `definitions` capability and
// page server-side: the Explorer never fetches every definition. The pure
// presentational pieces (`ProcessFilterFields`, `ProcessDefinitionsTable`) take
// plain props so they can be rendered in unit tests without a data source.
import { useEffect, useRef, useState, type ReactNode } from "react";
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import type { ProcessDefinitionGroup, ProcessDefinitionVersion } from "./gen";
import { useExplorerData } from "./dataSource.tsx";
import type { ExplorerFilters, FilterChange } from "./explorerFilters";
import { Button, inputClass } from "./ui";

/** Page size of the processes list and of the selectors' option lists. */
export const DEFINITIONS_PAGE_SIZE = 50;
import {
  PROCESSES_QUERY_KEY,
  SELECTED_VERSION_QUERY_KEY,
  VERSIONS_QUERY_KEY,
} from "./queryKeys.ts";
import {
  DefinitionDeletionHost,
  DeleteDefinitionButton,
  useDeletionHost,
} from "./DeleteDefinition.tsx";

export { PROCESSES_QUERY_KEY, SELECTED_VERSION_QUERY_KEY, VERSIONS_QUERY_KEY };

// `min-w-0 max-w-full truncate` (#2908): a closed select is otherwise as wide
// as its longest option and overflows a narrow column. The full label is
// exposed as a `title` tooltip instead.
const selectClass =
  "min-w-0 max-w-full truncate rounded-md border border-edge bg-panel px-2 py-1 text-xs text-fg outline-none focus:border-accent";

/** Page-number pager shared by the processes list and the version selector. */
function MiniPager({
  page,
  total,
  pageSize,
  onPage,
  label,
}: {
  page: number;
  total: number;
  pageSize: number;
  onPage: (page: number) => void;
  label: string;
}) {
  const pageCount = Math.max(1, Math.ceil(total / pageSize));
  if (pageCount <= 1) return null;
  return (
    <span className="inline-flex items-center gap-1" aria-label={label}>
      <Button
        size="sm"
        variant="ghost"
        aria-label={`${label}: previous page`}
        disabled={page === 0}
        onClick={() => onPage(Math.max(0, page - 1))}
      >
        ‹
      </Button>
      <span className="text-xs text-fg-faint">
        {page + 1}/{pageCount}
      </span>
      <Button
        size="sm"
        variant="ghost"
        aria-label={`${label}: next page`}
        disabled={page >= pageCount - 1}
        onClick={() => onPage(Math.min(pageCount - 1, page + 1))}
      >
        ›
      </Button>
    </span>
  );
}

/** Props of the pure process / version selector fields. */
export interface ProcessFilterFieldsProps {
  filters: ExplorerFilters;
  /** The page of processes matching `processSearch`. */
  processes: ProcessDefinitionGroup[];
  processTotal: number;
  processPage: number;
  onProcessPage: (page: number) => void;
  processSearch: string;
  onProcessSearch: (search: string) => void;
  /** The page of versions of the selected process (empty when none). */
  versions: ProcessDefinitionVersion[];
  versionTotal: number;
  versionPage: number;
  onVersionPage: (page: number) => void;
  onChange: (change: FilterChange) => void;
  /**
   * The delete action for the selected version (#2875), rendered beside the
   * version selector. `ProcessFilterControls` supplies it when the source can
   * delete definitions.
   */
  versionAction?: ReactNode;
  /** Load errors of the process / version queries, shown beside the controls. */
  processError?: unknown;
  versionError?: unknown;
}

/** A page number remembered for one selected process. */
export interface ScopedPage {
  processDefinitionId: string | undefined;
  page: number;
}

/**
 * The version page to show for `selectedId`: the remembered page only when it
 * belongs to that process, else 0 — so a process change from ANY source (this
 * selector, URL navigation, the processes list) never carries a stale page.
 */
export function versionPageFor(
  paging: ScopedPage,
  selectedId: string | undefined,
): number {
  return paging.processDefinitionId === selectedId ? paging.page : 0;
}

/**
 * The process selector (searchable, paged) and the version selector ("All
 * versions" by default, paged). Selecting a process clears the version.
 */
export function ProcessFilterFields(props: ProcessFilterFieldsProps) {
  const { filters, onChange } = props;
  const selectedId = filters.processDefinitionId;
  // A deep-linked process may be outside the current page or search: always
  // keep it selectable so the select shows what the list is filtered to.
  const processOptions = props.processes.map((p) => p.processDefinitionId);
  if (selectedId !== undefined && !processOptions.includes(selectedId)) {
    processOptions.unshift(selectedId);
  }
  const names = new Map(
    props.processes.map((p) => [p.processDefinitionId, p.name]),
  );
  const processLabel = (id: string) => {
    const name = names.get(id);
    return name && name !== id ? `${name} (${id})` : id;
  };
  const versionLabel = (v: number) => `Version ${v}`;
  const versionOptions = props.versions.map((v) => v.version);
  const selectedVersion = filters.processDefinitionVersion;
  if (
    selectedVersion !== undefined &&
    !versionOptions.includes(selectedVersion)
  ) {
    versionOptions.unshift(selectedVersion);
  }
  return (
    <div
      role="group"
      aria-label="Filter by process"
      className="flex min-w-0 max-w-full flex-wrap items-center gap-2"
    >
      <input
        type="search"
        aria-label="Search processes"
        placeholder="Search processes…"
        value={props.processSearch}
        onChange={(e) => props.onProcessSearch(e.target.value)}
        className={`${inputClass} w-36 px-2 py-1 text-xs`}
      />
      <select
        aria-label="Process"
        className={selectClass}
        title={
          selectedId === undefined ? "All processes" : processLabel(selectedId)
        }
        value={selectedId ?? ""}
        onChange={(e) =>
          onChange({
            kind: "process",
            processDefinitionId: e.target.value || undefined,
          })
        }
      >
        <option value="">All processes</option>
        {processOptions.map((id) => (
          <option key={id} value={id}>
            {processLabel(id)}
          </option>
        ))}
      </select>
      <MiniPager
        label="Processes"
        page={props.processPage}
        total={props.processTotal}
        pageSize={DEFINITIONS_PAGE_SIZE}
        onPage={props.onProcessPage}
      />
      {selectedId !== undefined && (
        <>
          <select
            aria-label="Version"
            className={selectClass}
            title={
              selectedVersion === undefined
                ? "All versions"
                : versionLabel(selectedVersion)
            }
            value={selectedVersion === undefined ? "" : String(selectedVersion)}
            onChange={(e) =>
              onChange({
                kind: "version",
                version: e.target.value ? Number(e.target.value) : undefined,
              })
            }
          >
            <option value="">All versions</option>
            {versionOptions.map((v) => (
              <option key={v} value={String(v)}>
                {versionLabel(v)}
              </option>
            ))}
          </select>
          <MiniPager
            label="Versions"
            page={props.versionPage}
            total={props.versionTotal}
            pageSize={DEFINITIONS_PAGE_SIZE}
            onPage={props.onVersionPage}
          />
          {props.versionAction}
        </>
      )}
      {props.processError != null && (
        <span role="alert" className="text-xs text-danger">
          Failed to load processes: {String(props.processError)}
        </span>
      )}
      {selectedId !== undefined && props.versionError != null && (
        <span role="alert" className="text-xs text-danger">
          Failed to load versions: {String(props.versionError)}
        </span>
      )}
    </div>
  );
}

/** Find one version of a process by walking its (newest-first) version pages.
 * Stops at the first match, at a page whose oldest version is already older
 * than `version`, or at the last page; resolves `null` when absent. */
export async function findVersion(
  listPage: (page: number) => Promise<{
    items: ProcessDefinitionVersion[];
    total: number;
    pageSize?: number;
  }>,
  version: number,
): Promise<ProcessDefinitionVersion | null> {
  for (let page = 0; ; page++) {
    const { items, total } = await listPage(page);
    const hit = items.find((v) => v.version === version);
    if (hit) return hit;
    const oldest = items[items.length - 1];
    if (
      items.length === 0 ||
      (oldest !== undefined && oldest.version < version) ||
      (page + 1) * DEFINITIONS_PAGE_SIZE >= total
    ) {
      return null;
    }
  }
}

/**
 * The process / version selectors over the data source. Renders nothing when
 * the source has no `definitions` capability.
 */
export function ProcessFilterControls(props: {
  filters: ExplorerFilters;
  onChange: (change: FilterChange) => void;
}) {
  // The delete dialog lives in the nearest `DefinitionDeletionHost`, so it
  // outlives these controls (nano-bpm#2897); standalone, they bring their own.
  const host = useDeletionHost();
  const controls = <ProcessFilterControlsBody {...props} />;
  return host ? (
    controls
  ) : (
    <DefinitionDeletionHost>{controls}</DefinitionDeletionHost>
  );
}

function ProcessFilterControlsBody({
  filters,
  onChange,
}: {
  filters: ExplorerFilters;
  onChange: (change: FilterChange) => void;
}) {
  const openDeletion = useDeletionHost();
  // After a successful delete the opener (the delete button) is gone with the
  // deleted version, so focus moves to the selector that now shows the
  // cleared selection (nano-bpm#2897).
  const box = useRef<HTMLSpanElement>(null);
  const [focusAfterDelete, setFocusAfterDelete] = useState(0);
  useEffect(() => {
    if (focusAfterDelete === 0) return;
    focusAfterDeletion(box.current);
  }, [focusAfterDelete]);
  const definitions = useExplorerData().definitions;
  const [processSearch, setProcessSearch] = useState("");
  const [processPage, setProcessPage] = useState(0);
  const selectedId = filters.processDefinitionId;
  const [versionPaging, setVersionPaging] = useState<ScopedPage>({
    processDefinitionId: selectedId,
    page: 0,
  });
  const versionPage = versionPageFor(versionPaging, selectedId);
  const processes = useQuery({
    queryKey: [PROCESSES_QUERY_KEY, processPage, processSearch],
    queryFn: () =>
      definitions!.listProcesses({
        page: processPage,
        pageSize: DEFINITIONS_PAGE_SIZE,
        ...(processSearch.trim() ? { search: processSearch.trim() } : {}),
      }),
    enabled: definitions != null,
    placeholderData: keepPreviousData,
  });
  const versions = useQuery({
    queryKey: [VERSIONS_QUERY_KEY, selectedId, versionPage],
    queryFn: () =>
      definitions!.listVersions({
        processDefinitionId: selectedId!,
        page: versionPage,
        pageSize: DEFINITIONS_PAGE_SIZE,
      }),
    enabled: definitions != null && selectedId !== undefined,
    // Keep the previous page only while paging the SAME process: placeholder
    // versions from another process would let the user pick a nonexistent
    // process/version combination.
    placeholderData: (prev, prevQuery) =>
      prevQuery?.queryKey[1] === selectedId ? prev : undefined,
  });
  const selectedNumber = filters.processDefinitionVersion;
  const inLoadedPage =
    selectedNumber === undefined
      ? undefined
      : versions.data?.items.find((v) => v.version === selectedNumber);
  // The delete action needs the selected version's key. A deep link can
  // select a version outside the loaded options page, so resolve it on its
  // own rather than only from the page the selector shows. Its own key, kept
  // out of live invalidation, so instance churn never refetches it. A version
  // added or deleted by another client changes the live-refreshed total,
  // which is part of the key, so the selection re-resolves (and drops a
  // deleted one). Entries are never treated as fresh (staleTime 0): a key
  // revisited after the total returns to an earlier value (100 -> 101 -> 100)
  // or an entry reused after the controls remount (e.g. crossing the mobile
  // breakpoint) is revalidated rather than resurrecting a deleted version.
  const versionTotal = versions.data?.total;
  const resolvedSelected = useQuery({
    queryKey: [
      SELECTED_VERSION_QUERY_KEY,
      selectedId,
      selectedNumber,
      versionTotal,
    ],
    staleTime: 0,
    refetchOnMount: "always",
    refetchOnWindowFocus: false,
    queryFn: () =>
      findVersion(
        (page) =>
          definitions!.listVersions({
            processDefinitionId: selectedId!,
            page,
            pageSize: DEFINITIONS_PAGE_SIZE,
          }),
        selectedNumber!,
      ),
    // Only the delete action consumes the result: a read-only source must
    // not walk every version page for nothing.
    enabled:
      definitions?.deleteVersion != null &&
      selectedId !== undefined &&
      selectedNumber !== undefined &&
      versions.data !== undefined &&
      inLoadedPage === undefined,
  });
  if (!definitions) return null;
  const selectedVersion =
    selectedNumber === undefined
      ? undefined
      : (inLoadedPage ??
        (resolvedSelected.data?.version === selectedNumber
          ? resolvedSelected.data
          : undefined));
  const processName =
    processes.data?.items.find((p) => p.processDefinitionId === selectedId)
      ?.name ||
    selectedVersion?.name ||
    selectedId;
  const versionAction =
    definitions.deleteVersion && selectedVersion && selectedId ? (
      <DeleteDefinitionButton
        key={selectedVersion.key}
        processName={processName ?? selectedId}
        version={selectedVersion}
        onOpen={() =>
          openDeletion?.(
            {
              processName: processName ?? selectedId,
              processDefinitionId: selectedId,
              version: selectedVersion,
              isLastVersion: (versions.data?.total ?? 0) <= 1,
            },
            (deleted) => {
              // The lists shrink: a page that held only the deleted row would
              // be empty with no pager left to leave it, so restart both at
              // page 0. (A no-op when these controls unmounted meanwhile;
              // remounted ones start at page 0.)
              setProcessPage(0);
              setVersionPaging({ processDefinitionId: selectedId, page: 0 });
              // The deleted version leaves the selector; when it was the last
              // version, the process is gone too.
              onChange(
                deleted.isLastVersion
                  ? { kind: "process", processDefinitionId: undefined }
                  : { kind: "version", version: undefined },
              );
              setFocusAfterDelete((n) => n + 1);
            },
          )
        }
      />
    ) : undefined;
  return (
    <span ref={box} className="contents">
      <ProcessFilterFields
        versionAction={versionAction}
        filters={filters}
        processes={processes.data?.items ?? []}
        processTotal={processes.data?.total ?? 0}
        processPage={processPage}
        onProcessPage={setProcessPage}
        processSearch={processSearch}
        onProcessSearch={(s) => {
          setProcessSearch(s);
          setProcessPage(0);
        }}
        versions={selectedId === undefined ? [] : (versions.data?.items ?? [])}
        versionTotal={versions.data?.total ?? 0}
        versionPage={versionPage}
        onVersionPage={(page) =>
          setVersionPaging({ processDefinitionId: selectedId, page })
        }
        processError={processes.error ?? undefined}
        versionError={
          versions.error ??
          (inLoadedPage === undefined ? resolvedSelected.error : null) ??
          undefined
        }
        onChange={onChange}
      />
    </span>
  );
}

/** Where keyboard focus goes after a successful delete: the version selector
 *  (now "All versions"), or the process selector when the deleted version was
 *  the process's last and the version selector left with it. */
export function focusAfterDeletion(container: Element | null): void {
  const target =
    container?.querySelector<HTMLElement>('select[aria-label="Version"]') ??
    container?.querySelector<HTMLElement>('select[aria-label="Process"]');
  target?.focus();
}

/** The pure processes table: one row per BPMN process id. */
export function ProcessDefinitionsTable({
  items,
  onSelect,
}: {
  items: ProcessDefinitionGroup[];
  onSelect: (processDefinitionId: string) => void;
}) {
  return (
    <ul>
      {items.map((p) => (
        <li key={p.processDefinitionId}>
          <button
            type="button"
            onClick={() => onSelect(p.processDefinitionId)}
            title={`Show the instances of ${p.processDefinitionId}`}
            className="flex w-full items-center justify-between gap-3 border-b border-edge px-5 py-3 text-left hover:bg-hover"
          >
            <span className="min-w-0">
              <span className="block truncate text-sm font-medium text-fg">
                {p.name || p.processDefinitionId}
              </span>
              <span className="block truncate font-mono text-xs text-fg-faint">
                {p.processDefinitionId}
              </span>
            </span>
            <span className="shrink-0 text-right text-xs text-fg-muted">
              <span className="block">Version {p.latestVersion}</span>
              <span className="block text-fg-faint">
                {p.versionCount} version{p.versionCount === 1 ? "" : "s"}
              </span>
            </span>
          </button>
        </li>
      ))}
    </ul>
  );
}

/**
 * The paged, searchable processes list. Selecting a process calls `onSelect`
 * (the Explorer opens the instance list filtered to it).
 */
export function ProcessDefinitionsList({
  onSelect,
}: {
  onSelect: (processDefinitionId: string) => void;
}) {
  const definitions = useExplorerData().definitions;
  const [search, setSearch] = useState("");
  const [page, setPage] = useState(0);
  const { data, isLoading, error } = useQuery({
    queryKey: [PROCESSES_QUERY_KEY, page, search],
    queryFn: () =>
      definitions!.listProcesses({
        page,
        pageSize: DEFINITIONS_PAGE_SIZE,
        ...(search.trim() ? { search: search.trim() } : {}),
      }),
    enabled: definitions != null,
    placeholderData: keepPreviousData,
  });
  if (!definitions) {
    return (
      <p className="p-5 text-danger">
        This engine connection cannot list process definitions.
      </p>
    );
  }
  const total = data?.total ?? 0;
  const pageCount = Math.max(1, Math.ceil(total / DEFINITIONS_PAGE_SIZE));
  return (
    <div className="flex min-h-0 flex-1 flex-col">
      <div className="border-b border-edge px-5 py-3">
        <input
          type="search"
          aria-label="Filter processes by id or name"
          placeholder="Filter by id or name…"
          value={search}
          onChange={(e) => {
            setSearch(e.target.value);
            setPage(0);
          }}
          className={`${inputClass} w-full px-2 py-1 text-xs`}
        />
        <p className="mt-1 text-xs text-fg-faint">
          {data ? `${total} process${total === 1 ? "" : "es"}` : " "}
        </p>
      </div>
      <div className="min-h-0 flex-1 overflow-auto">
        {isLoading && <p className="p-5 text-fg-muted">Loading…</p>}
        {error && (
          <p className="p-5 text-danger">Failed to load: {String(error)}</p>
        )}
        {data && data.items.length === 0 && (
          <p className="p-5 text-fg-faint">
            {search.trim()
              ? "No processes match the filter."
              : "No processes deployed yet."}
          </p>
        )}
        {data && (
          <ProcessDefinitionsTable items={data.items} onSelect={onSelect} />
        )}
      </div>
      {pageCount > 1 && (
        <footer className="flex shrink-0 items-center justify-between border-t border-edge px-5 py-3 text-xs">
          <Button
            size="sm"
            onClick={() => setPage((p) => Math.max(0, p - 1))}
            disabled={page === 0}
          >
            ← Prev
          </Button>
          <span className="text-fg-faint">
            Page {page + 1} of {pageCount}
          </span>
          <Button
            size="sm"
            onClick={() => setPage((p) => Math.min(pageCount - 1, p + 1))}
            disabled={page >= pageCount - 1}
          >
            Next →
          </Button>
        </footer>
      )}
    </div>
  );
}
