// Delete one process definition version, with its history (#2875).
//
// Matches Camunda Operate's "Delete process definition": one version at a time,
// disabled while the version has running (active or suspended) instances,
// confirmed in a dialog that names the process and version and requires an
// explicit tick, and always sent with `deleteHistory: true`.
//
// The running count is read from the instance search (`listInstances`), never
// re-derived here; the server stays the authority and still answers 409 when an
// instance started after the count was read. That rejection, and any 401/403,
// is shown in the dialog. The action is never hidden on guessed permissions.
//
// The pure pieces (`deleteActionState`, `DeleteDefinitionDialogView`,
// `runDefinitionDeletion`) take plain inputs so they are unit-tested without a
// DOM or a data source.
import {
  createContext,
  useCallback,
  useContext,
  useMemo,
  useEffect,
  useRef,
  useState,
  type ReactNode,
} from "react";
import {
  useQuery,
  useQueryClient,
  type QueryClient,
} from "@tanstack/react-query";
import { invalidateAfterChange } from "./dataSource";
import type { ProcessDefinitionVersion } from "./gen";
import {
  useExplorerData,
  type DefinitionDeletionResult,
  type ExplorerDataSource,
} from "./dataSource.tsx";
import {
  ANCESTOR_CHAIN_QUERY_KEY,
  INSTANCE_QUERY_KEY,
  INSTANCES_QUERY_KEY,
  PROCESS_XML_QUERY_KEY,
  PROCESSES_QUERY_KEY,
  SELECTED_VERSION_QUERY_KEY,
  TRACE_QUERY_KEY,
  VERSIONS_QUERY_KEY,
} from "./queryKeys.ts";
import { Button, Modal } from "./ui";
import { DEFINITIONS_PAGE_SIZE, findVersion } from "./DefinitionFilters.tsx";

/** Query-key prefix of the running-instance count of one version. */
export const RUNNING_COUNT_QUERY_KEY = "definition-running-count";

/** The tooltip of the disabled action (Operate's wording). */
export const RUNNING_INSTANCES_REASON =
  "Only process definitions without running instances can be deleted.";

/** Whether the delete action is enabled, and why not. */
export function deleteActionState(running: number | undefined): {
  disabled: boolean;
  reason?: string;
} {
  if (running === undefined) {
    return { disabled: true, reason: "Checking for running instances…" };
  }
  if (running > 0) return { disabled: true, reason: RUNNING_INSTANCES_REASON };
  return { disabled: false };
}

/** Running (active + suspended) instances of one definition version, read
 *  from the instance search. */
export async function countRunningInstances(
  source: Pick<ExplorerDataSource, "listInstances">,
  processDefinitionKey: string,
): Promise<number> {
  const [active, suspended] = await Promise.all(
    (["Active", "Suspended"] as const).map((state) =>
      source.listInstances({
        processDefinitionKey,
        state,
        page: 0,
        pageSize: 1,
      }),
    ),
  );
  return active.total + suspended.total;
}

/** The error text to show for a failed deletion (a 409, 401/403, …). */
export function deletionErrorMessage(e: unknown): string {
  if (e instanceof Error && e.message.trim()) return e.message;
  if (typeof e === "string" && e.trim()) return e;
  if (e && typeof e === "object") {
    const o = e as Record<string, unknown>;
    for (const k of ["detail", "message", "title"]) {
      if (typeof o[k] === "string" && (o[k] as string).trim()) {
        return o[k] as string;
      }
    }
  }
  return "The process definition could not be deleted.";
}

export type DeletionOutcome =
  { ok: true; result: DefinitionDeletionResult } | { ok: false; error: string };

/**
 * Delete one version through the data source, then refresh the lists. A
 * rejection (409 when an instance started meanwhile, 401/403, …) is returned
 * as an error message, never swallowed, and does not refresh.
 *
 * History is deleted asynchronously by a batch operation, so a refresh right
 * after `deleteVersion` can refetch data the batch has not removed yet. With
 * `awaitBatch`, a started batch is awaited in the background and `refresh`
 * runs again when it completes (or fails: the state changed either way).
 */
export async function runDefinitionDeletion(
  deleteVersion: (key: string) => Promise<DefinitionDeletionResult>,
  processDefinitionKey: string,
  refresh: () => void | Promise<void>,
  awaitBatch?: (batchOperationKey: string) => Promise<unknown>,
): Promise<DeletionOutcome> {
  let result: DefinitionDeletionResult;
  try {
    result = await deleteVersion(processDefinitionKey);
  } catch (e) {
    return { ok: false, error: deletionErrorMessage(e) };
  }
  await refresh();
  const batchKey = result.batchOperationKey;
  if (batchKey && awaitBatch) {
    void Promise.resolve()
      .then(() => awaitBatch(batchKey))
      .catch(() => undefined)
      .then(() => refresh())
      .catch(() => undefined);
  }
  return { ok: true, result };
}

/** Message shown when the version the dialog was opened for no longer exists. */
export const TARGET_GONE_MESSAGE =
  "This version no longer exists: it was deleted meanwhile. Nothing was deleted.";

/** Message shown when the version number now resolves to another definition. */
export function targetRedeployedMessage(version: number): string {
  return `Version ${version} changed since this dialog opened (it was redeployed). Nothing was deleted; close the dialog and reopen it for the current version.`;
}

export type TargetResolution =
  { ok: true; processDefinitionKey: string } | { ok: false; error: string };

/**
 * Re-resolve a deletion target right before deleting (nano-bpm#2897). The
 * dialog captured the version when it opened; a redeploy or another client's
 * deletion can change what that version number names meanwhile. The delete is
 * keyed on the definition key, and only sent when the version number still
 * resolves to that same key: a missing version or a different key is refused,
 * never guessed.
 */
export async function resolveDeletionTarget(
  listVersions: NonNullable<ExplorerDataSource["definitions"]>["listVersions"],
  target: Pick<DeletionTarget, "processDefinitionId" | "version">,
): Promise<TargetResolution> {
  let current: ProcessDefinitionVersion | null;
  try {
    current = await findVersion(
      (page) =>
        listVersions({
          processDefinitionId: target.processDefinitionId,
          page,
          pageSize: DEFINITIONS_PAGE_SIZE,
        }),
      target.version.version,
    );
  } catch (e) {
    return { ok: false, error: deletionErrorMessage(e) };
  }
  if (current === null) return { ok: false, error: TARGET_GONE_MESSAGE };
  if (current.key !== target.version.key) {
    return {
      ok: false,
      error: targetRedeployedMessage(target.version.version),
    };
  }
  return { ok: true, processDefinitionKey: current.key };
}

/** The dialog's dismiss handler: a no-op while the deletion is pending. */
export function dismissHandler(
  pending: boolean,
  onClose: () => void,
): () => void {
  return () => {
    if (!pending) onClose();
  };
}

/** Props of the pure confirmation dialog. */
export interface DeleteDefinitionDialogViewProps {
  processName: string;
  version: number;
  confirmed: boolean;
  pending: boolean;
  error?: string;
  /** Set once the deletion was accepted. */
  result?: DefinitionDeletionResult;
  /** Link to a batch operation, when the host has a batch view. */
  batchOperationHref?: (batchOperationKey: string) => string | undefined;
  onConfirmedChange: (confirmed: boolean) => void;
  onDelete: () => void;
  onClose: () => void;
}

/** The confirmation dialog (and, after the call, its progress / result). */
export function DeleteDefinitionDialogView(
  props: DeleteDefinitionDialogViewProps,
) {
  const title = "Delete process definition";
  // While the request is in flight the dialog cannot be dismissed: closing it
  // would drop the outcome (a later rejection unseen, a success skipping the
  // filter cleanup).
  const onClose = dismissHandler(props.pending, props.onClose);
  if (props.result) {
    const key = props.result.batchOperationKey;
    const href = key ? props.batchOperationHref?.(key) : undefined;
    return (
      <Modal title={title} onClose={onClose}>
        <div role="status" className="space-y-2 text-sm text-fg">
          <p>
            Deleting “{props.processName}” version {props.version}. Its finished
            instances are being deleted in the background.
          </p>
          {key && (
            <p className="text-xs text-fg-muted">
              Batch operation{" "}
              {href ? (
                <a className="font-mono text-accent underline" href={href}>
                  {key}
                </a>
              ) : (
                <span className="font-mono">{key}</span>
              )}{" "}
              is in progress.
            </p>
          )}
        </div>
        <div className="mt-4 flex justify-end">
          <Button size="sm" onClick={props.onClose}>
            Close
          </Button>
        </div>
      </Modal>
    );
  }
  return (
    <Modal title={title} onClose={onClose}>
      <div className="space-y-3 text-sm text-fg">
        <p>
          You are about to delete the process definition “{props.processName}”
          version {props.version}.
        </p>
        <p className="text-danger">
          The definition and all its finished instances will be permanently
          deleted. This cannot be undone.
        </p>
        <label className="flex items-center gap-2 text-xs">
          <input
            type="checkbox"
            aria-label="Confirm deletion"
            checked={props.confirmed}
            disabled={props.pending}
            onChange={(e) => props.onConfirmedChange(e.target.checked)}
          />
          Yes, I confirm I want to delete this process definition and all its
          finished instances.
        </label>
        {props.error && (
          <p role="alert" className="text-xs text-danger">
            {props.error}
          </p>
        )}
      </div>
      <div className="mt-4 flex justify-end gap-2">
        <Button
          size="sm"
          variant="ghost"
          disabled={props.pending}
          onClick={onClose}
        >
          Cancel
        </Button>
        <Button
          size="sm"
          variant="danger"
          disabled={!props.confirmed || props.pending}
          onClick={props.onDelete}
        >
          {props.pending ? "Deleting…" : "Delete"}
        </Button>
      </div>
    </Modal>
  );
}

/** Query-key prefixes the Explorer's live feed invalidates on every
 *  read-model change. Excludes `SELECTED_VERSION_QUERY_KEY` (see its doc). */
export const LIVE_REFRESH_KEYS = [
  INSTANCES_QUERY_KEY,
  PROCESSES_QUERY_KEY,
  VERSIONS_QUERY_KEY,
  RUNNING_COUNT_QUERY_KEY,
] as const;

/** Query-key prefixes refreshed after a deletion: the live keys, the
 *  resolved selected-version identity, and everything cached per definition or
 *  per instance (nano-bpm#2897). The deletion refreshes these itself rather than
 *  relying on the live feed: a source without `subscribe` would otherwise keep
 *  showing deleted instances' details, and the definition XML (cached forever)
 *  would be served stale to a redeploy. */
export const DELETION_REFRESH_KEYS = [
  ...LIVE_REFRESH_KEYS,
  SELECTED_VERSION_QUERY_KEY,
  INSTANCE_QUERY_KEY,
  TRACE_QUERY_KEY,
  ANCESTOR_CHAIN_QUERY_KEY,
  PROCESS_XML_QUERY_KEY,
] as const;

/** Invalidate every query a deletion can make stale (`DELETION_REFRESH_KEYS`).
 *  A query whose fetch is in flight is refetched after it settles, never
 *  reused: that fetch may have read the server before the deletion. */
export async function refreshAfterDeletion(
  queryClient: QueryClient,
): Promise<void> {
  await invalidateAfterChange(queryClient, DELETION_REFRESH_KEYS);
}

/** The version a delete dialog is open for, captured when it opened, so the
 *  dialog survives the version leaving the (refreshed) version list. */
export interface DeletionTarget {
  processName: string;
  /** The BPMN process id, used to re-resolve the version before deleting. */
  processDefinitionId: string;
  version: ProcessDefinitionVersion;
  /** Whether this was the process's only version when the dialog opened. */
  isLastVersion: boolean;
}

/**
 * The "Delete process definition" button for one version: disabled, with
 * Operate's tooltip, while the version has running instances. Renders nothing
 * when the source cannot delete definitions.
 */
export function DeleteDefinitionButton({
  processName,
  version,
  onOpen,
}: {
  processName: string;
  version: ProcessDefinitionVersion;
  onOpen: () => void;
}) {
  const source = useExplorerData();
  const canDelete = source.definitions?.deleteVersion != null;
  const running = useQuery({
    queryKey: [RUNNING_COUNT_QUERY_KEY, version.key],
    queryFn: () => countRunningInstances(source, version.key),
    enabled: canDelete,
  });
  if (!canDelete) return null;
  const state = running.error
    ? { disabled: true, reason: deletionErrorMessage(running.error) }
    : deleteActionState(running.data);
  return (
    <span title={state.reason}>
      <Button
        size="sm"
        variant="danger"
        disabled={state.disabled}
        aria-label={`Delete process definition ${processName} version ${version.version}`}
        onClick={onOpen}
      >
        Delete process definition
      </Button>
    </span>
  );
}

/**
 * The confirmation dialog over the data source: sends the deletion, shows a
 * rejection, then the in-progress result, and refreshes the lists. `onClose`
 * gets `true` when the version was deleted.
 */
export function DeleteDefinitionDialog({
  target,
  onClose,
}: {
  target: DeletionTarget;
  onClose: (deleted: boolean) => void;
}) {
  const source = useExplorerData();
  const deleteVersion = source.definitions?.deleteVersion;
  const queryClient = useQueryClient();
  const [confirmed, setConfirmed] = useState(false);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string>();
  const [result, setResult] = useState<DefinitionDeletionResult>();
  if (!deleteVersion) return null;
  const listVersions = source.definitions?.listVersions;
  const submit = async () => {
    setPending(true);
    setError(undefined);
    const resolved = listVersions
      ? await resolveDeletionTarget(
          listVersions.bind(source.definitions),
          target,
        )
      : ({ ok: false, error: TARGET_GONE_MESSAGE } as const);
    if (!resolved.ok) {
      // The cached target is stale: drop the cached version lists and the
      // resolved selection, so a reopened dialog targets the current version.
      await invalidateAfterChange(queryClient, [
        VERSIONS_QUERY_KEY,
        SELECTED_VERSION_QUERY_KEY,
        RUNNING_COUNT_QUERY_KEY,
      ]);
      setPending(false);
      setError(resolved.error);
      return;
    }
    const outcome = await runDefinitionDeletion(
      deleteVersion,
      resolved.processDefinitionKey,
      () => refreshAfterDeletion(queryClient),
      source.definitions?.awaitBatchOperation?.bind(source.definitions),
    );
    setPending(false);
    if (outcome.ok) setResult(outcome.result);
    else setError(outcome.error);
  };
  return (
    <DeleteDefinitionDialogView
      processName={target.processName}
      version={target.version.version}
      confirmed={confirmed}
      pending={pending}
      error={error}
      result={result}
      batchOperationHref={source.definitions?.batchOperationHref}
      onConfirmedChange={setConfirmed}
      onDelete={() => void submit()}
      onClose={() => onClose(result != null)}
    />
  );
}

/** Opens the delete dialog for a target; `onDeleted` runs once it was
 *  deleted and the dialog closed. */
export type OpenDeletion = (
  target: DeletionTarget,
  onDeleted: (target: DeletionTarget) => void,
) => void;

const DeletionHostContext = createContext<OpenDeletion | null>(null);

/** The nearest `DefinitionDeletionHost`'s opener, or `null` outside one. */
export function useDeletionHost(): OpenDeletion | null {
  return useContext(DeletionHostContext);
}

/**
 * Owns the open delete dialog for the controls below it (nano-bpm#2897). Put it
 * above controls that can unmount while a deletion is in flight (the Explorer
 * renders its filter controls once per breakpoint): the dialog and its pending
 * request, rejection or result then outlive the control that opened it.
 */
export function DefinitionDeletionHost({ children }: { children: ReactNode }) {
  const [open, setOpen] = useState<{
    target: DeletionTarget;
    onDeleted: (target: DeletionTarget) => void;
  }>();
  const openDeletion = useCallback<OpenDeletion>(
    (target, onDeleted) => setOpen({ target, onDeleted }),
    [],
  );
  const value = useMemo(() => openDeletion, [openDeletion]);
  // After a successful delete the opener (the delete button) is gone with the
  // deleted version, and the controls that opened the dialog may have been
  // replaced across a breakpoint switch, so the host (which outlives both)
  // moves focus to whichever selector is mounted now (nano-bpm#2897).
  const box = useRef<HTMLDivElement>(null);
  const [focusAfterDelete, setFocusAfterDelete] = useState(0);
  useEffect(() => {
    if (focusAfterDelete === 0) return;
    focusAfterDeletion(box.current);
  }, [focusAfterDelete]);
  return (
    <DeletionHostContext.Provider value={value}>
      {open && (
        <DeleteDefinitionDialog
          target={open.target}
          onClose={(deleted) => {
            setOpen(undefined);
            if (deleted) {
              open.onDeleted(open.target);
              setFocusAfterDelete((n) => n + 1);
            }
          }}
        />
      )}
      <div ref={box} className="contents">
        {children}
      </div>
    </DeletionHostContext.Provider>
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
