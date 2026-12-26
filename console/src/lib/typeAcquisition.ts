// Lazy loader for Automatic Type Acquisition (ATA) in the code editor.
// Kept framework-free and dependency-injected so its failure path is testable:
// a failed lazy import must be logged and surfaced as a status, never swallowed.

export type AtaRun = (code: string) => void;
export type AtaStatus = "idle" | "loading" | "ready" | "unavailable";

let status: AtaStatus = "idle";
const listeners = new Set<() => void>();

function setStatus(next: AtaStatus): void {
  if (status === next) return;
  status = next;
  for (const l of listeners) l();
}

export function getAtaStatus(): AtaStatus {
  return status;
}

export function subscribeAtaStatus(listener: () => void): () => void {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

/** Run `load`, mapping a failure to `null` + a logged error + the
 * `unavailable` status (so the editor can show a hint). */
export async function loadAta(
  load: () => Promise<AtaRun>,
  log: (msg: string, err: unknown) => void = (m, e) => console.error(m, e),
): Promise<AtaRun | null> {
  setStatus("loading");
  try {
    const run = await load();
    setStatus("ready");
    return run;
  } catch (err) {
    log("[CodeEditor] type acquisition unavailable: failed to load", err);
    setStatus("unavailable");
    return null;
  }
}

/** Test-only: reset module state. */
export function resetAtaStatusForTests(): void {
  status = "idle";
  listeners.clear();
}
