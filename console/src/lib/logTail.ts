/// A resilient SSE log tail shared by every console log viewer (worker logs,
/// project run/compile logs). The server bounds log-tail streams (a per-node
/// connection cap answered with 503, and a forced reconnect after the stream's
/// lifetime), so two client obligations follow, and both live here so no
/// consumer can forget them:
///
/// - **Replay is not append.** Each (re)connect replays the retained history
///   before going live, so `onReset` fires on every `open` and the consumer must
///   clear its buffer there; otherwise a reconnect duplicates retained output.
/// - **A rejected/closed source is retried.** A native `EventSource` gives up for
///   good after a non-200 response (e.g. the 503 at the cap) — it only
///   auto-reconnects after a dropped 200 stream. When the source ends up
///   `CLOSED`, it is recreated with capped exponential backoff until `close()`.

export interface LogTailHandlers<T> {
  onLine: (line: T) => void;
  /** Fires on every (re)connect, before the replayed history arrives. */
  onReset?: () => void;
  /** Fires on every (re)connect, after `onReset`. */
  onOpen?: () => void;
}

export interface LogTail {
  close(): void;
}

/** Minimal `EventSource` surface, injectable for tests. */
export interface LogTailSource {
  readonly readyState: number;
  addEventListener(type: string, listener: (ev: Event) => void): void;
  close(): void;
}

export interface LogTailOptions {
  createSource?: (url: string) => LogTailSource;
  setTimer?: (fn: () => void, ms: number) => unknown;
  clearTimer?: (handle: unknown) => void;
  initialBackoffMs?: number;
  maxBackoffMs?: number;
}

const CLOSED = 2;

export function openLogTail<T>(
  url: string,
  handlers: LogTailHandlers<T>,
  options: LogTailOptions = {},
): LogTail {
  const createSource =
    options.createSource ?? ((u: string) => new EventSource(u));
  const setTimer =
    options.setTimer ?? ((fn: () => void, ms: number) => setTimeout(fn, ms));
  const clearTimer =
    options.clearTimer ??
    ((h: unknown) => clearTimeout(h as ReturnType<typeof setTimeout>));
  const initial = options.initialBackoffMs ?? 1000;
  const max = options.maxBackoffMs ?? 30000;

  let backoff = initial;
  let closed = false;
  let timer: unknown = undefined;
  let source: LogTailSource | undefined;

  const connect = () => {
    timer = undefined;
    if (closed) return;
    const src = createSource(url);
    source = src;
    src.addEventListener("open", () => {
      if (closed || source !== src) return;
      backoff = initial;
      handlers.onReset?.();
      handlers.onOpen?.();
    });
    src.addEventListener("log", (ev) => {
      if (closed || source !== src) return;
      try {
        handlers.onLine(JSON.parse((ev as MessageEvent).data) as T);
      } catch {
        /* ignore malformed line */
      }
    });
    src.addEventListener("error", () => {
      if (closed || source !== src || src.readyState !== CLOSED) return;
      // The browser will not retry this source: recreate it ourselves.
      src.close();
      if (timer === undefined) {
        const delay = backoff;
        backoff = Math.min(backoff * 2, max);
        timer = setTimer(connect, delay);
      }
    });
  };

  connect();
  return {
    close() {
      closed = true;
      if (timer !== undefined) clearTimer(timer);
      timer = undefined;
      source?.close();
    },
  };
}
