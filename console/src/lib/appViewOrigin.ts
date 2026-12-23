// Where an embedded app UI is served from (issue #2854).
//
// By default app UIs are proxied on the console origin
// (`/console/app-view/<name>/…`). When the operator configures a separate app
// origin (`[security.console] app-origin`, reported by `/console/auth/config`
// as `appOrigin`), app JavaScript must not run on the console origin, where it
// could call `/v2` with the signed-in user's session. The iframe then starts
// at the console-origin handoff, which mints a short-lived app-scoped token
// and sends the frame to the app origin, and the postMessage bridge targets
// and accepts that origin instead of the console's.

/** The handoff route prefix (served by the gateway, console origin). */
export const APP_HANDOFF_PREFIX = "/console/auth/app-handoff/";

/** The origin the embedded app runs on: the app origin, else the console's. */
export function appFrameOrigin(
  appOrigin: string | null | undefined,
  consoleOrigin: string,
): string {
  return appOrigin ? appOrigin : consoleOrigin;
}

/**
 * The iframe `src` for app `name` whose landing path (already confined to its
 * `/console/app-view/<name>/` namespace) is `appSrc`: unchanged on the console
 * origin, else the handoff carrying `appSrc` as its landing path.
 */
export function appFrameSrc(
  name: string,
  appSrc: string,
  appOrigin: string | null | undefined,
): string {
  if (!appOrigin) return appSrc;
  return `${APP_HANDOFF_PREFIX}${encodeURIComponent(name)}?next=${encodeURIComponent(appSrc)}`;
}

/**
 * The landing path for app `name`: the validated deep link the gateway
 * carried through sign-in in the app view's `next` query parameter (issue
 * #3747), else `appSrc` (the manifest landing path). The deep link is kept
 * only when it stays within the app's own `/console/app-view/<name>/`
 * namespace on this origin, with no dot segments or encoded separators, so
 * a crafted console URL cannot point the frame anywhere else.
 */
export function appLandingSrc(
  name: string,
  appSrc: string,
  search: string,
  origin: string,
): string {
  return appDeepLink(name, search, origin) ?? appSrc;
}

/**
 * The validated explicit deep link in `search`'s `next`, or `null` when it is
 * missing or invalid. Distinct from {@link appLandingSrc} so a caller can tell
 * a valid destination that equals the manifest path from no destination.
 */
export function appDeepLink(
  name: string,
  search: string,
  origin: string,
): string | null {
  const next = new URLSearchParams(search).get("next");
  if (!next || next.length > 2048) return null;
  const base = `/console/app-view/${encodeURIComponent(name)}/`;
  const path = next.split(/[?#]/, 1)[0];
  const lower = path.toLowerCase();
  if (
    !path.startsWith(base) ||
    path.includes("//") ||
    path.includes("\\") ||
    /%2e|%2f|%5c/.test(lower) ||
    path.split("/").some((seg) => seg === "." || seg === "..") ||
    // eslint-disable-next-line no-control-regex
    /[\u0000-\u001f\u007f]/.test(next)
  ) {
    return null;
  }
  try {
    const resolved = new URL(next, origin);
    if (resolved.origin !== origin || !resolved.pathname.startsWith(base)) {
      return null;
    }
    return resolved.pathname + resolved.search + resolved.hash;
  } catch {
    return null;
  }
}

/**
 * The iframe `referrerpolicy` for that `src`: `same-origin` only when the frame
 * starts at the console-origin handoff (whose provenance check reads the
 * referrer when a browser lacks Fetch Metadata); otherwise `no-referrer`, so a
 * same-origin embed never forwards the console URL to the app backend.
 */
export function appFrameReferrerPolicy(
  appOrigin: string | null | undefined,
): "same-origin" | "no-referrer" {
  return appOrigin ? "same-origin" : "no-referrer";
}

/** What the app view's UI pane shows. */
export type AppEmbedState = "embed" | "loading" | "stopped";

/**
 * The single rule for the UI pane: a running app whose frame origin is still
 * being read (`appOrigin === undefined`, retrying on a transient failure) is
 * `loading`, never `stopped` — telling the operator to start a running app is
 * wrong. The frame mounts only once the origin is known.
 */
export function appEmbedState(
  running: boolean,
  appOrigin: string | null | undefined,
): AppEmbedState {
  if (!running) return "stopped";
  return appOrigin === undefined ? "loading" : "embed";
}

/** The pane's placeholder text for a non-`embed` state. */
export function appEmbedPlaceholder(state: AppEmbedState): {
  title: string;
  detail: string;
  card: string;
} {
  return state === "loading"
    ? {
        title: "Connecting to the app…",
        detail:
          "The embedded view loads once the console configuration is read.",
        card: "Connecting to the app…",
      }
    : {
        title: "Start the app to view its UI.",
        detail: "The embedded view loads once the app is running.",
        card: "Start the app to view its UI",
      };
}
