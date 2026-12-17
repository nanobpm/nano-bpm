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
