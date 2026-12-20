// Console login session (issue #2706).
//
// When the gateway has a console login provider (`basic`, or an `oidc` issuer
// with `console-login`), it serves `/console/auth/*`: a login page, an OIDC
// authorization-code flow, and logout. The browser holds only an HttpOnly
// session cookie, so every console and `/v2` request already carries the
// signed-in user's principal; this module only (a) shows who is signed in,
// via Camunda's `GET /v2/authentication/me`, (b) signs out, and (c) sends the
// browser to the login page when a request comes back `401` (the session
// expired with its token, or was ended elsewhere).
//
// Without a login provider `/console/auth/config` is absent, and nothing here
// changes the console's behaviour (loopback stays as it was).

/** What `/console/auth/config` reports. */
export interface LoginConfig {
  loginEnabled: boolean;
  basic: boolean;
  oidc: string | null;
  loginPath: string;
  logoutPath: string;
  /** The separate origin embedded app UIs are served from (#2854), if any. */
  appOrigin?: string | null;
}

/** The subset of Camunda's `CamundaUserResult` the console shows. */
export interface CurrentUser {
  username: string | null;
  displayName: string | null;
  email: string | null;
  canLogout: boolean;
  isAnonymous: boolean;
}

export const LOGIN_PATH = "/console/auth/login";
/** The session's user, served with the login routes (also standalone). */
export const SESSION_PATH = "/console/auth/session";

type FetchLike = (input: string, init?: RequestInit) => Promise<Response>;

/** The login configuration, or `null` when the gateway has no console login. */
export async function fetchLoginConfig(
  fetcher: FetchLike = fetch,
): Promise<LoginConfig | null> {
  try {
    return await loadLoginConfig(fetcher);
  } catch {
    return null;
  }
}

/** How long one read of `/console/auth/config` (headers and body) may take. */
export const LOGIN_CONFIG_DEADLINE_MS = 10_000;

/**
 * The login configuration, or `null` when the gateway has no console login
 * (it answers an explicit `loginEnabled: false`). Rejects on a transient
 * failure (network error, a `404` or any other error status, an HTML or other
 * non-JSON page such as a proxy's maintenance page, a body without a boolean
 * `loginEnabled`, or a read that outlasts `deadlineMs`), so a caller never
 * mistakes an outage for "no login, no app origin" and can retry.
 */
export async function loadLoginConfig(
  fetcher: FetchLike = fetch,
  deadlineMs: number = LOGIN_CONFIG_DEADLINE_MS,
): Promise<LoginConfig | null> {
  const ctl = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const deadline = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      ctl.abort();
      reject(new Error("login config: timed out"));
    }, deadlineMs);
  });
  try {
    return await Promise.race([readLoginConfig(fetcher, ctl.signal), deadline]);
  } finally {
    clearTimeout(timer);
  }
}

async function readLoginConfig(
  fetcher: FetchLike,
  signal: AbortSignal,
): Promise<LoginConfig | null> {
  const r = await fetcher("/console/auth/config", {
    credentials: "same-origin",
    headers: { Accept: "application/json" },
    signal,
  });
  // A gateway without console login answers `{ loginEnabled: false }`
  // explicitly; a 404 is a proxy or routing fault, never "login disabled".
  if (!r.ok) throw new Error(`login config: HTTP ${r.status}`);
  const type = r.headers.get("content-type") ?? "";
  if (!type.includes("json")) {
    throw new Error(`login config: unexpected ${type || "body"}`);
  }
  const body = (await r.json()) as Partial<LoginConfig> | null;
  if (typeof body?.loginEnabled !== "boolean") {
    throw new Error("login config: missing loginEnabled");
  }
  return body.loginEnabled ? (body as LoginConfig) : null;
}

/** The signed-in user (`/v2/authentication/me`), or `null` if unavailable. */
export async function fetchCurrentUser(
  fetcher: FetchLike = fetch,
): Promise<CurrentUser | null> {
  try {
    const opts = {
      credentials: "same-origin" as const,
      headers: { Accept: "application/json" },
    };
    let r = await fetcher("/v2/authentication/me", opts);
    // The standalone console has no `/v2`: read the session's user from the
    // login routes instead.
    if (r.status === 404) r = await fetcher(SESSION_PATH, opts);
    if (!r.ok) return null;
    const b = (await r.json()) as Record<string, unknown>;
    const str = (v: unknown) => (typeof v === "string" && v !== "" ? v : null);
    return {
      username: str(b.username),
      displayName: str(b.displayName),
      email: str(b.email),
      canLogout: b.canLogout === true,
      isAnonymous: b.isAnonymous === true,
    };
  } catch {
    return null;
  }
}

/** The label for the signed-in user: display name, else username. */
export function userLabel(u: CurrentUser | null): string | null {
  if (!u || u.isAnonymous) return null;
  return u.displayName ?? u.username;
}

/** The login page URL that returns to `here` (a console path) afterwards. */
export function loginUrl(here: string): string {
  const target =
    here.startsWith("/console") && !here.startsWith("/console/auth/")
      ? here
      : "/console/";
  return `${LOGIN_PATH}?return=${encodeURIComponent(target)}`;
}

let loginEnabled = false;
let redirecting = false;

let loginConfig: Promise<LoginConfig | null> | null = null;

/**
 * Reads the login configuration once per page and turns on the 401-to-login
 * redirect when console login is on. Called from the always-mounted app
 * shell, so the redirect works however the chrome is laid out.
 */
export function initConsoleSession(
  fetcher: FetchLike = fetch,
): Promise<LoginConfig | null> {
  return loadConsoleSession(fetcher).catch(() => null);
}

/**
 * [`initConsoleSession`], but rejecting on a transient failure. Only a
 * definitive answer is memoized: a failed read is forgotten, so the next call
 * retries instead of caching the outage as "login off".
 */
export function loadConsoleSession(
  fetcher: FetchLike = fetch,
): Promise<LoginConfig | null> {
  if (!loginConfig) {
    const p = loadLoginConfig(fetcher).then((cfg) => {
      if (cfg) setLoginEnabled(true);
      return cfg;
    });
    loginConfig = p;
    p.catch(() => {
      if (loginConfig === p) loginConfig = null;
    });
  }
  return loginConfig;
}

/** Records whether console login is on (set once at startup). */
export function setLoginEnabled(on: boolean): void {
  loginEnabled = on;
}

/**
 * Called with every failed API response status: a `401` while console login is
 * on means the session is gone, so the browser goes to the login page (once).
 * Returns whether it redirected.
 */
export function redirectToLoginOn401(
  status: number | undefined,
  location?: Pick<Location, "pathname" | "search" | "hash" | "assign">,
): boolean {
  if (status !== 401 || !loginEnabled || redirecting) return false;
  const loc = location ?? window.location;
  redirecting = true;
  loc.assign(loginUrl(`${loc.pathname}${loc.search}${loc.hash}`));
  return true;
}

/**
 * `fetch` for this gateway's own same-origin API (`/console/api`, `/v2`):
 * a `401` while console login is on sends the browser to the login page,
 * exactly as the generated client's interceptor does. Every handwritten call
 * to this gateway goes through it; a foreign gateway's responses (the
 * gateway proxy) do not, so its auth failures stay its own.
 */
export async function consoleFetch(
  input: string,
  init?: RequestInit,
): Promise<Response> {
  const r = await globalThis.fetch(input, init);
  redirectToLoginOn401(r.status);
  return r;
}

/**
 * Ends the session and goes to the login page. Navigates only when the
 * gateway confirms the logout: on a failure (network, `5xx`) the session is
 * still live, so it throws for the caller to offer a retry instead of landing
 * on a login page that sends the user straight back.
 */
export async function logout(
  fetcher: FetchLike = fetch,
  location: Pick<Location, "assign"> = window.location,
): Promise<void> {
  const r = await fetcher("/console/auth/logout", {
    method: "POST",
    credentials: "same-origin",
    headers: { Accept: "application/json" },
  });
  // A 401 means there is no session left to end.
  if (!r.ok && r.status !== 401) {
    throw new Error(`Sign-out failed (HTTP ${r.status}). Try again.`);
  }
  location.assign(LOGIN_PATH);
}

/** Test hook: reset module state. */
export function resetConsoleSessionForTests(): void {
  loginConfig = null;
  loginEnabled = false;
  redirecting = false;
}

/**
 * Called when an embedded app's iframe loads (issue #3482). With an expired or
 * missing console session the gateway answers the frame with its login page,
 * which refuses to be framed (`frame-ancestors 'none'`), so the app pane goes
 * blank and nothing inside the frame can tell the shell. The shell therefore
 * re-checks its own session: a `401` while console login is on sends the TOP
 * window to sign-in, returning to the current console URL. Resolves to
 * whether it redirected; a network failure or any other status changes
 * nothing.
 */
export async function checkSessionOnFrameLoad(
  fetcher: FetchLike = fetch,
  location?: Pick<Location, "pathname" | "search" | "hash" | "assign">,
): Promise<boolean> {
  if (!loginEnabled || redirecting) return false;
  let status: number;
  try {
    const r = await fetcher(SESSION_PATH, {
      credentials: "same-origin",
      headers: { Accept: "application/json" },
    });
    status = r.status;
  } catch {
    return false;
  }
  return redirectToLoginOn401(status, location);
}
