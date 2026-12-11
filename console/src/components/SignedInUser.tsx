// The signed-in user and a "Sign out" button (issue #2706). Renders nothing
// when the gateway has no console login (loopback / per-request credentials).
import { useEffect, useState } from "react";
import {
  type CurrentUser,
  fetchCurrentUser,
  initConsoleSession,
  logout,
  userLabel,
} from "../lib/consoleSession";

export function SignedInUser({ compact = false }: { compact?: boolean }) {
  const [user, setUser] = useState<CurrentUser | null>(null);
  const [signOutError, setSignOutError] = useState<string | null>(null);
  const [signingOut, setSigningOut] = useState(false);
  const signOut = async () => {
    setSigningOut(true);
    setSignOutError(null);
    try {
      await logout();
    } catch (e) {
      // The session is still live: say so and let the user retry.
      setSignOutError(e instanceof Error ? e.message : "Sign-out failed.");
      setSigningOut(false);
    }
  };
  useEffect(() => {
    let live = true;
    void (async () => {
      const cfg = await initConsoleSession();
      if (!cfg || !live) return;
      const me = await fetchCurrentUser();
      if (live) setUser(me);
    })();
    return () => {
      live = false;
    };
  }, []);
  const label = userLabel(user);
  if (!user || !label) return null;
  return (
    <div
      className="mt-1 flex min-w-0 items-center gap-2 text-[11px] text-fg-muted"
      data-testid="signed-in-user"
    >
      <span
        className="min-w-0 truncate"
        title={user.email ? `${label} <${user.email}>` : label}
      >
        {compact ? label : `Signed in as ${label}`}
      </span>
      {user.canLogout && (
        <button
          type="button"
          onClick={() => void signOut()}
          disabled={signingOut}
          className="shrink-0 rounded underline decoration-dotted underline-offset-2 outline-none hover:text-fg focus-visible:ring-2 focus-visible:ring-accent"
        >
          {signOutError ? "Retry sign out" : "Sign out"}
        </button>
      )}
      {signOutError && (
        <span
          role="alert"
          className="min-w-0 truncate text-danger"
          title={signOutError}
        >
          {signOutError}
        </span>
      )}
    </div>
  );
}
