// The signed-in user and a "Sign out" button (issue #2706). Renders nothing
// when the gateway has no console login (loopback / per-request credentials).
import { useEffect, useState } from "react";
import {
  type CurrentUser,
  fetchCurrentUser,
  fetchLoginConfig,
  logout,
  setLoginEnabled,
  userLabel,
} from "../lib/consoleSession";

export function SignedInUser({ compact = false }: { compact?: boolean }) {
  const [user, setUser] = useState<CurrentUser | null>(null);
  useEffect(() => {
    let live = true;
    void (async () => {
      const cfg = await fetchLoginConfig();
      if (!cfg || !live) return;
      setLoginEnabled(true);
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
          onClick={() => void logout()}
          className="shrink-0 rounded underline decoration-dotted underline-offset-2 outline-none hover:text-fg focus-visible:ring-2 focus-visible:ring-accent"
        >
          Sign out
        </button>
      )}
    </div>
  );
}
