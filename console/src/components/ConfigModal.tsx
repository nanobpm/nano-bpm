import { useState } from "react";
import type { ProjectConfig } from "../gen";
import { Button, inputClass, Modal } from "@nanobpm/process-explorer/ui";

const inputCls = `mt-1 w-full ${inputClass}`;

/** The server's placeholder for a write-only secret env value (#3085,
 * `nano_server_runtime::secret_env::REDACTED`). Sending it back unchanged
 * keeps the stored value; the editor shows it as "set (hidden)". */
export const REDACTED_ENV_VALUE = "***";

/** Credential words of `nano_server_runtime::secret_env::CREDENTIAL_WORDS`:
 * the server redacts a URL query value only when its key contains one. Kept
 * in lockstep by a parity test that reads the Rust source. */
export const CREDENTIAL_WORDS = [
  "SECRET",
  "TOKEN",
  "PASSWORD",
  "PASSWD",
  "PASS",
  "PWD",
  "CREDENTIAL",
  "KEY",
  "AUTH",
  "BEARER",
  "CERT",
  "PRIVATE",
  "SIGNATURE",
  "COOKIE",
] as const;

const SCHEME_RE = /^[A-Za-z][A-Za-z0-9+.-]*:\/\//;

/** Mirrors the server's `decode_query_key`: tolerant form decoding (valid
 * `%XX` escapes decode, malformed ones stay literal, `+` is a space) and
 * lossy UTF-8, so a key mixing good and bad escapes decodes like Rust's. */
const decodeQueryKey = (k: string): string => {
  const bytes = new TextEncoder().encode(k);
  const out: number[] = [];
  const hex = (j: number): number => {
    const c = j < bytes.length ? bytes[j] : -1;
    if (c >= 48 && c <= 57) return c - 48;
    if (c >= 65 && c <= 70) return c - 55;
    if (c >= 97 && c <= 102) return c - 87;
    return -1;
  };
  let i = 0;
  while (i < bytes.length) {
    const b = bytes[i];
    const hi = hex(i + 1);
    const lo = hex(i + 2);
    if (b === 0x25 && hi >= 0 && lo >= 0) {
      out.push(hi * 16 + lo);
      i += 3;
    } else {
      out.push(b === 0x2b ? 0x20 : b);
      i += 1;
    }
  }
  return new TextDecoder().decode(new Uint8Array(out));
};

/** ASCII-only uppercasing, like Rust's `to_ascii_uppercase` (no Unicode
 * folding: `ſ` must not become `S`). */
const asciiUpper = (s: string): string =>
  s.replace(/[a-z]/g, (c) => String.fromCharCode(c.charCodeAt(0) - 32));

const nameLooksSecret = (name: string): boolean => {
  const upper = asciiUpper(name);
  return CREDENTIAL_WORDS.some((w) => upper.includes(w));
};

/** Leading-whitespace trim with Rust's `trim_start` semantics (Unicode
 * `White_Space`): unlike JS `trimStart`, it includes U+0085 and excludes
 * U+FEFF. */
const RUST_LEADING_WS =
  /^[\t\n\v\f\r \u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]+/;
const rustTrimStart = (s: string): string => s.replace(RUST_LEADING_WS, "");

/** Splits at each comma followed (after optional whitespace) by `scheme://`,
 * like the server's `list_items`. */
const listItems = (value: string): string[] => {
  const items: string[] = [];
  let start = 0;
  for (let i = 0; i < value.length; i++) {
    if (
      value[i] === "," &&
      i > start &&
      SCHEME_RE.test(rustTrimStart(value.slice(i + 1)))
    ) {
      items.push(value.slice(start, i));
      start = i + 1;
    }
  }
  items.push(value.slice(start));
  return items;
};

/** Whether one list item carries a placeholder where `redact_one` writes it. */
const itemIsRedacted = (item: string): boolean => {
  const schemeEnd = item.indexOf("://");
  if (schemeEnd < 0) return false;
  const rest = item.slice(schemeEnd + 3);
  const authEnd = rest.search(/[/?#]/);
  const authority = authEnd < 0 ? rest : rest.slice(0, authEnd);
  const tail = authEnd < 0 ? "" : rest.slice(authEnd);
  const at = authority.lastIndexOf("@");
  if (at >= 0 && authority.slice(0, at) === REDACTED_ENV_VALUE) return true;
  const q = tail.indexOf("?");
  if (q < 0) return false;
  const query = tail.slice(q + 1).split("#")[0];
  return query.split("&").some((pair) => {
    const eq = pair.indexOf("=");
    return (
      eq >= 0 &&
      pair.slice(eq + 1) === REDACTED_ENV_VALUE &&
      nameLooksSecret(decodeQueryKey(pair.slice(0, eq)))
    );
  });
};

/** Whether a loaded env value is (fully or partially) redacted, e.g. `***` or
 * `https://***@gw.test/x`. Such a value only round-trips if both its key and
 * its text stay untouched, so the editor locks the row until Replace.
 *
 * Recognised by the exact placeholder token or a placeholder exactly where the
 * server's `redact_value` writes one (the userinfo of a `scheme://` item, or
 * the value of a credential-named query key) — never by a substring, so
 * literals such as `left***right` or `http://h/?mode=***` stay editable (#3128). */
export const isRedactedEnvValue = (value: string): boolean =>
  value === REDACTED_ENV_VALUE || listItems(value).some(itemIsRedacted);

/// "Configure project" modal (extracted from ProjectWorkspace so the
/// configuration-save gate is directly testable — issue #1350). The caller
/// injects the actual write (`onSave`) so the modal carries no API dependency:
/// ProjectWorkspace passes a closure around the generated `saveProjectConfig`
/// client, and the unit test passes a spy.
export function ConfigModal({
  config,
  appRunning,
  onClose,
  onSaved,
  onSave,
}: {
  config: ProjectConfig;
  /** Mirrors the server's 409 `app_running` guard: config is read-only while
   * the app runs (issue #1350, same gate as the file editor's Save). */
  appRunning: boolean;
  onClose: () => void;
  onSaved: (cfg: ProjectConfig) => void;
  /** Performs the configuration write; resolves with the saved config. */
  onSave: (cfg: ProjectConfig) => Promise<ProjectConfig>;
}) {
  const [deployTarget, setDeployTarget] = useState(config.deployTarget);
  const [main, setMain] = useState(config.main);
  const [desc, setDesc] = useState(config.description);
  // Env editor state: array of {key,value} rows, kept ordered so that adding
  // a fresh empty row doesn't reshuffle the user's typing. We serialise back
  // to an object on save, dropping rows with an empty key.
  // `hidden` is redaction metadata fixed at load: the row holds a server
  // placeholder and stays locked (key and value) until Replace clears it.
  const [envRows, setEnvRows] = useState<
    Array<{ key: string; value: string; hidden?: boolean }>
  >(() =>
    Object.entries(config.env ?? {})
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([key, value]) => ({
        key,
        value,
        hidden: isRedactedEnvValue(value),
      })),
  );
  const [busy, setBusy] = useState(false);

  const addEnvRow = () =>
    setEnvRows((rows) => [...rows, { key: "", value: "" }]);
  const removeEnvRow = (idx: number) =>
    setEnvRows((rows) => rows.filter((_, i) => i !== idx));
  const setEnvRow = (
    idx: number,
    patch: Partial<{ key: string; value: string; hidden: boolean }>,
  ) =>
    setEnvRows((rows) =>
      rows.map((r, i) => (i === idx ? { ...r, ...patch } : r)),
    );

  const save = async () => {
    if (appRunning) return;
    setBusy(true);
    try {
      const env: Record<string, string> = {};
      for (const { key, value } of envRows) {
        const k = key.trim();
        if (k) env[k] = value;
      }
      const cfg = await onSave({
        ...config,
        description: desc,
        deployTarget,
        main,
        env,
      });
      onSaved(cfg);
    } catch (e) {
      alert(e instanceof Error ? e.message : String(e));
      setBusy(false);
    }
  };

  return (
    <Modal title="Configure project" onClose={onClose}>
      <label className="block text-xs uppercase tracking-wider text-fg-faint">
        Description
      </label>
      <input
        value={desc}
        onChange={(e) => setDesc(e.target.value)}
        className={inputCls}
      />
      <label className="mt-3 block text-xs uppercase tracking-wider text-fg-faint">
        Deploy target
      </label>
      <input
        value={deployTarget}
        onChange={(e) => setDeployTarget(e.target.value)}
        className={inputCls}
        placeholder="http://localhost:8080"
      />
      <p className="mt-1 text-[11px] text-fg-faint">
        REST API at &lt;target&gt;/v2; the Falcon protocol is dialled here too.
      </p>
      <label className="mt-3 block text-xs uppercase tracking-wider text-fg-faint">
        Entry point
      </label>
      <input
        value={main}
        onChange={(e) => setMain(e.target.value)}
        className={inputCls}
        placeholder="main.ts"
      />
      <div className="mt-3 flex items-center justify-between">
        <label className="block text-xs uppercase tracking-wider text-fg-faint">
          Environment variables
        </label>
        <button
          type="button"
          onClick={addEnvRow}
          className="text-[11px] text-accent hover:underline"
        >
          + Add
        </button>
      </div>
      <p className="mt-1 text-[11px] text-fg-faint">
        Passed to every Run/Compile spawn. Run-config env overrides these.
        Example:{" "}
        <span className="font-mono">
          CAMUNDA_REST_ADDRESS=http://localhost:8081
        </span>
        .
      </p>
      {envRows.length === 0 ? (
        <p className="mt-2 text-[11px] text-fg-faint italic">
          No env vars set.
        </p>
      ) : (
        <div className="mt-2 space-y-1">
          {envRows.map((row, i) => (
            <div key={i} className="flex gap-2">
              <input
                value={row.key}
                onChange={(e) => setEnvRow(i, { key: e.target.value })}
                // A hidden secret's key is fixed until Replace: renaming it
                // would submit `NEW: "***"`, which the server drops while
                // deleting the old key — silently losing the secret (#3085).
                readOnly={row.hidden}
                title={
                  row.hidden
                    ? "Replace the value to rename this secret"
                    : undefined
                }
                placeholder="KEY"
                className={`${inputClass} font-mono w-2/5`}
              />
              {row.hidden ? (
                <>
                  <span
                    className={`${inputClass} min-w-0 flex-1 italic text-fg-faint`}
                    title="Secret value: stored on the server, never sent to the browser"
                  >
                    {row.value === REDACTED_ENV_VALUE
                      ? "set (hidden)"
                      : `${row.value} (partly hidden)`}
                  </span>
                  <button
                    type="button"
                    onClick={() => setEnvRow(i, { value: "", hidden: false })}
                    className="px-2 text-xs text-fg-faint hover:text-fg"
                  >
                    Replace
                  </button>
                </>
              ) : (
                <input
                  value={row.value}
                  onChange={(e) => setEnvRow(i, { value: e.target.value })}
                  placeholder="value"
                  className={`${inputClass} font-mono min-w-0 flex-1`}
                />
              )}
              <button
                type="button"
                onClick={() => removeEnvRow(i)}
                aria-label="Remove"
                title="Clear (delete this variable)"
                className="px-2 text-fg-faint hover:text-fg"
              >
                ×
              </button>
            </div>
          ))}
        </div>
      )}
      {appRunning && (
        <p className="mt-4 text-xs text-fg-faint" role="status">
          Stop the app before changing its configuration. The app reads its
          environment when it starts.
        </p>
      )}
      <div className="mt-5 flex justify-end gap-2">
        <Button onClick={onClose}>Cancel</Button>
        <Button
          variant="primary"
          onClick={() => void save()}
          disabled={busy || appRunning}
          title={appRunning ? "Stop the app before saving changes" : undefined}
        >
          {busy ? "Saving…" : "Save"}
        </Button>
      </div>
    </Modal>
  );
}
