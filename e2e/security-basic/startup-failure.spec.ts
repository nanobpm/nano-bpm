// Startup-failure teardown of the harness (#2572): when the gateway fails to
// start, `startStack` must leave no child process and no temp dir behind,
// exactly as `stop()` does after a successful run. Needs no real gateway.

import { chmodSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

import { expect, test } from "@playwright/test";

import { startStack } from "./harness";

function alive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

test("a gateway startup failure tears down its process group and temp dir", async () => {
  const scratch = mkdtempSync(path.join(tmpdir(), "nano-basic-e2e-fail-"));
  const stackTmp = path.join(scratch, "tmp");
  mkdirSync(stackTmp);
  const pidFile = path.join(scratch, "grandchild.pid");
  // A fake gateway: answers `security hash`, otherwise starts a long-lived
  // grandchild in its process group and exits before reporting a port.
  const fake = path.join(scratch, "fake-gateway.sh");
  writeFileSync(
    fake,
    `#!/bin/sh
if [ "$1" = security ]; then cat >/dev/null; echo fake-hash; exit 0; fi
sleep 300 &
echo $! > ${JSON.stringify(pidFile)}
exit 1
`,
  );
  chmodSync(fake, 0o755);
  const prevTmp = process.env.TMPDIR;
  process.env.TMPDIR = stackTmp;
  try {
    await expect(startStack({ u: "p" }, fake)).rejects.toThrow(/exited early/);
    expect(existsSync(pidFile)).toBe(true);
    const grandchild = Number(readFileSync(pidFile, "utf8").trim());
    await expect.poll(() => alive(grandchild), { timeout: 5_000 }).toBe(false);
    expect(readdirSync(stackTmp)).toEqual([]);
  } finally {
    if (prevTmp === undefined) delete process.env.TMPDIR;
    else process.env.TMPDIR = prevTmp;
    rmSync(scratch, { recursive: true, force: true });
  }
});

test("teardown waits for a group that ignores SIGTERM before removing the data dir", async () => {
  const scratch = mkdtempSync(path.join(tmpdir(), "nano-basic-e2e-stall-"));
  const stackTmp = path.join(scratch, "tmp");
  mkdirSync(stackTmp);
  const pidFile = path.join(scratch, "grandchild.pid");
  // The grandchild ignores SIGTERM (graceful termination stalls), so only the
  // SIGKILL escalation ends it.
  const fake = path.join(scratch, "fake-gateway.sh");
  writeFileSync(
    fake,
    `#!/bin/sh
if [ "$1" = security ]; then cat >/dev/null; echo fake-hash; exit 0; fi
sh -c 'trap "" TERM; while :; do sleep 1; done' &
echo $! > ${JSON.stringify(pidFile)}
sleep 0.3
exit 1
`,
  );
  chmodSync(fake, 0o755);
  const prevTmp = process.env.TMPDIR;
  process.env.TMPDIR = stackTmp;
  let grandchild: number | undefined;
  try {
    await expect(startStack({ u: "p" }, fake, { termGraceMs: 300 })).rejects.toThrow(/exited early/);
    grandchild = Number(readFileSync(pidFile, "utf8").trim());
    // No polling: the group must already be gone when teardown returns, and
    // only then is the data directory removed.
    expect(alive(grandchild)).toBe(false);
    expect(readdirSync(stackTmp)).toEqual([]);
  } finally {
    if (grandchild !== undefined && alive(grandchild)) process.kill(grandchild, "SIGKILL");
    if (prevTmp === undefined) delete process.env.TMPDIR;
    else process.env.TMPDIR = prevTmp;
    rmSync(scratch, { recursive: true, force: true });
  }
});

test("a gateway spawn failure rejects, keeps the worker alive and removes the temp dir", async () => {
  const scratch = mkdtempSync(path.join(tmpdir(), "nano-basic-e2e-spawn-"));
  const stackTmp = path.join(scratch, "tmp");
  mkdirSync(stackTmp);
  // A fake gateway that answers `security hash` and then makes itself
  // non-executable, so the gateway `spawn` fails (EACCES) with an `error`
  // event instead of an `exit`.
  const fake = path.join(scratch, "fake-gateway.sh");
  writeFileSync(
    fake,
    `#!/bin/sh
if [ "$1" = security ]; then cat >/dev/null; chmod -x "$0"; echo fake-hash; exit 0; fi
exit 1
`,
  );
  chmodSync(fake, 0o755);
  const prevTmp = process.env.TMPDIR;
  process.env.TMPDIR = stackTmp;
  try {
    await expect(startStack({ u: "p" }, fake)).rejects.toThrow(/failed to spawn/);
    expect(readdirSync(stackTmp)).toEqual([]);
  } finally {
    if (prevTmp === undefined) delete process.env.TMPDIR;
    else process.env.TMPDIR = prevTmp;
    rmSync(scratch, { recursive: true, force: true });
  }
});
