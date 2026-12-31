// Guards for scripts/voter-read-model-cost.mjs (#4603).
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { test } from "node:test";

import { newestCreate } from "./lib-newest-create.mjs";
import { stopChild } from "./lib-stop-child.mjs";

const child = (code) => spawn(process.execPath, ["-e", code], { stdio: "ignore" });
const idle = "setInterval(() => {}, 1000)";

test("stopping a child ends, whatever ended the child", { timeout: 30_000 }, async () => {
  const running = child(idle);
  await stopChild(running);
  assert.equal(running.signalCode, "SIGKILL");

  const exited = child("process.exit(3)");
  await once(exited, "exit");
  await stopChild(exited);

  const killed = child(idle);
  killed.kill("SIGKILL");
  await once(killed, "exit");
  assert.equal(killed.exitCode, null);
  await stopChild(killed);
});

test("a probe takes the next create of the load and adds none", async () => {
  const creates = newestCreate();
  creates.answered("before anyone asked");
  const next = creates.next();
  creates.answered("first");
  creates.answered("second");
  assert.equal(await next, "first");

  const never = creates.next();
  creates.end();
  assert.equal(await never, null);
  assert.equal(await creates.next(), null);
});
