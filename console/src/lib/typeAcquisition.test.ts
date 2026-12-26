import { test } from "node:test";
import assert from "node:assert/strict";
import {
  getAtaStatus,
  loadAta,
  resetAtaStatusForTests,
  subscribeAtaStatus,
} from "./typeAcquisition.ts";

test("loadAta logs and reports unavailable when the lazy import fails", async () => {
  resetAtaStatusForTests();
  const logged: unknown[] = [];
  const seen: string[] = [];
  subscribeAtaStatus(() => seen.push(getAtaStatus()));
  const err = new Error("chunk load failed");
  const run = await loadAta(
    () => Promise.reject(err),
    (_m, e) => logged.push(e),
  );
  assert.equal(run, null);
  assert.deepEqual(logged, [err]);
  assert.equal(getAtaStatus(), "unavailable");
  assert.deepEqual(seen, ["loading", "unavailable"]);
});

test("loadAta reports ready and returns the runner on success", async () => {
  resetAtaStatusForTests();
  const logged: unknown[] = [];
  const runner = (_code: string) => {};
  const run = await loadAta(
    () => Promise.resolve(runner),
    (_m, e) => logged.push(e),
  );
  assert.equal(run, runner);
  assert.deepEqual(logged, []);
  assert.equal(getAtaStatus(), "ready");
});
