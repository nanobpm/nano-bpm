import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { openLogTail, type LogTailSource } from "./logTail.ts";

class FakeSource implements LogTailSource {
  readyState = 0;
  closedByClient = false;
  listeners: Record<string, ((ev: Event) => void)[]> = {};
  addEventListener(type: string, l: (ev: Event) => void) {
    (this.listeners[type] ??= []).push(l);
  }
  emit(type: string, ev: Event = new Event(type)) {
    for (const l of this.listeners[type] ?? []) l(ev);
  }
  open() {
    this.readyState = 1;
    this.emit("open");
  }
  line(data: unknown) {
    this.emit("log", { data: JSON.stringify(data) } as unknown as Event);
  }
  reject() {
    this.readyState = 2;
    this.emit("error");
  }
  close() {
    this.closedByClient = true;
    this.readyState = 2;
  }
}

function harness() {
  const sources: FakeSource[] = [];
  const timers: { fn: () => void; ms: number }[] = [];
  const buf: string[] = [];
  let resets = 0;
  const tail = openLogTail<{ text: string }>(
    "/logs",
    {
      onLine: (l) => buf.push(l.text),
      onReset: () => {
        resets++;
        buf.length = 0;
      },
    },
    {
      createSource: () => {
        const s = new FakeSource();
        sources.push(s);
        return s;
      },
      setTimer: (fn, ms) => {
        timers.push({ fn, ms });
        return timers.length;
      },
      clearTimer: () => {},
      initialBackoffMs: 100,
      maxBackoffMs: 400,
    },
  );
  return { tail, sources, timers, buf, resets: () => resets };
}

describe("openLogTail", () => {
  it("resets the buffer on reconnect so replayed history is not duplicated", () => {
    const h = harness();
    h.sources[0].open();
    h.sources[0].line({ text: "a" });
    h.sources[0].line({ text: "b" });
    // Native auto-reconnect (lifetime expiry): same source re-opens and replays.
    h.sources[0].open();
    h.sources[0].line({ text: "a" });
    h.sources[0].line({ text: "b" });
    assert.deepEqual(h.buf, ["a", "b"]);
    assert.equal(h.resets(), 2);
  });

  it("retries a source rejected with 503 and is admitted later", () => {
    const h = harness();
    h.sources[0].reject();
    assert.deepEqual(
      h.timers.map((t) => t.ms),
      [100],
    );
    h.timers[0].fn();
    assert.equal(h.sources.length, 2);
    h.sources[1].reject();
    h.timers[1].fn();
    h.sources[2].reject();
    h.timers[2].fn();
    h.sources[3].reject();
    assert.deepEqual(
      h.timers.map((t) => t.ms),
      [100, 200, 400, 400],
    );
    h.timers[3].fn();
    h.sources[4].open();
    h.sources[4].line({ text: "live" });
    assert.deepEqual(h.buf, ["live"]);
  });

  it("does not retry a transient error the browser reconnects itself", () => {
    const h = harness();
    h.sources[0].open();
    h.sources[0].readyState = 0;
    h.sources[0].emit("error");
    assert.equal(h.timers.length, 0);
  });

  it("stops retrying and ignores events after close", () => {
    const h = harness();
    h.sources[0].reject();
    h.tail.close();
    h.timers[0].fn();
    assert.equal(h.sources.length, 1);
    h.sources[0].line({ text: "late" });
    assert.deepEqual(h.buf, []);
  });
});
