import { test } from "node:test";
import assert from "node:assert/strict";
import type { ArchiveCompleteness } from "./gen/types.gen.ts";
import { archiveNotice } from "./archiveNotice.ts";

const complete: ArchiveCompleteness = {
  complete: true,
  available: true,
  reason: null,
  truncated: false,
  truncatedBy: null,
  partitions: [
    {
      partition: 1,
      segmentsTotal: 2,
      segmentsScanned: 2,
      from: "2026-01-01T00:00:00Z",
      to: "2026-02-01T00:00:00Z",
    },
  ],
  unavailable: [],
  corruptRecords: 0,
};

test("a hot-only page has no notice", () => {
  assert.equal(archiveNotice(false, undefined), null);
  assert.equal(archiveNotice(false, complete), null);
});

test("archive requested but not reported fails closed to a hot-only warning", () => {
  const n = archiveNotice(true, undefined)!;
  assert.equal(n.tone, "warn");
  assert.match(n.title, /hot-only/);
});

test("a complete archive read reads as complete with its coverage", () => {
  const n = archiveNotice(true, complete)!;
  assert.equal(n.tone, "ok");
  assert.match(n.title, /complete/);
  assert.ok(n.details[0]!.includes("2 of 2"));
  assert.ok(n.details[0]!.includes("2026-01-01T00:00:00Z"));
});

test("truncated reads warn and name the budget", () => {
  const n = archiveNotice(true, {
    ...complete,
    complete: false,
    truncated: true,
    truncatedBy: "bytes",
  })!;
  assert.equal(n.tone, "warn");
  assert.ok(n.details.some((d) => d.includes("byte budget")));
});

test("unavailable archive warns with the reason", () => {
  const n = archiveNotice(true, {
    ...complete,
    complete: false,
    available: false,
    reason: "no archive configured",
    partitions: [],
  })!;
  assert.equal(n.tone, "warn");
  assert.ok(n.details[0]!.includes("no archive configured"));
});

test("unreadable segments and corrupt records are listed", () => {
  const n = archiveNotice(true, {
    ...complete,
    complete: false,
    unavailable: [{ file: "seg-1.jsonl", reason: "permission denied" }],
    corruptRecords: 3,
  })!;
  assert.equal(n.tone, "warn");
  assert.ok(n.details.some((d) => d.includes("seg-1.jsonl")));
  assert.ok(n.details.some((d) => d.startsWith("3 archived record")));
});

test("never presents a degraded read as complete even if complete is set", () => {
  // Defence in depth: each degraded signal alone forces a warning.
  const degraded: Partial<ArchiveCompleteness>[] = [
    { truncated: true },
    { available: false },
    { corruptRecords: 1 },
    { unavailable: [{ file: "m", reason: "x" }] },
    {
      partitions: [
        {
          partition: 1,
          segmentsTotal: 3,
          segmentsScanned: 2,
          from: null,
          to: null,
        },
      ],
    },
  ];
  for (const d of degraded) {
    assert.equal(archiveNotice(true, { ...complete, ...d })!.tone, "warn");
  }
});

test("placeholder data never claims coverage for the current query", () => {
  const n = archiveNotice(true, complete, true);
  assert.equal(n?.tone, "pending");
  assert.doesNotMatch(n?.title ?? "", /complete\./);
  // A stale page without the field is not mislabelled hot-only either.
  assert.equal(archiveNotice(true, undefined, true)?.tone, "pending");
  // Turning archive off while old archive data is shown: no notice.
  assert.equal(archiveNotice(false, complete, true), null);
});

test("an available read with a reason shows it and is not complete", () => {
  for (const c of [true, false]) {
    const n = archiveNotice(true, {
      ...complete,
      complete: c,
      reason: "retention moved instances during the read",
    })!;
    assert.equal(n.tone, "warn");
    assert.ok(n.details.some((d) => d.includes("retention moved instances")));
  }
});
