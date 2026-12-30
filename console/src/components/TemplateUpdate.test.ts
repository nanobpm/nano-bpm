import { test } from "node:test";
import assert from "node:assert/strict";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { UpdatePlanModal } from "./TemplateUpdate.tsx";
import type { UpdatePlan } from "../gen";

// The conflict review of "Update from template" (nano-bpm#4434).

function render(p: Partial<UpdatePlan>): string {
  return renderToStaticMarkup(
    createElement(UpdatePlanModal, {
      target: { name: "app" },
      plan: {
        pack: "pack",
        applied: false,
        versionBumped: false,
        create: [],
        overwrite: [],
        merged: [],
        preserved: [],
        conflicts: [],
        orphans: [],
        ...p,
      },
      busy: false,
      onApply: () => {},
      onTakeUpstream: () => {},
      onClose: () => {},
    }),
  );
}

const lockConflict = {
  path: "package-lock.json",
  reason: "lockfile-mismatch",
  message: "The lockfile may not match.",
  canTakeUpstream: true,
} as const;
const symlinkConflict = {
  path: "README.md",
  reason: "symlink",
  message: "README.md is a symlink.",
  canTakeUpstream: false,
} as const;

test("a lockfile conflict is explained before the user takes upstream", () => {
  const html = render({
    conflicts: [lockConflict.path],
    conflictDetails: [lockConflict],
  });
  assert.ok(html.includes(lockConflict.message));
  assert.ok(html.includes("Take upstream for all 1 conflict"));
});

test("a symlink conflict is explained and offers no take-upstream", () => {
  const html = render({
    conflicts: [symlinkConflict.path],
    conflictDetails: [symlinkConflict],
  });
  assert.ok(html.includes(symlinkConflict.message));
  assert.ok(!/take upstream/i.test(html));
});

test("the bulk action counts only the conflicts it can resolve", () => {
  const html = render({
    conflicts: [symlinkConflict.path, lockConflict.path],
    conflictDetails: [symlinkConflict, lockConflict],
  });
  assert.ok(html.includes("Take upstream for 1 conflict"));
});

test("taking the lockfile against a diverged manifest shows the warning", () => {
  const html = render({
    overwrite: ["package-lock.json"],
    lockfileMismatch: true,
  });
  assert.ok(html.includes("npm install instead of npm ci"));
});
