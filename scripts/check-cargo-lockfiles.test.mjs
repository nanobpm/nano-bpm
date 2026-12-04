// Guard test for scripts/check-cargo-lockfiles.sh (#2418): a manifest change
// committed without regenerating its Cargo.lock must fail the check.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, mkdirSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const script = fileURLToPath(new URL("./check-cargo-lockfiles.sh", import.meta.url));
const run = (cwd, cmd, args) => {
  const r = spawnSync(cmd, args, { cwd, encoding: "utf8" });
  return { code: r.status, out: `${r.stdout}${r.stderr}` };
};

function fixture() {
  const root = mkdtempSync(join(tmpdir(), "lockfiles-"));
  const crate = (dir, name) => {
    mkdirSync(join(root, dir, "src"), { recursive: true });
    writeFileSync(
      join(root, dir, "Cargo.toml"),
      `[package]\nname = "${name}"\nversion = "0.1.0"\nedition = "2021"\n\n[workspace]\n\n`,
    );
    writeFileSync(join(root, dir, "src", "lib.rs"), "");
  };
  crate("a", "a");
  crate("b", "b");
  for (const dir of ["a", "b"]) {
    assert.equal(
      run(join(root, dir), "cargo", ["generate-lockfile", "--offline"]).code,
      0,
    );
  }
  run(root, "git", ["init", "-q"]);
  run(root, "git", ["add", "-A"]);
  return root;
}

test("passes when every committed lockfile is in sync", () => {
  const root = fixture();
  const r = run(root, "bash", [script, root]);
  assert.equal(r.code, 0, r.out);
  assert.match(r.out, /2 lockfile\(s\) in sync/);
});

test("fails naming the stale lockfile after an unregenerated manifest change", () => {
  const root = fixture();
  // A new path dependency, lockfile not regenerated (the #2418 defect).
  mkdirSync(join(root, "a/extra/src"), { recursive: true });
  writeFileSync(
    join(root, "a/extra/Cargo.toml"),
    '[package]\nname = "extra"\nversion = "0.1.0"\nedition = "2021"\n',
  );
  writeFileSync(join(root, "a/extra/src/lib.rs"), "");
  writeFileSync(
    join(root, "a/Cargo.toml"),
    '[package]\nname = "a"\nversion = "0.1.0"\nedition = "2021"\n\n[workspace]\n\n[dependencies]\nextra = { path = "extra" }\n',
  );
  const r = run(root, "bash", [script, root]);
  assert.equal(r.code, 1, r.out);
  assert.match(r.out, /1 stale lockfile\(s\): a\/Cargo.lock/);
});
