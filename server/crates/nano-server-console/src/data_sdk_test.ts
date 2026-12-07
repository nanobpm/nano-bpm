// Node unit tests for the Urban datasource SDK (ADR 0024 phase-1 core).
//
// Run in CI by the `console-ts` job, and locally with:
//   node --experimental-strip-types --test server/crates/nano-server-console/src/data_sdk_test.ts
//
// They cover the env-template alias flip, url→path resolution, and a full SQLite
// roundtrip (exec/query/tx/schema) against a temp manifest+db.

import { test } from "node:test";
import { statSync } from "node:fs";
import { Worker } from "node:worker_threads";
import {
  assertEquals,
  assertRejects,
  makeTempDir,
  mkdir,
  remove,
  writeTextFile,
} from "./test_support.ts";
import {
  isReadStatement,
  isWithinResolved,
  listSources,
  openDataSource,
  resolveEnvTemplate,
  resolveSource,
  SQLITE_BUSY_TIMEOUT_MS,
  sqlCodeOnly,
  sqlIsForbidden,
  sqliteContainedRequested,
  sqlitePath,
} from "./data_sdk.ts";

test("resolveEnvTemplate expands vars and :- defaults", () => {
  const env = (k: string) => ({ SET: "pg", EMPTY: "" }[k]);
  assertEquals(resolveEnvTemplate("${SET}", env), "pg");
  assertEquals(resolveEnvTemplate("${MISSING:-sqlite}", env), "sqlite");
  assertEquals(resolveEnvTemplate("${EMPTY:-fallback}", env), "fallback");
  assertEquals(resolveEnvTemplate("${MISSING}", env), "");
  assertEquals(
    resolveEnvTemplate("postgres://${DB_HOST:-localhost}:${DB_PORT:-5432}/app", env),
    "postgres://localhost:5432/app",
  );
});

test("resolveSource flips driver+url from env", () => {
  const env = (k: string) => ({ NANO_APP_DB_DRIVER: "postgres" }[k]);
  const r = resolveSource(
    "app",
    { driver: "${NANO_APP_DB_DRIVER:-sqlite}", url: "${NANO_APP_DB_URL:-file:./app.db}" },
    env,
  );
  assertEquals(r.driver, "postgres");
  assertEquals(r.url, "file:./app.db");
});

test("sqlitePath resolves file: urls against project root", () => {
  assertEquals(sqlitePath("file:./app.db", "/proj"), "/proj/app.db");
  assertEquals(sqlitePath("file:app.db", "/proj"), "/proj/app.db");
  assertEquals(sqlitePath("app.db", "/proj"), "/proj/app.db");
  assertEquals(sqlitePath("file:./db/app.db", "/proj"), "/proj/db/app.db");
  assertEquals(sqlitePath(":memory:", "/proj"), ":memory:");
});

// Issue #2299 review: every datasource url form the previous release accepted
// (absolute, `..`, a symlinked dir) still resolves exactly as before.
test("sqlitePath keeps every previously accepted url form", () => {
  assertEquals(sqlitePath("file:/abs/app.db", "/proj"), "/abs/app.db");
  assertEquals(sqlitePath("/abs/app.db", "/proj"), "/abs/app.db");
  assertEquals(sqlitePath("file:../other/app.db", "/proj"), "/proj/../other/app.db");
  assertEquals(sqlitePath("file:./db/../x.db", "/proj"), "/proj/db/../x.db");
});

// Issue #2369: opt-in containment. Under `contained`, every escape from the
// project root is refused with a clear error — absolute paths, `..`
// segments, and symlinks resolved through the deepest existing ancestor.
test("sqlitePath contained mode refuses absolute, .. and symlink escapes", async () => {
  const { symlinkSync, realpathSync } = await import("node:fs");
  const root = realpathSync(await makeTempDir());
  const outside = await makeTempDir();
  try {
    await mkdir(`${root}/db`);
    symlinkSync(outside, `${root}/linked`);
    symlinkSync(`${outside}/x.db`, `${root}/file-link.db`);
    const refused: Array<[string, RegExp]> = [
      [`file:${outside}/abs.db`, /absolute/],
      [`${outside}/abs.db`, /absolute/],
      ["file:../up.db", /'\.\.'/],
      ["file:./db/../x.db", /'\.\.'/],
      ["file:./linked/sym.db", /symlink/],
      ["file:./linked/deeper/new.db", /symlink/],
      ["file:./file-link.db", /symlink/],
    ];
    for (const [url, why] of refused) {
      let err: Error | undefined;
      try {
        sqlitePath(url, root, { contained: true });
      } catch (e) {
        err = e as Error;
      }
      if (!err) throw new Error(`expected ${url} to be refused`);
      if (!/NANOBPM_SQLITE_CONTAINED/.test(err.message) || !why.test(err.message)) {
        throw new Error(`unclear error for ${url}: ${err.message}`);
      }
    }
    // In-tree paths (existing or not) still resolve.
    assertEquals(sqlitePath("file:./app.db", root, { contained: true }), `${root}/app.db`);
    assertEquals(sqlitePath("file:./db/new/a.db", root, { contained: true }), `${root}/db/new/a.db`);
    assertEquals(sqlitePath(":memory:", root, { contained: true }), ":memory:");
    // Urban URL forms (issue #2369): contained mode is the Urban path, so
    // `sqlite:` / `file:` with an optional `//` open the in-tree database the
    // Urban runtime uses — an existing one, not a new `sqlite:app.db` file.
    await writeTextFile(`${root}/app.db`, "");
    for (const url of ["sqlite:app.db", "sqlite:./app.db", "sqlite://app.db", "sqlite://./app.db", "file://./app.db"]) {
      const got = sqlitePath(url, root, { contained: true });
      assertEquals(got, `${root}/app.db`);
      if (!statSync(got).isFile()) throw new Error(`${url} did not resolve to the existing database`);
    }
    // Backslash separators are normalised like the Urban resolver does, so
    // `file:db\\app.db` opens the existing `<root>/db/app.db`, not a new
    // `<root>/db\\app.db` file on POSIX.
    await mkdir(`${root}/db`, { recursive: true });
    await writeTextFile(`${root}/db/app.db`, "");
    for (const url of ["file:db\\app.db", "sqlite:.\\db\\app.db", "sqlite://db\\app.db"]) {
      const got = sqlitePath(url, root, { contained: true });
      assertEquals(got, `${root}/db/app.db`);
      if (!statSync(got).isFile()) throw new Error(`${url} did not resolve to the existing database`);
    }
    for (const url of ["sqlite:..\\up.db", "file:db\\..\\..\\up.db", "sqlite:\\abs.db"]) {
      let refusedErr = false;
      try {
        sqlitePath(url, root, { contained: true });
      } catch {
        refusedErr = true;
      }
      if (!refusedErr) throw new Error(`expected ${url} to be refused`);
    }
    for (const url of [`sqlite:${outside}/abs.db`, `sqlite://${outside}/abs.db`, `file://${outside}/abs.db`]) {
      let refusedErr = false;
      try {
        sqlitePath(url, root, { contained: true });
      } catch {
        refusedErr = true;
      }
      if (!refusedErr) throw new Error(`expected ${url} to be refused`);
    }
    for (const url of ["sqlite:../up.db", "sqlite://../up.db"]) {
      let refusedErr = false;
      try {
        sqlitePath(url, root, { contained: true });
      } catch {
        refusedErr = true;
      }
      if (!refusedErr) throw new Error(`expected ${url} to be refused`);
    }
    // Legacy mode keeps its historical filenames for `sqlite:` urls.
    assertEquals(sqlitePath("sqlite:app.db", root), `${root}/sqlite:app.db`);
    // Legacy (default) mode is unchanged for the same urls.
    assertEquals(sqlitePath("file:../up.db", root), `${root}/../up.db`);
    assertEquals(sqlitePath("file:./linked/sym.db", root), `${root}/linked/sym.db`);
    assertEquals(sqlitePath(`file:${outside}/abs.db`, root, { contained: false }), `${outside}/abs.db`);
  } finally {
    await remove(root);
    await remove(outside);
  }
});

test("sqliteContainedRequested reads the manifest flag and NANOBPM_SQLITE_CONTAINED", () => {
  const env = (v?: string) => (k: string) => (k === "NANOBPM_SQLITE_CONTAINED" ? v : undefined);
  assertEquals(sqliteContainedRequested({ sources: {} }, env()), false);
  assertEquals(sqliteContainedRequested({ sources: {}, sqliteContained: true }, env()), true);
  assertEquals(sqliteContainedRequested({ sources: {} }, env("1")), true);
  assertEquals(sqliteContainedRequested({ sources: {} }, env("true")), true);
  assertEquals(sqliteContainedRequested({ sources: {} }, env("0")), false);
  assertEquals(sqliteContainedRequested({ sources: {} }, env("")), false);
});

// Review on https://github.com/nanobpm/nano-bpm/pull/2574: `data.default` is
// an env template like `driver`/`url`. listSources (which the Data panel feeds
// back as an explicit `source`) and openDataSource must resolve it, never hand
// out the raw `${VAR:-app}` string as a source name.
test("data.default env templates resolve in listSources and openDataSource", async () => {
  const root = await makeTempDir();
  try {
    await writeTextFile(
      `${root}/nano.app.json`,
      JSON.stringify({
        data: {
          default: "${NANO_TEST_UNSET_DEFAULT_2574:-app}",
          sources: { app: { driver: "sqlite", url: "file:./app.db" } },
        },
      }),
    );
    const listed = await listSources(root);
    assertEquals(listed.default, "app");
    const ds = await openDataSource(undefined, { cwd: root });
    ds.close();
    await writeTextFile(
      `${root}/nano.app.json`,
      JSON.stringify({
        data: {
          default: "${NANO_TEST_UNSET_DEFAULT_2574}",
          sources: { app: { driver: "sqlite", url: "file:./app.db" } },
        },
      }),
    );
    assertEquals((await listSources(root)).default, undefined);
  } finally {
    await remove(root);
  }
});

// End to end: the manifest flag makes openDataSource refuse an escaping url.
test("openDataSource refuses an escaping sqlite url when the manifest opts in", async () => {
  const root = await makeTempDir();
  try {
    await mkdir(`${root}/proj`);
    await writeTextFile(
      `${root}/proj/nano.app.json`,
      JSON.stringify({
        data: { default: "app", sqliteContained: true, sources: { app: { driver: "sqlite", url: "file:../up.db" } } },
      }),
    );
    await assertRejects(() => openDataSource(undefined, { cwd: `${root}/proj` }));
  } finally {
    await remove(root);
  }
});

// Review on #2574: the handle cache key carries the project root and the
// containment mode. Two projects with the same relative url must get distinct
// handles (dropping `root` from the key would share a.db across projects).
test("openDataSource: same relative url in two projects never shares a cached handle", async () => {
  const a = await tempSqliteProject();
  const b = await tempSqliteProject();
  const da = await openDataSource("app", { cwd: a });
  const db = await openDataSource("app", { cwd: b });
  try {
    assertEquals(da === db, false, "distinct projects must not share a handle");
    await da.exec("CREATE TABLE only_in_a (id INTEGER PRIMARY KEY)");
    const inB = await db.query("SELECT name FROM sqlite_master WHERE name = 'only_in_a'");
    assertEquals(inB.length, 0, "project b must not see project a's table");
  } finally {
    da.close();
    if (db !== da) db.close();
    await remove(a);
    await remove(b);
  }
});

// Warm-cache containment bypass: an escaping url opened in legacy mode must
// not be reused once containment is switched on (dropping `contained` from the
// key would hand back the cached escaping handle).
test("openDataSource: enabling containment after a legacy open still refuses the escape", async () => {
  const root = await makeTempDir();
  const manifest = (contained: boolean) =>
    JSON.stringify({
      data: { default: "app", sqliteContained: contained, sources: { app: { driver: "sqlite", url: "file:../up.db" } } },
    });
  try {
    await mkdir(`${root}/proj`);
    await writeTextFile(`${root}/proj/nano.app.json`, manifest(false));
    const legacy = await openDataSource(undefined, { cwd: `${root}/proj` });
    try {
      await writeTextFile(`${root}/proj/nano.app.json`, manifest(true));
      await assertRejects(() => openDataSource(undefined, { cwd: `${root}/proj` }));
    } finally {
      legacy.close();
    }
  } finally {
    await remove(root);
  }
});

// Review on #2574: under global containment (NANOBPM_SQLITE_CONTAINED=1) a
// malformed project manifest must fail closed, not fall through to a valid
// parent manifest (whose database lies outside the project). An absent
// manifest still walks up as before.
test("openDataSource: malformed manifest fails closed under NANOBPM_SQLITE_CONTAINED", async () => {
  const root = await makeTempDir();
  const prev = process.env.NANOBPM_SQLITE_CONTAINED;
  try {
    await writeTextFile(
      `${root}/nano.app.json`,
      JSON.stringify({ data: { default: "app", sources: { app: { driver: "sqlite", url: "file:parent.db" } } } }),
    );
    await mkdir(`${root}/proj`);
    await mkdir(`${root}/proj/sub`);
    await writeTextFile(`${root}/proj/nano.app.json`, "{ not json");
    process.env.NANOBPM_SQLITE_CONTAINED = "1";
    await assertRejects(() => openDataSource(undefined, { cwd: `${root}/proj` }));
    await assertRejects(() => openDataSource(undefined, { cwd: `${root}/proj/sub` }));
    await mkdir(`${root}/other`);
    const ds = await openDataSource(undefined, { cwd: `${root}/other` });
    ds.close();
    // A non-ENOENT read error (EISDIR: the manifest path is a directory) also
    // fails closed rather than walking up to the parent manifest.
    await mkdir(`${root}/dirproj`);
    await mkdir(`${root}/dirproj/nano.app.json`);
    await assertRejects(() => openDataSource(undefined, { cwd: `${root}/dirproj` }));
  } finally {
    if (prev === undefined) delete process.env.NANOBPM_SQLITE_CONTAINED;
    else process.env.NANOBPM_SQLITE_CONTAINED = prev;
    await remove(root);
  }
});

// Issue #2299 review (SQLite compatibility): a database created by the
// previous release — opened with plain `new DatabaseSync(path)`, at each url
// form that release accepted — opens through openDataSource with its data
// intact and migrates (ALTER / CREATE INDEX / UPDATE) unchanged.
test("databases created by the previous release open and migrate unchanged", async () => {
  const { symlinkSync } = await import("node:fs");
  const { DatabaseSync } = await import("node:sqlite");
  const root = await makeTempDir();
  const outside = await makeTempDir();
  try {
    await mkdir(`${root}/proj`);
    symlinkSync(outside, `${root}/proj/linked`);
    const cases: Array<[string, string]> = [
      ["file:./in.db", `${root}/proj/in.db`],
      [`file:${outside}/abs.db`, `${outside}/abs.db`],
      ["file:../up.db", `${root}/up.db`],
      ["file:./linked/sym.db", `${outside}/sym.db`],
    ];
    for (const [url, file] of cases) {
      // Previous release: plain connection, schema + a row.
      const old = new DatabaseSync(file);
      old.exec("CREATE TABLE orders (id INTEGER PRIMARY KEY, total REAL)");
      old.exec("INSERT INTO orders (total) VALUES (9.5)");
      old.close();

      await writeTextFile(
        `${root}/proj/nano.app.json`,
        JSON.stringify({ data: { default: "app", sources: { app: { driver: "sqlite", url } } } }),
      );
      const ds = await openDataSource(undefined, { cwd: `${root}/proj` });
      try {
        assertEquals((await ds.query("SELECT total FROM orders"))[0].total, 9.5, url);
        await ds.exec("ALTER TABLE orders ADD COLUMN status TEXT DEFAULT 'new'");
        await ds.exec("CREATE INDEX orders_status ON orders (status)");
        await ds.exec("UPDATE orders SET status = 'paid'");
        assertEquals((await ds.query("SELECT status FROM orders"))[0].status, "paid", url);
      } finally {
        ds.close();
      }
    }
  } finally {
    await remove(root);
    await remove(outside);
  }
});

// Issue #2299 review (SQL compatibility, end to end): a project database
// written by the previous release (plain connection, WAL, FKs, a trigger, a
// view, columns whose names contain the locked-down keywords, and a populated
// `_nano_migrations` ledger) opens through the real `data-cli.ts` `migrate`
// op and applies only its pending migration, unchanged. Run twice: once with
// the SQLite authorizer (Node >= 24.10) and once with `setAuthorizer` removed,
// which forces the lexical fallback guard older supported Nodes use.
test("previous-release project database migrates unchanged through data-cli (both guard paths)", async () => {
  type R = Record<string, unknown>;
  const { execFileSync } = await import("node:child_process");
  const { copyFileSync } = await import("node:fs");
  const { fileURLToPath } = await import("node:url");
  const { DatabaseSync } = await import("node:sqlite");
  const src = (f: string) => fileURLToPath(new URL(`./${f}`, import.meta.url));
  const noAuthorizer = "data:text/javascript," + encodeURIComponent(
    'import { DatabaseSync } from "node:sqlite"; delete DatabaseSync.prototype.setAuthorizer;',
  );
  for (const extraArgs of [[], ["--import", noAuthorizer]]) {
    const label = extraArgs.length ? "lexical guard" : "authorizer";
    const root = await makeTempDir();
    try {
      // The project layout the console materialises (`nano-generated/`).
      await mkdir(`${root}/nano-generated`);
      copyFileSync(src("data_cli.ts"), `${root}/nano-generated/data-cli.ts`);
      copyFileSync(src("data_sdk.ts"), `${root}/nano-generated/data-sdk.ts`);
      copyFileSync(src("domain_types.ts"), `${root}/nano-generated/domain-types.ts`);
      await writeTextFile(
        `${root}/nano.app.json`,
        JSON.stringify({ data: { default: "app", sources: { app: { driver: "sqlite", url: "file:./app.db" } } } }),
      );
      await mkdir(`${root}/db/migrations`, { recursive: true });
      // Already applied by the previous release; NOT idempotent, so a re-run
      // (an ignored ledger) fails the test.
      const init = [
        "CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT NOT NULL, attached_at TEXT, detached INTEGER DEFAULT 0)",
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER NOT NULL REFERENCES customers(id) ON DELETE CASCADE, total REAL CHECK (total >= 0), note TEXT)",
        "CREATE TABLE audit (id INTEGER PRIMARY KEY, msg TEXT)",
        "CREATE VIEW order_totals AS SELECT customer_id, SUM(total) AS sum_total FROM orders GROUP BY customer_id",
      ];
      await writeTextFile(`${root}/db/migrations/001_init.sql`, init.join(";\n") + ";\n");
      await writeTextFile(
        `${root}/db/migrations/002_status.sql`,
        [
          "-- pending in the new release",
          "ALTER TABLE orders ADD COLUMN status TEXT DEFAULT 'new'",
          "CREATE INDEX orders_status ON orders (status)",
          "UPDATE orders SET note = 'attach the receipt, vacuum into the archive later'",
          "UPDATE customers SET detached = 1, attached_at = '2026-01-01' WHERE id = 1",
          "INSERT INTO orders (customer_id, total) VALUES (1, 2.5)",
        ].join(";\n") + ";\n",
      );

      // The previous release's database, written with a plain connection.
      const old = new DatabaseSync(`${root}/app.db`);
      old.exec("PRAGMA journal_mode = WAL");
      for (const s of init) old.exec(s);
      old.exec(
        "CREATE TRIGGER orders_ai AFTER INSERT ON orders BEGIN INSERT INTO audit (msg) VALUES ('order ' || NEW.id); END",
      );
      old.exec("INSERT INTO customers (name) VALUES ('ada')");
      old.exec("INSERT INTO orders (customer_id, total) VALUES (1, 9.5)");
      old.exec("CREATE TABLE _nano_migrations (name TEXT PRIMARY KEY, applied_at TEXT NOT NULL)");
      old.exec("INSERT INTO _nano_migrations VALUES ('001_init.sql', '2026-01-01T00:00:00.000Z')");
      old.close();

      const out = execFileSync(
        process.execPath,
        ["--experimental-strip-types", "--no-warnings", ...extraArgs, "nano-generated/data-cli.ts"],
        { cwd: root, input: JSON.stringify({ op: "migrate" }), encoding: "utf8" },
      );
      const res = JSON.parse(out.trim().split("\n").pop() ?? "{}");
      assertEquals(res.ok, true, `${label}: ${out}`);
      assertEquals(res.applied, ["002_status.sql"], label);

      const db = new DatabaseSync(`${root}/app.db`);
      try {
        const orders = db.prepare("SELECT total, status, note FROM orders ORDER BY id").all() as R[];
        assertEquals(orders.map((o) => o.total), [9.5, 2.5], label);
        assertEquals(orders.map((o) => o.status), ["new", "new"], label);
        assertEquals(orders[0].note, "attach the receipt, vacuum into the archive later", label);
        // The previous release's trigger still fires and its view still reads.
        assertEquals((db.prepare("SELECT msg FROM audit ORDER BY id").all() as R[]).map((r) => r.msg), ["order 1", "order 2"], label);
        assertEquals((db.prepare("SELECT sum_total FROM order_totals").get() as R).sum_total, 12, label);
        assertEquals((db.prepare("SELECT detached FROM customers").get() as R).detached, 1, label);
        assertEquals(db.prepare("PRAGMA foreign_key_check").all().length, 0, label);
        assertEquals((db.prepare("SELECT COUNT(*) AS n FROM _nano_migrations").get() as R).n, 2, label);
      } finally {
        db.close();
      }
    } finally {
      await remove(root);
    }
  }
});

// Issue #2299: the lexical fallback guard (Node without setAuthorizer) must
// ignore keywords inside literals and comments, but still see real ones.
test("sqlCodeOnly blanks literals and comments only", () => {
  for (const ok of [
    "SELECT 'attach' AS message",
    "SELECT 1 /* detach */",
    "SELECT 1 -- vacuum into\n",
    `SELECT "attach" FROM t`,
    "SELECT 'it''s attach'",
    "INSERT INTO t VALUES ('load_extension')",
    // Identifiers that merely share a forbidden keyword's spelling (#2299 review).
    "CREATE TABLE events (attach TEXT, detach INTEGER)",
    "SELECT attach, detach FROM events",
    "INSERT INTO events (attach, detach) VALUES ('a', 1)",
    "UPDATE events SET detach = 0 WHERE attach IS NOT NULL",
    "SELECT vacuum FROM t; INSERT INTO t VALUES (1)",
    "SELECT load_extension FROM t",
    // Tables/columns named load_extension are valid SQL; extension loading
    // itself is refused by the connection (`allowExtension: false`).
    "CREATE TABLE load_extension (id INTEGER)",
    "INSERT INTO load_extension (id) VALUES (1)",
    "SELECT load_extension('x')",
  ]) {
    assertEquals(sqlIsForbidden(ok), false, ok);
  }
  for (const bad of [
    "ATTACH DATABASE 'x.db' AS x",
    "  attach 'x.db' as x",
    "/* c */ DETACH x",
    "SELECT 'a'; attach 'b' as c",
    "SELECT 1;DETACH DATABASE x",
    "EXPLAIN ATTACH 'x.db' AS x",
    "explain query plan detach x",
    "VACUUM INTO 'x.db'",
    "vacuum main into 'x.db'",
  ]) {
    assertEquals(sqlIsForbidden(bad), true, bad);
  }
});

// Issue #2299 review: on the fallback path, valid identifiers named like the
// forbidden keywords must work end to end, while the statements stay denied.
test("lexical fallback guard accepts attach/detach identifiers end to end", async () => {
  const { execFileSync } = await import("node:child_process");
  const { fileURLToPath } = await import("node:url");
  const sdk = fileURLToPath(new URL("./data_sdk.ts", import.meta.url));
  const noAuthorizer = "data:text/javascript," + encodeURIComponent(
    'import { DatabaseSync } from "node:sqlite"; delete DatabaseSync.prototype.setAuthorizer;',
  );
  for (const extraArgs of [[], ["--import", noAuthorizer]]) {
    const root = await makeTempDir();
    try {
      await writeTextFile(
        `${root}/nano.app.json`,
        JSON.stringify({ data: { default: "app", sources: { app: { driver: "sqlite", url: "file:./app.db" } } } }),
      );
      const script = `
        const { openDataSource } = await import(${JSON.stringify(sdk)});
        const ds = await openDataSource("app", { cwd: ${JSON.stringify(root)} });
        await ds.exec("CREATE TABLE events (attach TEXT, detach INTEGER)");
        await ds.exec("INSERT INTO events (attach, detach) VALUES (?, ?)", ["a", 1]);
        const rows = await ds.query("SELECT attach, detach FROM events");
        await ds.exec("CREATE TABLE load_extension (id INTEGER)");
        await ds.exec("INSERT INTO load_extension (id) VALUES (?)", [1]);
        const ext = await ds.query("SELECT id FROM load_extension");
        let denied = false;
        try { await ds.exec("ATTACH DATABASE 'x.db' AS x"); } catch { denied = true; }
        let extDenied = false;
        try { await ds.query("SELECT load_extension('nope')"); } catch { extDenied = true; }
        await ds.close();
        console.log(JSON.stringify({ rows, ext, denied, extDenied }));
      `;
      const out = execFileSync(
        process.execPath,
        ["--experimental-strip-types", "--no-warnings", ...extraArgs, "--input-type=module", "-e", script],
        { cwd: root, encoding: "utf8" },
      );
      const res = JSON.parse(out.trim().split("\n").pop() ?? "{}");
      const label = extraArgs.length ? "lexical guard" : "authorizer";
      assertEquals(res.rows, [{ attach: "a", detach: 1 }], label);
      assertEquals(res.denied, true, label);
      assertEquals(res.ext, [{ id: 1 }], label);
      assertEquals(res.extDenied, true, label);
    } finally {
      await remove(root);
    }
  }
});

// Issue #2299: a datasource connection can never reach another database file
// or load native code.
test("openDataSource denies ATTACH, DETACH, VACUUM INTO and load_extension", async () => {
  const root = await makeTempDir();
  await writeTextFile(
    `${root}/nano.app.json`,
    JSON.stringify({
      data: { default: "app", sources: { app: { driver: "sqlite", url: "file:./locked.db" } } },
    }),
  );
  const ds = await openDataSource(undefined, { cwd: root });
  try {
    await ds.exec("CREATE TABLE t (x INTEGER)");
    for (const sql of [
      `ATTACH DATABASE '${root}/other.db' AS other`,
      "DETACH DATABASE main",
      `VACUUM INTO '${root}/copy.db'`,
      "SELECT load_extension('nope')",
    ]) {
      await assertRejects(
        async () => {
          await (sql.startsWith("SELECT") ? ds.query(sql) : ds.exec(sql));
        },
      );
    }
    // Parameterized and computed ATTACH targets reach the authorizer as a
    // null filename; they must be denied too, not treated like plain VACUUM.
    for (const [sql, params] of [
      ["ATTACH DATABASE ? AS other", [`${root}/param.db`]],
      ["ATTACH DATABASE (? || '.db') AS other", [`${root}/computed`]],
      [`ATTACH DATABASE '${root}/' || 'concat.db' AS other`, []],
    ] as const) {
      await assertRejects(async () => {
        await ds.exec(sql, [...params]);
      });
    }
    // Ordinary statements, including plain VACUUM, still work.
    await ds.exec("INSERT INTO t (x) VALUES (1)");
    await ds.exec("VACUUM");
    assertEquals((await ds.query("SELECT x FROM t")).length, 1);
  } finally {
    ds.close();
    await remove(root);
  }
});

test("openDataSource: SQLite roundtrip, tx, and schema", async () => {
  const root = await makeTempDir();
  await writeTextFile(
    `${root}/nano.app.json`,
    JSON.stringify({
      data: { default: "app", sources: { app: { driver: "sqlite", url: "file:./app.db" } } },
    }),
  );
  // A worker runs from a nested cwd; the SDK must walk up to the manifest.
  const cwd = `${root}/workers/save`;
  await mkdir(cwd, { recursive: true });

  const db = await openDataSource("app", { cwd });
  await db.exec(
    "CREATE TABLE orders(id INTEGER PRIMARY KEY, name TEXT NOT NULL, qty INTEGER)",
  );
  await db.exec("CREATE INDEX idx_orders_name ON orders(name)");

  const ins = await db.exec("INSERT INTO orders(name, qty) VALUES (?, ?)", ["widget", 3]);
  assertEquals(ins.changed, 1);
  assertEquals(Number(ins.lastInsertId), 1);

  // tx commits on success
  await db.tx(async (t) => {
    await t.exec("INSERT INTO orders(name, qty) VALUES (?, ?)", ["gadget", 7]);
  });
  // tx rolls back on throw
  await assertRejects(() =>
    db.tx(async (t) => {
      await t.exec("INSERT INTO orders(name, qty) VALUES (?, ?)", ["ghost", 1]);
      throw new Error("boom");
    })
  );

  const rows = await db.query("SELECT name, qty FROM orders ORDER BY id");
  assertEquals(rows, [
    { name: "widget", qty: 3 },
    { name: "gadget", qty: 7 },
  ]);

  const schema = await db.schema();
  assertEquals(schema.length, 1);
  assertEquals(schema[0].name, "orders");
  assertEquals(schema[0].columns.map((c) => c.name), ["id", "name", "qty"]);
  assertEquals(schema[0].columns[0].primaryKey, true);
  assertEquals(schema[0].columns[1].notNull, true);
  assertEquals(schema[0].indexes.includes("idx_orders_name"), true);
  assertEquals(schema[0].foreignKeys, []);

  db.close();

  // The default source is picked when no name is given, and re-opens are cached.
  const dflt = await openDataSource(undefined, { cwd });
  assertEquals((await dflt.query("SELECT COUNT(*) c FROM orders"))[0].c, 2);
  dflt.close();

  await remove(root);
});

test("schema() hides bookkeeping ledgers (_nano_, _urban_) but keeps lookalikes", async () => {
  const root = await makeTempDir();
  await writeTextFile(
    `${root}/nano.app.json`,
    JSON.stringify({
      data: { default: "app", sources: { app: { driver: "sqlite", url: "file:./app.db" } } },
    }),
  );
  const db = await openDataSource("app", { cwd: root });
  // An existing Urban runtime migration ledger (issue #2369) and the console's
  // own ledger must never surface as editable domain tables.
  await db.exec("CREATE TABLE _urban_migrations(name TEXT PRIMARY KEY, applied_at TEXT)");
  await db.exec("INSERT INTO _urban_migrations VALUES ('001_init.sql', 'x')");
  await db.exec("CREATE TABLE _nano_migrations(name TEXT PRIMARY KEY, applied_at TEXT)");
  await db.exec("CREATE TABLE orders(id INTEGER PRIMARY KEY)");
  // `_` is a LIKE wildcard: a lookalike without the literal underscores stays.
  await db.exec("CREATE TABLE xurbanxthing(id INTEGER PRIMARY KEY)");
  const names = (await db.schema()).map((t) => t.name);
  assertEquals(names, ["orders", "xurbanxthing"]);
  db.close();
  await remove(root);
});

test("schema() introspects foreign keys", async () => {
  const root = await makeTempDir();
  await writeTextFile(
    `${root}/nano.app.json`,
    JSON.stringify({
      data: { default: "app", sources: { app: { driver: "sqlite", url: "file:./app.db" } } },
    }),
  );
  const db = await openDataSource("app", { cwd: root });
  await db.exec("CREATE TABLE customer(id INTEGER PRIMARY KEY, name TEXT)");
  await db.exec(
    "CREATE TABLE ord(" +
      "id INTEGER PRIMARY KEY, " +
      "customer_id INTEGER REFERENCES customer(id) ON DELETE CASCADE, " +
      "parent_id INTEGER REFERENCES ord)",
  );

  const schema = await db.schema();
  const customer = schema.find((t) => t.name === "customer")!;
  const ord = schema.find((t) => t.name === "ord")!;

  // The parent table has no outgoing FKs.
  assertEquals(customer.foreignKeys, []);

  // FKs are keyed by their local column; a named target keeps its column, an
  // unnamed self-reference resolves to the parent PK (empty refColumn), and
  // "NO ACTION" normalises to an empty onDelete.
  const byCol = Object.fromEntries(ord.foreignKeys.map((f) => [f.column, f]));
  assertEquals(byCol["customer_id"], {
    column: "customer_id",
    refTable: "customer",
    refColumn: "id",
    onDelete: "CASCADE",
  });
  assertEquals(byCol["parent_id"], {
    column: "parent_id",
    refTable: "ord",
    refColumn: "",
    onDelete: "",
  });

  db.close();
  await remove(root);
});

test("openDataSource: unknown driver hints at a pack", async () => {
  const root = await makeTempDir();
  await writeTextFile(
    `${root}/nano.app.json`,
    JSON.stringify({ data: { default: "app", sources: { app: { driver: "mysql", url: "x" } } } }),
  );
  await assertRejects(
    () => openDataSource("app", { cwd: root }),
    Error,
    "nano-ide-data-mysql",
  );
  await remove(root);
});

test("isReadStatement: plain reads are reads, plain writes are writes", () => {
  for (const sql of ["SELECT 1", "  select * from t  ", "EXPLAIN QUERY PLAN SELECT 1", "explain select 1"]) {
    assertEquals(isReadStatement(sql), true, sql);
  }
  for (
    const sql of [
      "INSERT INTO t VALUES (1)",
      "update t set a = 1",
      "DELETE FROM t",
      "CREATE TABLE t (a int)",
      "DROP TABLE t",
      "REPLACE INTO t VALUES (1)",
    ]
  ) {
    assertEquals(isReadStatement(sql), false, sql);
  }
});

test("isReadStatement: mutating RETURNING and data-modifying CTEs are writes", () => {
  // The query-op bypass: a mutation that returns rows must not be a read.
  assertEquals(isReadStatement("INSERT INTO t VALUES (1) RETURNING id"), false, "INSERT … RETURNING");
  assertEquals(isReadStatement("update t set a = 1 returning *"), false, "UPDATE … RETURNING");
  assertEquals(isReadStatement("DELETE FROM t WHERE id = 1 RETURNING id"), false, "DELETE … RETURNING");
  assertEquals(isReadStatement("WITH c AS (SELECT 1) SELECT * FROM c"), true, "WITH … SELECT");
  assertEquals(isReadStatement("WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c"), false, "WITH … INSERT");
  assertEquals(isReadStatement("with c as (select 1) delete from t"), false, "WITH … DELETE");
});

test("isReadStatement: PRAGMA is a read only in its argument-less query form", () => {
  assertEquals(isReadStatement("PRAGMA foreign_keys"), true, "read PRAGMA");
  assertEquals(isReadStatement("pragma table_info"), true, "read PRAGMA");
  assertEquals(isReadStatement("PRAGMA foreign_keys = ON"), false, "assigning PRAGMA");
  assertEquals(isReadStatement("pragma table_info(t)"), false, "call-form PRAGMA");
});

test("isReadStatement: leading SQL comments don't hide the verb", () => {
  // A read preceded by a comment must stay a read (the misclassification bug).
  assertEquals(isReadStatement("-- note\nSELECT 1"), true, "line-comment read");
  assertEquals(isReadStatement("/* note */ SELECT 1"), true, "block-comment read");
  assertEquals(isReadStatement("  -- a\n  /* b */ select * from t"), true, "stacked-comment read");
  assertEquals(isReadStatement("/* x */ WITH c AS (SELECT 1) SELECT * FROM c"), true, "commented CTE read");
  // The conservative direction still holds: a commented write stays a write.
  assertEquals(isReadStatement("-- note\nINSERT INTO t VALUES (1)"), false, "line-comment write");
  assertEquals(isReadStatement("/* note */ WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c"), false, "commented CTE write");
  // An input that is only a comment is not a read.
  assertEquals(isReadStatement("-- just a comment"), false, "comment-only");
});

// --- concurrent connections (#1287) -----------------------------------------
//
// Every data op is its own process with its own SQLite connection, so a project
// DB routinely sees concurrent writers (a webhook enqueue racing an inbox poll).
// With no busy timeout, node:sqlite fails the loser immediately with
// "database is locked" — which silently dropped trigger-inbox events.

async function tempSqliteProject(): Promise<string> {
  const root = await makeTempDir();
  await writeTextFile(
    `${root}/nano.app.json`,
    JSON.stringify({
      data: { default: "app", sources: { app: { driver: "sqlite", url: "file:./app.db" } } },
    }),
  );
  return root;
}

test("openDataSource: SQLite connections wait on a lock instead of failing (busy_timeout)", async () => {
  const root = await tempSqliteProject();
  const db = await openDataSource("app", { cwd: root });
  const rows = await db.query("PRAGMA busy_timeout");
  const ms = Number(Object.values(rows[0] ?? {})[0] ?? 0);
  db.close();
  await remove(root);
  assertEquals(ms === SQLITE_BUSY_TIMEOUT_MS && ms > 0, true, `busy_timeout is ${ms}ms; a contended write must wait, not fail`);
});

test("openDataSource: a write contended by another connection's lock waits, then succeeds", async () => {
  const root = await tempSqliteProject();
  const setup = await openDataSource("app", { cwd: root });
  await setup.exec("CREATE TABLE hits (id INTEGER PRIMARY KEY, who TEXT)");
  setup.close();

  const url = new URL("./data_sdk_concurrency_worker.ts", import.meta.url);
  // Each worker is a separate thread (Deno used `Worker`; Node's equivalent is
  // `node:worker_threads`). Its own isolate opens its own SQLite connection.
  const holder = new Worker(url, { execArgv: ["--experimental-strip-types"] });
  const writer = new Worker(url, { execArgv: ["--experimental-strip-types"] });
  // Per-worker message queue: a worker may post several messages (the writer
  // sends "ready" then its result), and none may be lost between awaits.
  const inbox = (w: Worker) => {
    const queued: unknown[] = [];
    const waiters: Array<{ resolve: (v: unknown) => void; reject: (e: unknown) => void }> = [];
    w.on("message", (data: unknown) => {
      const waiter = waiters.shift();
      if (waiter) waiter.resolve(data);
      else queued.push(data);
    });
    w.on("error", (err: unknown) => {
      for (const waiter of waiters.splice(0)) waiter.reject(err);
    });
    return () =>
      queued.length > 0
        ? Promise.resolve(queued.shift())
        : new Promise<unknown>((resolve, reject) => waiters.push({ resolve, reject }));
  };
  const fromHolder = inbox(holder);
  const fromWriter = inbox(writer);
  const HOLD_MS = 300;
  try {
    // 1. Another connection takes the write lock — contention is now guaranteed.
    holder.postMessage({ role: "holder", cwd: root });
    assertEquals(await fromHolder(), "locked");

    // 2. A second connection writes while the lock is held. "ready" is posted
    //    in the same synchronous turn as the write, so the hold timer below
    //    cannot start before the write is attempted.
    writer.postMessage({ role: "writer", cwd: root });
    assertEquals(await fromWriter(), "ready");

    // 3. Release well inside the busy timeout.
    await new Promise((r) => setTimeout(r, HOLD_MS));
    holder.postMessage("release");
    assertEquals(await fromHolder(), "released");

    const r = await fromWriter() as { ok: boolean; error: string; waitedMs: number };
    assertEquals(r.ok, true, `contended write failed after ${r.waitedMs}ms: ${r.error}`);
    // It really waited for the lock (not an uncontended fast path).
    assertEquals(r.waitedMs >= HOLD_MS / 2, true, `write only waited ${r.waitedMs}ms`);
  } finally {
    holder.terminate();
    writer.terminate();
  }

  const db = await openDataSource("app", { cwd: root });
  const rows = await db.query("SELECT who FROM hits ORDER BY id");
  db.close();
  await remove(root);
  assertEquals(rows.map((x) => x.who), ["holder", "writer"]);
});

// Review on #2574: the containment prefix check must use platform path
// semantics, so Windows separators/drives neither reject in-project paths nor
// admit outside ones.
test("isWithinResolved is platform-aware (posix and win32)", async () => {
  const path = await import("node:path");
  const w = path.win32;
  assertEquals(isWithinResolved("C:\\proj", "C:\\proj\\db\\a.db", w), true);
  assertEquals(isWithinResolved("C:\\proj", "C:\\proj", w), true);
  assertEquals(isWithinResolved("C:\\proj", "C:\\proj2\\a.db", w), false);
  assertEquals(isWithinResolved("C:\\proj", "C:\\other\\a.db", w), false);
  assertEquals(isWithinResolved("C:\\proj", "D:\\proj\\a.db", w), false);
  assertEquals(isWithinResolved("C:\\proj", "C:\\proj\\..foo.db", w), true);
  const p = path.posix;
  assertEquals(isWithinResolved("/proj", "/proj/db/a.db", p), true);
  assertEquals(isWithinResolved("/proj", "/proj2/a.db", p), false);
  assertEquals(isWithinResolved("/proj", "/other", p), false);
});
