# SQLite datasource path containment

A SQLite datasource's `url` in `nano.app.json` (`data.sources.<name>.url`)
names the database file. Relative paths resolve against the project root (the
directory holding `nano.app.json`).

## Legacy mode (default)

Every url form accepted before stays accepted: `file:./app.db`,
`file:/abs/path.db`, `file:../shared/app.db`, and paths through symlinked
directories. Projects that keep a shared database outside the project
directory keep working unchanged.

## Contained mode (opt-in, issue https://github.com/nanobpm/nano-bpm/issues/2369)

Contained mode requires the database file to live inside the project
directory. Turn it on for one project in its manifest:

```json
{
  "data": {
    "sqliteContained": true,
    "default": "app",
    "sources": { "app": { "driver": "sqlite", "url": "file:./app.db" } }
  }
}
```

or for every project the runtime opens, with the environment variable
`NANOBPM_SQLITE_CONTAINED=1` (`true`, `yes` and `on` also work).

In contained mode, opening the datasource fails with an error that names the
url, the reason and the project directory when the url:

- is an absolute path (`file:/var/db/app.db`);
- has a `..` segment (`file:../shared/app.db`, `file:./db/../x.db`);
- resolves through a symlink to a location outside the project. The check
  resolves the deepest existing ancestor of the target, as the console's
  `safe_project_path` does, so a database not yet created under a symlinked
  directory is refused too.

`:memory:` databases are always allowed.

To migrate a project to contained mode, move the database file under the
project directory and point `url` at it with a relative path. Contained mode
may become the default in a later major release, once migration guidance
exists.

An Urban project in contained mode always uses the console's embedded data
gateway, which enforces containment, and never delegates to the toolkit's
`urban data --serve` (which does not enforce it).

**Scope: the console runtime only.** Containment is enforced where the console
opens a datasource (its embedded data gateway and data SDK). The Urban
toolkit's own entry points, such as `urban run` and `urban data --serve`,
resolve datasource urls with their own resolver, which reads neither
`data.sqliteContained` nor `NANOBPM_SQLITE_CONTAINED`. A project run through
the toolkit directly is not contained. Do not rely on contained mode as a
sandbox for code launched outside the console.

Containment covers sqlite sources only. An op on a non-sqlite source
(Postgres, etc.) routes exactly as in legacy mode (the toolkit, unchanged). An
op whose sources mix sqlite and non-sqlite drivers (`domaintypes`, which spans
every declared source) is refused with an error naming the op and each source
with its driver (`contained_op_decision`). See `data_gateway_path` in
`server/crates/nano-server-console/src/projects.rs`.

The implementation is `sqlitePath` / `sqliteContainedRequested` in
`server/crates/nano-server-console/src/data_sdk.ts`.
