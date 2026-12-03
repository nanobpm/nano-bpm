# Getting Started with Nano Workforce

**Nano Workforce** turns a durable BPMN process into an agent graph that drives
software delivery: it plans an issue, fans a fleet of coding agents out to
implement it, drives each pull request to review convergence, and merges —
escalating to a human when an agent is stuck or a round cap is hit.

This guide takes you from nothing to a running Workforce on your own machine,
then shows how to spread the worker fleet across a LAN, how to stay up to date,
and how to make the app your own.

## Prerequisites

- **Node.js 22.18+** on the machine that runs Nano.
- **A coding-agent CLI** on your `PATH` — the harness each worker runs to do the
  actual work. Any headless coding CLI works: GitHub Copilot CLI (`copilot`),
  Claude Code (`claude`), Pi, OpenCoder, Qwen, Kimi, or your own. You just point
  a worker at whichever command you have installed. This guide uses `copilot` as
  the example; substitute your own throughout.
- **Whatever credentials that agent needs.** Most coding CLIs need a signed-in
  session or an API key of their own — for the Copilot CLI example, either `gh`
  authenticated on the machine (`gh auth login`) or a `GITHUB_TOKEN` in the
  environment, so the agent can read issues and open, review, and merge pull
  requests. Set up your chosen agent per its own docs.

## Run it locally

The fastest path: engine, console, and worker fleet all on one box.

### 1. Install Nano

Install the Camunda 8 CLI and load the Nano plugin. The plugin fetches the
matching prebuilt Nano engine binary for your OS and architecture.

```bash
npm install @camunda8/cli -g
c8ctl load plugin c8ctl-plugin-nano
```

### 2. Start Nano

```bash
c8ctl nano start
```

This starts a single-node cluster on port `8080`. Open the web console at
<http://localhost:8080/console>.

> **Console access.** The console API (`/console/api/**`) and the app-view
> proxy (`/console/app-view/**`) serve the **local operator only**; remote
> callers get `403`. Webhook ingresses stay open to external producers: the
> console's `/console/api/projects/{name}/hooks/{id}` and an app's own
> `/console/app-view/{name}/…/api/hooks/{id}` (the app authenticates it).
> A request carrying a forwarding header (`X-Forwarded-*`, `Forwarded`,
> `X-Real-IP`) is never treated as local, so if you put a **same-host reverse
> proxy** (`tailscale serve`, nginx) in front of the console, list its address
> in `NANOBPM_TRUSTED_PROXIES` (comma-separated IPs, e.g. `127.0.0.1,::1`).
> To open the console to remote peers entirely, set `NANOBPM_CONSOLE_REMOTE=on`.
>
> `NANOBPM_TRUSTED_PROXIES` only relaxes the console's local-operator check.
> The gateway's outer authentication layer still treats every forwarded
> request as remote, so a proxied request needs a bearer token too: set
> `NANOBPM_API_TOKEN` and have the proxy send `Authorization: Bearer <token>`
> on forwarded requests (otherwise the gateway answers `401`). Users reaching
> the console from another machine through the proxy also need
> `NANOBPM_CONSOLE_REMOTE=on`.
>
> **Network exposure.** The gateway listens on loopback (`127.0.0.1`) by
> default. To listen on another address (`--listen-all`, `--listen <ip>` or
> `NANOBPM_LISTEN`) you must also set `NANOBPM_API_TOKEN` (at least 32
> characters, e.g. `openssl rand -hex 32`); the gateway refuses to start
> otherwise. Every request that does not come straight from a loopback peer
> must then send `Authorization: Bearer <token>`, except `/health` and the
> webhook ingresses (they carry their own secret). Cluster members share the
> token and send it to each other.
> A loopback request is only exempt when its `Host` names loopback
> (`localhost`, `127.0.0.1`, `[::1]`), which stops DNS-rebinding pages; list
> any other local host name you use in `NANOBPM_ALLOWED_HOSTS`
> (comma-separated, e.g. `nano.internal`).
>
> **Webhook exemptions: trust boundaries.** The two webhook ingresses are the
> only console paths exempt from the local-operator check and the bearer token.
> The exemption is safe because:
>
> 1. **Each exempt route authenticates its caller itself, and fails closed.**
>    The console ingress requires the trigger's own secret (`X-Webhook-Token`
>    or `Authorization: Bearer <secret>`, compared in constant time). A
>    `webhook` trigger without `auth`, or whose `env:NANO_WEBHOOK_…` secret is
>    unset, refuses every event. An app's `…/api/hooks/{id}` route must be
>    authenticated by the app, and that authentication must fail closed even
>    for loopback connections: the proxy connects to the app from `127.0.0.1`
>    and marks the request `x-nanobpm-proxied`, but the marker is advisory, not
>    enforced. An app that ignores it and trusts loopback callers would accept
>    unauthenticated external webhooks.
> 2. **Forwarded headers cannot widen the exemption.** The exemption depends on
>    the request path only, never on `X-Forwarded-*`, `Forwarded`,
>    `X-Real-IP`, `X-Original-URL` or similar. A path with a dot segment
>    (`..`, `.`), a percent-escape or a backslash is never exempt, so a reverse
>    proxy that normalizes paths differently cannot map an exempt-looking path
>    onto another route. Forwarding headers only ever make a request *less*
>    trusted.
> 3. **In a multi-node cluster, a forwarded webhook keeps its verification.**
>    The node that receives the webhook checks the trigger secret before it
>    persists the event; only then does the resulting engine command go to the
>    partition leader. Neither the cluster secret (`x-nano-cluster-secret`),
>    nor the API token, nor the proxied marker stands in for the trigger
>    secret. A webhook relayed through a load balancer or another node must
>    still carry its own secret.

### 3. Install the Nano Workforce extension

In the console, open the **Extensions** tab (the marketplace), find **Nano
Workforce**, and select **Install**. The console fetches the pack and adds its
element template, configuration metadata, and worker code to your workspace.

### 4. Create a project from the Nano Workforce template

Open the **New Project** picker and choose the **Nano Workforce** template.
Because Nano Workforce ships as an *example* extension, selecting it **copies the
whole app into a new project you own** — BPMN models, worker code, prompts, and
`nano.app.json` — ready to run and to modify.

### 5. Start Nano Workforce and open its UI

From the console, **start** the Nano Workforce project. The console runs its
toolchain and the app comes up on its own port; open its UI to see the Workforce
dashboard (epics, features, and the live agent cockpit). It will be empty until
you enrol workers and submit work.

### 6. Enrol a worker

A *hire* is a persisted agent profile — a name, a rank, and the CLI command each
job runs. Hire one worker backed by your coding-agent CLI:

```bash
c8ctl nano hire --name copilot --rank senior --command copilot --arg --allow-all
```

Here `--command copilot` is the coding-agent CLI from the prerequisites (swap in
`claude`, `pi`, or whatever you installed); `--name` is how you refer to the
profile from now on. Each `--arg` passes one token straight through to that CLI —
`--arg --allow-all` starts the Copilot CLI with tool execution enabled, which a
worker needs to actually run commands. Use the equivalent switch for your own
harness (or `--env KEY=VALUE` to persist a startup env var such as
`COPILOT_ENABLE_ALL_TOOLS=1`).

### 7. Start the supervisor

The supervisor is a detached manager that runs and restarts your worker fleet
from one terminal:

```bash
c8ctl nano supervisor start
```

### 8. Run three worker instances

Add three instances of the `copilot` profile you just hired in **auto** mode —
`--auto` is
zero-config job detection: each worker reads the deployed agent job types
straight from the engine and serves them, with no wiring.

```bash
c8ctl nano supervisor add copilot --instances 3 --auto
```

Check the fleet at any time:

```bash
c8ctl nano supervisor status
```

Your three workers should appear live on the Workforce UI's agent cockpit
(presence, and — for roles hired with `--terminal pty` — streamed terminals).

### 9. Submit a PR for convergence

From the Nano Workforce UI, start a **convergence run** against a pull request
(or seed an epic and let the graph open the PRs for you). The supervised workers
pick up the jobs, drive the PR to review convergence round by round, and merge on
success — escalating to you if an agent stalls or hits the round cap.

That is the full local loop: **install → start → extend → hire → supervise →
converge.**

## Run the workers on another box

For real throughput you run the workers on separate machines on the same trusted
LAN, all pointed at one Nano box. Nothing here needs a shared secret — the engine,
the capability hooks, and the agentic visibility channel are all open on the
trusted LAN by default.

### On the Nano box

1. In the project's configuration (the Studio project settings for the Nano
   Workforce app), set **`NANO_WORKFORCE_BASE_URL`** to the box's LAN address —
   for example `http://192.168.1.10:3000`. This is the base URL baked into each
   agent's capability-hook URLs, so it must resolve from the *worker* boxes, not
   `localhost`.
2. Make sure the app binds to all interfaces so off-box workers can reach it —
   `nano.app.json` ships `"network": { "bind": "all" }` by default.
3. **Start** Nano Workforce.

> The `NANO_WORKFORCE_BASE_URL` is captured when an instance is seeded and baked
> into each agent's prompt, so changing it later does not heal already-running
> instances — re-seed them to pick up a new base. See the Nano Workforce README's
> *Fleet networking* section for the console-reverse-proxy alternative.

### On each worker box

1. **Install Nano** exactly as in step 1 above (`@camunda8/cli` + the plugin).
2. **Create a c8ctl profile for the Nano server and select it**, so the workers
   talk to the remote engine instead of a local one:

   ```bash
   c8ctl add profile nano --baseUrl=http://192.168.1.10:8080
   c8ctl use profile nano
   ```

3. **Enrol workers** and **start the supervisor** exactly as in steps 6–8:

   ```bash
   c8ctl nano hire --name copilot --rank senior --command copilot --arg --allow-all
   c8ctl nano supervisor start
   c8ctl nano supervisor add copilot --instances 3 --auto
   ```

The workers pull jobs from the remote engine, `curl` their capability hooks at
`NANO_WORKFORCE_BASE_URL`, and appear live on the Nano box's Workforce UI. Repeat
on as many boxes as you like.

## Updating Nano Workforce

Nano Workforce is published as a versioned package, so updates arrive through the
same marketplace you installed it from. Updating is two steps — refresh the
extension, then apply it to your project:

1. **Update the extension.** In the console's **Extensions** tab, a newer version
   shows an **Update** action — select it to pull the new pack.
2. **Update your project in place.** Updating the extension refreshes the
   installed pack, not the project you created from it, so apply the update to the
   project as a second step. Your project's **configuration is preserved** across
   an in-place update — on a deployed box where you only change config (env
   pointers, `NANO_WORKFORCE_BASE_URL`, ports) and never touch the code, this just
   brings the app code up to date and keeps your settings. If you *have* edited
   the project's code, an in-place update can conflict with your changes — see
   *Making Nano Workforce your own* below for how to keep a clean, updatable
   project alongside your customised one.
3. **Restart Nano Workforce** so the running app and its workers pick up the new
   code.

## Making Nano Workforce your own

When you create a project from the Nano Workforce template, the console **copies
the whole app directory** into a new project under your workspace. From that
moment the project is *yours*: a normal directory of files — BPMN models, the
worker code under `workers/`, prompts and forms under `resources/`, and
`nano.app.json` — that you can edit freely and keep under version control.

A copy is a snapshot, not a live link. **Changing configuration** — env pointers,
`NANO_WORKFORCE_BASE_URL`, ports, which workers you hire — does *not* count as
editing the app, so a config-only project updates cleanly in place (see
*Updating Nano Workforce*). **Editing the code** is what diverges a project from
the template and can make a later in-place update conflict, so a good pattern is
to keep **two projects**:

- **A vanilla project** whose code you leave untouched (config-only). It always
  tracks the published template, updates in place cleanly every release, and
  gives you a clean baseline to diff your customised one against.
- **A customised project** where you make it your own — tune the agent prompts,
  swap models or ranks, adjust the BPMN convergence graph, or add your own
  worker capabilities. Manage its updates deliberately (merge the new template in,
  or re-create and re-apply your changes).

If you'd rather manage the app in your own repository, **fork it** and point Nano
at your fork directly: because an example is just an app directory, you can work
against your fork on the filesystem as the project's app directory, or publish it
as your own community extension (any pack carrying the `nano-ide-ext` keyword is
installable). See the [Extensions guide](/docs/extensions) for the pack layout,
the `nano-ide.ext.json` manifest, and publishing.
