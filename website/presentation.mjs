import {readFileSync} from 'node:fs';
import {join,dirname} from 'node:path';
import {fileURLToPath} from 'node:url';
import {esc} from './escape.mjs';
import {landscapeTableHtml,landscapeTones} from './landscape.mjs';
import { loadVideos, videosSectionHtml } from "./videos.mjs";

import { nageFacts } from "./nage-facts.mjs";
import { diagramThumbSvg } from "./bpmn-thumb.mjs";
import { DEMO_FLOWS } from "./demo-flows.mjs";
import { DOCS_ROUTE as NANO_CODER_DOCS_ROUTE } from "./nano-coder-docs.mjs";


const here = process.env.NANO_SITE_ROOT || dirname(fileURLToPath(import.meta.url));
const NANO_SERVER_REPO = 'https://github.com/nanobpm/nano-bpm';
const { docsPresent, whitepaperPresent, nanoCoderDocsVersion } = JSON.parse(process.env.NANO_SITE_FLAGS || '{}');
function view(title, body) { return {title, body}; }
export {siteNav, whitepaperPresent, homeExtras, distributedHtml, installCopyScript, agentGraphHtml, architectureHtml, nanoCoderHtml, blogIndexHtml, blogPosts, blogPostHtml, nanoCoderFacts};
// Official language logos (devicon originals) for the Polyglot section. Read from
// website/logos/*.svg at build time and inlined, so the page stays zero-dependency
// and renders offline (no external icon CDN). Rust's mark is monochrome and given
// a light root fill in the source SVG so it reads on the dark band. Devicon has no
// D mark, so d.svg is the official 2015 logo from dlang/dlang.org (BSL-1.0),
// optimised with svgo and its gradient ids prefixed `dlang__` so they can't
// collide with another inlined SVG on the page.
function langChips() {
  const langs = [
    ["typescript", "TypeScript"],
    ["java", "Java"],
    ["rust", "Rust"],
    ["python", "Python"],
    ["csharp", "C#"],
    ["go", "Go"],
    ["php", "PHP"],
    ["d", "D"],
  ];
  return langs
    .map(([id, label]) => {
      const svg = readFileSync(join(here, "logos", `${id}.svg`), "utf8")
        .trim()
        .replace(/^<svg /, '<svg aria-hidden="true" focusable="false" ');
      return `      <span class="lang lang-${id}">${svg}${label}</span>`;
    })
    .join("\n");
}

/**
 * Extract a `//#region NAME … //#endregion NAME` block from a source file,
 * stripping the marker lines and any common leading indentation. Used to render
 * real, type-checked snippets on the site verbatim (see website/snippets/), so
 * the marketing code can never drift from the API it demonstrates.
 *
 * Blank lines immediately adjacent to the markers are dropped (they're just
 * breathing room around the region tags), but every code line is kept
 * byte-for-byte after de-indentation — so what's rendered is exactly what CI
 * type-checks.
 */
function readSnippetRegion(relPath, region) {
  const src = readFileSync(join(here, relPath), "utf8");
  const lines = src.split("\n");
  const start = lines.findIndex((l) => l.trim() === `//#region ${region}`);
  const end = lines.findIndex((l, i) => i > start && l.trim() === `//#endregion ${region}`);
  if (start === -1 || end === -1 || end <= start) {
    throw new Error(`snippet region "${region}" not found in ${relPath}`);
  }
  const body = lines.slice(start + 1, end);
  const indent = Math.min(
    ...body.filter((l) => l.trim() !== "").map((l) => l.match(/^ */)[0].length),
  );
  const out = body.map((l) => l.slice(indent));
  while (out.length && out[0].trim() === "") out.shift();
  while (out.length && out[out.length - 1].trim() === "") out.pop();
  return out.join("\n");
}

// Wires every installCommand() copy button on a page to the shipped handler.
function installCopyScript() {
  return `<script type="module">
import { bindInstallCopy } from "/install-copy.mjs";
bindInstallCopy(document, navigator.clipboard);
</script>`;
}

// `prompt: false` drops the "$ " shell prompt, for commands typed into an agent
// (Claude Code's /plugin commands) rather than a shell.
function installCommand(label, cmd = "curl -fsSL https://nanobpm.io/install.sh | sh", { prompt = true } = {}) {
  return `<div class="install-copy" data-install-copy>
    <div class="install install-command${prompt ? "" : " noprompt"}" role="group" aria-label="${esc(label)}">
      <code>${esc(cmd)}</code>
      <button type="button" class="install-copy-button" aria-label="Copy install command" title="Copy install command" hidden>
        <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" aria-hidden="true" focusable="false">
          <rect x="8" y="8" width="12" height="12" rx="2"/>
          <path d="M16 8V5a2 2 0 0 0-2-2H5a2 2 0 0 0-2 2v9a2 2 0 0 0 2 2h3"/>
        </svg>
      </button>
    </div>
    <p class="install-copy-status" role="status"></p>
  </div>`;
}

// The host install tabs under the hero. Tabs come from nageFacts().hosts (tested
// hosts only); untested hosts render as an "also works with" line, so the site
// never claims more than we have verified.
/**
 * The home page's flow examples (website/demo-flows.mjs), "See it in action": a
 * card per example (a thumbnail drawn from the compiled BPMN the demo runs, the
 * label and the short caption). Selecting a card shows what the flow does, then a
 * switcher between its code (the snippet's `flow` region, verbatim) and the same
 * flow executing live in the browser demo (/demo/?embed=1&scenario=<id>, whose
 * BPMN is compiled from that snippet).
 */
function flowExamples() {
  const tab = (id, panel, label, on, cls = "tab") =>
    `<button class="${cls}" role="tab" id="${id}" aria-controls="${panel}" aria-selected="${on}" tabindex="${on ? 0 : -1}">${label}</button>`;
  const cards = DEMO_FLOWS.map((f, i) =>
    tab(
      `tab-ex-${f.id}`,
      `panel-ex-${f.id}`,
      `${diagramThumbSvg(readFileSync(join(here, "demo", "src", `${f.id}.bpmn`), "utf8"))}
      <span class="example-card-text"><b>${esc(f.label)}</b><span>${esc(f.caption)}</span></span>`,
      i === 0,
      "example-card",
    ),
  );
  const examples = DEMO_FLOWS.map((f, i) => {
    const x = `ex-${f.id}`;
    return `  <div class="tabpanel example" id="panel-${x}" role="tabpanel" aria-labelledby="tab-${x}"${i === 0 ? "" : " hidden"}>
    <h4 class="example-title">${esc(f.label)}</h4>
    <p class="example-summary">${f.summary}</p>
    <div class="tablist view-switch" role="tablist" aria-label="${esc(f.label)}: view">
      ${tab(`tab-${x}-code`, `panel-${x}-code`, "{ } The code", true)}
      ${tab(`tab-${x}-run`, `panel-${x}-run`, "▶ The running model", false)}
    </div>
    <div class="tabpanel" id="panel-${x}-code" role="tabpanel" aria-labelledby="tab-${x}-code">
      <figure class="code pop">
        <figcaption>${esc(f.caption)}</figcaption>
        <pre><code>${highlightTs(readSnippetRegion(`snippets/${f.snippet}`, "flow"))}</code></pre>
      </figure>
    </div>
    <div class="tabpanel" id="panel-${x}-run" role="tabpanel" aria-labelledby="tab-${x}-run" hidden>
      <iframe class="demo-frame" title="${esc(f.label)}: the flow executing live on the wasm engine"
        data-src="/demo/?embed=1&amp;scenario=${f.id}" loading="lazy" allow="fullscreen" allowfullscreen></iframe>
      <p class="tab-note">This flow, compiled to BPMN and running on the same WebAssembly engine
      ${esc(nageFacts().name)} runs, here in your browser. Agents and people are scripted; the engine is real.
      <a href="/demo/?scenario=${f.id}">Open it full-page →</a></p>
    </div>
  </div>`;
  });
  return `  <h3 class="examples-title">See it in action</h3>
  <div class="example-cards" role="tablist" aria-label="Example flow">
    ${cards.join("\n    ")}
  </div>
${examples.join("\n")}
  <p class="code-note">Ask your agent to write one: it reads the flow guide, then saves, checks
  and deploys the flow in one step. Or start one from the <code>/flows</code> pane.</p>`;
}

function nageInstallTabs() {
  const F = nageFacts();
  const tested = F.hosts.filter((h) => h.tested);
  const untested = F.hosts.filter((h) => !h.tested);
  const tabs = tested
    .map(
      (h, i) =>
        `    <button class="tab" role="tab" id="tab-host-${h.id}" aria-controls="panel-host-${h.id}" aria-selected="${i === 0}" tabindex="${i === 0 ? 0 : -1}">${esc(h.label)}</button>`,
    )
    .join("\n");
  const panels = tested
    .map((h, i) => {
      // One copy control per command (step-numbered when a host needs several).
      const cmds = h.commands
        .map((c, n) =>
          installCommand(
            h.commands.length === 1 ? `Install for ${h.label}` : `Install for ${h.label}, step ${n + 1}`,
            c,
            { prompt: h.prompt },
          ),
        )
        .join("\n    ");
      return `  <div class="tabpanel" id="panel-host-${h.id}" role="tabpanel" aria-labelledby="tab-host-${h.id}"${i === 0 ? "" : " hidden"}>
    ${cmds}
    <p class="install-note">${h.note}</p>
  </div>`;
    })
    .join("\n");
  const also = untested.length
    ? `<p class="install-note">Also works with ${untested
        .map((h) => `${esc(h.label)} (<code>${esc(h.commands[0].replace(`npx -y ${F.pkg} `, "nage "))}</code>)`)
        .join(" and ")}: not yet tested by us. Needs ${esc(F.node)}.</p>`
    : `<p class="install-note">Needs ${esc(F.node)}.</p>`;
  return `<div class="host-tabs" id="install">
  <div class="tablist" role="tablist" aria-label="Install for">
${tabs}
  </div>
${panels}
  ${also}
</div>`;
}

function homeExtras() {
  // Old published fragment links still land on the corresponding product section.
  return `<div class="band wrap">
${videosSectionHtml(loadVideos(join(here, "data", "videos.json")))}
</div>

<script>
function followProductLink() {
  const hash = location.hash;
  if (/^#(install|flows|compare|tab-.+|panel-.+)$/.test(hash)) location.replace('/agent-graph-engine/' + hash);
  if (/^#(distributed|post-quantum)$/.test(hash)) location.replace('/workforce/' + hash);
  if (hash === '#nano-coder') location.replace('/nano-coder/');
}
addEventListener('hashchange', followProductLink);
followProductLink();
</script>`;
}

function distributedHtml() {
  return `<section class="band backbone" id="distributed">
  <div class="wrap">
    <h2>Prefer the command line?</h2>
    <p class="raad-sub">The Nano server runs the engine
    standalone: it orchestrates agents across many machines, and runs as a cluster when it has to stay
    up. Nano Workforce runs on it and adds PR review loops, time limits and escalations. The server
    speaks the Camunda 8 REST API, so you can connect existing clients. Check the operations your application needs.</p>
    <p class="pq-callout" id="post-quantum"><span class="pq-badge">Post-quantum encrypted</span>
    TLS connections the Nano server makes or serves itself (cluster peers, the Raft uplink,
    outbound HTTPS, and worker traffic once you turn on native TLS for the public port) prefer hybrid X25519 + ML-KEM-768 key exchange by default, so traffic
    with a hybrid-capable peer can't be decrypted later by a quantum computer. By default a
    classical-only peer still connects with a classical key exchange; set
    <code>NANOBPMN_TLS_PQ=require</code> to refuse that fallback. Cluster peers can also opt in to
    authenticating each other with post-quantum ML-DSA-65 signatures
    (<code>NANOBPMN_CLUSTER_TLS_SIG=mldsa65</code>); the public API listener stays classical.
    <a href="${NANO_SERVER_REPO}#tls-and-post-quantum-key-exchange">How it works →</a></p>
    ${installCommand("Install a Nano Workforce")}
    <p class="install-note center">Installs the CLI, hires your coding agents, and brings up a Nano
    engine, a workforce and the app.${docsPresent ? ' Prefer to do it by hand? <a href="/docs/get-started-with-c8ctl">Manual setup →</a>' : ''}</p>
    <div class="provs langs" aria-label="Camunda 8 SDK languages">
${langChips()}
    </div>
    <div class="cta spaced">
      <a class="btn ghost" href="/architecture/">How the stack fits together →</a>
    </div>
  </div>
</section>`;
}

function agentGraphHtml() {
  // The flow example renders the `flow` region of website/snippets/nage-review.ts
  // VERBATIM: a real, compilable Nano Agent Graph Engine flow type-checked against
  // the published @nanobpm/nano-agent-graph-engine in CI ("website snippet
  // (typecheck)" job), so the landing example can never drift from the real API.
  const F = nageFacts();

  const body = `

<section class="hero">
  <p class="eyebrow"><span class="arp">Advanced Research Prototype</span></p>
  <h1>${esc(F.name)}<br><span class="hl-sub">Agent graphs inside Claude and OpenCode.</span></h1>
  <p class="subhead">Run an agent fleet on your laptop, with one plugin.</p>
  <p class="lede">(Get an agent to) write a flow in TypeScript. It fans out headless agents, runs real code, waits
  for you or a timer, and keeps going after the chat ends. Every flow compiles to a BPMN diagram
  that you can watch run.</p>
${nageInstallTabs()}
  <div class="cta">
    <a class="btn primary" href="#flows">See a flow ↓</a>
    <a class="btn ghost" href="/demo/">Open the browser demo →</a>
  </div>
</section>

<section class="band problem">
  <div class="wrap">
    <h2>Reasoning is an LLM concern. Durability isn't.</h2>
    <p>A primary agent orchestrating subagents is a good pattern: reasoning about what to run
    next is exactly what an LLM is for. But <em>holding</em> the plan and the run state
    <b>in context</b> is not. That's durable state living in the most volatile, most expensive place
    you have: one compaction and the plan is gone; close the chat and the run dies, the tokens
    re-spent. And every token spent bookkeeping <em>what's done, what's blocked, what's next</em> is
    a token not spent on the code. ${esc(F.name)} takes the orchestration out of context and into
    a durable engine on your machine. The agent designs the graph; the engine runs it.</p>
  </div>
</section>

<section id="flows" class="demo-tabs wrap">
  <h2 class="tabs-title">Orchestrate <span class="grad">scripts, agents, people, and time.</span></h2>
  <p class="tabs-sub">Loops, switches, branches and parallel steps, in plain TypeScript with <code>defineFlow</code>.</p>
  <div class="caps">
    <article><h3>Scripts</h3><p><code>w.run</code> with Node code and <code>sh()</code>, in your project.</p></article>
    <article><h3>Headless agents</h3><p><code>w.task</code> runs a prompt on the agent CLI you bring: Claude Code, Copilot, Qwen Code, Kimi, OpenCode, nano-coder, or any ACP agent.</p></article>
    <article><h3>Your live session</h3><p>Hand a step to the Claude or OpenCode session you're chatting in.</p></article>
    <article><h3>People</h3><p><code>w.human</code> asks you with a form, in the chat, the <code>/flows</code> pane or the explorer.</p></article>
    <article><h3>Time and events</h3><p><code>w.timer</code> and <code>w.signal</code>: wait an hour, or for a webhook.</p></article>
  </div>
${flowExamples()}
</section>

<section class="band backbone" id="agentic-delivery">
  <div class="wrap">
    <p class="eyebrow">Agentic software delivery</p>
    <h2>Your agents plan the work.<br><span class="grad">Nano makes sure it ships.</span></h2>
    <p class="raad-sub">Agents are good at one task. Real delivery is a sequence: <em>fix these two
    issues in these components; once both have merged and published, integrate them into the app;
    when that ships, run the performance regression test on GCP.</em> That plan outlives any chat
    session. So the agent writes it as a flow, and the engine holds it: across repos, machines and
    days, waiting on merges and releases, and calling you when it's stuck.
    (<a href="#tab-ex-ship">See that exact plan above</a>, as code and running.)</p>
    <div class="caps">
      <article><h3>Plans, not prompts</h3><p>The order of work, what runs in parallel and what waits
      for what is a graph the engine executes. It isn't instructions an agent has to remember.</p></article>
      <article><h3>Waits on the real world</h3><p>A step waits for a PR to merge or a package to
      publish, for minutes or over a weekend. Restarts don't lose it.</p></article>
      <article><h3>People in the loop</h3><p>A failed check, a regression or a judgement call
      becomes a task for a person. The answer goes back into the plan.</p></article>
      <article><h3>Watch it run</h3><p>Every plan is a BPMN diagram. See where each piece of work
      is, what it's waiting on, and what every agent did.</p></article>
    </div>
    <p class="raad-sub"><b>Nano ships itself this way.</b> Nano's own milestones run as delivery
    graphs on <a href="https://github.com/nanobpm/nano-workforce">Nano Workforce</a>: agents
    implement issues across our repos, adversarial reviewers converge each PR, and the release
    graph publishes the server, the WebAssembly engine and their downstream packages in order.
    Nano Workforce is open source. It adds PR review loops, time limits and escalations on top of the
    Nano server.</p>
    <div class="cta spaced">
      <a class="btn primary" href="https://github.com/nanobpm/nano-workforce">Nano Workforce on GitHub →</a>
      <a class="btn ghost" href="/demo/?scenario=ship">Watch the plan run →</a>
    </div>
  </div>
</section>

<section class="how wrap">
  <h2>Right where you work.</h2>
  <p class="how-sub">No new app to learn. The engine shows up inside Claude Code, Claude Desktop and OpenCode.</p>
  <ol class="steps">
    <li><span>1</span><div><b>A band above the prompt.</b> <code>⚙ Agent Graph · 2 flows running · 1 task
      waiting for you</code>, while anything is going on.</div></li>
    <li><span>2</span><div><b>The <code>/flows</code> pane.</b> Answer forms, start flows, retry or cancel
      runs, or ask Claude to fix an incident, without leaving the session.</div></li>
    <li><span>3</span><div><b>The explorer.</b> Live diagrams with token counts, variables, jobs and a
      step-by-step trace: in your browser, or inline in Claude Desktop's chat.</div></li>
    <li><span>4</span><div><b>It wakes the agent.</b> When a flow hands work to your session, the
      agent picks it up. When a flow needs you, you get a notification.</div></li>
  </ol>
</section>

<section class="pillars wrap">
  <article>
    <h3>Durable by default</h3>
    <p>State is an event log on disk. Close the chat, restart the laptop: runs resume where they
    left off, and jobs that were mid-run are handed back out.</p>
    <p class="proof">Tested by killing the engine mid-flow.</p>
  </article>
  <article>
    <h3>A fleet on your laptop</h3>
    <p>Fan out with <code>w.parallel</code> and <code>w.forEach</code>. Each agent step is its own
    durable subagent, with its own context, tools and cost line. The engine joins the branches.</p>
    <p class="proof">Retry one branch without losing the others.</p>
  </article>
  <article>
    <h3>One engine, every project</h3>
    <p>One engine per user. Each project keeps its flows in <code>flows/</code>; a global library is
    offered everywhere. Nothing is written into your repos.</p>
    <p class="proof">See work waiting in every project, in one place.</p>
  </article>
</section>

<section class="band providers">
  <div class="wrap">
    <h2>Bring your own agents. <span class="grad">Mix frontier with local.</span></h2>
    <p>A flow names a rank and a task, never a CLI. You choose which agent CLI and model serve each
    step, so the expensive steps can go to a frontier model and the rest stay local and free.</p>
  </div>
</section>

<section class="band problem coder" id="nano-coder">
  <div class="wrap">
    <p class="eyebrow"><code>@nanobpm/nano-coder</code></p>
    <h2>Your fleet's workers, at ${esc(nanoCoderFacts().rss)} each.</h2>
    <p><b>Bring your own agent CLI.</b> Agent steps run on the CLI you already use: Claude Code,
    Copilot, Qwen Code, Kimi, OpenCode, or anything else that speaks ACP. Choose one per flow, per
    step, or per run.</p>
    <p>We run nano-coder because it is optimised for size. It is a coding agent written in ${esc(nanoCoderFacts().language)}, built to be the
    worker your graphs fan out. Node-based agent CLIs take ${esc(nanoCoderFacts().nodeRss)} apiece;
    nano-coder takes ${esc(nanoCoderFacts().rssQualified)}, so a laptop runs a fleet instead of a handful.
    Interactive in your terminal, or headless over ACP as a flow's agent step.</p>
    ${installCommand("Install nano-coder with npm", nanoCoderFacts().install)}
    ${installCommand("Install nano-coder with Homebrew", nanoCoderFacts().brew)}
    <p><a href="/nano-coder/">Meet nano-coder →</a> · <a href="/blog/a-6mb-coding-agent/">Why the worker's size matters →</a></p>
  </div>
</section>

<div class="cta"><a href="/workforce/">Run a distributed workforce →</a></div>

${compareHtml()}

<footer class="site-foot wrap">
  <p><a href="${F.repo}">${esc(F.name)} on GitHub</a> · <a href="https://github.com/nanobpm">All Nano repos</a> · <a href="/architecture/">Architecture</a> · <a href="/#videos">Videos</a>${whitepaperPresent ? ' · <a href="/whitepaper/">Whitepaper</a>' : ""}${docsPresent ? ' · <a href="/docs/">Documentation</a>' : ""} · <a href="/schemas/">Published schemas</a></p>
  <p class="muted">Nano is an Advanced Research Prototype. Nano Agent Graph Engine is Apache-2.0; the Nano server is free for personal or evaluation use.</p>
</footer>

<script>
// Accessible tabs: every [role=tablist] drives the tabpanels its tabs control
// (the host install tabs and the flow / live-run tabs). Lazy-loads a panel's
// iframe (data-src -> src) only when it is first selected, so the home page
// never eagerly loads /demo/ (keeps first paint light).
(function () {
  Array.prototype.forEach.call(document.querySelectorAll('[role="tablist"]'), function (list) {
    var tabs = Array.prototype.slice.call(list.querySelectorAll('[role="tab"]'));
    function select(tab) {
      tabs.forEach(function (t) {
        var on = t === tab;
        t.setAttribute("aria-selected", on ? "true" : "false");
        t.tabIndex = on ? 0 : -1;
        var panel = document.getElementById(t.getAttribute("aria-controls"));
        if (panel) panel.hidden = !on;
      });
      var panel = document.getElementById(tab.getAttribute("aria-controls"));
      if (panel) {
        // Only the selected panel's OWN iframes: one nested in a still-hidden
        // descendant tabpanel (an example card's Running model tab while its
        // Code tab is selected) must not start a demo nobody can see.
        Array.prototype.forEach.call(panel.querySelectorAll("iframe[data-src]"), function (frame) {
          if (frame.closest('[role="tabpanel"]') !== panel) return;
          frame.setAttribute("src", frame.getAttribute("data-src"));
          frame.removeAttribute("data-src");
        });
      }
    }
    tabs.forEach(function (tab, i) {
      tab.addEventListener("click", function () { select(tab); });
      tab.addEventListener("keydown", function (e) {
        if (e.key === "ArrowRight" || e.key === "ArrowLeft") {
          e.preventDefault();
          var n = e.key === "ArrowRight" ? (i + 1) % tabs.length : (i - 1 + tabs.length) % tabs.length;
          tabs[n].focus(); select(tabs[n]);
        }
      });
    });
  });
  // A link to a tab (#tab-ex-ship) selects it, then scrolls it into view.
  function openHashTab() {
    var id = location.hash.slice(1);
    var tab = id && document.getElementById(id);
    if (tab && tab.getAttribute("role") === "tab") { tab.click(); tab.scrollIntoView({ block: "center" }); }
  }
  window.addEventListener("hashchange", openHashTab);
  // Following the same tab link twice leaves the hash unchanged, so no
  // hashchange fires; handle every in-page tab-link click directly.
  document.addEventListener("click", function (e) {
    var a = e.target.closest && e.target.closest('a[href^="#"]');
    if (!a || a.getAttribute("href").slice(1) !== location.hash.slice(1)) return;
    e.preventDefault();
    openHashTab();
  });
  openHashTab();
})();
</script>
${installCopyScript()}`;

  return view(`nanobpm.io — ${F.name}: agent graphs inside Claude and OpenCode`, body);
}

// A landscape comparison grid, rendered from a single source of truth so the
// header set and every row stay aligned. Nano Agent Graph Engine is the first
// product column and is visually highlighted (`col-nano`) — the column each peer
// is read against; Nano Workforce follows it as the distributed option. Cells carry an optional tone (`yes` / `partial` / `no`) that decorates
// them with a ✓ / ~ / — marker; plain cells are descriptive. Every claim traces
// to the tool's own docs (the nano-agent-graph-engine README, onorca.dev,
// herdr.dev, code.claude.com/docs) and is
// kept deliberately fair — these tools solve overlapping-but-distinct problems.
function compareHtml() {
  // Product columns, in render order. NAGE first (highlighted), Nano Workforce
  // (the distributed option), then the peers.
  const cols = [
    { key: "nage", label: "Nano Agent Graph Engine", brand: true, highlight: true },
    { key: "nano", label: "Nano Workforce", brand: true },
    { key: "orca", label: "Orca" },
    { key: "herdr", label: "Herdr" },
    { key: "claude", label: "Claude Dynamic Workflows" },
  ];

  // Rows, in render order. Each cell is `[value]` (plain, descriptive) or
  // `[value, tone]` where tone ∈ {yes, partial, no}. Order matches `cols`.
  const rows = [
    {
      label: "What it is",
      cells: [
        ["Durable agent graphs in your agent"],
        ["Durable agent-workflow engine"],
        ["Desktop orchestrator IDE"],
        ["Terminal runtime for agents"],
        ["In-Claude subagent scripting"],
      ],
    },
    {
      label: "Orchestration lives in",
      cells: [
        ["The durable graph"],
        ["The durable graph"],
        ["You, in the GUI"],
        ["You / agents via socket"],
        ["The JavaScript the model writes"],
      ],
    },
    {
      label: "Authoring surface",
      cells: [
        ["TypeScript flows, drawn as BPMN"],
        ["Code-first & Model-first (BPMN)"],
        ["Manual, worktree GUI"],
        ["Interactive + socket API"],
        ["A script Claude writes"],
      ],
    },
    {
      label: "Survives crash / reboot",
      cells: [
        ["Event log on disk; runs resume", "yes"],
        ["Journal-backed step resume", "yes"],
        ["Scrollback only", "partial"],
        ["Terminals reattach", "partial"],
        ["Resumes in the session", "partial"],
      ],
    },
    {
      label: "Human approval steps",
      cells: [
        ["Forms in chat, pane or explorer", "yes"],
        ["First-class durable waits", "yes"],
        ["", "no"],
        ["Flags a blocked agent", "partial"],
        ["", "no"],
      ],
    },
    {
      label: "Agent harnesses",
      cells: [
        ["Claude, OpenCode, any ACP agent"],
        ["Provider-agnostic"],
        ["Codex, Claude, OpenCode, Pi"],
        ["Claude, Codex, Cursor, Grok…"],
        ["Claude only"],
      ],
    },
    {
      label: "Frontier + local models",
      cells: [
        ["Pick the CLI and model per step", "yes"],
        ["Mix both on one box", "yes"],
        ["Via the harness", "partial"],
        ["Via the harness", "partial"],
        ["Anthropic only", "no"],
      ],
    },
    {
      label: "Headless / server / CI",
      cells: [
        ["Local daemon; runs on after the chat", "partial"],
        ["Engine + Camunda 8 REST", "yes"],
        ["Desktop app", "no"],
        ["Background server", "partial"],
        ["Inside Claude Code", "partial"],
      ],
    },
    {
      label: "Distributed fleet",
      cells: [
        ["A fleet on one laptop", "partial"],
        ["Any mix of hardware, local to fleet", "yes"],
        ["One desktop (+ SSH box)", "partial"],
        ["One host, reattach over SSH", "partial"],
        ["Single machine", "no"],
      ],
    },
    {
      label: "Footprint",
      cells: [
        ["One plugin; no server to run"],
        ["Small — runs on a Raspberry Pi"],
        ["Electron desktop"],
        ["One Rust binary"],
        ["Claude Code"],
      ],
    },
    {
      label: "License",
      cells: [
        ["Apache-2.0"],
        ["Free to evaluate & personal use"],
        ["MIT"],
        ["Apache-2.0"],
        ["Proprietary"],
      ],
    },
  ];

  // Tone vocabulary — the only values a cell's optional second element may take.
  // Both the shape check below and the accessible labels are derived from it, so
  // there is a single source of truth for what a valid tone is.
  const TONE_LABELS = { yes: "Yes", partial: "Partial", no: "No" };

  // Fail fast with a clear message if the data drifts out of shape. Without this,
  // a mismatched row/column count surfaces later as an opaque
  // `Cannot read properties of undefined` while rendering.
  rows.forEach((r, ri) => {
    if (r.cells.length !== cols.length) {
      throw new Error(
        `compareHtml: row ${ri} ("${r.label}") has ${r.cells.length} cell(s) but there are ${cols.length} column(s)`,
      );
    }
    r.cells.forEach((cell, ci) => {
      if (!Array.isArray(cell) || cell.length < 1 || cell.length > 2) {
        throw new Error(
          `compareHtml: row ${ri} ("${r.label}"), column ${ci} must be a [value] or [value, tone] tuple`,
        );
      }
      const [value, tone] = cell;
      if (typeof value !== "string") {
        throw new Error(
          `compareHtml: row ${ri} ("${r.label}"), column ${ci} value must be a string`,
        );
      }
      if (tone !== undefined && !Object.hasOwn(TONE_LABELS, tone)) {
        throw new Error(
          `compareHtml: row ${ri} ("${r.label}"), column ${ci} has invalid tone "${tone}" (expected one of ${Object.keys(TONE_LABELS).join(", ")})`,
        );
      }
    });
  });

  const colClass = (c) => (c?.highlight ? " col-nano" : "");
  const head =
    `      <th scope="col"><span class="visually-hidden">Capability</span></th>\n` +
    cols
      .map(
        (c) =>
          `      <th scope="col" class="${c.brand ? "brandcol" : ""}${colClass(c)}">${esc(c.label)}</th>`,
      )
      .join("\n");

  const body = rows
    .map((r) => {
      const tds = r.cells
        .map((cell, i) => {
          const [value, tone] = cell;
          const toneCls = tone ? ` ${tone}` : "";
          const text = value === "" ? "" : esc(value);
          // The ✓/~/— glyphs are CSS `::before` content, which assistive tech
          // often does not announce — prepend visually-hidden text so the
          // yes/partial/no signal reaches screen readers without overriding the
          // cell's visible descriptive text (as an aria-label would). A trailing
          // ": " (only when the cell has visible text) makes it read as
          // "Yes: …" with a reliable pause, instead of "YesJournal-backed…".
          const toneLabel = tone
            ? `<span class="visually-hidden">${TONE_LABELS[tone]}${text ? ": " : ""}</span>`
            : "";
          return `      <td class="${colClass(cols[i]).trim()}"><span class="cell${toneCls}">${toneLabel}${text}</span></td>`;
        })
        .join("\n");
      return `    <tr>\n      <th scope="row" class="rowlabel">${esc(r.label)}</th>\n${tds}\n    </tr>`;
    })
    .join("\n");

  return `<section class="band compare wrap" id="compare">
  <h2>How Nano compares.</h2>
  <p class="compare-sub">The agent-tooling landscape spans desktop IDEs, terminal runtimes, and in-model
  scripting. Nano Agent Graph Engine puts a durable engine inside the agent you already use; Nano
  Workforce runs the same idea as a distributed fleet.</p>
  <div class="compare-scroll" role="region" aria-label="How Nano compares, horizontally scrollable table" tabindex="0">
    <table class="compare-table">
      <thead>
        <tr>
${head}
        </tr>
      </thead>
      <tbody>
${body}
      </tbody>
    </table>
  </div>
  <p class="compare-foot">Overlapping but distinct: Orca and Herdr host the interactive terminals your
  agents run in, and Nano can drive those same harnesses as durable workers. This grid maps each tool to
  the job it leads on. Sourced from each project's own docs; corrections welcome.</p>
</section>`;
}

// --- Landscape positioning table (single source of truth) --------------------
// The shared site header/nav. Emitted verbatim on every full-page (homePage
// shell) surface so the brand + link set can't drift between the landing page
// and the architecture page. `docsPresent` is a module-level const (computed
// up-front), so /docs/ is advertised here on exactly the builds that ship it.
function siteNav() {
  // Inline `currentColor` brand marks for the community links, so they inherit
  // the nav link colour + hover state. Declared inside the function: the build
  // calls siteNav() at module load, before a module-level const would leave the
  // temporal dead zone.
  const ICON_GITHUB =
    '<svg class="icon" viewBox="0 0 16 16" width="15" height="15" fill="currentColor" aria-hidden="true" focusable="false"><path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82a7.6 7.6 0 012-.27c.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.01 8.01 0 0016 8c0-4.42-3.58-8-8-8z"></path></svg>';
  const ICON_DISCORD =
    '<svg class="icon" viewBox="0 0 24 24" width="16" height="16" fill="currentColor" aria-hidden="true" focusable="false"><path d="M20.317 4.369a19.79 19.79 0 00-4.885-1.515.074.074 0 00-.079.037c-.211.375-.444.865-.608 1.25a18.27 18.27 0 00-5.487 0 12.64 12.64 0 00-.617-1.25.077.077 0 00-.079-.037A19.736 19.736 0 003.677 4.37a.07.07 0 00-.032.027C.533 9.046-.32 13.58.099 18.057a.082.082 0 00.031.057 19.9 19.9 0 005.993 3.03.078.078 0 00.084-.028c.462-.63.874-1.295 1.226-1.994a.076.076 0 00-.041-.106 13.1 13.1 0 01-1.872-.892.077.077 0 01-.008-.128c.126-.094.252-.192.372-.291a.074.074 0 01.077-.01c3.928 1.793 8.18 1.793 12.062 0a.074.074 0 01.078.009c.12.099.246.198.373.292a.077.077 0 01-.006.127 12.3 12.3 0 01-1.873.891.077.077 0 00-.041.107c.36.698.772 1.362 1.225 1.993a.076.076 0 00.084.028 19.839 19.839 0 006.002-3.03.077.077 0 00.032-.054c.5-5.177-.838-9.674-3.549-13.66a.061.061 0 00-.031-.03zM8.02 15.331c-1.183 0-2.157-1.085-2.157-2.419 0-1.333.955-2.418 2.157-2.418 1.211 0 2.176 1.094 2.157 2.418 0 1.334-.955 2.419-2.157 2.419zm7.975 0c-1.183 0-2.157-1.085-2.157-2.419 0-1.333.955-2.418 2.157-2.418 1.211 0 2.176 1.094 2.157 2.418 0 1.334-.946 2.419-2.157 2.419z"></path></svg>';
  return `<header class="nav">
  <a class="brand" href="/">nanobpm<span class="dim">.io</span></a>
  <nav>
    <a href="/#products">Products</a>
    <a href="/workforce/">Workforce</a>
    <a href="/built-with-nano/">Built with Nano</a>
    <a href="/engine/">Engine</a>
    ${nanoCoderDocsVersion ? `<a href="${NANO_CODER_DOCS_ROUTE}">nano-coder docs</a>` : ""}
    <a href="/demo/">Demo</a>
    <a href="/blog/">Blog</a>
    ${docsPresent ? '<a href="/docs/">Docs</a>' : ""}
    <a class="ext" href="https://github.com/nanobpm" rel="noopener noreferrer" target="_blank" aria-label="Nano on GitHub">${ICON_GITHUB}<span>GitHub</span></a>
    <a class="ext" href="https://discord.gg/W5dBe2D8y" rel="noopener noreferrer" target="_blank" aria-label="Nano BPM on Discord">${ICON_DISCORD}<span>Discord</span></a>
  </nav>
</header>`;
}

// The stack, top (application) to bottom (engine foundation). Single source of
// truth for the architecture page: the diagram and the layer detail are all
// derived from this array, so they can never disagree. Declared inside the
// function so it stays in scope at call time (module-level `const` would be in
// the temporal dead zone when the emit runs above).
function architectureHtml() {
  const ARCH_LAYERS = [
    {
      name: nageFacts().name,
      href: "/agent-graph-engine/",
      role: "Application · on your laptop",
      tagline: "Agent graphs inside Claude and OpenCode",
      desc:
        "The main way to run Nano. A plugin for Claude Code, Claude Desktop and OpenCode that " +
        "embeds the engine (as WebAssembly) on your machine: write flows in TypeScript, fan out " +
        "headless agents, wait for people and timers, and watch every run as a live BPMN diagram. " +
        "An agent fleet on one laptop, with no server to run.",
      tags: ["Claude Code", "Claude Desktop", "OpenCode", "One plugin"],
      rung: "goes distributed as",
    },
    {
      name: "Nano Workforce",
      role: "Application · distributed",
      tagline: "Agent-powered SDLC Orchestration",
      desc:
        "The distributed application, on the Nano server. Hire agents and coding harnesses across machines, " +
        "then orchestrate the whole software-development lifecycle — plan, implement, " +
        "review, test, merge, QA, and run retrospectives — as durable graphs that resume " +
        "across crashes and reboots.",
      tags: ["Agent orchestration", "SDLC", "Durable runs"],
      rung: "hires workers like",
    },
    {
      name: "Agent workers",
      role: "Agent worker · bring your own",
      tagline: "nano-coder, or the harness you already use",
      desc:
        "The coding agents Workforce dispatches work to. nano-coder is optional: Workforce " +
        "hires any supported harness — " +
        agentHarnesses().filter((h) => h !== "nano-coder").join(", ") +
        " and more — and you can mix them in one fleet. nano-coder is the purpose-built option: " +
        `an agent written in ${nanoCoderFacts().language} at ${nanoCoderFacts().rssQualified} memory, so a laptop can host a dense fleet, ` +
        "running interactively or headless over ACP.",
      descLink: { text: "nano-coder", href: "/nano-coder/" },
      tags: agentHarnesses(),
      rung: "driven by graphs built on",
    },
    {
      name: "Urban",
      role: "Application framework",
      tagline: "The Nano application framework",
      desc:
        "Author Nano apps as code or model. Go code-first and Urban derives the executable " +
        "model, job types, message correlation, and a generic worker from your code; go " +
        "model-first and the authored BPMN model is the source of truth. Either way, one " +
        "source of truth — no hand-wired orchestration.",
      tags: ["TypeScript-only", "More languages coming", "Code-first or Model-first"],
    },
    {
      name: "Nano Studio",
      role: "IDE",
      tagline: "Rapid Agent Application Development IDE",
      desc:
        "The RAAD environment — a polyglot IDE to scaffold, run, and inspect agent " +
        "applications on your workstation. Model-and-run, live traces, and the web console " +
        "in one place.",
      tags: ["Polyglot", "RAAD", "On-workstation"],
    },
    {
      name: "Nano",
      role: "Engine · foundation",
      tagline: "The durable engine, native or WebAssembly",
      desc:
        "The load-bearing runtime, written in Rust. It runs as WebAssembly inside " +
        nageFacts().name +
        " on your laptop, and as the distributed engine behind Nano Workforce, compatible with the Camunda 8 API. " +
        "Durable by default: on restart a graph resumes at the exact step it left off — " +
        "completed (journal-committed) steps are never replayed. Delivery is at-least-once, " +
        "so activities must be idempotent. Small enough to start on a Raspberry Pi.",
      tags: ["Rust", "Camunda 8 API compatible", "At-least-once · idempotent recovery"],
      foundation: true,
    },
  ];

  const layers = ARCH_LAYERS.map((l, i) => {
    const tags = l.tags
      .map((t) => `<span>${esc(t)}</span>`)
      .join("");
    const connector =
      i < ARCH_LAYERS.length - 1
        ? `\n  <div class="rung" aria-hidden="true"><span>${esc(l.rung ?? "runs on")}</span></div>`
        : "";
    return `<article class="layer${l.foundation ? " foundation" : ""}">
    <div class="layer-head">
      <span class="depth" aria-hidden="true">${i + 1}</span>
      <div>
        <p class="role">${esc(l.role)}</p>
        <h3>${l.href ? `<a href="${l.href}">${esc(l.name)}</a>` : esc(l.name)} <span class="tagline">— ${esc(l.tagline)}</span></h3>
      </div>
    </div>
    <p>${l.descLink ? esc(l.desc).replace(esc(l.descLink.text), `<a href="${l.descLink.href}">${esc(l.descLink.text)}</a>`) : esc(l.desc)}</p>
    <div class="tags">${tags}</div>
  </article>${connector}`;
  }).join("\n");

  const body = `

<style>
  .arch-hero { max-width: var(--wrap); margin-inline: auto; padding: 3.6rem 1.4rem 1rem; text-align: center; }
  .arch-hero h1 { font-size: clamp(2rem, 5vw, 3.1rem); margin: .4rem 0 .6rem; font-weight: 700; }
  .arch-hero .lede { font-size: clamp(1.02rem, 2.2vw, 1.2rem); color: var(--muted); max-width: 42rem; margin: 0 auto; }

  .stack { display: flex; flex-direction: column; gap: 0; max-width: 52rem; margin: 2.6rem auto 0; }
  .layer {
    border: 1px solid var(--line); border-radius: var(--radius); background: var(--panel);
    backdrop-filter: blur(6px); padding: 1.3rem 1.5rem 1.3rem 1.7rem; position: relative; overflow: hidden;
  }
  .layer::before {
    content: ""; position: absolute; left: 0; top: 0; bottom: 0; width: 3px;
    background: linear-gradient(180deg, var(--emerald), var(--sky));
  }
  .layer.foundation { box-shadow: 0 0 0 1px rgba(52,211,153,.25), 0 24px 60px -30px rgba(56,189,248,.5); }
  .layer-head { display: flex; align-items: flex-start; gap: .9rem; }
  .layer .depth {
    flex: none; width: 1.9rem; height: 1.9rem; border-radius: 8px; background: rgba(255,255,255,.05);
    border: 1px solid var(--line); color: var(--sky); font-weight: 700;
    display: grid; place-items: center; font-size: .95rem;
  }
  .layer .role { text-transform: uppercase; letter-spacing: .14em; font-size: .72rem; font-weight: 700; color: var(--sky); margin: .15rem 0 .1rem; }
  .layer h3 { font-size: 1.25rem; margin: 0; }
  .layer h3 .tagline { color: var(--muted); font-weight: 500; font-size: .95rem; }
  .layer > p { margin: .7rem 0 0; color: var(--muted); font-size: .98rem; }
  .layer .tags { margin-top: .85rem; display: flex; gap: .5rem; flex-wrap: wrap; }
  .layer .tags span {
    border: 1px solid var(--line); background: rgba(255,255,255,.04); padding: .28rem .7rem;
    border-radius: 999px; font-size: .82rem; color: var(--ink); font-weight: 500;
  }
  .rung { display: grid; place-items: center; height: 2.1rem; position: relative; }
  .rung::before { content: ""; width: 1px; height: 100%; background: linear-gradient(180deg, var(--sky), transparent); position: absolute; }
  .rung span {
    position: relative; font-size: .72rem; text-transform: uppercase; letter-spacing: .14em;
    color: var(--muted); background: var(--bg); padding: 0 .5rem;
  }

  .arch-foot { max-width: 52rem; margin: 2.8rem auto 0; text-align: center; }
  .arch-foot .cta { display: flex; gap: .8rem; justify-content: center; flex-wrap: wrap; margin-top: 1.4rem; }

  .arch-section { max-width: 52rem; margin: 3.6rem auto 0; }
  .arch-section > h2 { font-size: clamp(1.5rem, 3.4vw, 2rem); text-align: center; margin: 0 0 .5rem; }
  .arch-section > .lede { text-align: center; margin: 0 auto 1.6rem; }
  .table-wrap { overflow-x: auto; border: 1px solid var(--line); border-radius: var(--radius); background: var(--panel); backdrop-filter: blur(6px); }
  table.landscape { width: 100%; border-collapse: collapse; font-size: .92rem; }
  table.landscape th, table.landscape td { text-align: left; padding: .7rem .9rem; border-bottom: 1px solid var(--line); vertical-align: top; }
  table.landscape thead th { color: var(--muted); font-weight: 700; font-size: .82rem; }
  table.landscape thead th small { display: block; font-weight: 400; color: var(--muted); opacity: .8; font-size: .82em; margin-top: .2rem; }
  table.landscape thead th.nano { color: var(--emerald); }
  table.landscape tbody tr:last-child td, table.landscape tbody tr:last-child th { border-bottom: none; }
  table.landscape .feature { color: var(--muted); white-space: nowrap; font-weight: inherit; }
  table.landscape td.nano { color: var(--ink); background: rgba(52,211,153,.06); }
  table.landscape .yes { color: var(--emerald); font-weight: 600; }
  table.landscape .no { color: #f87171; }
  table.landscape .partial { color: #fbbf24; }
  .arch-note { font-size: .84rem; color: var(--muted); opacity: .85; text-align: center; margin-top: .9rem; }
  blockquote.crib { margin: 1.2rem 0; padding: .5rem 0 .5rem 1.1rem; border-left: 3px solid rgba(52,211,153,.5); color: var(--ink); font-style: italic; }
  blockquote.crib .src { display: block; font-style: normal; color: var(--muted); font-size: .88rem; margin-top: .4rem; }
</style>

<section class="arch-hero">
  <p class="eyebrow"><span class="arp">Architecture</span></p>
  <h1>One stack, <span class="grad">${["zero", "one", "two", "three", "four", "five", "six", "seven"][ARCH_LAYERS.length]} layers.</span></h1>
  <p class="lede">From the agent-powered application at the top to the durable Rust engine at
  the foundation — each layer builds on the one below it.</p>
</section>

<section class="wrap">
  <div class="stack">
${layers}
  </div>
</section>

<section class="arch-section wrap" id="landscape">
  <h2>Where it sits in the landscape</h2>
  <p class="lede">Nano Workforce isn&rsquo;t a faster coding agent &mdash; it&rsquo;s a
  different layer. Here&rsquo;s where it sits relative to the tools you already know.</p>
  <div class="table-wrap">
    ${landscapeTableHtml()}
  </div>
  <p class="arch-note">Categories blur and vendors move fast &mdash; this is an indicative
  positioning map, not a scorecard. The point is the axis: single-agent tools operate one
  session at a time; Nano Workforce coordinates many of them durably. For a head-to-head against
  named orchestrators, see the <a href="/agent-graph-engine/#compare">comparison on the Agent Graph Engine page</a>.</p>
</section>

<section class="arch-section wrap" id="complementary">
  <h2>Complementary, not competing</h2>
  <p class="lede">OpenCode, Claude Code and the Copilot CLI are exactly the kind of worker
  Nano Workforce hires. Adopting Nano doesn&rsquo;t replace your coding agent &mdash; it puts
  a durable orchestrator around it.</p>
  <blockquote class="crib">
    &ldquo;The agents are external workers you <em>hire</em> (any coding-agent CLI harness,
    e.g. the GitHub Copilot CLI). Nano Workforce owns the orchestration; the agents do the work.&rdquo;
    <span class="src">&mdash; Nano Workforce README</span>
  </blockquote>
  <p class="lede" style="margin-top:1.2rem">So the question isn&rsquo;t &ldquo;Nano <em>or</em>
  OpenCode?&rdquo; &mdash; it&rsquo;s &ldquo;which agent do I want Nano to drive?&rdquo; Swap the
  harness without rewriting the workflow; the plan / review / merge graph stays the same.</p>
</section>

<section class="arch-section wrap" id="effect">
  <h2>Effect for the process; Nano for the workflow</h2>
  <p class="lede">People ask how Nano relates to <a href="https://effect.website" rel="noopener noreferrer" target="_blank">Effect</a>,
  TypeScript&rsquo;s structured-concurrency and typed-error runtime. They live on
  different axes &mdash; and they compose.</p>
  <p class="lede" style="margin-top:1rem">Effect is the best way to make one
  <em>process</em> robust: fibers, typed errors, and resource safety <em>inside</em>
  a running program. Nano makes the <em>workflow</em> robust: the same plan &rarr;
  review &rarr; merge graph survives the process dying, the machine rebooting, and
  a redeploy in the middle &mdash; then resumes at the exact step it left off.
  In-memory structured concurrency ends when the memory does; a durable graph
  doesn&rsquo;t.</p>
  <div class="table-wrap">
    <table class="landscape">
      <thead><tr>
        <th>Concern</th>
        <th>Effect <small>in-process</small></th>
        <th class="nano">Nano <small>durable</small></th>
      </tr></thead>
      <tbody>
        <tr><th class="feature">Unit of execution</th><td>Fiber (in one process)</td><td class="nano">Journalled graph step</td></tr>
        <tr><th class="feature">Survives crash / reboot / redeploy</th><td class="no">No &mdash; state is in memory</td><td class="nano"><span class="yes">Yes</span> &mdash; resumes at the last committed step</td></tr>
        <tr><th class="feature">Retries &amp; timeouts</th><td>Per run, in memory</td><td class="nano">Durable, at-least-once with idempotent recovery</td></tr>
        <tr><th class="feature">Concurrency model</th><td class="yes">Fibers, first-class</td><td class="nano">Parallel &amp; multi-instance branches; correlation</td></tr>
        <tr><th class="feature">Error model</th><td class="yes">Typed error channel</td><td class="nano">Incidents &amp; boundary events on the graph</td></tr>
        <tr><th class="feature">Time horizon</th><td>Milliseconds &ndash; minutes</td><td class="nano">Seconds &ndash; weeks (timers, human tasks)</td></tr>
        <tr><th class="feature">Where it runs</th><td>Any TS/JS runtime</td><td class="nano">Rust engine, Camunda&nbsp;8 API compatible</td></tr>
      </tbody>
    </table>
  </div>
  <p class="lede" style="margin-top:1.4rem">So it isn&rsquo;t &ldquo;Nano <em>or</em>
  Effect?&rdquo; If you love the Effect model, keep it <em>inside</em> your workers
  &mdash; and let Nano carry the run across everything that outlives the process.
  We love that model enough that Urban&rsquo;s own glue code uses a tiny,
  zero-dependency distillation of it:</p>
  <blockquote class="crib">
    &ldquo;effectlite &mdash; a tiny, zero-dependency, Effect-<em>like</em> core for
    Urban glue code &hellip; the three Effect ergonomics we actually reach for:
    typed-error <code>Result</code> with generator do-notation, tagged errors with
    exhaustive matching, and <code>scoped</code> resource release &mdash; in ~100
    lines with no runtime dependencies.&rdquo;
    <span class="src">&mdash; <code>@nanobpm/urban</code>, <code>src/effect</code></span>
  </blockquote>
</section>

<section class="arch-foot wrap">
  <p class="muted">Nano is the load-bearing runtime; every layer above is optional and composes on top of it.</p>
  <div class="cta">
    <a class="btn primary" href="/demo/">Try it in your browser →</a>
    ${docsPresent ? '<a class="btn ghost" href="/docs/">Read the docs →</a>' : '<a class="btn ghost" href="/schemas/">Published schemas →</a>'}
  </div>
</section>

<footer class="site-foot wrap">
  <p><a href="/">Home</a> · <a href="/demo/">Browser demo</a>${docsPresent ? ' · <a href="/docs/">Documentation</a>' : ""} · <a href="/schemas/">Published schemas</a></p>
  <p class="muted">Nano is an Advanced Research Prototype. Free for personal or evaluation use.</p>
</footer>`;

  return view("nanobpm.io — Architecture", body);
}

// Minimal, dependency-free TS/JS highlighter for the fixed hero snippet. Ordered
// alternation, left-to-right; every emitted token is HTML-escaped via tok()/esc().
// Kept in-repo so `node website/build.mjs` stays zero-dependency (CI schemas job).
function highlightTs(src) {
  const re =
    /(\/\/[^\n]*)|("(?:[^"\\]|\\.)*")|\b(import|from|export|const|let|var|async|await|return|new|of|in|function)\b|(=>)|\b(\d+)\b|\.([A-Za-z_$][\w$]*)(?=\s*\()|([A-Za-z_$][\w$]*)(?=\s*\()|\.([A-Za-z_$][\w$]*)|([A-Za-z_$][\w$]*)|([{}()[\];,:.])/g;
  const dot = '<span class="tok-punc">.</span>';
  let out = "";
  let last = 0;
  for (let m = re.exec(src); m !== null; m = re.exec(src)) {
    out += esc(src.slice(last, m.index));
    last = re.lastIndex;
    if (m[1] !== undefined) out += tok("com", m[1]);
    else if (m[2] !== undefined) out += tok("str", m[2]);
    else if (m[3] !== undefined) out += tok("kw", m[3]);
    else if (m[4] !== undefined) out += tok("arw", m[4]);
    else if (m[5] !== undefined) out += tok("num", m[5]);
    else if (m[6] !== undefined) out += dot + tok("fn", m[6]);
    else if (m[7] !== undefined) out += tok("fn", m[7]);
    else if (m[8] !== undefined) out += dot + tok("prop", m[8]);
    else if (m[9] !== undefined) out += tok("id", m[9]);
    else if (m[10] !== undefined) out += tok("punc", m[10]);
  }
  out += esc(src.slice(last));
  return out;
}

function tok(cls, text) {
  return `<span class="tok-${cls}">${esc(text)}</span>`;
}

// Each article owns its metadata and body. Both the index and static routes use this list.
function blogPosts() {
  const modules = import.meta.glob('./src/articles/*.mjs', {eager:true});
  return Object.values(modules).map(module => module.default()).sort((a,b) =>
    b.date.localeCompare(a.date) || b.slug.localeCompare(a.slug));
}

function fmtDate(iso) {
  const d = new Date(`${iso}T00:00:00Z`);
  return d.toLocaleDateString("en-US", { year: "numeric", month: "long", day: "numeric", timeZone: "UTC" });
}

// Shared article typography, scoped to `.post` / the blog index. A function (not a
// module-level const) so it is hoisted past the temporal dead zone: the emit at the
// top of the file calls blogIndexHtml() before a const would initialize.
function blogStyle() {
  return `<style>
  .post, .blog-index { max-width: 44rem; margin-inline: auto; padding: 2.6rem 1.4rem 1rem; }
  .post-head { margin-bottom: 2.2rem; }
  .post-head .eyebrow, .blog-index .eyebrow { text-transform: uppercase; letter-spacing: .16em; font-size: .74rem; font-weight: 700; color: var(--sky); margin: 0 0 .8rem; }
  .post-head h1 { font-size: clamp(1.9rem, 4.6vw, 2.7rem); margin: 0 0 .7rem; font-weight: 700; }
  .post-head .sub { font-size: clamp(1.05rem, 2.2vw, 1.2rem); color: var(--muted); margin: 0 0 .8rem; }
  .post-head .meta { font-size: .86rem; color: var(--muted); opacity: .8; }
  .post p { color: var(--ink); font-size: 1.06rem; margin: 1.1rem 0; }
  .post h2 { font-size: 1.5rem; margin: 2.4rem 0 .6rem; }
  .post ol, .post ul { color: var(--ink); font-size: 1.06rem; padding-left: 1.3rem; }
  .post li { margin: .5rem 0; }
  .post li strong { color: var(--ink); }
  .post a { color: var(--accent); }
  .post code { background: rgba(255,255,255,.06); border: 1px solid var(--line); padding: .08em .34em; border-radius: 5px; font-size: .92em; }
  .post figure.code { margin: 1.8rem 0; max-width: 100%; }
  .post blockquote { margin: 1.6rem 0; padding: .3rem 0 .3rem 1.2rem; border-left: 3px solid rgba(52,211,153,.5); color: var(--ink); font-style: italic; }
  .post .table-scroll { overflow-x: auto; margin: 1.4rem 0; }
  .post .table-scroll table { margin: 0; }
  .post table { width: 100%; border-collapse: collapse; margin: 1.4rem 0; font-size: .95rem; }
  .post th, .post td { text-align: left; padding: .45rem .6rem; border-bottom: 1px solid rgba(148,163,184,.25); vertical-align: top; }
  .post th { color: var(--muted); font-weight: 600; }
  .post .kicker { color: var(--emerald); font-weight: 700; font-style: normal; }
  .post hr { border: none; border-top: 1px solid var(--line); margin: 2.6rem 0 1.6rem; }
  .post .tail { font-size: .96rem; color: var(--muted); }
  .blog-index h1 { font-size: clamp(2rem, 5vw, 3rem); margin: .2rem 0 .4rem; font-weight: 700; }
  .blog-index > .lede { color: var(--muted); font-size: 1.1rem; margin: 0 0 2rem; }
  .post-card { display: block; border: 1px solid var(--line); border-radius: var(--radius); background: var(--panel); backdrop-filter: blur(6px); padding: 1.3rem 1.5rem; margin: 0 0 1.1rem; transition: transform .12s ease, box-shadow .12s; }
  .post-card:hover { text-decoration: none; transform: translateY(-2px); box-shadow: 0 18px 50px -30px rgba(56,189,248,.5); }
  .post-card .date { font-size: .8rem; color: var(--sky); text-transform: uppercase; letter-spacing: .1em; font-weight: 700; }
  .post-card h2 { font-size: 1.3rem; margin: .4rem 0 .4rem; color: var(--ink); }
  .post-card p { color: var(--muted); margin: 0; font-size: .98rem; }
</style>`;
}

// The coding-agent harnesses Workforce can hire, in display order. Single source
// for the home page's harness chips and the architecture page's worker layer,
// so "bring your own harness" can't drift between them.
function agentHarnesses() {
  return ["nano-coder", "GitHub Copilot", "Claude Code", "Pi", "Open Coder", "Little Coder"];
}

// Single source of truth for the nano-coder claims repeated across the site
// (product page, home band, architecture layer, launch post). Hoisted function so
// it is callable during the top-level emit. Platforms mirror the npm package's
// optionalDependencies (@nanobpm/nano-coder-{darwin,linux}-{x64,arm64}); the
// Homebrew formula (nanobpm/tap) ships the same binaries. Language, size and
// install commands mirror the nanobpm/nano-coder README (1.0 is the D rewrite).
function nanoCoderFacts() {
  const rss = "~4MB";
  return {
    install: "npm install -g @nanobpm/nano-coder",
    brew: "brew install nanobpm/tap/nano-coder",
    language: "D",
    platforms: "macOS and Linux (x64, arm64)",
    rss,
    // The README qualifies the ~4MB figure as a peak footprint measured on macOS,
    // not unqualified resident memory. Use this qualified form wherever the memory
    // claim is stated as a measurement, so pages don't overstate the number.
    rssQualified: `${rss} (peak footprint on macOS)`,
    nodeRss: "150–660MB",
    repo: "https://github.com/nanobpm/nano-coder",
  };
}

// The @nanobpm/nano-coder product page: the coding agent that Nano Workforce
// orchestrates as a headless ACP worker. Facts mirror the nanobpm/nano-coder README.
function nanoCoderHtml() {
  const F = nanoCoderFacts();
  const FEATURES = [
    [`${F.rssQualified} memory`, `Written in ${F.language}. Node-based agent CLIs take ${F.nodeRss}; nano-coder lets you run a dense fleet of workers on one laptop.`],
    ["Interactive or headless", "A streaming terminal REPL with steering and queued prompts — or headless over ACP (JSON-RPC 2.0 on stdio) as a Nano Workforce worker."],
    ["Bring your own model", "OpenAI-compatible and Anthropic endpoints, remote or local, selected per model as <code>provider/model</code>."],
    ["Survives long tasks", "Task plans live outside the conversation, so work survives compaction, resume and a change of worker. Sessions are append-only JSONL."],
    ["Guardrails built in", "Destructive-command guards, allow/deny rules, and an optional OS sandbox (Seatbelt on macOS, Landlock on Linux)."],
    ["Speaks your repo", "Reads <code>AGENTS.md</code> / <code>CLAUDE.md</code>, loads <code>SKILL.md</code> skills on demand, and runs Claude Code–compatible hooks."],
  ];
  const cards = FEATURES.map(([h, p]) => `  <div class="post-card"><h2>${esc(h)}</h2><p>${p}</p></div>`).join("\n");
  const body = `
${blogStyle()}
<section class="blog-index">
  <p class="eyebrow"><code>@nanobpm/nano-coder</code></p>
  <h1>A ${esc(F.rss.replace(/^~/, ""))} coding agent.<br><span class="grad">Run a fleet on your laptop.</span></h1>
  <p class="lede">nano-coder is the worker at the bottom of the Nano stack: a terminal coding agent
  small enough that Nano Workforce graphs can fan out dozens of them on one machine — durable,
  resumable, and supervised by the engine.</p>
  ${installCommand("Install nano-coder with npm", F.install)}
  ${installCommand("Install nano-coder with Homebrew", F.brew)}
  <p class="install-note">Prebuilt binaries for ${esc(F.platforms)}, through npm or Homebrew. (<code>cargo install nano-coder</code> only installs the last Rust release, 0.69, which is no longer updated.)</p>
${cards}
  ${nanoCoderDocsVersion ? `<p class="lede"><a class="nano-coder-docs-link" href="${NANO_CODER_DOCS_ROUTE}">Docs →</a> Full usage documentation for nano-coder ${esc(nanoCoderDocsVersion)}.</p>` : ""}
  <p class="lede">Why the worker's size matters: <a href="/blog/a-6mb-coding-agent/">A 6MB coding agent, and why fleets need one →</a></p>
  <div class="cta">
    <a class="btn primary" href="${F.repo}" rel="noopener noreferrer" target="_blank">nano-coder on GitHub →</a>
    <a class="btn ghost" href="https://www.npmjs.com/package/@nanobpm/nano-coder" rel="noopener noreferrer" target="_blank">npm package →</a>
  </div>
</section>

<footer class="site-foot wrap">
  <p><a href="/">Home</a> · <a href="/architecture/">Architecture</a> · <a href="/demo/">Browser demo</a> · <a href="/schemas/">Published schemas</a></p>
  <p class="muted">Nano is an Advanced Research Prototype. Free for personal or evaluation use.</p>
</footer>
${installCopyScript()}`;
  return view("nanobpm.io — nano-coder", body);
}

function blogIndexHtml() {
  const cards = blogPosts()
    .map(
      (p) => `  <a class="post-card" href="/blog/${esc(p.slug)}/">
    <span class="date">${esc(fmtDate(p.date))}</span>
    <h2>${esc(p.title)}</h2>
    <p>${esc(p.dek)}</p>
  </a>`,
    )
    .join("\n");
  const body = `
${blogStyle()}
<section class="blog-index">
  <p class="eyebrow">Blog</p>
  <h1>From the <span class="grad">Nano</span> team</h1>
  <p class="lede">Notes on durable agent orchestration, the engine, and the framework.</p>
${cards}
</section>

<footer class="site-foot wrap">
  <p><a href="/">Home</a> · <a href="/architecture/">Architecture</a> · <a href="/demo/">Browser demo</a> · <a href="/schemas/">Published schemas</a></p>
  <p class="muted">Nano is an Advanced Research Prototype. Free for personal or evaluation use.</p>
</footer>`;
  return view("nanobpm.io — Blog", body);
}

function blogPostHtml(post) {
  const body = `
${blogStyle()}
<article class="post">
  <header class="post-head">
    <p class="eyebrow"><a href="/blog/" style="color:inherit">Blog</a></p>
    <h1>${esc(post.title)}</h1>
    <p class="sub">${esc(post.subtitle)}</p>
    <p class="meta">${esc(fmtDate(post.date))} · the Nano team</p>
  </header>
${post.body()}
</article>

<footer class="site-foot wrap">
  <p><a href="/blog/">← All posts</a> · <a href="/architecture/#effect">Architecture: Effect &amp; Nano</a> · <a href="/demo/">Browser demo</a></p>
  <p class="muted">Nano is an Advanced Research Prototype. Free for personal or evaluation use.</p>
</footer>`;
  return view(`${post.title} — nanobpm.io`, body);
}

export { highlightTs, nanoCoderDocsVersion, NANO_CODER_DOCS_ROUTE };
