import { esc } from "../../escape.mjs";
import {
  nanoCoderFacts,
  nanoCoderDocsVersion,
  NANO_CODER_DOCS_ROUTE,
} from "../../presentation.mjs";

export default function article() {
  return {
    slug: "borrow-the-best-measure-everything",
    title: "Borrow the best, measure everything",
    subtitle:
      "How nano-coder is designed: adopt the ecosystem’s best harness ideas, then keep only what the data says works",
    date: "2026-12-13",
    dek:
      "Every month brings a new idea for agent harnesses. nano-coder adopts the good ones, " +
      "credits where they came from, and then measures whether the model actually uses them. " +
      "Some earn their place. Some get switched off.",
    body: harnessDesignPostBody,
  };
}

// The article body for the harness-design post. Measurements are from the
// maintainer's local nano-coder session logs (2026-12-13), the analysis posted on
// nanobpm/nano-coder#448 and #449; keep them in sync if the post is revised.
function harnessDesignPostBody() {
  const F = nanoCoderFacts();
  return `  <p>Every month someone ships a new idea for coding-agent harnesses: a new way to compact
  context, a memory layer, a reminder the harness slips into the conversation, a sandbox profile,
  a protocol. Most of them are good ideas. Some of them help the model. It is surprisingly hard to
  tell which from the outside.</p>
  <p><a href="/nano-coder/">nano-coder</a> takes a simple stance: <strong>borrow the best ideas,
  say where they came from, and measure whether they pay their way.</strong> An idea that the
  model never uses is not neutral. It costs tokens on every turn, and it crowds out the
  context that does matter.</p>

  <h2>What we borrowed, and from whom</h2>
  <p>A lot of nano-coder is deliberately familiar. If you have used another coding agent, your
  setup should mostly just work.</p>
  <ul>
    <li><strong>Instructions and skills.</strong> It reads <code>AGENTS.md</code>,
    <code>CLAUDE.md</code> and Copilot instruction files, follows <code>@path</code> imports as Claude
    Code does, and loads <code>SKILL.md</code> skills on demand from the usual
    <code>.agents</code>, <code>.github</code> and <code>.claude</code> folders.</li>
    <li><strong>Hooks.</strong> Claude Code–compatible <code>SessionStart</code>,
    <code>UserPromptSubmit</code>, <code>PreToolUse</code>, <code>PostToolUse</code> and
    <code>Stop</code> hooks, read from the same settings files.</li>
    <li><strong>Guardrails.</strong> The permission model and the Seatbelt (macOS) and Landlock
    (Linux) sandbox profiles follow grok-build’s and Codex’s designs: deny wins, an allow rule must
    cover every command in a chain, and wrappers are stripped before matching.</li>
    <li><strong>Reminders and outcomes.</strong> <code>&lt;system-reminder&gt;</code> notes and an
    explicit outcome tool (completed, blocked, needs input) follow grok-build.</li>
    <li><strong>Memory guidance.</strong> What is worth remembering is adapted from Claude Code’s
    auto memory.</li>
    <li><strong>Protocols.</strong> Headless mode speaks the Agent Client Protocol (JSON-RPC on
    stdio), which is how Nano Workforce drives it as a job worker. Messages between sessions use
    A2A-shaped JSON.</li>
    <li><strong>Plumbing.</strong> Retry classification, output bounding and the append-only
    session log owe a lot to unreal-agent.</li>
  </ul>
  <p>The project’s README names these sources. Borrowing is not a weakness: it is how the
  ecosystem converges on what works.</p>

  <h2>What we added: agents that run for days</h2>
  <p>Most harnesses are designed around a task that takes minutes. Ours also run
  <em>coordinator</em> sessions, such as an escalation steward or a performance-matrix manager,
  that stay open for days, watch other work, and pick things up when they change. That use
  drove most of what is new in nano-coder:</p>
  <ul>
    <li><strong>Compaction that keeps everything reachable.</strong> Every message gets a stable ID
    (its line in the session log). The default “smart” summary cites those IDs, and the agent gets
    <code>history_search</code> and <code>history_read</code> to pull back the exact error, command
    or decision that the summary blurred. An “extract” mode builds the summary in code with no
    model call. Optionally, summaries nest as a layered tree, so a week-long session doesn’t turn
    into a summary of a summary of a summary.</li>
    <li><strong>Plans that live outside the conversation.</strong> A task plan survives
    compaction, resume and a change of worker. Finished plans are archived where the history tools
    can find them.</li>
    <li><strong>Timers.</strong> The agent can say “check this CI run in 15 minutes” and come
    back to it, across restarts.</li>
    <li><strong>Sessions that talk to each other.</strong> One session can message another by
    name, read another session’s history (with permission), and is stopped by hop limits and
    hourly caps from getting into a conversation loop.</li>
    <li><strong>Memory with an entity registry.</strong> Facts are tagged with hosts, services,
    repos and tools, with aliases and relations, and a short index of them sits in the system
    prompt.</li>
    <li><strong>An agent that can tune itself, within limits.</strong> A
    <code>session_settings</code> tool lets the agent change its own compaction mode or compact
    early before a big read. It cannot touch security or cost settings.</li>
    <li><strong>Loop detection and honest endings.</strong> Three identical calls trigger a
    warning; continuing ends the turn as blocked. A “completed” report after unverified edits is
    bounced once.</li>
  </ul>
  <p>All of this runs in ${esc(F.rssQualified)}, written in ${esc(F.language)} with every module
  <code>@safe</code>, budgets that only go down for every escape hatch, and TLA+ models of the
  turn routing and crash recovery. Small and boring underneath is what lets the top be
  ambitious.</p>

  <h2>What is deliberately not in the harness</h2>
  <p>Just as important is what nano-coder leaves out. A coding agent is a poor place to keep
  anything that has to outlive a process: a laptop sleeps, a model call fails, a worker gets
  restarted. So everything that is about <em>coordinating</em> work, rather than doing it, lives
  in the orchestration layer, Nano Workforce, running on the <a href="/architecture/">Nano
  engine</a>:</p>
  <ul>
    <li><strong>Durability and retries.</strong> If a worker dies mid-job, the process instance
    is still at the same step, and the next worker picks the job up.</li>
    <li><strong>The shape of the work.</strong> Plan, implement, review, fix, merge, as explicit
    graphs, including loops that run until review converges and features that wait on other
    features.</li>
    <li><strong>Waiting.</strong> Waiting for CI, for a review, for another branch to land.
    That is why timers are off when nano-coder runs as a worker: the engine does the waiting, at
    no cost in tokens.</li>
    <li><strong>People.</strong> When an agent reports <code>blocked</code> or
    <code>needs_input</code>, the engine turns it into an escalation that a human, or another
    agent, answers.</li>
    <li><strong>The fleet.</strong> Which machines run how many workers, and on which job types.</li>
  </ul>
  <p>The contract between the two layers is small. The engine hands nano-coder one job over the
  Agent Client Protocol. nano-coder works in a sandbox and finishes with an explicit outcome:
  completed, blocked or needs input. Redelivering a job that already finished returns its
  recorded outcome instead of running it again.</p>

  <h2>Agents on both sides of the engine</h2>
  <p>The interesting part is that agents sit on <em>both</em> sides of that contract. Inside
  the engine, nano-coder is a disposable worker: one job, one outcome, and if it fails, the
  engine retries it. Outside, the long-running interactive sessions treat the engine as a tool
  they can use and a system they look after:</p>
  <ul>
    <li><strong>Delegating.</strong> A session that finds a bug, or decides a feature is
    needed, files the issue and starts a feature process for it, with review convergence and
    auto-merge, and goes back to what it was doing. It doesn’t write every fix itself; it
    hands work to the workforce.</li>
    <li><strong>Stewarding.</strong> An escalation steward is a nano-coder session whose job is
    the engine’s own processes. It watches for escalations, answers the ones it can (merge a
    green PR whose loop stalled, resolve a conflict, retry a blocked feature), cancels or
    changes jobs that went wrong, and leaves the real decisions for a person. Its timers decide
    when to look again, and its memory holds what it has learned about the fleet.</li>
  </ul>
  <p>That split is why nano-coder has some features most coding agents don’t need. A steward
  stays open for days, so it needs compaction that loses nothing, history it can search, timers,
  and memory of hosts and services. Stewards and other sessions coordinate, so they need to
  message each other by name. A worker, on the other hand, needs none of that: it needs to be
  small, sandboxed, and honest about how the job ended. The same binary does both, and the
  engine sits in between holding everything durable.</p>

  <h2>Measuring the absence of something</h2>
  <p>Every reminder the harness injects is a bet that the model needs it. So nano-coder tags
  each reminder by kind, counts it, and lets you switch each kind off
  (<code>nano-coder stats reminders</code> reports them). Then we look at what the model did
  next. Here is what our own session logs said this week, across about six thousand sessions:</p>
  <div class="table-scroll" role="region" aria-label="Reminder paths and how often they were used, horizontally scrollable table" tabindex="0"><table>
    <thead><tr><th>Path</th><th>Started by</th><th>Volume</th><th>Used afterwards</th></tr></thead>
    <tbody>
      <tr><td>Memory notes attached to tool results</td><td>harness</td><td>15,939</td><td>~4%</td></tr>
      <tr><td>“Use the history tools” hint after compaction</td><td>harness</td><td>428</td><td>1.6% followed by a history call</td></tr>
      <tr><td><code>history_search</code> / <code>history_read</code></td><td>agent</td><td>450</td><td>~43% of 342 eligible results</td></tr>
      <tr><td><code>memory_search</code></td><td>agent</td><td>105</td><td>~74%</td></tr>
    </tbody>
  </table></div>
  <p>For the retrieval rows, “used” means something specific from the result, such as a path,
  an id or an error string, shows up in the agent’s next few steps; the history percentage
  counts only the 342 results that returned something reusable. The history hint row measures
  something weaker: whether the agent made a history call at all after seeing the hint. That is a rough lower bound, but the gap is too large
  to argue with: <strong>what the agent asks for, it uses; what the harness pushes, it mostly
  ignores.</strong></p>
  <p>So we acted on it. Memory notes now fire only when a tool call names something specific to
  that memory, not on broad tags like “any <code>gh</code> call”, and a note that is recalled
  twenty times without being used mutes itself. The history hint is off in our own setup, which
  gives us a comparison group before we change the default. The open question is the hard one:
  how do you measure the cost of something <em>not</em> being there? That needs randomized
  holdouts and replaying old sessions with a reminder removed, and it is the next piece of
  work.</p>

  <h2>Why this matters for a fleet</h2>
  <p>nano-coder is the worker at the bottom of the Nano stack, and Nano Workforce runs many of
  them at once. A reminder that wastes a few hundred tokens a turn is a rounding error in one
  session and a real bill across a fleet. More importantly, every irrelevant note is
  something the model has to read past. A harness that measures itself can afford to be
  generous with new ideas, because it can take them back.</p>

  <h2>Try it</h2>
  <figure class="code"><pre><code>${esc(F.install)}
${esc(F.brew)}</code></pre></figure>
  <p>${nanoCoderDocsVersion ? `The <a href="${NANO_CODER_DOCS_ROUTE}">docs</a> cover every feature above. ` : ""}Source is on
  <a href="${F.repo}">GitHub</a>.</p>`;
}
