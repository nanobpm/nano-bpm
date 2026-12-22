import { esc } from "../../escape.mjs";
import { nanoCoderFacts } from "../../presentation.mjs";

export default function article() {
  return {
    slug: "a-6mb-coding-agent",
    title: "A 6MB coding agent, and why fleets need one",
    subtitle:
      "Introducing @nanobpm/nano-coder — the worker at the bottom of the Nano stack",
    date: "2026-10-21",
    dek:
      "When a graph fans out ten coding agents, the agent's footprint becomes the fleet's " +
      `ceiling. nano-coder is a coding agent written in ${nanoCoderFacts().language} that runs in ` +
      `about ${nanoCoderFacts().rssQualified} of memory, so the ceiling moves.`,
    body: nanoCoderPostBody,
  };
}

// The article body for the nano-coder launch post.
function nanoCoderPostBody() {
  const F = nanoCoderFacts();
  return `  <p class="post-note"><strong>Update:</strong> nano-coder 1.0 is a rewrite in ${esc(F.language)}, at
  ${esc(F.rssQualified)} memory, and installs through npm or Homebrew. The figures below are current.</p>
  <p>Nano Workforce turns software delivery into durable graphs: plan, implement, review,
  test, merge. The interesting graphs fan out — ten slices of an epic, each with its own coding
  agent, each looping through review until it converges. At that point the question stops being
  <em>how good is one agent</em> and becomes <em>how many can this machine hold?</em></p>

  <h2>The footprint is the ceiling</h2>
  <p>Node-based agent CLIs sit at ${F.nodeRss} of resident memory each. Multiply by a fleet and
  the laptop is full before the work is. Most of that memory does nothing: an agent spends its
  life waiting on a model or a test run.</p>

  <h2>nano-coder</h2>
  <p><a href="/nano-coder/">nano-coder</a> is a coding agent written in ${esc(F.language)} that runs in
  ${esc(F.rssQualified)} of memory. It is a complete terminal agent — streaming REPL, tool calling, task plans that survive
  compaction, OS sandboxing, <code>AGENTS.md</code> and skills — and it also runs headless over ACP
  (JSON-RPC 2.0 on stdio), which is how Workforce drives it as a durable job worker.</p>
  <p>Because the engine owns durability, the worker doesn't have to: if a nano-coder process dies,
  the Nano instance that dispatched it is still at the same step, and the next worker picks the job
  up. Small workers plus a durable orchestrator is the whole design.</p>

  <h2>Try it</h2>
  <figure class="code"><pre><code>${esc(F.install)}
${esc(F.brew)}</code></pre></figure>
  <p>Prebuilt binaries ship for ${esc(F.platforms)}. Source and
  docs are on <a href="${F.repo}">GitHub</a>.</p>`;
}
