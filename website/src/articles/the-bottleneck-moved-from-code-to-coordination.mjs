export default function article() {
  return {
    slug: "the-bottleneck-moved-from-code-to-coordination",
    title: "The bottleneck moved from code to coordination",
    subtitle:
      "When agents can write the code, most of a ten-agent workforce is spent waiting — and waiting is a process-engineering problem",
    date: "2026-08-19",
    dek:
      "Reliable agents, codebases architected for safety, and real CI made writing code " +
      "cheap. The friction didn’t vanish — it moved to coordination: dependency graphs, " +
      "review cycles, wait states. That’s process engineering.",
    body: coordinationPostBody,
  };
}

// The article body for the "code to coordination" post.
function coordinationPostBody() {
  return `  <p>For two years the whole industry optimized one number: how good is the model at
  writing code. It worked. Cross a threshold — reliable enough agents, a codebase
  <em>architected</em> so that mistakes are contained rather than catastrophic, and CI plus
  integration tests that actually catch regressions — and something quietly flips.
  <strong>Writing the code stops being the hard part.</strong></p>

  <p>That’s not a prediction; plenty of teams are already there on well-shaped repos. And the
  interesting thing about clearing a bottleneck is that it doesn’t end the story — it just
  <em>reveals the next one</em>. When any single change is cheap to produce and safe to land, the
  friction doesn’t disappear. It moves. It moves to <strong>coordination</strong>.</p>

  <h2>What made the code cheap</h2>
  <p>Three things have to be true at once, and each is doing real work:</p>
  <ol>
    <li><strong>Agents are reliable enough.</strong> A competent agent, given a well-scoped task,
    lands a correct change most of the time — and knows when it’s stuck.</li>
    <li><strong>The codebase is architected for safety.</strong> Clear seams, narrow interfaces,
    idempotent operations, blast-radius limits. A wrong edit fails loudly and locally instead of
    corrupting something three modules away.</li>
    <li><strong>CI and integration testing are a real safety net.</strong> Regressions get caught
    before they merge, so you can let many hands move quickly without holding your breath.</li>
  </ol>
  <p>Get those three and you can point <em>ten</em> agents at a backlog. Which is exactly when the
  new problem shows up.</p>

  <h2>So where did the friction go? Watch the agents wait.</h2>
  <p>Put ten-plus agents on one product and watch what they actually spend time on. A surprising
  amount of it is <strong>nothing</strong>. Waiting:</p>
  <ul>
    <li>Agent B needs the interface Agent A is still writing — so B waits on A’s merge.</li>
    <li>A pull request sits through a <strong>review cycle</strong>: request review, get comments,
    fix, re-request, converge. Round-trips, not keystrokes.</li>
    <li>A fan-out of twelve slices has to <strong>fan back in</strong> — the integration step can’t
    start until the slowest slice lands.</li>
    <li>Two agents reach for the same file and one has to back off, rebase, and retry.</li>
    <li>A change needs a human decision — a product tradeoff, an approval — and everything
    downstream <strong>blocks on a person</strong> who isn’t looking yet.</li>
  </ul>
  <p>None of that is a coding problem. You cannot fix it with a smarter model. It is the shape of
  the <em>dependency graph</em> and the <em>latency of the hand-offs</em> between agents.</p>

  <blockquote>With ten agents, the constraint isn’t how fast any one of them writes code. It’s how
  much of the time the other nine are blocked on it.</blockquote>

  <h2>Waiting is a first-class thing, not an accident</h2>
  <p>The instinct is to treat waiting as a bug — spin faster, poll harder, add a retry. But most of
  these waits are <em>legitimate</em>: the review genuinely has to happen; the dependency genuinely
  has to land first; the human genuinely has to decide. The problem isn’t that the wait exists. It’s
  that nothing in the system is designed to <strong>represent</strong> a wait, reason about it, and
  wake up cleanly when it resolves.</p>
  <p>So teams reinvent it, badly: a script that sleeps and re-checks; a spreadsheet of “who’s blocked
  on whom”; an agent burning tokens re-reading a PR every minute to see if review came back; state
  that lives only in one process, so a restart loses the whole plan. That’s a scheduler and a
  dependency resolver, hand-rolled and leaky, once per team.</p>

  <h2>This is a process-engineering problem</h2>
  <p>Step back and the shape is familiar. You have units of work with dependencies between them. Some
  run in parallel, some must serialize. Some pause on an external signal — a review verdict, a merge,
  a human approval — and resume when it arrives. Some fan out into N instances and join when all N
  finish. You want the whole thing to survive a process dying or a machine rebooting, and pick up
  exactly where it left off.</p>
  <p>That is not a novel AI problem. It is the <strong>oldest problem in workflow orchestration</strong>,
  and the field has a mature vocabulary for it: tasks and dependencies, parallel and multi-instance
  branches, message correlation, timers, and — crucially — <strong>wait states</strong> as a
  first-class primitive. A durable process engine doesn’t poll for a review to come back; it parks the
  branch on a wait state and is woken by the event. It doesn’t lose the plan on restart; the plan is a
  journalled graph, not a variable in memory.</p>
  <p>This is the bet behind <a href="/">Nano</a>. <strong>Nano Workforce</strong> models the software
  lifecycle — plan, implement, review, test, merge, QA, retro — as a durable graph, and the agents are
  workers it schedules against that graph. Dependencies are edges. Review cycles are wait states with
  timeouts and escalation. Fan-out/fan-in is a multi-instance activity with a join. A human decision is
  a user task the graph blocks on without burning a single token while it waits. The engine is Rust,
  Camunda&nbsp;8 API compatible, and small enough to run on a workstation — because coordinating ten
  agents shouldn’t require a cluster.</p>
  <p>The point isn’t “use a workflow engine because workflow engines exist.” It’s that the problem you
  hit at ten agents <em>is</em> a workflow problem, and rebuilding a durable scheduler by hand — one
  team at a time, one sleep-loop at a time — is the actual tax.</p>

  <h2>The takeaway</h2>
  <p>The next 10x in agent-assisted development probably isn’t a model that writes better functions.
  On a codebase that’s already safe to change, the functions are cheap. The next 10x is in the
  <em>gaps between the agents</em>: scheduling the work, representing the waits, resolving the
  dependencies, and never losing the plan when a process dies.</p>
  <p><span class="kicker">When the code writes itself, coordination is the job.</span></p>

  <hr>
  <p class="tail">See how the layers fit together on the
  <a href="/architecture/">Nano architecture page</a>, or try the durable engine in your browser at
  <a href="/demo/">nanobpm.io/demo</a>.</p>`;
}
