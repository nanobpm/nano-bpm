import { highlightTs } from "../../presentation.mjs";

export default function article() {
  return {
    slug: "effect-for-the-process-nano-for-the-workflow",
    title: "We love Effect so much we shipped 100 lines of it",
    subtitle:
      "Why Urban distills Effect instead of depending on it — and where Nano picks up where Effect leaves off",
    date: "2026-08-19",
    dek:
      "Effect v4 is a great way to make a process robust. Nano makes the workflow " +
      "robust. Here’s why Urban ships a ~100-line distillation of Effect instead of " +
      "the dependency — and how the two compose.",
    body: effectlitePostBody,
  };
}

// The article body for the effectlite post. Real code is highlighted with the
// same zero-dep highlighter the home hero uses.
function effectlitePostBody() {
  const snippet = `import { gen, ok, fail, tag, matchTags } from "@nanobpm/urban/effect";

const result = gen(function* () {
  const repo = yield* cloneRepo(url);   // yields Fail<CloneError> on failure
  const built = yield* build(repo);     // yields Fail<BuildError> on failure
  return built;                         // Result<Artifact, CloneError | BuildError>
});

// The compiler forces a handler for EVERY failure mode — omit one and it won't compile.
matchTags(result.error, {
  CloneError: (e) => retryLater(e),
  BuildError: (e) => report(e),
});`;
  return `  <p><a href="https://effect.website" rel="noopener noreferrer" target="_blank">Effect</a>
  is having a moment, and deservedly so. v4 lands the clearest version yet of an idea
  TypeScript has needed for years: make effects — errors, async, resources, concurrency —
  <em>first-class values</em> the compiler can reason about, instead of exceptions you hope
  someone remembers to catch.</p>

  <p>We build <a href="/">Nano</a> and its application framework, <strong>Urban</strong>, in
  TypeScript. So people ask the obvious question: <em>are you using Effect?</em></p>

  <p>The honest answer is more interesting than yes or no. <strong>We looked hard at Effect,
  loved the model, and shipped ~100 lines of it into Urban instead of taking the
  dependency.</strong> Here’s the reasoning — and why, for our layer of the stack, that was
  the right call rather than a compromise.</p>

  <h2>What we actually reach for</h2>
  <p>Strip Effect down to what a framework’s <em>glue code</em> — workers, provisioning,
  resource lifecycles — reaches for every day, and it’s a short list:</p>
  <ol>
    <li><strong>A typed error channel.</strong> A function that can fail should say so in its
    type, and the failure should compose automatically through a sequence of steps,
    short-circuiting on the first error. <code>Effect.gen</code> + <code>yield*</code> is the
    canonical ergonomic here.</li>
    <li><strong>Tagged errors with exhaustive handling.</strong> Model each failure mode as a
    discriminated variant, then let the compiler <em>force</em> you to handle every one — no
    silently dropped case. That’s <code>Data.TaggedError</code> + <code>catchTags</code>.</li>
    <li><strong>Scoped resources.</strong> Acquire something, guarantee its release on
    <em>every</em> exit path — success, failure, or a thrown exception. That’s
    <code>Effect.scoped</code> + <code>acquireRelease</code>.</li>
  </ol>

  <p>Those three carry the vast majority of the day-to-day value. So we built exactly those
  three, and nothing else, as <strong>effectlite</strong>: a zero-dependency, Effect-<em>like</em>
  core that lives in <code>@nanobpm/urban</code>’s <code>src/effect</code>.
  <code>Result&lt;A, E&gt;</code> with generator do-notation whose <code>E</code> composes through
  <code>yield*</code> just like the real thing; <code>tag()</code> + exhaustive
  <code>matchTags</code>; and <code>scoped</code> + <code>acquireRelease</code>. About a hundred
  lines of implementation, no runtime deps.</p>

  <figure class="code">
    <figcaption>Typed errors that compose through <code>yield*</code> — and an exhaustive match the compiler enforces.</figcaption>
    <pre><code>${highlightTs(snippet)}</code></pre>
  </figure>

  <p>If you know Effect, that reads like home. That’s the point.</p>

  <h2>Why not just depend on <code>effect</code>?</h2>
  <p>Two reasons, and neither is a knock on Effect — they’re about <em>our</em> layer.</p>
  <p><strong>1. Bundle weight against a polyglot, embed-everywhere surface.</strong> Urban’s
  published value isn’t a TS runtime — it’s a portable app model plus a client renderer that
  ships to <em>many</em> runtimes: Node, and embedded hosts on the JVM, GraalVM, and more,
  feeding language kits for Java, Rust, Python, C#, PHP and more. The imperative glue that benefits
  from Effect’s ergonomics is a <em>thin seam</em> around a declarative core. Pulling a full
  effect runtime into that seam is weight in exactly the place we work hardest to keep light.</p>
  <p><strong>2. The viral paradigm.</strong> Effect’s greatest strength —
  <code>Effect&lt;A, E, R&gt;</code> colouring every signature so the compiler tracks errors and
  requirements end-to-end — is also a whole-codebase commitment. It pays off spectacularly when
  your <em>entire</em> application is written in it. It pays off far less when you want three
  ergonomics in the 5% of your surface that’s imperative, while keeping the other 95% plain,
  portable, and dependency-free. Adopting the paradigm halfway is the worst of both worlds;
  distilling the three pieces we use is the best of both.</p>
  <p>This isn’t “Effect is too heavy.” It’s “Effect is a runtime for making an <em>entire
  application</em> robust, and our application’s robustness lives one layer down — in the engine,
  not the language.”</p>

  <h2>The real story: durable &gt; in-process</h2>
  <p>Here’s the part worth internalizing, because it’s where Nano and Effect genuinely
  <em>complement</em> each other rather than compete.</p>
  <p>Effect makes a <strong>process</strong> robust. Fibers, typed errors, resource safety — all
  of it operates <em>inside a running program</em>. It is the best-in-class answer to “how do I
  make this program correct and resilient while it runs.”</p>
  <p>Nano makes the <strong>workflow</strong> robust. Nano Workforce orchestrates the whole
  software lifecycle — plan, implement, review, test, merge — as a durable graph on a Rust engine
  that’s Camunda&nbsp;8 API compatible. When the process crashes, the machine reboots, or you
  redeploy mid-run, the graph <em>resumes at the exact step it left off</em>; journal-committed
  steps are never replayed.</p>
  <p>That’s a different axis. In-memory structured concurrency — however elegant — ends when the
  memory does. A fiber does not survive <code>kill -9</code>. A durable graph does. For work that
  spans minutes to weeks, waits on humans, and must outlive every process that touches it,
  durability isn’t a nicer error channel — it’s the whole game.</p>
  <p>So the two compose cleanly:</p>
  <ul>
    <li><strong>Effect, inside your workers</strong> — make each activity correct and resilient
    while it runs.</li>
    <li><strong>Nano, around the workers</strong> — carry the <em>run</em> across everything that
    outlives the process.</li>
  </ul>
  <p>You lose nothing by loving both. If you want the Effect model in the code Nano drives, use it
  — and let Nano own the part Effect was never trying to own.</p>

  <h2>The takeaway</h2>
  <p>We’re not on the Effect bandwagon, and we’re not going to pretend to be — the community would
  spot a missing <code>import { Effect }</code> in about four seconds. What we <em>are</em> is a
  team that admired the model enough to distill its best ideas into a hundred honest lines, and a
  stack that picks up exactly where an in-process effect system has to stop: at the boundary of the
  process itself.</p>
  <p><span class="kicker">Effect for the process. Nano for the workflow.</span></p>

  <hr>
  <p class="tail">See where this fits in the stack on the
  <a href="/architecture/#effect">Nano architecture page</a>, or try the durable engine in your
  browser at <a href="/demo/">nanobpm.io/demo</a>.</p>`;
}
