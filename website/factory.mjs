// Static editorial pages. Only the public issue, PR and release are linked;
// never query an operator endpoint from the build or from a visitor's browser.
const repo = 'https://github.com/nanobpm/nano-workforce';
const steps = [
  ['Diagnose', 'A stale board', 'The pipeline was meant to sample once a minute. A slow reconciliation pass kept the collector waiting, so operators could not tell whether the fleet was idle or the data was old.', 'issues/1717', 'Read the issue'],
  ['Implement', 'Separate the clocks', 'Workforce dispatched the change to an agent. The collector now schedules its own scans and prevents two scans from running at once. A genuinely stale sample still raises a warning.', 'pull/1721/files', 'Inspect the change'],
  ['Review', 'Check the change', 'The pull request went through automated review, checks and the merge queue. Merging changed the source, but the running application was still collecting sparse data.', 'pull/1721', 'Follow the review'],
  ['Release', 'Wait for the package', 'The release appeared on GitHub before the package was available to the deployment host. A separate nano-coder session checked npm and verified that the published revision contained the fix.', 'releases/tag/v0.313.0', 'Read the release'],
  ['Verify', 'Measure a full window', 'With operator approval, that session previewed the template update, checked for conflicts and restarted Workforce after applying it. The first complete window recorded a sample in every minute.', null, 'See the measurements'],
];

// An operator snapshot, in UTC. A count says how many minutes were observed,
// not WHICH minutes, so render magnitude rather than inventing event times.
const before = [['13:15',7], ['13:30',4], ['13:45',5], ['14:00',6]];
const upgrade = ['14:15',11];
const after = ['14:30',15];
const minutes = 15;
function coverage(rows) {
  return Math.round(100 * rows.reduce((sum, [,count]) => sum + count, 0) / (rows.length * minutes));
}

function chart() {
  return `<figure class="instrument">
    <figcaption>Pipeline sampling <span>20 Dec 2026 · UTC</span></figcaption>
    <div class="gauge"><strong>${coverage(before)}% → ${coverage([after])}%</strong> Minutes observed</div>
    ${[...before,upgrade,after].map(row => {
      const [time,count] = row;
      const label = row === upgrade ? 'Update' : row === after ? 'After' : 'Before';
      return `<div class="reading" data-period="${label}"><span>${time}</span><span>${label}</span>
        <meter aria-label="Minutes sampled from ${time} UTC" max="${minutes}" value="${count}"></meter><b>${count}/${minutes}</b></div>`;
    }).join('')}
    <p>Four windows before the update vs. the first full window after it. Each window spans ${minutes} minutes.</p>
  </figure>`;
}

function trace() {
  return `<div class="trace"><p class="stamp">Delivery record · 20 Dec 2026</p>
    <h2>How Nano fixed its own pipeline monitor</h2>
    ${steps.map(([stage,title,copy,path,action], i) => `<details name="delivery" id="stage-${i}"${i === 0 ? ' open' : ''}>
      <summary><span>0${i+1}</span><b>${stage}</b>${title}</summary>
      <p>${copy} <a href="${path ? `${repo}/${path}` : '#measurements'}">${action} →</a></p>
    </details>`).join('')}
  </div>`;
}

const products = [
  ['workforce','Nano Workforce','Deliver an issue through review, checks and merge across a fleet.'],
  ['nano-coder','nano-coder','Pair in a terminal or run the same coding agent as a headless worker.'],
  ['agent-graph-engine','Nano Agent Graph Engine','Write a workflow in TypeScript and run it locally from Claude or OpenCode.'],
  ['studio','Nano Studio','Build and operate a process application on your desktop.'],
  ['engine','Nano Engine','Embed the process runtime or run it as a distributed service.'],
];
function actions(url,label,second,text) {
  return `<div class="actions"><a href="${url}">${label} →</a><a href="${second}">${text} ↗</a></div>`;
}
function intro(tag,title,body,links) {
  return `<div class="intro"><p class="stamp">${tag}</p><h1>${title}</h1><p>${body}</p>${links}</div>`;
}
function sequence(items) {
  return `<ol class="sequence">${items.map(([title,body]) => `<li><h3>${title}</h3>${body}</li>`).join('')}</ol>`;
}

function landing({rss, demo}) {
  return `<section class="spread lead">
    ${intro('From coding agents to a coding workforce','Give your agents a project. <em>Not just a prompt.</em>',
      'Tell your agents what to deliver. Nano coordinates the pull requests, reviews and releases across repositories. When a decision needs you, the work comes back to you.',
      actions('#delivery','Try a project','#products','Get started'))}
    <div id="delivery">${demo ? `<iframe title="Run a project with Nano" src="/demo/?delivery=1"></iframe>
    <script>
      const frame = document.querySelector('#delivery iframe');
      frame.addEventListener('load', () => {
        const panel = frame.contentDocument?.getElementById('root');
        if (panel) new ResizeObserver(() => { frame.style.height = panel.offsetHeight + 'px'; }).observe(panel);
      });
    </script>` : '<a href="/agent-graph-engine/#tab-ex-ship">Explore the delivery plan →</a>'}</div>
  </section>
  <section id="agentic-delivery"><p class="stamp">01 / Inside a task</p>
    <h2>Who checks the agent’s work?</h2>
    <p class="deck">Ask an agent to update an API and a reviewer might catch a mobile client still using the old signature. Nano Workforce sends findings back for fixes and another review. Set a limit on rounds, choose your merge policy and keep the decisions you care about.</p>
    <div class="graph"><b>Open a PR</b><i></i><b>Review</b><i></i><div><b>Fix and review again</b><b>Ask for guidance</b></div><i></i><b>Check CI</b></div>
    <a href="/workforce/">Follow an issue through merge →</a>
  </section>
  <section class="spread"><div><p class="stamp">02 / Scale the team</p><h2>Start with the agent you use today.</h2>
    <p>Run a workflow inside Claude or OpenCode. When one machine fills up, distribute work across a fleet. Different tasks can use different agents and models.</p>
    <a href="/agent-graph-engine/">Run a local workflow →</a></div>
    <div class="instrument"><p class="stamp">nano-coder / Worker footprint</p><div class="gauge"><strong>${rss}</strong> per coding agent</div>
    <p>Our lightweight terminal agent also runs headlessly. This is the harness alone. Compilers, tests and model inference have their own costs.</p><a href="/nano-coder/">Meet nano-coder →</a></div></section>
  <section><p class="stamp">03 / Durable execution</p><h2>The agents reason. The engine remembers.</h2>
    <p class="deck">A merged change can take hours to reach a package registry. Nano records which branches finished and which release they need. The process can wait for a webhook without keeping a model in conversation.</p>
    <p class="deck">The demo above runs a real executable process diagram (BPMN) in your browser. Open it to see what the engine does at each step.</p>
    ${actions('/demo/?scenario=ship','Watch the BPMN run','/engine/','Explore Nano Engine')}</section>
  <section><p class="stamp">04 / Built with Nano</p><h2>We use Workforce to build Workforce.</h2>
    <p class="deck">Our team decides what to improve. The same agents and review processes we use on other projects help us build the tools for the next delivery.</p>
    <a href="/built-with-nano/">Explore the engineering stories →</a></section>
  <section id="products"><p class="stamp">05 / Get started</p><h2>Choose your starting point.</h2>
    <p>Use one tool on its own, or bring your existing coding agents to a fleet.</p>
    ${products.map(([slug,name,copy]) => `<a class="product" href="/${slug}/"><b>${name}</b><span>${copy}</span><strong>→</strong></a>`).join('')}
  </section>
  `;
}

function stories() {
  return `<section>${intro('Built with Nano','We build the tools we work with.',
    'What happens when a team of coding agents gets faster at writing code? Review, testing and coordination become a bigger part of the job. Here’s how we’ve changed our own tools in response.',
    actions('/blog/the-bottleneck-moved-from-code-to-coordination/','Read the field notes',repo,'Explore Workforce'))}</section>
    <section><h2>Engineering stories</h2>${sequence([
      ['Running more workers','Why build a lightweight agent when others already exist? <a href="/blog/a-6mb-coding-agent/">Read the original nano-coder story →</a>'],
      ['Designing the harness','What belongs in an agent and what belongs in the process? <a href="/blog/borrow-the-best-measure-everything/">Inside the design →</a>'],
      ['Improving our own tools','We used Workforce to repair its own pipeline monitor. <a href="/built-with-nano/pipeline/">Follow the change from issue to deployment →</a>'],
    ])}</section>`;
}

function workforce() {
  return `<section>${intro('Nano Workforce','From issue to merge.',
    'Choose an issue, a base branch and the conditions for merging. Workforce coordinates coding agents and reviewers. You decide when the process should stop and ask for help.',
    actions('#distributed','Set up Workforce','/built-with-nano/','Inspect a real delivery'))}</section>
  <section><h2>Define what counts as done.</h2>${sequence([
    ['Implement','Start with one change or split an initiative into tasks. Independent branches can run in parallel. Each implementation produces a pull request.'],
    ['Review and repair','A reviewer raises findings. A coding agent addresses them, then the reviewer checks again. Set a round limit so a disagreement comes back to you.'],
    ['Merge when ready','Enable automatic merging or keep the final decision. A dependency can wait for a package to reach the registry before downstream work starts.'],
  ])}<a href="/agent-graph-engine/#tab-ex-ship">Explore a local cross-repository example →</a></section>
  <section><h2>Find the constraint before adding workers.</h2>
    <p class="deck">Compare available workers with jobs ready to run. If agents are idle while pull requests wait on CI, look at checks and review queues first. Break down measured test CPU time by repository to see which suites deserve attention. Tool CPU time does not include model inference.</p>
    <a href="/blog/the-bottleneck-moved-from-code-to-coordination/">Why the bottleneck moved →</a></section>
  <section><h2>Run it in Nano Studio.</h2><p>Install Nano Workforce from Extensions, create a project and connect your coding agents. You can use nano-coder or bring another supported CLI.</p>
    ${actions(`${repo}#install--run-in-nano-studio-recommended`,'Follow the setup guide','/studio/','Explore Studio')}</section>`;
}

function report() {
  return `<section class="spread">${intro('Built with Nano / Field notes','A missing minute.',
    'An operator spotted a stale sample. Workforce handled implementation through merge. A separate nano-coder session monitored publication and performed the approved deployment. Explore each step in the record.',
    actions('#measurements','Inspect the data',`${repo}/pull/1721`,'Open the pull request'))}${trace()}</section>
  <section id="measurements" class="spread"><div><h2>Count the minutes, not the restarts.</h2>
    <p>We counted distinct minutes with an observation in the pipeline history. The upgrade to 0.313.0 happened around 14:22 UTC. We excluded that mixed window from the comparison.</p>
    <p>At 14:46 UTC the latest sample was 25 seconds old. The collector reported no skipped ticks. One complete window shows the immediate result, not a long-term reliability guarantee.</p>
    <a href="/workforce/">Explore Nano Workforce →</a></div>${chart()}</section>`;
}

function engine() {
  return `<section>${intro('Nano Engine','Run the process behind the diagram.',
    'Coordinate code, people and agents with an executable BPMN model. Try the WebAssembly engine in your browser. The workers are scripted stand-ins; the engine really runs the process.',
    actions('/demo/','Run the browser demo','/architecture/','Explore the architecture'))}</section>
  <section><h2>Choose where the process runs.</h2>${sequence([
    ['In the browser','Embed a model in a tutorial or test a path through a process without provisioning a server.'],
    ['On a laptop','Use the local Agent Graph Engine to turn TypeScript flows into diagrams and keep state across sessions.'],
    ['Across machines','Run the server to coordinate external workers. Inspect its API and supported behaviour before migrating an existing application.'],
  ])}${actions('https://github.com/nanobpm/nano-bpm','Read the engine guide','/schemas/','Published schemas')}</section>`;
}

function studio() {
  return `<section>${intro('Nano Studio','A desktop for process applications.',
    'Install an application, open its project and run it alongside your other processes. Start with the same Workforce application we use to deliver Nano.',
    actions('https://github.com/nanobpm/nano-ide/releases','Get Studio',`${repo}#install--run-in-nano-studio-recommended`,'Workforce setup'))}</section>
  <section><h2>Your first project</h2>${sequence([
    ['Install','Find Nano Workforce in Extensions. Studio makes the application template available locally.'],
    ['Create','Create a Workforce project and configure the repository and workers you want it to use.'],
    ['Operate','Run the project, open the app and follow an issue through review. Inspect the underlying process when a step waits.'],
  ])}<a href="/workforce/">How the review loop works →</a></section>`;
}

export const pages = [
  ['', 'Nano — Build a software factory', landing],
  ['workforce', 'Nano Workforce — From issue to merge', workforce],
  ['built-with-nano', 'Built with Nano — Engineering stories', stories],
  ['built-with-nano/pipeline', 'Built with Nano — Repairing the pipeline monitor', report],
  ['engine', 'Nano Engine — Executable BPMN', engine],
  ['studio', 'Nano Studio — Run process applications', studio],
];
