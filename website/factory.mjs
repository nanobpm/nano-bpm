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
  ['workforce','Nano Workforce','Take an issue through review, checks and merge on one machine or across a fleet.'],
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

export { repo, chart, trace, products, intro, actions, sequence };
