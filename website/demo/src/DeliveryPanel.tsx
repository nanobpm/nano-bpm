import { lazy, Suspense, useEffect, useRef, useState } from 'react';
import { createBojtosSession, type BojtosSession } from '@nanobpm/bojtos-kit';
import { delivery, model, type Decision, type Project } from './delivery';
import { VideoReview } from './VideoReview';
import './delivery.css';

const Diagram = lazy(() => import('./LiveDiagram'));

const release = [
  ['fix-parser','Fix file reading','An agent prepares the parser change and gets its pull request reviewed and merged.'],
  ['fix-renderer','Fix page layout','Another agent works independently on rendering. Both releases must arrive before integration.'],
  ['parser-published','Publish reader','A release webhook confirms that the new parser is available.'],
  ['renderer-published','Publish renderer','A second webhook unlocks the app update once both packages are ready.'],
  ['integrate','Update the app','The integration agent merges both dependencies. A requested fix repeats only this branch.'],
  ['app-published','App release','Wait for the new app build before testing its performance.'],
  ['perf-test','Test import speed','Compare import speed with the last release. A slowdown goes to you for a decision.'],
  ['review-regression','Inbox: review any slowdown','Accept the slowdown or send the app back for a fix and another test.'],
];
const review = [
  ['changeset','Read the diff','Collect the changed files and prepare a shared changeset.'],
  ['review-lens','Review the change','Check correctness, callers, test coverage and duplication in parallel.'],
  ['triage','Merge findings','Combine duplicate comments so each issue is handled once.'],
  ['challenge','Challenge each','A second agent tries to disprove each finding before any code is changed.'],
  ['fix','Repair & repeat','Fix confirmed problems and rerun review. An ambiguous API change comes back to you.'],
  ['escalate','Inbox: review breaking changes','Decide whether to preserve compatibility or accept the caller risk.'],
];

// Illustrative investigation of the two scenarios, not a live repo scan.
const findings = {
  ship: [
    ['Trace the missing text', 'The text is already missing before the page is drawn. The parser needs a fix.'],
    ['Check the layout separately', 'Even with complete text, the renderer breaks the layout. A second agent can fix it independently.'],
    ['Check the app’s dependencies', 'The app installs both libraries from a registry. Merging the fixes isn’t enough: we need both packages published before we update the app and test import speed.'],
  ],
  review: [
    ['Inspect the change', 'The branch changes how orders are created. Billing and mobile clients use the same API.'],
    ['Identify the risks', 'Input validation, caller compatibility and test coverage can be checked independently, alongside a review for duplicate logic.'],
    ['Sequence the review', 'Reviewers may flag the same problem. Combine their findings, challenge each one, then fix confirmed issues and run the review again.'],
  ],
};

type Run = ReturnType<typeof delivery>;
const videoSteps = [
  ['transcribe','Transcribe 14:32 of audio locally'], ['correct','Correct product names'],
  ['describe','Draft a title, description and chapters'], ['check-description','Check the draft for missing chapters'],
  ['thumbnails','Generate three thumbnails'], ['review','Wait for your review'],
  ['upload','Upload privately to YouTube'], ['save','Save the description'],
];

export function ProjectLab() {
  const [project, select] = useState<Project>();
  if (project) return <DeliveryPanel initial={project} back={() => select(undefined)} />;
  return <div className="delivery chooser">
    <h2>What would you like to do?</h2>
    <button className="project" onClick={() => select('publish-video')}>
      <b>Build your own agent workflows</b>
      Use your local coding agent to orchestrate repeatable processes involving agents, local LLMs, scripts and human decisions.
      <strong>Try it: Publish a video →</strong>
      <small>Nano Agent Graph Engine</small>
    </button>
    <button className="project" onClick={() => select('ship')}>
      <b>Automate software delivery</b>
      Scale from one machine to a fleet of autonomous coding agents. Deliver across the software development lifecycle, with human intervention when needed.
      <strong>Try it: Deliver a software project →</strong>
      <small>Nano Workforce</small>
    </button>
    <small>Interactive demos · Real process engine, simulated agents and external services.</small>
  </div>;
}

export function DeliveryPanel({initial = 'ship', back}: {initial?: Project; back?: () => void}) {
  const [project, choose] = useState<Project>(initial);
  const video = project === 'publish-video';
  const lab = video ? 'Video Publisher' : 'Delivery lab';
  const [phase, setPhase] = useState<'request'|'investigation'|'graph'>('request');
  const [count, reveal] = useState(0);
  const notes = video ? [] : findings[project];
  const ready = count === notes.length;
  useEffect(() => {
    if (phase !== 'investigation' || ready) return;
    const timer = window.setTimeout(() => reveal(n => n + 1), 1450);
    return () => clearTimeout(timer);
  }, [phase, count, ready]);
  const [frame, show] = useState<ReturnType<Run['state']>>();
  const [loaded, loadDiagram] = useState(false);
  const [technical, setTechnical] = useState(false);
  const panel = useRef<HTMLDivElement>(null);
  const [inspect, select] = useState('');
  const [error, fail] = useState(false);
  const [busy, setBusy] = useState(false);
  const [paused, pause] = useState(false);
  const run = useRef<Run | null>(null);
  const engine = useRef<BojtosSession | null>(null);
  const shipping = project === 'ship';
  const nodes = shipping ? release : review;
  const detail = nodes.find(([key]) => key === inspect);
  const running = frame && !frame.done && !frame.waiting;
  const latest = frame?.events.at(-1);

  useEffect(() => () => { engine.current?.free(); }, []);
  // Scroll only after React has committed the expanded player layout.
  const started = !!frame;
  useEffect(() => {
    if (started) panel.current?.scrollIntoView({block:'start'});
  }, [started]);
  async function start() {
    setBusy(true);
    pause(false);
    try {
      engine.current?.free();
      engine.current = null;
      engine.current = await createBojtosSession();
      run.current = delivery(engine.current, project);
      show(run.current.state());
      select('');
    } catch { fail(true); } finally { setBusy(false); }
  }
  async function step(answer?: Decision) {
    if (!run.current || busy) return;
    setBusy(true);
    try { show(await run.current.advance(answer)); }
    catch { fail(true); } finally { setBusy(false); }
  }
  // Job IDs come from the engine. Machine assignments and pickup timing illustrate
  // the fleet; dispatchRound still activates and completes the actual batch.
  const [pickedUp, setPickedUp] = useState<typeof frame>();
  const queued = !video && frame && frame.jobs.length > 0 && pickedUp !== frame;
  function tick() {
    if (queued) setPickedUp(frame);
    else void step();
  }
  useEffect(() => {
    if (!running || paused || error || busy) return;
    const timer = window.setTimeout(tick, queued ? 1200 : shipping ? 3000 : 1900);
    return () => clearTimeout(timer);
  }, [frame, running, paused, error, busy, shipping, queued]);
  function reset() {
    engine.current?.free(); engine.current = null; run.current = null;
    setPhase('request'); reveal(0);
    loadDiagram(false); setTechnical(false); show(undefined); select(''); pause(false); fail(false);
  }
  const working = !error && running && !paused;
  const spinner = <i className="spinner" aria-hidden="true" />;
  function node(key: string) {
    const [,title] = nodes.find(([id]) => id === key)!;
    const active = frame?.active.includes(key) && !frame.done;
    const done = !active && frame?.seen.includes(key);
    return <button className="node" data-state={active ? 'active' : done ? 'done' : 'ready'} aria-expanded={key === inspect} onClick={() => select(inspect === key ? '' : key)}>
      <span aria-hidden="true">{done ? '✓' : active ? working ? spinner : '●' : '○'}</span>{title}
    </button>;
  }
  const status = frame?.done ? 'Complete' : frame?.waiting ? 'Needs you' : frame ? paused ? 'Paused' : 'Running' : phase === 'graph' ? 'Staged · Not running' : phase === 'investigation' ? ready ? 'Plan ready' : 'Investigating' : 'Guided demo';
  const active = frame?.active ?? [];
  const progress = video ? latest : queued ? 'Nano queues only the jobs that are ready. Available agents pull work from the queue.'
    : shipping && active.includes('fix-parser') ? 'Two agents are fixing different parts of the same import problem.'
    : active.includes('renderer-published') ? active.includes('parser-published') ? 'Both fixes merged. Nano waits for both packages to be published.' : 'The reader is available. The app update waits for the renderer.'
    : active.includes('integrate') ? 'Both packages are ready. The app agent can now use them together.'
    : active.includes('review-lens') ? 'Four reviewers are checking the same change from different angles.'
    : active.includes('triage') ? 'The reviews are in. Nano combines overlapping findings.' : latest;
  const nextAction = useRef<HTMLDivElement>(null);
  function showDiagram() {
    loadDiagram(true);
    setTechnical(true);
  }
  const offerReplay = frame?.done && !technical && !error;
  const needsDecision = frame?.waiting && !error;
  useEffect(() => {
    // Don't pull readers back if they've moved on from the lab.
    const bounds = panel.current?.getBoundingClientRect();
    if ((needsDecision || offerReplay) && bounds && bounds.top < innerHeight && bounds.bottom > 0) {
      nextAction.current?.scrollIntoView({block: 'nearest'});
    }
  }, [needsDecision, offerReplay]);
  const result = video ? frame?.choice?.decision === 'save' ? 'Description saved in the demo. No upload.'
    : `Simulated private upload with thumbnail ${frame?.choice?.thumbnail}. Nothing was sent to YouTube.`
    : frame?.accepted ? 'Completed with the risk accepted. No further fixes ran.' : shipping ? 'Delivered. Import performance is back within 2% of the previous release.' : 'Review clean. The branch is ready to merge.';
  const playback = <div className="playback">
    <div aria-live="polite" className="now">{error ? 'Could not run this project. Reset to try again.' : frame?.done ? result : needsDecision ? <a href="#delivery-decision">This project needs a decision. Open your task inbox ↓</a> : progress}</div>
    <div className="controls">
      {!error && !frame && <button className="go" disabled={busy} onClick={start}>{busy ? 'Starting…' : video ? 'Prepare sample video →' : 'Dispatch graph →'}</button>}
      {!error && running && <button onClick={() => pause(!paused)}>{paused ? 'Resume' : 'Pause'}</button>}
      {running && paused && <button disabled={busy} onClick={tick}>Step</button>}
      {!error && frame && <button className={frame.done && technical ? 'go' : ''} disabled={busy} onClick={start}>Replay</button>}
      {frame?.done && (video ? <a href="/agent-graph-engine/">Create your own workflow →</a> : <a href="/workforce/">Connect your agents →</a>)}
      {(frame || error) && <button disabled={busy} onClick={frame?.done && back ? back : reset}>{frame?.done ? 'Run another' : 'Reset'}</button>}
    </div>
  </div>;
  return <div ref={panel} className="delivery" data-started={!!frame} role="region" aria-label={lab}>
    <div className="bar"><strong>{lab}</strong><span role="status">{(working || busy) && spinner}{error ? 'Stopped' : busy ? 'Working' : status}</span></div>
    {frame && <>
      <div className="views" role="group" aria-label="View this run">
        <button aria-pressed={!technical} onClick={() => setTechnical(false)}>Overview</button>
        <button aria-pressed={technical} onClick={showDiagram}>Live BPMN</button>
        <small>{video ? 'Launch talk' : shipping ? 'Document imports' : 'Orders API'} · Same run, two views</small>
      </div>
      <small>{video ? 'Nano Agent Graph Engine runs this workflow independently of your chat. This sample stays in the browser.' : 'With Nano Workforce, you can close your terminal after dispatch. The fleet keeps working on one machine or across many.'}</small>
      {playback}
    </>}
    <div className="stage">
      {loaded && frame && <div className="technical" aria-hidden={!technical} inert={!technical}>
        <div className="runtime">
          <Suspense fallback={<p>Loading diagram…</p>}>
            <Diagram xml={model(project)} activeIds={active} incidentIds={frame.incidents} className="diagram" />
          </Suspense>
        </div>
        <small>{frame.done ? 'Finished. Replay to watch the tokens move again.' : `Green markers: ${[...new Set(active)].join(', ')}`} · Drag to pan or use zoom · <a href={`/agent-graph-engine/#tab-ex-${project}`} target="_blank" rel="noopener">See TypeScript ↗</a></small>
      </div>}
      <div className="overview" aria-hidden={technical} inert={technical}>
      {video ? frame ? <>
        <strong>launch-talk.mp4 · 14:32</strong>
        <ol className="video-steps">{videoSteps.map(([id, title]) => {
          const here = active.includes(id);
          const done = !here && frame.seen.includes(id);
          if ((id === 'save' || id === 'upload') && !here && !done) return null;
          return <li key={id} data-state={here ? 'active' : done ? 'done' : 'ready'}>
            {here && working ? spinner : done ? '✓' : here ? '●' : '○'} {title}
          </li>;
        })}</ol>
      </> : <>
        <div className="request"><strong>Your request</strong><h2>“I’ve recorded a launch talk. Prepare it for YouTube and let me review it before you upload.”</h2></div>
        <p>Try a shortened version of the workflow we use for our own videos. Watch an agent draft the copy, then choose a thumbnail or send it back for revision.</p>
      </> : <>
      {frame ? <div className="fleet" data-queued={!!queued}>
        <div className="fleet-head"><strong>Work queue · {queued ? frame.jobs.length : 0}</strong><span>Simulated fleet</span></div>
        {frame.jobs.map(({key, elementId}, i) => <div key={key} className="pickup">
          <span>{nodes.find(([id]) => id === elementId)?.[1] ?? elementId}</span>
          <span>{queued ? 'Ready' : `Agent ${i+1} · Machine ${i+1}`}</span>
        </div>)}
        {!frame.jobs.length && <small>{frame.done ? 'Project complete.' : frame.waiting ? 'Decision in your inbox. Agents are free for other work.' : 'Waiting for publication. Agents are free for other work.'}</small>}
      </div> : <div className="request"><strong>Your request</strong>
        <h2>{shipping ? '“When I import a document, text goes missing and the layout breaks. Fix both without slowing down imports.”' : '“Review the new orders API. Fix what you can and bring me the hard calls.”'}</h2>
      </div>}
      {!frame && phase === 'request' && <>
        <p>Ask an agent to investigate first. It will propose a plan for you to review before the fleet starts work.</p>
        <button className="go" onClick={() => setPhase('investigation')}>Ask the agent to investigate →</button>
      </>}
      {!frame && phase === 'investigation' && <div className="investigation">
        <h3>Planning agent · Investigation</h3>
        <div aria-live="polite">
          {notes.slice(0, count).map(([title, text]) => <p className="finding" key={title}><b>{title}</b>{text}</p>)}
          {!ready && <small>{spinner}{notes[count][0]}…</small>}
          {ready && <p className="response"><b>Proposed plan</b>{shipping
            ? 'Two agents in the fleet can fix the parser and renderer in parallel. Once both packages are published, another agent updates the app and tests import speed. If imports slow down, Nano sends a decision to your task inbox.'
            : 'Four agents in the fleet can review the API in parallel. Other agents combine the findings, verify issues and make fixes before the next review. If a change could break a client, Nano sends a decision to your task inbox.'}</p>}
        </div>
        {ready && <button className="go" onClick={() => setPhase('graph')}>Review delivery graph →</button>}
      </div>}
      {phase === 'graph' && <>
      {!frame && <div className="proposal"><h3>Agent’s proposed delivery graph</h3>
        <p>{shipping ? 'The parser and renderer can change independently. The app depends on both releases.' : 'The reviewers work independently. The fix agent needs their combined findings.'} Select a step to inspect it.</p>
      </div>}
      <div className="plan">
        {shipping ? <>
          <div className="caption">Two agents work in parallel</div>
          <div className="branches">
            <div>{node('fix-parser')}{node('parser-published')}</div>
            <div>{node('fix-renderer')}{node('renderer-published')}</div>
          </div>
          <div className="caption">Both packages must be ready</div>
          {node('integrate')}{node('app-published')}{node('perf-test')}{node('review-regression')}
        </> : <>
          {node('changeset')}
          <div className="caption">Four agents review in parallel</div>
          {node('review-lens')}
          <small>Correctness · Callers · Tests · Duplication</small>
          {node('triage')}{node('challenge')}{node('fix')}{node('escalate')}
        </>}
      </div>
      {detail && <p className="detail"><b>{detail[1]} · </b>{detail[2]}</p>}
      </>}
      </>}
      </div>
    </div>
    {needsDecision && <div ref={nextAction} id="delivery-decision" className="decision" role="group" aria-labelledby="decision-title" tabIndex={-1}>
      {video && frame.draft ? <VideoReview draft={frame.draft} revised={frame.choice?.decision === 'redo'} busy={busy} answer={choice => { pause(false); void step(choice); }} /> : <>
      <strong id="decision-title">Task inbox · {shipping ? 'Document imports' : 'Orders API'}</strong>
      <p>{shipping ? 'Imports are 18% slower at the 99th percentile. Fix and retest, or accept the slowdown?' : 'A mobile client still uses the old API. Keep it working or accept the breaking change?'}</p>
      <div className="controls">
        <button className="go" disabled={busy} onClick={() => { pause(false); void step('fix'); }}>{shipping ? 'Fix & retest' : 'Keep compatibility'}</button>
        <button disabled={busy} onClick={() => step('ship')}>Accept risk</button>
      </div>
      </>}
    </div>}
    {offerReplay && <div ref={nextAction} className="reveal">
      <strong>How did Nano coordinate that?</strong>
      {video && <p>{result}</p>}
      <p>{video ? 'Watch the draft fail its first check. Follow the green marker back to the agent, then into your inbox.' : shipping ? 'Follow the green markers as the work splits in two. Watch the app update wait for both packages to be published.' : 'Follow the green markers through the parallel reviews. Watch where the process pauses for your decision.'}</p>
      <button className="go" disabled={busy} onClick={() => {
        showDiagram();
        panel.current?.scrollIntoView({block: 'start'});
        void start();
      }}>Replay in Live BPMN</button>
    </div>}
    {!frame && (video || phase === 'graph') && playback}
    {!frame && phase === 'graph' && !error && <div className="pick"><button disabled={busy} onClick={() => { select(''); setPhase('investigation'); }}>← Review findings</button></div>}
    {frame && <details><summary>Execution history · {frame.events.length}</summary><ol>{frame.events.map((text,i) => <li key={i}>{text}</li>)}</ol></details>}
    <small>{video ? 'Sample recording · Simulated transcription, agent drafts and upload. No YouTube account needed.' : 'This demo runs in your browser with a real process engine and a simulated fleet and task inbox.'}</small>
    {back && !frame && <div className="pick"><button disabled={busy} onClick={back}>← Choose another project</button></div>}
    {!video && !frame && <div className="pick"><button disabled={busy} onClick={() => {reset(); choose(shipping ? 'review' : 'ship');}}>Try another request: {shipping ? 'Review an API' : 'Fix document imports'}</button></div>}
  </div>;
}
