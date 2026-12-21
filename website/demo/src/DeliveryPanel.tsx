import { lazy, Suspense, useEffect, useRef, useState } from 'react';
import { createBojtosSession, type BojtosSession } from '@nanobpm/bojtos-kit';
import { delivery, model, type Decision, type Project } from './delivery';
import './delivery.css';

const Diagram = lazy(() => import('./LiveDiagram'));

const release = [
  ['fix-parser','Fix parser','An agent prepares the parser change and gets its pull request reviewed and merged.'],
  ['fix-renderer','Fix renderer','Another agent works independently on rendering. Both releases must arrive before integration.'],
  ['parser-published','Parser package','A release webhook confirms that the new parser is available.'],
  ['renderer-published','Renderer package','A second webhook unlocks the app update once both packages are ready.'],
  ['integrate','Update the app','The integration agent merges both dependencies. A requested fix repeats only this branch.'],
  ['app-published','App release','Wait for the new app build before testing its performance.'],
  ['perf-test','Benchmark','Compare import speed with the last release. A slowdown goes to you for a decision.'],
  ['review-regression','Your call','Accept the slowdown or send the app back for a fix and another test.'],
];
const review = [
  ['changeset','Read the diff','Collect the changed files and prepare a shared changeset.'],
  ['review-lens','Four reviewers','Check correctness, callers, test coverage and duplication in parallel.'],
  ['triage','Merge findings','Combine duplicate comments so each issue is handled once.'],
  ['challenge','Challenge each','A second agent tries to disprove each finding before any code is changed.'],
  ['fix','Repair & repeat','Fix confirmed problems and rerun review. An ambiguous API change comes back to you.'],
  ['escalate','Your call','Decide whether to preserve compatibility or accept the caller risk.'],
];

type Run = ReturnType<typeof delivery>;
export function DeliveryPanel() {
  const [project, choose] = useState<Project>('ship');
  const [frame, show] = useState<ReturnType<Run['state']>>();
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
  async function start() {
    setBusy(true);
    try {
      engine.current = await createBojtosSession();
      run.current = delivery(engine.current, project);
      show(run.current.state());
      select('');
    } catch { fail(true); } finally { setBusy(false); }
  }
  async function step(answer?: Decision) {
    if (!run.current) return;
    setBusy(true);
    try { show(await run.current.advance(answer)); }
    catch { fail(true); } finally { setBusy(false); }
  }
  useEffect(() => {
    if (!running || paused || error || busy) return;
    const timer = window.setTimeout(() => void step(), shipping ? 3000 : 1900);
    return () => clearTimeout(timer);
  }, [frame, running, paused, error, busy, shipping]);
  function reset() {
    engine.current?.free(); engine.current = null; run.current = null;
    show(undefined); select(''); pause(false); fail(false);
  }
  return <div ref={panel} className="delivery" data-technical={technical} role="region" aria-label="Delivery lab">
    <div className="bar"><strong>Delivery lab</strong><span>{frame?.done ? 'Complete' : frame?.waiting ? 'Needs you' : frame ? paused ? 'Paused' : 'Running' : 'Choose a project'}</span></div>
    <div className="pick">{(['ship','review'] as const).map(id => <button key={id} disabled={!!frame || busy} aria-pressed={id === project} onClick={() => { choose(id); select(''); }}>{id === 'ship' ? 'Ship across repos' : 'Review an API'}</button>)}</div>
    <h2>{shipping ? '“Fix document imports across three repos. Check that imports stay fast.”' : '“Review the new orders API. Fix what you can and bring me the hard calls.”'}</h2>
    <div className="views">
      <button className="switch" aria-pressed={technical} onClick={() => {
        setTechnical(!technical);
        requestAnimationFrame(() => panel.current?.scrollIntoView({block:'start'}));
      }}>{technical ? '← Back to delivery plan' : 'View live BPMN →'}</button>
      <small>{technical ? 'Same run · Drag to pan or use zoom' : 'See the process running in your browser'}</small>
    </div>
    {technical ? <>
      <div className="runtime">
        <Suspense fallback={<p>Loading diagram…</p>}>
          <Diagram xml={model(project)} activeIds={frame?.active ?? []} incidentIds={frame?.incidents ?? []} className="diagram" />
        </Suspense>
      </div>
      <small>{!frame ? 'Approve the plan to watch the tokens move.' : frame.done ? 'Process complete' : `Active: ${frame.active.join(', ')}`}</small>
    </> : <>
    <div className="plan">{nodes.map(([key,title],i) => {
      const active = frame?.active.includes(key) && !frame.done;
      const done = !active && frame?.seen.includes(key);
      return <button className="node" key={key} data-state={active ? 'active' : done ? 'done' : 'ready'} aria-expanded={key === inspect} onClick={() => select(inspect === key ? '' : key)}>
        <span>{done ? '✓' : active ? '●' : shipping && i < 4 ? (i%2 ? 'B' : 'A') : '·'}</span>{title}
      </button>;
    })}</div>
    {detail ? <p className="detail"><b>{detail[1]} · </b>{detail[2]} <a href={`/agent-graph-engine/#tab-ex-${project}`} target="_blank" rel="noopener">See TypeScript ↗</a></p> : <small>{shipping ? 'A and B run in parallel. ' : ''}Select any step to inspect it.</small>}
    </>}
    <div aria-live="polite" className="now">{error ? 'Could not run this project. Reset to try again.' : frame?.done ? frame.accepted ? 'Completed with the risk accepted. No further fixes ran.' : shipping ? 'Delivered. Import performance is back within 2% of the previous release.' : 'Review clean. The branch is ready to merge.' : frame?.waiting ? shipping ? 'Imports are 18% slower at the 99th percentile. Fix and retest, or accept the slowdown?' : 'A mobile client still uses the old API. Keep it working or accept the breaking change?' : latest}</div>
    <div className="controls">
      {!error && !frame && <button className="go" disabled={busy} onClick={start}>{busy ? 'Starting…' : 'Approve plan & run →'}</button>}
      {!error && frame?.waiting && <><button className="go" disabled={busy} onClick={() => step('fix')}>{shipping ? 'Fix & retest' : 'Keep compatibility'}</button><button disabled={busy} onClick={() => step('ship')}>Accept risk</button></>}
      {!error && running && <button onClick={() => pause(!paused)}>{paused ? 'Resume' : 'Pause'}</button>}
      {frame?.done && <a href="/workforce/">Connect your agents →</a>}
      {(frame || error) && <button disabled={busy} onClick={reset}>{frame?.done ? 'Run another' : 'Reset'}</button>}
    </div>
    {frame && <details><summary>Execution history · {frame.events.length}</summary><ol>{frame.events.map((text,i) => <li key={i}>{text}</li>)}</ol></details>}
    <small>Real Nano engine · Simulated agents and releases</small>
  </div>;
}
