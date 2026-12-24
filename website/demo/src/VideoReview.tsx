import { useState } from 'react';
import type { VideoDraft } from './scenarios';
import type { VideoDecision } from './delivery';

export function VideoReview({ draft, revised, busy, answer }: {
  draft: VideoDraft; revised: boolean; busy: boolean; answer: (choice: VideoDecision) => void;
}) {
  const [thumbnail, select] = useState('1');
  return <>
    <strong id="decision-title">Task inbox · {revised ? 'Revised draft' : 'Review your video'}</strong>
    <h3>{draft.title}</h3>
    <p>{draft.description}</p>
    <ol className="chapters">{draft.chapters.map(line => <li key={line}>{line}</li>)}</ol>
    <b>Pick a thumbnail for YouTube</b>
    <div className="covers">
      {['Agent graphs', 'One laptop', 'Live demo'].map((label, i) => {
        const value = String(i+1);
        return <button key={label} disabled={busy} aria-pressed={thumbnail === value} onClick={() => select(value)}>
          <svg viewBox="0 0 160 90" aria-hidden="true">
            <rect width="160" height="90" fill={['#183e36','#402d62','#743725'][i]} />
            <g stroke="currentColor" strokeWidth="3" fill="none">
              {i === 0 ? <><path d="M38 32L80 15 122 32 80 49Z"/><circle cx="38" cy="32" r="6"/><circle cx="122" cy="32" r="6"/></>
                : i === 1 ? <path d="M54 46V14H106V46ZM44 50H116M67 24L74 30 67 36M79 36H91"/>
                : <><circle cx="80" cy="32" r="20"/><path d="M75 23L89 32 75 41Z" fill="currentColor"/></>}
            </g>
            <text x="80" y="76" textAnchor="middle" fill="white" fontSize="17" fontWeight="bold">{label}</text>
          </svg>
          {thumbnail === value ? '✓ ' : ''}{label}
        </button>;
      })}
    </div>
    {!revised && <button disabled={busy} onClick={() => answer({ decision:'redo', feedback:'Lead with the live demo', thumbnail:'none' })}>Revise: lead with the live demo</button>}
    <div className="controls">
      <button className="go" disabled={busy} onClick={() => answer({decision:'upload', thumbnail})}>Approve private upload</button>
      <button disabled={busy} onClick={() => answer({decision:'save', thumbnail:'none'})}>Save description only</button>
    </div>
    <small>Simulation only. Nothing is sent to YouTube.</small>
  </>;
}
