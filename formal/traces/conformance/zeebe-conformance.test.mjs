// Tests for the Zeebe exporter-trace validation runner (#1962).
//
// The pure parts (scenario translation, record projection, decision
// observation, TLC log parsing) are tested directly; the TLA+ side is tested by
// running TLC on fixed milestone traces — the exact shapes the pinned Zeebe
// exported — so the model fix this runner forced (an event-based gateway takes
// no flow to its catch event) is guarded red/green without a Zeebe JVM. Needs
// java and the pinned tla2tools.jar (formal/tla/check.sh fetches it); the
// formal (tlc) CI job runs this after check.sh.
import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import test from 'node:test'

import { loadGraphs } from '../../corpus/generate.mjs'
import { readSpec, tlaJar } from '../../corpus/exhaustive.mjs'
import {
  acceptanceFromLog, captureScript, casesFor, decisionsFromLog, inSpecVocabulary, isCyclic,
  checkCapturedPins, checkPin, commandEvidence, modelDecisions, reproCommand, observedDecisions, parseArgs, pinnedSha, signatureOf, stepMilestones, traceMilestones,
  validateTrace
} from './zeebe-conformance.mjs'

const graph = (id) => loadGraphs().find((g) => g.id === id)

// An event-based gateway choosing between two message catches (the enumerated
// shape `evt|0>1d,1>2m,1>2m` whose real Zeebe trace exposed the model defect).
const EVT = {
  id: 'EvtChoice',
  start: 'S',
  nodes: { S: 'start', G1: 'evt', M1: 'msg', M2: 'msg', E: 'end' },
  edges: [
    { id: 'f1', from: 'S', to: 'G1' },
    { id: 'f2', from: 'G1', to: 'M1' },
    { id: 'f4', from: 'G1', to: 'M2' },
    { id: 'f3', from: 'M1', to: 'E' },
    { id: 'f5', from: 'M2', to: 'E' }
  ]
}

const pi = (intent, elementId, bpmnElementType) => ({ valueType: 'PROCESS_INSTANCE', intent, elementId, bpmnElementType })

test('arguments parse; unknown ones are rejected', () => {
  const a = parseArgs(['--bound', 'ci', '--graph', 'X', '--graph', 'Y', '--jobs', '2', '--file', '--no-corpus'])
  assert.equal(a.bound, 'ci')
  assert.deepEqual(a.graphs, ['X', 'Y'])
  assert.equal(a.jobs, 2)
  assert.ok(a.file)
  assert.ok(!a.corpus)
  assert.throws(() => parseArgs(['--nope']), /unknown argument/)
  assert.throws(() => parseArgs(['--bound']), /needs a value/)
})

test('--jobs must be a positive integer: zero or NaN workers would validate nothing (#1964)', () => {
  for (const bad of ['0', '-1', 'x', '1.5', '']) {
    assert.throws(() => parseArgs(['--jobs', bad]), /--jobs must be a positive integer/)
  }
  assert.equal(parseArgs(['--jobs', '3']).jobs, 3)
})

test('--captured traces must carry the current Zeebe pin (#1964)', () => {
  const pin = pinnedSha()
  assert.match(pin, /^[0-9a-f]{40}$/)
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'zc-pin-'))
  try {
    const g = path.join(root, 'goldens')
    fs.mkdirSync(g)
    const write = (p, z) => {
      fs.writeFileSync(path.join(g, 'PIN'), p == null ? '' : `${p}\n`)
      fs.writeFileSync(path.join(g, 'a.trace.json'), JSON.stringify(z === undefined ? {} : { zeebePin: z }))
    }
    write(pin, pin)
    checkCapturedPins(root, ['a'], pin)
    write('old', pin)
    assert.throws(() => checkCapturedPins(root, ['a'], pin), /Zeebe pin old/)
    fs.rmSync(path.join(g, 'PIN'))
    assert.throws(() => checkCapturedPins(root, ['a'], pin), /missing PIN/)
    write(pin, 'old')
    assert.throws(() => checkCapturedPins(root, ['a'], pin), /trace a is for Zeebe pin old/)
    write(pin, undefined)
    assert.throws(() => checkCapturedPins(root, ['a'], pin), /trace a is for Zeebe pin \(missing\)/)
  } finally {
    fs.rmSync(root, { recursive: true, force: true })
  }
})

test('only graphs in the ZeebeTokenFlow vocabulary are in scope', () => {
  assert.ok(inSpecVocabulary(EVT))
  assert.ok(!inSpecVocabulary({ ...EVT, nodes: { ...EVT.nodes, T: 'timer' } }))
})

test('a corpus scenario becomes a capture-harness script; ticks and cancels have no spec trace', () => {
  const g = graph('ParallelDiamond')
  const s = captureScript(g, { variables: {}, steps: [{ op: 'completeOneJob', jobType: 'A', variables: { x: 1 } }] })
  assert.deepEqual(s.steps, [
    { op: 'createInstance', bpmnProcessId: 'ParallelDiamond' },
    { op: 'completeJob', jobType: 'A', variables: { x: 1 } }
  ])
  assert.equal(captureScript(g, { variables: {}, steps: [{ op: 'advanceTime' }] }), null)
  assert.equal(captureScript(g, { variables: {}, steps: [{ op: 'cancel' }] }), null)
})

test('every hand-written corpus graph yields cases, a cyclic one unrolled to a bound', () => {
  const loop = graph('ExclusiveLoop')
  assert.ok(isCyclic(loop))
  assert.ok(!isCyclic(graph('ParallelDiamond')))
  const cases = casesFor(loop)
  assert.ok(cases.length > 0)
  for (const g of loadGraphs().filter(inSpecVocabulary)) assert.ok(casesFor(g).length > 0, g.id)
})

test('records project onto the spec milestones; wait-state jobs and non-join gateways are silent', () => {
  const g = graph('ParallelDiamond')
  const ms = stepMilestones(g, [
    pi('ELEMENT_ACTIVATED', 'ParallelDiamond', 'PROCESS'),
    pi('SEQUENCE_FLOW_TAKEN', 'f1', 'SEQUENCE_FLOW'),
    pi('ELEMENT_ACTIVATED', 'P1', 'PARALLEL_GATEWAY'), // a split: not a join
    pi('ELEMENT_ACTIVATED', 'A', 'SERVICE_TASK'),
    { valueType: 'JOB', intent: 'CREATED', elementId: 'A' },
    pi('ELEMENT_ACTIVATED', 'P2', 'PARALLEL_GATEWAY'), // the join
    pi('ELEMENT_COMPLETED', 'ParallelDiamond', 'PROCESS')
  ])
  assert.deepEqual(ms, ['flow:f1', 'act:A', 'fire:P2', 'done'])
  assert.throws(() => stepMilestones(g, [pi('ELEMENT_ACTIVATED', 'Ghost', 'SERVICE_TASK')]), /unknown element Ghost/)
})

test('join decisions observed: each arrival fires or defers within its step', () => {
  const g = graph('ParallelDiamond') // P2 joins f4, f5
  // Both arrivals in one step, one firing: the other arrival deferred.
  assert.deepEqual([...observedDecisions(g, [['flow:f4', 'flow:f5', 'fire:P2']])].sort(), ['defer:P2', 'fire:P2'])
  // One arrival per step: defer, then fire.
  assert.deepEqual([...observedDecisions(g, [['flow:f4'], ['flow:f5', 'fire:P2']])].sort(), ['defer:P2', 'fire:P2'])
  const script = { steps: [{ op: 'createInstance' }, { op: 'updateVariables', variables: {} }] }
  const { trace, steps } = traceMilestones(g, { steps: [{ records: [pi('SEQUENCE_FLOW_TAKEN', 'f1')] }, { records: [] }] }, script)
  assert.deepEqual(trace, ['flow:f1', 'update'])
  assert.equal(steps.length, 2)
})

test('TLC logs: an invariant violation is acceptance, anything else unexpected is an error', () => {
  const ok = 'Error: Invariant TraceUnmatched is violated.\nError: The behavior up to this point is:\nState 1'
  assert.equal(acceptanceFromLog(ok), 'accepted')
  assert.equal(acceptanceFromLog('Model checking completed. No error has been found.'), 'rejected')
  assert.equal(acceptanceFromLog(`${ok}\nError: TLC threw an unexpected exception.`), 'error')
  assert.equal(acceptanceFromLog('Warning: something\nModel checking completed. No error has been found.'), 'error')
  assert.equal(acceptanceFromLog('Error: Parsing or semantic analysis failed.'), 'error')
  assert.deepEqual([...decisionsFromLog('<<"DECISION", "fire:J">>\n<<"DECISION", "defer:J">>\n<<"DECISION", "fire:J">>')].sort(), ['defer:J', 'fire:J'])
})

test('divergence signatures are stable per class', () => {
  const a = signatureOf({ kind: 'trace', graphKey: 'k', unmatched: 'flow:f1' })
  assert.equal(a, signatureOf({ kind: 'trace', graphKey: 'k', unmatched: 'flow:f1', name: 'other' }))
  assert.notEqual(a, signatureOf({ kind: 'coverage', graphKey: 'k', decision: 'flow:f1' }))
})

// ---------------------------------------------------------------------------
// TLC: the model against fixed Zeebe-shaped traces.

const ctx = () => ({ jar: tlaJar(), spec: readSpec('ZeebeTokenFlow'), work: fs.mkdtempSync(path.join(os.tmpdir(), 'zc-test-')) })

test('TLC accepts a real Zeebe trace and rejects a reordered or truncated one', async () => {
  const c = ctx()
  const g = graph('ParallelDiamond')
  // Captured from the pinned Zeebe (ParallelDiamond, completing B then A).
  const trace = ['flow:f1', 'flow:f3', 'flow:f2', 'act:B', 'act:A', 'complete:B', 'flow:f5', 'complete:A', 'flow:f4', 'fire:P2', 'flow:f6', 'done']
  assert.deepEqual(await validateTrace(c, 'pd', g, trace), { ok: true })
  // The join activated before its second arrival: not a behaviour.
  const early = ['flow:f1', 'flow:f3', 'flow:f2', 'act:B', 'act:A', 'fire:P2', 'complete:B', 'flow:f5', 'complete:A', 'flow:f4', 'flow:f6', 'done']
  const r = await validateTrace(c, 'early', g, early)
  assert.equal(r.ok, false)
  assert.equal(r.matched, 5)
  // Zeebe stopped without completing the instance although nothing was left
  // to wait on: the model must not be allowed to stop there.
  assert.equal((await validateTrace(c, 'trunc', g, trace.slice(0, -1))).ok, false)
})

test('a prefix probe may stop WITHIN one step\'s emitted set, blaming the first bogus entry (#1964)', async () => {
  const c = ctx()
  const g = graph('ParallelDiamond')
  // S emits {f1}; the fork P1 emits {f2, f3}, so f1, f3 is a valid prefix.
  const r = await validateTrace(c, 'pd-bogus', g, ['flow:f1', 'flow:f3', 'flow:bogus', 'act:A'])
  assert.equal(r.ok, false)
  assert.equal(r.matched, 2)
  assert.equal(r.unmatched, 'flow:bogus')
  // A wrong entry mid-set is still blamed on itself, not on a valid sibling.
  const r2 = await validateTrace(c, 'pd-bogus2', g, ['flow:f1', 'flow:bogus', 'flow:f3'])
  assert.equal(r2.matched, 1)
  assert.equal(r2.unmatched, 'flow:bogus')
})

test('an event-based gateway takes NO flow to the triggered catch (Zeebe, #1962)', async () => {
  const c = ctx()
  // The exact milestones the pinned Zeebe exported correlating M1: the catch
  // event is activated directly, no SEQUENCE_FLOW_TAKEN for f2.
  assert.deepEqual(await validateTrace(c, 'evt', EVT, ['flow:f1', 'act:G1', 'correlate:M1', 'flow:f3', 'done']), { ok: true })
  // Red: the shape the model claimed before #1962 (taking the gateway flow).
  assert.equal((await validateTrace(c, 'evt-old', EVT, ['flow:f1', 'act:G1', 'correlate:M1', 'flow:f2', 'flow:f3', 'done'])).ok, false)
})

test('a trace that violates the join rule is REJECTED by TLC (#1964)', async () => {
  const c = ctx()
  const g = graph('ParallelDiamond') // P2 joins f4, f5; out f6
  const head = ['flow:f1', 'flow:f3', 'flow:f2', 'act:B', 'act:A']
  // Green control: two arrivals, one fire (arrivals - fires = 1 defer).
  assert.deepEqual(await validateTrace(c, 'join-ok', g, [...head, 'complete:B', 'flow:f5', 'complete:A', 'flow:f4', 'fire:P2', 'flow:f6', 'done']), { ok: true })
  // The parallel join fires on ONE arrival (the other never taken).
  const one = await validateTrace(c, 'join-one', g, [...head, 'complete:A', 'flow:f4', 'fire:P2', 'flow:f6', 'done'])
  assert.equal(one.ok, false)
  assert.equal(one.unmatched, 'fire:P2')
  // More fires than arrivals: two arrivals, two fires (zero inferred defers).
  const twice = await validateTrace(c, 'join-twice', g, [...head, 'complete:B', 'flow:f5', 'complete:A', 'flow:f4', 'fire:P2', 'flow:f6', 'fire:P2', 'flow:f6', 'done'])
  assert.equal(twice.ok, false)
  // The inference counts this as fire-only, which is why it is never used to
  // ACCEPT a trace: soundness (TLC) rejects it first.
  assert.deepEqual([...observedDecisions(g, [['flow:f4', 'flow:f5', 'fire:P2', 'fire:P2']])], ['fire:P2'])
})

// #1970: a capture that recorded a command but lost its continuation.
const PD_SCRIPT = { steps: [{ op: 'createInstance' }, { op: 'completeJob', jobType: 'B' }, { op: 'completeJob', jobType: 'A' }] }
const PD_CREATE = [pi('ELEMENT_ACTIVATED', 'ParallelDiamond', 'PROCESS'), pi('SEQUENCE_FLOW_TAKEN', 'f1'), pi('SEQUENCE_FLOW_TAKEN', 'f3'), pi('SEQUENCE_FLOW_TAKEN', 'f2'), pi('ELEMENT_ACTIVATED', 'B', 'SERVICE_TASK'), pi('ELEMENT_ACTIVATED', 'A', 'SERVICE_TASK')]

test('command evidence: each script command names the model action it drives (#1970)', () => {
  const g = graph('ParallelDiamond')
  assert.equal(commandEvidence(g, { op: 'createInstance' }), null)
  assert.equal(commandEvidence(g, { op: 'updateVariables', variables: {} }), 'update')
  assert.equal(commandEvidence(g, { op: 'completeJob', jobType: 'A' }), 'complete:A')
  assert.throws(() => commandEvidence(g, { op: 'completeJob', jobType: 'Ghost' }), /matches no task/)
  assert.equal(commandEvidence(EVT, { op: 'publishMessage', name: 'EvtChoice_M2', correlationKey: 'k' }), 'correlate:M2')
  assert.throws(() => commandEvidence(EVT, { op: 'publishMessage', name: 'nope' }), /matches no catch event/)
  assert.throws(() => commandEvidence(g, { op: 'advanceTime' }), /no spec action/)
  // The golden must carry exactly the script's commands.
  assert.throws(() => traceMilestones(g, { steps: [{ records: PD_CREATE }] }, PD_SCRIPT), /a command was lost or invented/)
  assert.throws(() => traceMilestones(g, { steps: [{ op: 'createInstance', records: [] }, { op: 'publishMessage', records: [] }, { op: 'completeJob', records: [] }] }, PD_SCRIPT), /captured step 1 is publishMessage/)
  assert.throws(() => traceMilestones(g, { steps: [] }), /needs the capture script/)
})

test('a capture that lost a completed task\'s continuation is REJECTED (#1970)', async () => {
  const c = ctx()
  const g = graph('ParallelDiamond')
  // Both completions recorded, but neither took its outgoing flow (the records
  // were lost). Without command evidence this projected to the create-only
  // prefix, which the model accepts at rest (A and B waiting).
  const lost = { steps: [{ op: 'createInstance', records: PD_CREATE }, { op: 'completeJob', records: [] }, { op: 'completeJob', records: [] }] }
  const { trace } = traceMilestones(g, lost, PD_SCRIPT)
  assert.deepEqual(trace, ['flow:f1', 'flow:f3', 'flow:f2', 'act:B', 'act:A', 'complete:B', 'complete:A'])
  const r = await validateTrace(c, 'pd-lost', g, trace)
  assert.equal(r.ok, false)
  // complete:B is a valid first entry of B's step; the missing flow:f5 means
  // the next entry (A's command) is the first the model cannot produce.
  assert.equal(r.matched, 6)
  assert.match(r.unmatched, /^complete:A/)
  // Red without the evidence: the bare record projection IS accepted.
  assert.deepEqual(await validateTrace(c, 'pd-lost-bare', g, trace.filter((m) => !m.startsWith('complete:'))), { ok: true })
  // Only ONE continuation lost (B's flow): still rejected.
  const one = { steps: [{ op: 'createInstance', records: PD_CREATE }, { op: 'completeJob', records: [] }, { op: 'completeJob', records: [pi('SEQUENCE_FLOW_TAKEN', 'f4')] }] }
  assert.equal((await validateTrace(c, 'pd-lost-one', g, traceMilestones(g, one, PD_SCRIPT).trace)).ok, false)
  // Green: the full capture with its continuations is accepted.
  const full = { steps: [{ op: 'createInstance', records: PD_CREATE }, { op: 'completeJob', records: [pi('SEQUENCE_FLOW_TAKEN', 'f5')] }, { op: 'completeJob', records: [pi('SEQUENCE_FLOW_TAKEN', 'f4'), pi('ELEMENT_ACTIVATED', 'P2', 'PARALLEL_GATEWAY'), pi('SEQUENCE_FLOW_TAKEN', 'f6'), pi('ELEMENT_COMPLETED', 'ParallelDiamond', 'PROCESS')] }] }
  assert.deepEqual(await validateTrace(c, 'pd-full', g, traceMilestones(g, full, PD_SCRIPT).trace), { ok: true })
  // A step's continuation attributed to a LATER step crosses a command boundary: rejected.
  const shifted = { steps: [{ op: 'createInstance', records: PD_CREATE }, { op: 'completeJob', records: [] }, { op: 'completeJob', records: [pi('SEQUENCE_FLOW_TAKEN', 'f5'), ...full.steps[2].records] }] }
  assert.equal((await validateTrace(c, 'pd-shift', g, traceMilestones(g, shifted, PD_SCRIPT).trace)).ok, false)
})

test('a continuation shifted BEFORE its command is REJECTED (#1970)', async () => {
  const c = ctx()
  const g = graph('ParallelDiamond')
  const head = ['flow:f1', 'flow:f3', 'flow:f2', 'act:B', 'act:A']
  const tail = ['complete:A', 'flow:f4', 'fire:P2', 'flow:f6', 'done']
  // B's flow:f5 moved to the end of the create step: B's completion step is empty.
  const r = await validateTrace(c, 'pd-early', g, [...head, 'flow:f5', 'complete:B', ...tail])
  assert.equal(r.ok, false)
  assert.equal(r.matched, 5)
  assert.equal(r.unmatched, 'flow:f5')
  // Green control.
  assert.deepEqual(await validateTrace(c, 'pd-led', g, [...head, 'complete:B', 'flow:f5', ...tail]), { ok: true })
})

test('updateVariables keeps its command boundary in the flattened trace (#1970)', async () => {
  const c = ctx()
  const g = graph('ParallelDiamond')
  const script = { steps: [{ op: 'createInstance' }, { op: 'completeJob', jobType: 'B' }, { op: 'updateVariables', variables: {} }, { op: 'completeJob', jobType: 'A' }] }
  const done = [pi('SEQUENCE_FLOW_TAKEN', 'f4'), pi('ELEMENT_ACTIVATED', 'P2', 'PARALLEL_GATEWAY'), pi('SEQUENCE_FLOW_TAKEN', 'f6'), pi('ELEMENT_COMPLETED', 'ParallelDiamond', 'PROCESS')]
  const ok = { steps: [{ records: PD_CREATE }, { records: [pi('SEQUENCE_FLOW_TAKEN', 'f5')] }, { records: [] }, { records: done }] }
  assert.deepEqual(await validateTrace(c, 'pd-upd', g, traceMilestones(g, ok, script).trace), { ok: true })
  // B's flow:f5 moved into the update step: B did not settle before the update.
  const moved = { steps: [{ records: PD_CREATE }, { records: [] }, { records: [pi('SEQUENCE_FLOW_TAKEN', 'f5')] }, { records: done }] }
  const r = await validateTrace(c, 'pd-upd-shift', g, traceMilestones(g, moved, script).trace)
  assert.equal(r.ok, false)
})

test('a correlation that lost its continuation is REJECTED (#1970)', async () => {
  const c = ctx()
  assert.equal((await validateTrace(c, 'evt-lost', EVT, ['flow:f1', 'act:G1', 'correlate:M1'])).ok, false)
  // Wrong catch: evidence for M2 but the M1 path was taken.
  assert.equal((await validateTrace(c, 'evt-wrong', EVT, ['flow:f1', 'act:G1', 'correlate:M2', 'flow:f3', 'done'])).ok, false)
})

test('the unconstrained model enumerates both join decisions of a diamond', async () => {
  const d = await modelDecisions(ctx(), graph('ParallelDiamond'))
  assert.deepEqual([...d].sort(), ['defer:P2', 'fire:P2'])
})

// #1964: every finding's repro line must be complete — pasting it verbatim
// reproduces with exactly the verdict-shaping options of the finding run.
const verdictOptions = (a) => ({ bound: a.bound, gateways: a.gateways, flows: a.flows, kinds: a.kinds, corpus: a.corpus })

/** Split a command line with a REAL POSIX shell (what pasting it does). */
const shellWords = (cmd) => {
  const r = spawnSync('sh', ['-c', `set -- ${cmd}; printf '%s\\0' "$@"`], { encoding: 'utf8' })
  assert.equal(r.status, 0, r.stderr)
  return r.stdout.split('\0').slice(0, -1)
}

test('the repro command round-trips every verdict-shaping option and the pin', () => {
  const runs = [
    ['--bound', 'ci'],
    ['--bound', 'nightly', '--gateways', '3', '--flows', '7', '--kinds', 'xor,and', '--no-corpus'],
    ['--gateways', '2', '--work', '/tmp/w', '--jobs', '3', '--file', '--captured', '/tmp/c'],
    []
  ]
  for (const argv of runs) {
    const a = parseArgs(argv)
    const cmd = reproCommand(a, "evt|0>1d,1>2m 'x'", 'abc123')
    assert.doesNotMatch(cmd, /\n/, 'one line')
    const words = shellWords(cmd)
    assert.deepEqual(words.slice(0, 2), ['node', 'formal/traces/conformance/zeebe-conformance.mjs'])
    const back = parseArgs(words.slice(2))
    assert.deepEqual(verdictOptions(back), verdictOptions(a), cmd)
    assert.deepEqual(back.graphs, ["evt|0>1d,1>2m 'x'"])
    assert.equal(back.pin, 'abc123')
  }
})

test('a repro naming another Zeebe pin refuses to run', () => {
  assert.doesNotThrow(() => checkPin(null, 'a'))
  assert.doesNotThrow(() => checkPin('a', 'a'))
  assert.throws(() => checkPin('b', 'a'), /--pin b does not match/)
})
