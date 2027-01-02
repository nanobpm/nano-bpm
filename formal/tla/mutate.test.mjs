// Tests for the spec guard-mutation generator (#1248).
import test from 'node:test';
import assert from 'node:assert/strict';
import { MutantError, checkMutant, classifyError, isAssignmentLhs, judge, mutantsOf, runAll, safetyWant, selectMutants, tier2Graphs, verdict, EXTRA_SKELETONS } from './mutate.mjs';
import { wellFormed } from '../corpus/enumerate.mjs';

const lhs = (t) => isAssignmentLhs(t, t.indexOf('= '));

test('primed and EXCEPT update targets are assignments', () => {
  assert.equal(lhs("x' = 1"), true);
  assert.equal(lhs('[p EXCEPT ![g] = 0]'), true);
  assert.equal(lhs('[p EXCEPT ![g][h] = 0]'), true);
  assert.equal(lhs('[p EXCEPT ![T[g]] = 0]'), true);
  assert.equal(lhs('[p EXCEPT !.f = 0]'), true);
});

test('indexed comparisons are guards', () => {
  assert.equal(lhs('Tgt[f] = n'), false);
  assert.equal(lhs('Kind[n] = "end"'), false);
  assert.equal(lhs('pending[g] = 0'), false);
  assert.equal(lhs('p[T[g]][h] = 0'), false);
  assert.equal(lhs('r.f = 0'), false);
});

test('mutantsOf mutates indexed equality guards but not EXCEPT targets', () => {
  const src = `---- MODULE M ----
VARIABLE p
A(g) ==
    /\\ p[g] = 0
    /\\ p' = [p EXCEPT ![g] = 1]
Next == \\E g \\in {1} : A(g)
====
`;
  const eq = mutantsOf('M.tla', src).filter((m) => m.id.includes('eq->neq'));
  assert.deepEqual(eq.map((m) => m.line), [4]);
});

test('unclassified TLC errors are not kills', () => {
  assert.equal(classifyError('Warning: something'), null);
  assert.equal(classifyError(''), null);
  assert.equal(classifyError('*** Parse Error ***'), 'invalid');
  assert.equal(classifyError('Error: Attempted to apply function:\n<<1>>'), 'eval');
});

test('a violation with states still queued is a verdict only when TLC stops at the first', () => {
  // The tier-2 fix (#1682 review): a baseline-passing model runs its mutant
  // WITHOUT -continue, so TLC halts at the first violated invariant and the
  // undrained queue is fine — the kill is recorded, not mistaken for an error.
  // With -continue (stopsAtFirst = false) the same log is an ERROR: TLC kept
  // exploring past the violation, so the partial invariant set says nothing.
  const log = 'Invariant TypeOK is violated.\n42 states left on queue.';
  assert.equal(verdict(log, ['Spec'], 12, true), 'violates:TypeOK');
  assert.equal(verdict(log, ['Spec'], 0, false), 'error');
  // A drained queue is a complete exploration: the violation set is the
  // verdict either way.
  const drained = 'Invariant TypeOK is violated.\n0 states left on queue.';
  assert.equal(verdict(drained, ['Spec'], 0, false), 'violates:TypeOK');
  // A fatal exit is no verdict, whatever the log lists.
  for (const stopsAtFirst of [true, false]) assert.equal(verdict(drained, ['Spec'], 255, stopsAtFirst), 'error');
});

test('an unmatched --only filter is a defect, not an empty success', () => {
  const mutants = [
    { id: 'TokenFlow.tla:InclusiveReady:eq->neq#1' },
    { id: 'ZeebeTokenFlow.tla:CorrelateEvent:and->or#2' },
  ];
  // No filter selects everything.
  assert.equal(selectMutants(mutants, null).length, 2);
  // A matching substring selects.
  assert.deepEqual(selectMutants(mutants, 'InclusiveReady').map((m) => m.id), ['TokenFlow.tla:InclusiveReady:eq->neq#1']);
  // A typo / a renamed guard matches nothing and must throw, never exit 0
  // having run zero mutants.
  assert.throws(() => selectMutants(mutants, 'InclusiveRedy'), /--only "InclusiveRedy" matched no mutant/);
  assert.throws(() => selectMutants(mutants, 'InclusiveRedy'), /Closest: TokenFlow\.tla:InclusiveReady:eq->neq#1/);
});

test('an incompletely specified next state is a kill (#5296)', () => {
  // TLC 2.19 on `Done == completed \\/ UNCHANGED vars` (TokenFlow.tla:Done:and->or#1).
  const log = `Error: Successor state is not completely specified by action Done of the next-state relation. The following variables are not assigned: completed, fireCount, joinOpen, joinTokens, pending, premature, waiting.

Error: The behavior up to this point is:
State 12: <Done line 308, col 8 to line 308, col 11 of module TokenFlow>
/\\ completed = null
32 states generated, 15 distinct states found, 0 states left on queue.`;
  assert.equal(verdict(log, ['Spec'], 12, true), 'error');
  assert.equal(classifyError(log), 'unspecified');
  // Only TLC's own message counts, not any trace with a null in it.
  assert.equal(classifyError('State 12: <Done>\n/\\ completed = null'), null);
});

test('a mutant without a verdict is reported after the remaining mutants have run (#5296)', async () => {
  const tried = [];
  const mutants = ['a', 'b', 'c', 'd'].map((id) => ({ id }));
  const r = await runAll(mutants, 1, async ({ id }) => {
    tried.push(id);
    if (id === 'b') throw new MutantError('unclassified TLC error');
    return id === 'd' ? { killed: false } : { killed: true, by: id === 'c' ? 'invalid' : 'M', got: 'x' };
  }, () => {});
  assert.deepEqual(tried, ['a', 'b', 'c', 'd']);
  assert.deepEqual(r.errors, [{ id: 'b', message: 'unclassified TLC error' }]);
  assert.deepEqual(r.survivors.map((m) => m.id), ['d']);
  assert.equal(r.invalid, 1);
});

test('a harness defect still stops the run', async () => {
  await assert.rejects(
    runAll([{ id: 'a' }], 1, async () => { throw new TypeError('boom'); }, () => {}), /boom/);
});

test('a justification is not stale because its mutant had no verdict', () => {
  const entry = [{ id: 'a', reason: 'equivalent' }];
  assert.deepEqual(judge([], new Set(['a']), entry, new Set(['a'])), []);
  assert.match(judge([], new Set(['a']), entry)[0], /stale/);
});

test('the bullet that opens a list is not an operator to mutate (#5296)', () => {
  const ids = (body) => mutantsOf('T.tla', `---- MODULE T ----\n${body}\nNext == A\n====\n`)
    .filter((m) => /and->or|or->and/.test(m.id)).length;
  assert.equal(ids('A ==\n    LET x == 1 IN\n    /\\ B\n'), 0);
  assert.equal(ids('A == IF C THEN /\\ B ELSE \\/ D\n'), 0);
  assert.equal(ids('A == B /\\ C\n'), 1);
});

test('only the invariants of an expected verdict are left without the properties', () => {
  assert.equal(safetyWant('pass', ['Termination']), 'pass');
  assert.equal(safetyWant('violates:Termination', ['Termination']), 'pass');
  assert.equal(safetyWant('violates:NoStuck,Termination', ['Termination']), 'violates:NoStuck');
});

const PASS = { code: 0, log: 'Model checking completed. No error has been found.\n0 states left on queue.\n' };
const KILL = { code: 12, log: 'Error: Invariant Safe is violated.\n0 states left on queue.\n' };
const OOM = { code: 1, log: 'Error: Java ran out of memory.\n' };
const model = (name) => ({ model: name, want: 'pass', properties: ['Termination'], cfg: 'full', safetyCfg: 'safety', stopsAtFirst: true });
const scripted = (runs, seen = []) => async (m, cfg) => {
  seen.push(`${m.model}/${cfg}`);
  return runs[`${m.model}/${cfg}`];
};

test('a model TLC cannot finish is checked again with the invariants only (#5296)', async () => {
  const r = await checkMutant({ id: 'x' }, [model('M1')], scripted({ 'M1/full': OOM, 'M1/safety': KILL }));
  assert.equal(r.killed, true);
  assert.match(r.by, /M1\[invariants only\]/);
});

test('an inconclusive model never makes a survivor, and a later model can still kill (#5296)', async () => {
  const runs = { 'M1/full': OOM, 'M1/safety': PASS, 'M2/full': KILL };
  assert.equal((await checkMutant({ id: 'x' }, [model('M1'), model('M2')], scripted(runs))).by, 'M2');
  await assert.rejects(checkMutant({ id: 'x' }, [model('M1'), model('M2')], scripted({ ...runs, 'M2/full': PASS })), MutantError);
});

test('a temporal formula TLC cannot handle is a known limit (#5296)', async () => {
  // TLC 2.19 on TokenFlow.tla:Target:eq->neq#1.
  const log = `Error: TLC cannot handle the temporal formula line 323, col 8 to line 323, col 39 of module TokenFlow:
TLC cannot handle the temporal formula line 323, col 28 to line 323, col 39 of module TokenFlow`;
  const r = await checkMutant({ id: 'x' }, [model('M1')], scripted({ 'M1/full': { code: 1, log }, 'M1/safety': KILL }));
  assert.match(r.by, /M1\[invariants only\]/);
});

test('an unknown TLC error stays fatal even when another check would kill the mutant (#5296)', async () => {
  const UNKNOWN = { code: 1, log: 'Error: something TLC never said before\n' };
  const check = (runs) => checkMutant({ id: 'x' }, [model('M1'), model('M2')], scripted(runs));
  const fatal = (e) => e instanceof MutantError && /M1 for mutant x[^]*never said before/.test(e.message);
  // The invariants-only run, then a later model, would kill it.
  await assert.rejects(check({ 'M1/full': UNKNOWN, 'M1/safety': KILL }), fatal);
  await assert.rejects(check({ 'M1/full': UNKNOWN, 'M1/safety': PASS, 'M2/full': KILL }), fatal);
  // The invariants-only run is itself the unknown one.
  await assert.rejects(check({ 'M1/full': OOM, 'M1/safety': UNKNOWN, 'M2/full': KILL }), fatal);
});

test('a mutant every model finishes without noticing survives', async () => {
  const seen = [];
  assert.deepEqual(await checkMutant({ id: 'x' }, [model('M1')], scripted({ 'M1/full': PASS }, seen)), { killed: false });
  assert.deepEqual(seen, ['M1/full']);
});

test('the extra graphs are well-formed and not already within the CI bound (#5296)', () => {
  for (const s of EXTRA_SKELETONS) assert.ok(wellFormed(s.kinds, s.edges));
  const ids = tier2Graphs().map((g) => g.id);
  assert.equal(new Set(ids).size, ids.length);
});
