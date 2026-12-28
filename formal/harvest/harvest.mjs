#!/usr/bin/env node
// Harvests the Zeebe engine-test process models into the parity corpus (#1249).
//
//   node formal/harvest/harvest.mjs <zeebe-test-checkout> [--out formal/harvest/corpus]
//
// `zeebe/engine/src/test` builds thousands of processes with the fluent builder
// `Bpmn.createExecutableProcess(id).startEvent()...done()` and asserts on the
// record stream. This harvester reuses Camunda's own edge-case catalogue:
//
//   1. SCAN   — walk the pinned test sources (fetch-tests.sh) for
//               `Bpmn.createExecutableProcess(...)` chains.
//   2. PARSE  — statically resolve each chain into an ordered IR of builder
//               calls. Only chains built ENTIRELY from statically resolvable
//               no-arg / string-literal builder calls are harvested; a chain
//               that uses a lambda (`serviceTask("t", b -> …)`), a variable
//               process id, a helper method, or a non-builder call is recorded
//               UNPARSEABLE (it cannot be reproduced faithfully).
//   3. SERIALISE — replay the IR through the REAL Zeebe model API
//               (tools/HarvestExtract.java, compiled against the pinned
//               zeebe-bpmn-model jar) so the BPMN XML is exactly what Zeebe's
//               own builder emits.
//
// The output is a derived artifact: never hand-edit it. Regenerate after a pin
// bump. The result feeds normalise.mjs (BPMN+DI + scenario) and run.mjs (the
// Nano differential).

import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, readdirSync, readFileSync, renameSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { join, dirname, relative } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const PIN = JSON.parse(readFileSync(join(here, 'zeebe-test-pin.json'), 'utf8'));

export class HarvestError extends Error {}

// ---------------------------------------------------------------------------
// Java source tokenising (comments/strings preserved enough to find chains)
// ---------------------------------------------------------------------------

/** Strip comments (line numbers preserved) so chain detection is not fooled by
 * commented-out code. String literals are kept (they carry ids/conditions). */
export function stripComments(src) {
  let out = '';
  let i = 0;
  while (i < src.length) {
    const c = src[i];
    const n = src[i + 1];
    if (c === '"') {
      if (src.startsWith('"""', i)) {
        const end = src.indexOf('"""', i + 3);
        const stop = end < 0 ? src.length : end + 3;
        out += src.slice(i, stop);
        i = stop;
        continue;
      }
      let j = i + 1;
      while (j < src.length && src[j] !== '"' && src[j] !== '\n') j += src[j] === '\\' ? 2 : 1;
      out += src.slice(i, j + 1);
      i = j + 1;
    } else if (c === '/' && n === '/') {
      while (i < src.length && src[i] !== '\n') { out += ' '; i++; }
    } else if (c === '/' && n === '*') {
      const end = src.indexOf('*/', i + 2);
      const stop = end < 0 ? src.length : end + 2;
      out += src.slice(i, stop).replace(/[^\n]/g, ' ');
      i = stop;
    } else {
      out += c;
      i++;
    }
  }
  return out;
}

// ---------------------------------------------------------------------------
// Fluent-chain extraction
// ---------------------------------------------------------------------------

// The builder methods that ADVANCE the chain and that we can replay through the
// Zeebe model API. Each maps to a HarvestExtract reflective invoke. Anything
// not in this set (or used with an unresolvable argument) makes the chain
// unparseable.
const REPLAYABLE = new Set([
  // element builders
  'startEvent', 'endEvent', 'serviceTask', 'sendTask', 'receiveTask',
  'userTask', 'businessRuleTask', 'scriptTask', 'manualTask', 'task',
  'callActivity', 'subProcess', 'adHocSubProcess',
  'exclusiveGateway', 'parallelGateway', 'inclusiveGateway', 'eventBasedGateway',
  'intermediateCatchEvent', 'intermediateThrowEvent', 'boundaryEvent',
  // chain navigation
  'moveToNode', 'moveToActivity', 'moveToLastGateway',
  'moveToLastExclusiveGateway', 'moveToLastParallelGateway',
  'moveToLastInclusiveGateway', 'connectTo', 'sequenceFlowId',
  // sub-process body entry (the `subProcess(id, s -> s.multiInstance(…)
  //   .embeddedSubProcess().startEvent()…)` shape — the MI config lambda
  // returns the sub-process builder, then `.embeddedSubProcess()` opens the
  // body the rest of the chain builds into)
  'embeddedSubProcess', 'subProcessDone',
  // flow / element configuration
  'conditionExpression', 'condition', 'defaultFlow', 'name',
  // event definitions (no-arg / string)
  'message', 'signal', 'timerWithDuration', 'timerWithDate', 'timerWithCycle',
  'errorEventDefinition', 'escalationEventDefinition', 'compensateEventDefinition',
  'terminateEventDefinition', 'cancelEventDefinition', 'linkEventDefinition',
  'messageEventDefinition', 'signalEventDefinition', 'conditionalEventDefinition',
  // message config (inside a `message(m -> …)` lambda)
  'zeebeCorrelationKey', 'zeebeCorrelationKeyExpression', 'nameExpression',
  // zeebe extensions (string)
  'zeebeJobType', 'zeebeJobRetries', 'zeebeTaskHeader',
  'zeebeCalledElement', 'zeebeProcessId', 'zeebeAssignee', 'zeebeCandidateGroups',
  'zeebeFormKey', 'zeebeTaskSchedule', 'zeebeDueDate', 'zeebeFollowUpDate',
  'zeebeInput', 'zeebeOutput', 'zeebeProperty',
  'zeebeResultVariable', 'zeebeResultCollection', 'zeebeLoopCardinality',
  'zeebeCollection', 'zeebeElementVariable', 'zeebeCompletionCondition',
  'zeebeCancelRemainingInstances', 'zeebeActiveElementsCollection',
  'zeebeCalledDecision', 'zeebeDecisionId', 'zeebeVersionTag',
  'zeebeBindingType', 'zeebePriority', 'zeebeExecutionListener',
  'zeebeTaskListener', 'zeebeUserTaskFormId', 'zeebeIsStartableViaMessage',
  // multi-instance loop characteristics (#1524). `multiInstance` takes the
  // nested config lambda (resolved one level deep — see resolveLambda); the
  // rest are its flat config calls, replayed onto the MI builder the
  // `multiInstance` invoke returns (sequential/parallel/cardinality/
  // completionCondition are the standard BPMN attributes, the zeebe* ones the
  // `zeebe:loopCharacteristics` extension).
  'multiInstance', 'sequential', 'parallel', 'cardinality', 'completionCondition',
  'zeebeInputCollection', 'zeebeInputCollectionExpression', 'zeebeInputElement',
  'zeebeOutputCollection', 'zeebeOutputElement', 'zeebeOutputElementExpression',
  // activity-level io-mapping input/output with a FEEL expression source (the
  // MI loopCounter export + container-variable propagation tests use them); the
  // two-arg (expression, target) form.
  'zeebeInputExpression', 'zeebeOutputExpression',
  // generic element-scoped
  'id', 'documentation', 'camundaAsyncBefore', 'camundaAsyncAfter',
]);

// Methods that, when present, ALWAYS make the chain unparseable: they take a
// lambda/Consumer, a non-literal, or mutate the model in a way we cannot
// reproduce by replaying a flat call list.
const UNSUPPORTED_HINTS = [
  /\.zeebeJobType\s*\(\s*[^"']/, // zeebeJobType(<expr>) — only literal supported
];

/**
 * Extract the argument list text of the call that starts at `open` (the index of
 * `(`). Returns { args, end } where `end` is just past the matching `)`, or null.
 */
function callArgs(src, open) {
  let depth = 0;
  let i = open;
  const start = i;
  for (; i < src.length; i++) {
    const c = src[i];
    if (c === '"' || c === "'") {
      const q = c;
      i++;
      while (i < src.length && src[i] !== q) i += src[i] === '\\' ? 2 : 1;
    } else if (c === '(') depth++;
    else if (c === ')' && --depth === 0) {
      return { args: src.slice(start + 1, i), end: i + 1 };
    }
  }
  return null;
}

/** Split a top-level argument list on commas (respecting nesting/quotes). */
export function splitArgs(argText) {
  const args = [];
  let depth = 0;
  let cur = '';
  for (let i = 0; i < argText.length; i++) {
    const c = argText[i];
    if (c === '"' || c === "'") {
      const q = c;
      cur += c;
      i++;
      // Copy an escape sequence WHOLE (`\\"` keeps both chars): skipping the
      // escaped char here corrupted literals like `"= contains(s,\\"b\\")"`
      // into a backspace control char that the XML writer rejects.
      while (i < argText.length && argText[i] !== q) {
        if (argText[i] === '\\' && i + 1 < argText.length) { cur += argText[i] + argText[i + 1]; i += 2; }
        else { cur += argText[i]; i++; }
      }
      cur += argText[i] ?? '';
    } else if (c === '(' || c === '[' || c === '{') { depth++; cur += c; }
    else if (c === ')' || c === ']' || c === '}') { depth--; cur += c; }
    else if (c === ',' && depth === 0) { args.push(cur); cur = ''; }
    else cur += c;
  }
  if (cur.trim() !== '') args.push(cur);
  return args.map((a) => a.trim());
}

/** Unescape a Java string literal body (the part between quotes). */
export function javaUnescape(body) {
  let out = '';
  for (let i = 0; i < body.length; i++) {
    const c = body[i];
    if (c !== '\\') { out += c; continue; }
    const e = body[++i];
    switch (e) {
      case 'n': out += '\n'; break;
      case 't': out += '\t'; break;
      case 'r': out += '\r'; break;
      case 'b': out += '\b'; break;
      case 'f': out += '\f'; break;
      case '"': out += '"'; break;
      case "'": out += "'"; break;
      case '\\': out += '\\'; break;
      case 'u': out += String.fromCharCode(parseInt(body.substr(i + 1, 4), 16)); i += 4; break;
      default: out += e;
    }
  }
  return out;
}

/**
 * Resolve one argument expression to a replayable value (string / number /
 * boolean), or return UNRESOLVED. String literals, numeric literals, booleans,
 * concatenations of string literals, and identifiers bound to a `static final`
 * constant (or a `final` local) in the same file are replayable.
 *
 * A bare lowercase identifier that is NOT a declared constant (e.g. `jobType` —
 * in the Zeebe tests an instance field assigned in `@Before`, or a helper
 * parameter) resolves to a PLACEHOLDER equal to its own name: its exact runtime
 * value cannot influence the harvested MODEL's structure (it is only ever a job
 * type / element id / variable name the scenario driver treats as opaque), so
 * reproducing it faithfully is not required — but dropping the whole chain over
 * it (the pre-#1524 behaviour) needlessly unparseables the model. An UPPERCASE
 * identifier (the constant naming convention) that is NOT declared stays
 * UNRESOLVED: it names a constant the harvester failed to resolve, which is a
 * real fidelity gap, not a runtime value.
 */
const UNRESOLVED = Symbol('unresolved');
export function resolveArg(expr, constants = {}) {
  const t = expr.trim();
  // concatenation of string literals: "a" + "b" — checked BEFORE the single
  // literal, since a concatenation also starts and ends with a quote.
  if (/^"([^"\\]|\\.)*"(\s*\+\s*"([^"\\]|\\.)*")+$/.test(t)) {
    // split on the top-level `+` between literals and concatenate the parts
    const parts = t.split(/"\s*\+\s*"/);
    // first part starts with `"`, last ends with `"`, middle parts are bare
    return parts
      .map((p, idx) => {
        let body = p;
        if (idx === 0) body = body.slice(1); // strip leading quote
        if (idx === parts.length - 1) body = body.slice(0, -1); // strip trailing quote
        return javaUnescape(body);
      })
      .join('');
  }
  // string literal
  if (t.startsWith('"') && t.endsWith('"') && t.length >= 2) {
    return javaUnescape(t.slice(1, -1));
  }
  if (/^-?\d+$/.test(t)) return parseInt(t, 10);
  if (/^-?\d+\.\d+$/.test(t)) return parseFloat(t);
  if (t === 'true') return true;
  if (t === 'false') return false;
  // A `static final String X = "..."` constant in the same file (e.g. PROCESS_ID).
  if (/^[A-Za-z_$][A-Za-z0-9_$]*$/.test(t) && Object.hasOwn(constants, t)) {
    return constants[t];
  }
  // A non-constant lowercase identifier (a runtime value like `jobType`):
  // placeholder, per the doc comment. camelCase / lowercase only — an UPPERCASE
  // identifier is the constant convention and stays UNRESOLVED when undeclared.
  if (/^[a-z_$][A-Za-z0-9_$]*$/.test(t)) {
    return t;
  }
  return UNRESOLVED;
}

/**
 * Collect the `static final String`/`int` constants a test file declares, so a
 * chain that names `PROCESS_ID` (the overwhelmingly common pattern) resolves to
 * its literal. Also collects `final String x = "..."` LOCALS (the Zeebe tests
 * bind the process id / job type / variable names to `final` locals before the
 * builder chain — e.g. MultiInstanceActivityTest's nested-MI test). Only
 * single-literal initialisers are collected.
 */
export function collectConstants(src, scope = null) {
  const constants = {};
  // static final fields (class level) and plain final locals (method level).
  // The local form also covers `final var x = "..."`.
  for (const d of constantDecls(src)) {
    // A method-local `final` binds only within its own method (#1713): with a
    // `scope` {from, to} only the locals declared inside it are kept, so a
    // local in one test method cannot shadow a runtime field (`jobType`) in
    // another. Without a scope every declaration is collected (legacy/test use).
    if (scope && d.local && !(d.index >= scope.from && d.index < scope.to)) continue;
    constants[d.name] = d.value;
  }
  return constants;
}

/** Every single-literal `final` declaration: { name, value, index, local }
 * where `local` = declared inside a method body (brace depth >= 2). */
function constantDecls(src) {
  const re = /\b(?:static\s+)?final\s+(?:String|int|long|boolean|var)\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*=\s*("(?:[^"\\]|\\.)*"|-?\d+|true|false)\s*;/g;
  const out = [];
  let m;
  while ((m = re.exec(src))) {
    const v = resolveArg(m[2]);
    if (v !== UNRESOLVED) out.push({ name: m[1], value: v, index: m.index, local: insideCode(src, m.index) });
  }
  return out;
}

/**
 * True when `at` sits inside a method/block body (quote-aware), as opposed to
 * directly in a class body — a nested class's fields are class-level, not
 * method locals, however deep the class nests.
 */
function insideCode(src, at) {
  const stack = []; // per open `{`: true = class-like body, false = code block
  let headerStart = 0;
  for (let i = 0; i < at; i++) {
    const c = src[i];
    if (c === '"' || c === "'") {
      const q = c;
      i++;
      while (i < at && src[i] !== q) i += src[i] === '\\' ? 2 : 1;
    } else if (c === '{') {
      const header = src.slice(headerStart, i);
      stack.push(/\b(?:class|interface|enum|record)\b/.test(header) && !/[)]\s*$/.test(header));
      headerStart = i + 1;
    } else if (c === '}') { stack.pop(); headerStart = i + 1; }
    else if (c === ';') headerStart = i + 1;
  }
  return stack.some((cls) => !cls);
}

/**
 * True when `text` (literal-masked Java) contains a FREE reference to the
 * identifier `name`: an occurrence not preceded by `.` and not bound by an
 * enclosing lambda parameter of the same name (#2305 review). A lambda's
 * parameters bind from its parameter list to the end of its body — the first
 * unmatched closer, or a top-level `,`/`;` of an expression body.
 */
export function freeRefs(text, name) {
  const occ = new RegExp(`(?<![A-Za-z0-9_$.])${esc(name)}(?![A-Za-z0-9_$])`, 'g');
  const bound = [];
  const arrow = /->/g;
  let a;
  while ((a = arrow.exec(text))) {
    const before = text.slice(0, a.index);
    let params;
    let pstart;
    const single = /([A-Za-z_$][A-Za-z0-9_$]*)\s*$/.exec(before);
    const list = /\(([^()]*)\)\s*$/.exec(before);
    if (list) { params = list[1].split(',').map((p) => p.trim().split(/\s+/).pop()); pstart = list.index; }
    else if (single) { params = [single[1]]; pstart = single.index; }
    else continue;
    if (!params.includes(name)) continue;
    let depth = 0;
    let end = text.length;
    let i = a.index + 2;
    while (i < text.length && /\s/.test(text[i])) i++;
    const block = text[i] === '{';
    for (; i < text.length; i++) {
      const c = text[i];
      if (c === '(' || c === '{' || c === '[') depth++;
      else if (c === ')' || c === '}' || c === ']') {
        if (depth === 0) { end = i; break; }
        depth--;
        if (block && depth === 0) { end = i + 1; break; }
      } else if (!block && depth === 0 && (c === ',' || c === ';')) { end = i; break; }
    }
    bound.push([pstart, end]);
  }
  let m;
  while ((m = occ.exec(text))) {
    const p = m.index;
    if (!bound.some(([s0, e]) => p >= s0 && p < e)) return true;
  }
  return false;
}

/**
 * Collect the named `Consumer<…>` fields a test file declares as a single
 * config lambda — the Zeebe MI tests bind the shared multi-instance config to a
 * `private static final Consumer<MultiInstanceLoopCharacteristicsBuilder>
 * INPUT_VARIABLE_BUILDER = m -> m.zeebeInputCollectionExpression(..)…;` and then
 * reference it by name (or `.andThen(...)`-compose it) inside the builder chain.
 * Returns `{ name: <lambda expr text> }` so resolveArg can substitute the lambda
 * where the chain references the field. Only a single-lambda initialiser is
 * collected; anything else (a method reference, an `.andThen` at declaration) is
 * not statically replayable and is skipped.
 */
export function collectConsumers(src) {
  const consumers = {};
  for (const d of collectConsumerDecls(src)) consumers[d.name] = d.expr;
  return consumers;
}

/**
 * Every `Consumer<…> NAME = <lambda>;` declaration in `src`, with its offset
 * (`at`, the start of the match) and the end of its declarator (`end`, just
 * after `=`) — the single declaration scan behind collectConsumers and the
 * scope-aware visibleConsumers (#2305).
 */
export function collectConsumerDecls(src) {
  const decls = [];
  // `Consumer<...> NAME = <lambda>;` — the lambda runs to the terminating `;`
  // at depth 0 (the field initializer). Capture the raw lambda expression.
  const re = /\bConsumer\s*<[^>]*>\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*=\s*/g;
  let m;
  while ((m = re.exec(src))) {
    const start = m.index + m[0].length;
    // The lambda must begin here (identifier or `(` then `->`); scan to the
    // top-level `;` that ends the initialiser.
    let i = start;
    let depth = 0;
    let end = -1;
    for (; i < src.length; i++) {
      const c = src[i];
      if (c === '"' || c === "'") {
        const q = c;
        i++;
        while (i < src.length && src[i] !== q) i += src[i] === '\\' ? 2 : 1;
      } else if (c === '(' || c === '{' || c === '[') depth++;
      else if (c === ')' || c === '}' || c === ']') depth--;
      else if (c === ';' && depth === 0) { end = i; break; }
    }
    if (end < 0) continue;
    const expr = unwrapConsumerExpr(src.slice(start, end), src);
    // Only a bare lambda (contains `->`, no top-level `.andThen` composition).
    if (!expr.includes('->')) continue;
    decls.push({ name: m[1], expr, at: m.index, end: start });
  }
  return decls;
}

/**
 * The named Consumers visible at offset `at` of `src` (comment-stripped), as
 * `{ consumers, ambiguous }` (#2305). A Consumer declared as a local only binds
 * inside its own method, while its block is still open — never file-wide,
 * where a same-named local of another method would silently replace it. A
 * class-level Consumer binds unless a parameter or local of the enclosing
 * method shadows it. When the owner of a name cannot be decided (two
 * candidate declarations in scope, e.g. same-named fields of two nested
 * classes), or the lambda indirectly reads a runtime-parameterised Consumer
 * field (whose value differs per `@Parameters` row), the name is not bound
 * and `ambiguous[name]` carries the diagnostic instead of guessing.
 */
export function visibleConsumers(src, decls, at, paramFields = []) {
  const code = maskLiterals(src);
  const byName = new Map();
  for (const d of decls) {
    if (!byName.has(d.name)) byName.set(d.name, []);
    byName.get(d.name).push(d);
  }
  // Bind every Consumer name as seen from source position `pos`: a
  // `Map name -> decl` plus `ambiguous[name]` diagnostics. A position outside
  // any method (a field initialiser) sees only class-level declarations.
  const bindAt = (pos) => {
    const chosen = new Map();
    const amb = {};
    const posOwner = enclosingMethod(src, pos);
    for (const [name, ds] of byName) {
      const locals = [];
      const fields = [];
      for (const d of ds) {
        // A declaration directly in a class body (including a local or
        // anonymous class inside a method) is a field, visible regardless of
        // order; only a method-body declaration is a local (#2305 review).
        const owner = inClassBody(code, d.at) ? null : enclosingMethod(src, d.at);
        if (owner === null) fields.push(d);
        else if (d.at < pos && posOwner !== null && posOwner.outerIndex === owner.outerIndex &&
          scopeOpen(code, d.end, pos, false) &&
          // A parameter of a method nested inside the local's scope (an
          // anonymous/local-class method) shadows the captured local.
          !enclosingMethods(src, pos).some((m) => m.index > d.at && m.params.includes(name))) locals.push(d);
      }
      // A field of a local/anonymous class enclosing `pos` shadows outer
      // locals and outer fields; only a local declared inside that class
      // (in one of its methods) still wins (#2305 review).
      const inner = posOwner === null ? -1 : nestedClassFieldBrace(code, pos, name);
      if (inner >= 0) {
        const innerLocals = locals.filter((d) => d.at > inner);
        if (innerLocals.length === 0) {
          const own = fields.filter((d) => classBodyBrace(code, d.at) === inner);
          if (own.length === 1 && resolvesToFieldOf(code, pos, name, inner)) chosen.set(name, own[0]);
          continue; // shadowed by a non-Consumer inner field, or by an inner parameter/local
        }
        locals.length = 0;
        locals.push(...innerLocals);
      }
      // Nested shadowing: a local of an anonymous/local-class method nested in
      // the outer local's scope is the innermost binding and wins, as in Java.
      // Only locals of the same innermost method remain candidates; two of
      // those still in scope cannot be told apart and are diagnosed (#2305).
      if (locals.length > 1) {
        const depth = (d) => enclosingMethod(src, d.at).index;
        const deepest = Math.max(...locals.map(depth));
        const innermost = locals.filter((d) => depth(d) === deepest);
        locals.length = 0;
        locals.push(...innermost);
      }
      // A later non-Consumer local or lambda parameter of the same name (e.g.
      // in an anonymous-class method) shadows the chosen Consumer local.
      if (locals.length === 1 && shadowedByLocal(code, locals[0].end, pos, name)) continue;
      if (locals.length === 1) chosen.set(name, locals[0]);
      else if (locals.length > 1) {
        amb[name] = `ambiguous-consumer-owner: ${name} (${locals.length} locals in scope)`;
      } else if (fields.length === 0) continue;
      else if (posOwner !== null && !resolvesToField(code, pos, name)) continue; // shadowed by a parameter/local
      else if (fields.length > 1) {
        amb[name] = `ambiguous-consumer-owner: ${name} (${fields.length} class-level declarations)`;
      } else chosen.set(name, fields[0]);
    }
    return { chosen, amb };
  };
  const chain = bindAt(at);
  const consumers = {};
  const ambiguous = { ...chain.amb };
  const chosenDecl = new Map();
  for (const [name, d] of chain.chosen) {
    const masked = maskLiterals(d.expr);
    // A local or parameter visible at the declaration shadows the runtime
    // field, so only a read that resolves to the field is indirect (#2305 review).
    const indirect = paramFields.find((f) => freeRefs(masked, f) && resolvesToField(code, d.at, f));
    if (indirect !== undefined) {
      ambiguous[name] = `indirect-parameterised-consumer: ${name} reads ${indirect}`;
      continue;
    }
    consumers[name] = d.expr;
    chosenDecl.set(name, d);
  }
  // A Consumer's captured names resolve at its DECLARATION site (Java's
  // lexical scoping), but the chain substitutes them from the CHAIN site's
  // bindings. Compare the two for every chosen Consumer, field or local,
  // and diagnose any difference rather than rebind the capture (#2305
  // review). A captured name bound to no Consumer at either site (e.g. a
  // String constant, with a same-named Consumer local only in an unrelated
  // method) is not a Consumer capture and is left alone.
  for (const [name, d] of chosenDecl) {
    const masked = maskLiterals(d.expr);
    const declSite = bindAt(d.at);
    for (const other of byName.keys()) {
      if (other === name || !freeRefs(masked, other)) continue;
      const atDecl = declSite.chosen.get(other) ?? (other in declSite.amb ? 'ambiguous' : undefined);
      const atChain = chain.chosen.get(other) ?? (other in chain.amb ? 'ambiguous' : undefined);
      if (atDecl === undefined && atChain === undefined) continue;
      if (atDecl !== atChain || atDecl === 'ambiguous') {
        delete consumers[name];
        ambiguous[name] = `consumer-capture-mismatch: ${name} captures ${other}`;
        break;
      }
    }
  }
  return { consumers, ambiguous };
}

/**
 * Unwrap the identity helper the Zeebe MI tests route a Consumer through —
 *   INPUT_VARIABLE_BUILDER = multiInstance(m -> m.zeebeInput…)
 * where `private static Consumer<…> multiInstance(Consumer<…> b) { return b; }`
 * — to reach the lambda it returns. Any other expression is returned trimmed.
 * The single canonical unwrap for both named Consumer fields and the
 * `@Parameterized.Parameters` rows (#1713).
 */
function unwrapConsumerExpr(raw, src) {
  const expr = raw.trim();
  if (/^[A-Za-z_$][A-Za-z0-9_$]*\s*\(/.test(expr)) {
    const ca = callArgs(expr, expr.indexOf('('));
    if (ca && ca.end === expr.length) {
      const inner = ca.args.trim();
      // Unwrap only a helper PROVEN to be the identity; any other
      // lambda-taking helper may transform its Consumer, so the expression
      // stays unresolved rather than being harvested as its argument (#2264 review).
      if (inner.includes('->')) {
        return isIdentityHelper(src, expr.slice(0, expr.indexOf('(')).trim()) ? inner : '';
      }
    }
  }
  return expr;
}

/**
 * True when EVERY declaration of method `name` in `src` is a one-parameter
 * method whose body is exactly `return <thatParam>;` (and there is at least
 * one). An overload or any other body makes the helper non-identity.
 */
export function isIdentityHelper(src, name) {
  if (typeof src !== 'string') return false;
  const code = maskLiterals(src);
  const decl = new RegExp(`(?<![A-Za-z0-9_$.])${esc(name)}\\s*\\(([^()]*)\\)\\s*(?:throws\\s[^{;]*)?\\{`, 'g');
  let found = 0;
  let m;
  while ((m = decl.exec(code))) {
    // Skip call sites: a declaration is preceded by a return type.
    const before = code.slice(0, m.index).trimEnd();
    if (!/(?:[A-Za-z0-9_$\]]|(?<!-)>)$/.test(before) || /(?:^|[^A-Za-z0-9_$])(?:return|new|throw)$/.test(before)) continue;
    const params = m[1].trim();
    const pm = /^(?:final\s+)?[A-Za-z_$][A-Za-z0-9_$.]*\s*(?:<[^()]*>)?\s+([A-Za-z_$][A-Za-z0-9_$]*)$/.exec(params);
    if (!pm) return false;
    const open = m.index + m[0].length - 1;
    let depth = 0;
    let close = -1;
    for (let i = open; i < code.length; i++) {
      if (code[i] === '{') depth++;
      else if (code[i] === '}' && --depth === 0) { close = i; break; }
    }
    if (close < 0) return false;
    const body = code.slice(open + 1, close).trim();
    if (!new RegExp(`^return\\s+${esc(pm[1])}\\s*;$`).test(body)) return false;
    found++;
  }
  // A bodyless (abstract/interface) declaration has no visible body, so the
  // helper is not provably identity (#2305 review).
  const bodyless = new RegExp(`(?<![A-Za-z0-9_$.])${esc(name)}\\s*\\(([^()]*)\\)\\s*(?:throws\\s[^{;]*)?;`, 'g');
  while ((m = bodyless.exec(code))) {
    const before = code.slice(0, m.index).trimEnd();
    if (!/(?:[A-Za-z0-9_$\]]|(?<!-)>)$/.test(before) || /(?:^|[^A-Za-z0-9_$])(?:return|new|throw)$/.test(before)) continue;
    if (splitParams(m[1]).every((p) => /(?:[A-Za-z0-9_$\]]|(?<!-)>)\s+[A-Za-z_$][A-Za-z0-9_$]*$/.test(p))) return false;
  }
  return found > 0;
}

/**
 * Collect the RUNTIME-parameterised `Consumer<…>` fields of a JUnit4
 * `@RunWith(Parameterized.class)` test (#1713) — e.g. MultiInstanceActivityTest's
 *
 *   @Parameterized.Parameter(1) public Consumer<MultiInstanceLoopCharacteristicsBuilder> miBuilder;
 *   @Parameterized.Parameters public static Object[][] parameters() {
 *     return new Object[][] { {"parallel", multiInstance(m -> m.parallel()), …}, … };
 *   }
 *
 * A field like `miBuilder` has no static value, but its value per run IS
 * static: the `@Parameters` rows enumerate it. Returns
 *   { fields: [name…], rows: [{ label, consumers: { name: <lambda> } }] }
 * — one row per parameterisation, binding each Consumer field to that row's
 * lambda (label = the row's leading string literal, else `p<i>`). A row value
 * that is not a (helper-wrapped) lambda is left unbound, so a chain that needs
 * it stays unparseable rather than inventing behaviour. Returns null when the
 * file declares no parameterised Consumer field or no `Object[][]` rows.
 */
export function collectParameterisedConsumers(src) {
  const fieldRe = /@(?:Parameterized\.)?Parameter(?:\s*\(\s*(?:value\s*=\s*)?(\d+)\s*\))?\s+(?:(?:public|protected|private|final)\s+)*Consumer\s*<[^;=(){}]*>\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*;/g;
  const fieldIdx = [];
  let m;
  while ((m = fieldRe.exec(src))) fieldIdx.push({ name: m[2], index: m[1] === undefined ? 0 : Number(m[1]) });
  if (fieldIdx.length === 0) return null;
  const ann = /@(?:Parameterized\.)?Parameters\b/.exec(src);
  if (!ann) return null;
  const body = providerRows(src, ann.index);
  if (body === null) return null;
  const rows = [];
  const seen = new Set();
  const masked = maskLiterals(src);
  const reassigned = new Set(fieldIdx.map((f) => f.name).filter((n) => isFieldReassigned(masked, n)));
  const rowTexts = splitArgs(body).map((t) => t.trim()).filter((t) => t !== '');
  // A row that is not a `{…}` shorthand initializer (an explicit
  // `new Object[] {…}` or a row reference) cannot be decoded: reject the whole
  // provider rather than report a partial enumeration (#2264 review).
  if (rowTexts.some((r) => !r.startsWith('{') || !r.endsWith('}'))) return null;
  rowTexts.forEach((r, i) => {
    const cells = splitArgs(r.slice(1, -1));
    const lead = cells.length ? resolveArg(cells[0]) : UNRESOLVED;
    const sane = typeof lead === 'string' && /^"/.test(cells[0].trim())
      ? lead.replace(/[^A-Za-z0-9_-]+/g, '_') : '';
    // Labels become harvest ids, so they must be nonempty and unique: a
    // repeated or sanitize-colliding label gets its row index appended
    // (deterministic) instead of overwriting another parameterisation.
    let label = /[A-Za-z0-9]/.test(sane) ? sane : `p${i}`;
    if (seen.has(label)) label = `${label}-p${i}`;
    while (seen.has(label)) label = `${label}_`;
    seen.add(label);
    const consumers = {};
    for (const f of fieldIdx) {
      const cell = cells[f.index];
      if (cell === undefined) continue;
      // A field written anywhere besides its injection no longer holds the
      // row's value at every use, so it stays unbound (chain unresolved)
      // rather than substituting the original row lambda (#2264 review).
      if (reassigned.has(f.name)) continue;
      const expr = unwrapConsumerExpr(cell, src);
      if (expr.includes('->')) consumers[f.name] = expr;
    }
    rows.push({ label, consumers });
  });
  if (rows.length === 0) return null;
  return { fields: fieldIdx.map((f) => f.name), rows };
}

/**
 * True when `name` is the target of an assignment (`name = …`, `this.name = …`,
 * compound `name += …`) that is not a declaration initialiser. Conservative: a
 * shadowing local's assignment also counts, which only leaves chains unresolved.
 */
export function isFieldReassigned(code, name) {
  const re = new RegExp(`(?<![A-Za-z0-9_$])(this\\s*\\.\\s*)?${esc(name)}\\s*(?:[-+*/%&|^]|<<|>>>?)?=(?!=)`, 'g');
  let m;
  while ((m = re.exec(code))) {
    if (m[1]) return true;
    const before = code.slice(0, m.index).trimEnd();
    if (before.endsWith('.')) continue; // some other object's member
    // A declaration initialiser is preceded by its type (`Consumer<…> x =`, `var x =`).
    if (/(?:[A-Za-z0-9_$\]]|(?<!-)>)$/.test(before) && !/(?:^|[^A-Za-z0-9_$])(?:return|else|case)$/.test(before)) continue;
    return true;
  }
  return false;
}

/**
 * The `Object[][]` initializer body the `@Parameters` provider annotated at
 * `annAt` actually RETURNS, or null when that cannot be established statically.
 * Only the provider's own body is searched, and only its `return` expression
 * counts: `return new Object[][] {…};`, or `return X;` where `X` is a local
 * `Object[][] X = new Object[][] {…};` declared in that body. An unrelated
 * array elsewhere in the file (or an unused one inside the provider) never
 * supplies rows (#2264 review).
 */
function providerRows(src, annAt) {
  const head = /\b[A-Za-z_$][A-Za-z0-9_$]*\s*\([^()]*\)\s*(?:throws\s[^{;]*)?\{/g;
  head.lastIndex = annAt;
  const hm = head.exec(src);
  if (!hm) return null;
  const open = hm.index + hm[0].length - 1;
  const mbody = matchBrace(src, open);
  if (mbody === null) return null;
  const masked = maskLiterals(mbody);
  const rets = [...masked.matchAll(/\breturn\b/g)];
  if (rets.length !== 1) return null;
  const expr = statementText(mbody, rets[0].index + 'return'.length).trim();
  const arrRe = /^new\s+Object\s*\[\s*\]\s*\[\s*\]\s*\{/;
  const initOf = (e) => {
    const am = arrRe.exec(e);
    if (!am) return null;
    const b = matchBrace(e, am[0].length - 1);
    return b !== null && e.slice(am[0].length + b.length).trim() === '}' ? b : null;
  };
  if (arrRe.test(expr)) return initOf(expr);
  if (!/^[A-Za-z_$][A-Za-z0-9_$]*$/.test(expr)) return null;
  const decl = new RegExp(`\\bObject\\s*\\[\\s*\\]\\s*\\[\\s*\\]\\s+${esc(expr)}\\s*=`, 'g');
  const decls = [...masked.matchAll(decl)];
  if (decls.length !== 1) return null;
  // The local must be used only by its declaration and the `return`: any other
  // use (a reassignment, `rows[i][k] = …`, passing it to a mutator) could change
  // the returned value, so the provider is rejected (#2264 review).
  const uses = masked.match(new RegExp(`(?<![A-Za-z0-9_$.])${esc(expr)}(?![A-Za-z0-9_$])`, 'g')) || [];
  if (uses.length !== 2) return null;
  const d = decls[0];
  return initOf(statementText(mbody, d.index + d[0].length).trim());
}

/** `src` with the contents of string/char literals blanked to spaces (offsets preserved). */
export function maskLiterals(src) {
  let out = '';
  for (let i = 0; i < src.length; i++) {
    const c = src[i];
    if (c === '"' || c === "'") {
      let j = i + 1;
      while (j < src.length && src[j] !== c) j += src[j] === '\\' ? 2 : 1;
      j = Math.min(j, src.length - 1);
      out += c + ' '.repeat(Math.max(0, j - i - 1)) + (j > i ? src[j] : '');
      i = j;
    } else out += c;
  }
  return out;
}

/** The text between the `{` at `open` and its matching `}` (quote-aware), or null. */
function matchBrace(src, open) {
  let depth = 0;
  for (let i = open; i < src.length; i++) {
    const c = src[i];
    if (c === '"' || c === "'") {
      const q = c;
      i++;
      while (i < src.length && src[i] !== q) i += src[i] === '\\' ? 2 : 1;
    } else if (c === '{') depth++;
    else if (c === '}' && --depth === 0) return src.slice(open + 1, i);
  }
  return null;
}

// Calls that move the replay onto a different builder than their receiver.
const RECEIVER_ADVANCING = new Set([
  'startEvent', 'endEvent', 'serviceTask', 'sendTask', 'receiveTask',
  'userTask', 'businessRuleTask', 'scriptTask', 'manualTask', 'task',
  'callActivity', 'subProcess', 'adHocSubProcess',
  'exclusiveGateway', 'parallelGateway', 'inclusiveGateway', 'eventBasedGateway',
  'intermediateCatchEvent', 'intermediateThrowEvent', 'boundaryEvent',
  'moveToNode', 'moveToActivity', 'moveToLastGateway',
  'moveToLastExclusiveGateway', 'moveToLastParallelGateway',
  'moveToLastInclusiveGateway', 'connectTo', 'embeddedSubProcess', 'subProcessDone',
]);

/** True when replaying `calls` leaves the replay on a different builder than it started on. */
function changesReceiver(calls) {
  let open = 0;
  for (const c of calls) {
    if (c.m === 'pop') { open--; continue; }
    if (open === 0 && RECEIVER_ADVANCING.has(c.m)) return true;
    if (opensNestedScope(c.m)) open++;
  }
  return open !== 0;
}

// Sentinel marking that a lambda argument already pushed its calls (see parseChain).
const LAMBDA_CONSUMED = Symbol('lambda-consumed');

/**
 * Resolve a single-parameter configuration lambda whose body is a FLAT chain of
 * builder calls on the parameter: `b -> b.zeebeJobType("x").name("y")` (or the
 * block form `b -> { b.zeebeJobType("x"); }` with one statement). Returns the
 * ordered list of `{m, args}` config calls, or UNRESOLVED when the body nests a
 * lambda on an unsupported method, references a non-literal, or calls an
 * unsupported method.
 *
 * ONE level of nesting is resolved (#1524): a call whose argument is itself a
 * flat config lambda — `multiInstance(b -> b.zeebeInputCollectionExpression(..)…)`
 * or `message(m -> m.name(..)…)` — is flattened as the outer call (with its
 * resolvable leading args) followed by the nested lambda's own calls, replayed
 * onto the builder the outer call returns (the Zeebe fluent API returns the
 * nested builder from `multiInstance`/`message`, so the flat IR replays
 * faithfully). A lambda nested DEEPER than one level, or a nested lambda on a
 * method that does not return a configurable builder, stays UNRESOLVED.
 */
export function resolveLambda(expr, constants = {}, depth = 0, consumers = {}) {
  const arrow = expr.indexOf('->');
  if (arrow < 0) return UNRESOLVED;
  const param = expr.slice(0, arrow).trim().replace(/^\(|\)$/g, '').trim();
  // Only a single, simple identifier parameter (no type annotation, no destructure).
  if (!/^[A-Za-z_$][A-Za-z0-9_$]*$/.test(param)) return UNRESOLVED;
  let body = expr.slice(arrow + 2).trim();
  // Block body: strip braces; only a single `return`-less statement chain.
  if (body.startsWith('{') && body.endsWith('}')) {
    body = body.slice(1, -1).trim();
    // A multi-statement block (#1713) — `m -> { m.zeebeInput…(…); miBuilder.accept(m); }`
    // — applies each statement to the same parameter in order: a chain on the
    // parameter resolves as its own lambda, and `X.accept(param)` applies the
    // Consumer X (a named or parameterised Consumer) to it.
    const stmts = splitStatements(body);
    if (stmts.length > 1) {
      const out = [];
      for (let k = 0; k < stmts.length; k++) {
        const st = stmts[k];
        const acc = new RegExp(`^([A-Za-z_$][A-Za-z0-9_$]*)\\s*\\.\\s*accept\\s*\\(\\s*${esc(param)}\\s*\\)$`).exec(st);
        const part = acc
          ? resolveConsumerArg(acc[1], constants, consumers, depth, true)
          : resolveLambda(`${param} -> ${st}`, constants, depth, consumers);
        if (part === UNRESOLVED) return UNRESOLVED;
        // Every statement runs on the lambda's ORIGINAL receiver, and the
        // Consumer returns control to that receiver, but the flat replay keeps
        // the builder the last call returned. So EVERY statement (the last one
        // too: the enclosing chain continues after it) must leave the receiver
        // unchanged: a
        // receiver-advancing call (`sp.embeddedSubProcess().startEvent()…`)
        // or an unbalanced nested scope is rejected rather than replaying the
        // next statement onto the wrong builder (#2264 review).
        if (changesReceiver(part)) return UNRESOLVED;
        for (const c of part) out.push(c);
      }
      return out;
    }
  }
  // The body must be `param.method(...).method(...)` — i.e. every call is on the
  // parameter or on the value the previous call returned. Collapse whitespace
  // runs so a chain the source wraps (`sp ->\n  sp.zeebeInput…` or
  // `sp.zeebeInput(…)\n  .zeebeOutput(…)`) parses like its single-line form; a
  // newline is insignificant to the Java grammar, so it must be insignificant
  // to the harvester (the ContainerElementVariablePropagationTest models wrap
  // this way — #1714 review).
  body = body.replace(/\s+/g, ' ');
  // The chain walker skips whitespace, but requires `.` immediately after the
  // parameter — so only the param-to-first-dot gap needs the space removed.
  if (!body.startsWith(param + '.') && !body.startsWith(param + ' .')) return UNRESOLVED;
  // Strip a trailing semicolon.
  if (body.endsWith(';')) body = body.slice(0, -1).trim();
  // Walk the call chain on the parameter.
  const calls = [];
  let i = param.length;
  for (;;) {
    while (i < body.length && /\s/.test(body[i])) i++;
    if (i >= body.length) break;
    if (body[i] !== '.') return UNRESOLVED;
    i++;
    const ms = i;
    while (i < body.length && /[A-Za-z0-9_$]/.test(body[i])) i++;
    const name = body.slice(ms, i);
    while (i < body.length && /\s/.test(body[i])) i++;
    if (body[i] !== '(') return UNRESOLVED;
    const ca = callArgs(body, i);
    if (!ca) return UNRESOLVED;
    i = ca.end;
    if (!REPLAYABLE.has(name)) return UNRESOLVED;
    const rawArgs = splitArgs(ca.args);
    const args = [];
    for (const a of rawArgs) {
      if (a === '') continue;
      // A Consumer-valued argument that is a named field reference or an
      // `.andThen(...)` composition (possibly mixing a named field and inline
      // lambdas — `INPUT_VARIABLE_BUILDER.andThen(m -> m.parallel())`). Check
      // this BEFORE the bare-lambda branch: the composition CONTAINS `->` but is
      // not itself a single lambda. Only scope-opening methods take a Consumer.
      const at = a.trim();
      if (opensNestedScope(name) &&
          (Object.hasOwn(consumers, at) || at.includes('.andThen('))) {
        if (depth >= 1) return UNRESOLVED;
        const nested = resolveConsumerArg(at, constants, consumers, depth + 1);
        if (nested === UNRESOLVED) return UNRESOLVED;
        calls.push({ m: name, args: [...args] });
        for (const c of nested) calls.push(c);
        // Close the scope this call opened — but only at depth 0. At depth ≥ 1
        // the caller (parseChain) emits the closing pop for the whole element
        // call once ALL its args are flattened; popping here would restore the
        // enclosing scope before a LATER argument's own nested scope (a
        // receiveTask whose Consumer carries BOTH a message and a
        // multiInstance config).
        if (depth === 0) calls.push({ m: 'pop', args: [] });
        args.length = 0;
        args.push(LAMBDA_CONSUMED);
        break;
      }
      if (/->/.test(a)) {
        // A nested config lambda: resolve it one level deeper and flatten its
        // calls after this one (replayed onto the builder this call returns).
        if (depth >= 1) return UNRESOLVED; // no deeper than one level
        const nested = resolveLambda(a, constants, depth + 1, consumers);
        if (nested === UNRESOLVED) return UNRESOLVED;
        calls.push({ m: name, args: [...args] });
        for (const c of nested) calls.push(c);
        // Close the scope this call opened. Only a SCOPE-OPENING method
        // (multiInstance/message/signal/subProcess — returns a nested config
        // builder) needs a `pop` to return to the enclosing builder. An ELEMENT
        // call with a config lambda (serviceTask("id", t -> …)) returns the
        // element's own builder and the chain simply continues on it — no pop.
        // The pop is emitted at ANY depth: a scope opened by a call inside a
        // Consumer body (e.g. multiInstance within a subProcess body) must be
        // closed before the body's next call, or the rest of the body replays
        // inside the nested scope (#1714 review).
        if (opensNestedScope(name)) calls.push({ m: 'pop', args: [] });
        // The element call is pushed; any further args after the lambda are not
        // part of the same call, so stop processing this call's args.
        args.length = 0;
        args.push(LAMBDA_CONSUMED);
        break;
      }
      // A non-lambda Consumer argument: a named Consumer field reference or an
      // `.andThen(...)` composition (the Zeebe MI tests bind the shared MI config
      // to INPUT_VARIABLE_BUILDER and compose it). Resolve to its flat calls.
      if (opensNestedScope(name) && /[A-Za-z_$]/.test(a[0] ?? '') &&
          (Object.hasOwn(consumers, a.trim()) || a.includes('.andThen('))) {
        if (depth >= 1) return UNRESOLVED;
        const nested = resolveConsumerArg(a, constants, consumers, depth + 1);
        if (nested === UNRESOLVED) return UNRESOLVED;
        calls.push({ m: name, args: [...args] });
        for (const c of nested) calls.push(c);
        if (depth === 0) calls.push({ m: 'pop', args: [] });
        args.length = 0;
        args.push(LAMBDA_CONSUMED);
        break;
      }
      const v = resolveArg(a, constants);
      if (v === UNRESOLVED) return UNRESOLVED;
      args.push(v);
    }
    if (args[0] !== LAMBDA_CONSUMED) calls.push({ m: name, args });
  }
  return calls;
}

/** Split a block body on top-level `;` (quote/nesting-aware), dropping empties. */
function splitStatements(body) {
  const out = [];
  let depth = 0;
  let cur = '';
  for (let i = 0; i < body.length; i++) {
    const c = body[i];
    if (c === '"' || c === "'") {
      const q = c;
      let j = i + 1;
      while (j < body.length && body[j] !== q) j += body[j] === '\\' ? 2 : 1;
      cur += body.slice(i, j + 1);
      i = j;
    } else if (c === '(' || c === '{' || c === '[') { depth++; cur += c; }
    else if (c === ')' || c === '}' || c === ']') { depth--; cur += c; }
    else if (c === ';' && depth === 0) { if (cur.trim()) out.push(cur.trim()); cur = ''; }
    else cur += c;
  }
  if (cur.trim()) out.push(cur.trim());
  return out;
}

/**
 * Resolve a Consumer-valued argument — a named `Consumer<…>` field reference or
 * an `.andThen(...)` composition of one — into the flat list of `{m, args}`
 * config calls it applies. Used for `multiInstance(INPUT_VARIABLE_BUILDER…)`
 * where the MI config is bound to a named field (#1524). Returns UNRESOLVED when
 * the reference is not a collected consumer or the composition is not statically
 * replayable. `pop` markers are stripped: the caller flattens these calls into
 * the ENCLOSING scope (the scope `multiInstance` opened), so they must not close
 * it themselves. `keepPops` keeps them instead: a `X.accept(param)` statement
 * applies X directly to the lambda's receiver, so any scope X opens must still
 * be closed before the next statement (#2264 review).
 */
function resolveConsumerArg(expr, constants, consumers, depth, keepPops = false) {
  const t = expr.trim();
  // Split a top-level `.andThen(` composition: `BASE.andThen(X).andThen(Y)`.
  // Each part is either a collected consumer name or an inline lambda.
  const parts = [];
  let rest = t;
  for (;;) {
    const at = rest.indexOf('.andThen(');
    if (at < 0) { parts.push(rest); break; }
    parts.push(rest.slice(0, at));
    // find the matching close paren of this andThen(
    const open = at + '.andThen'.length;
    const ca = callArgs(rest, open);
    if (!ca) return UNRESOLVED;
    parts.push(rest.slice(open + 1, ca.end - 1)); // the andThen argument
    rest = rest.slice(ca.end);
    if (rest === '') break;
    if (!rest.startsWith('.andThen(')) return UNRESOLVED; // trailing junk
  }
  const calls = [];
  for (const part of parts) {
    const p = part.trim();
    if (p === '') continue;
    let lam;
    if (p.includes('->')) {
      lam = p; // an inline lambda
    } else if (/^[A-Za-z_$][A-Za-z0-9_$]*$/.test(p) && Object.hasOwn(consumers, p)) {
      lam = consumers[p]; // a named Consumer field
    } else {
      return UNRESOLVED; // a helper parameter (e.g. `builder`) or unknown ref
    }
    const resolved = resolveLambda(lam, constants, depth, consumers);
    if (resolved === UNRESOLVED) return UNRESOLVED;
    for (const c of resolved) if (keepPops || c.m !== 'pop') calls.push(c);
  }
  return calls;
}

/**
 * Parse one `Bpmn.createExecutableProcess(...)` chain starting at `start`
 * (index of `Bpmn.createExecutableProcess`). Returns
 *   { processId, calls: [{m, args}], end, reason? }
 * where `reason` is set when the chain is UNPARSEABLE (calls may be partial).
 */
export function parseChain(src, start, constants = {}, consumers = {}) {
  const calls = [];
  let i = start + 'Bpmn.createExecutableProcess'.length;
  // skip whitespace to the opening paren of createExecutableProcess
  while (i < src.length && /\s/.test(src[i])) i++;
  if (src[i] !== '(') return { processId: null, calls, end: start, reason: 'no-open-paren' };
  const head = callArgs(src, i);
  if (!head) return { processId: null, calls, end: start, reason: 'unbalanced-head' };
  const headArgs = splitArgs(head.args);
  const pid = headArgs.length ? resolveArg(headArgs[0], constants) : UNRESOLVED;
  if (typeof pid !== 'string') {
    return { processId: null, calls, end: head.end, reason: 'process-id-not-literal' };
  }
  i = head.end;

  // Walk the fluent chain: a run of `.name(args)` until `.done()` or a token
  // that breaks the chain (a non-method, a `;`, or an unresolvable call).
  for (;;) {
    // skip whitespace/newlines
    while (i < src.length && /\s/.test(src[i])) i++;
    if (src[i] !== '.') {
      return { processId: pid, calls, end: i, reason: 'chain-ended-without-done' };
    }
    i++; // past '.'
    const mstart = i;
    while (i < src.length && /[A-Za-z0-9_]/.test(src[i])) i++;
    const name = src.slice(mstart, i);
    while (i < src.length && /\s/.test(src[i])) i++;
    if (name === 'done') {
      // consume the ()
      if (src[i] === '(') {
        const d = callArgs(src, i);
        i = d ? d.end : i + 2;
      }
      return { processId: pid, calls, end: i, reason: null };
    }
    if (src[i] !== '(') {
      return { processId: pid, calls, end: i, reason: `method-${name}-no-args` };
    }
    const ca = callArgs(src, i);
    if (!ca) return { processId: pid, calls, end: i, reason: `unbalanced-${name}` };
    i = ca.end;
    if (!REPLAYABLE.has(name)) {
      return { processId: pid, calls, end: i, reason: `unsupported-method:${name}` };
    }
    const rawArgs = splitArgs(ca.args);
    const args = [];
    let bad = null;
    for (const a of rawArgs) {
      if (a === '') continue;
      const at2 = a.trim();
      // A trailing Consumer argument of a scope-opening method: a collected
      // field name or an `.andThen(...)` composition of collected fields and
      // inline lambdas. It is not a value arg at all — leave it out of `args`;
      // the branch below flattens its resolved calls and closes the scope.
      // Check BEFORE both the lambda branch (the composition CONTAINS `->` but
      // is not itself a single lambda) and resolveArg (an UPPERCASE Consumer
      // field name is UNRESOLVED as a value but resolvable as a Consumer).
      const isConsumerRef = opensNestedScope(name) &&
        (Object.hasOwn(consumers, at2) ||
          (at2.includes('.andThen(') &&
            at2.split(/\.andThen\(/).every((part, idx) => {
              const p = idx === 0 ? part.trim() : part.replace(/\)\s*$/, '').trim();
              return p === '' || Object.hasOwn(consumers, p) ||
                /^[A-Za-z_$][A-Za-z0-9_$]*\s*->/.test(p) || /^\(.*\)\s*->/.test(p);
            })));
      if (isConsumerRef) continue;
      // A trailing configuration lambda: `name("id", b -> b.zeebeJobType("x")…)`.
      // Replayed as the element call with its resolvable leading args followed by
      // the lambda body's own builder calls (flattened into the chain). Only a
      // SINGLE-PARAMETER lambda whose body is a flat chain of string-literal
      // calls on the parameter is resolvable; anything nested stays unresolved.
      if (/->/.test(a)) {
        const lam = resolveLambda(a, constants, 0, consumers);
        if (lam === UNRESOLVED) { bad = a; break; }
        // push the element call itself first (a SNAPSHOT of the leading args —
        // `args` is reused below), then the lambda's config calls.
        calls.push({ m: name, args: [...args] });
        for (const c of lam) calls.push(c);
        // If this element call itself opens a nested scope (it IS a
        // multiInstance/message/subProcess with a nested lambda), resolveLambda
        // emitted the nested calls but the scope opened by THIS call stays open
        // — close it so the chain returns to the enclosing builder.
        // (resolveLambda's own `pop` only closes scopes one level deeper, and
        // only when it emitted one at all: a lambda whose body contains NO
        // scope-opening call — `m -> m.sequential()…` — emits no pop, so the
        // `?.m !== 'pop'` check must not mistake that for "already closed".)
        if (opensNestedScope(name)) {
          const ownScopeClosed = lam.some((c) => opensNestedScope(c.m)) &&
            calls[calls.length - 1]?.m === 'pop';
          if (!ownScopeClosed) calls.push({ m: 'pop', args: [] });
        }
        // signal the element call was already pushed
        bad = null;
        // mark that we consumed args (so we don't re-push below)
        args.length = 0;
        args.push(LAMBDA_CONSUMED);
        break;
      }
      const v = resolveArg(a, constants);
      if (v === UNRESOLVED) { bad = a; break; }
      // A scope-opening method (subProcess) whose trailing argument is a
      // NON-lambda, NON-Consumer expression (a helper call like
      // `customize(sp)`): it resolves to a placeholder string but the Consumer
      // body is invisible to static replay, so the scope would never be
      // restored. Keep the chain unparseable rather than emit a `pop` that
      // underflows the replay stack. A quoted literal is the element id
      // (`subProcess("sp")`).
      if (opensNestedScope(name) && !at2.startsWith('"')) { bad = a; break; }
      args.push(v);
    }
    // A top-level scope-opening call (multiInstance/message/subProcess) whose
    // argument is a named Consumer field or `.andThen(...)` composition rather
    // than an inline lambda — `multiInstance(INPUT_VARIABLE_BUILDER.andThen(m
    // -> …))`, `subProcess("sp", BODY)`. Resolve the Consumer to its flat calls
    // and flatten them, then close the scope.
    if (bad === null && args[0] !== LAMBDA_CONSUMED && opensNestedScope(name)) {
      const lastRaw = rawArgs[rawArgs.length - 1]?.trim() ?? '';
      // The arg loop already vetted the composition's parts (collected fields
      // and inline lambdas only) — here it is enough that the arg is one.
      const isConsumerArg = Object.hasOwn(consumers, lastRaw) ||
        lastRaw.includes('.andThen(');
      if (isConsumerArg) {
        const nested = resolveConsumerArg(lastRaw, constants, consumers, 1);
        if (nested === UNRESOLVED) {
          return { processId: pid, calls, end: i, reason: `unresolved-arg:${name}(${lastRaw.slice(0, 40)})` };
        }
        // the Consumer name was never pushed into args (see the arg loop), so
        // `args` here is exactly the resolvable leading args (the element id).
        calls.push({ m: name, args });
        for (const c of nested) calls.push(c);
        calls.push({ m: 'pop', args: [] });
        continue;
      }
    }
    if (bad !== null) {
      return { processId: pid, calls, end: i, reason: `unresolved-arg:${name}(${bad.slice(0, 40)})` };
    }
    // If a lambda already pushed the element call + its config, skip re-pushing.
    if (args[0] === LAMBDA_CONSUMED) continue;
    calls.push({ m: name, args });
    // A top-level scope-opening call with NO lambda/Consumer argument —
    // `multiInstance()` (its config came from an earlier Consumer call in the
    // same body) or `subProcess("id")` — returns a NESTED builder the following
    // calls build on until an explicit scope-closing marker. The harvester
    // emits no `pop` for these (there is no flattened body to bound it), so the
    // replay relies on the chain's own navigation (`subProcessDone`/`moveTo*`)
    // — do NOT add a pop here. (Calls WITH a lambda arg take the `continue`
    // above; their pop was emitted at the LAMBDA_CONSUMED branch.)
  }
}

// Builder methods that take a nested config lambda and return a NESTED builder
// (mirrors HarvestExtract.opensNestedScope). Kept in sync with the Java side.
// `subProcess(id, sp -> …)` belongs here: the Consumer receives a
// SubProcessBuilder, so the flattened body calls must be followed by a `pop`
// that restores the enclosing builder — otherwise the outer chain continues
// inside the sub-process scope and an outer `.endEvent()` draws an outgoing
// flow from the body's last end event (an invalid model, #1714 review). The
// Java side detects the SAME scope by the invoke's return type
// (returnsSubProcessBuilder) rather than this name list, because the no-arg
// `subProcess(id)` form must also push when a `pop` follows.
function opensNestedScope(m) {
  return m === 'multiInstance' || m === 'message' || m === 'signal' || m === 'subProcess';
}

/** Find every createExecutableProcess chain in a source file. */
//
// Each returned chain carries `index` (its position among the file's
// createExecutableProcess chains — stable, so harvest ids do not shift) and
// `variant` (null, or the `@Parameterized.Parameters` row label when the chain
// depends on a runtime-parameterised Consumer — see expandParameterised).
export function parseFile(src) {
  const clean = stripComments(src);
  const consumerDecls = collectConsumerDecls(clean);
  const params = collectParameterisedConsumers(clean);
  const chains = [];
  let idx = 0;
  let index = 0;
  for (;;) {
    const at = clean.indexOf('Bpmn.createExecutableProcess', idx);
    if (at < 0) break;
    const method = enclosingMethod(clean, at);
    // Captured constants are visible from every lexically enclosing method, so
    // collect from the OUTERMOST one (#2264 review).
    const constants = collectConstants(clean, { from: method ? method.outerIndex : 0, to: at });
    const bindings = params ? parameterisedBindings(clean, at, params) : null;
    const { consumers, ambiguous } = visibleConsumers(clean, consumerDecls, at, params ? params.fields : []);
    // A chain that references a Consumer whose owner could not be decided gets
    // that diagnostic as its reason, never a guessed model (#2305).
    const chainText = maskLiterals(chainSource(clean, at));
    // Follow named Consumers transitively (with a visited set against
    // cycles): a diagnosed Consumer reached only through another Consumer's
    // body must still reject the chain (#2305 review).
    const diagnose = (parsed, bound) => {
      const texts = [chainText];
      const seen = new Set();
      for (let i = 0; i < texts.length; i++) {
        for (const name of Object.keys(bound)) {
          if (seen.has(name) || !freeRefs(texts[i], name)) continue;
          seen.add(name);
          texts.push(maskLiterals(bound[name]));
        }
      }
      for (const [name, diag] of Object.entries(ambiguous)) {
        if (Object.hasOwn(bound, name)) continue;
        if (texts.some((t) => freeRefs(t, name))) {
          parsed.reason = diag;
          break;
        }
      }
      return parsed;
    };
    if (bindings) {
      // Row lambdas are declared at class scope (the provider), so they never
      // see the chain method's `final` locals: a row lambda naming one would be
      // resolved against the wrong binding (a local shadowing a class
      // constant), so such a row is left unresolved (#2264 review).
      const classConstants = collectConstants(clean, { from: 0, to: 0 });
      const methodLocals = Object.keys(constants).filter((k) =>
        !Object.hasOwn(classConstants, k) || classConstants[k] !== constants[k]);

      // One harvested model per parameterisation (#1713): bind the Consumer
      // field (and any helper parameter its call sites pass it to) to each
      // row's concrete lambda.
      for (const row of params.rows) {
        const bound = { ...consumers };
        let unbound = null;
        for (const [name, field] of bindings) {
          if (!Object.hasOwn(row.consumers, field)) { unbound = field; continue; }
          const expr = row.consumers[field];
          const masked = maskLiterals(expr);
          const shadow = methodLocals.find((k) =>
            new RegExp(`(?<![A-Za-z0-9_$.])${esc(k)}(?![A-Za-z0-9_$])`).test(masked));
          if (shadow !== undefined) { unbound = `${field} (row lambda names method-local ${shadow})`; continue; }
          bound[name] = expr;
        }
        const parsed = diagnose(parseChain(clean, at, constants, bound), bound);
        // A field the row could not bind (non-identity helper, reassigned
        // field, non-lambda cell) must not be replayed as an opaque argument:
        // the chain is unresolved for that row (#2264 review).
        if (unbound !== null && parsed.reason === null) parsed.reason = `parameterised-consumer-unresolved: ${unbound}`;
        chains.push({ ...parsed, index, variant: row.label });
      }
    } else {
      chains.push({ ...diagnose(parseChain(clean, at, constants, consumers), consumers), index, variant: null });
    }
    idx = at + 'Bpmn.createExecutableProcess'.length;
    index++;
  }
  return chains;
}

/**
 * The source text of the createExecutableProcess chain at `at`: the head call
 * plus its run of `.name(args)` calls, ending after `.done()` or at the first
 * token that is not a chained call. Unlike statementText it never extends into
 * sibling arguments of an enclosing call (`accept(chain, composed)`), so a
 * Consumer used beside the chain cannot be attributed to it (#2305 review).
 * Falls back to the whole statement when the chain is unbalanced.
 */
function chainSource(src, at) {
  let i = at + 'Bpmn.createExecutableProcess'.length;
  for (;;) {
    while (i < src.length && /\s/.test(src[i])) i++;
    if (src[i] === '(') {
      const c = callArgs(src, i);
      if (!c) return statementText(src, at);
      i = c.end;
      continue;
    }
    if (src[i] !== '.') return src.slice(at, i);
    const mstart = i + 1;
    let j = mstart;
    while (j < src.length && /[A-Za-z0-9_]/.test(src[j])) j++;
    if (j === mstart) return src.slice(at, i);
    const name = src.slice(mstart, j);
    i = j;
    if (name === 'done') {
      while (i < src.length && /\s/.test(src[i])) i++;
      if (src[i] === '(') { const d = callArgs(src, i); return src.slice(at, d ? d.end : i); }
      return src.slice(at, i);
    }
  }
}

/**
 * The parameterised-Consumer bindings a chain at `at` depends on, as
 * `[[name, field]…]` (bind `name` to the row value of parameter `field`), or
 * null when it depends on none. A chain depends on a field when its statement
 * references the field directly (`miBuilder.accept(m)`), or references a
 * Consumer PARAMETER of its enclosing helper method that some call site in the
 * file passes the bare field to (`process(builder)` called as
 * `process(miBuilder)`). Call sites passing a composition
 * (`process(miBuilder.andThen(m -> …))`) are not expanded: the helper's model is
 * harvested once per parameterisation, from its plain `process(miBuilder)` use.
 */
function parameterisedBindings(src, at, params) {
  // String/char literals are masked so `"miBuilder"` is not a field use (#2264 review).
  const text = maskLiterals(chainSource(src, at));
  const code = maskLiterals(src);
  const refs = (name) => new RegExp(`(?<![A-Za-z0-9_$.])${esc(name)}(?![A-Za-z0-9_$])`).test(text);
  // Each USE of field `f` in the statement is resolved at its own position, so
  // an in-chain lambda parameter `miBuilder -> …` is not mistaken for the
  // field (#2264 review).
  const fieldUse = (f) => {
    const re = new RegExp(`(?<![A-Za-z0-9_$.])${esc(f)}(?![A-Za-z0-9_$])`, 'g');
    let u;
    while ((u = re.exec(text))) {
      const pos = at + u.index;
      if (!isDeclarationAt(code, pos, f) && resolvesToField(code, pos, f)) return true;
    }
    return false;
  };
  const out = [];
  const method = enclosingMethod(src, at);
  // A bare field name resolves to the field only when no binding in the
  // enclosing scope shadows it (#2264 review).
  for (const f of params.fields) if (fieldUse(f)) out.push([f, f]);
  // Only a single-parameter helper binds by a one-argument `name(field)` call
  // site: an overload of another arity would bind the wrong parameter (#2264
  // review). Arguments are not resolved positionally.
  if (method && method.params.length === 1) {
    // A bare `name(field)` call site names its helper only by method name: if
    // the file declares several one-parameter methods of that name (in nested
    // classes, or overloads by type), which one the call reaches is not
    // decided here, so every row is left unresolved with a diagnostic (#2305).
    const owners = oneParamDeclarations(code, method.name);
    for (const p of method.consumerParams) {
      if (!refs(p)) continue;
      if (owners > 1) {
        out.push([p, `${p} (ambiguous method owner: ${owners} one-parameter ${method.name}(…) declarations)`]);
        continue;
      }
      // A helper parameter written before the chain no longer holds the
      // caller's value: bind it to a non-row key so every row is unresolved.
      if (isFieldReassigned(code.slice(method.index, at), p)) {
        out.push([p, `${p} (reassigned helper parameter)`]);
        continue;
      }
      // A call site binds the helper parameter to field `f` only when its
      // argument `f` resolves (lexically, at THAT call site) to the field — a
      // caller's shadowing local/parameter is a different binding (#2264 review).
      // Several distinct fields passed to the same helper make the binding
      // ambiguous (one model per call site): leave every row unresolved rather
      // than silently harvest only the first (#2264 review).
      const bound = new Set();
      for (const f of params.fields) {
        const call = new RegExp(`(?<![A-Za-z0-9_$.])${esc(method.name)}\\s*\\(\\s*${esc(f)}\\s*\\)`, 'g');
        let c;
        while ((c = call.exec(code))) {
          if (resolvesToField(code, c.index, f)) { bound.add(f); break; }
        }
      }
      if (bound.size === 1) out.push([p, [...bound][0]]);
      else if (bound.size > 1) out.push([p, `${p} (ambiguous: ${[...bound].join(', ')})`]);
    }
  }
  return out.length ? out : null;
}

/** How many one-parameter method declarations named `name` the literal-masked `code` has. */
function oneParamDeclarations(code, name) {
  // Bodyless (abstract/interface) declarations end in `;` and count too; an
  // invocation statement is excluded by the return-type check below and by
  // requiring each bodyless parameter to be `Type name` (#2305 review).
  const decl = new RegExp(`(?<![A-Za-z0-9_$.])${esc(name)}\\s*\\(([^()]*)\\)\\s*(?:throws\\s[^{;]*)?([{;])`, 'g');
  let n = 0;
  let m;
  while ((m = decl.exec(code))) {
    const before = code.slice(0, m.index).trimEnd();
    if (!/(?:[A-Za-z0-9_$\]]|(?<!-)>)$/.test(before) || /(?:^|[^A-Za-z0-9_$])(?:return|new|throw)$/.test(before)) continue;
    const ps = splitParams(m[1]);
    if (m[2] === ';' && !ps.every((p) => /(?:[A-Za-z0-9_$\]]|(?<!-)>)\s+[A-Za-z_$][A-Za-z0-9_$]*$/.test(p))) continue;
    if (ps.length === 1) n++;
  }
  return n;
}

/** Escape every RegExp metacharacter (incl. `\\`) so `name` matches literally. */
export function esc(name) {
  return String(name).replace(/[.*+?^${}()|[\]\\/]/g, '\\$&');
}

/**
 * Whether the bare name `f` at `pos` (in literal-masked `code`) resolves to the
 * class field `f`, i.e. no innermost binding shadows it: a parameter of the
 * enclosing method (any type), a local declared before `pos` in that method in
 * any form (typed `Consumer<X> f =`, `var f =`, declare-then-assign `X f;`), or
 * a lambda parameter named `f` (#2264 review).
 */
function resolvesToField(code, pos, f) {
  const n = esc(f);
  // A same-named field of an enclosing local/anonymous class is the binding,
  // never the top-level field (#2305 review).
  if (nestedClassFieldBrace(code, pos, f) >= 0) return false;
  // Parameters of EVERY method whose body encloses `pos` shadow the field —
  // including an outer method's parameter captured by an anonymous-class
  // method (#2264 review).
  for (const m of enclosingMethods(code, pos)) if (m.params.includes(f)) return false;
  const outer = enclosingMethod(code, pos);
  if (!outer) return true;
  return !shadowedByLocal(code, outer.outerIndex, pos, f);
}

/**
 * Whether a local (any form) or lambda parameter named `f` declared in
 * `code[from, pos)` is still in scope at `pos`. Fields of local/anonymous
 * classes in that range are not locals (#2305 review).
 */
function shadowedByLocal(code, from, pos, f) {
  const n = esc(f);
  const scope = code.slice(from, pos);
  const local = new RegExp(`(?:\\bvar|(?<!\\b(?:return|throw|else|case|new|yield))(?:[A-Za-z0-9_$\\]]|(?<!-)>))\\s+${n}\\s*[=;:]`, 'g');
  const lambda = new RegExp(`(?:(?<![A-Za-z0-9_$.])${n}\\s*->|\\([^()]*(?<![A-Za-z0-9_$.])${n}\\s*\\)\\s*->)`, 'g');
  // A binding shadows only while its lexical scope is still open at `pos`:
  // a local's enclosing block, or a lambda's body (#2264 review).
  for (const re of [local, lambda]) {
    let d;
    while ((d = re.exec(scope))) {
      const start = from + d.index + d[0].length;
      // A field of a local/anonymous class is not a method local (#2305 review).
      if (re === local && inClassBody(code, from + d.index)) continue;
      if (scopeOpen(code, start, pos, re === lambda)) return true;
    }
  }
  return false;
}

/**
 * Whether `f` at `pos` resolves to the field of the nested class whose body
 * opens at `inner`: no parameter of a method declared inside that class
 * shadows it (#2305 review).
 */
function resolvesToFieldOf(code, pos, f, inner) {
  if (enclosingMethods(code, pos).some((m) => m.index > inner && m.params.includes(f))) return false;
  // A local or lambda parameter declared inside that class (in one of its
  // methods) before `pos` shadows the field too, whatever its initializer.
  return !shadowedByLocal(code, inner + 1, pos, f);
}

/**
 * Whether a binding declared just before `from` is still in scope at `pos`:
 * no bracket opened before `from` closes in between. An expression-bodied
 * lambda (`isLambda`, body not a `{` block) also ends at a top-level `,`/`;`;
 * a block-bodied lambda ends at the `}` closing its body.
 */
function scopeOpen(code, from, pos, isLambda) {
  let i = from;
  while (i < pos && /\s/.test(code[i])) i++;
  const exprLambda = isLambda && code[i] !== '{';
  let depth = 0;
  for (let k = from; k < pos; k++) {
    const c = code[k];
    if (c === '(' || c === '{' || c === '[') depth++;
    else if (c === ')' || c === '}' || c === ']') {
      // A block-bodied lambda's parameter goes out of scope at the `}` that
      // closes its body (#2305 review).
      if (--depth === 0 && isLambda && !exprLambda && k >= i) return false;
      if (depth < 0) {
        // A local declared in a `for (...)` / `try (...)` header stays in
        // scope through the statement that header governs (#2264 review).
        if (c !== ')' || isLambda) return false;
        const open = matchingOpen(code, k);
        if (open < 0 || !/\b(?:for|try)\s*$/.test(code.slice(Math.max(0, open - 10), open))) return false;
        return pos < governedEnd(code, k + 1);
      }
    }
    else if (exprLambda && depth === 0 && (c === ',' || c === ';')) return false;
  }
  return true;
}

/** Index of the `(` matching the `)` at `close`, or -1. */
function matchingOpen(code, close) {
  let depth = 0;
  for (let k = close; k >= 0; k--) {
    const c = code[k];
    if (c === ')' || c === '}' || c === ']') depth++;
    else if (c === '(' || c === '{' || c === '[') { if (--depth === 0) return k; }
  }
  return -1;
}

/** End index of the statement (block or single statement) starting at `from`. */
function governedEnd(code, from) {
  let i = from;
  while (i < code.length && /\s/.test(code[i])) i++;
  if (code[i] !== '{') return i + statementText(code, i).length + 1;
  let depth = 0;
  for (let k = i; k < code.length; k++) {
    if (code[k] === '{') depth++;
    else if (code[k] === '}' && --depth === 0) return k;
  }
  return code.length;
}

/** Whether the occurrence of `f` at `pos` declares a binding (local or lambda parameter) rather than using one. */
function isDeclarationAt(code, pos, f) {
  const after = code.slice(pos + f.length);
  if (/^\s*->/.test(after)) return true;
  if (/^\s*[,)]/.test(after)) {
    // inside a lambda parameter list `(a, f) ->`
    const close = code.indexOf(')', pos);
    const open = code.lastIndexOf('(', pos);
    if (close >= 0 && open >= 0 && !/[()]/.test(code.slice(open + 1, close)) && /^\)\s*->/.test(code.slice(close))) return true;
  }
  const before = code.slice(Math.max(0, pos - 80), pos);
  if (/^\s*[=;:]/.test(after) && /(?:\bvar|(?<!\b(?:return|throw|else|case|new|yield))(?:[A-Za-z0-9_$\]]|(?<!-)>))\s+$/.test(before)) return true;
  return false;
}

/** The statement text from `at` to its terminating top-level `;`. */
function statementText(src, at) {
  let depth = 0;
  for (let i = at; i < src.length; i++) {
    const c = src[i];
    if (c === '"' || c === "'") {
      const q = c;
      i++;
      while (i < src.length && src[i] !== q) i += src[i] === '\\' ? 2 : 1;
    } else if (c === '(' || c === '{' || c === '[') depth++;
    else if (c === ')' || c === '}' || c === ']') { if (--depth < 0) return src.slice(at, i); }
    else if (c === ';' && depth === 0) return src.slice(at, i);
  }
  return src.slice(at);
}

/** Every method declaration whose body encloses `at`, outermost first. */
function enclosingMethods(src, at) {
  const out = [];
  enclosingMethod(src, at, out);
  return out;
}

/** The nearest method declaration before `at`: its name and Consumer-typed parameter names. */
function enclosingMethod(src, at, all = null) {
  const re = /\b([A-Za-z_$][A-Za-z0-9_$]*)\s*\(([^()]*)\)\s*(?:throws\s[^{;]*)?\{/g;
  let last = null;
  let first = null;
  let m;
  while ((m = re.exec(src)) && m.index < at) {
    // a declaration has a return type (or modifiers) before its name — skip
    // control-flow heads (`if (…) {`, `for (…) {`) and lambda-free calls.
    const before = src.slice(Math.max(0, m.index - 80), m.index);
    if (/\b(if|for|while|switch|catch|synchronized|new|return)\s*$/.test(before) ||
        ['if', 'for', 'while', 'switch', 'catch', 'synchronized'].includes(m[1])) continue;
    if (!/(?:[A-Za-z0-9_$\]]|(?<!-)>)\s+$/.test(before)) continue;
    // Only a method whose brace-matched body CONTAINS `at` encloses it — a
    // local/anonymous-class method that already ended does not (#2264 review).
    const open = m.index + m[0].length - 1;
    const body = matchBrace(src, open);
    if (body === null || open + 1 + body.length < at) continue;
    if (!first) first = m;
    last = m;
    if (all) all.push({ index: m.index, params: paramNames(m[2]) });
  }
  if (!last) return null;
  const consumerParams = [];
  const params = paramNames(last[2]);
  for (const p of splitParams(last[2])) {
    if (!/\bConsumer\s*</.test(p)) continue;
    const name = /([A-Za-z_$][A-Za-z0-9_$]*)\s*$/.exec(p);
    if (name) consumerParams.push(name[1]);
  }
  return { name: last[1], index: last.index, outerIndex: first.index, consumerParams, params };
}

/**
 * Split a declaration parameter list on top-level commas, treating generic
 * `<…>` as nesting so `Map<String, String> v` stays one parameter (#2305 review).
 */
function splitParams(list) {
  const out = [];
  let depth = 0;
  let cur = '';
  for (const c of list) {
    if (c === '<' || c === '(' || c === '[' || c === '{') depth++;
    else if (c === '>' || c === ')' || c === ']' || c === '}') depth = Math.max(0, depth - 1);
    if (c === ',' && depth === 0) { out.push(cur.trim()); cur = ''; } else cur += c;
  }
  if (cur.trim() !== '') out.push(cur.trim());
  return out;
}

/**
 * Whether offset `at` of literal-masked `code` sits directly in a class body
 * (named, local, or anonymous `new X(…) {`), not inside a method/block.
 */
function inClassBody(code, at) {
  return classBodyBrace(code, at) >= 0;
}

/**
 * The index of the `{` opening the class body (named, local, or anonymous)
 * that `at` sits directly in, or -1 when `at` is inside a method/block.
 */
function classBodyBrace(code, at) {
  let depth = 0;
  for (let i = at - 1; i >= 0; i--) {
    const c = code[i];
    if (c === '}') depth++;
    else if (c === '{') {
      if (depth > 0) { depth--; continue; }
      return isClassBodyOpen(code, i) ? i : -1;
    }
  }
  return -1;
}

/** Whether the `{` at `i` of literal-masked `code` opens a class body. */
function isClassBodyOpen(code, i) {
  const head = code.slice(Math.max(0, i - 200), i);
  if (/\b(?:class|interface|enum|record)\s+[A-Za-z_$][^;{}()]*$/.test(head)) return true;
  // anonymous class: `new Type<…>(…) {` — balance the argument parens back.
  let j = head.trimEnd().length - 1;
  if (head[j] !== ')') return false;
  let pd = 0;
  for (; j >= 0; j--) {
    if (head[j] === ')') pd++;
    else if (head[j] === '(' && --pd === 0) break;
  }
  return j > 0 && /\bnew\s+[A-Za-z_$][A-Za-z0-9_$.<>,\s?]*$/.test(head.slice(0, j));
}

/**
 * The `{` of the innermost class body nested inside a method (a local or
 * anonymous class) that encloses `pos` and directly declares a field named
 * `f`, or -1 (#2305 review). Such a field shadows every outer local,
 * parameter, and top-level field of that name throughout the class body,
 * regardless of declaration order.
 */
function nestedClassFieldBrace(code, pos, f) {
  const decl = new RegExp(`(?:[A-Za-z0-9_$\\]]|(?<!-)>)\\s+${esc(f)}\\s*[=;,]`, 'g');
  let depth = 0;
  for (let i = pos - 1; i >= 0; i--) {
    const c = code[i];
    if (c === '}') depth++;
    else if (c === '{') {
      if (depth > 0) { depth--; continue; }
      if (isClassBodyOpen(code, i) && enclosingMethod(code, i) !== null) {
        const body = matchBrace(code, i);
        if (body !== null) {
          let d;
          decl.lastIndex = 0;
          while ((d = decl.exec(body))) {
            // A method parameter (`void h(String f, int n)`) sits inside
            // parens; only a paren-depth-0 declaration is a field.
            if (parenDepth(body, d.index) !== 0) continue;
            if (classBodyBrace(code, i + 1 + d.index + 1) === i) return i;
          }
        }
      }
    }
  }
  return -1;
}

/** Unclosed `(` count in `s[0, end)`. */
function parenDepth(s, end) {
  let p = 0;
  for (let k = 0; k < end; k++) {
    if (s[k] === '(') p++;
    else if (s[k] === ')' && p > 0) p--;
  }
  return p;
}

function paramNames(list) {
  const out = [];
  for (const p of splitParams(list)) {
    const pn = /([A-Za-z_$][A-Za-z0-9_$]*)\s*$/.exec(p);
    if (pn) out.push(pn[1]);
  }
  return out;
}

// ---------------------------------------------------------------------------
// Deterministic canonicalisation
// ---------------------------------------------------------------------------

// The Zeebe model API stamps every id it generates (definitions, sequence
// flows, DI shapes/edges, and any element the test left anonymous) with a
// random UUID — so two harvests of the SAME model differ byte-for-byte. The
// committed corpus is a drift-guarded derived artifact, so the XML must be
// reproducible. Canonicalise every `<prefix>_<uuid>` id to `<prefix>_<n>` keyed
// by first-appearance order; the model is semantically identical (ids are pure
// identifiers) but byte-stable across runs.
const UUID_ID = /([A-Za-z][A-Za-z0-9]*)_[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/g;

export function canonicaliseXml(xml) {
  const assigned = new Map();
  const counters = new Map();
  return xml.replace(UUID_ID, (match, prefix) => {
    if (!assigned.has(match)) {
      const n = (counters.get(prefix) ?? 0) + 1;
      counters.set(prefix, n);
      assigned.set(match, `${prefix}_${n}`);
    }
    return assigned.get(match);
  });
}

// ---------------------------------------------------------------------------
// Walking the pinned checkout
// ---------------------------------------------------------------------------

function* walk(dir) {
  for (const entry of readdirSync(dir)) {
    const p = join(dir, entry);
    const st = statSync(p);
    if (st.isDirectory()) yield* walk(p);
    else if (p.endsWith('.java')) yield p;
  }
}

/** Derive a stable, filesystem-safe harvest id from the test file + index. */
function harvestId(file, index, processId, variant = null) {
  const base = file.replace(/\.java$/, '').replace(/[^A-Za-z0-9]+/g, '-');
  const pid = String(processId).replace(/[^A-Za-z0-9_-]+/g, '_');
  return variant ? `${base}-${index}-${pid}-${variant}` : `${base}-${index}-${pid}`;
}

// ---------------------------------------------------------------------------
// The Zeebe model-API serialisation (delegates to the compiled Java extractor)
// ---------------------------------------------------------------------------

/** Where pinned Maven jars are fetched from, in order: Google's official
 * Maven Central mirror, then Central itself as the fallback. */
export const MAVEN_CENTRAL_SOURCES = [
  'https://maven-central.storage-download.googleapis.com/maven2',
  'https://repo1.maven.org/maven2',
];

function mvnPath(groupId, artifactId, version) {
  const g = groupId.replaceAll('.', '/');
  return `${g}/${artifactId}/${version}/${artifactId}-${version}.jar`;
}

/** Default downloader: fetch `url` to `out` with curl, retrying with backoff.
 * Throws on failure. */
function curlDownload(url, out) {
  execFileSync('curl', [
    '-fsSL', '--retry', '6', '--retry-delay', '10', '--retry-max-time', '300',
    '--retry-all-errors', url, '-o', out,
  ], { stdio: 'inherit' });
}

/** Where the pinned model jars and the compiled extractor are cached. */
export function defaultCacheRoot() {
  return join(process.env.XDG_CACHE_HOME ?? join(process.env.HOME, '.cache'), 'nanobpm-harvest');
}

/** Ensure the pinned model jars are present (download + sha256-verify) and
 * return their absolute paths. Cached under ~/.cache/nanobpm-harvest/lib.
 * `opts.download(url, out)` and `opts.artifacts` are injection seams for the
 * offline tests; production uses curl and the pinned artifacts. */
export function ensureModelJars(cacheRoot, opts = {}) {
  const download = opts.download ?? curlDownload;
  const artifacts = opts.artifacts ?? PIN.modelArtifacts;
  const libDir = join(cacheRoot, 'lib');
  mkdirSync(libDir, { recursive: true });
  const jars = [];
  for (const a of artifacts) {
    const rel = mvnPath(a.groupId, a.artifactId, a.version);
    const dest = join(libDir, `${a.artifactId}-${a.version}.jar`);
    if (!existsSync(dest)) {
      // Maven Central rate-limits shared CI runner IPs (HTTP 429), so try
      // Google's official Central mirror first and keep Central as the
      // fallback (#3109). The jar is sha256-verified below either way. Back
      // off and retry per source; download to a temp name and rename, so a
      // failed or partial transfer never leaves a truncated jar that looks
      // cached.
      const part = `${dest}.part`;
      let lastErr = null;
      for (const base of MAVEN_CENTRAL_SOURCES) {
        try {
          download(`${base}/${rel}`, part);
          lastErr = null;
          break;
        } catch (e) {
          lastErr = e;
          rmSync(part, { force: true });
        }
      }
      if (lastErr) throw lastErr;
      renameSync(part, dest);
    }
    const actual = execFileSync('sha256sum', [dest]).toString().split(/\s+/)[0];
    if (a.sha256 && actual !== a.sha256) {
      throw new HarvestError(
        `${a.artifactId}-${a.version}.jar sha256 mismatch: got ${actual}, want ${a.sha256}`);
    }
    jars.push(dest);
  }
  return jars;
}

/** Compile (once) and run the Java extractor over `programs`, returning the
 * per-program serialisation results. Requires a JDK on PATH. */
export function serialiseThroughZeebe(programs, cacheRoot) {
  const jars = ensureModelJars(cacheRoot);
  const classesDir = join(cacheRoot, 'classes');
  mkdirSync(classesDir, { recursive: true });
  const srcFile = join(here, 'tools', 'HarvestExtract.java');
  const classFile = join(classesDir, 'HarvestExtract.class');
  const cp = jars.join(':');
  if (!existsSync(classFile) || statSync(classFile).mtimeMs < statSync(srcFile).mtimeMs) {
    execFileSync('javac', ['-cp', cp, '-d', classesDir, srcFile], { stdio: 'inherit' });
  }
  const out = execFileSync(
    'java', ['-cp', `${classesDir}:${cp}`, 'HarvestExtract'],
    { input: JSON.stringify(programs), maxBuffer: 1 << 28 });
  return JSON.parse(out.toString());
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

export function harvest(checkoutRoot, { serialise = true, cacheRoot } = {}) {
  const root = cacheRoot ?? defaultCacheRoot();
  const harvested = [];
  const unparseable = [];
  let scannedFiles = 0;

  for (const testPath of PIN.testPaths) {
    const abs = join(checkoutRoot, testPath);
    if (!existsSync(abs)) throw new HarvestError(`pinned test path not found in checkout: ${testPath}`);
    for (const file of walk(abs)) {
      scannedFiles++;
      const src = readFileSync(file, 'utf8');
      const rel = relative(checkoutRoot, file);
      const chains = parseFile(src);
      chains.forEach((chain) => {
        const id = harvestId(rel, chain.index, chain.processId ?? 'unknown', chain.variant);
        const entry = {
          id,
          source: rel,
          processId: chain.processId,
          calls: chain.calls,
        };
        if (chain.reason) {
          unparseable.push({ ...entry, reason: chain.reason });
        } else {
          harvested.push(entry);
        }
      });
    }
  }

  // Serialise each harvested IR through the real Zeebe model API.
  let serialised = [];
  if (serialise && harvested.length) {
    const results = serialiseThroughZeebe(
      harvested.map((h) => ({ id: h.id, processId: h.processId, calls: h.calls })), root);
    const byId = new Map(results.map((r) => [r.id, r]));
    for (const h of harvested) {
      const r = byId.get(h.id);
      if (r && r.ok) {
        // Canonicalise the model API's random-UUID ids so the committed corpus
        // is byte-reproducible (drift-guarded); the model is unchanged.
        serialised.push({ ...h, xml: canonicaliseXml(r.xml) });
      } else {
        unparseable.push({ ...h, reason: `serialise:${r?.error ?? 'no-result'}` });
      }
    }
  } else {
    serialised = harvested;
  }

  return { scannedFiles, harvested: serialised, unparseable };
}

function main() {
  const args = process.argv.slice(2);
  const checkout = args.find((a) => !a.startsWith('--'));
  if (!checkout) {
    console.error('usage: node formal/harvest/harvest.mjs <zeebe-test-checkout> [--out dir] [--no-serialise]');
    process.exit(2);
  }
  const outIdx = args.indexOf('--out');
  const outDir = outIdx >= 0 ? args[outIdx + 1] : join(here, 'corpus');
  const serialise = !args.includes('--no-serialise');

  const { scannedFiles, harvested, unparseable } = harvest(checkout, { serialise });

  mkdirSync(outDir, { recursive: true });
  mkdirSync(join(outDir, 'ir'), { recursive: true });
  for (const h of harvested) {
    writeFileSync(join(outDir, 'ir', `${h.id}.json`), JSON.stringify(h, null, 2) + '\n');
  }

  const summary = {
    generator: 'formal/harvest/harvest.mjs',
    zeebe: { repository: PIN.repository, ref: PIN.ref, sha: PIN.sha, modelVersion: PIN.modelVersion },
    scannedFiles,
    harvested: harvested.length,
    unparseable: unparseable.length,
    unparseableReasons: unparseable.reduce((m, u) => {
      const k = u.reason.split(':')[0];
      m[k] = (m[k] ?? 0) + 1;
      return m;
    }, {}),
  };
  writeFileSync(join(outDir, 'harvest-summary.json'), JSON.stringify(summary, null, 2) + '\n');
  writeFileSync(join(outDir, 'unparseable.json'), JSON.stringify(unparseable, null, 2) + '\n');
  console.log(JSON.stringify(summary, null, 2));
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  main();
}
