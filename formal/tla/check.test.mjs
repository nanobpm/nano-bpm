// Tests for how check.sh runs TLC. `java` and the hash tool are stubs, so no
// model is checked here.
import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { chmodSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const checkSh = fileURLToPath(new URL('./check.sh', import.meta.url));
const pinnedHash = readFileSync(checkSh, 'utf8').match(/^TLA_SHA256="(\w+)"$/m)[1];

const PASS = 'Model checking completed. No error has been found.\n20 distinct states found, 0 states left on queue.';
const EMPTIED = 'Error: Invariant NoLostWrite is violated.\nError: Invariant OneHistory is violated.\n';

/** Runs check.sh with a `java` that prints `outputs[model]` and records its arguments. */
function check(outputs) {
  const dir = mkdtempSync(path.join(tmpdir(), 'check-sh-'));
  try {
    const bin = path.join(dir, 'bin');
    mkdirSync(bin);
    for (const [model, { out, code = 0 }] of Object.entries(outputs)) {
      writeFileSync(path.join(dir, `${model}.tla.out`), `${out}\n`);
      writeFileSync(path.join(dir, `${model}.tla.code`), `${code}`);
    }
    const jar = path.join(dir, 'tla2tools.jar');
    writeFileSync(jar, '');
    const stub = (name, body) => {
      writeFileSync(path.join(bin, name), `#!/usr/bin/env bash\n${body}\n`);
      chmodSync(path.join(bin, name), 0o755);
    };
    stub('sha256sum', `echo "${pinnedHash}  $1"`);
    stub('java', [
      `model="\${@: -1}"`,
      `echo "$*" > "$STUB_DIR/$model.args"`,
      `for a in "$@"; do case "$a" in -Djava.io.tmpdir=*) d="\${a#*=}"; [[ ! -d "$d" ]] || echo "$d" > "$STUB_DIR/$model.tmpdir";; esac; done`,
      `cat "$STUB_DIR/$model.out"`,
      `exit "$(cat "$STUB_DIR/$model.code")"`,
    ].join('\n'));
    const run = spawnSync('bash', [checkSh, ...Object.keys(outputs)], {
      encoding: 'utf8',
      env: { ...process.env, PATH: `${bin}:${process.env.PATH}`, STUB_DIR: dir, TLA2TOOLS_JAR: jar, FORMAL_LOG_DIR: '' },
    });
    const recorded = (suffix) => Object.fromEntries(readdirSync(dir).filter((f) => f.endsWith(suffix))
      .map((f) => [f.replace(suffix, ''), readFileSync(path.join(dir, f), 'utf8')]));
    return {
      status: run.status, output: run.stdout + run.stderr, args: recorded('.tla.args'), tmpdirs: recorded('.tla.tmpdir'),
    };
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test('a model that reads traces back runs with one worker, so its result is the same every time', () => {
  const { status, output, args } = check({
    LGGrow: { out: PASS },
    LGEmptied: { out: `${EMPTIED}9 distinct states found, 0 states left on queue.`, code: 12 },
    LGTwoVoters: { out: 'Error: Invariant NoNewWeakness is violated.\n9 distinct states found, 0 states left on queue.', code: 12 },
  });
  assert.equal(status, 0, output);
  assert.match(args.LGGrow, / -workers auto /);
  for (const model of ['LGEmptied', 'LGTwoVoters']) {
    assert.match(args[model], / -continue /);
    assert.match(args[model], / -workers 1 /);
  }
  assert.equal(output.match(/^ok /gm).length, 3, output);
});

// TLC unpacks its standard modules (Naturals.tla, ...) to fixed names in
// java.io.tmpdir and deletes them on exit, so two JVMs that share the directory
// can remove a module that the other one is parsing.
test('each TLC process has its own existing temporary directory', () => {
  const violated = { out: 'Error: Invariant NoNewWeakness is violated.\n9 distinct states found, 0 states left on queue.', code: 12 };
  const { args, tmpdirs } = check({ LGGrow: { out: PASS }, LGEmptied: violated, LGTwoVoters: violated });
  assert.deepEqual(Object.keys(args).sort(), ['LGEmptied', 'LGGrow', 'LGTwoVoters']);
  const dirs = Object.keys(args).map((model) => tmpdirs[model]);
  assert.ok(dirs.every(Boolean), `a TLC process got no existing -Djava.io.tmpdir: ${JSON.stringify(tmpdirs)}`);
  assert.equal(new Set(dirs).size, dirs.length, `TLC processes share a directory: ${dirs}`);
});

test('every script that starts TLC sets java.io.tmpdir', () => {
  const formal = fileURLToPath(new URL('..', import.meta.url));
  const launchers = readdirSync(formal, { recursive: true })
    .filter((f) => /\.(sh|mjs)$/.test(f) && !/\.test\.mjs$/.test(f) && !f.includes('node_modules'))
    .map((f) => [f, readFileSync(path.join(formal, f), 'utf8')])
    .filter(([, text]) => text.includes('tlc2.TLC'));
  assert.ok(launchers.length >= 4, `found only ${launchers.map(([f]) => f)}`);
  // The option must be in the same command, so look just before the class name.
  const shared = launchers.filter(([, text]) => text.split('tlc2.TLC').slice(0, -1)
    .some((before) => !before.slice(-300).includes('-Djava.io.tmpdir=')));
  assert.deepEqual(shared.map(([f]) => f), []);
});

test('a TLC crash after the expected violations fails, and says that TLC did not finish', () => {
  const { status, output } = check({
    LGEmptied: { out: `${EMPTIED}Error: TLC threw an unexpected exception.\n5621 states left on queue.`, code: 255 },
    LGTwoVoters: { out: 'Error: Invariant NoNewWeakness is violated.\n9 distinct states found, 0 states left on queue.', code: 12 },
  });
  assert.equal(status, 1, output);
  assert.match(output, /FAIL {2}LayoutGrow\/LGEmptied .*TLC did not finish \(exit 255\)/);
  assert.match(output, /ok {4}LayoutGrow\/LGTwoVoters/);
});

// With -continue the pinned TLC exits 0 after invariant violations and 13 after
// a temporal one. Any status outside the verdict statuses is a failure of TLC.
test('a fatal TLC exit fails even when the queue is empty and the violations are the expected ones', () => {
  const done = '9 distinct states found, 0 states left on queue.';
  for (const code of [1, 14, 75, 76, 77, 137, 150, 153, 255]) {
    const { status, output } = check({
      LGEmptied: { out: `${EMPTIED}${done}\nError: TLC threw an unexpected exception.`, code },
    });
    assert.equal(status, 1, output);
    assert.match(output, new RegExp(`FAIL {2}LayoutGrow/LGEmptied .*TLC did not finish \\(exit ${code}\\)`));
  }
  for (const code of [0, 11, 12, 13]) {
    const { status, output } = check({ LGEmptied: { out: `${EMPTIED}${done}`, code } });
    assert.equal(status, 0, output);
  }
});
