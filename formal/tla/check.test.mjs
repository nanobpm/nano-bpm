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
      `cat "$STUB_DIR/$model.out"`,
      `exit "$(cat "$STUB_DIR/$model.code")"`,
    ].join('\n'));
    const run = spawnSync('bash', [checkSh, ...Object.keys(outputs)], {
      encoding: 'utf8',
      env: { ...process.env, PATH: `${bin}:${process.env.PATH}`, STUB_DIR: dir, TLA2TOOLS_JAR: jar, FORMAL_LOG_DIR: '' },
    });
    const args = Object.fromEntries(readdirSync(dir).filter((f) => f.endsWith('.tla.args'))
      .map((f) => [f.replace('.tla.args', ''), readFileSync(path.join(dir, f), 'utf8')]));
    return { status: run.status, output: run.stdout + run.stderr, args };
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

test('a TLC crash after the expected violations fails, and says that TLC did not finish', () => {
  const { status, output } = check({
    LGEmptied: { out: `${EMPTIED}Error: TLC threw an unexpected exception.\n5621 states left on queue.`, code: 255 },
    LGTwoVoters: { out: 'Error: Invariant NoNewWeakness is violated.\n9 distinct states found, 0 states left on queue.', code: 12 },
  });
  assert.equal(status, 1, output);
  assert.match(output, /FAIL {2}LayoutGrow\/LGEmptied .*TLC did not finish \(exit 255\)/);
  assert.match(output, /ok {4}LayoutGrow\/LGTwoVoters/);
});
