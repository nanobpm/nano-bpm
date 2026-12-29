// Guard (#4573): the `caught-up.sh` in docs/runbook-cluster.md decides whether
// an operator may take the next node down, so it must fail on anything it could
// not verify. Runs the script exactly as published, with a fake `curl`.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const page = readFileSync(join(root, 'docs', 'runbook-cluster.md'), 'utf8');
const script = page.match(/```bash\n(# caught-up\.sh [\s\S]*?)```/)?.[1];

const URLS = ['http://n0', 'http://n1', 'http://n2'];

/** One `/debug/raft` row, in the format of `raft_debug_body` in server/src/raft_debug.rs. An `undefined` field is left out. */
const row = (node, partition, over = {}) => {
  const f = {
    partition, node, state: node === partition % 3 ? 'Leader' : 'Follower', term: 3, leader: partition % 3,
    last_log: 900, applied: 900, apply_lag: 0, snapshot: -1, purged: -1, ...over,
  };
  return Object.entries(f).filter(([, v]) => v !== undefined).map(([k, v]) => `${k}=${v}`).join(' ');
};
const report = (node, partitions = [0, 1, 2]) => `${partitions.map((p) => row(node, p)).join('\n')}\n`;
const healthy = () => URLS.map((_, node) => ({ body: report(node) }));

/** Runs the published script. `nodes[i]` is what `curl` prints and exits with for URL i. */
function run(nodes, args = ['3', ...URLS]) {
  const dir = mkdtempSync(join(tmpdir(), 'caught-up-'));
  try {
    nodes.forEach(({ body = '', exit = 0 }, i) => {
      writeFileSync(join(dir, `n${i}.body`), body);
      writeFileSync(join(dir, `n${i}.exit`), String(exit));
    });
    writeFileSync(join(dir, 'curl'), `#!/usr/bin/env bash
for a in "$@"; do case "$a" in http://*) n=\${a#http://}; n=\${n%%/*} ;; esac; done
cat "${dir}/$n.body"; exit "$(cat "${dir}/$n.exit")"
`);
    chmodSync(join(dir, 'curl'), 0o755);
    writeFileSync(join(dir, 'caught-up.sh'), script);
    const r = spawnSync('bash', [join(dir, 'caught-up.sh'), ...args], {
      encoding: 'utf8',
      env: { ...process.env, PATH: `${dir}${delimiter}${process.env.PATH}`, NANOBPM_API_TOKEN: 't' },
    });
    assert.ifError(r.error);
    return { status: r.status, out: r.stdout + r.stderr };
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

const passes = ({ status, out }) => {
  assert.equal(status, 0, out);
  assert.match(out, /^caught up$/m);
};
const refuses = ({ status, out }, reason) => {
  assert.notEqual(status, 0, out);
  assert.doesNotMatch(out, /^caught up$/m);
  if (reason) assert.match(out, reason);
};

test('the runbook contains the script', () => assert.ok(script));

test('a healthy cluster passes, and a small lag is allowed', () => {
  passes(run(healthy()));
  const nodes = healthy();
  nodes[1].body = `${[row(1, 0, { applied: 850 }), row(1, 1), row(1, 2)].join('\n')}\n`;
  passes(run(nodes));
});

test('a cluster with more partitions than nodes passes', () => {
  const all = [0, 1, 2, 3, 4, 5];
  passes(run(URLS.map((_, n) => ({ body: report(n, all) })), ['6', ...URLS]));
});

test('a failed transfer is refused, even after every row arrived', () => {
  const nodes = healthy();
  nodes[2].exit = 28;
  refuses(run(nodes), /http:\/\/n2 DOWN/);
  refuses(run([{ exit: 7 }, { exit: 7 }, { exit: 7 }]));
});

test('an empty answer is refused', () => {
  const nodes = healthy();
  nodes[2].body = '';
  refuses(run(nodes), /reported by 2 of 3 nodes/);
});

test('a partition that no node reports is refused', () => {
  refuses(run(URLS.map((_, n) => ({ body: report(n, [0, 1]) }))), /partition 2: reported by 0 of 3 nodes/);
});

test('a partition outside the expected range is refused', () => {
  refuses(run(healthy(), ['2', ...URLS]), /partition 2: not expected/);
});

test('one node asked twice does not count as two', () => {
  const nodes = healthy();
  nodes[2] = nodes[1];
  refuses(run(nodes), /reported by 2 of 3 nodes/);
});

test('a missing or invalid argument is refused', () => {
  refuses(run(healthy(), URLS), /usage/);
  refuses(run(healthy(), ['3', ...URLS.slice(0, 2)]), /usage/);
  refuses(run(healthy(), ['0', ...URLS]), /usage/);
  refuses(run(healthy(), ['', ...URLS]), /usage/);
});

test('no leader, two leaders, an old term, a lag and a stopped member are refused', () => {
  const withRow = (node, over) => {
    const nodes = healthy();
    nodes[node].body = `${[row(node, 0, over), row(node, 1), row(node, 2)].join('\n')}\n`;
    return run(nodes);
  };
  refuses(withRow(0, { state: 'Candidate' }), /partition 0: 0 leaders/);
  refuses(withRow(1, { state: 'Leader' }), /partition 0: 2 leaders/);
  refuses(withRow(1, { term: 2 }), /behind/);
  refuses(withRow(1, { applied: 849 }), /behind/);
  refuses(withRow(1, { state: 'Shutdown' }), /state Shutdown/);
});

// A field the script compares but cannot read must not count as 0 or as equal.
for (const field of ['partition', 'node', 'state', 'term', 'leader', 'applied']) {
  test(`a missing, empty or unreadable ${field} is refused`, () => {
    for (const value of [undefined, '', '?', '-1', '9x']) {
      const broken = (nodes) => run(URLS.map((_, n) => ({
        body: `${[row(n, 0, nodes.includes(n) ? { [field]: value } : {}), row(n, 1), row(n, 2)].join('\n')}\n`,
      })));
      refuses(broken([0])); // the leader
      refuses(broken([1])); // a follower
      refuses(broken([0, 1, 2])); // every node, so the values agree
    }
  });
}

test('a leader without its applied index does not let empty followers pass', () => {
  const nodes = URLS.map((_, n) => ({
    body: `${[row(n, 0, { applied: n === 0 ? undefined : 0 }), row(n, 1), row(n, 2)].join('\n')}\n`,
  }));
  refuses(run(nodes), /http:\/\/n0: unreadable row/);
});

test('an answer that is not a raft report is refused', () => {
  const nodes = healthy();
  nodes[2].body += '<html>partial</html>\n';
  refuses(run(nodes), /http:\/\/n2: unreadable row/);
});
