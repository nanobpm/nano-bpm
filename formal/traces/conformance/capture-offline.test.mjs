// Guards #2693: a Zeebe capture in CI must never depend on a live Maven
// Central fetch. capture.sh's NANO_TRACES_OFFLINE=1 turns every cold-build
// precondition into a distinct "cache miss" (exit 3), and the consumer
// workflows only RESTORE the cache that zeebe-traces-cache.yml alone writes.
import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'

const here = path.dirname(fileURLToPath(import.meta.url))
const repo = path.resolve(here, '../../..')
const capture = path.join(repo, 'formal/traces/capture.sh')
const sha = JSON.parse(fs.readFileSync(path.join(repo, 'formal/parity/zeebe-pin.json'), 'utf8')).sha

function offline (setup) {
  const cache = fs.mkdtempSync(path.join(os.tmpdir(), 'nano-traces-offline-'))
  try {
    const src = path.join(cache, `camunda-${sha}`)
    setup?.(src)
    const r = spawnSync(capture, [], {
      encoding: 'utf8',
      env: { ...process.env, NANO_TRACES_OFFLINE: '1', NANO_TRACES_CACHE: cache, ZEEBE_TRACES_JAVA_HOME: '/nonexistent-jdk' }
    })
    return r
  } finally {
    fs.rmSync(cache, { recursive: true, force: true })
  }
}

test('empty cache: distinct cache miss, no clone', () => {
  const r = offline()
  assert.equal(r.status, 3, r.stderr)
  assert.match(r.stderr, /cache miss — no pinned camunda checkout/)
  assert.match(r.stderr, /zeebe-traces-cache\.yml/)
})

test('built checkout without its Maven repository: cache miss on the classpath', () => {
  const r = offline((src) => {
    fs.mkdirSync(path.join(src, '.git'), { recursive: true })
    fs.writeFileSync(path.join(src, '.nano-traces-built'), '')
    fs.writeFileSync(path.join(src, '.nano-traces-classpath'), '/nonexistent/.m2/a.jar:/nonexistent/.m2/b.jar')
  })
  assert.equal(r.status, 3, r.stderr)
  assert.match(r.stderr, /classpath entry missing from the Maven repository: \/nonexistent\/\.m2\/a\.jar/)
})

test('unbuilt checkout: cache miss, not a cold Maven build', () => {
  const r = offline((src) => fs.mkdirSync(path.join(src, '.git'), { recursive: true }))
  assert.equal(r.status, 3, r.stderr)
  assert.match(r.stderr, /engine build is absent/)
})

// The harvest lays out DI in-process (Layout.java, #3608): capture.sh builds no
// Rust binary, so an offline capture never reaches a cargo registry. If a cargo
// build comes back, it must honour offline mode like every other step (#2693).
test('offline harvest: any cargo invocation honours offline mode', () => {
  const sh = fs.readFileSync(capture, 'utf8')
  const builds = sh.split('\n').filter((l) => /\bcargo\s+(build|run)\b/.test(l) && !l.trim().startsWith('#'))
  for (const l of builds) assert.match(l, /cargo_offline\[@\]/, `every cargo invocation must honour offline mode: ${l}`)
})

// The defect class: any workflow that runs capture.sh with the read/write
// cache action (or without NANO_TRACES_OFFLINE on a hit) brings the network
// back into the check. Only the warmer may save the zeebe-traces cache. A
// consumer sets NANO_TRACES_OFFLINE on a cache hit or when the warm job handed
// it a run-scoped artifact (a PR warming a new pin), and only otherwise falls
// back to the cold build (#3087). The warmer saves the persistent cache on main only.
test('only zeebe-traces-cache.yml writes the zeebe-traces cache; capture runs offline elsewhere', () => {
  const dir = path.join(repo, '.github/workflows')
  const warmer = 'zeebe-traces-cache.yml'
  let consumers = 0
  for (const f of fs.readdirSync(dir).filter((f) => f.endsWith('.yml'))) {
    const y = fs.readFileSync(path.join(dir, f), 'utf8')
    if (!y.includes('zeebe-traces-m2-')) continue
    const writers = [...y.matchAll(/uses: actions\/cache(\/save)?@[^\n]*\n\s+with:\n\s+path: \|\n\s+~\/\.cache\/nano-zeebe-traces/g)]
    if (f === warmer) {
      assert.ok(writers.length > 0, `${f} must save the cache`)
      assert.match(y, /if: steps\.restore\.outputs\.cache-hit != 'true' && github\.ref == 'refs\/heads\/main'\n\s+uses: actions\/cache\/save@/, `${f} must save the persistent cache on main only`)
      assert.match(y, /github\.ref != 'refs\/heads\/main'\n\s+uses: actions\/upload-artifact@/, `${f} must hand a PR warm-up over as a run-scoped artifact`)
      continue
    }
    consumers++
    assert.equal(writers.length, 0, `${f} must only restore the zeebe-traces cache (actions/cache/restore)`)
    assert.match(
      y,
      /NANO_TRACES_OFFLINE: \$\{\{ \(steps\.traces-cache\.outputs\.cache-hit == 'true' \|\| steps\.traces-artifact\.outcome == 'success'\) && '1' \|\| '' \}\}/,
      `${f} must run capture.sh offline on a cache hit or with the run-scoped warm-up (and only then)`
    )
    assert.match(y, /id: traces-artifact\n\s+if: [^\n]*needs\.warm\.outputs\.artifact[^\n]*\n\s+uses: actions\/download-artifact@/, `${f} must download the run-scoped warm-up on a miss`
    )
    assert.match(y, /id: traces-cache\n\s+uses: actions\/cache\/restore@/, `${f} must restore the cache as step traces-cache`)
    assert.match(y, /uses: \.\/\.github\/workflows\/zeebe-traces-cache\.yml/, `${f} must warm via the warmer job`)
  }
  assert.ok(consumers >= 2, 'expected the conformance and fuzz workflows')
})
