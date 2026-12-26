# ReFlex / Verus spike: the Raft log store index (#3260)

A spike to see whether [ReFlex](https://github.com/reflex-prover/reflex)-style
Verus refinement proofs fit `server/crates/nano-server-raft`. Kani and Aeneas
(`formal/kani/`, `formal/lean/`) cover `engine-core` decision kernels only, and
TLA+ covers Raft only abstractly. The Raft glue has no code-level proof.

**Recommendation: do not adopt yet. Revisit after #111.** The proof below works
and is cheap to check. But it proves a *port* of the log store's index, not the
production file, so the port is a second implementation and a drift surface
(see "Keeping it in sync"). ReFlex's full method (ghost-log `GLog`/`GHist`
handles over the real code) only pays off once the store's index decisions are
factored into a pure kernel that production calls directly, as AGENTS.md "Write
Provable Code" asks for `engine-core`. That refactor belongs on the post-#111
code, not on the vendored openraft 0.9.24 store this spike reads.

No production code changed. The proof found no defect.

## What is proven

`logstore_refinement.rs` ports the index bookkeeping of
`raft_logstore.rs` (`Inner::log`, `last_purged`, `vote`) as `Store`, and proves
it refines an abstract log `AbsLog { base, purged, terms }`. `terms[i]` is the
term of log index `base + i`.

| Operation (production) | Proven property |
|---|---|
| invariant `wf` | indices are contiguous from `base` (so the dense `Vec` equals the production `BTreeMap`), `last_purged.index + 1 == base`, no `u64` overflow |
| `append_entries` | append-only: `terms' = terms.push(term)`, purge marker and vote unchanged |
| `truncate` | truncate-after-conflict: `terms' = terms.take(at - base)`, clamped to the log length; nothing below `base` touched |
| `purge` | purge-below-snapshot: `terms' = terms.skip(index + 1 - base)`, clamped, so a purge past the end (after a snapshot install) empties the log; `purged' = log_id`, `base' = index + 1` |
| `get_log_state` | last log id is the newest entry, else the purge marker |
| `try_get_log_entries` (one index) | present iff in `[base, base + len)`, with the abstract term |
| `save_vote` / `read_vote` | under openraft's contract (it only saves a vote `>=` the current one) the stored vote is monotonic, and saving it changes nothing else |
| `scenario` | the contracts compose: append, conflict truncate, re-append, purge, purge past the end |

Every exec function is free of panics and overflow (Verus checks this by
default). No `assume`, `admit` or `external_body`.

**Negative controls.** `check.sh` applies four mutations to a scratch copy and
requires Verus to reject each one: purge forgets the marker; truncate keeps one
entry too many; `get_log_state` ignores the marker on an empty log; purge is
off by one. All four are rejected.

**Trusted boundary (assumed, not proven).** The openraft caller contract:
appends are contiguous after the last log id; truncate is never below the
purge point; purge is monotonic (`index + 1 >= base`); votes are saved in
order. The production store does not check any of these. It trusts openraft.
For example, `purge` sets `last_purged` unconditionally, so an out-of-order
purge would move the marker backwards. These are `requires` clauses in the
port. Disk, fsync, segment files, codec and metrics are out of scope.

## Where it got stuck (why a port, not the production file)

- `Inner` holds a `File`, `PathBuf` and `BTreeMap<u64, Stored>`. It calls
  `serde_json`, `fs::*`, `fsync` and metrics, and sits behind a `Mutex` in an
  `async` trait impl over openraft generics. Verus cannot verify any of these
  in place. ReFlex handles this with a hand-maintained port plus a
  `port-audit.md` of every change. That is the same drift surface.
- `vstd` has no spec for `BTreeMap::split_off`, which both `truncate` and
  `purge` use. The port uses a dense `Vec`. This is sound only because `wf`
  proves the keys are contiguous, and production relies on that without
  checking it.
- The segment bookkeeping (`SegMeta`, roll, `rewrite_after_truncate`, unlinking
  fully purged sealed segments) and the RAM hot-window demotion were not
  ported. They are the next components worth proving, and the ones most likely
  to hide a real bug.
- The full ReFlex framework (its `GLog`/`GHist` ghost-log library, tickets for
  interleaved actions, the transpiler) needs its own crate and x86-64 Linux CI
  (the quick start measures only there). This spike uses plain Verus and
  `vstd`.

## Running

```bash
formal/reflex/check.sh            # installs Verus on first use, proves, runs negative controls
VERUS_BIN=/path/to/verus formal/reflex/check.sh   # use an existing binary
```

**Install (no sudo).** `check.sh` downloads the pinned release zip
(`0.2026.12.13.c2ee748`, about 32 MB) into `$VERUS_HOME` (default
`~/.cache/nano-verus`), and `rustup` installs the matching toolchain
(`1.100.1`). That is all a fleet worker needs. ReFlex's quick start pins rolling
build `0.2026.12.11.db8bdff`. Its `arm64-macos` asset is no longer downloadable,
so this spike pins the next stable release, which accepts the same syntax.
Verus now requires `final(self)` in `&mut self` postconditions.

## Cost (measured on an M1 Max, macOS)

| Measure | Value |
|---|---|
| Proof alone | 12 verified, 0 errors; ~11 s wall, ~2.3 s CPU, ~300 MB peak RSS |
| `check.sh` (proof + 4 controls) | ~90 s wall, ~13 s CPU |
| Install | 32 MB download, ~10 s |
| Proof-to-code ratio | ~45 lines of exec code against ~210 lines of spec, proof and contracts in a 259-line file: about 4.5:1 |
| Human review | the trusted surface is the `AbsLog`/`wf`/`view` definitions, the `requires` clauses (the openraft contract) and the port's fidelity to `raft_logstore.rs`: ~70 lines, about 27% of the file. That is far above ReFlex's ~2.2% claim, because the claim amortises a fixed spec over a large verified body, and this body is small. |
| Model tokens | not separately metered. One agent session wrote the spec and proof in 3 Verus iterations. |
| CI cost if scheduled | under 2 min on a hosted runner, including install. Negligible. |

## Keeping it in sync (the drift surface)

The port and `raft_logstore.rs` are two implementations, and nothing ties them
together. A change to the production `truncate`/`purge` index logic would leave
this proof green. Options, in order of preference:

1. **(Recommended, after #111.)** Extract the index decisions (which keys to
   drop on truncate and purge, the new marker, last-log-id selection) into a
   pure, dependency-free kernel module in `nano-server-raft` that production
   calls. Verus then checks that module itself, with no port.
2. Keep the port, and add a refinement `proptest` in `nano-server-raft` that
   runs `RaftLogStore` and a Rust copy of the port through the same operation
   sequences. This narrows the drift but does not remove it.

Not added: a scheduled CI job. The issue makes the nightly job conditional on
the spike succeeding as an adoptable method. Until option 1 lands, a nightly job
would keep checking a port that can drift from production without anyone
noticing.
