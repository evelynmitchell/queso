# Queso — Status Review & Gap Analysis

*Snapshot as of 2026-08-18. Covers what's built, the confidence behind it, and the
gap to a **deployable, documented, CI/CD'd** state.*

*(Supersedes the 2026-07-10 snapshot, which predated Phases 6–8. The headline
change since then: the "no real network, no real disk, no runnable node" gap that
dominated the previous §4 is closed — `crates/net`, `queso-node`, TLS, fsync'd
durability, status/metrics endpoints, a load generator, an operator CLI, a fly.io
deployment path, and an etcd comparison harness all exist and are tested.)*

---

## 1. Executive summary

Queso is a **rigorous, formally-grounded implementation of the QuePaxa consensus
algorithm** — built ground-up in Rust with a deterministic simulation harness, an
explicit property model, two model-checked TLA+ specifications, and a real-network
shell that runs the *same* verified state machine over TCP with fsync'd durability.

**What it is:** a research-/reference-quality implementation of the algorithm and a
linearizable KV store on top of it, exercised under adversarial *simulation* and, at
the transport layer, under real multi-process reboot and fault-injection tests.
Every safety-critical claim is backed by a fresh-environment critical review, a
property-test corpus, and — for the consensus core — an exhaustive TLC proof.

**What it is not:** production software. The KV application is a demonstration
(fixed 64-bit values, no pipelining), durability is a whole-state snapshot fsync
rather than an incremental WAL, there is no log compaction, and none of it has run
real traffic. See §4 for the honest remaining gaps.

**All phases through M7 are complete.**

| Milestone | Scope | Status |
|-----------|-------|--------|
| M0 | Deterministic simulation harness | ✅ merged (#2, #5, #6) |
| M1 | Abstract + concrete consensus | ✅ merged (#8, #10, #12, #14, #16, #20) |
| M2 | Leader fast path | ✅ merged (#17) |
| M3 | Multi-slot log + linearizable KV (crash **and** restart) | ✅ merged (#19, #22) |
| M4 | Hedging (timeout-free recovery) | ✅ merged (#24) |
| M5 | Auto-tuning (multi-armed bandit) | ✅ merged (#28) |
| M6 | Real transport, deployment, fuzzing, perf & comparison | ✅ merged (#30 — #32, #33, #34, #35) |
| M7 | Operability: durability hardening, TLS, status/metrics, admin CLI | ✅ merged (#45 — #46, #47) |
| — | Phase 9: Antithesis-style conformance testing | ✅ 9.1 (#55), 9.2 (#56), 9.3 (#54 — Antithesis test template packaged; the run itself needs the owner's account) |

---

## 2. Accomplishments (built & merged)

**Eight crates + two formal specs**, ~285 test functions, CI green on every PR.

### `crates/sim` — deterministic simulation harness (Phase 0)
- Single-threaded discrete-event kernel; virtual logical clock; one seeded PRNG.
- **Determinism enforced by lint** — `clippy.toml` bans `Instant::now`, `SystemTime`,
  threads, `thread_rng`, `HashMap`/`HashSet`. Reproducibility gate: `seed → identical
  trace`, byte-for-byte.
- **Two adversary classes at the type level**: content-oblivious (can't read payloads —
  the class under which randomized-liveness holds, per assumption A3) vs content-aware.
- Fault injection: crash, restart (volatile-state loss), partition/heal (a genuine cut,
  dropped at delivery too), slow-node. Trace recorder for offline checking.

### `crates/consensus` — the QuePaxa protocol (Phases 1–3, 5)
- **Abstract core (Algorithm 1):** `tcast`, the E/C/U sets, `best(E)=best(U)` decision.
- **Concrete core (Algorithm 4):** the integer ISR (Algorithm 3), four-phase protocol,
  threshold logical clock (`step = 4·round + phase`), proposer/recorder split — under
  **genuine asynchrony** (reordering, drops, recorders at different steps).
- **Leader fast path (§4.2.5):** reserved `H` priority → one-round-trip commit, with a
  proven-safe fallback to the leaderless path.
- **Hedging (§5):** staggered delay schedule (leader at 0, proposer *k* at `(k-1)·δ`),
  activating only if no earlier progress is seen; **unbounded retry with exponential
  backoff** (issue #13 — backoff bounds the retry *rate*, never the *count*, so a
  network that heals arbitrarily late still resumes the slot). `O(n)` rather than
  `O(n²)` messaging under synchrony — *tested, power measured* (#117):
  `hedging.rs::d2_…` asserts, at n ∈ {3, 5, 7, 11, 21}, that no backup
  activated and that the message counts are **exactly** `2n` leader-only
  against `2n²` for the δ=0 all-active baseline over the identical scenario —
  6/18, 10/50, 14/98, 22/242, 42/882. Pinned as equalities, not bounds, and
  the pins are measured: doubling the leader's fan-out is caught (`left: 12,
  right: 6` at n=3) where the `≤ 4n` bound they replace passed it.
  (The figures "10 vs 50 msgs at n=5; 42 vs 882 at n=21" stood here from this
  file's first commit and traced to no test — #117 was opened because they
  were *unsourced*, not because they were wrong. Re-measured into the test,
  they are exactly right; the n=21 case that no test used to construct now
  exists. The `2n` figure is the leader-only cost within a budget shorter
  than δ, which the test asserts as a premise.)

### `crates/smr` — replicated log + linearizable KV (Phases 4, 6)
- Multi-slot log (prefix consistency, total order, gap-free apply) chaining per-slot
  consensus.
- Linearizable KV with **reads-through-log** (the Meerkat mechanism — a losing `Get`
  catches up and re-proposes; fell out of the existing catch-up path with *zero*
  special-case code).
- Idempotency via `(client, seq)`; **durability + crash-recovery** (durable/volatile
  split, write-before-reply, catch-up with a re-arm watchdog so a restarted-while-
  isolated replica rejoins rather than zombie-parking).
- **In-tree linearizability checker** (Wing-Gong backtracking), proven sound at
  invocation/completion ties and against a real harness-produced stale-read anomaly.
- **Auto-tuning (`tuning.rs`, M5):** multi-armed-bandit leader and δ selection, verified
  safety-inert under the adversary. *Simulation-only — not yet wired to `crates/net`.*

### `crates/net` — the real-I/O shell (Phases 7–8)
The same `SmrNode` state machine, driven by a different `Ctx` — no consensus/SMR logic
changed to accommodate it.

- **Transport & wire** (`transport.rs`, `wire.rs`, `ctx.rs`, `driver.rs`): tokio + TCP,
  length-prefixed bincode framing, peer dialer with reconnection, single-task `!Send`
  driver (structurally immune to the async-heartbeat race class).
- **TLS** (`tls.rs`) — realizes assumption A3's private-channel requirement on links
  that aren't already encrypted.
- **Durability** (`persist.rs`): fsync'd, atomically-renamed whole-state snapshots
  behind a `MAGIC` + `FORMAT_VERSION` header; the write+fsync is offloaded to
  `spawn_blocking`; write-before-reply enforced by a release-mode assert in `driver.rs`;
  group-commit batching so several ready decisions share one fsync.
- **Client & load** (`client.rs`, `bin/queso-bench.rs`): network client library and a
  load generator with honest open-loop latency accounting (coordinated-omission and
  drop-attribution bugs found and fixed in the #37 review).
- **Operability** (`status.rs`, `metrics.rs`, `admin.rs`, `bin/queso-admin.rs`): opt-in
  status/metrics HTTP endpoint with a bounded hand-rolled parser, and an out-of-cluster
  operator CLI that polls every replica and renders a health/catch-up table.
- **Fault injection** (`nemesis.rs`): in-transport latency/drop/partition against a real
  cluster.
- **Conformance observability** (`chain.rs`, Phase 9.2): opt-in
  (`--chain-checkpoints N`) fold of the Chain-of-Blocks hash over applied
  commands, published at fixed slot boundaries via `GET /chain` so an
  out-of-process harness can compare replicas. Volatile and rebuilt from the
  durable applied log at boot — verified against `SIGKILL`ed real processes.
- Tests: real multi-process cluster formation, TLS, group commit, nemesis scenarios,
  bench, admin, status parsing, and `restart_recovery.rs` (spawn real `queso-node`
  processes, `SIGKILL` a majority, assert no acknowledged write is lost).

### `crates/chain` — the shared `(n, h)` hash chain (Phase 9.2)
The Chain-of-Blocks state machine and its stable command encoding, in a leaf
crate depending only on `queso-smr`. Extracted from `crates/conformance` so the
**node** (`queso-net`'s `/chain` checkpoints) and the **harness** compute
byte-identical hashes from the same code — an encoding drift between them would
make every cross-replica comparison silently miss.

### `crates/antithesis` — the Antithesis test template (Phase 9.3)
`queso-antithesis` drives the Chain-of-Blocks workload against replicas that are
already running (containers, under Antithesis) and expresses Queso's properties as
Antithesis assertions: divergence forbidden always and under fault; progress and
no-replica-left-behind in the quiescent branch after faults stop; plus three
`sometimes` properties that fail a run which silently observed nothing. It injects
**no faults of its own** — under Antithesis the platform is the adversary.

Verified locally by `cargo test -p queso-antithesis -- --ignored` (in CI's real-process
job): a real cluster is driven, every assertion is reached and evaluates as expected,
`setup_complete` is signalled, and a negative control confirms the liveness properties
can fail. Not verified: the container build, the registry push, and the run — see
[`antithesis/README.md`](https://github.com/evelynmitchell/queso/blob/main/antithesis/README.md), which is explicit about which is
which.

### `crates/soak` — real-process conformance harness and soak (Phase 9.2)
`RealCluster` implements `queso-conformance`'s `CobTarget` over spawned
`queso-node` OS processes, so the 9.1 observers judge the **real** I/O layer
unchanged, plus a TCP turbulence proxy mesh that partitions replicas at the
*socket* level — cutting live connections and forcing real reconnects, rather
than dropping already-decoded frames the way the in-transport 7.4 nemesis
does. Scripted scenarios cover a healthy cluster, a minority socket partition,
a `SIGKILL`ed and restarted replica, and link latency.

On top of those, a **sustained soak**: a seeded generator draws a randomized
fault schedule (isolations, one-way cuts, crashes, latency — deliberately
overlapping, and never faulting more than `f = (n-1)/2` nodes at once), and a
driver walks it, offering load continuously, checking divergence every step
and judging liveness only after everything heals and every replica has been
given work. A bounded 20s variant runs in a dedicated CI job; the `queso-soak`
binary is the long mode.

Honest limits: byte-stream faults only (no kernel-level loss/reordering); the
fault *schedule* replays from a seed but the run does not — real scheduling,
timers and TCP make the interleaving irreproducible; and the exploration is
human-driven (pick a seed range, read the output) rather than autonomous.

### `crates/conformance` — Chain-of-Blocks harness (Phase 9.1)
A Queso port of Antithesis's Chain-of-Blocks workload — the `(n, h)` hash-chain
state machine, a divergence observer (no two replicas may show a different `h` at
the same `n`) and a liveness observer (who is behind and frozen), fed by a
pluggable `CobTarget` so the same observers can watch the in-process cluster now
and real `queso-node` processes in 9.2. No change to the verified core: CoB
commands are ordinary `Put`s carrying a payload digest, and the chain is folded
in the harness. Two findings handed to #56 are recorded in its README — see §3.

### `crates/compare` — comparison harness (Phase 7.5)
Pluggable targets (`queso_target`, `etcd_target`) over a shared workload, with
normal-case and leader-DoS scenarios and an etcd-absent-tolerant mode; methodology and
results in `docs/compare-etcd.md`.

### `deploy/` — fly.io deployment (Phase 7.3)
`Dockerfile`, `fly.toml` + per-node configs, `.internal` DNS peer discovery, and the
runbook in `docs/deploy-flyio.md`. (Actual multi-region deploys need the owner's account.)

### `spec/` — two model-checked TLA+ specifications
- **Abstract core** — Lemmas B.4, B.5 + corollary `Assert`-checked; TLC exhaustive over
  106,704 states, 0 counterexamples.
- **Concrete core** — the paper's own Appendix D config (2 proposers, 3 recorders, two
  rounds); TLC exhaustive over **13.3M states**, 0 counterexamples; anchored to the
  Appendix C simulation lemmas (C.2/C.3/C.5). Effectively reproduces the paper's SPIN
  verification in TLA+.

### Documentation & process assets
- Planning docs (`docs/00`–`03`): outline, backgrounder, **property model** (P1–P17,
  N1–N6, D1–D11, A1–A7), testing plan.
- A real top-level `README.md` (#52), dual MIT/Apache-2.0 licensing, a deployment
  runbook, a comparison writeup, and a blog post on how Queso stands against
  Antithesis's Raft bug hunt (`docs/blog/`).
- Extensive module-level rustdoc (e.g. the full Agreement safety argument lives in
  `proposer.rs`), two formal-model READMEs, a living roadmap issue (#1).
- **Every PR fresh-environment reviewed** before merge — and the reviews caught *real*
  defects: a lost-acknowledged-write durability bug (#36), a linearizability-checker
  soundness hole, a permanent-zombie-replica liveness bug, a self-send drop in the 7.1
  transport, and several *vacuous* fault tests. This is the project's strongest quality
  signal.

---

## 3. Verification posture (what gives confidence today)

| Layer | Have | Confidence |
|-------|------|-----------|
| Formal | 2 TLA+ models, TLC-exhaustive (safety) | High for consensus *safety logic* |
| Property/DST | Agreement/Validity/Integrity, linearizability, partition, restart, hedging, tuning — adversarial seed corpora | High for the *implementation* under simulated faults |
| Linearizability | Sound in-tree checker + real anomaly control | Good |
| Real transport | Multi-process cluster tests, TLS, majority-reboot durability, in-transport nemesis | Moderate — scripted scenarios, not sustained soak |
| Real-process conformance | CoB observers vs. real `queso-node` processes under socket-level partition/crash/latency (`crates/soak`) | Moderate — the real I/O layer is now checked, but only over short scripted faults |
| Review | Independent fresh-env review per PR | High — found real bugs |
| CI | Per PR: fmt, clippy and rustdoc gates, build, test, falsifier replay, abstract TLC, real-process suite. Scheduled jobs: see §4c | Good baseline |

**Known verification gaps:**
- **The sim↔real gap (Phase 9 / #54) — partly closed.** DST verifies the consensus *logic*
  against a mock `Ctx` in a single-threaded, in-process kernel; for most of the
  project's life nothing ran the real `crates/net` binary under fault at all, and the
  bug history says that is exactly where bugs live (#36, the 7.1 self-send drop, the
  #22 catch-up zombie). 9.1 (#55) built the workload and observers but ran them
  in-process, closing none of it. 9.2 now runs the real binary under sustained,
  randomized socket partitions, crashes and latency, with safety checked continuously
  and liveness after each heal — so what remains is narrower: the turbulence is
  randomized but **not autonomous** (a human picks a seed range and reads the output),
  and a failing run reproduces its *schedule* but never its interleaving, because real
  thread scheduling and real TCP see to that. Deterministic replay of real executions
  is what would actually close the gap, and it is #54's remaining territory.
- **Two findings from 9.1 that #56 must act on** (details in
  `crates/conformance/README.md`): (1) polling only `/metrics`' `next_slot` yields a
  *vacuous* safety verdict — replicas lag each other, so frontier samples almost never
  share an `n` and the observer compares almost nothing (measured: 2 comparisons vs 20
  for checkpointed sampling on the same run). The fix is for nodes to retain and expose
  chain hashes at fixed slot checkpoints. (2) A Queso replica only catches up by
  *participating*, so "behind and not advancing" is evidence of a stall only if that
  replica was actually given work — the liveness budget must be chosen accordingly.
- Liveness is not formally verified (safety-only); the fast path isn't in the concrete
  model.
- ~~Durability fault-injection coverage is incomplete (#39)~~ — closed: a `DiskFault`
  seam in `crates/net/src/persist.rs` now produces torn writes, complete-but-unrenamed
  temp files, and crashes after the rename, and `crates/net/tests/durability_faults.rs`
  covers ENOSPC fail-stop, unacked-write-safely-lost, and rolling-restart-under-load.
  What genuinely cannot be tested from userspace is still noted there: a power loss
  rolling back a directory entry after `rename` returned success remains argued from
  POSIX semantics, as does a lying disk that acknowledges an fsync it never made
  durable.
- DST runs are per-PR bounded, and no trace *shrinking* (deferred since Phase 0). The
  nightly soak that now exists (`.github/workflows/nightly-soak.yml`) is the
  *real-process* soak, not a DST one — it exercises real sockets and real process
  kills, which is a different layer from a large-seed in-simulation corpus.

---

## 4. Gap analysis → deployable, documented, CI/CD'd

### 4a. DEPLOYABLE

The P0 list from the previous snapshot — real transport, TLS, wire format, a runnable
node binary, real durability, a client API — is **done**. What remains:

**Correctness confidence (highest value):**
- **An actual Antithesis run.** The test template is packaged and its properties are
  verified to fire (`crates/antithesis`, `antithesis/`), but the run needs an account,
  and the container build has never been executed — no Docker daemon was available.
  Until then, deterministic replay of a real execution remains the standing gap: the
  soak reproduces a fault *schedule* but never an interleaving.

**Functionality still missing:**
- **Log compaction / snapshotting** — the log grows unbounded; every persist rewrites the
  whole `Durable` (`O(log length)` per write). Deliberately deferred as Phase 8.1c; see
  #46's design-decision comment for why byte-incremental deltas aren't an obviously-safe
  next step.
- **Auto-tuning over the real transport** — M5 exists in `crates/smr` but isn't wired
  into `crates/net`, so a deployed cluster still has a fixed leader and δ.
- **Batching / pipelining** — one decision in flight per replica; group-commit batches
  fsyncs, not proposals.
- **Flow control / backpressure** — unaddressed.
- ~~**Bounded concurrent connections on the status port** (#50)~~ — closed: the status
  server's two per-connection bounds (8 KiB read cap, 5s request timeout) were never
  joined by a bound on the *number* of connections, so a flood of idle connections could
  pressure the file-descriptor limit shared with the peer and client listeners — an
  opt-in observability endpoint able to take consensus down with it.
  `MAX_STATUS_CONNECTIONS` (128) now caps in-flight connections, with the permit taken
  *before* `accept` rather than after: shedding post-accept would still spend a
  descriptor per connection, which is the resource being protected. Two tests, both
  mutation-verified and each with its own falsifier — a no-op cap and a permit dropped
  at spawn time (bounding spawns, not connections) fail the in-flight test; a permit
  never released fails the sequential-requests test. Saturation is observed through
  `available_permits()` rather than slept for, so the "not served while saturated"
  assertion can't pass just because the accept loop lagged.
- Smaller robustness items: ~~DNS-retry backoff and IPv6 family preference (#42)~~ —
  closed: `spawn_peer_dialer` re-resolves on every dial attempt and used to sleep a flat
  200ms on resolution failure too, so a hostname that will never resolve (an operator
  typo in a fly app name) meant an indefinite ~5 Hz DNS query loop per peer. The
  resolution half now backs off exponentially to a 25.6s ceiling and resets on any
  success — the dial half deliberately keeps its flat cadence, since a peer that
  resolves but isn't listening yet should rejoin fast. Five tests, mutation-verified
  clause by clause (flat / uncapped / no-reset / computed-but-never-slept each fail a
  different one), two of them on tokio's paused clock so a schedule spanning minutes is
  asserted without spending it. The IPv4/IPv6 half is documented rather than enforced,
  with the reason: because the dialer re-resolves every attempt, having *no* family
  preference lets consecutive attempts try both, and pinning one could pin the
  unreachable one forever.
  ~~Proposer `start()` re-kick contract (#13)~~ — closed: `ConcreteCluster::run_slot`
  re-injects every live replica's `KICKOFF_TIMER` on every call, so `start` was never a
  once-per-proposer call, and an unguarded re-kick rewound a *decided* proposer's step
  back to round 1 — which put a full round of `record` requests on the wire for a settled
  slot and made `decided_via_fast_path` (literally `decided && step == FIRST_ROUND_STEP`)
  claim a phase-0 fast-path decision for a replica that had decided several steps into the
  ordinary spread/gather machinery. The contract is now written down and pinned:
  undecided → restart round 1 (what partition-then-heal depends on), decided → complete
  no-op. `tests/proposer_start_contract.rs` has a falsifier for each half, verified
  against both mutations (guard removed → all three fail; fully idempotent → the restart
  test fails). ~~Bench coverage (#40)~~ — closed: the
  open/closed-loop schedulers moved from the `queso-bench` binary into
  `queso_net::bench` behind an `OpTarget`, so the coordinated-omission and
  drop-attribution fixes from #37 finally have regression tests (both
  mutation-verified), and the last real-process test harness with the
  `free_addr` race now shares `ProcCluster`'s retrying spawner. ~~Tuning×restart coverage
  and leader-switch `set_leader` (#29)~~ — closed: the kernel's leader hint now tracks
  the tuner across epoch switches (it used to be set once to epoch 0's leader, so a
  leader-targeting adversary under tuning attacked a bystander), plus direct
  tuning×crash/restart coverage of the per-epoch pinning invariant and a module-doc
  callout on the switch rule's lack of hysteresis.

**Out of scope by design:** Byzantine fault tolerance, side-channel resistance,
dynamic reconfiguration/membership change, general-purpose DB features.

### 4b. DOCUMENTED

Much improved: the top-level `README.md` rewrite (#52) closed the largest gap, and the
deployment runbook, comparison writeup, and licensing all landed.

**Remaining gaps** (last verified against the tree 2027-01-01):
- **Architecture doc** — one page tying the nine crates + specs together with a
  diagram (submitter → proposer/recorder → log → KV; where the sim/real seam is).
  *Partly closed:* `README.md` now carries a mermaid block diagram of all nine
  crates (enumerated against `Cargo.toml`'s `members`), the two driver `Ctx`
  implementations, the seam, and `spec/`. Still missing: the request-path view
  (submitter → proposer/recorder → log → KV), and a standalone architecture page
  rather than a README section.
- **Client guide** — the client library exists; there's no user-facing guide to it.
- **`CONTRIBUTING.md`, `CHANGELOG.md`, ADRs** — none.

**Closed since this snapshot:**
- **Published API docs** (#80) — `.github/workflows/pages.yml` runs on each push to
  `main`: it builds `cargo doc --workspace --no-deps` and deploys it to GitHub Pages
  under `/api/`, beside an mdbook render of `docs/` under `/book/`. Rustdoc warnings
  are gated in `ci.yml` (#79).
- **Conformance matrix** — [`conformance-matrix.md`](conformance-matrix.md) maps
  each property (P1–P17, N1–N6, D1–D11) to its verifying test(s)/model *and* to
  the evidence class that artifact provides. Its §6 records what building it
  found: P17, N2, N4 and N5 have no artifact that names them (`grep -rlE`
  over `crates/` returns no file for any of the four); D3 and D10 have real
  coverage that is not mapped to them; and the 27 `Falsifier` markers in
  `crates/` sit in 10 files, all of them where a bug had already been found
  (and only 7 of the 27 record that the mutation was actually run) — leaving **P5–P8, P8a, P10, P11 and P14–P16** resting on tests of
  unmeasured power.

  Those are since measured — P5/P6/P7/P10/P11 by #113, P8/P8a/P14–P16 by
  #125 — and measuring them changed what several of them are worth rather
  than just confirming them: **P14 has a measured zero** (removing the
  randomization it is named for kills 0 of 441 tests, for structural
  reasons §6.13 sets out), P15's self-described "crux" test could not
  detect a permanent stall, P8a's exact-duplicate test had no power until
  it was repaired, and P8's power covers one of the several violation
  classes its property admits. Two tests were added and two doc-comment
  claims withdrawn. **P13 is since measured too (#152), which leaves no property in the
  matrix's §§1–3 at *power unmeasured*** — though "measured" spans a wide
  range of outcomes there, from P16's clean falsifier to P14's structural
  zero. Read §6
  there rather than this summary; the matrix is the version that gets
  updated.

### 4c. CI/CD

*Last verified against the tree 2027-01-01.*

**Have, per PR and on push to `main` (`.github/workflows/ci.yml`, stable Rust), three
jobs:**
- *fmt, clippy, test* — `cargo fmt --check`, `cargo clippy --all-targets -D warnings`,
  `cargo doc` with warnings denied, `cargo build --all`, `cargo test --all`, and the
  falsifier anchor check and replay (#128).
- *TLC: abstract model* — model-checks `spec/QuePaxaAbstract.tla` and asserts the
  recorded state counts (#78).
- *real-process suite* — the `--ignored` real-process tests, including the bounded soak.

**Have, scheduled daily:**
- `falsifiers-nightly.yml` — replays the registered falsifier mutations.
- `tlc-nightly.yml` — model-checks `spec/QuePaxaConcrete.tla` and asserts the recorded
  state counts (#78).
- `nightly-soak.yml` — the long real-process soak, described below.
- `supply-chain.yml` — `cargo audit` and `cargo deny` (#131): advisories, licences and
  dependency sources, also on PRs that change dependencies. Policy and dated exceptions
  are in `deny.toml`. Each run first requires the advisory and licence checks to reject
  a known-bad crate.

**The first three schedules are not currently running.** GitHub reported them as
`disabled_inactivity` on 2027-01-01, after each had passed that morning. Until someone
re-enables them in the Actions tab, none of them covers `main`.

**CI gaps:**
- **No nightly DST soak** — the testing plan calls for per-PR bounded + nightly
  large-seed corpus + minimized-seed regression capture. Only the bounded portion exists.
- ~~**No long-running real-cluster fault soak**~~ — landed with 9.2 slice 3 (bounded 20s
  soak in its own CI job, plus the `queso-soak` binary for the long mode) and now
  scheduled: `.github/workflows/nightly-soak.yml` runs the long mode at 07:00 UTC daily,
  across n=3 and n=5, 8 seeds x 180s each. Seeds advance with the run number rather than
  repeating, so a nightly that stays green is covering new fault sequences instead of
  re-testing one fixed set; `workflow_dispatch` with `first_seed` re-runs a window that
  failed. Failing seeds now keep their cluster state (`soak-failures/seed-<n>`,
  uploaded as a CI artifact) so a divergence report can be adjudicated against the
  replicas' durable applied logs rather than argued about — see #73.
  **Its first run earned its keep**: seeds 8/13/14 at n=3 and seed 8 at n=5 came
  back `VACUOUS: scheduled kills 14, injected kills 13` on runs whose verdict was
  `0 divergence(s), 0 stall(s)`. Not a Queso bug — the anti-vacuity accounting counted one
  expected kill per scheduled `Crash` window, while `reconcile` kills on the crashed-set
  transition, so two overlapping windows for one node correctly produce one `kill()`. Only
  a 180s schedule with 60+ windows makes an overlap likely; CI's 20s bounded soak has
  seven or eight and had never produced one. Fixed by merging overlapping same-node crash
  windows when building the expectation. Still missing: automatic *shrinking* of a failing
  schedule, and deterministic replay (see #54).
- **No coverage reporting**, no MSRV/toolchain matrix.
- **No benchmark regression tracking** — `queso-bench` and `crates/compare` produce
  numbers, but nothing tracks them across commits.

**CD gaps:**
- No release pipeline / semver tagging / crate or binary publishing.
- `deploy/Dockerfile` exists but no image is built or published by CI.
- No deployment automation (IaC, rollout, config management) beyond the fly.io runbook.

---

## 5. Prioritized path forward

1. ~~**Phase 9.1 — Chain-of-Blocks workload + divergence/liveness observer (#55).**~~
   Merged: `crates/conformance`.
2b. ~~**Phase 9.3 — Antithesis test template (#54).**~~ Packaged and locally verified;
   the run needs the owner's account. Next step there is a first Antithesis run, which
   will also be the first time the container images are built.

2. ~~**Phase 9.2 — real-binary-under-fault soak (#56).**~~ All three slices merged:
   the node-side hook (`GET /chain`), the real-process harness plus socket-level nemesis,
   and the sustained seeded soak with its bounded CI variant and long mode
   (`crates/soak`), now scheduled nightly. Follow-on work, in rough order of value:
   shrink a failing schedule automatically rather than by hand; and, for #54 proper,
   deterministic replay of a real execution — the one thing that would let a soak
   failure be debugged the way a DST failure is.
3. ~~**Durability fault-injection coverage (#39).**~~ Closed: the `DiskFault` injection
   seam plus `tests/durability_faults.rs`. Every test there was verified by mutation —
   disabling the boot-time reload fails three of the four, and swallowing the persist
   error fails the fourth.
4. **CI/CD catch-up (cheap, independent):** nightly DST soak, coverage; then an image build and a release pipeline.
5. **Docs:** the request-path view and a standalone architecture page, a client guide,
   `CONTRIBUTING`/`CHANGELOG`/ADRs.
6. **Functional depth, if the project pushes further:** log compaction, auto-tuning over
   the real transport, pipelining, flow control.

**Reality check:** Queso is now a verified implementation of the algorithm *with* a real,
tested I/O shell — the previous snapshot's "large lift to deployable" is largely spent.
What separates it from production isn't another phase of features; it's soak time,
compaction, and the operational scaffolding in §4c. It remains, deliberately, a reference
implementation and learning vehicle rather than a datastore to put real data in.
