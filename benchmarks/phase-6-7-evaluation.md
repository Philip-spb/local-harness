# Phase 6.7 Practical Evaluation of Ornith 1.5 9B

Measure whether the v0.6.0 adaptive harness delivers more implementations that pass canonical acceptance than a single standalone OpenCode session. Start with nine runs across three tasks. The pilot checks whether the comparison is measurable, including after an agent timeout and after a confirmed mismatch. Use a fresh, repeated round for the performance comparison.

## Configurations

| Arm | Agent execution | Artifact scoring |
| --- | --- | --- |
| A | One standalone OpenCode session. The benchmark observes the stream and enforces the host timeout. OpenCode handles its own tool and protocol outcomes. | The operator recovers and scores eligible artifacts in a fresh offline worker. This measures the files OpenCode left at exit or timeout and provides no feedback to the agent. |
| B | `TaskExecutor.execute_adaptive()` with `max_attempts=1`. | The adaptive runtime recovers the artifact and runs offline canonical verification. |
| C | The same adaptive API with `max_attempts=2`, trusted requirement definitions, and a distinct correction worker. | After a confirmed canonical mismatch, the runtime may check requirements, run one fresh corrective session with normalized feedback, and recover and verify the resulting artifact. |

A uses the same checked starter and runtime settings staging as B and C. The benchmark adapter consumes the existing one-use launch admission and calls `runner.run(observe_only=True)` with the admitted launcher. Preserve strict cleanup and the runtime's normal-completion and recoverable-timeout evidence rules in the observer, including rejection of incomplete stdout EOF, consistent session evidence, the allowed exit statuses, and a full receipt. Observation mode suppresses the incomplete-EOF diagnostic. Record the stdout EOF boolean through a transparent observer at the existing stream iterator and require affirmative evidence of eligibility before recovery. Observation disables reactive budget and protocol stops in A. Record observed budget crossings and malformed accounting. For A, `completed` alone is insufficient to establish normal completion or artifact eligibility. [Checked launch](../src/local_harness/runtime_settings.py) · [Stream observer](../src/local_harness/runner.py) · [Adaptive eligibility](../src/local_harness/executor.py)

Run all three arms on independently provisioned starting workers. C starts its correction from its own recovered implementation and the original trusted supplementary starters. The feedback contains canonical mismatch facts and trusted requirement IDs, descriptions, and verdicts. The agent receives only the public smoke check with the starters. Operational check failures, including unexpected exceptions, watchdog expiry, ambiguous completion, and failed cleanup, cannot authorize correction. Record eligibility, launch, and acceptance as distinct events. [Adaptive execution](../src/local_harness/executor.py) · [Feedback contract](../src/local_harness/requirements.py)

## Controls and budgets

- Pin the source revision, Python and uv versions, the supported sbx CLI and local daemon, OpenCode 2.4.3, the audited kit/config and image digests, and the Ollama executable, model tag, model digest, quantization, and effective settings. Use `ollama/ornith-1.5:9b`, the packaged `python-lightweight` instructions, and the validated thinking-off overlay for every initial and corrective session. Hash the task, initial prompt, each starter, profile, overlay, and effective verifier definition. Hold sampling and provider settings fixed, including the kit's response limit and Ollama's validated 49,152-token context. Record the host, accelerator, residency, and order. The historical thinking-off runs motivate this fixed setting. [Runtime settings](../src/local_harness/runtime_settings.py) · [Historical thinking-off run](../benchmark-results/ornith-no-thinking/REPORT.md)
- Use one host and sequential inference, with no concurrent model users. Use the existing no-prompt preload before each cell and record its duration and `ollama ps` residency. Keep the benchmark's warm-start procedure fixed. Fresh worker isolation leaves Ollama's model residency and prompt cache shared, so record the previous cell and counterbalance arm order. [Preload procedure](../benchmark-results/ornith-no-thinking/run_experiment.py)
- Use separately named, fresh workers with 2 CPUs and 2 GiB and positive evidence for empty mounts, credentials, shared skills, and MCP. Keep the agent egress policy to the three audited Ollama routes on `localhost:11434`. Each verifier runs from the pinned cached image with explicit deny-all networking, fresh staging and a single-use handoff. Confirm immutable IDs, stop, zero sessions, client reap, reader closure, and verifier removal. Hold exclusive use until disposal. Use the shared operation journal and stop the round when any lifecycle operation is unresolved. The adaptive API takes the benchmark lock internally. Finish the provisioning lock scope before entering it and use the same journal for disposal. [Kit setup](../kits/README.md) · [Journal and resolution](../benchmark-results/README.md#lifecycle-records-and-recovery)

| Limit | A | B | C |
| --- | --- | --- | --- |
| Scored task window from staging through cleaned canonical result | 660 s | 660 s | 660 s |
| Agent time ceiling | 540 s in one session | 540 s in one session | Up to 270 s per session, 540 s combined |
| Observed generation target per attempt and per task | 8,192 each, observed | 8,192 each, enforced reactively | 8,192 each, enforced reactively, with only the unused task allowance available for correction |
| Steps and per-step estimated context | Observe 64 steps and 49,152 tokens as comparison targets | 64 steps and 49,152 for both context limits | Same as B, reset per session |
| Check limits | 20 s per verifier command | Same | Same, including requirement checks |

Start the same monotonic task clock at entry to the staged execution path in each arm. Staging, recovery, offline verifier provisioning, commands, and verifier disposal consume that window. Agent worker provisioning, preload, operator disposal of the supplied workers, and post-run diagnostic assessments are measured outside it. Emergency cleanup retains its existing bounded waits. The 120-second difference between the task window and the maximum agent time allows for these in-window operations without changing the executor's deadline logic. Early exit saves time. In C, unused first-session time leaves more room in the task window and the correction still has a 270-second session cap. The shorter initial session in C is part of the strategy and may itself change first-pass success. [Deadline and retry behavior](../src/local_harness/executor.py)

The standalone arm has the same OpenCode/provider configuration and wall-time ceiling. It can exceed the generation target or other reactive limits. Keep these runs in the main comparison and flag them in a sensitivity table. Reactive limits can overshoot by a completed step, and interrupted runs may omit in-flight generation. Report both the observed values and their coverage. [Budget accounting](../src/local_harness/budget.py)

## Canonical acceptance and requirement probes

Use the six existing case prompts, starter bytes and canonical acceptance requirements. Treat each existing `task.json` as the reference. The legacy canonical commands expect a success string and cannot attest a mismatch to the adaptive executor. Even if a trusted probe goes first, including the legacy command in the same adaptive canonical list can still turn a rejection into a terminal operational failure. Build a benchmark-local task definition for each case using the existing `python_requirement_command()` wrapper as the canonical transport, shared by all three arms. Carry over the original fixtures, inputs, assertions, order, async timeouts and expected behavior. Replace the final success print with the wrapper's completion markers. Express expected-exception assertions as trusted `try`/`except Expected`/`else: assert False` checks so missing expected exceptions raise in the trusted body. Unexpected exceptions still escape to the existing exception path. Pin a 20-second host check cap and a 5-second guest watchdog for the derived canonical probes, subject to fixture validation before the pilot. Record both the historical command hash and the effective probe fingerprint. The verifier fingerprint covers the requirements as well as the canonical command, so carry the same requirement inventory in each arm's assessment and disable correction in B through `max_attempts=1`. [Original cases](cases) · [Trusted verifier contract](../src/local_harness/requirements.py)

Before a scored run, validate the original command and derived probe on the same operator-held passing implementations and targeted failing fixtures in fresh offline workers. Cover every canonical predicate across the fixtures. Exercise normal pass, trusted assertion mismatch, import/runtime exception, watchdog, and ambiguous or truncated evidence. Require matching acceptance on passing and ordinary predicate-failure fixtures. The legacy verifier may report generic nonzero exit on an exception. The trusted probe must preserve the operational classification. Freeze the definitions after this check. Keep any later definition or timeout change in a new protocol revision and output directory.

Reuse the calculator value and error checks and the targeted benchmark's six CSV and five limiter requirement definitions. Convert the trusted CSV `rejects()` helper to return a boolean and assert it at trusted body call sites. Its current bare `AssertionError` originates in probe setup and escapes the body-level mismatch handler. Review the other probe bodies for the same issue. For the full round, derive public-spec probes for LRU ordering, updates and capacity, SQLite persistence, ordering and delete behavior, and queue scheduling, error handling and cancellation. The LRU canonical suite exercises behavior and does not benchmark the promised asymptotic complexity. Record uncovered requirements explicitly. [Calculator probes](../examples/adaptive_ornith.py) · [Historical requirement definitions](../benchmark-results/ornith-targeted/requirements.py)

After the timed arm and confirmed cleanup, score requirements for A and B on each recovered snapshot and for C on comparable initial and final snapshots. Reuse an in-run C verdict only when the exact snapshot and definition fingerprints match. Keep these post-run scores and their time separate from the timed verdict. Save each exact, allowlisted snapshot privately at the recovery boundary, including rejected snapshots. The adaptive API returns full artifact bytes only for an accepted snapshot. A benchmark-only observer can retain immutable references in memory as the existing recovery call returns, then publish the bounded copies after cleanup. Use one fresh offline verifier per replayed check with the same admission and cleanup contracts. [Recovery and verifier interfaces](../src/local_harness/artifact_runtime.py) · [Historical collection and replay](../benchmark-results/ornith-targeted/README.md)

## Pilot and full round

| Pilot block | Task | Order | Reason |
| --- | --- | --- | --- |
| 1 | `calculator` | A → B → C | Small regression case and end-to-end control |
| 2 | `csv-parser` | B → C → A | Input validation and likely requirement-level variation |
| 3 | `async-rate-limiter` | C → A → B | Async timing, cancellation, and a historical post-timeout correction pass |

The pilot puts each arm once in each within-block position. For the full round, run three replications of all six task blocks, with three arms per block for 54 cells. Use the listed case order in replication 1, reverse it in replication 2, and rotate the original order by three positions in replication 3. The table gives arm order within each block. This uses all six permutations equally and assigns each arm to each position once per task. Freeze the manifest before the first cell.

| Task | Replication 1 | Replication 2 | Replication 3 |
| --- | --- | --- | --- |
| `calculator` | ABC | BCA | CAB |
| `csv-parser` | BCA | CAB | ABC |
| `lru-cache` | CAB | ABC | BCA |
| `sqlite-repository` | ACB | CBA | BAC |
| `async-rate-limiter` | CBA | BAC | ACB |
| `async-task-queue` | BAC | ACB | CBA |

Allocate a unique cell ID, fresh worker IDs, and new private result paths for each planned attempt at a cell. On interruption, preserve the original result, reconcile the journal, and resume at the next unstarted cell. An operator-aborted or operationally failed block can be repeated once with fresh workers and a new block ID after the cause is resolved. Preserve the planned block as the primary observation and label any replacement analysis. Keep the pilot and historical observations out of the full-round estimate.

## Private verifier diagnostics

The Python API already exposes `VerificationEvidence.operation.stderr` and `stderr_truncated`. The default verifier captures up to 8,192 bytes of stderr per check. The executor may trim that further under its 128 KiB aggregate output history limit. Store the retained text after the API returns in an operator-only sidecar using a 0700 directory and atomically published 0600 files. Key each entry by cell, attempt, canonical check or requirement ID, artifact and verification fingerprints, and verifier worker ID. Include completion, exit status, truncation and history flags so an empty record remains distinguishable from unavailable evidence. The sidecar contains untrusted text. Render it as escaped text for private inspection and apply the existing capture and aggregate caps. The default CLI and shared benchmark summaries keep normalized fields and diagnostic IDs. The runtime alone produces correction feedback. [Verifier capture](../src/local_harness/verification.py) · [Aggregate history](../src/local_harness/executor.py) · [Default CLI fields](../src/local_harness/cli.py)

Use the sidecar to investigate an `exception` completion if it recurs. The prior CLI result is insufficient to identify its cause because the traceback was omitted from CLI JSON. Any replay uses the same recorded artifact bytes, definition fingerprint, and fresh offline worker. Preserve the original operational verdict even when a replay yields a different result. A post-run assessment failure leaves the timed outcome in place. Unresolved cleanup still blocks the next cell.

## Record schema and comparison

Publish one immutable JSON record per cell, one manifest per round, and separate private snapshot and diagnostic records. Preserve `null` for unknown data. Time each phase with `time.monotonic()`. The adapter can collect phase boundaries around calls to existing helpers, delegate exactly once, and preserve the original result, exception, deadline, and cleanup. Time runner and verifier stop/reap subspans if partitioning execution and cleanup. Existing `duration_seconds` fields include client overhead and can include shutdown. Without subspans, label them inclusive and avoid adding them to overlapping cleanup totals. Keep one additive wall-time breakdown by counting each nested span once, with an explicit unallocated remainder.

| Object | Fields |
| --- | --- |
| `manifest` | Schema version, protocol revision, round/block/cell IDs, task and arm order, software/model/config/fixture hashes, host and residency, effective limits, verification fingerprint, UTC start and end |
| `result` | Runtime status and primary status, `functional_pass` as true/false/null, first and last canonical verdicts, normal agent completion, timeout recovery and acceptance, operational phase/reason, accounting completeness, `verification_level: "shared_sandbox"`, `independently_verified: false` |
| `attempts[]` | Initial/correction role, launch and normal completion, agent exit and protocol evidence, timeout source, recovery eligibility/attempt/result and artifact digest, all five nullable raw token totals and observed subtotals, accepted steps, observed and known generated tokens, peak estimated context and coverage, missing/malformed counters, budget terminal reason or A target crossing |
| `checks[]` | Canonical index or requirement ID, snapshot and definition fingerprints, verdict, execution outcome, trusted completion, unambiguous exit code, timeout/truncation flags, normalized failure, duration, worker identity, cleanup and optional private diagnostic ID |
| `correction` | Eligible true/false/unknown, blocked reason, started, canonical result, IDs improved and regressed, IDs with missing paired evidence, unused time and known/unknown generation allowance |
| `timings` | Agent worker provisioning, preload, staging, agent execution, artifact recovery, verifier provisioning/staging/execution, cleanup and disposal, scored elapsed, operational wall from setup through final worker disposal, post-run assessment time, and total wall including assessment |
| `lifecycle` | Worker roles and immutable IDs, linked journal IDs, stopped/removed and zero-session evidence, client/reader receipts, cleanup failures, resolved state, cancellation and original terminal outcome |

Report these comparisons by arm and task, then across matched task/replication blocks.

1. **Functional delivery.** Report accepted cells divided by all planned cells, with confirmed mismatches, timeouts without acceptance, budget stops, operational failures, and interruptions shown explicitly. Report pass divided by pass plus confirmed mismatch among scored cells, with its denominator. Assign `functional_pass=false` only when the final required snapshot has a confirmed mismatch and clean evidence. Use `null` when it lacks a confirmed verdict. Preserve earlier confirmed verdicts in the attempt records even if a later stage fails. Use accepted and clean cells as the numerator for delivery. Compare B−A, C−B and C−A with paired win/loss/tie counts and percentage-point differences. Show missing pairs and best/worst bounds for their effect on the paired functional comparison. Stratify by task and report paired time/token medians and ranges. On the full round, report uncertainty by resampling whole tasks with all their replications together, and show individual task effects because six tasks give a noisy interval.
2. **Completion and recovery.** Report normal completion per launched session, with first-session and corrective-session rates shown separately. Require a zero client exit and complete stop-terminated protocol for normal completion. Report recovery successes per eligible recovery and attempted recoveries, and canonical acceptance of a timed-out attempt's own snapshot per timed-out session and per recovered timed-out snapshot. A later correction pass belongs to the correction's snapshot. Keep the original timeout in either case.
3. **Correction.** In C, report eligible cells per confirmed initial canonical mismatch and per C cell. Report launched corrections per eligible cell, canonical passes per launched correction and per scored correction. On the same C trajectory, count `mismatch → pass` and `pass → mismatch` for each requirement with paired evidence. Report unknown transitions explicitly. The paired A/B/C comparison estimates the strategy effect. Before/after C results describe what changed during correction, and the design cannot isolate the effect of feedback from the second session or the earlier initial cutoff.
4. **Cost and reliability.** Report observed generation as output plus reasoning at accepted step finishes, with all five counters, coverage and partial records. Peak context is the maximum reported per-step estimate, with the number of steps contributing. For resource comparisons, show all observations and a sensitivity limited to comparable accounting without observed A target crossings. Keep unknown usage visible and avoid interpreting partial subtotals as total generation. Report phase overhead and wall time, plus counts and rates for verification operational failures, cleanup failures, and each other infrastructure phase. Keep operational failures distinct from coding mismatches.

For the full round, treat at least two net additional accepted cells out of 18 paired cells versus A as a practical improvement worth highlighting. Show whether the direction survives the budget and missing-verdict sensitivity analyses. If the gain is sensitive to those choices or concentrated in one task, describe where it occurs and report the time and operational cost alongside it. B−A tests the single-session adaptive controls with common artifact measurement. C−B tests the whole correction strategy under the budget split.

## Execution commands

Run from the repository root. These repository checks and preflight commands already exist. Run the preflight on the supported benchmark host before any worker provisioning. Use the digests and audit procedure pinned for v0.6.0. [Pinned runtime prerequisites](../README.md#first-real-ornith-run)

```sh
uv sync --locked
uv run --locked pytest -q
uv run --locked ruff check .
uv run --locked ruff format --check .
git rev-parse HEAD
sbx version
sbx --no-input daemon status --json
sbx --no-input settings get kit.shortcuts.opencode --json
sbx --no-input template ls --all --digests --no-trunc --json
sbx --no-input policy ls --wide
sbx --no-input secret ls --json --global
ollama --version
ollama list
ollama show ornith-1.5:9b
ollama ps
shasum -a 256 kits/opencode/opencode.json src/local_harness/assets/ornith-thinking-off.json src/local_harness/assets/python-lightweight/AGENTS.md
```

The following defines the command interface for the benchmark-only adapter required for the controlled round. `validate` uses deterministic fixture bytes, simulated agent results, and the offline verifier without invoking OpenCode or Ollama inference. It writes the frozen manifest and derived task JSON under `tasks/` in the output directory. `run` performs the frozen schedule after explicit approval and resumes at the next unstarted cell only after prior records and the journal pass validation. `report` reads saved records locally. The current repository entry points do not implement this three-arm experiment.

```sh
umask 077
pilot_dir="$(mktemp -d "$HOME/ornith-phase-6-7-pilot.XXXXXXXX")"
uv run --locked python -B benchmarks/run_phase_6_7.py validate --round pilot --output-dir "$pilot_dir"
uv run --locked python -B benchmarks/run_phase_6_7.py run --round pilot --output-dir "$pilot_dir"
uv run --locked python -B benchmarks/run_phase_6_7.py report --output-dir "$pilot_dir"
```

If the initial pilot meets the other criteria and produces zero eligible live corrections, execute the mirrored schedule separately.

```sh
umask 077
mirror_dir="$(mktemp -d "$HOME/ornith-phase-6-7-mirror.XXXXXXXX")"
uv run --locked python -B benchmarks/run_phase_6_7.py validate --round pilot-mirror --output-dir "$mirror_dir"
uv run --locked python -B benchmarks/run_phase_6_7.py run --round pilot-mirror --output-dir "$mirror_dir"
uv run --locked python -B benchmarks/run_phase_6_7.py report --output-dir "$mirror_dir"
```

```sh
umask 077
full_dir="$(mktemp -d "$HOME/ornith-phase-6-7-full.XXXXXXXX")"
uv run --locked python -B benchmarks/run_phase_6_7.py validate --round full --output-dir "$full_dir"
uv run --locked python -B benchmarks/run_phase_6_7.py run --round full --output-dir "$full_dir"
uv run --locked python -B benchmarks/run_phase_6_7.py report --output-dir "$full_dir"
```

For CLI parity, the following is an existing B/C interface using a prepared benchmark task JSON from the adapter and the recorded, stopped workers. Set both worker variables from audited inventory. For B use `calculator-B.json` (`max_attempts=1`, 540-second agent timeout) and an empty `correction` array. For C use `calculator-C.json` (`max_attempts=2`, 270-second agent timeout, requirement definitions) and set `correction=(--correction-worker "$CORRECTION_NAME" "$CORRECTION_ID")`. Both definitions use a 660-second task window. Use fresh workers if doing a separate CLI parity run. The scored collector uses the API for private diagnostics and timing.

```bash
benchmark_input_dir="$pilot_dir/tasks"
task_json="$benchmark_input_dir/calculator-B.json"
correction=()
uv run --locked local-harness --adaptive --task "$task_json" \
  --initial-worker "$INITIAL_NAME" "$INITIAL_ID" "${correction[@]}" \
  --model ollama/ornith-1.5:9b --thinking off --profile python-lightweight \
  --artifact calculator.py \
  --starter calculator.py benchmarks/cases/calculator/start/calculator.py \
  --starter smoke.py benchmarks/cases/calculator/start/smoke.py \
  --context-window 49152 --context-soft-limit 49152 --max-steps 64 \
  --max-attempt-generated-tokens 8192 --max-task-generated-tokens 8192
```

## Duration and criteria for the full round

Allow **45–75 minutes for the nine scored pilot cells** and **about 4–8 hours for 54 scored cells** on the same host, before offline fixture validation, diagnostic replays and operator incident time. Reserve about two hours for the initial pilot slot. Historical calculator cells took around three to four minutes, CSV took three to ten minutes, and limiter cells took around nine to ten minutes in a different pilot. At 660 seconds per cell, the nominal scored-window totals are 99 minutes and 9 hours 54 minutes respectively. Provisioning outside the task clock, post-run assessments and emergency cleanup can extend these totals. Re-estimate after the first nine cells using the measured phase totals and correction frequency. [Historical timings](../benchmark-results/ornith-adaptive/REPORT.md)

Proceed when all of the following hold.

- The nine cells have complete normalized records, consistent input/config fingerprints and resolved lifecycle operations. Calculator produces a canonical pass in all three arms. Every launched session has a recorded protocol verdict, wall time and accounting coverage.
- Deterministic fixtures exercise the production one-attempt path, confirmed mismatch followed by normalized correction, eligible timeout recovery, and a verifier exception with bounded private stderr. They establish that exception and cleanup outcomes block correction and that candidate bytes and feedback are tied to the correct fingerprints. Review any live operational verifier failure against the same frozen inputs before proceeding. Pause on recurring exceptions or lifecycle ambiguity.
- At least eight of nine cells produce a confirmed canonical verdict or a clearly attributed agent time or budget stop, with at most one isolated, explained operational failure and zero unresolved cleanup. Review any A target crossing or missing accounting that changes the apparent direction of a comparison before using it as evidence of improvement.
- At least one live C cell reaches correction eligibility and launches a correction. The pilot does not require the correction to succeed. If all C cells are clean but no live correction is eligible, repeat the three pilot blocks once in mirrored order `CBA`, `ACB`, `BAC`, preserving the first round. If eligibility remains absent, report that the pilot did not exercise live correction and reconsider the correction evaluation before committing the full round.

## Infrastructure limits

`benchmarks/run_case.py` observes a standalone session and verifies normal exits in the agent guest. Its harness mode uses the earlier `TaskExecutor.execute()` path. The historical adaptive pilot uses its own worker/retry loop, arm labels, thinking settings, fixed order and timers. Neither is a drop-in runner for this design. Reuse cases, pinned provisioning, transport, verifier, event accounting, journal and private output helpers. The new benchmark adapter needs a pinned-revision observation seam for A, a bounded snapshot/timing observer for B/C, reviewed task-derived probes, and a manifest and report writer. Production code, v0.6.0 runtime behavior and historical results are outside this adapter. [Legacy benchmark entry point](run_case.py) · [Historical adaptive runner](../benchmark-results/ornith-adaptive/run_pilot.py)

Offline verification still shares a writable guest and interpreter with the candidate. A candidate can affect the outcome, so every score remains shared-sandbox functional evidence. Budget telemetry describes accepted step finishes and may omit later generation. The three strategies confound some features by design, and the six Python tasks support conclusions about this benchmark and pinned setup. They provide limited evidence about other languages, larger repositories or other models.
