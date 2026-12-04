# Local Harness

Run an OpenCode prompt or a task with functional checks in a dedicated Docker Sandbox and get one JSON result on stdout. Python runs on macOS, OpenCode runs in the sandbox, and the configured Ollama provider handles inference on the Mac.

For artifact recovery, offline checks, and optional correction, see [Adaptive execution from the CLI](#adaptive-execution-from-the-cli).

## Run a prompt

Use Python 3.12+, uv, the local Docker Sandboxes CLI, and an existing sandbox configured for OpenCode 2.4.3. Give the runner **exclusive use of the sandbox** for the full inspection, execution, and cleanup interval. The runtime records the daemon’s sandbox ID and checks it before emergency stop. If the ID is missing or has changed, it reaps the local client and reports the sandbox as unresolved. Name-based sbx operations can still race a replacement between the check and the operation.

```sh
uv sync --locked
uv run local-harness "Reply with OK."
uv run local-harness --model ollama/qwen3.5:9b --timeout 120 "Describe the workspace."
```

| Option | Default |
| --- | --- |
| `--sandbox` | `local-worker` |
| `--workdir` | `/home/agent/workspace` inside the sandbox |
| `--model` | `ollama/ornith-1.5:9b` |
| `--timeout` | 300 seconds, including preflight |

Pass the prompt as one quoted argument. For a prompt beginning with a dash, use `uv run local-harness -- '--help'`. The runner invokes `sbx exec` through an argument list and starts a fresh standalone OpenCode session in the existing sandbox workspace.

## Execute a task

```sh
uv run --locked local-harness --sandbox local-worker --model ollama/ornith-1.5:9b --task examples/hello.json
```

Keep task JSON under operator control, outside the agent's writable workspace. Set `task_id`, `description`, `implementation_prompt`, and a nonempty `verification_commands` array. Commands take an `argv` array and default to `expected_exit_codes: [0]` and `timeout_seconds: 30`. Optional `expected_stdout` compares exact UTF-8 bytes, including any final newline. The task defaults to one attempt, an `agent_timeout_seconds` of 300, and a `task_timeout_seconds` of 600.

The monotonic task deadline covers attempts, security preflights, checks, and transitions. Each operation uses the earlier of its own deadline and the task deadline. Cancellation takes precedence over timeout. Emergency cleanup runs after either interruption using separate bounded waits, so elapsed time can exceed the execution deadline. An active command can incur up to 40 additional seconds in cleanup waits. A preflight client can incur up to 5 seconds for its reap. See [Interruption and cleanup](#interruption-and-cleanup).

The task file is limited to 1 MiB, the prompt to 32 KiB, and attempts and commands to 16 each. Each verification command accepts at most 64 arguments, each at most 8 KiB in UTF-8. Their total encoded size, including a terminator per argument, must fit in 32 KiB. Verification captures the first 8 KiB per pipe. An exact stdout check fails if capture truncated stdout. Exit codes 125–127 are reserved for ambiguous client or command launch failures.

Task mode requires a successful agent process, a complete OpenCode protocol stream, and a fresh session ID before running the checks. Checks run in order inside the same sandbox workspace. A confirmed mismatch can trigger a retry in a fresh OpenCode session with workspace edits preserved. Retry prompts include only normalized facts such as check index, mismatch category, expected and actual exit codes, and stdout match state. Guest stdout, stderr, and error strings stay in operator-facing results. This reduces prompt injection exposure and can give the model less context for correcting complex failures. Preflight rejection, agent or protocol failure, verification timeout, client errors, cancellation, and cleanup failures end execution immediately.

A passing task reports `status: "functional_checks_passed"` and `functional_checks_passed: true`. `verification_level` is always `"shared_sandbox"` and `independently_verified` is always `false`. The agent can influence the guest environment and the files or tools that checks rely on. These fields describe shared-sandbox functional evidence only. They replace the previous ambiguous `verified` field and status. The CLI exits 0 when all required functional checks pass within the deadline, 124 on timeout, 130 on cancellation, 2 on invalid input, and 1 on other failures, including `cleanup_failed`.

The result includes attempt and check metadata, session IDs, aggregate token counters, and elapsed time including cleanup. A token counter is null if any attempt reported it as unknown. Across the task, retained stdout, stderr, agent text, and tool record strings share a 128 KiB UTF-8 budget in execution order, with at most 256 retained tool records. Required outcome metadata and separately bounded error and cleanup diagnostics remain available after that budget is exhausted. `history_truncated`, individual stream flags, and omitted tool counts indicate clipping. A stored stdout excerpt can be truncated by the history budget after comparison. `stdout_matched` reports the comparison outcome independently of retention.

## Context and generation budgets

These experimental defaults apply to prompt, legacy task, and adaptive mode. All five limits are enabled. Override them through the CLI or pass `BudgetLimits` from `local_harness.budget` as `RunnerConfig.budgets` in Python. Task JSON stays compatible.

| Option | Default | Scope |
| --- | ---: | --- |
| `--context-window` | 49,152 | Per-step context estimate ceiling |
| `--context-soft-limit` | 29,000 | Per-step context estimate threshold |
| `--max-steps` | 12 | Accepted finishes per attempt |
| `--max-attempt-generated-tokens` | 8,192 | Generated tokens per attempt |
| `--max-task-generated-tokens` | 24,576 | Generated tokens across attempts, or across the single prompt run |

The harness evaluates budgets at each accepted successful or continuing `step_finish`, including records that share a pipe read. Cancellation, the deadline, and unrelated protocol or provider failures keep their existing precedence. A completed step above a limit is rejected with `boundary: "completed_step_over_limit"`. A step exactly at a limit can complete the session if it ends with `stop`. If it requests another step, the harness stops the session with `boundary: "further_execution_blocked"`. If multiple limits are reached on the same finish with complete metrics, the harness reports the first in the table above.

The context thresholds, step count, attempt generation allowance, and attempt timeout reset for each fresh session. The task generation allowance and absolute task deadline span all attempts. Generated-token budgets apply to agent generation. A successful terminal step exactly at the attempt or task generation limit can still proceed to deterministic functional checks. Each check remains subject to its own timeout and the task deadline. A confirmed mismatch can trigger a fresh attempt only while the task still has time and a known positive generation allowance.

A missing or malformed required counter makes the affected budgets unavailable even on a terminal `stop` finish. The harness stops the sandbox, kills and reaps its client, and returns `budget_unavailable` without attempting verification or retry. `unavailable_budget` lists the affected budgets, derived metrics, and missing or malformed counters. Unsupported providers receive the same outcome before agent launch. `budget_exhausted` and `budget_unavailable` both exit 1 in prompt and legacy task modes. `exhausted_budget` identifies the triggering limit and observation, and `budget_enforcement_seconds` measures time from runner entry to the decision, before cleanup. `sandbox_stop` and `cleanup_error` record cleanup. In task modes unconfirmed cleanup yields `cleanup_failed` with the original budget details retained.

Limits are reactive. OpenCode and Ollama can finish generating a step before its event arrives, and the next inference or tool execution can already be in progress when the harness requests stop. The context window option is a harness threshold. Ollama's server configuration controls the actual inference window. Provider-side retries, unfinished responses and activity outside accepted finishes are absent from this accounting. The harness uses fresh sessions only for confirmed functional mismatches with remaining allowance. It performs no automatic context recovery.

### Counter semantics

Derived budgets support the `ollama/<model>` provider identifier configured for Ollama's OpenAI-compatible Chat endpoint, using the OpenCode 2.4.3 and Ollama 0.35.1 accounting described here. The identifier selects the supported accounting convention. The harness does not attest the configured endpoint or runtime version from JSONL. Other provider identifiers yield unavailable accounting.

- OpenCode 2.4.3 emits per-step normalized usage with noncached input, visible output, reasoning, cache read and cache write in `step_finish`. Its OpenAI Chat adapter subtracts cache read and write subsets from inclusive prompt tokens and separates reported reasoning from inclusive completion tokens. To reconstruct reported generation, add `output + reasoning` once per accepted step. [Session normalization](https://github.com/anomalyco/opencode/blob/v2.4.3/packages/core/src/session/usage.ts) · [Visible output definition](https://github.com/anomalyco/opencode/blob/v2.4.3/packages/ai/src/schema/events.ts) · [Chat adapter](https://github.com/anomalyco/opencode/blob/v2.4.3/packages/ai/src/protocols/openai-chat.ts) · [JSONL renderer](https://github.com/anomalyco/opencode/blob/v2.4.3/packages/cli/src/run/noninteractive.ts)
- Ollama 0.35.1 maps `prompt_eval_count` to inclusive prompt tokens, optionally supplies the cached subset, and maps `eval_count` to completion tokens. It exposes thinking text separately and supplies no separate reasoning token count in this usage payload. OpenCode can therefore report reasoning as zero while the generated total already covers thinking. OpenCode also normalizes unavailable upstream counts to zero. JSONL alone cannot distinguish an upstream defaulted zero from a reported zero. [Ollama compatibility mapping](https://github.com/ollama/ollama/blob/v0.35.1/openai/openai.go)
- The step context estimate is `input + cache_read + cache_write + output + reasoning` for that step only. It approximates the reported prompt plus completion footprint. Prompt templates, truncation, caching internals and provider reporting can affect the relationship to actual Ollama KV cache occupancy. Cumulative raw input counters can count the same prompt content multiple times and serve as consumption counters.
- `budget_usage` provides observed step count, latest and peak estimates, count of steps with estimates, and reported generated usage. A missing or malformed required JSONL counter makes the dependent metric null. Peak covers available estimates only. `observed_generated_tokens` sums known contributions for diagnostics. Incomplete metrics trigger the unavailable outcome even if the known subtotal alone reaches a limit. `metric_basis` identifies the supported Ollama Chat accounting or an unsupported provider. The upstream limitations apply even when every JSONL field is present.

## What the preflight can verify

The supported configuration is the **local macOS sbx v0.55.0 CLI and daemon**. The preflight uses read-only operations. It launches OpenCode only after all of the following checks pass.

1. `sbx inspect NAME --format json` must identify the requested sandbox and show empty configured and runtime mount lists, an empty workspace binding, zero active sessions, a supported unauthenticated mode, and static MCP with an explicitly empty server list. A configured gateway can have zero servers. Unexpected report fields cause rejection. [Docker inspect reference](https://docs.docker.com/reference/cli/sbx/inspect/)
2. The CLI summary omits the creation environment, skills mode, and kit credential grants. The runner cross-checks the report ID and sandbox name against the daemon-owned record at `~/Library/Application Support/com.docker.sandboxes/sandboxes/sandboxd/runtimes/NAME.json`. It checks creation-time environment, additional workspaces, clone source, shared skills, SSH, OAuth, credential bindings, and static MCP configuration. This file is a private, version-specific implementation detail observed on this installation. Missing evidence, a conflicting ID, unsupported layouts, or an unreadable record block execution.
3. Both `sbx secret ls --json --global` and `sbx secret ls --json --sandbox NAME` must report empty inventories. This conservative check can reject stored credentials the workload would never use. All sbx clients use the same minimal host environment, closed stdin, and `--no-input`. The runner never grants network requests, changes policies, passes host secrets, or mounts directories. [Docker credential model](https://docs.docker.com/ai/sandboxes/configuration/credentials/)

Inspection and execution are separate operations. Another host process can change configuration or replace the named sandbox between them. The runner requires trusted host tools, daemon storage, and a dedicated sandbox. The snapshot cannot attest to arbitrary files, agent-level MCP definitions, or credentials someone previously put inside the guest. Docker continues to enforce its configured network policy. A failed preflight leaves the selected sandbox alone.

## Interpret the result

Read three fields together. `returncode` is the status of the local sbx exec client and can be null. `protocol_complete` records a clean terminal OpenCode stream at stdout EOF. `termination_reason` reports the runner outcome. A zero CLI exit requires both process exit zero and protocol completion before the deadline. Task mode uses operator-defined verification commands to check the implementation.

| CLI exit | Runner outcome |
| --- | --- |
| 0 | `completed` |
| 1 | `preflight_error`, `launch_error`, `io_error`, `nonzero_exit`, `invalid_output`, `agent_error`, `truncated`, or `content_filter` |
| 1 | `budget_exhausted` or `budget_unavailable` |
| 2 | Invalid CLI arguments |
| 124 | `timeout` |
| 130 | `cancelled` |

The runner binds the full session ID and permits one open step at a time. Each step uses its assistant message ID. A finish must match the open step. Reused step IDs, mismatched parts, and events outside their step invalidate the stream. Session-scoped informational events can carry unrelated metadata. The parser accepts IDs up to 256 characters and retains at most 4,096 step identities. Exceeding either limit fails the run.

| OpenCode 2.4.3 finish reason | Interpretation |
| --- | --- |
| `stop` | Clean terminal step |
| `tool-calls` | Another step is required |
| `length` | Token-limit truncation |
| `content-filter` | Provider filtered the response |
| `error` | Agent error |
| `unknown` or an unrecognized value | Invalid output |

OpenCode error events and failed tool events also produce unsuccessful outcomes. The versioned source defines the finish reasons and the JSONL envelope. [Finish reason schema](https://github.com/anomalyco/opencode/blob/v2.4.3/packages/schema/src/llm.ts) · [Noninteractive renderer](https://github.com/anomalyco/opencode/blob/v2.4.3/packages/cli/src/run/noninteractive.ts)

`events.tokens` has independent input, output, reasoning, cache-read, and cache-write counters. Each matched step with a recognized finish reason contributes once. `accepted_steps` counts those steps. An omitted field makes that counter null and appears in `missing_token_fields`. A malformed field also makes its counter null and appears in `malformed_token_fields`. The counter is still present in `observed_tokens`, which sums only valid contributions and can undercount the true total. Interrupted runs can contain partial metrics.

The result retains up to 256 tool events, the number omitted, the final 8,192 text characters, and the final 8,192 stderr bytes decoded as UTF-8. Each JSONL record and each inspection report has a 1 MiB limit. `error`, `events.protocol_error`, and `events.agent_error` provide diagnostics. `duration_seconds` includes cleanup.

## Interruption and cleanup

Ctrl-C, SIGTERM, deadline expiry, or a failed active stream trigger sandbox cleanup. By default, the runner allows up to 5 seconds to check the recorded sandbox identity before launching `sbx stop`. It independently attempts to kill and reap its exec client even when identity confirmation or the stop request fails. It waits up to 5 seconds to reap the client and up to 30 seconds for the stop command. A stuck stop client gets its own kill and bounded reap attempt. Cancellation takes precedence when the deadline also expires.

`sandbox_stop` reports `not_requested`, `succeeded`, or `failed`. Success records a zero exit from the stop command. A failed stop leaves remote termination unconfirmed. `cleanup_error` retains cleanup failures alongside the original outcome. Normal command completion leaves the sandbox lifecycle to Docker, and detached guest work may survive the command.

Internal callers can pass a `CleanupCapture` as `_cleanup` to `run` or `verify` at an operation boundary. This requests a stop even after normal completion. The receipt binds fresh inspections before and after the stop to the recorded sandbox ID and checks the image digest across both. `complete` requires a successful stop command, confirmed stopped state and zero sessions, a reaped local exec client, positive closure evidence for both required exec readers, and cleanup without interruption or diagnostics. Strict cleanup uses one independent 40-second deadline that covers both inspections, stop, and receipt publication. Local clients can still receive a bounded emergency reap after expiry. Strict cleanup failures appear in `cleanup_error` alongside the primary outcome. The receipt stays outside the serialized result.

For a launched operation using strict cleanup on the main thread with Python's
default SIGINT handler, the harness temporarily defers SIGINT from the start
of cleanup through receipt publication. Signals received while that handler
is active are recorded once, including repeated SIGINTs. Cleanup retains its
original deadlines and returns the established execution outcome and cleanup
facts. The receipt records `interrupted` and is incomplete, and `cleanup_error`
includes the signal alongside any other cleanup diagnostics. Requirement
verification blocks subsequent checks and correction feedback at that boundary.

The harness restores the default handler when the scope exits. Callers with a
custom SIGINT handler, callers running in worker threads, and legacy operations
retain their signal handling. Explicit cancellation events keep their existing
behavior, and the temporary handler records interruption without setting a
caller event. A caught `KeyboardInterrupt` during inspection cleanup is
preserved through exception translation. Deferral applies only while the
temporary handler is installed and provides no guarantee for arbitrary
asynchronous exceptions.

## Python API and development

```python
from threading import Event

from local_harness.runner import RunnerConfig, run

cancel = Event()  # A supervising thread can set this during the run.
result = run("Reply with OK.", RunnerConfig(timeout_seconds=120), cancel=cancel)
print(result.returncode, result.protocol_complete, result.events.tokens)
```

Use `stage_runtime_settings()` and `run_configured()` from
`local_harness.runtime_settings` for explicit settings. Pass the same
`RunnerConfig`, `RuntimeSettings`, absolute monotonic deadline, and cancellation
event to both calls. The configured runtime assumes trusted host-side callers
and exclusive sandbox ownership. Staging requires a fresh, disposable sandbox
with a recorded ID and an existing directory under `/home/agent/workspace`.
Successful staging with confirmed cleanup issues a process-bound,
non-transferable admission. The host process that staged the settings can
consume it once. The launcher checks the sandbox identity and rechecks the
staged files in the guest before starting OpenCode. The staging result's
`operation` carries the execution outcome and cleanup diagnostics.

After successful staging, discard the sandbox once the configured run ends or
as soon as the launch is abandoned. Also discard it after any failed or
interrupted staging attempt. Staged files can persist after the sandbox stops.
Use a fresh sandbox for subsequent work, including legacy `run()` calls that
expect clean defaults. `thinking="default"` and `profile="none"` leave existing
guest configuration in effect.

`thinking="off"` supports the shipped OpenCode 2.4.3 Python kit and its exact
configuration for `ollama/ornith-1.5:9b`. The workspace overlay sets only that
model's `body.reasoning_effort` to `"none"`. Staging and launch reject additional
configuration sources, including managed and user config, competing project
config, existing OpenCode user state, and environment overrides. The launch uses
the release's bundled model catalog. Managed configuration stays in place.
`profile="python-lightweight"` stages the exact packaged `AGENTS.md` and reports
its SHA-256 digest.
[Validated overlay](benchmark-results/ornith-no-thinking/REPORT.md) ·
[OpenCode 2.4.3 config loading](https://github.com/anomalyco/opencode/blob/v2.4.3/packages/core/src/config.ts#L310-L394) ·
[OpenCode 2.4.3 provider merge](https://github.com/anomalyco/opencode/blob/v2.4.3/packages/core/src/config/plugin/provider.ts#L170-L224)

```sh
uv run --locked pytest -q
uv run --locked ruff check .
uv run --locked ruff format --check .
```

The tests use synthetic configuration reports, mocked clients, and local pipes. The first CLI example exercises the real sandbox.

### Requirement-level verification

Trusted task JSON can include a `requirements` array with up to 16 entries.
Each entry has a unique `requirement_id`, a public `description`, and a
`command` using the existing verification command schema. IDs use up to 64
lowercase ASCII letters or digits, with optional single dots, underscores or
hyphens between groups. Descriptions use up to 512 UTF-8 bytes of printable
single-line text. Keep probe source and private fixture details in the command
or verifier setup. Legacy `TaskExecutor.execute()` uses
`verification_commands` for acceptance and retries.

Requirement commands use the default expected exit code `[0]` and omit
`expected_stdout`. Normal completion requires exactly two stdout lines,
`requirement:passed` with exit code 0 or `requirement:mismatch` with exit code
10, followed by `requirement:completed`. The watchdog emits
`requirement:watchdog` and exits with 124. Each line ends in a newline.
`python_requirement_command()` builds a Python-kit probe that arms the
watchdog before loading the candidate and reports assertions raised by the
trusted test body. The wrapper reports unexpected exceptions with a final
`requirement:exception` line and exit code 11. Exceptions and missing,
contradictory, or truncated completion evidence yield an operational failure.
The host command timeout and task deadline also apply.

Canonical checks still use the configured exit codes and exact stdout
expectation for acceptance. Staged correction additionally requires a failed
canonical check to report a confirmed functional mismatch. The supported
contract uses the unchanged command produced by `python_requirement_command()`
with exit code 0 accepted, codes 10, 11, and 124 rejected, and no expected stdout.
Arbitrary canonical commands can satisfy acceptance through their existing
criteria. A failed command without the supported contract is ineligible for
correction, even if its output resembles a verifier verdict.

`RequirementVerifier` in `local_harness.requirements` collects one sequential
assessment for an exact artifact SHA-256 or artifact-set SHA-256. Call
`verify_canonical()` by one-based check index and `verify_requirement()` by ID.
Each call consumes a fresh staged worker within the assessment and returns
evidence bound to the candidate digest and `verification_fingerprint()`.
The fingerprint covers the canonical commands, requirement definitions and
commands, protocol version, and pinned verifier environment. The result
reports `passed`, `mismatch`, `timeout`, `cancelled`, `operational_failure`,
or `cleanup_failed`. It retains the execution outcome, completion evidence,
per-command diagnostics, and cleanup evidence for the operator. Cancellation
observed during cleanup is recorded alongside the original execution outcome
and any cleanup failure. Either condition ends the assessment. Evidence reports
`verification_level="shared_sandbox"` and `independently_verified=false`.
The candidate can influence the guest and, for Python probes, shares the
probe's interpreter.

`correction_feedback()` requires the current candidate digest and verifier
fingerprint. It returns a message only after every check has a confirmed
outcome and at least one canonical check mismatched. It renders normalized
canonical facts and the trusted requirement IDs, public descriptions and
verdicts in task order. The assessment retains those bounded facts.
Diagnostics and probe source stay outside the feedback. A message exceeding
16 KiB is withheld in full.

The internal `local_harness.artifact_runtime` interfaces share the benchmark
worker lifecycle and journal. `recover_artifacts()` takes an agent result,
its complete cleanup receipt, the recorded worker name and image, and an
explicit set of required filenames. The caller selects the eligible agent
outcome and keeps exclusive use of that worker through recovery. Recovery
confirms the stopped identity before opening the guest, reads only the
requested files, and reconfirms cleanup before returning immutable bytes.
The artifact-set SHA-256 covers a canonical manifest of filenames and
per-file SHA-256 digests.

`VerifierSetup` freezes trusted fixtures and exposes the pinned
`VerifierEnvironment` to build a `RequirementVerifier` assessment.
`provision_verifier()` owns a fresh offline worker for the duration of a
context. It stages the recovered bytes and fixtures, checks their combined
digest, and issues one admission with the original strict staging cleanup
receipt. The context supports one `verify_canonical()` or
`verify_requirement()` call on the assessment under the same deadline and
cancellation event. On exit it revokes the handoff, confirms the worker has
stopped, removes it, and confirms its absence from inventory. Unresolved
client cleanup, creation, or disposal blocks later operations through the
existing journal and operator resolution workflow.

These interfaces use flat filenames in `/home/agent/workspace/benchmark-case`,
with up to 16 files, 8 KiB per file, and the existing verification argument
limit for the combined staging payload. Offline provisioning requires the
supported local sbx daemon and the pinned image and kit in its local cache.
It passes the digest-pinned workload kit reference directly to the daemon.

Verification requires both complete staging cleanup evidence and an
unconsumed admission bound to that receipt instance, the sandbox name and ID,
candidate digest, and effective verifier environment. Receipt construction
and serialization only produce lifecycle evidence. Shallow handoff copies
and dataclass replacements carry the same claim. Admission can be consumed
once, in its originating process. Verification checks the staged identity
and pinned image and requires complete execution cleanup before continuing
the assessment. An observed SIGINT blocks subsequent checks and correction
feedback while preserving the execution outcome and any cleanup failure.

### Adaptive execution from Python

`TaskExecutor.execute_adaptive()` accepts a `TaskDefinition`, an explicit
`artifact_paths` allowlist, trusted starter bytes, a `VerifierSetup`, a
stopped `AdaptiveWorker`, and an optional distinct correction worker. Pass
`RuntimeSettings` and an optional cancellation event to the call. The
executor's `RunnerConfig` supplies the model and reactive budgets. The task
supplies the absolute task allowance and a separate timeout for each agent.
`max_attempts=1` disables correction. Larger values permit one correction.

Each agent starts in a fresh `/home/agent/workspace/benchmark-case` with
checked starter files and one configured launch admission. Keep recovered
filenames separate from verifier fixtures and use runtime settings for
OpenCode instruction and config files. Recovery reads every allowed file from
the stopped worker. Each canonical check runs in task order on the exact
snapshot and fixtures in its own pinned offline verifier. Canonical
acceptance requires every check to pass and each verifier to be removed.
A verified mismatch can trigger fresh requirement checks and one correction
from the initial snapshot and trusted supplementary starters. Correction
uses the same settings, a new agent session, and only the normalized
feedback from the current assessment. Its recovered snapshot goes through
canonical verification again.

`AdaptiveResult.status` reports `functional_checks_passed` after normal
completion and `recovered_artifacts_passed` when the accepted attempt timed
out. Timeout recovery requires a fresh session ID, consistent protocol
evidence, a client exit of zero or SIGKILL, uninterrupted strict cleanup,
and time for verification. Stdout EOF observed before protocol completion
makes the attempt ineligible for recovery, including at the deadline. A timed-out
attempt additionally needs an accepted step and positive reported generation
to authorize correction. The result retains each original agent outcome,
verification evidence, snapshot identities, aggregate token accounting, and
journal evidence. Only acceptance makes `accepted_artifacts` available.
Infrastructure diagnostics in `AdaptiveResult.failure` give the phase,
operation, category, normalized reason, and available timing. The example
prints this summary with the lifecycle journal IDs.
If the latest snapshot fails canonical verification, its outcome is final.
Verification is shared-sandbox functional evidence with
`independently_verified=False`.

The caller supplies fresh agent workers, keeps their names, IDs, and policies
under exclusive control, and removes them after the run. The executor
journals each admitted worker and its recovery separately and confirms stop
with zero sessions. It leaves an unused correction worker alone. Each
verifier scope owns creation, checked staging, execution, stop, and removal.
Unresolved cleanup blocks continuation through the existing journal. The sbx
CLI operates on names, leaving a race between identity checks and operations.
The task deadline covers all phases inside the call, including staging,
recovery, and verifier provisioning. Emergency cleanup uses separate bounded
waits. Reported generation covers accepted step finishes and may omit work
in flight at timeout.

### Adaptive execution from the CLI

Use `--adaptive --task FILE` with a recorded initial worker and at least one
`--artifact NAME`. A positional prompt or `--task FILE` by itself uses the
existing runner. The calculator example needs only an initial worker. Set
`INITIAL_NAME` and `INITIAL_ID` to the recorded sandbox name and full sandbox
UUID.

```sh
uv run --locked local-harness --adaptive --task examples/python-calculator.json \
  --initial-worker "$INITIAL_NAME" "$INITIAL_ID" \
  --artifact calculator.py --thinking off --profile python-lightweight
```

The CLI uses the existing task JSON schema for prompts, timeouts, canonical
checks, and optional requirement definitions. Every `--artifact NAME` is a
required file in the fixed guest directory `/home/agent/workspace/benchmark-case`.
Repeat `--starter NAME PATH` to stage trusted host files for the agent, and
`--verifier-fixture NAME PATH` to stage trusted host files for the offline
verifier. The guest names are flat, and each set of names must be unique.
Starters may seed an artifact, and verifier fixture names must be disjoint
from the artifact allowlist. The CLI reads the exact bytes of each regular
host file. The runtime limits files to 8 KiB each, up to 16 in any staged set,
and caps the staging command's argument vector at 32,768 encoded bytes,
including terminators. Base64, JSON, and the fixed staging helper all count
toward that limit. The verifier stages recovered files and trusted fixtures
together, so a set of valid individual files can still fail before verifier
creation.
Keep task JSON, starters, and fixtures under operator control and outside
the agent's writable workspace.

To enable one correction, provide `--correction-worker NAME ID` with a
distinct name and full UUID. The task must have `max_attempts` of at least
2 and a nonempty `requirements` array. Checks that can trigger correction
must use the supported canonical mismatch contract.
[Requirement-level verification](#requirement-level-verification)

The command below uses a prepared task and a recorded correction worker.

```sh
uv run --locked local-harness --adaptive --task ./adaptive-task.json \
  --initial-worker "$INITIAL_NAME" "$INITIAL_ID" \
  --correction-worker "$CORRECTION_NAME" "$CORRECTION_ID" \
  --artifact calculator.py \
  --starter calculator.py ./starter/calculator.py \
  --verifier-fixture cases.json ./checks/cases.json \
  --profile python-lightweight --max-steps 10
```

The settings default to `--thinking default --profile none`. Thinking
`off` requires `--model ollama/ornith-1.5:9b`, the default model. All five
[budget flags](#context-and-generation-budgets) apply. Set the agent and task
timeouts in JSON with `agent_timeout_seconds` and `task_timeout_seconds`.
Omit `--sandbox`, `--workdir`, and `--timeout` in adaptive mode.

For a dependency-bearing kit, pass the full `sha256:…` digest of an
operator-audited image cached in the local assembled-template repository as
`--verifier-image-digest`. Supply recorded agents built from that same image.
Fresh verifiers use the pinned template with pulls disabled and deny-all
network policy. Omitting the option selects the bundled default digest.

Provision the initial worker and any correction worker beforehand on the
supported local daemon with the pinned image and audited Ollama policy
described below. Record the full worker IDs with `sbx --no-input ls --json`.
Keep exclusive control of the supplied workers and start with each stopped
and at zero sessions. The executor journals and stops attempted workers, leaves an
unused correction worker alone, and owns creation and removal of the
offline verifiers. The operator owns removal of the supplied workers.
Check the reported journal state and confirm each worker's name, ID, and
stopped state with zero sessions before removal. Resolve any pending operation
before running again. [Kit setup](kits/README.md#provision) ·
[Journal resolution](benchmark-results/README.md#lifecycle-records-and-recovery)

An adaptive run emits one JSON object. It reports the final status and any
primary status retained after cleanup failure, the original agent outcomes
and protocol completion, per-attempt and cumulative budget usage, check
outcomes and verification fingerprints, and lifecycle journal IDs with
resolution state. `accepted_artifact_sha256` is populated only on acceptance
and identifies the exact artifact set that passed. The CLI reports
normalized infrastructure failures when available and counts for raw
cleanup diagnostics. It omits subprocess output, guest error strings,
raw session IDs, and artifact contents. Both the result and check evidence
report `verification_level="shared_sandbox"` and
`independently_verified=false`.

| Adaptive exit | Outcome |
| --- | --- |
| 0 | `functional_checks_passed` or `recovered_artifacts_passed` |
| 1 | Infrastructure or operational failure, including `admission_failed`, `staging_failed`, `agent_failed`, `recovery_failed`, `verification_error`, `budget_unavailable`, or `cleanup_failed` |
| 2 | Invalid CLI arguments or task inputs, reported on stderr before sandbox execution |
| 3 | `attempts_exhausted` after a confirmed functional mismatch |
| 4 | `budget_exhausted` |
| 124 | `timeout` without acceptance |
| 130 | `cancelled` |

Unresolved cleanup takes precedence over timeout and cancellation and exits
1. Check `primary_status` and `cancelled` for the preceding outcome.
If an agent timeout yields eligible artifacts and all canonical checks
pass with resolved cleanup within the task deadline, the CLI exits 0 and
retains the original agent timeout in the attempt summary.

### First real Ornith run

Use the local macOS sbx CLI and daemon v0.55.0, Python 3.12 or newer, uv, and
the repository's audited OpenCode 2.4.3 Python kit. Follow the kit's host and
daemon setup, including build access, default-deny network policy, empty
credential inventories, and Ollama on port 11434 with `ornith-1.5:9b`
installed. Start with an empty `kit.shortcuts.opencode` setting and a
resolved shared journal. The local template inventory must include both
digests in repository `docker.io/library/sandbox-kit-assembled`.

- Agent and offline verifier image `sha256:64c1ff19835714265054b6d615e93e00be9971d52f47a8b9ad0eb626aa3b777b`
- Cached OpenCode kit `sha256:4c916ce4aedcaebc2d76a1b68fe5f5fa16992331aa687ef159ae348d0f7cb3a6`

From the repository root, confirm the prerequisites and run the calculator
example. It provisions two uniquely named agents using the existing audited
Ollama routes, stops them, and invokes the Python API with a 150-second agent
timeout and 420-second task allowance. Agent provisioning precedes the call.

```sh
sbx version
sbx --no-input daemon status --json
sbx --no-input settings get kit.shortcuts.opencode --json
sbx --no-input template ls --all --digests --no-trunc --json
sbx --no-input policy ls --wide
sbx --no-input secret ls --json --global
ollama show ornith-1.5:9b
uv run --locked python -B examples/adaptive_ornith.py
```

The example prints the provisioning journal ID and recorded worker names and
immutable IDs, including on provisioning failure or interruption. An adaptive
result also includes attempt, verification, budget, and cleanup summaries with
the corresponding journal IDs. Use the existing journal resolution workflow if
an operation is unresolved or a worker ID is unavailable. Before disposing of
each recorded agent worker, confirm the journal is resolved and verify that the
current name and ID match and the worker is stopped with zero sessions. Remove
each confirmed agent worker with `sbx --no-input rm --force <printed-worker-name>`
and verify its absence from inventory.
[Kit setup](kits/README.md) · [Journal resolution](benchmark-results/README.md#lifecycle-records-and-recovery)

## Python development sandbox

See the [Python Sandbox Kit](kits/README.md) to provision, validate, and select the separate `python-worker` for Python coding tasks.

## Coding benchmark

See the [preliminary benchmark](benchmarks/README.md) for six Python cases,
standalone and harness configurations, and commands for one isolated run.
