# Preliminary coding benchmark

Run one case at a time from the repository root. Each case contains its exact
specification and canonical acceptance command in
`cases/<case>/task.json`, with starter code and a public smoke test in
`cases/<case>/start/`. The available cases are `calculator`, `csv-parser`,
`lru-cache`, `sqlite-repository`, `async-rate-limiter`, and `async-task-queue`.
The task JSON files also work with the existing harness CLI after the operator
stages the corresponding starter files in the chosen guest directory.

## Provision a fresh worker per case

Use macOS with the Docker Sandboxes v0.55.0 local backend, OpenCode 2.4.3,
and an Ollama installation with both model tags. Follow the
[Python kit provisioning and audit instructions](../kits/README.md). Use a new,
dedicated, mount-free sandbox name for every invocation, including repeats.
Give the script exclusive use from setup through stop. Existing guest state
can change OpenCode configuration and behavior, even across working directories.
The CLI claims the sandbox name once in its host state directory before setup
and refuses a guest with an existing staging directory. Provisioning a fresh
worker remains an operator requirement.

For example, provision each of `bench-ornith-standalone` and
`bench-ornith-harness` by setting `worker` to that name and running:

```sh
SBX_KIT_BUILDER=sandbox sbx --no-input create --name "$worker" --cpus 2 --memory 2g \
  --skills off --static-mcp none ./kits/opencode
sbx --no-input policy allow network --sandbox "$worker" --method GET --path /api/tags localhost:11434
sbx --no-input policy allow network --sandbox "$worker" --method POST --path /api/show localhost:11434
sbx --no-input policy allow network --sandbox "$worker" --method POST --path /v1/chat/completions localhost:11434
sbx --no-input policy ls "$worker" --wide
```

These three rules match the existing Python worker. Check that the implicit
fallback is deny and that no other egress grants apply. Confirm matching kit
image digests, CPU, and memory with `sbx --no-input inspect "$worker" --json`.
If the daemon omits stopped-worker MCP evidence, follow the kit's documented
trusted initialization step after auditing the worker.

## Run one case

```sh
uv sync --locked
uv run --locked python benchmarks/run_case.py calculator --model ornith --mode standalone \
  --fresh-sandbox bench-ornith-standalone --output /tmp/ornith-standalone.json
uv run --locked python benchmarks/run_case.py calculator --model ornith --mode harness \
  --fresh-sandbox bench-ornith-harness --output /tmp/ornith-harness.json
```

The other two configurations select `--model qwen` with each mode on separate
fresh workers. Keep inference sequential, including activity outside this CLI.
The CLI takes a per-user lock, creates only new result paths, exits 0 after a
functional pass and successful final stop, and exits 1 otherwise. It leaves
the stopped, used sandbox for operator inspection or disposal.

Both modes use a new OpenCode standalone session, the same initial prompt and
files, the same per-model settings from the kit, and the same acceptance
command. The prompt asks the agent to run the public smoke test, which covers
representative behavior and can be run repeatedly within the session. The
operator runs canonical acceptance from host-held source passed as an argument
to Python inside the guest. The staging command sends the starter files, public smoke test, and any
selected instruction profile. Generated code runs only in the guest. Verification
inside an agent-modifiable guest is **functional evidence** with
`independently_verified: false`. Guest processes and files can influence checks.

| Limit or feedback | Standalone | Harness |
| --- | --- | --- |
| Overall wall time, including acceptance | 300 s | 300 s |
| Time per OpenCode session | 270 s | 270 s |
| Time per acceptance check | Up to 20 s | Up to 20 s |
| Session allowance | 1 | Up to 2, retry after confirmed mismatch |
| Generated tokens | Observed | 8,192 per attempt and across the case |
| Steps and estimated context | Observed | 12 steps per session, 29,000 soft and 49,152 hard context limits |
| OpenCode tool errors | Recorded while OpenCode continues | Existing runner terminates on a reported tool error |
| Canonical acceptance feedback | After agent exit | Normalized check facts on a fresh-session retry in the same guest |

Time limits include preflight and may be followed by bounded cleanup waits.
Setup and final stop are outside the 300-second scoring window. OpenCode's
configured provider and per-response limits apply equally. Standalone has no
harness step, context, or aggregate generation stops. Apply that difference
when comparing results and retain over-target observations. The harness reacts
after an accepted step and may see usage above the limit. The benchmark measures
the combined effect of enforcement and functional retry feedback.

JSON includes a case and starting-file digest, status, outcome, attempts,
observed tool calls and steps, five raw token totals and observed subtotals,
derived usage (including peak estimated context), execution and verification
times, budget details, and setup and cleanup diagnostics. Missing counters
remain unknown. A terminal functional mismatch is evidence of a coding failure.
Timeout, provider errors, protocol/accounting errors, and setup failures have
separate outcomes. An unscored `functional_pass` is null, and
`final_success` indicates whether a successful functional outcome was recorded.
Check cleanup before accepting a run. Keep infrastructure failures in the report
with their denominators and avoid treating an ambiguous provider timeout as
a model coding failure.

Record the kit digest, model digests (`ollama list`), Ollama version, hardware,
run order, and warm/cold state alongside the JSON. Model sampling, caching,
scheduler behavior, and runtime noise can vary. Repeat paired cases in
alternating mode order before interpreting an apparent difference. The six cases
cover different coding behaviors but are too few for a broad performance claim.


## Ornith calculator pilot

Run on 2026-12-01 with Ollama 0.35.1, Ornith model ID `e5df7dcdd8a2`,
and matching Python kit images (`sha256:081f82ed0135f5f37e906aa026e08d5ca0039ab3869e5492aed233b6bfc32e7b`).
The scored runs used fresh sandboxes and matching task and starter hashes.
Both passed on the first attempt and both sandboxes stopped successfully.

| Mode, in scored run order | Attempts | Steps | Tool calls | Input / output / reasoning | Cache read / write | Peak context estimate | Execution | Verification |
| --- | ---: | ---: | ---: | --- | --- | ---: | ---: | ---: |
| Harness | 1 | 9 | 9 | 8,607 / 1,939 / 0 | 57,323 / 0 | 8,698 | 166.38 s | 2.32 s |
| Standalone | 1 | 6 | 7 | 8,325 / 2,016 / 0 | 34,919 / 0 | 8,468 | 161.35 s | 2.23 s |

An earlier standalone dry run reached a normal OpenCode stop after recovering
from a tool error. The initial benchmark adapter skipped acceptance. The scored
standalone run used a fresh worker after correcting the adapter to check
implementations after a normal stop, including when a tool error was recorded.
The pair exercises the end-to-end measurement path. It provides one observation
per mode and neither mode exercised a retry, timeout, or reactive budget stop.

All six public smoke and canonical acceptance checks also passed against
operator reference implementations inside the Python worker.

## Qwen timeout investigation

These were health probes on `python-worker` with Qwen model ID
`56671c2ab938`, outside the scored calculator runs. Each OpenCode probe used
a fresh session and a 120-second deadline. Ollama reported Qwen on the GPU
during the first probe and already resident before the second.

| Probe | OpenCode | Direct Chat through the same sandbox |
| --- | --- | --- |
| Cold, one requested shell tool call | Timed out before any finished step (121.79 s including cleanup). Sandbox stop succeeded. | The short reply request returned in 5.82 s. All 64 allowed completion tokens went to reasoning and the answer was empty. |
| Warm, reply-only prompt | Returned `OK` in 67.22 s with one finished step and zero tool calls. | The same prompt returned `OK` in 13.64 s with a 512-token cap. |

To reproduce the tool probe on the audited worker through the same OpenCode
observation path:

```sh
uv run --locked python - <<'PY'
from dataclasses import asdict
import json

from local_harness.runner import RunnerConfig, run

config = RunnerConfig(
    sandbox="python-worker", model="ollama/qwen3.5:9b", timeout_seconds=120
)
prompt = (
    "Use the shell tool once to run printf BENCHMARK_READY without modifying any files. "
    "After the shell command returns, reply with exactly OK."
)
print(json.dumps(asdict(run(prompt, config, observe_only=True)), indent=2))
PY
```

For the warm probe, the prompt was `Reply with exactly OK. Do not use any
tools.`. Direct Chat used the kit's existing `/v1/chat/completions` policy and
a single user message. The two OpenCode probes varied model residency and
prompt complexity together. Direct requests also omitted OpenCode's system
and tool context. The endpoint was reachable, and the cause of the
tool-enabled timeout remains unresolved. Treat Qwen as exploratory until
tool-enabled runs complete reliably under the paired benchmark conditions.

## Optional Python instructions

Add `--profile python-lightweight` to either benchmark mode to stage
`profiles/python-lightweight/AGENTS.md` in the guest task directory before
OpenCode starts. Omit the option for a baseline run. Results record the profile
name and SHA-256 separately from the starter-file digest.

Use a private, operator-owned parent directory for `--output`. The
[benchmark reproduction guide](../benchmark-results/README.md) describes the
shared lifecycle journal, private output directories and operator resolution.

The [controlled Ornith round](../benchmark-results/ornith-lightweight/run_round.py)
runs the calculator pilot first. Its post-run read-only inspection uses OpenCode's
stored initial instruction state to check the loaded path and content hash. It
also records the first observed direct implementation edit and a source snapshot.
These trace measurements are observational and do not enter the acceptance score.
