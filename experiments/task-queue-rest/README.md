# Ornith 1.5 9B Task Queue REST experiment

The experiment is closed. It tested adaptive execution of a dependency-bearing
FastAPI and SQLite service on a single local ARM64 setup. The original run and
the manual correction both ended without an accepted artifact set.

| Run | Recorded outcome | Evidence |
| --- | --- | --- |
| Original | `cleanup_failed`, primary status `timeout` | Stop wait and inspection exceeded the cleanup deadline. The operator later confirmed the worker was stopped with zero sessions and recovered `service.py` and `test_service.py`. `README.md` was missing. The automatic correction worker was unused. |
| Manual correction | `verification_error`, agent termination `timeout` | Recovery succeeded and cleanup resolved. The recovered Python files matched the starters byte for byte. The generated README was the only addition. The acceptance staging command exceeded the aggregate limit before verifier creation. |

Later operator recovery left the original outcome intact. Diagnostic replays
against the original two files recorded operational failures in the canonical
check and all four requirement probes. After the manual correction, an
offline candidate-only pytest run reported 15 setup errors at the undefined
`_CONN_LOCK`. Both diagnostics ran in offline verifiers that executed
candidate code and provide shared-sandbox evidence with
`independently_verified=false`.
[Manual correction, artifact hashes, and transport measurements](manual-correction/README.md)

The experiment exercised the pinned offline environment, artifact recovery,
and two failure paths. A single initial run and one manual continuation
provide limited evidence about model performance or the effectiveness of
correction. The acceptance probe uses in-process ASGI requests and temporary
SQLite databases, including a fresh Python process for persistence. The
probes leave real socket serving, load behavior, internal asyncio design,
exhaustive test coverage, and recovery of in-flight jobs outside their scope.

## Trusted image preparation

The experiment uses the [Python OpenCode kit](../../kits/README.md) with the
additional Python 3.12 wheels pinned in `dependencies.lock`. Build from a
temporary copy of `kits/opencode` whose directory basename is `opencode`.
Copy `dependencies.lock` into that context and insert these instructions
before the `ENV HOME=/home/agent` block in `opencode.dockerfile`:

```dockerfile
COPY dependencies.lock /tmp/task-queue-dependencies.lock
RUN uv pip install --system --no-cache --only-binary :all: --require-hashes -r /tmp/task-queue-dependencies.lock \
    && uv pip check --system \
    && rm /tmp/task-queue-dependencies.lock
```

Keep the root build step before the agent's `HOME` is set. `uv pip check`
initializes a cache under `HOME`, and OpenCode needs to create its own cache
as `agent` at startup. Package downloads occur during trusted image preparation.
Provision two workers using the kit's documented resources and static MCP settings.
Verify that both workers report the same full image digest and that the
assembled image is in the local template cache. Use that digest for
`--verifier-image-digest`. Adaptive mode checks both workers against that
digest and uses the cached template for every fresh verifier with
`--pull never` and an explicit deny-all network rule. The agent workers use
only the three Ollama routes from the kit instructions.

Confirm `opencode --version` succeeds as `agent` in both agent workers.
Run `environment_probe.py` in both agent workers and in a fresh verifier
from the selected digest before launch. The probe exercises FastAPI request
validation via HTTPX's ASGI transport, Uvicorn configuration, and SQLite
persistence through pytest. Confirm that package registry requests are
denied for all workers, that the verifier also denies the Ollama model
listing endpoint, and that agent workers are stopped with zero sessions
after probing.

## Historical launch configuration

The original launch used a locally assembled ARM64 image and two dedicated
workers. The placeholders below stand for the operator's audited digest and
recorded worker names and UUIDs.

```sh
experiment=experiments/task-queue-rest
uv run --locked local-harness --adaptive --task "$experiment/task.json" \
  --verifier-image-digest "$IMAGE_DIGEST" \
  --initial-worker "$INITIAL_NAME" "$INITIAL_ID" \
  --correction-worker "$CORRECTION_NAME" "$CORRECTION_ID" \
  --starter BRIEF.md "$experiment/BRIEF.md" \
  --artifact service.py --artifact test_service.py --artifact README.md \
  --verifier-fixture checks.py "$experiment/checks.py" \
  --model ollama/ornith-1.5:9b --thinking off --profile none \
  --context-window 49152 --context-soft-limit 29000 --max-steps 40 \
  --max-attempt-generated-tokens 12000 --max-task-generated-tokens 20000
```

The initial workspace contained only `BRIEF.md`. The task required all
three allowlisted files for recovery. The brief specified a maximum of
8 KiB per file and a combined candidate size below 12 KiB to leave room for
the trusted verifier fixture in the staging command.

## Acceptance and feedback design

The canonical probe checks HTTP behavior, background processing and
cancellation, persistence across a fresh Python process, and the candidate's
pytest and documentation deliverables. The checks use in-process ASGI
requests and temporary SQLite databases. A confirmed mismatch triggers
fresh checks for the four requirement IDs. If all yield confirmed verdicts
and the budget and cleanup gates pass, the correction prompt receives the
public requirement descriptions and their pass/mismatch statuses. The
correction worker gets the brief and the recovered candidate. The same
canonical check gates final acceptance.

The verifier uses the trusted operator fixture with the release's completion
protocol. Adaptive CLI results report check outcomes and include the accepted
digest only on acceptance. Artifact recovery for this experiment relied on
retaining exclusive control of the stopped agent workers and following the
journal resolution procedure.
[Lifecycle records and recovery](../../benchmark-results/README.md#lifecycle-records-and-recovery)

## Recorded budget configuration

The task sets 720 seconds per attempt and a 1,800-second task-wide deadline.
Two full attempt windows leave 360 seconds for staging, recovery and up to
six fresh verifier lifecycles. The 40 step and 12,000 generated
token ceilings reset per attempt. Total reported generation is capped at
20,000, so a correction draws from the remaining allowance. Context is
estimated per reported step, with a 29,000 soft limit and 49,152 window.
These are starting allowances for a larger task than the existing benchmark
cases. Accounting is reactive at completed steps, and emergency cleanup can
extend wall time beyond the task deadline.

## Evidence retained locally

The operator retains the source outcome records, lifecycle receipts, and
recovered candidate snapshots under `manual-correction/postmortem/` and
`manual-correction/starter/`. The public experiment records keep the task
definitions, trusted checks, dependency pins, and summarized findings. The
next release priorities are recorded in the [roadmap](../../ROADMAP.md).
