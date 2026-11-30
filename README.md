# Local Harness

Run an OpenCode prompt or a task with functional checks in a dedicated Docker Sandbox and get one JSON result on stdout. Python runs on macOS, OpenCode runs in the sandbox, and the configured Ollama provider handles inference on the Mac.

## Run a prompt

Use Python 3.12+, uv, the local Docker Sandboxes CLI, and an existing sandbox configured for OpenCode 2.4.3. Give the runner **exclusive use of the sandbox** for the full inspection, execution, and cleanup interval.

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

`events.tokens` has independent input, output, reasoning, cache-read, and cache-write counters. Each matched step with a recognized finish reason contributes once. `accepted_steps` counts those steps. An omitted field makes that counter null and appears in `missing_token_fields`. A malformed field also makes its counter null, appears in `malformed_token_fields`, and fails the run. The other counters retain their observed values. Interrupted runs can contain partial metrics.

The result retains up to 256 tool events, the number omitted, the final 8,192 text characters, and the final 8,192 stderr bytes decoded as UTF-8. Each JSONL record and each inspection report has a 1 MiB limit. `error`, `events.protocol_error`, and `events.agent_error` provide diagnostics. `duration_seconds` includes cleanup.

## Interruption and cleanup

Ctrl-C, SIGTERM, deadline expiry, or a failed active stream trigger a stop request for the entire sandbox. The runner launches `sbx stop` first, then independently attempts to kill and reap its exec client. It waits up to 5 seconds to reap the client and up to 30 seconds for the stop command. A stuck stop client gets its own kill and bounded reap attempt. Cancellation takes precedence when the deadline also expires.

`sandbox_stop` reports `not_requested`, `succeeded`, or `failed`. Success records a zero exit from the stop command. A failed stop leaves remote termination unconfirmed. `cleanup_error` retains cleanup failures alongside the original outcome. Normal command completion leaves the sandbox lifecycle to Docker, and detached guest work may survive the command.

## Python API and development

```python
from threading import Event

from local_harness.runner import RunnerConfig, run

cancel = Event()  # A supervising thread can set this during the run.
result = run("Reply with OK.", RunnerConfig(timeout_seconds=120), cancel=cancel)
print(result.returncode, result.protocol_complete, result.events.tokens)
```

```sh
uv run --locked pytest -q
uv run --locked ruff check .
uv run --locked ruff format --check .
```

The tests use synthetic configuration reports, mocked clients, and local pipes. The first CLI example exercises the real sandbox.
