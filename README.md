# Local Harness

Run one OpenCode prompt in a dedicated Docker Sandbox and get one JSON result on stdout. Python runs on macOS, OpenCode runs in the sandbox, and the configured Ollama provider handles inference on the Mac.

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

## What the preflight can verify

The supported configuration is the **local macOS sbx v0.55.0 CLI and daemon**. The preflight uses read-only operations. It launches OpenCode only after all of the following checks pass.

1. `sbx inspect NAME --format json` must identify the requested sandbox and show empty configured and runtime mount lists, an empty workspace binding, zero active sessions, a supported unauthenticated mode, and static MCP with an explicitly empty server list. A configured gateway can have zero servers. Unexpected report fields cause rejection. [Docker inspect reference](https://docs.docker.com/reference/cli/sbx/inspect/)
2. The CLI summary omits the creation environment, skills mode, and kit credential grants. The runner cross-checks the report ID and sandbox name against the daemon-owned record at `~/Library/Application Support/com.docker.sandboxes/sandboxes/sandboxd/runtimes/NAME.json`. It checks creation-time environment, additional workspaces, clone source, shared skills, SSH, OAuth, credential bindings, and static MCP configuration. This file is a private, version-specific implementation detail observed on this installation. Missing evidence, a conflicting ID, unsupported layouts, or an unreadable record block execution.
3. Both `sbx secret ls --json --global` and `sbx secret ls --json --sandbox NAME` must report empty inventories. This conservative check can reject stored credentials the workload would never use. All sbx clients use the same minimal host environment, closed stdin, and `--no-input`. The runner never grants network requests, changes policies, passes host secrets, or mounts directories. [Docker credential model](https://docs.docker.com/ai/sandboxes/configuration/credentials/)

Inspection and execution are separate operations. Another host process can change configuration or replace the named sandbox between them. The runner requires trusted host tools, daemon storage, and a dedicated sandbox. The snapshot cannot attest to arbitrary files, agent-level MCP definitions, or credentials someone previously put inside the guest. Docker continues to enforce its configured network policy. A failed preflight leaves the selected sandbox alone.

## Interpret the result

Read three fields together. `returncode` is the status of the local sbx exec client and can be null. `protocol_complete` records a clean terminal OpenCode stream at stdout EOF. `termination_reason` reports the runner outcome. A zero CLI exit requires both process exit zero and protocol completion before the deadline. Task correctness requires separate evidence outside Phase 1.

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
