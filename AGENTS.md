# Working on Local Harness

Phase 1 runs a single OpenCode prompt. Phase 2 executes trusted operator tasks with functional verification and bounded retries. Phase 3 enforces reactive context, step, and generated-token budgets. Scheduling, planning, persistence, and checkpoints belong to later milestones.

- Use Python 3.12+, uv, typed runtime code, and the standard library.
- Keep CLI handling in `cli.py`, security preflight in `preflight.py`, stream and client primitives in `process.py`, orchestration in `runner.py`, and protocol accounting in `events.py`.
- Keep task schema and loading in `task.py`, guest command verification in `verification.py`, and the sequential retry loop in `executor.py`. Retry only confirmed functional mismatches.
- Report functional checks as shared-sandbox evidence with independent verification false. Use normalized check facts in retry prompts and keep guest output in the aggregate-bounded operator history. Preserve terminal outcomes and cleanup diagnostics.
- Carry the absolute monotonic task deadline through each preflight and operation. Keep emergency cleanup waits separate from the task budget.
- Verify security fields against the installed sbx CLI and local daemon before supporting another version. Require positive evidence for mounts, credentials, and MCP. Fail closed on ambiguous or missing evidence. Keep preflight read-only and preserve the configured network policy.
- Require exclusive use of the selected sandbox. Inspection and execution have a race window. A normal exec exit may leave detached guest work running.
- Invoke fixed host programs through argument lists. Never use `shell=True`, automatically approve network requests, mount host directories or secrets, or execute model output on the host.
- Keep untrusted event records, retained metadata, and diagnostics bounded. Bind a single full session ID and match each step by message ID. Count a finish once. Keep process status, protocol completion, and task correctness distinct.
- Enforce cancellation and monotonic deadline checks through final stream completion. Request sandbox stop promptly on an interrupted or failed active stream, and attempt client kill and reap independently. Return primary and cleanup failures in JSON.
- Exercise unsafe configurations with synthetic fixtures only. Test stream pressure and EOF races with harmless pipes. Run `uv run --locked pytest -q`, `uv run --locked ruff check .`, and `uv run --locked ruff format --check .` before delivery.

- Keep budget limits and derived metrics in `budget.py`. Evaluate them at each accepted finish. Preserve the five raw token counters and expose partial usage and unknown metrics. Derive context and generated usage only for the supported Ollama Chat accounting. Context is a per-step estimate from reported usage.
- Stop and reap active sessions when an enabled metric is unavailable or a budget is exhausted. Preserve cancellation, deadline, and cleanup outcomes. Require known remaining task generation allowance before a retry. Keep both budget outcomes terminal. Reset context, step, attempt generation and attempt timeout limits for fresh sessions. Carry the absolute task deadline and cumulative generation across attempts. Allow functional verification after successful terminal completion at the exact generation limit.
