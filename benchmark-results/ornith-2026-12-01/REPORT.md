# Ornith preliminary benchmark results

Standalone OpenCode passed **3 of 6** tasks and Local Harness passed **2 of 6**. Every pass was on the first attempt. The other seven runs ended before canonical acceptance and remain functionally unscored. All 12 sandboxes stopped successfully. [Structured summary](summary.json)

| Task | Standalone OpenCode | Local Harness | Observed difference |
| --- | --- | --- | --- |
| Calculator | Pass, 161.37 s | Tool error, 55.58 s | Standalone alone reached acceptance |
| CSV parser | Timeout, 271.95 s | Timeout, 271.87 s | Same outcome |
| LRU cache | Pass, 103.31 s | Pass, 177.90 s | Same outcome. Harness took 74.59 s longer |
| SQLite repository | Pass, 226.90 s | Pass, 200.04 s | Same outcome. Harness took 26.87 s less |
| Async rate limiter | Timeout, 271.78 s | Timeout, 271.80 s | Same outcome |
| Async task queue | Timeout, 271.79 s | Timeout, 271.64 s | Same outcome |

Times are agent execution durations, including preflight and any emergency stop. Canonical verification is timed separately. Timeout rows can exceed the 270-second session limit because cleanup runs afterward. SQLite was the only observed latency improvement for a task that passed in both modes. The harness produced no additional passing task.

## Failure evidence

- **Calculator, harness.** OpenCode reported a `glob` error before the first completed step, and the harness stopped as designed. Read-only inspection found the starter unchanged and no `rg` on PATH. The guest log recorded an attempt to download ripgrep from GitHub at the time the proxy denied GitHub access. Together these point to tool bootstrap as the likely cause. Standalone also reported a `glob` error, continued with other tools, and passed. [Harness run](02-calculator-harness.json) · [Standalone run](01-calculator-standalone.json) · [Policy log](calculator-harness-policy-log.json)
- **CSV parser, both modes.** Both sessions timed out with modified, syntactically valid modules. The harness trace shows edits and smoke-test debugging. Standalone tried a Python probe through the JavaScript `execute` tool before switching to shell. Neither implementation received a functional verdict. [Harness run](03-csv-parser-harness.json) · [Standalone run](04-csv-parser-standalone.json)
- **Async rate limiter and task queue, both modes.** All four sessions timed out and left the starter module unchanged. Both rate-limiter runs and the standalone queue run emitted two completed steps and three reads. The harness queue run also reported two `execute` calls and one shell call. The traces establish incomplete implementations and deadline expiry. They leave the reason for the stalls unresolved. [Read-only inspection](postmortem.jsonl)

No canonical check returned a mismatch, so the round yielded no confirmed incorrect completed implementation and never exercised a harness retry. No context, step, or generation-budget exhaustion was recorded. The highest estimated context from completed steps was 10,803 tokens. The traces show some ineffective tool use, and they provide insufficient evidence to attribute a timeout to that alone. The calculator tool failure is distinct from an Ollama provider failure.

## Implications

A compact instruction for using the Python shell and reading known starter paths is the most directly supported experiment. Calculator standalone, CSV standalone, and LRU harness each reported trying Python through JavaScript `execute` before switching to shell. A file-first sequence is another hypothesis worth testing because every async run left its starter unchanged. The traces do not establish whether explicit decomposition would avert the stalls. This round provides no direct evidence for persistent memory or context recovery. No retries ran and no context limit fired.

## Conditions and limits

- Twelve sequential runs used Ornith 1.5 9B (`e5df7dcdd8a2`), OpenCode 2.4.3, Ollama 0.35.1, and Docker Sandboxes v0.55.0 on one Apple M1 Pro with 16 GiB RAM. Each used a fresh worker and session. The first mode alternated by task. Initial file and task hashes matched within all six pairs.
- Ornith was cold before the first preload. Every scored run began with Ornith observed resident on the GPU at a 49,152-token context. The host preload generated no tokens. Prompt-cache state, sampling, and machine load could still vary. Timeout counters cover completed steps, so they can miss work from the interrupted response.
- Both modes shared the same kit, prompt, tests, and 270-second session and 300-second case deadlines. Only the harness enforced the reactive step, context, and generation limits and could retry a confirmed mismatch. The harness also stops on a reported OpenCode tool error. These are differences between the measured workflows.
- Workers had no host mounts, no MCP servers, default-deny network egress, and only the three documented Ollama endpoint allowances. No network request was automatically approved. Generated code ran in the guest. Canonical acceptance is shared-sandbox functional evidence. Postmortem inspection was read-only and did not add scores.
- One run per task and mode on one model and host is exploratory. The success counts include tool failures and timeouts in the denominator. The two measured latency differences are single observations. The earlier calculator pilot was excluded.

[Round manifest](round.json) · [Per-run metrics and raw result links](summary.json) · [Operator round script](run_round.py)
