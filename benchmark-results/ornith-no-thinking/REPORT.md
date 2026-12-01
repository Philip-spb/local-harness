# Ornith 1.5 9B no-thinking experiment

## Setup

The experimental model overlay sets `body.reasoning_effort` to `none` for `ollama/ornith-1.5:9b`. The operator installs it into each new guest's OpenCode user config, outside the case workspace. OpenCode 2.4.3 merges it with the original kit configuration. The scored sessions use the kit's regular Ollama endpoint. The original OpenCode model settings and the earlier benchmark artifacts are preserved. [Overlay](opencode.json) · [OpenCode 2.4.3 model configuration](https://raw.githubusercontent.com/anomalyco/opencode/v2.4.3/services/site/src/docs/content/models.mdx#options)

The historical control is arm B of the lightweight round. Both conditions use standalone OpenCode, the same Ornith model and corrected kit image, two guest CPUs and 2 GiB of guest memory. Each scored case retains the 270-second agent cutoff and 300-second overall allowance. The OpenCode context declaration and Ollama residency both use 49,152 tokens. The runner compares task, starter and instruction hashes with arm B and reads the registered instruction hash from the stopped guest. Canonical verification uses the original case command. Each guest has no host mounts, credentials, shared skills or MCP and uses the original three fixed Ollama HTTP allowances. [Historical arm definitions](../ornith-lightweight/REPORT.md) · [Experiment runner](run_experiment.py)

Each case ran once per condition. The historical control was collected earlier, so timings can reflect cache state, sampling and host load. Generated tokens and peak context come from accepted step-finish usage. Timeouts can leave an in-flight response outside both totals. Execution time is the monotonic agent duration, including interruption cleanup where applicable. First edit is the first completed file-tool edit to the implementation, measured from OpenCode's stored user-message timestamp. Tool errors and nonzero shell exits are tracked separately because a shell tool can successfully return a failed subprocess's result.

## Wire verification

A separate guest ran a read-only marker task using standalone OpenCode and the same model overlay. A loopback observer forwarded the exact serialized request bodies to Ollama through the guest's existing HTTP allowlist. It retained only request and stream metadata. All three Chat requests carried `reasoning_effort: "none"`, including both requests with 11 tool definitions. Ollama returned HTTP 200 and a complete stream every time. One stream contained a tool call. OpenCode completed the read and returned the marker. None of the streams included nonempty reasoning, reasoning-content or thinking deltas. The loopback observer was used only for this probe. [Wire evidence](wire-probe.json) · [Observer script](wire_guest.py)

Two earlier unscored probe attempts captured the expected outgoing field but failed to deliver requests upstream. The first observer used a direct connection, which the guest's egress policy blocks. The second retained a stale reference to the removed direct client. The successful probe used the existing guest HTTP proxy, and the sandbox policy was unchanged throughout. [Initial transport attempt](wire-probe-transport-failure.json) · [Intermediate observer attempt](wire-probe-observer-failure.json)

## Run observations

- **Calculator** passed canonical acceptance in both conditions. Disabling thinking reduced agent time by 39.46 seconds (37%) and generated tokens by 763 (46%). It reached the first implementation edit 5.77 seconds later, then completed with three fewer accepted steps.
- **CSV Parser** timed out in both conditions. The experimental agent wrote its implementation 74.09 seconds earlier and passed the public smoke check shortly after. It made no further direct implementation edit and had seven nonzero shell exits while working on additional checks. Canonical verification of the recovered implementation failed with `ValueError`. The thinking-enabled snapshot passed the same post-timeout test. The no-thinking run reported fewer generated tokens and more steps than the historical run. Both token totals can omit in-flight generation.

- **Async Rate Limiter** timed out in both conditions. The experimental agent first edited the implementation at 74.53 seconds, rewrote it four more times, and had two failed public smoke runs. The historical agent never edited the starter. Neither recovered snapshot passed canonical acceptance. The historical run's 107 tokens cover one accepted step and omit its unfinished response, so the two observed totals cannot establish which run generated more overall.

## Matched comparison

| Task | Thinking | Canonical result during run | Agent time (s) | Generated tokens | First edit (s) | Steps | Tool calls | Tool errors | Nonzero shell exits | Reasoning parts | Peak estimated context | Post-timeout acceptance |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Calculator | On | Pass | 106.83 | 1,643 | 25.70 | 8 | 7 | 0 | 2 | 8 | 8,393 | — |
| Calculator | Off | Pass | 67.37 | 880 | 31.47 | 5 | 5 | 0 | 0 | 0 | 7,881 | — |
| CSV Parser | On | Timeout | 271.70 | 4,285 | 150.03 | 6 | 6 | 0 | 2 | 7 | 9,324 | Pass |
| CSV Parser | Off | Timeout | 271.89 | 3,487 | 75.94 | 15 | 16 | 0 | 7 | 0 | 11,317 | Fail |
| Async Rate Limiter | On | Timeout | 271.78 | 107 | — | 1 | 2 | 0 | 0 | 2 | 6,970 | Fail |
| Async Rate Limiter | Off | Timeout | 273.07 | 3,753 | 74.53 | 8 | 9 | 0 | 2 | 0 | 11,256 | Fail |

Both conditions produced one canonical pass during the scored runs. The three experimental traces contain zero reasoning parts. The largest estimated context in the experiment was 11,317 tokens. The post-timeout checks ran the unchanged canonical command on each recovered implementation in a fresh guest without network allowances. In-run and offline functional checks both record independent verification as false. The timeout outcomes remain as scored. All experiment and offline verification guests were confirmed stopped.

- Calculator [experimental run](calculator.json), [experimental trace](calculator.trace.json), [historical run](../ornith-lightweight/calculator-B.json), [historical trace](calculator-thinking.trace.json).
- CSV Parser [experimental run](csv-parser.json), [experimental trace and offline check](csv-parser.trace.json), [historical run](../ornith-lightweight/csv-parser-B.json), [historical trace and offline check](../ornith-execution-analysis/historical.json).
- Async Rate Limiter [experimental run](async-rate-limiter.json), [experimental trace and offline check](async-rate-limiter.trace.json), [historical run](../ornith-lightweight/async-rate-limiter-B.json), [historical trace and offline check](../ornith-execution-analysis/historical.json).

The locked test suite passed all 236 tests. Ruff lint and format checks passed.
