# Ornith adaptive execution pilot

## Design

- **A, continuous** runs one standalone OpenCode session with thinking disabled.
- **B, iterative** allows the initial no-thinking session up to 180 seconds, verifies its recovered implementation, and allows one fresh no-thinking correction session after a canonical mismatch.
- **C, hybrid** uses the same initial conditions as B. Its one eligible correction session uses the kit's thinking-enabled default.

The 600-second monotonic task allowance includes provisioning, model preload, execution, artifact recovery and verification. Each arm reserves the last 45 seconds for recovery and verification if the agent reaches the task-wide cutoff. Emergency stop and reap can extend elapsed time. The shared generation allowance is 8,192 reported tokens, enforced reactively at accepted step finishes using the existing runner. Corrections receive the unused reported allowance. OpenCode uses the same 49,152-token context declaration and original model and tool settings. The benchmark uses the 49,152 hard context ceiling and a 64-step per-session ceiling. A budget stop is terminal. [Pilot runner](run_pilot.py)

All arms use the original starter files, lightweight instructions and canonical acceptance command. The runner compares their hashes with the saved benchmark. Agent guests receive the three established Ollama HTTP route permissions. Verification guests have no network allowances. Neither guest type has host mounts, credentials, shared skills or MCP. After a successful stop, a bounded operator reader opens each workspace path component without following symlinks, then recovers only the named regular implementation file. It rejects symlinks, hardlinks, nonregular files and source larger than 8 KiB. Verification and correction each run in a fresh guest. Correction receives the recovered implementation and original other files, plus a trusted check ID and a short summary of public requirements. It receives no hidden acceptance code, old session data or verifier output.

A normal protocol completion requires a successful client exit and a complete stop-terminated OpenCode stream. A confirmed timeout can yield an artifact score while the session retains its timeout outcome. The canonical command runs only in the verification guest and shares an interpreter with the candidate. Independent verification is false.

## Calculator regression

All three arms completed their first session normally and passed canonical acceptance. No correction was triggered.

| Arm | First edit (s) | Agent (s) | Generated tokens | Steps | Tool calls | Verification (s) | Total (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 16.67 | 211.77 | 3,792 | 17 | 17 | 2.12 | 243.39 |
| B | 46.29 | 149.24 | 2,095 | 12 | 12 | 2.27 | 177.51 |
| C | 63.09 | 159.16 | 1,991 | 8 | 8 | 1.95 | 186.29 |

An earlier Calculator A launch was interrupted to strengthen workspace path validation. Its sandbox was stopped and that launch is excluded from the scored regression. [Interrupted launch](calculator-A-interrupted.json)

## CSV Parser results

| Arm | Session | Protocol outcome | Artifact acceptance | First edit (s) | Agent (s) | Reported tokens | Steps | Tool calls | Tool errors | Reasoning parts | Verification (s) |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | Initial | completed | passed | 59.37 | 169.57 | 2,496 | 8 | 8 | 0 | 0 | 1.75 |
| B | Initial | timeout | mismatch | 55.38 | 181.97 | 2,601 | 7 | 8 | 0 | 0 | 2.05 |
| B | Correction | timeout | mismatch | 112.03 | 338.63 | 4,525 | 17 | 17 | 0 | 0 | 2.11 |
| C | Initial | timeout | mismatch | 55.45 | 183.63 | 2,639 | 8 | 9 | 0 | 0 | 2.29 |
| C | Correction | timeout | mismatch | — | 334.61 | 289 | 3 | 6 | 0 | 4 | 2.86 |

Continuous execution passed in 198.01 seconds total. The iterative and hybrid arms took 573.11 and 580.56 seconds. Both initial sessions timed out with implementations that failed acceptance. Both corrections also timed out. The iterative correction changed the file and still failed. The hybrid correction produced reasoning, made no implementation edit, and returned the same failing artifact. [A evidence](csv-parser-A.json) · [B evidence](csv-parser-B.json) · [C evidence](csv-parser-C.json)

## Async Rate Limiter results

| Arm | Session | Protocol outcome | Artifact acceptance | First edit (s) | Agent (s) | Reported tokens | Steps | Tool calls | Tool errors | Reasoning parts | Verification (s) |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | Initial | budget_exhausted | mismatch (offline) | 96.46 | 521.03 | 8,343 | 38 | 40 | 1 | 0 | 1.70 (offline) |
| B | Initial | timeout | mismatch | 71.45 | 181.81 | 2,357 | 6 | 8 | 0 | 0 | 1.49 |
| B | Correction | timeout | passed | 237.12 | 332.50 | 4,724 | 13 | 15 | 0 | 0 | 2.20 |
| C | Initial | timeout | mismatch | 99.17 | 181.94 | 2,243 | 6 | 6 | 0 | 0 | 1.94 |
| C | Correction | timeout | mismatch | — | 336.05 | 87 | 1 | 2 | 0 | 2 | 2.03 |

The continuous arm stopped at the reactive generation ceiling in 536.55 seconds total. Its final accepted step brought reported usage to 8,343 tokens. The separate offline check failed and is excluded from the scored task. The iterative arm passed in 573.87 seconds total. Both sessions timed out, and canonical acceptance passed on the recovered correction. The hybrid arm took 570.28 seconds. Its correction timed out with reasoning present, left the implementation unchanged and failed acceptance. [A evidence](async-rate-limiter-A.json) · [A offline evidence](async-rate-limiter-A-initial-offline.json) · [B evidence](async-rate-limiter-B.json) · [C evidence](async-rate-limiter-C.json)

Across the two pilot tasks, continuous and iterative execution each produced one scored functional pass. Hybrid produced zero. The only complex-task session with normal protocol completion was the continuous CSV run. Both adaptive arms had zero first-attempt passes. No-thinking correction passed one of two checks, and thinking-enabled correction passed zero of two. All agent and verifier sandboxes reached the stopped state.

## Uncertainties

- Each task-arm combination ran once. Arms ran sequentially in A, B, C order. Sampling, prefix caching and host load can affect results.
- The adaptive arms started corrections from independently generated implementations. They compare end-to-end strategies but cannot isolate the effect of enabling thinking in correction.
- The reactive token budget is evaluated at accepted step finishes. Counts for interrupted sessions can omit substantial in-flight generation. The 289 and 87 reported tokens in hybrid corrections therefore cannot establish total generation or generation speed.
- First edit is the first completed file-tool edit to the implementation, timed from the current session’s stored user message. A shell write could precede that observation. Feedback identified the case-level canonical check and public requirements. It did not identify an individual failing assertion.
- Canonical scoring uses a fresh guest and the original command. The implementation and verifier share a Python interpreter, so the results do not establish resistance to deliberate test tampering.

## Recommendations

1. Keep production defaults and protocol completion requirements as they are. Treat the iterative limiter pass as evidence to continue benchmark testing of artifact recovery and no-thinking correction.
2. Run repeated, order-balanced trials. Compare correction modes on identical failing snapshots with the same remaining wall and reported-generation allowances, in addition to comparing the full end-to-end arms.
3. Test narrower feedback using trusted requirement-level checks and predefined descriptions. Keep the final canonical command unchanged and continue reporting completion, artifact acceptance and cleanup independently.

The locked suite passed all 236 tests. Ruff lint and format checks passed.
