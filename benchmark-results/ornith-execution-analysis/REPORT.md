# Ornith execution bottleneck investigation

The checkout is commit `0eb5b76`, tagged `v0.4.0`. The package metadata still reports version `0.3.0`. This investigation uses the tagged code and the saved lightweight-round evidence.

## Methods and measurement boundaries

- The primary historical comparison is the eight 270-second CSV parser and async rate limiter timeouts from the lightweight round. Arms A and B are standalone, C and D use the harness, and B and D load the Python profile. The earlier preliminary round used a different image and is supplemental.
- Historical run status stays as recorded. Offline acceptance is a second observation of recovered bytes from an already stopped run. The canonical command comes from the unchanged, hash-checked host fixture and executes only in a fresh guest without an agent session, mounts, MCP, or network allowances. Only the implementation module is carried over. The command and candidate module share a Python interpreter during acceptance, so the candidate can affect that interpreter. These checks do not establish resistance to deliberate test tampering.
- Pilot arms run sequentially in order CSV A, CSV B, limiter B, limiter A. Each uses one fresh worker, the same corrected image and starter files, 2 CPUs and 2 GiB of guest memory, OpenCode 2.4.3, the same three fixed local Ollama HTTP routes, no host mounts, no credentials, no shared skills, and no MCP servers. The two profiled arms receive identical lightweight instructions. There are no interactive policy approvals.
- The pilot uses a 900-second agent deadline and 930-second outer task deadline, preserving the historical 30-second difference for acceptance and final accounting. Canonical verification retains its 20-second command deadline. The standalone benchmark observes reactive thresholds of 12 steps, 8,192 generated tokens per attempt and task, and a 29,000-token soft context threshold. OpenCode advertises a 49,152-token context, 40,960-token input and 4,096-token output. The provider has a 1,800-second overall request timeout and 900-second header and chunk timeouts. Pilot functional checks use the benchmark's shared-sandbox verification path.
- OpenCode database timestamps are measured wall-clock offsets from the stored user message. The host runner uses monotonic elapsed time and includes termination cleanup when applicable. The first stored text or reasoning timestamp is an application-level first response observation. It is an upper bound on the provider's first token when tool arguments or earlier chunks are absent from storage. Direct-edit times cover file-tool writes and edits to the implementation. Source modification time can capture other writes, with filesystem-clock caveats.
- Per-step context is the harness estimate from reported input, output, reasoning, cache reads and cache writes. Completed-step usage omits any unfinished response. An assistant-message or text span includes application and transport overhead, so it is only a proxy for generation. Tool timestamps show guest execution intervals and omit tokens generated to construct tool arguments. A completed shell tool can wrap a failed subprocess. Shell classification uses bounded command and result metadata, with output and commands excluded from the extracted traces.

## Pilot observations

The two CSV arms show different failure modes. Standalone without the profile wrote the implementation at 414.84 seconds, then spent the rest of the 900-second window exploring and revising its own tests. The saved event tail records several corrections to test expectations and a sequence of unsuccessful attempts to run a temporary Python check. Four Python subprocesses exited nonzero while OpenCode treated their shell calls as completed. One edit to another file failed. The last completed tool edited a file other than the implementation at 873.91 seconds, and the next assistant message was still open at timeout.

The profiled CSV arm finished in 485.19 seconds and passed the public smoke check twice. Canonical verification rejected empty input because it did not raise `ValueError`. The first implementation write took 309.72 seconds, including a 262-second assistant step after it had read the starter and smoke check. That single step reported 5,525 output tokens, above the configured 4,096-token output declaration. The step data do not establish which request limit Ollama enforced or how it counted reasoning against it.

The CSV arms recorded their first reasoning parts at approximately 38 seconds and their first tools near 41 seconds. In the profiled arm, the eleven measured guest tool intervals add up to 1.11 seconds, and assistant-message spans add up to 480 seconds. The 422-second sum of stored reasoning-part spans is an application-level estimate of time spent receiving reasoning. The separate provider reasoning-token counter was zero despite reasoning parts in the trace.

Both rate-limiter arms timed out. The profiled arm had six calls and spent 0.54 seconds inside tools. After its initial inspection and probes, one assistant step lasted about 717 seconds, reported 14,036 output tokens and wrote the first implementation at 879.51 seconds. The next assistant response was still open at timeout. The unprofiled arm likewise had just six calls. It wrote the implementation at 644.62 seconds, ran the public smoke check successfully, and was preparing an additional test when it timed out. Its largest step reported 11,393 output tokens. Neither pilot rate-limiter arm repeatedly read the same recognized file.

| Pilot case | Profile | Agent outcome | Agent elapsed | First response / tool | First and last direct edit | Steps / tools | Output tokens | Context estimate, first → peak → last |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| CSV | Off | Timeout | 902.47 s | 38.27 / 40.86 s | 414.84 s | 22 / 23 | 15,908 | 6,650 → 16,823 → 16,823 |
| CSV | On | Canonical mismatch | 485.19 s | 38.23 / 40.74 s | 309.72 s | 12 / 11 | 8,982 | 6,884 → 12,748 → 10,105 |
| Rate limiter | Off | Timeout | 902.23 s | 44.24 / 47.21 s | 644.62 s | 5 / 6 | 15,110 | 6,692 → 18,343 → 11,300 |
| Rate limiter | On | Timeout | 901.78 s | 40.15 / 44.03 s | 879.51 s | 5 / 6 | 16,598 | 6,950 → 21,708 → 21,708 |

Reported agent elapsed time includes cleanup beyond the fixed cutoff. All four sandboxes reached the stopped state. Starting-file and canonical task hashes matched across both modes and their historical counterparts. The stored instruction registry matched the expected profile hash in both profiled arms and was empty for the workspace profile in both unprofiled arms.

## Historical measurements and post-timeout acceptance

All eight lightweight-round sandbox snapshots and traces were recovered. The first, last, and tool times below are measured OpenCode timestamps in seconds relative to the stored user message. Reasoning spans are estimates from stored part boundaries and omit unfinished parts. Guest tool time is the sum of completed call intervals. The last column describes what the original agent had done when its stream was interrupted.

| Case and arm | First response / call | First / last direct edit | Tool time | Reasoning spans | Output tokens | Context first → peak | Last completed tool before open response |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| CSV A | 48.11 / 51.07 | — | 0.74 | 204.37 | 4,317 | 6,660 → 10,122 | Write to a different file at 262.49 |
| CSV B | 43.09 / 46.09 | 150.03 / 150.03 | 1.10 | 202.72 | 4,285 | 6,898 → 9,324 | Shell at 260.31 |
| CSV C | 39.96 / 42.19 | 222.29 / 222.29 | 0.61 | 199.39 | 4,316 | 6,643 → 10,710 | Shell at 244.65 |
| CSV D | 51.26 / 53.01 | 135.01 / 191.52 | 0.92 | 176.82 | 3,682 | 6,874 → 8,669 | Shell at 237.52 |
| Rate limiter A | 14.88 / 17.67 | — | 0.07 | 6.19 | 139 | 6,687 → 6,787 | Read smoke check at 21.92 |
| Rate limiter B | 15.17 / 20.34 | — | 0.05 | 5.19 | 107 | 6,970 → 6,970 | Read smoke check at 20.39 |
| Rate limiter C | 41.71 / 44.72 | — | 0.15 | 8.95 | 198 | 6,692 → 6,952 | Read smoke check at 52.81 |
| Rate limiter D | 18.23 / 22.32 | 106.02 / 106.02 | 1.09 | 172.19 | 3,752 | 6,956 → 9,497 | Shell at 205.47 |

Every historical trace had one open assistant response after the last completed tool. In limiter A, B and C, hundreds of seconds elapsed after the initial reads, with no subsequent completed step. Their small reported token totals give no reliable estimate of unfinished output. Limiter C repeated the smoke-file read and had one recoverable read error. Across the four CSV traces, seven shell subprocesses returned nonzero. The historical trace data retain per-call durations and normalized tool metadata. [Historical trace data](historical.json)

The fresh-sandbox canonical check passed for CSV B, C and D. CSV A retained the starter and failed. All four historical rate-limiter snapshots failed. Arms A, B and C retained the starter and raised `TypeError`, while the changed D snapshot failed an assertion. That makes **three passing snapshots among four changed historical implementations**. All eight scored benchmark outcomes remain timeouts. The earlier preliminary round contains two changed CSV snapshots in its saved postmortem, but preflight rejected guest access to all four supplemental CSV and rate-limiter sandboxes. A read-only inspection of the first rejected sandbox showed that its report omitted the MCP server inventory required by preflight. Those runs have no new scores. [Earlier postmortem](../ornith-2026-12-01/postmortem.jsonl)

## Pilot post-timeout acceptance

Both pilot rate-limiter snapshots passed the canonical test in fresh verification sandboxes. The unprofiled pilot CSV snapshot failed on empty input, matching the failure in the profiled pilot's in-session canonical check. The original pilot score is **zero successes in four runs**, with three timeouts and one functional mismatch. The two offline rate-limiter passes are evidence that correct implementations existed by the cutoff.

## Findings

- **Long model responses dominate the deadline.** Summed assistant spans were 480–879 seconds across the pilot. Summed guest tool time was 0.54–2.58 seconds per arm. The two limiter arms produced a pre-edit step with 11,393 and 14,036 output tokens, respectively. Their long steps used roughly 20 reported output tokens per wall-clock second, including dispatch and tool-call overhead. The CSV arms also spent substantial time revising self-authored checks after implementation.
- **Startup costs matter on a 270-second budget.** Historical first response was 15–51 seconds, and all four pilot arms took 38–44 seconds. Median dispatch-to-first-stored-part waits over each arm's available steps were 1.4–4.9 seconds. Long deliberation after first response accounts for much more of pilot wall time. Within the scored data, provider-native prompt and decode timings are unavailable.
- **Repeated reads and tool selection were secondary.** The historical limiter C repeated a smoke read after a tool-local error. The pilot has no repeated recognized file reads and very small tool intervals. The unprofiled CSV agent reported switching from JavaScript `execute` to shell for Python. Repeated failed and unnecessary checks consumed model turns even when the subprocesses themselves ended quickly.
- **Execution time and correctness both affect completion.** Three historical CSV artifacts already passed canonical acceptance when checked after the 270-second cutoff. Both pilot limiter artifacts passed after 900 seconds, but their agent sessions never reached acceptance. Both 900-second CSV candidates missed the same required empty-input behavior. The profile helped CSV reach an edit and finish sooner in this pilot. The profiled limiter edited later. Each arm ran once.
- **Context and generation were distinct.** Accepted context estimates peaked at 10,710 historically and 21,708 in the pilot, below the 29,000 soft and 49,152 hard thresholds. All pilot arms exceeded the normal 8,192-token generation target, which standalone observes. Three individual steps exceeded the declared 4,096-token output setting. The existing reactive harness checks only completed steps, so one long in-flight response can take several minutes before the check runs. No recorded run ended through context or generation enforcement.

## Ollama measurements and uncertainties

The benchmark host was an Apple M1 Pro with 16 GiB RAM, running Ollama 0.35.1 and sbx 0.55.0. All four arms began with Ornith 1.5 9B Q4_K_M resident at a 49,152-token context and 100% GPU placement. The residency display reported 7.3 GB. Three timed warm-up requests took 0.07–0.11 seconds. The first preload elapsed time was unavailable. The persisted Ollama server logs predated both rounds and showed Metal initialization. The active server wrote to an iTerm session, and a targeted read of that session timed out. Historical per-request load, prompt evaluation and decode logs were unavailable.

After the scored runs, a separate synthetic native Ollama probe used the same model and context setting. Its three requests reported the following timings. [Native probe data](ollama-probe.json)

| Synthetic request | Load | Prompt tokens | Prompt evaluation | Generation | Generation rate |
| --- | ---: | ---: | ---: | ---: | ---: |
| Short, with a model load | 6.19 s | 20 | 0.29 s | 128 tokens in 5.81 s | 22.0 tokens/s |
| Long, warm | 0.014 s | 6,290 | 27.32 s | 128 tokens in 5.93 s | 21.6 tokens/s |
| Reused long prefix, warm | 0.014 s | 6,291 | 2.50 s | 128 tokens in 6.02 s | 21.2 tokens/s |

The shorter evaluation with a reused prefix is consistent with prompt caching. The native API probe used synthetic text and a bounded response, so its values characterize this host and model under those probe conditions. They are separate from the benchmark's OpenAI-compatible requests. The first observed benchmark model response includes request dispatch, transport and application overhead. Interrupted reasoning duration and token count remain unknown.

System-wide macOS counters showed active swapping. Between the first and last samples inside each limiter arm, swap-ins and swap-outs increased by approximately 70 GiB each for the profiled arm and 136–137 GiB for the unprofiled arm. These cumulative counters reflect turnover across the whole host. They support treating memory pressure as a confound, and they cannot quantify the time Ollama lost to paging. Host load, warm prefix state and sampling could differ across arms. [Host samples](host-memory.jsonl)

## Recommendation

Verify that OpenCode and Ollama honor a per-response generation ceiling that counts thinking tokens, then expose that ceiling in the harness. Add bounded timing for the first model response and per-request prompt evaluation and decode where the provider supplies it. Keep the existing terminal requirement and canonical acceptance check. At about 20 tokens per second, an 11,000–14,000-token response consumes nine to twelve minutes by itself, before the next reactive budget check can run. Test the ceiling with the same cases and an unchanged deadline so its effect on valid tool calls and canonical completion is measurable.

## Repository verification

The investigation added benchmark scripts, evidence and this report. The runtime and original benchmark evidence are unchanged. The locked test suite passed all 236 tests, and Ruff lint and format checks passed.
