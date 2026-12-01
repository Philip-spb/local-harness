# Verification-driven early stopping

## Measured findings

The two correction runs used the initial B snapshots, which both failed at baseline and passed in the corresponding historical requirement-feedback arm. Both used Ornith 1.5 9B (Ollama model ID `e5df7dcdd8a2`), thinking disabled, the lightweight profile, the existing sandbox policy and a 300-second agent deadline. [Historical targeted correction](../ornith-targeted/REPORT.md)

| Case | Live checkpoints (s) | First canonical pass | First all probes pass | Last canonical pass | Final canonical / probes | Client returned / stop confirmed (s) |
| --- | --- | --- | --- | --- | --- | --- |
| CSV Parser | 114.23, 120.25 | None observed | None observed | None observed | Mismatch / 4 of 6 | 301.89 / 303.88 |
| Async Rate Limiter | 92.89, 116.48, 128.91 | None observed | None observed | None observed | Timeout / 1 of 5 | 301.90 / 303.12 |

Both agents hit the 300-second deadline without normal protocol completion. Docker confirmed both stopped, and the runner reported successful stop and no cleanup errors. The last column gives the observable shutdown times.

CSV had two distinct live checkpoints at 114.23 and 120.25 seconds. The first matched the baseline's 3/6 requirements. The second fixed quantity validation and passed 4/6. The final artifact had a third digest and the same 4/6 score. All three failed canonical acceptance. No observed transition regressed on a requirement or canonical acceptance. [CSV checkpoints, bytes and scores](csv-parser-B.json)

The rate limiter passed only the constructor probe throughout, matching the baseline. Canonical verification returned a mismatch on the first checkpoint and timed out on the second and third. The second timed out again in a fresh guest on the same bytes. The third shared the final digest, so its score also covers the final artifact. Canonical outcomes for those two digests remain unknown, along with canonical regressions across the affected transitions. Requirement probes showed no observed regressions. Independent verification is false throughout. [Rate limiter checkpoints, bytes and scores](async-rate-limiter-B.json)

| Case | Reader startup within agent deadline | Callback time | Distinct receipt latency after trigger | Fresh verification guests | Offline verification time |
| --- | ---: | ---: | ---: | ---: | ---: |
| CSV Parser | 0.69 s | 79 ms | 5.7–34.5 ms | 6 | 125.0 s |
| Async Rate Limiter | 0.29 s | 24 ms | 10.1–36.6 ms | 7 | 184.7 s |

The reader handled all 18 eligible requests. Thirteen returned the same digest as the preceding sample. Verification took 33.4–58.6 seconds per distinct artifact assessment, including fresh guest setup and confirmed stop. The rate-limiter total includes the extra 30.7 seconds spent on its first canonical timeout. Final artifact recovery took 5.0 seconds for CSV and 4.5 seconds for the limiter. Saved-session inspection is outside these totals.

## Hypothetical time savings

Neither session produced an eligible checkpoint for a stop that requires canonical acceptance and all probes. There is no measured time-to-passing checkpoint or supported early-stop savings estimate for these two runs.

With immediate dispatch and the measured offline scoring costs, the earliest sampled bytes could have been scored by 165.2 seconds for CSV and 129.7 seconds for the limiter. That leaves 134.8 and 170.3 seconds of the 300-second agent window, respectively. Both samples returned canonical mismatches. These figures describe scheduling headroom before cleanup, and concurrent agent and verifier performance remains unmeasured.

## Operational limitations

OpenCode 2.4.3 emits completed tool operations with IDs and timing. Tool input and output describe the operation but do not establish the final file bytes, especially for shell writes or detached processes. The renderer can also emit snapshot references. OpenCode's snapshot service requires a Git project, and the benchmark stages plain source files without Git metadata. [OpenCode JSONL renderer](https://github.com/anomalyco/opencode/blob/v2.4.3/packages/cli/src/run/noninteractive.ts#L392-L483) · [OpenCode snapshot source](https://github.com/anomalyco/opencode/blob/v2.4.3/packages/core/src/snapshot.ts#L92-L146)

The saved databases matched all five captured call IDs to assistant message IDs. None of the 28 stored assistant messages carried a snapshot reference. The CSV database recorded three completed direct edits to the implementation, with the third at the end of the saved tool history. Live collection recorded two edited versions, and the final recovery found the third digest. The saved metadata helps explain the coverage gap but does not restore exact intermediate bytes. [Saved-session metadata](saved-session-metadata.json)

The recorded time is when the host received a sample. It bounds when those bytes had appeared. A sample may include edits from another tool that ran before the reader opened the file. Fast overwrites, coalesced tool activity, writes outside the observed tool types and changes from unfinished or detached work can go unobserved. The reader's file checks reject common path and concurrent write hazards. The reader shares the agent guest, so a hostile guest can still disrupt collection. Two correction runs support a pilot comparison only.

The first setup probe started the reader before runner preflight. Docker reported an active session and the harness rejected it before inference. The scored runs start the reader after the existing empty-sandbox check. [Rejected setup probe](setup-probe-preflight-rejected.json)

Reported usage includes accepted step finishes at the tool trigger. It can omit the step performing the edit, later work already in progress, and provider-side retries. Reported token deltas are therefore unsuitable as an estimate of actual avoided generation.

## Recommendations

Repeat the observation-only benchmark until it captures artifacts that pass canonical acceptance and all probes while the agent is still running. Include runs that finish the protocol and measure verification costs alongside active inference before testing a termination trigger. Track late writes explicitly because the CSV final digest escaped live collection.

For a follow-up benchmark with live verification:

1. Hold the sampled allowlisted bytes and their SHA-256 in operator-owned memory. Stage this exact artifact in fresh, audited, network-denied verification guests. Bind both check results to the artifact digest and the check definitions. A canonical mismatch can skip the probe package in this live arm. Require both canonical acceptance and all probes before requesting termination.
2. Keep the 8,192-byte per-artifact bound, two-second sampling interval and 24-read cap. Use a single live verifier, one pending sample and at most three distinct verification requests per attempt. Deduplicate by digest within the attempt and bound total verifier time with the same absolute task deadline used by the agent. Reserve time for staging, checks and normal final verification. Record every missed sample and skipped verification.
3. Arbitrate termination in the runner after accepted stream records and budget enforcement. Keep cancellation, deadline, budget exhaustion or unavailability, security, protocol and infrastructure failures as terminal outcomes with their existing diagnostics. A confirmed mismatch can leave the agent running. A probe timeout or failed preflight is an operational failure. If the agent completes normally first, keep the normal completion and final verification path.
4. For a live verification pass that wins arbitration, record a distinct `verification_triggered` stop reason. Request sandbox stop, reap the agent and reader clients independently, and confirm the worker and verification guests are stopped before reporting functional success. Return cleanup failures with the primary outcome. Return or publish the frozen verified bytes and digest from operator-owned storage. Later writes to the agent workspace cannot change the accepted artifact. Keep independent verification false.

The locked regression suite passed all 246 tests. Ruff lint and format checks passed.
