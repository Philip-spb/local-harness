# Ornith 1.5 9B Targeted Correction

This benchmark measures the effect of requirement-level feedback on correction of a fixed failing implementation. Each strategy starts from the same implementation bytes for a given snapshot.

| Arm | Thinking | Feedback |
| --- | --- | --- |
| A | Off | Canonical check ID and the existing public requirement summary |
| B | Off | A's feedback plus all requirement IDs, public descriptions and pass/fail results |
| C | Kit default (on) | Same prompt as B |

B versus A isolates the feedback change with thinking off. C versus B isolates the thinking configuration under requirement-level feedback. The initial comparison runs the adaptive B initial snapshots in A→B→C order for CSV Parser and C→B→A order for Async Rate Limiter. The remaining phase uses the adaptive C initial snapshots and reverses the order within each task. Use a paired canonical gain over A with no paired loss for that strategy as the pilot signal to expand.

## Run

From the repository root, use the same local sbx daemon, OpenCode kit, Ornith Ollama service and policy configuration as the adaptive experiment. The four saved snapshots allow reruns without reopening the historical guests. The harness stops each new guest and retains its identifier and cleanup result in the run record. Run records are written incrementally. On resume, the runner checks that scored records match the specified conditions.

Use `--rescore` to retry an operational scoring failure when the correction already yielded a recorded artifact digest. The runner checks that digest after recovering the artifact and preserves the previous assessment.

```sh
uv run --locked python benchmark-results/ornith-targeted/run_experiment.py --phase initial
uv run --locked python benchmark-results/ornith-targeted/run_experiment.py --phase remaining
```

All arms use fresh agent guests with 2 CPUs and 2 GiB of RAM, the same model context and lightweight workspace instructions, and the existing Ollama-only HTTP permissions. Each session has a 300-second deadline, 8,192 reported generated tokens, a 49,152-token estimated context limit and a 64-step limit. The budget is reactive at accepted step finishes. Scoring and emergency cleanup are outside the correction deadline. The agent sees the public specification, public smoke check and assigned feedback. The operator runs unchanged canonical acceptance and the new probes in separate fresh guests without network allowances.

Snapshot metadata records the historical initial session, source SHA-256, canonical mismatch, and individual requirement outcomes. Recovery reads only the allowlisted implementation through the bounded guest reader after a confirmed stop. Later scores use the same canonical acceptance command and public-spec probes. The verifier and candidate share a Python interpreter, so the results have independent verification set to false.

The probe runner gives sandbox startup and execution a 20-second host deadline. A separate three-second guest watchdog makes a stalled probe exit as a failure. The initial runs used a five-second host limit until the first limiter B assessment timed out at the probe boundary. That row preserves the original assessment and the rescore of the same artifact.

A successful correction requires canonical acceptance of the recovered implementation. File changes, regressions, protocol completion, timeout, budget outcomes and cleanup are recorded independently. First-edit timing uses the first completed OpenCode write/edit tool event for the implementation, relative to the stored user message. A shell write could precede it. Missing trace evidence is recorded as unavailable. Reported token totals on interrupted sessions omit unfinished steps, and the tool call count comes from the stream.
