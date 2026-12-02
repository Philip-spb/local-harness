# Ornith 1.5 9B targeted correction

Each strategy starts from the same implementation bytes for a given failing snapshot.

| Arm | Thinking | Feedback |
| --- | --- | --- |
| A | Off | Canonical check ID and the existing public requirement summary |
| B | Off | A's feedback plus all requirement IDs, public descriptions and pass/fail results |
| C | Kit default (on) | Same prompt as B |

B and A differ in feedback. C and B differ in thinking configuration. The initial comparison runs the adaptive B snapshots in A→B→C order for CSV Parser and C→B→A order for Async Rate Limiter. The remaining phase uses the adaptive C snapshots and reverses the order within each task. B always runs second, so order, cache state and host load can confound both comparisons. The historical pilot used a paired canonical gain over A with no paired loss as the criterion for running the remaining snapshots. [Historical report](REPORT.md)

## Reproduction and resume

Run from the repository root using the [experimental benchmark prerequisites](../README.md). The four checked-in snapshots and their accompanying metadata fix the historical starting bytes and feedback. The runner validates the snapshot, task, starter and profile hashes before use.

```sh
output_dir="$(mktemp -d "$HOME/ornith-targeted.XXXXXXXX")"
uv run --locked python benchmark-results/ornith-targeted/run_experiment.py --output-dir "$output_dir" --phase initial
uv run --locked python benchmark-results/ornith-targeted/run_experiment.py --output-dir "$output_dir" --phase remaining
```

Each arm writes an immutable `*.collection.json` with the exact recovered artifact bytes. A separate result references its collection by SHA-256 and records the effective verifier fingerprint. A valid completed result can be skipped on resume. If collection succeeded and scoring was interrupted, choose the affected phase, case and arm.

```sh
uv run --locked python benchmark-results/ornith-targeted/run_experiment.py --output-dir "$output_dir" --phase initial --case csv-parser --arm B --rescore
```

Rescoring uses only recorded bytes and fresh network-denied guests from the pinned local image. It requires a matching task hash, correction conditions and confirmed cleanup. Historical correction rows containing only a digest cannot be rescored through this path. Failed assessments are recorded separately and can be retried from the same collection.

## Scoring

The agent gets a fresh guest with 2 CPUs and 2 GiB of RAM, the existing Ollama-only HTTP permissions, a 300-second deadline, 8,192 reported generated tokens, a 49,152-token estimated context limit and a 64-step limit. The budget is reactive at accepted step finishes. Scoring and emergency cleanup are outside the correction deadline.

The original canonical command determines functional acceptance. Each requirement probe runs in its own fresh guest against the same staged bytes. An assertion verdict requires its expected completion marker and process status. Guest watchdog expiry, host timeout, cancellation and infrastructure errors have distinct evidence and cannot supply correction feedback. The assessment records the canonical definition, requirement code and timeout configuration by fingerprint. Historical outcomes retain their original definitions and scores, including the limiter assessment that changed from a five-second to a twenty-second probe timeout.

The candidate shares the interpreter and writable guest with whichever check is running. It could deliberately interfere with the check or its completion marker. Independent verification is false. Protocol outcome, artifact acceptance and cleanup remain distinct. First-edit timing uses a recognized completed OpenCode file-tool event and can miss earlier shell writes. Reported tokens on interrupted sessions omit unfinished steps.

If the effective verifier fingerprint has changed, copy the eligible collection alone into a new private directory with mode `0600` before reassessing it. Preserve the earlier assessment and its collection.
