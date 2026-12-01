# Verification-driven early stopping pilot

Run from the repository root with the audited Docker Sandbox and Ollama setup used by the [targeted correction benchmark](../ornith-targeted/README.md).

```sh
uv run --locked python benchmark-results/ornith-early-stopping/run_checkpoints.py --output-dir /tmp/ornith-checkpoints
uv run --locked python benchmark-results/ornith-early-stopping/inspect_saved.py --output-dir /tmp/ornith-checkpoints
```

The two runs use the historical B starting snapshots and the historical arm B prompts. CSV Parser runs first. The runner checks the source, prompt, starter, profile, probe and task hashes against the targeted benchmark. Both sessions use Ornith 1.5 9B with thinking disabled, the lightweight instructions, the 300-second agent deadline and the same reactive generation, step and context limits. The benchmark takes the existing local benchmark lock and creates fresh agent and verification guests. Existing result files are preserved.

## Checkpoint evidence

The runner applies its ordinary preflight before starting the operator-owned reader and the agent client. The reader runs with the guest's default user, using the existing sandbox policy and no host mounts. It first returns the staged baseline so the host can check that it is reading the intended file. Completed write, edit, shell, execute and apply-patch events can trigger a read of the single allowlisted implementation. The reader opens the fixed directory chain without following symlinks, checks the file type, link count and size on the open descriptor, and compares its identity and change metadata around the read. The collector accepts any byte sequence up to 8,192 bytes.

Collection allows one outstanding read, at most 24 requests, at least two seconds between requests, and at most six distinct live artifacts. Unchanged samples are counted. A return to a previous digest retains its position in the timeline and references the previously stored bytes. The JSON `checkpoints` array contains host monotonic receipt and trigger times, step numbers, OpenCode tool-call IDs, the five cumulative reported counters through the last accepted finish at the trigger, and SHA-256 and size. The `artifacts` map holds the exact Base64-encoded bytes keyed by digest. `summary` uses zero-based indexes into `checkpoints`. A separate final artifact is recovered after the runner returns and Docker confirms the agent guest stopped. The benchmark stops it again after recovery.

Scoring starts after confirmed agent and reader cleanup. The canonical acceptance command and the requirement probes retain the targeted benchmark's verification environment and timeouts. Each digest uses two fresh guests without network allowances, one for canonical acceptance and one for the package of requirement probes. The candidate runs in the same interpreter as a check, so independent verification is false. The saved-session inspection counts persisted snapshot references and looks up captured tool-call IDs. It runs after scoring and is outside all timing comparisons.

A canonical timeout leaves that score unknown after the verifier has stopped. The benchmark can still collect requirement scores in a fresh guest and assess later checkpoints. Use `--case <case> --rescore` in the same output directory to recover an interrupted assessment with confirmed cleanup. It checks the stored digests and keeps the original assessment history.

The [pilot report](REPORT.md) contains the observations and the proposed termination design.
