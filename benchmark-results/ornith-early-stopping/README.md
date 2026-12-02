# Verification-driven early stopping pilot

Run from the repository root with the audited Docker Sandbox and Ollama setup used by the [targeted correction benchmark](../ornith-targeted/README.md). Provide a new private directory for each reproduction.

```sh
output_dir="$(mktemp -d "$HOME/ornith-checkpoints.XXXXXXXX")"
uv run --locked python benchmark-results/ornith-early-stopping/run_checkpoints.py --output-dir "$output_dir"
uv run --locked python benchmark-results/ornith-early-stopping/inspect_saved.py --output-dir "$output_dir"
```

The two runs use the historical B starting snapshots and arm B prompts. CSV Parser runs first. The runner checks source, prompt, starter, profile, probe and task hashes against the targeted benchmark. Both sessions use Ornith 1.5 9B with thinking disabled, the lightweight instructions, the 300-second agent deadline and the same reactive generation, step and context limits.

## Checkpoint evidence

The observer samples one allowlisted implementation file using a fixed guest reader. Completed write, edit, shell, execute and apply-patch events can trigger a read. Collection allows one outstanding read, at most 24 requests, at least two seconds between requests, and at most six distinct live artifacts. Unchanged samples are counted. A return to a previous digest retains its position in the timeline and references the previously stored bytes. The collector opens and validates each directory and file by descriptor, checks for changes, and accepts any byte sequence up to 8,192 bytes.

The immutable `<case>-B.json` collection stores timeline entries, the exact Base64-encoded bytes keyed by SHA-256, the final recovered artifact, and agent and reader cleanup evidence. A successful `<case>-B.assessment.json` references the collection SHA-256 and carries the canonical and requirement scores, effective verification fingerprint and summary. Summary indexes refer to the original collection timeline. Failed scoring attempts are published separately. The saved-session inspector uses the recorded daemon ID and requires the original guest to be stopped before inspecting it.

Resume an interrupted assessment in its existing private directory.

```sh
uv run --locked python benchmark-results/ornith-early-stopping/run_checkpoints.py --output-dir "$output_dir" --case csv-parser --rescore
```

Rescoring validates the historical task and requirement definitions, agent and reader cleanup, byte sizes, digests and timeline references before launching any verifier. A resumable collection must record an intentional reader shutdown, its acknowledgement and EOF, a zero client exit status, and zero incomplete requests. Collections without this lifecycle evidence remain diagnostic records. Historical scores already published in the repository remain part of the [pilot report](REPORT.md).

Every artifact is scored in fresh local guests with no network allowances. Canonical verification uses the original command and each requirement gets a fresh copy of the artifact. A confirmed canonical timeout leaves acceptance unknown and can be followed by requirement checks. The verifier and candidate share an interpreter within each check. The scores are shared-sandbox evidence with independent verification false. Sampling represents the bytes observed at a read boundary and does not establish that they were continuously present between checkpoints. The benchmark performs all scoring after collection and cleanup.

If the effective verifier fingerprint has changed, copy the eligible collection alone into a new private directory with mode `0600` before reassessing it. Preserve the earlier assessment and its collection.
