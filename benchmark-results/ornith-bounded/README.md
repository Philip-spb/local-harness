# Bounded instruction profile comparison

This pilot compares the existing [lightweight profile](../../profiles/python-lightweight/AGENTS.md) (A) with the advisory [bounded profile](../../profiles/python-bounded/AGENTS.md) (B). It uses the two failing snapshots that previously passed targeted correction with requirement-level feedback. CSV Parser runs A then B. Async Rate Limiter runs B then A. Each pair uses identical snapshot bytes, starter files and feedback. The runner checks the hashes against the [historical targeted runs](../ornith-targeted/REPORT.md).

Each run gets a fresh 2-CPU, 2-GiB guest, Ornith 1.5 9B (Ollama ID `e5df7dcdd8a2`), the same thinking-disabled overlay and model preload, a 300-second agent deadline, an 8,192 reported-generation allowance, a 49,152-token estimated context limit and a 64-step limit. Agent guests receive the existing Ollama-only HTTP permissions. The operator confirms the agent guest stopped before recovering the allowlisted implementation. The unchanged canonical command and the saved requirement probes run against those bytes in fresh network-denied guests. All scores record shared-sandbox evidence with independent verification false.

A normal completion requires the runner to report `completed`, a complete protocol with finish reason `stop`, and client exit code zero. Canonical and requirement outcomes are recorded separately. Canonical acceptance after agent timeout is recorded explicitly. If a canonical check times out, its acceptance remains unknown and requirement probes can still run after confirmed verifier cleanup. Regressions compare each outcome with the corresponding failing snapshot's baseline.

The saved-session reader checks which profile OpenCode loaded. It reports direct smoke-test command mentions and the number of tool calls that mention the smoke script. Compound tools can skip command branches, and a shell status applies to the whole call. The stored traces leave exact smoke executions and individual outcomes unknown. The [historical metric correction](SMOKE-METRIC-CORRECTION.md) documents the revised interpretation. First-edit timing uses recognized completed implementation writes relative to the stored user message. Token and step counts use accepted stream finishes, and the stream tool count can differ from stored tool history.

Resume requires an exact match of the effective verification fingerprint, including the canonical command, guest watchdog, and host deadlines.

## Run from the repository root

Use the [experimental benchmark prerequisites](../README.md).

```sh
output_dir="$(mktemp -d "$HOME/ornith-bounded.XXXXXXXX")"
uv run --locked python benchmark-results/ornith-bounded/run_comparison.py --output-dir "$output_dir"
uv run --locked python benchmark-results/ornith-bounded/collect_evidence.py --output-dir "$output_dir"
```

The comparison writes a reservation before each of its four launches. Only a scored record with matching conditions and confirmed cleanup counts as completed. An incomplete reservation requires operator inspection before starting a fresh reproduction in another directory. The evidence command checks that each original guest is stopped and still has its recorded daemon ID, then publishes per-run activity records separately.
