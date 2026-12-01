# Bounded instruction profile comparison

This pilot compares the existing [lightweight profile](../../profiles/python-lightweight/AGENTS.md) (A) with the advisory [bounded profile](../../profiles/python-bounded/AGENTS.md) (B). It uses the two failing snapshots that previously passed targeted correction with requirement-level feedback. CSV Parser runs A then B. Async Rate Limiter runs B then A. Each pair uses identical snapshot bytes, starter files and feedback. The runner checks the hashes against the [historical targeted runs](../ornith-targeted/REPORT.md).

Each run gets a fresh 2-CPU, 2-GiB guest, Ornith 1.5 9B (Ollama ID `e5df7dcdd8a2`), the same thinking-disabled overlay and model preload, a 300-second agent deadline, an 8,192 reported-generation allowance, a 49,152-token estimated context limit and a 64-step limit. Agent guests receive the existing Ollama-only HTTP permissions. The operator confirms the agent guest stopped before recovering the allowlisted implementation. The unchanged canonical command and the saved requirement probes run against those bytes in fresh network-denied guests. All scores record shared-sandbox evidence with independent verification false.

A normal completion requires the runner to report `completed`, a complete protocol with finish reason `stop`, and client exit code zero. Canonical and requirement outcomes are recorded separately. Canonical acceptance after agent timeout is recorded explicitly. If a canonical check times out, its acceptance remains unknown and requirement probes can still run after confirmed verifier cleanup. Regressions compare each outcome with the corresponding failing snapshot's baseline.

The saved-session reader checks which profile OpenCode loaded and collects bounded evidence after the runs. Public-test counts cover recognized direct Python invocations in shell calls with recorded exit status, including commands joined by shell operators. A compound shell exit code can mask the smoke test's exit code. Other tool calls mentioning the smoke test are flagged for review. The script count uses observed successful writes and new Python or shell scripts retained in the task directory. Tool evidence can miss indirect or deleted files and in-flight calls. First-edit timing uses recognized completed implementation writes relative to the stored user message. Token and step counts use accepted stream finishes, and the stream tool count can differ from stored tool history. Total elapsed time includes staging, inference, recovery, offline scoring and cleanup. The saved-session analysis has its own elapsed time.

## Run from the repository root

```sh
uv run --locked python benchmark-results/ornith-bounded/run_comparison.py
uv run --locked python benchmark-results/ornith-bounded/collect_evidence.py
```

The comparison reserves each of its four rows before launch. A repeated invocation with the same output directory skips existing rows after checking their conditions. The evidence command reads the stopped guests and leaves the original scores intact.
