# Experimental Ornith benchmark reproduction

Run the scripts from the repository root with the local sbx v0.55.0 daemon and the audited Ollama/OpenCode configuration described in the [benchmark setup](../benchmarks/README.md). The experimental scripts require a private, operator-owned output directory and use a shared lock at `$HOME/.local-harness-benchmark/lock`. If an existing lock from an older runner has broader permissions, set it to mode `0600` after confirming it is the operator-owned regular lock file. Output and lock paths must have real directory components. Use a fresh directory per experiment and keep it for resume or review.

```sh
no_thinking_dir="$(mktemp -d "$HOME/ornith-no-thinking.XXXXXXXX")"
uv run --locked python benchmark-results/ornith-no-thinking/run_experiment.py --output-dir "$no_thinking_dir"

adaptive_dir="$(mktemp -d "$HOME/ornith-adaptive.XXXXXXXX")"
uv run --locked python benchmark-results/ornith-adaptive/run_pilot.py --output-dir "$adaptive_dir"
uv run --locked python benchmark-results/ornith-adaptive/review_budget_stops.py --output-dir "$adaptive_dir"
```

The [targeted correction](ornith-targeted/README.md), [checkpoint](ornith-early-stopping/README.md) and [bounded instructions](ornith-bounded/README.md) experiments document their own resume behavior. Checked-in measurements and scores document historical runs. Keep corrected metrics and new assessments in distinct records.

Offline verification uses the pinned cached template and the cached built-in OpenCode kit. It fails if the local image cache or empty kit-shortcut setting cannot be verified. Verifier provisioning uses the no-pull policy and installs an explicit sandbox-scoped deny-all at creation. The deny overrides the built-in kit’s read-only provider allowance. The audit requires the deny and rejects any other allowance. Agent provisioning retains the existing three Ollama HTTP route permissions only. The runtime and tests require explicit empty mount, credential, shared skills and MCP evidence.

The local sbx CLI takes names for sandbox operations. The experimental tools record daemon IDs and cross-check inventory before opening or stopping a known worker. Historical tools require the original worker to be stopped. Operators must retain exclusive use of the daemon sandbox names and their policies during a run. Replacing a name or changing a policy between a check and a CLI operation can race the check. Historical records without an immutable ID cannot authorize a live recovery. A create that remains ambiguous after the bounded cleanup window requires operator inspection. The host output directory must remain under the control of the operator and trusted administrators.

Verification remains shared-sandbox functional evidence. A candidate can affect checks in its own guest and can forge or suppress marker output. Separate guests keep one check's writes from changing the starting bytes of another.

## Lifecycle records and recovery

The shared lock protects an append-only operation journal in
`$HOME/.local-harness-benchmark`. Each operation writes and syncs its start record
and worker reservation before sending a create request. Confirmed IDs are recorded
before workload execution. Reopening a stopped worker also creates a journal entry.
The terminal record keeps sandbox and local cleanup evidence even if the benchmark
result or failure diagnostic cannot be published. A missing terminal record or
unresolved cleanup blocks later operations across output directories.

A stopped sandbox confirms guest termination only after the daemon reports zero
sessions for the recorded ID. Local clients must also be reaped, and a checkpoint
reader must be closed and joined. Reap and reader failures remain unresolved even
if the sandbox can be stopped. Functional verdicts are recorded independently of
continuation eligibility.

For a blocked journal entry, inspect its start, worker and terminal records. After
independently confirming that all create requests have settled and all associated
clients and readers are cleaned up, record the resolution under the shared lock.

```sh
uv run --locked python benchmark-results/resolve_operation.py operation-<id>.start.json \
  --creation-settled --clients-and-readers-cleaned --note "Record the evidence you verified"
```

The resolver is read-only against the daemon. A surviving benchmark worker must
match its recorded ID and pinned image and have zero sessions in the stopped
state. Runtime verifier reservations require removal. The resolver confirms
that neither the reserved name nor its recorded ID appears in inventory.
If identity cannot be established, the operator must investigate before proceeding.
The resolution is bound to the exact journal records and keeps the originals.
Structurally damaged journals are unsupported. Missing reservations and
conflicting worker identities block resolution and further benchmark execution
across output directories, even if a resolution record exists. A separate
trusted operator recovery procedure is required before execution can resume.

Incomplete benchmark outputs are still ineligible for resume. Earlier output
directories without a journal are checked when opened. Legacy outputs without
positive lifecycle evidence remain diagnostic records and cannot authorize
sandbox recovery or rescoring.

Use a private `--output-dir` for the December 1 baseline, lightweight and
execution-analysis runners as well. Keep both halves of each case's result and
metadata in the same directory. Historical execution analysis takes one or more private
`--source-dir` arguments and writes new reports to a private `--output-dir`.
The operator-provisioned `benchmarks/run_case.py` command takes `--output` inside
a private directory. The checked-in benchmark results remain the archival copy.

## Entry-point coverage

| Benchmark entry point | Where continuation is enforced |
| --- | --- |
| Adaptive, fresh and resumed | Journal before each arm, local cleanup before artifact recovery or correction, and saved arm checks on resume |
| Bounded profile comparison | Journal before each arm, legacy reservation checks, local cleanup before recovery, and a saved-outcome check before skipping an arm |
| Lightweight pilot and remaining arms | Paired result and metadata checks before starting, journal before provisioning, and confirmed cleanup before evidence reads |
| Execution-analysis execution and resume | Validate every result and metadata pair before provisioning, then journal trace reopening |
| Historical execution-analysis recovery | Require source result and metadata, journal the stopped-guest read and offline verifier |
| Targeted correction and rescoring | Journal collection and scoring separately, validate the saved collection, and check prior failed assessments before scoring |
| Checkpoint collection and rescoring | Record the agent and reader lifecycle before recovery, validate saved artifacts, and check failed assessments before scoring |
| Budget-stop review | Require eligible saved agent evidence, journal both historical reads and the offline verifier, and retain failed diagnostics |
| No-thinking wire probe and runs | Journal the probe and each arm, require paired case evidence, and gate trace recovery and offline verification |
| Bounded activity and saved checkpoint metadata | Validate the source run, then journal each stopped-worker read |
| December 1 baseline and operator-provisioned case CLI | Shared lock and operation journal, with admitted worker IDs and confirmed local and sandbox cleanup |

Host-only Ollama probes, trace decoding, and guest-side reader programs do not
provision or reopen sandboxes on their own.
