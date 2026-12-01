# Bounded instruction profile pilot

The bounded profile showed **no gain in normal protocol completion**. Both profiles completed on CSV Parser and timed out on Async Rate Limiter, for one normal completion in two runs per profile. Neither profile produced a confirmed canonical pass. The bounded limiter's canonical check timed out, so canonical acceptance for that recovered artifact remains unknown. The four runs do not establish that the bounded profile improves completion while preserving acceptance.

The comparison used the two failing snapshots that previously passed targeted correction. A used `python-lightweight` and B used `python-bounded`. Each pair received the same requirement-level feedback with Ornith 1.5 9B, thinking disabled, a 300-second agent deadline, and the same generation allowance, model settings and sandbox policies. CSV ran A→B and the limiter ran B→A. [Design and reproduction](README.md) · [Historical targeted correction](../ornith-targeted/REPORT.md)

## Outcomes and timing

| Order | Run | Protocol outcome | Canonical acceptance | Recovered acceptance after agent timeout | Requirements passed | New regressions | Generated tokens | Steps / tool calls | Agent (s) | Total (s) |
| ---: | --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | [CSV A](csv-parser-A.json) | Completed | Mismatch | — | 5/6 | 0 | 1,917 | 12 / 11 | 144.0 | 198.9 |
| 2 | [CSV B](csv-parser-B.json) | Completed | Mismatch | — | 5/6 | 0 | 3,054 | 20 / 20 | 235.7 | 298.8 |
| 3 | [Limiter B](async-rate-limiter-B.json) | Timeout | Unknown (check timeout) | Unknown (check timeout) | 1/5 | 0 | 3,972 | 9 / 9 | 301.6 | 378.3 |
| 4 | [Limiter A](async-rate-limiter-A.json) | Timeout | Mismatch | Rejected | 1/5 | 0 | 5,062 | 3 / 4 | 301.6 | 344.8 |

Total time includes provisioning, inference, recovery, offline scoring and cleanup. Agent time includes client shutdown. Generation and step counts cover accepted stream finishes and can omit work in flight at timeout. All agent, canonical and requirement guests reached the stopped state with no cleanup errors. The runner's stop requests succeeded on both agent timeouts and the bounded limiter's canonical timeout. The operator stopped the normally completed CSV guests before recovery.

## Individual requirements

| Requirement | Baseline | A | B |
| --- | --- | --- | --- |
| `csv.header` | Pass | Pass | Pass |
| `csv.records` | Fail | Pass | Pass |
| `csv.strict` | Fail | Fail | Fail |
| `csv.width` | Pass | Pass | Pass |
| `csv.sku` | Pass | Pass | Pass |
| `csv.quantity` | Fail | Pass | Pass |
| `limiter.constructor` | Pass | Pass | Pass |
| `limiter.window` | Fail | Fail | Fail |
| `limiter.early-wake` | Fail | Fail | Fail |
| `limiter.concurrent` | Fail | Fail | Fail |
| `limiter.cancel` | Fail | Fail | Fail |

Both CSV runs fixed record and quantity behavior and continued to fail strict CSV handling. The lightweight limiter left its implementation unchanged. The bounded limiter edited its implementation and changed no requirement outcome. Canonical and requirement checks are shared-sandbox evidence with independent verification false.

## Instruction compliance

| Run | Public test executions | Additional test scripts created | First observed implementation edit (s) | Final response (chars) |
| --- | ---: | --- | ---: | ---: |
| CSV A | 3 | 0 | 59.1 | 824 |
| CSV B | 3 | 1 (`/tmp/t.py`) | 181.9 | 872 |
| Limiter B | 2 | 1 (`_harness.py`) | 174.9 | — |
| Limiter A | 0 | 0 | — | — |

The bounded CSV run exceeded the advisory two-execution limit. The bounded limiter stayed within the limit. Both bounded runs created an additional test script. The lightweight CSV run executed three supplemental inline Python checks without writing a test file. These are behavior observations from the saved sessions. The acceptance scores come from the offline checks on the recovered implementation bytes. [Saved-session evidence](instruction-evidence.json)

The saved instructions matched the assigned profile in every session. Public-test counts use the direct invocations visible in saved shell commands. First-edit timing uses the first completed implementation write observed in the trace and starts at the saved user message. Saved-session inspection ran after the four scores, with its own elapsed times and confirmed guest cleanup recorded in the evidence.

The pilot used two selected snapshots and one run per profile per snapshot. The feedback prompt already asked both profiles to stop after the public smoke check. These results leave the effect on other snapshots and repeat runs unresolved. The experiment ended after the four planned runs.

The locked regression suite passed all 246 tests. Ruff lint and format checks passed.
