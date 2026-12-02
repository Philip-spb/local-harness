# Ornith 1.5 9B Targeted Correction results

## Initial six-run comparison

**Requirement-level feedback with thinking off corrected both initial snapshots.** Case-level feedback with thinking off and requirement-level feedback with thinking on each corrected zero. Both starting snapshots failed canonical acceptance. All six sessions timed out, so the two passes are scores of recovered artifacts.

| Task | Arm | Run order | Canonical after | Requirements passed | Regressions | Changed | First edit (s) | Reported tokens | Steps | Tool calls | Agent (s) | Total (s) |
| --- | --- | ---: | --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| CSV | [A](csv-parser-B-A.json) | 1 | Fail | 4/6 | width | Yes | 233.1 | 4,681 | 14 | 14 | 302.1 | 359.7 |
| CSV | [B](csv-parser-B-B.json) | 2 | Pass | 6/6 | None | Yes | 229.4 | 4,402 | 20 | 25 | 301.8 | 351.5 |
| CSV | [C](csv-parser-B-C.json) | 3 | Fail | 0/6 | header, width, sku | Yes | 168.2 | 4,402 | 12 | 12 | 302.9 | 383.2 |
| Limiter | [C](async-rate-limiter-B-C.json) | 1 | Fail | 1/5 | None | No | — | 174 | 2 | 3 | 301.8 | 352.7 |
| Limiter | [B](async-rate-limiter-B-B.json) | 2 | Pass | 5/5 | None | Yes | 63.3 | 5,335 | 11 | 12 | 302.8 | 402.7 |
| Limiter | [A](async-rate-limiter-B-A.json) | 3 | Fail | 1/5 | None | No | — | 4,800 | 8 | 9 | 301.6 | 350.9 |

The [CSV baseline](csv-parser-B.snapshot.json) failed `csv.records`, `csv.strict`, and `csv.quantity`. A fixed records and quantity, still failed strict, and regressed on width. B fixed all three failures. C failed all six probes. The [limiter baseline](async-rate-limiter-B.snapshot.json) passed only `limiter.constructor`. B fixed the window, early-wake, concurrency and cancellation failures. A and C left the baseline file unchanged.

All six sessions had zero normal protocol completions and zero budget exhaustions or unavailable-budget stops. The agent stop requests succeeded, all involved guests reached the stopped state, and the cleanup records have no errors. Limiter B passed canonical acceptance on the first attempt at scoring. A five-second host deadline expired during its window probe, so the same SHA-256 artifact was recovered again and rescored in fresh guests with a larger host allowance and a separate guest watchdog. It passed canonical again and passed all five probes. Its elapsed total includes both assessments and excludes the gap between them.

The initial result met the expansion criterion in the [benchmark design](README.md). B delivered two paired canonical gains over A with no paired losses.

## Remaining snapshots

The remaining CSV and limiter snapshots also failed canonical acceptance at baseline. The [CSV baseline](csv-parser-C.snapshot.json) failed `csv.header`, `csv.strict`, and `csv.quantity`. The [limiter baseline](async-rate-limiter-C.snapshot.json) passed only `limiter.constructor`.

| Task | Arm | Run order | Canonical after | Requirements passed | Regressions | Changed | First edit (s) | Reported tokens | Steps | Tool calls | Agent (s) | Total (s) |
| --- | --- | ---: | --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| CSV | [C](csv-parser-C-C.json) | 1 | Fail | 5/6 | None | Yes | 183.3 | 4,156 | 10 | 11 | 301.6 | 348.7 |
| CSV | [B](csv-parser-C-B.json) | 2 | Fail | 5/6 | None | Yes | 157.6 | 4,398 | 14 | 15 | 302.1 | 349.0 |
| CSV | [A](csv-parser-C-A.json) | 3 | Fail | 2/6 | records | Yes | 103.5 | 4,805 | 19 | 22 | 301.8 | 353.4 |
| Limiter | [A](async-rate-limiter-C-A.json) | 1 | Fail | 4/5 | None | Yes | 111.3 | 4,797 | 9 | 11 | 301.6 | 342.3 |
| Limiter | [B](async-rate-limiter-C-B.json) | 2 | Fail | 1/5 | None | Yes | 95.0 | 4,218 | 4 | 5 | 301.6 | 364.5 |
| Limiter | [C](async-rate-limiter-C-C.json) | 3 | Fail | 1/5 | None | No | — | 3,079 | 2 | 4 | 301.9 | 351.2 |

On CSV, B and C fixed strict CSV handling and quantity validation, but both still failed the exact-header requirement. A regressed on records and fixed none of the baseline failures. On the limiter, A fixed window expiry, early wake and concurrency, and still failed cancellation. B edited the artifact without changing any probe outcome. C left the artifact unchanged. Limiter B's first assessment hit the per-argument size limit while staging the encoded artifact. The benchmark now splits the staging payload across bounded arguments. The row preserves that diagnostic and scores the same recovered digest. Its total includes both assessments and excludes the gap between them.

## Findings across both phases

| Strategy | Initial canonical passes | Remaining canonical passes | Total canonical passes | Artifacts changed | New requirement regressions |
| --- | ---: | ---: | ---: | ---: | ---: |
| A · Thinking off, case feedback | 0/2 | 0/2 | 0/4 | 3/4 | 2 |
| B · Thinking off, requirement feedback | 2/2 | 0/2 | 2/4 | 4/4 | 0 |
| C · Thinking on, requirement feedback | 0/2 | 0/2 | 0/4 | 2/4 | 3 |

Under the 300-second deadline, requirement-level feedback with thinking off produced two paired gains over case-level feedback. The second snapshot of each task still failed under all arms. B introduced zero observed requirement regressions, and the second limiter shows that a changed file can still have the same failed requirements as its baseline. C edited both CSV artifacts and left both limiter artifacts unchanged.

All 12 sessions timed out. None completed the protocol normally, exhausted a budget, or stopped with unavailable budget metrics. All agent stop requests succeeded, all involved agent and verification guests reached the stopped state, and the cleanup records have no errors. The two successful corrections are canonical passes on recovered bytes.

## Uncertainties

- Four historical snapshots across two tasks, with one run per arm and snapshot, support a pilot finding. Reversing order swaps A and C between first and last. B always ran second, leaving a possible position or caching effect.
- The 300-second cutoff limits the finding to artifact correction under this deadline. Token totals include only accepted step finishes and may omit substantial generation in progress. First-edit timing captures the first completed OpenCode implementation write/edit event. It can miss earlier shell writes.
- Requirement probes sample public behavior. Several can fail from the same implementation defect. Canonical and requirement checks execute with the candidate in the same interpreter, and independent verification is false.
- The two scoring recoveries changed the operational probe or staging envelope. They preserved the artifact bytes by digest and used the same canonical command. Neither correction session was rerun.

The locked suite passed all 236 tests. Ruff lint and format checks passed.
