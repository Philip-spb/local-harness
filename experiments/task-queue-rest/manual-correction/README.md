# Task Queue REST manual correction

The operator used the two recovered Python files to seed a separate one-attempt
task. The prompt called out the undefined `_CONN_LOCK`, asked for fixes to
SQLite connection management and background lifecycle behavior, and requested
the missing README. The continuation used the original brief, verifier
fixture, acceptance commands, and requirement definitions.
[Manual continuation task](task.json)

The operator used the worker reserved for automatic correction in the
original run. The manual launch supplied it as the sole initial worker,
with the same audited image, model, and budget flags as the original.

The agent timed out after 29 accepted steps, with 7,889 reported generated
tokens and a peak context estimate of 27,231 tokens. History was truncated.
Artifact recovery and cleanup completed. The run returned
`verification_error` at `verifier_staging` when the harness rejected the
staging command before provisioning a verifier. The original run retains its
`cleanup_failed` outcome with primary status `timeout`.

## Recovered artifacts

Exact byte comparison confirmed that both Python files matched the starters.
The generated README was the only addition.

| File | Bytes | SHA-256 |
| --- | ---: | --- |
| `service.py` | 7,367 | `01b18e45dabc5a08f0b7e993a38dcf3c2928e6b4b27f26d4ada33833bee1701a` |
| `test_service.py` | 4,167 | `2cc949ae233d9da06929c2cb7bcc1d37173b9f04642a1ad5034eb58440348d5f` |
| `README.md` | 5,776 | `58e710ba1105444ab9864b09fb1d432130eab7ffa92eece8c19cdc396fae5816` |

The recovered artifact-set SHA-256 is
`5d90ded9c34b4a08362988f3e179fce50aecba9a12e21fdd728326cd399a35f4`.
The original two-file set SHA-256 is
`c25b52a642df55f98ce829b35c667261fff50f7f7103a4d598f7122c6a1b133c`.

## Confirmed transport limit

The harness permits up to 16 staged files of at most 8,192 bytes each. A
separate cap limits the staging command to 32,768 UTF-8 argument bytes,
including each argument's terminator. The command carries Base64 file
contents in chunked JSON alongside the fixed helper. Each argument can
contain up to 8,192 bytes, and the vector can contain up to 64 arguments.

| Staging input | Raw file bytes | Base64 bytes | JSON bytes | Argument bytes with terminators |
| --- | ---: | ---: | ---: | ---: |
| Candidate plus trusted `checks.py` (7,341 bytes) | 24,651 | 32,872 | 32,940 | 38,273 |
| Candidate only | 17,310 | 23,084 | 23,137 | 28,467 |

Each file fit individually. The candidate exceeded the brief's 12 KiB
combined target, and adding the trusted fixture took the staging argument
vector 5,505 bytes over the harness cap. The failure occurred in argument
validation before any verifier was provisioned for acceptance.

## Candidate-only diagnostic

The candidate-only payload fit in a fresh pinned offline verifier. Running
the candidate's pytest suite there reported 15 setup errors because
`_CONN_LOCK` remained undefined. The verifier was removed after the check.
This diagnostic provides shared-sandbox evidence with
`independently_verified=false`. The canonical acceptance check never ran
for the manual correction, and its recorded outcome remains
`verification_error`.
