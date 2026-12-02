# Correction to historical smoke-test metrics

The original collector counted command segments that look like direct Python invocations of `smoke.py`. A segment can appear in a saved shell request without running, including when a prior command causes `&&` or `||` to skip it. The recorded shell exit code describes the whole call, so it leaves individual command outcomes unknown.

| Run | Direct smoke-test command mentions | Tool calls mentioning smoke | Confirmed execution count |
| --- | ---: | ---: | --- |
| CSV A | 3 | 3 | Unknown |
| CSV B | 3 | 3 | Unknown |
| Limiter B | 2 | 2 | Unknown |
| Limiter A | 0 | 0 | Unknown |

The saved traces cannot establish whether either bounded arm stayed within the advisory execution limit. Each mention count is the sum of the stored parser observations. The original measurements, per-call shell statuses and acceptance scores remain archived. [Original saved evidence](instruction-evidence.json) · [Historical report](REPORT.md)
