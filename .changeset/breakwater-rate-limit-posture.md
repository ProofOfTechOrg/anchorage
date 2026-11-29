---
"@proofoftech/breakwater": minor
---

`RATE_LIMIT_EXCEEDED` carries `retryAfterMs`. The new `rateLimitStoreFailure` policy defaults to `'deny'`, which raises `STORE_UNAVAILABLE` when an increment throws or returns an invalid count. Read connectors with `policies.audit` can opt into `'allow'` to admit those calls and record each bypass as `RATE_LIMIT_STORE_BYPASSED`.
