---
"@proofoftech/breakwater": minor
---

`RATE_LIMIT_EXCEEDED` carries `retryAfterMs`. New `rateLimitStoreFailure` policy: `'deny'` (default, unchanged `STORE_UNAVAILABLE` error) or `'allow'` for read connectors only, which admits calls while the store is unavailable and audits each one as `RATE_LIMIT_STORE_BYPASSED`.
