---
"@proofoftech/flowsafe": patch
---

Agent routes answer `404 run not found` when a run is addressed under a thread or agent it does not belong to, instead of a retryable `503 RUN_STATE_UNREADABLE`.
