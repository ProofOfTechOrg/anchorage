---
"@proofoftech/flowsafe": minor
---

`POST /runs/:workflowId/:runId/terminate` can cancel a run during its first leg, including before the first stored row. The same ownership policy applies to reserved and committed runs. An authorized retry can finish recording and cleaning up a run that Mastra already canceled. A run that finishes before cancellation applies returns `409` with reason code `RUN_TERMINAL_CONFLICT`. A terminate replay returns `404` immediately while the start leg is executing. Custom `ResourceOwnershipStore` implementations may add `reservedOwner` to enable first-leg terminate.
