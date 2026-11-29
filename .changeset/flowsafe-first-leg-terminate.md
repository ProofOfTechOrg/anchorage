---
"@proofoftech/flowsafe": minor
---

`POST /runs/:workflowId/:runId/terminate` cancels a run during its first leg when the caller is the run's reserved owner, including before the run's first stored row exists. A run that ends before the cancellation applies answers 409 with reason code `RUN_TERMINAL_CONFLICT`; every `RunTerminalConflictError` response now carries that reason. A terminate replay for a run whose start is still live answers 404 at once instead of waiting for the leg. Custom `ResourceOwnershipStore` implementations may add `reservedOwner` to enable first-leg terminate.
