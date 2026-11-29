---
"@proofoftech/flowsafe": minor
---

Run summaries carry `rootRunId`, `rootWorkflowId` and `depth`, plus `parentRunId` and `parentWorkflowId` for child runs. Runs stored before this version read as roots. Adds table `flowsafe_child_runs` and the `child-runs` drain category. `flowsafe.runLineage` is a reserved request-context key.

**Breaking type change.** Update exhaustive `InventoryCategory` handlers to include `child-runs`.

Drain or terminate run trees before downgrading. Earlier versions read child runs as roots and cannot cascade termination to them.
