---
"@proofoftech/flowsafe": minor
---

Add `RemoteStepJournal.settleExpiredInvocation` and `settleExpiredInvocations`, with an opt-in `remoteStepExpiry` maintenance duty. Configure it with `remoteStepExpiryTick`, `maintenance.remoteStepExpiryIntervalMs`, and `createRemoteStepExpirySweep`. The journal settles open invocations without a retained result as `failed` / `deadline-expired`. Workflow invocations become eligible at their own deadline, when the journal also refuses new results and resume claims. An expired agent invocation becomes eligible when the run is terminal, gone, or past its own deadline. A live agent run with a future or unset run deadline can still use a late result. `recordResult` and `consumePermit` refuse a settled invocation before calling the host verifier.

The drain inventory adds the `informational` class and the `expired-remote-steps` category. Eligible unconsumed invocations and eligible settled records appear there. An expired invocation whose permit was consumed remains drain work until settlement. Code that switches over `InventoryCategoryClass` or `InventoryCategory` must handle the new members.
