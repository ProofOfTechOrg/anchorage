---
"@proofoftech/flowsafe": minor
---

A host can receive a notice when a remote-step invocation is settled without its result being applied. Override `workflowRemoteStepHost` on `DurableObjectRunner` to return `{ notifyClosed }`, and pass the same object as `host` to `createRemoteStepExpirySweep`. The notice names the run, its status and each settled invocation with its prior status, permit generation, permit consumption and settlement outcome.

The settlement and its notice commit in one D1 transaction. The run's alarm delivers after terminate, timeout or a failed child wait, and repeats a settlement that did not run. The expiry sweep delivers for the invocations it settles, including those of runs that ended on their own. Delivery is at least once and is retried for 24 hours. Make the callback idempotent on `invocationId` and `writeGeneration`.

The drain inventory adds the `pending-remote-step-close-notices` work category and the `undelivered-remote-step-close-notices` informational category. Code that switches over `InventoryCategory` must handle both. Hosts without the callback store no notices. With the callback, the first settlement creates the `flowsafe_remote_step_close_notices` table; the journal schema version does not change.
