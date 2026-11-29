---
"@proofoftech/flowsafe": minor
---

Terminating a run or timing it out settles its open remote-step invocations without a retained result: `deadline-expired` past their deadline, otherwise `terminal-not-success`. The settlement runs after the run closes through the optional `settleClosedRunInvocations` member of `WorkflowRemoteStepContinuationReader`; the `remoteStepExpiry` duty settles any it misses.
