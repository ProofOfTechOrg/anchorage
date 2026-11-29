---
"@proofoftech/flowsafe": minor
---

Terminating a run or timing it out settles its open remote-step invocations, including when the Durable Object finishes the transition during recovery. Workflow invocations with a retained result settle as `terminal-not-success` and keep the result for audit. Invocations without a result settle as `deadline-expired` once their deadline elapses and as `terminal-not-success` before it. The optional `settleClosedRunInvocations` reader hook handles run close, and the `remoteStepExpiry` duty handles missed settlements.
