---
"@proofoftech/flowsafe": minor
---

Approvals carry an optional immutable `onBehalfOf` (a human principal id) set by trusted filing code, and `decide` refuses that human as decider as it refuses the requester. The cross-gate separation-of-duties check now also bars a reviewer who rejected an earlier gate of the run, not only one who approved it (breaking for review flows that let the same reviewer reject and then decide the next gate; `allowSelfDecision` still exempts). Rollback to 0.31.0 or 0.32.0 ignores the column, so those versions do not refuse the on-behalf human.
