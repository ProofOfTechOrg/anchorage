---
"@proofoftech/flowsafe": minor
---

A schedule's `overlapPolicy` (`allow`, `skip` or `queue_one`) decides a fire while the schedule's previous run is not terminal, read from the run authority with a deadline. A host sets `defaultOverlapPolicy` for schedules with no stored policy. The default is `allow`, which preserves current behavior. A held fire passes the target checks and the admission hook before it starts. Published triggers keep their `dispatchRef`.

On rollback to Flowsafe 0.31.0, the tick ignores held fires. A hold that remains stored fires after re-upgrade once the previous run ends, even when the held time is days old.
