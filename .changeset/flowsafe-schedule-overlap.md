---
"@proofoftech/flowsafe": minor
---

A schedule's `overlapPolicy` (`allow`, `skip` or `queue_one`) decides a fire while the schedule's previous run is not terminal, read from the run authority with a deadline. A host sets `defaultOverlapPolicy` for schedules with no stored policy. The default is `allow`, which preserves current behavior. A held fire passes the target checks and the admission hook before it starts. Published triggers keep their `dispatchRef`.

Flowsafe 0.31.0 ignores stored overlap policies and held times, keeps them on existing schedule rows, and continues firing due cron occurrences. After re-upgrade, a stored hold can fire on the first pass, even days late. If the latest dispatch record has no `dispatchRef`, as with a 0.31.0 publish, the tick treats the previous run as inactive. The held occurrence can therefore overlap a run that 0.31.0 started.
