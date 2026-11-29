---
"@proofoftech/flowsafe": minor
---

A top-level step can suspend until any or all of its child runs finish with `childRuns().awaitChildren(keys, { mode, timeoutMs })`. An early resume requires an undelivered outcome and carries the cumulative outcomes for the requested keys. On expiry, the step also receives the suspension timeout envelope. Child results over 16 KiB or deeper than 256 levels are marked `resultOmitted: 'too-large'` or `resultOmitted: 'too-deep'` and remain available through `childRuns().result(key)`.

Undeliverable child suspensions fail with `INVALID_CHILD_AWAIT`. Child resumes use bounded retries, and a rejected resume schema fails the run with `CHILD_AWAIT_RESUME_FAILED`.

Custom approval bridges must skip `children` suspensions. Before downgrading, let runs awaiting children finish or expire, or terminate them.
