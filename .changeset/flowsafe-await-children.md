---
"@proofoftech/flowsafe": minor
---

A step can suspend until any or all of its child runs finish with `childRuns().awaitChildren(keys, { mode, timeoutMs })`. Flowsafe resumes that suspension once with the known terminal statuses and results or error envelopes, including outcomes recorded before the wait. On expiry, the step also receives the suspension timeout envelope. Results over 16 KiB are marked `resultOmitted: 'too-large'` and remain available through `childRuns().result(key)`.

Custom approval bridges must skip `children` suspensions. Before downgrading, let runs awaiting children finish or expire, or terminate them.
