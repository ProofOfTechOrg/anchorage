---
"@proofoftech/flowsafe": minor
---

Runs record an optional `runRequester` (a human principal id) supplied by the trusted host on start and carried unchanged across resumes. The starting principal still owns the run and sets `requestedBy` on start. `RunSummary` exposes `runRequester`. Flowsafe 0.31.0 and 0.32.0 drop the field during decoding, and resuming a run under either version permanently erases it from the run.
