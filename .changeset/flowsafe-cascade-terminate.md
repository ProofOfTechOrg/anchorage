---
"@proofoftech/flowsafe": minor
---

A terminate or deadline request commits the run's intent before sending `cancelled` or `timed_out` to its unfinished children. The run reaches its terminal state after each child is terminal, refused, or recorded as indeterminate. Custom child topologies must implement `cascadeTerminate`.

Child calls run in parallel with a 25-second timeout per call. Timeouts overlap across levels of the tree. Deadline sweeps dispatch up to eight transitions concurrently. Runs that finish on their own also cancel unfinished children. The run's alarm retries indeterminate children for up to 24 hours. Unresolved children remain visible as `child-runs` work in drain inventory. Before downgrading to a version without child cascades, drain or terminate run trees.
