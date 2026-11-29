---
"@proofoftech/flowsafe": minor
---

Terminating a run, or its run deadline expiring, ends every non-terminal descendant first (`cancelled` or `timed_out`), and the run's own terminal state is recorded only after each child is terminal or recorded as indeterminate. Indeterminate children are retried by the run's alarm.

Child calls run in parallel with a 25-second timeout per call. Runs that finish on their own also cancel unfinished children. Retries stop after 24 hours, and unresolved children remain visible as `child-runs` work in drain inventory. Before downgrading to a version without child cascades, drain or terminate run trees.
