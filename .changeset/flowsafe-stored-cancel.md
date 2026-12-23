---
"@proofoftech/flowsafe": patch
---

A run-deadline sweep no longer turns an accepted cancellation into `timed_out`, and a cancellation no longer replaces a stored expiry: the first accepted one keeps its status. The run object now finishes a cancellation or expiry that stopped before the run ended, including on a suspended run without a deadline.
