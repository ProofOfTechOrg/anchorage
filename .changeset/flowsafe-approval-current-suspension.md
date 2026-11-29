---
"@proofoftech/flowsafe": patch
---

Approval reconciliation treats a stored approval with a later suspension time as current even when the resume count is equal, and withdraws an approval it filed from a status read that the run has already moved past.
