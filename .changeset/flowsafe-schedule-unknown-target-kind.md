---
"@proofoftech/flowsafe": patch
---

The schedule tick refuses unknown stored target kinds with `unknown-target-kind`, regardless of the host's policy. The built-in schedule target policy also refuses unknown kinds with status 400 and reason `unknown-target-kind`. Both values are now part of `ScheduleTargetDecision`.
