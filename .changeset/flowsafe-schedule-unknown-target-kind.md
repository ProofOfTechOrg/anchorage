---
"@proofoftech/flowsafe": patch
---

The schedule target policy refuses a stored target of a kind other than `workflow` or `agent` (`unknown-target-kind`, 400), so a row written directly to storage cannot start a workflow without the per-fire catalogue and role check. `ScheduleTargetDecision` widens: `status` may be 400 and `reason` may be `unknown-target-kind`.
