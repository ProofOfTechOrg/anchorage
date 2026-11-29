---
"@proofoftech/flowsafe": minor
---

The D1 schedules domain adds columns for one-off timing, completion, admission retries, held fires, jittered fire times, and fire policy. The retry count defaults to zero. The other new columns are nullable. The domain adds them on first use, like `creatorRole`, so no migration file is needed. Include the new columns when copying schedule rows by column name.

A trigger's `metadata.scheduleOrigin` is write-once within its schedule. `getTrigger` reads one trigger in any outcome. `FlowsafeSchedule` extends Mastra's `Schedule` without changing `ScheduleStatus`.

`listDueSchedules` returns only schedules whose `nextFireAt` has arrived. Use `listHeldSchedules(now, limit)` to find schedules with a held occurrence and a future `nextFireAt`. A scheduler can claim a due fire once its `nextFireAt` has arrived, and a one-off claim must complete the schedule. Completed one-offs free a slot under `maxSchedules`. A skip that advances a jittered schedule can store the next occurrence's nominal time alongside its actual due time.

On rollback to 0.31.0 or 0.32.0, completed one-off schedules stay paused. Active one-off schedules occupy a slot and emit a failed `invalid-cron` audit event on each tick until you delete them or give them valid cron timing. Those releases ignore held fires. After upgrading again, a retained held fire can run once its previous run ends, regardless of age. If an older writer advanced `nextFireAt`, the upgraded store treats that `nextFireAt` as the occurrence time and resets the effective admission refusal count to zero.
