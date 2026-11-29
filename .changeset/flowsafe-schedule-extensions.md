---
"@proofoftech/flowsafe": minor
---

The D1 schedules domain adds columns for one-off timing, completion, admission retries, held fires, jittered fire times, and fire policy. The retry count defaults to zero. The other new columns are nullable. The domain adds them on first use, like `creatorRole`, so no migration file is needed. Include the new columns when copying schedule rows by column name.

A trigger's `metadata.scheduleOrigin` is write-once. `getTrigger` reads one trigger in any outcome. `FlowsafeSchedule` extends Mastra's `Schedule` without changing `ScheduleStatus`.

On rollback to 0.31.0, completed one-off schedules stay paused. Active one-off schedules occupy a slot and emit a failed `invalid-cron` audit event on each tick until you delete them or give them valid cron timing. Version 0.31.0 ignores held fires. After upgrading again, a retained held fire can run once its previous run ends, regardless of age.
