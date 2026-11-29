---
"@proofoftech/flowsafe": minor
---

Schedules accept `at` as epoch milliseconds or an ISO 8601 date-time with `Z` or a numeric offset. Use it in place of `cron` for a schedule that fires once, then reads `paused` with `completedAt`. Resuming a completed schedule returns `409` with `schedule-completed`. Updating its timing reactivates it and preserves trigger history.

Start inputs carry a read-only `schedule` origin with the schedule ID, registered owner when configured, creator role, metadata, scheduled time, and timing kind. The claimed trigger keeps the origin under `metadata.scheduleOrigin`.

**Breaking change.** Code that constructs `ScheduleTickStartInput`, `ScheduleTickStartAgentInput`, or `ScheduleTickSignalAgentInput` must supply `schedule`.

On rollback to Flowsafe 0.31.0, completed one-offs stay paused. Each active one-off takes a slot in the due page and emits an `invalid-cron` failure on every pass until you delete it or give it valid cron timing.
