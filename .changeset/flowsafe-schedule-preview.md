---
"@proofoftech/flowsafe": minor
---

Schedules accept `overlapPolicy`, `catchUp` and `jitterMs`. `GET /schedules/:id/preview?count=N` returns nominal and due times with deterministic jitter. Hosts can also call the exported `previewScheduleFires` function.

Cron times follow the pinned Croner version. A daily time in a daylight-saving gap shifts forward by the size of the gap. A daily time in a repeated hour runs once at the first occurrence.

**Breaking change.** `ScheduleOperation` gains `preview`. Add the new member to exhaustive switches.
