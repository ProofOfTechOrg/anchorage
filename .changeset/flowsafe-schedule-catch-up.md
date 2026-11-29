---
"@proofoftech/flowsafe": minor
---

After downtime, a schedule with `catchUp` replays the latest eligible occurrence and up to `maxMissed` earlier occurrences inside its window, one per pass. The tick records the dropped occurrences as one skipped trigger. `jitterMs` delays on-time fires by a deterministic offset. The run cap receives the firing schedule's origin, target, and dispatch ID.

**Breaking change.** `ScheduleTickRunCap` takes a `ScheduleRunCapInput` argument. Pass it when you call a run cap directly. Existing zero-argument callbacks still work.
