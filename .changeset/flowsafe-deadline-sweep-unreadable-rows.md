---
"@proofoftech/flowsafe": minor
---

The run-deadline sweep also enforces deadlines on runs whose stored snapshot SQLite cannot parse (rows stored before 0.26.0). Each pass scans up to 10 legacy rows. Runs already past their deadline time out as the maintenance passes reach them after upgrade. Before upgrading, count them with `countUnreadableExpiredRunDeadlines()`.

After upgrading, the maintenance status route reports the first page in `unreadableExpiredRunDeadlines`. It caches the lookup for 30 seconds and reports count failures in the same field while still returning maintenance health. The sweep skips non-JSON snapshots. Older versions ignore the new cursor key on rollback.
