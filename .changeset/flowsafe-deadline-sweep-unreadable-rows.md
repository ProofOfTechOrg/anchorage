---
"@proofoftech/flowsafe": minor
---

Behaviour change: the run-deadline sweep also enforces deadlines on runs whose stored snapshot SQLite cannot parse (rows stored before 0.26.0), up to 10 per pass, decided by the same rule. Runs of that kind already past their deadline are timed out on the first maintenance passes after upgrade. Before upgrading, count them with `countUnreadableExpiredRunDeadlines()` or the `unreadableExpiredRunDeadlines` field of the maintenance status route. Bytes that are not JSON are skipped. Rolling back ignores the new cursor key.
