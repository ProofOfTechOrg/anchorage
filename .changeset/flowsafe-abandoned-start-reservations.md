---
"@proofoftech/flowsafe": minor
---

`beginIdempotentStart` accepts `{ signal }` and writes no claim after the signal fires (`IdempotentStartAbortedError`). Maintenance and `POST /admin/settle-unprogressable` abandon unbound reservations idle for five minutes. Same-key retries return `IDEMPOTENT_START_PENDING` while the original start is live and can reclaim the reservation after it unwinds. The drain inventory reports expired and abandoned unbound reservations as informational, and retention purges abandoned reservations on the terminal window.

Maintenance and the admin route settle aged bound reservations in pages when a run has a terminal snapshot or a fenced workflow run has no snapshot. The admin response reports the bound settlement count as `settledBound`. The reservation schema stays compatible with older runners, which report abandoned keys as settled.
