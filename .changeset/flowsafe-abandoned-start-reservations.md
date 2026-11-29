---
"@proofoftech/flowsafe": minor
---

`beginIdempotentStart` accepts `{ signal }` and writes no claim after the signal fires (`IdempotentStartAbortedError`). An unbound start reservation idle for five minutes is expired: a same-key start revives and claims it, maintenance and the new `POST /admin/settle-unprogressable` route abandon it (an unbound `terminal` row; `isAbandonedReservation`), retention purges abandoned rows on the terminal window, and the drain inventory reports expired and abandoned unbound rows in the informational `abandoned-start-reservations` category instead of `start-reservations`. Maintenance also settles a `started` reservation bound to a run that is terminal or has no stored row, fifteen minutes after its last update. No schema change; older versions read the rows this version writes, though they treat an abandoned key as settled.
