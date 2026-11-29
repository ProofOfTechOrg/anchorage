---
"@proofoftech/flowsafe": minor
---

Add `classifyLegacyDrainRow`, a pure classifier for rows of a Flowsafe 0.31.0 `/admin/inventory` response. It marks as `expired-unprogressable` an expired `pending` or `dispatched` remote step whose run is not live, a `failed` remote step settled as `deadline-expired` or `terminal-not-success` (including rows a later version settled before a rollback), and an old `started` start reservation whose run is not live; every other row is `blocking`. The caller supplies the live run ids of every deployment sharing the database. A drain proof takes categories and classes from the deployed runner's index, treats only `work` as blocking, and classifies every sweep, including the re-sweep after `migration-locked`; after promotion this version's maintenance settles the classified rows.
