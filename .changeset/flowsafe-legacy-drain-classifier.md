---
"@proofoftech/flowsafe": minor
---

Add `classifyLegacyDrainRow`, a pure classifier for rows of a Flowsafe 0.31.0 `/admin/inventory` response. It can mark expired `pending` and `dispatched` remote steps and expired workflow steps with retained results as `expired-unprogressable` when their runs are no longer live. It also handles remote steps already settled as `deadline-expired` or `terminal-not-success` and old `started` reservations without a live run. Supply the live run IDs from every deployment sharing the database. Take categories and classes from the deployed runner's index and classify every `work` sweep, including the re-sweep after `migration-locked`.

After promotion, settlement requires every prefix sharing the database to run this version's maintenance with the remote-step expiry tick and reservation purge configured. Classified rows still reported as `work` in this version's inventory continue to block its drain until their maintenance pass settles them.
