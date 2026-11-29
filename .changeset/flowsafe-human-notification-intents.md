---
"@proofoftech/flowsafe": minor
---

With `humanNotifications.deliver` configured, approval creation and each SLA escalation write a notification intent in the same D1 transaction as the record. Escalation intent keys include a per-approval counter. A maintenance duty calls the host function while the approval still qualifies for the event. The function receives the intent, approval IDs, title, summary, payload, priority, SLA deadline, and an abort signal. Reads show `deliveryState`. The `notify` sink can run alongside durable delivery. Adds table `flowsafe_human_notification_intents` and requires a database binding with `batch`.

Delivery uses at-least-once semantics with a limit of ten claims per intent, including claims interrupted by a crash. Deduplicate by `intent.id` because a crash after delivery can cause another attempt with the same ID.
