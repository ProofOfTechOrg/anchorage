---
"@proofoftech/flowsafe": minor
---

With `humanNotifications.deliver` configured, approval creation and SLA escalation write a notification intent in the same D1 transaction as the record, and a maintenance duty delivers it through the awaited host function with bounded retries. Reads show `deliveryState`. The `notify` sink can run alongside durable delivery. Adds table `flowsafe_human_notification_intents` and requires a database binding with `batch`.

Delivery is at least once. Deduplicate by `intent.id` because a crash after delivery can cause another attempt with the same ID.
