---
"@proofoftech/flowsafe": minor
---

A step can suspend as a typed question (`questionSuspendPayload`). Flowsafe stores a question record bound to that suspension, validates answers against its schema, lets the host authorize who answers, and resumes the run once with the first valid answer. Adds table `flowsafe_questions`.

Submit `{ answers, idempotencyKey, suspension: { stepKey, suspendedAt, resumeCount } }` to the question answer route. Copy the suspension fields from the question record and reuse them with the same idempotency key when retrying.

`HumanNotificationDeliver` now receives an approval projection or a `QuestionRecord`. Update approval-only handlers to narrow the record before reading approval fields. Deploy every Worker and run object on this release before any workflow suspends on a question. Before downgrading, answer, expire or terminate every question-suspended run.
