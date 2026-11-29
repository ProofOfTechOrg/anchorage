---
"@proofoftech/flowsafe": minor
---

An approval created with `answersSchema` accepts `answers` on decide. Flowsafe validates them, records them with the decision, and passes them to the resumed step as `answers`. Decision audit events represent answers by field ID only. Adds columns `answers_schema` and `answers` to `flowsafe_approvals`.
