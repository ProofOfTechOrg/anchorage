---
"@proofoftech/flowsafe": minor
---

An approval created with `answersSchema` accepts `answers` on decide. Flowsafe validates them, records them with the decision, and passes them to the resumed step under `flowsafe.approvalAnswers`. Decision audit events represent answers by field ID only. Adds columns `answers_schema` and `answers` to `flowsafe_approvals`.

An older decide handler records decisions without answers. Deploy the new version to every Worker before any workflow requires approval answers. Before downgrading, decide the open approvals for runs waiting on required answers or terminate those runs.
