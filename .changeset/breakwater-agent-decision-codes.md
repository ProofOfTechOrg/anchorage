---
"@proofoftech/breakwater": minor
---

Breaking changes affect guarded-agent abort reasons, direct-call errors, and audit decision codes.

- RBAC and principal-kind aborts use `<CODE>: <fixed message>`. The audit record retains the allowed roles or kinds where applicable.
- Content policy denials abort with `POLICY_CONTENT_DENIED: policy '<name>' denied the <phase>`. Use `policyDenialReason(policyName, phase)` to match the reason.
- Policy evaluator failures replace `policy evaluation failed` with `POLICY_EVALUATION_FAILED: a content policy could not be evaluated` in the tripwire reason and final-result error message.
- If no structured value reaches an object-only policy, the final-result abort reason is `POLICY_OUTPUT_UNCOVERED: no structured value reached the content policy`.
- Direct guarded-agent calls throw authorization errors with the message `GuardedAgent authorization denied: <CODE>: <fixed message>`.
- `AuditEvent.decisionCode` also accepts codes from `AGENT_DECISIONS`. Use `isConnectorDecisionCode(event.decisionCode)` before treating a record as a connector decision.
