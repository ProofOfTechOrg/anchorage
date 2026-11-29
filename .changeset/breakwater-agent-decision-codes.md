---
"@proofoftech/breakwater": minor
---

Breaking: guarded-agent RBAC and policy denials abort with `<CODE>: <fixed message>`. RBAC and principal-kind denials no longer list the allowed roles or kinds in the abort reason (the audit record keeps them). Policy denials read `POLICY_CONTENT_DENIED: policy '<name>' denied the <phase>`; hosts that match with `policyDenialReason(policyName, phase)` need no change, hosts that match the literal old text must switch to it. Audit events carry `decisionCode` from the new `AGENT_DECISIONS` catalogue.
