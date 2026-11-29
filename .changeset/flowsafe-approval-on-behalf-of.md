---
"@proofoftech/flowsafe": minor
---

Trusted filing code can set the optional, immutable `onBehalfOf` human principal ID. By default, `decide` refuses both that principal and the human requester. The cross-gate separation-of-duties check bars reviewers who approved or rejected an earlier gate from deciding a later gate in the same run. Review flows that let the same reviewer reject and then decide the next gate now require another reviewer or an `allowSelfDecision` exemption.

`ApprovalRecord.superseded` marks a rejection caused by closing a stale approval. The cross-gate check skips these records. The D1 schema adds `on_behalf_of TEXT` and `superseded INTEGER`. Versions 0.31.0 and 0.32.0 ignore both columns on rollback, so `onBehalfOf` alone cannot bar a decision in those versions.
