---
"@proofoftech/flowsafe": patch
---

A `runCap` or other failure after a schedule fire is claimed settles that fire once as `failed` with reason `run-cap-error` or `post-claim-error`, instead of counting it in two passes and recording a malformed stored dispatch.
