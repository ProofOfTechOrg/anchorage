---
"@proofoftech/flowsafe": minor
---

`createGuardedObjectWorkflow({ workflowId, agentId, schema })` builds a one-step workflow that runs a guarded structured-output call in the run Durable Object. On success, the run stores the object that passes Breakwater’s output policies. The workflow skips thread memory.

As with durable agent runs, the run row stores caller-supplied messages before Breakwater evaluates its input policies. Refused input stays in the run row until retention removes it.

An interrupted call fails as `INTERRUPTED` and stores no object. An audit event recording the allowed decision with digests only may exist for it.

**Breaking change.** The optional Breakwater peer now requires `@proofoftech/breakwater` 0.20.0 or later within 0.x. Upgrade Breakwater and Flowsafe together to use the structured-output workflow.
