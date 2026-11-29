---
"@proofoftech/flowsafe": minor
---

`createGuardedObjectWorkflow({ workflowId, agentId, schema })` builds a one-step workflow that runs a guarded structured-output call in the run Durable Object. The run stores only the object Breakwater's policies allowed and saves nothing to thread memory. An interrupted call fails as `INTERRUPTED` and stores no object. An audit event recording the allowed decision with digests only may exist for it.

**Breaking change.** The optional Breakwater peer now requires `@proofoftech/breakwater` 0.20.0 or later within 0.x. Upgrade Breakwater and Flowsafe together to use the structured-output workflow.
