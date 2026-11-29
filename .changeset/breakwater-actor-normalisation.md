---
"@proofoftech/breakwater": minor
---

**Breaking change.** Breakwater’s RBAC gates deny requests with `RBAC_ACTOR_MISSING` when an actor ID contains surrounding whitespace or C0/C1 control characters. These gates run in `RBACMiddleware` and guarded agents, including when a guarded durable run resumes with a stored actor.

Before upgrading, use the exported `isNormalizedActorId(id)` to check the IDs your actor lookup can return. Also check principal IDs stored by Flowsafe, including run owners, approval requesters, and approval deciders. Flowsafe accepts some IDs that Breakwater’s RBAC gates reject. Correct the affected IDs and rerun or terminate in-flight runs that carry them.

`RBACMiddleware` and guarded agents accept an optional synchronous `authorize` evaluator. The gate calls it once per call after the principal kind and role checks and denies access if it throws or returns a non-boolean.
