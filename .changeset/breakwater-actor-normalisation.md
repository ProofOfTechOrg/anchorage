---
"@proofoftech/breakwater": minor
---

Breaking: an actor id with surrounding whitespace or control characters is refused (`RBAC_ACTOR_MISSING`), including on the next leg of a durable run whose stored context carries such an actor. Before upgrading, run the exported `isNormalizedActorId(id)` over the ids your actor lookup can return; normalise them, and re-run or terminate in-flight runs that carry one. New optional synchronous `authorize` evaluator on `RBACMiddleware` and guarded agents, called once per call and failing closed on a throw or a non-boolean.
