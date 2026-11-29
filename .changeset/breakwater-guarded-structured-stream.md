---
"@proofoftech/breakwater": minor
---

Guarded `stream()` with `structuredOutput` emits only the final, policy-allowed object; it never emits partial objects or text.

TypeScript compatibility: a call typed with the broad `GuardedAgentCallOptions` can now return either stream shape. Use options with no `structuredOutput` property for the unstructured overload.
