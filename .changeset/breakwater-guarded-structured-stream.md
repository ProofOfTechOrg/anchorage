---
"@proofoftech/breakwater": minor
---

Guarded `stream()` with `structuredOutput` emits only the final, policy-allowed object; it never emits partial objects or text.

The stream result exposes awaitable `usage` with reported token counts summed across all attempts, including repairs. The `finish` and `error` events also include these counts when available.

TypeScript compatibility: a call typed with the broad `GuardedAgentCallOptions` can now return either stream shape. Use options with no `structuredOutput` property for the unstructured overload.
