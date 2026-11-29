---
"@proofoftech/breakwater": minor
---

Guarded `stream()` with `structuredOutput` emits only the final, policy-allowed object; it never emits partial objects or text.

The stream result exposes awaitable `usage` with reported token counts summed across all attempts, including repairs. The `finish` and `error` events also include these counts when available.

With a schema, `stream()` returns `Promise<GuardedObjectStream<T>>` and infers `T` from the schema. Omit `structuredOutput` for `Promise<MastraModelOutput<undefined>>`.
