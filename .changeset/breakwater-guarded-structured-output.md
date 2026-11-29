---
"@proofoftech/breakwater": minor
---

A guarded agent built with `structuredOutput` bounds accepts `structuredOutput: { schema }` on `generate()`. Breakwater makes the model call itself, validates the object against the schema with bounded repairs, and evaluates it with every applicable output policy before saving or returning it. Breakwater omits refused values from memory, results, and traces. An `agent.output.object` audit event includes the object digest only when policies allow the value and the call succeeds.

Structured calls apply the first enabled model entry’s generation settings, headers, and accepted provider options. When the provider reports token counts, `usage` on the result, thrown error, and structured audit event sums them across attempts, including repairs.

Opted-in agents publish host protocol version 2. Hosts that support only protocol version 1 refuse these agents. Agents built without the option keep protocol version 1. A call typed with the broad `GuardedAgentCallOptions` can return either result shape. Use options with no `structuredOutput` property for the unstructured overload.

Structured calls accept text-only messages and skip memory recall. The call opens no Mastra trace span. Providers that ignore the native JSON response format usually exhaust the repair budget.
