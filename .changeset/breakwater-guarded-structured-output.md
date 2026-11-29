---
"@proofoftech/breakwater": minor
---

A guarded agent built with `structuredOutput` bounds accepts `structuredOutput: { schema }` on `generate()`. Breakwater makes the model call itself, validates the object against the schema with bounded repairs, and evaluates it with every applicable output policy before anything is saved or returned. A refused object is never stored, returned, or traced.

Opted-in agents publish host protocol version 2. Hosts that support only protocol version 1 refuse these agents. Agents built without the option keep protocol version 1. A call typed with the broad `GuardedAgentCallOptions` can return either result shape. Use options with no `structuredOutput` property for the unstructured overload.

Structured calls accept text-only messages and skip memory recall. The call opens no Mastra trace span. Providers that ignore the native JSON response format usually exhaust the repair budget.
