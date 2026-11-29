---
"@proofoftech/breakwater": minor
---

Add optional `allowedProviders` and `allowedModelHosts` to `createGuardedAgent()`. Breakwater checks model slots at construction and at guarded execution, including fallbacks, nested slots, and application processor agents. A disallowed or unreadable slot raises a `TypeError` that names the slot. Host allowlists require HTTPS or WSS, support optional ports, and refuse SDK model objects whose endpoints cannot be verified.
