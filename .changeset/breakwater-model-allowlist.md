---
"@proofoftech/breakwater": minor
---

Add optional `allowedProviders` and `allowedModelHosts` to `createGuardedAgent()`. Breakwater checks configured model routes at construction, including fallbacks and nested model slots. A disallowed or unreadable slot raises a `TypeError` that names the slot. Omit both options to keep existing model resolution behavior.
