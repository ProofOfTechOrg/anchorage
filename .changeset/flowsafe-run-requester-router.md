---
"@proofoftech/flowsafe": minor
---

`createRunRouter` and `createFlowsafeWorker` accept `resolveRunRequester` and `runRequesterRoles`. The default roles are `admin` and `operator`. A host can start a run with its operator credential and name the human who requested it. Each approval keeps the starting or resuming principal as `requestedBy` and records the human as `onBehalfOf`. Separation of duties checks both fields. An invalid resolver result returns `500`, and a resolver that throws returns `503`.

Enable the resolver in a separate deploy after the upgrade reaches every Worker and run object. Approvals filed by older code retain the `onBehalfOf` value from filing, which can be absent.

Breaking change for callers that send attribution fields in a start body. `POST /runs` now returns `400` when the body includes `runRequester`, `requestedBy`, or `requestedByKind`.
