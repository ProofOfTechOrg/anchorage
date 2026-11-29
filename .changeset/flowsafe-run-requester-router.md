---
"@proofoftech/flowsafe": minor
---

`createRunRouter` accepts `resolveRunRequester` and `runRequesterRoles`, which defaults to `admin` and `operator`. A host can start a run with its operator credential and name the human who requested it. Each approval keeps the starting or resuming principal as `requestedBy` and records the human as `onBehalfOf`. Separation of duties checks both fields. An invalid resolver result returns `500`, and a resolver that throws returns `503`.

Breaking change for callers that send attribution fields in a start body. `POST /runs` now returns `400` when the body includes `runRequester`, `requestedBy`, or `requestedByKind`.
