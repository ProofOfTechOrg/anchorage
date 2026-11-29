---
"@proofoftech/flowsafe": minor
---

`POST /runs/:workflowId/:runId/pause` records a pause that a running workflow run honors at the next persisted top-level step boundary with another step remaining. The run then reads `paused`, holds no execution, keeps its deadline, and can still be terminated. A suspended run keeps its suspension and approvals and can pause at an eligible boundary after resume. Pause requests are available in every execution-fence state. `paused` now occurs on Flowsafe runs.

On a pause, a workflow's `onFinish` runs with `status: 'canceled'` and its tracing span ends `canceled`. `isPausedLegFinish(requestContext)` returns true when Flowsafe has persisted the pause before `onFinish`. If `shouldPersistSnapshot` filters out the `canceled` snapshot, Flowsafe can still persist the pause after `onFinish`, so the helper returns false in that callback. A resumed run runs `onFinish` again when it ends.

Pause is refused for agent runs, storage without the fenced workflow capability, and runs suspended inside `foreach`. An earlier intent stays pending through a `foreach` resume leg. A scheduled run requires `holdsSchedule: true` because its `skip` or `queue_one` overlap policy can skip or hold fires while it is paused.

Before downgrading, resume or terminate paused runs. Earlier versions cannot resume them.
