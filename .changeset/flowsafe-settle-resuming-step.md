---
"@proofoftech/flowsafe": minor
---

A workflow remote step no longer stays `resuming` for ever when its run object is lost between the resume and its settlement. Once the 60-second resume lease has expired and the run has ended, the step settles by the evidence in the run's snapshot. It settles as `applied` if the step was resumed with this result, even if the run later ended without success. It settles as `failed` with `terminal-not-success` if the step never left its suspension or its own suspension deadline resumed it instead, even if the run succeeded. The run object settles it on terminate, timeout and recovery of an interrupted run. The expiry sweep settles the others that the evidence decides, including steps left by earlier versions, so they stop blocking a drain. Configure `remoteStepExpiryTick` and `maintenance.remoteStepExpiryIntervalMs` to run the sweep.

When recovery finds that a run ended with an interrupted leg, it now also settles the run's other open invocations at once instead of leaving them to the sweep. Holds and host-held close still apply.

`priorStatus` in a close notice can now be `resuming`. Code that switches over it must handle the new value. A step that settles as `applied` produces no notice.

A `resuming` step whose run is still open stays until the run ends; terminate the run so that it can settle. A `resuming` step stays in the `remote-steps` inventory, and still blocks a drain, when nothing shows whether its result was applied: the run snapshot was removed, a later resume or loop iteration replaced the step's resume data, an ordinary resume continued the step, or the engine canceled the step before it executed. The step's `resumeSchema` must keep `invocationId` in the reserved envelope, or an applied result cannot be recognized.
