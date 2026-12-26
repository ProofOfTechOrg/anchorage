---
"@proofoftech/flowsafe": minor
---

A workflow remote step no longer stays `resuming` for ever when its run object is lost between the resume and its settlement. Once the 60-second resume lease has expired and the run has ended, the step settles as `applied` if the run succeeded, or as `failed` with `terminal-not-success` otherwise. The run object settles it on terminate, timeout and recovery of an interrupted run. The expiry sweep settles the rest, including steps left by earlier versions, so they stop blocking a drain. Configure `remoteStepExpiryTick` and `maintenance.remoteStepExpiryIntervalMs` to run the sweep.

When recovery finds that a run ended with an interrupted leg, it now also settles the run's other open invocations at once instead of leaving them to the sweep. Holds and host-held close still apply.

`priorStatus` in a close notice can now be `resuming`. Code that switches over it must handle the new value. A step that settles as `applied` produces no notice.

A `resuming` step whose run is still open stays until the run ends; terminate the run to clear it. A `resuming` step whose run snapshot was already removed stays in the `remote-steps` inventory, because nothing shows whether its result was applied.
