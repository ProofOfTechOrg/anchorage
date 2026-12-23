---
"@proofoftech/flowsafe": minor
---

Workflow remote steps gain dispatch epochs (`maxDispatchEpochs`, `fenceDispatchEpoch`), external holds (`holdInvocation`, `resolveHold`) and host-held run close. With `hostHeldClose` on the journal and `notifyClosePending` on `workflowRemoteStepHost`, a cancelled or expired run whose executor may still be acting answers 202 with `closePending`, and ends when the host settles it through `settle-close`. `hostHeldClose` is `true` for every workflow in the database, or `{ workflowIds }` for the listed ones; runs of other workflows end as they do without the option. The expiry sweep returns `awaitingHost` and passes it to the optional `onAwaitingHost` callback even when a settlement fails. `resolveHold` answers `REMOTE_STEP_RESULT_RETAINED` instead of discarding a recorded result that the run can still use. If a remote-step hook throws, terminate and deadline requests answer 503 only for runs that have suspended on a workflow remote step. In addition, the drain inventory adds the `remote-step-holds` work category. Code that switches over `InventoryCategory` must handle it.

Hosts that set none of these options keep their behavior, with one addition. On a host that defines `workflowRemoteSteps`, an ordinary resume or a due suspension deadline now first reads the stored run, and for a run suspended on a workflow remote step it also needs that hook to succeed.

Before turning `hostHeldClose` on, move every writer of the database to this version and restart it. A journal instance built without the option that read the schema before another Worker turned it on can still record a result on a closing run until it is initialized again or replaced.
