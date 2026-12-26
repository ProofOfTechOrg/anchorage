# Durable Object runner design

Flowsafe supplies a Cloudflare execution backend for Mastra workflows. The Durable Object serializes calls for one run; Mastra's D1 snapshot is the durable workflow state.

## Import swap

`init()` returns backend-bound workflow factories:

```typescript
import {
  DurableObjectRunner,
  init,
  type RunnerRuntime,
} from '@proofoftech/flowsafe/do-runner';
import { approvalStoreFactoryFor } from '@proofoftech/flowsafe/host-kit';
import { z } from 'zod';

interface Env {
  DB: D1Database;
  DEPLOYMENT_TENANT: string;
  DEPLOYMENT_IDENTITY_SECRET: string;
}

export class WorkflowRunner extends DurableObjectRunner<Env> {
  protected runOwnership(env: Env) {
    return approvalStoreFactoryFor(env.DB).resources();
  }

  protected build(env: Env): RunnerRuntime {
    const { createStep, createWorkflow, runtime } = init(env);

    const prepare = createStep({
      id: 'prepare',
      inputSchema: z.object({ subject: z.string() }),
      outputSchema: z.object({ subject: z.string() }),
      execute: async ({ inputData }) => inputData,
    });

    createWorkflow({
      id: 'example',
      inputSchema: z.object({ subject: z.string() }),
      outputSchema: z.object({ subject: z.string() }),
    })
      .then(prepare)
      .commit();

    return runtime;
  }
}
```

Workflow definitions retain Mastra's schema and builder API. The difference is where `createRun()`, `start()`, `resume()`, and storage are driven.

## One object per run

The Worker addresses:

```text
idFromName(`${workflowId}:${runId}`)
```

The object checks every request's workflow and run against its own `id.name`. The run router validates both path segments before it addresses the namespace.

Inside the object, `RunnerRuntime` keeps a FIFO lock keyed by the same `workflowId:runId`. Cloudflare sends one object's requests to one instance, and the in-instance lock prevents two concurrent resumes from both passing the suspended precondition.

This single-writer property is load-bearing because the Mastra snapshot store uses ordinary writes, not an application-level version CAS. A future path that lets a second object or external process write the same run must add optimistic concurrency before it is safe.

## Run identity

`workflowId` and `runId` must match the exported path-safe pattern. Connector ids use a separate contract and cannot contain the key delimiter that would make stored tuple keys collide.

The authenticated host mints an opaque run id. `RunnerRuntime.start()` requires it and never generates one. A run id is single-use: never start one again, even after retention removed its run, because `start()` refuses an id only while its run's row exists and nothing records that a removed run's id was used. `DurableObjectRunner` recovers the authoritative workflow and run pair from its own object name.

A run id carries no organization identity. Physical deployment bindings provide that boundary, so ordinary application code should treat the id as opaque.

## Runtime lifecycle

Start:

1. The Worker verifies deployment identity, authenticates the actor, authorizes the workflow, and mints the run id.
2. The run topology addresses the owning Durable Object and overwrites the internal deployment-identity header.
3. The object authenticates the caller credential, validates its target sentinel, and checks that no snapshot already exists.
4. It obtains the trusted per-leg request context.
5. It calls Mastra `createRun({ runId, pubsub })` and starts with input.
6. Mastra persists its workflow snapshot after the engine boundaries that the workflow's `shouldPersistSnapshot` admits. When it skips the run's terminal status, the runtime writes the terminal record itself, as the run's first row when the workflow stored none on storage whose capability has `withStoredRun`; other storage cannot show that the leg stored no row, so such a start fails there instead of possibly storing a settled run again. A workflow that can suspend must store `suspended`: the runtime cannot rebuild a suspension the engine did not store, so such a run cannot be resumed.
7. The runtime projects the outcome to a JSON-safe `RunSummary`.
8. The object broadcasts the summary to connected run sockets.

Resume:

1. The approval service or trusted recovery path reaches the same object.
2. The FIFO lock reads the current snapshot and requires `suspended`.
3. The runtime increments the selected step's ordinal in trusted snapshot provenance.
4. The runtime recomputes trusted request context, including workflow scope, run ID, current execution identity, and structured connector grants.
5. Mastra resumes the selected step from D1.
6. The new summary is persisted and broadcast.
7. A new suspension is bridged to a new approval.

No JavaScript promise remains alive while a reviewer waits. The persisted suspension is the wait.

### Pause a run

Send `POST /runs/:workflowId/:runId/pause` with `{ "reason": "operator requested a hold" }`. The request uses the same ownership and role checks as resume and is available in every execution-fence state. Repeating it with the same principal and reason returns the existing pause. A different principal or reason receives `409 PAUSE_CONFLICT`.

The current top-level graph entry finishes before the run pauses. A parallel group, branch, loop, `foreach`, or nested workflow counts as one entry. When the engine persists a boundary with another entry remaining, Flowsafe saves the finished entry's progress and stops the leg before the next entry starts. A workflow that filters out its running snapshots with `shouldPersistSnapshot` can leave a request pending until it completes.

A request against a suspended run keeps the suspension and its approval binding. The pause takes effect at the first eligible boundary Mastra persists after resume. Mastra can skip the top-level boundary when resuming inside a parallel group or branch, so the pause can take effect after a later entry. A suspension inside `foreach` rejects new pause requests with `PAUSE_UNSUPPORTED`. An intent recorded earlier stays pending through a `foreach` resume leg and can take effect at the first boundary of a later eligible leg.

Storage without the fenced workflow capability and agent-target runs also return `PAUSE_UNSUPPORTED`.

A paused run has no executing leg and still counts as unfinished work in drain inventory. The run keeps its deadline and can be terminated. For a scheduled run, pass `"holdsSchedule": true` to acknowledge that `skip` can skip fires and `queue_one` can hold a fire while the run is paused. The request returns `PAUSE_HOLDS_SCHEDULE` when that acknowledgment is missing.

Mastra calls the workflow's `onFinish` with `status: 'canceled'` and ends its tracing span with the same status. `isPausedLegFinish(requestContext)` returns true when Flowsafe has persisted the pause before `onFinish`. If `shouldPersistSnapshot` filters out the `canceled` snapshot, Flowsafe can still persist the pause after `onFinish`, so the helper returns false in that callback. When a paused run later resumes, Mastra calls `onFinish` again when that leg ends. Before downgrading to a version without pause support, resume or terminate paused runs.

Send `POST /runs/:workflowId/:runId/resume-paused` with `expectedGeneration` set to the `pauseGeneration` from the run summary. The route applies the same access checks, host policy, and execution fence as a regular resume. A committed pause restarts at the next top-level entry. A pending pause clears without starting a leg. A stale generation returns `409 PAUSE_GENERATION_STALE`. If the engine is honoring the pause, retry with the committed generation after it pauses (`409 PAUSE_IN_PROGRESS`). A run with no pause record returns `409 RUN_NOT_PAUSED`.

On a restart, `requestContextForRun` receives `{ kind: 'restart' }` and computes context for the new leg. The leg accepts run-scoped connector grants supplied for that leg. Suspension-bound grants still require their matching suspension. Restart keeps the run deadline and step resume counts. The principal who resumes the run becomes `requestedBy` and the original `runRequester` stays attached to the run.

A restart at or after the run deadline returns `409 RUN_TERMINAL_CONFLICT`. Deadline maintenance settles the paused run. Flowsafe requires the restart's first snapshot write even if the workflow normally filters that write. If Mastra throws before the write commits, Flowsafe restores the pause. If the run object is evicted in that window, its alarm restores the pause after the row has been silent. Retry with the same `expectedGeneration` once the run reads `paused`.

Terminate:

1. The Worker applies the run ownership policy to committed and reserved owners, then sends the trusted principal to the owner object. Custom ownership stores can implement `reservedOwner` to support first-leg termination.
2. The object arms its alarm and stores a run-close record. It then checks lifecycle state and refuses cancellation during a disputed settlement.
3. When a snapshot exists, the runtime persists a terminal intent before cancelling a live Mastra run. The first stored intent keeps its status: a cancellation that finds a stored expiry completes the expiry, and a deadline sweep that finds a stored cancellation changes nothing. A cancellation received before the first snapshot is held in memory. A fenced start records that intent on the admitted row before entering and aborting the engine.
4. If the run has unfinished children, the object verifies that the child topology can cascade. It commits the intent with a compare-and-set before stamping the child rows and calling their run objects in parallel. Fenced D1 storage refuses subsequent leg writes over that intent. Each child verifies its parent and cascades to its own children. Each call has a 25-second timeout. The timeouts overlap across levels, so the root waits up to about 25 seconds on child calls. A child that fails to settle within the bound is recorded as `indeterminate` before the parent commits.
5. The runtime replaces Mastra's `canceled` precursor with `cancelled` and a `CANCELLED` envelope. An authorized terminate retry can complete that transition from the stored `canceled` state without a stored intent.
6. Cleanup abandons open approvals, settles an executing agent-schedule receipt as discarded, and releases run ownership.
7. The runtime records cleanup completion after the preceding steps succeed, and the object deletes the run-close record.

If the object stops between steps 3 and 7, its alarm finishes the close with the stored status. The first attempt is due 60 seconds after the request. Failed attempts back off from 60 seconds to 15 minutes and have no limit. An attempt refused by the execution fence retries after 60 seconds, and the first of consecutive refusals is logged. A record whose run has no stored intent is dropped at the first attempt due 15 minutes or more after the latest request. An attempt that cannot read the run, for example because a deploy removed its workflow, keeps the record, since the run may hold an intent, and follows the same backoff. The deadline route and a parent's cascade store the same record once they have read the run, so a request for a run that cannot be read leaves no record, and a deadline sweep also recovers a cancellation stored without one. A host without Durable Object alarms stores no record; there, a terminate retry completes the close.

A host can keep a run from ending while a remote executor may still act on it. Terminate then answers `202` between steps 3 and 4, and the run ends when the host settles the close. See [settle a closing run from the host](#settle-a-closing-run-from-the-host).

On `FencedWorkflowsStorageD1` storage the object writes the two records without overwriting a leg's progress. The intent of step 3 goes through the capability's `patchRunLifecycle`, which changes only the run's lifecycle and timestamp and lands only while the run's status and run lifecycle are exactly the ones the object read, the run is not settled and its lifecycle records no disputed economic operation. A leg's step progress therefore does not make it miss, and a leg in the object that writes at every step still takes the cancellation. When the patch does not land, the object tries `replaceSnapshot`, a compare-and-set against the exact run row it read, which also covers a snapshot that an earlier version stored and SQLite cannot parse as JSON. The cascade intent of step 4 and the terminal record of step 5 use `replaceSnapshot`. A run-deadline timeout uses the same write sequence. A write that misses makes the object read the run again and decide from that row, so a run that finished before the intent landed keeps its result and the request answers `409`. A run that finishes after the intent landed is recorded as cancelled, or as timed out on the deadline route, wherever its leg runs: a leg's write that does not carry the intent keeps it. Until step 4 commits the cascade intent, a write the intent was not checked against removes it instead: one whose lifecycle records a disputed economic operation, after which a terminate answers `409` with `DISPUTED_SETTLEMENT` as it does when the dispute is stored first, and a run-deadline timeout either finds its check stale and returns the run's summary or, when the write restored the revision its check names, answers that same `409`, and one of the same revision that moved the deadline a run-deadline intent was recorded for, after which the sweep decides on the new deadline. The intent does not stop a leg on another instance, so such a run may have run every step, with its effects, the terminal record clears its `result`, and cleanup still settles an executing agent-schedule receipt as discarded. A leg run by an earlier flowsafe version, during a deploy or a rollback, still removes the intent, or leaves it beside a disputed economic operation or a moved deadline; at a lower revision than the stored lifecycle it drops its own resume's dispute and extended deadline, so the run can be recorded `cancelled` or `timed_out` with its `result` cleared and no dispute stored. A terminate or a run-deadline timeout run by an earlier version can still record its intent over a lifecycle it did not read. After repeated misses in a row, which over a snapshot SQLite can parse only a leg on another instance writing continuously causes, the request answers `503` because the run's row kept changing. The intent stays recorded: the leg keeps running, an approval resume of the run answers `409`, and a retry of the request completes the transition. Over a snapshot that an earlier version stored and SQLite cannot parse, the intent itself is written with `replaceSnapshot`, so a leg writing continuously, in the object or on another instance, makes every attempt miss: the request answers `503` with no intent recorded, the leg keeps running, and a retry lands once the leg stops writing. Storage whose capability has `replaceSnapshot` but not `patchRunLifecycle` writes the intent with `replaceSnapshot` as well, so a leg in the object that writes continuously can also keep it from landing: the request answers `503` and the leg keeps running. For runs without children, storage without the capability writes the intent and terminal record unconditionally.

A run that ends before cancellation applies keeps its result and the request returns `409` with `reason.code` set to `RUN_TERMINAL_CONFLICT`. After ownership release, the public router delegates replay authorization to the run object. A recorded replay principal receives the same terminal summary. A replay returns `404` immediately while the start leg is executing.

Terminate is also the operator primitive for a run that no leg drives: it transitions a `running` run, reading the run's snapshot as step 2 describes.

A run-level deadline uses the same intent and cascades `timed_out` once the sweep's revision and deadline match. The sweep dispatches up to eight transitions at a time and advances its cursors in scan order. The child-call budget for a pass is 6 minutes 15 seconds at the default limit of 100 runs, including up to 10 legacy candidates. The budget excludes storage, parent leg shutdown, and cleanup.

A run that ends on its own or through interrupted-leg settlement cascades `cancelled` after its terminal state is recorded. A descendant that already finished keeps its outcome. The parent's alarm can complete a committed intent and retries indeterminate children with backoff for 24 hours after they become indeterminate. Before retrying, it reads the parent and checks that the terminal state or committed intent still authorizes the cascade. After abandonment, those rows remain visible as `child-runs` work in drain inventory.

### Interrupted legs

An execution leg is a start, a resume, a suspension-deadline resume, or a restart from a committed pause. A leg runs inside a single Durable Object invocation, and the platform can end that invocation while a step is awaiting I/O: without a connected client, each pending operation keeps the object running for at most 15 minutes, and an alarm handler for at most 15 minutes. Mastra persists `running` when each step begins, so a leg that stops mid-step leaves a `running` row that nothing else will advance.

The run object records each leg it drives:

1. Before the engine runs, it arms a wake within the 60-second recovery cadence and writes a leg marker to its own storage.
2. While the leg runs, an in-memory frame records that this isolate is executing it, and every 30 seconds the runtime sets the run row's `updatedAt` in D1 without writing the snapshot.
3. When the leg returns a paused, suspended, or terminal run, the marker is removed. A leg that throws removes it only when an authoritative read shows a paused, suspended, or terminal run, because a cancelled invocation rejects the engine's promise mid-step.

The `updatedAt` touch is the evidence that a leg is still running. When a deploy or a partition replaces the object, the outgoing instance keeps executing an in-flight leg that does not touch the object's own storage, while new events, including the alarm, reach the new instance. The touch goes to D1 from whichever instance runs the leg. A Workers runtime update also replaces the object, but it gives in-flight requests at most 30 seconds, so it interrupts a leg that runs longer.

The touch also reads whether the row is settled. When another instance has terminated, timed out, interrupted or start-repaired the run, the touch leaves the row as it is and the runtime aborts the leg's Mastra run through `Run.abortController`: the engine starts no further step, and the step in flight sees its `abortSignal` aborted. On storage whose capability has `withStoredRun`, as `FencedWorkflowsStorageD1`'s has, the touch also aborts a leg whose run row is gone after the leg stored it, which retention removes after such a settlement. The leg then ends as a settled conflict: at its next write, which the [settled-row guard](#use-explicit-initial-admission-scopes) refuses over a settled row and the `withStoredRun` insert guard refuses over a removed one, or, when it writes nothing more, as its engine returns, whatever status Mastra reports for the aborted run. A leg therefore stops within about 30 seconds of the settlement, apart from a leg that an earlier flowsafe version runs (see the [settled-row guard](#use-explicit-initial-admission-scopes) description), a step in flight that does not pass its `abortSignal` to the calls it makes, and a step with `retries`: Mastra re-runs a step that throws after the abort, up to its `retries`, without checking the signal. A step with external effects should pass `abortSignal` to `fetch`, to tool calls and to client libraries that accept one, check `abortSignal.aborted` before each side effect, and throw `MastraNonRetryableError` (from `@mastra/core/error`) once it is aborted, so a retry does not repeat its effects. A call the abort cuts mid-flight may already have taken effect, and its abort error does not show whether it did. On a durable agent the abort also reaches the model call and the tool calls in flight; see [durable agents](durable-agents.md).

Each wake first handles a marker:

- A leg frame in this isolate means the leg is still executing as far as the isolate can tell. The wake re-arms the cadence and returns without waiting for the leg's lock.
- A leg frame older than two hours is reset with `ctx.abort()`. Such a frame belongs to an invocation that ended without settling the leg's promise, which still holds the object's locks, or to a leg whose client stayed connected for two hours. The interrupted alarm retries on a fresh instance.
- With no leg in this isolate, the wake reads authoritative state. An absent run, a suspended run, or a terminal run whose cleanup has completed clears the marker. Otherwise the run is settled only once its row has gone six minutes without a write. Six minutes exceeds the largest Workers CPU limit, the longest a busy step can delay a touch, so a live leg is settled only when its touches stop reaching D1. The settlement write is a compare-and-set against the row read silent: a touch or write that lands after that read makes it miss, and the next wake reads the run again.
- A settled run with a recorded cancellation or timeout intent, or a terminal transition whose cleanup is unfinished, completes that transition and its cleanup. If the row is at a pause boundary with a pause or restart in progress, the wake restores it to `paused`. Other non-pending runs become `failed` with `errorEnvelope.code: 'INTERRUPTED'`, their start reservation is settled, and their summary is broadcast. The pending initial row stays with start recovery, which repairs it as an unknown outcome.
- A marker that cannot be settled keeps the cadence for a day after its leg began, then is dropped with a log line.

Settling runs in every execution-fence state, because it ends work rather than starting it. Settling runs before start recovery in the same wake, so a stranded start reaches the journal duty as a terminal run.

Flowsafe never re-executes the interrupted step. The step may already have called external services, so re-running it could repeat those effects. An interruption is an ordinary failure: it releases no ownership and abandons no approval, and a disputed economic operation does not block it. Like any `failed` run, the record, including its economic projections, is purged after the retention horizon.

A step must finish within one invocation. Split long work into steps, and wait in a [timer suspension](#timer-suspensions) rather than in an in-memory polling loop. A deploy does not end an in-flight leg: the outgoing instance keeps running it, and the run settles only if that leg then stops. A Workers runtime update ends a leg still running 30 seconds after the update begins, and that run settles as interrupted.

Limits:

- Settlement needs the touch and the compare-and-set replacement (`touchRun` and `replaceSnapshot`), which the `FencedWorkflowsStorageD1` workflow domain of `createD1Storage()` provides. A run on other storage, including Mastra's own D1 workflow storage, is never settled automatically; terminate it.
- A live leg whose touches fail to reach D1 for six minutes, for example during a D1 outage, is settled while it runs. A later touch that reaches D1 aborts the leg (apart from a leg that an earlier flowsafe version runs, as above); otherwise the [settled-row guard](#use-explicit-initial-admission-scopes) refuses its next workflow write, which ends the leg there. A workflow whose `shouldPersistSnapshot` skips `running` has no write between steps, so until a touch reaches D1 that leg's steps keep running.
- A leg whose promise never settles while its isolate stays alive keeps touching its row, so it is not detected until its frame reaches two hours, and terminate waits on its lock until then or until the object is evicted.
- A leg run by a flowsafe version without the marker cannot be told apart from a live one; terminate such a run.

Legs that an in-process driver runs through a shared `RunnerRuntime`, and durable-agent legs, write no marker; they touch their run row like any other leg.

### Read stored run summaries

Stored summaries use the selected workflow's direct step records, without recursively merging child workflow rows. A nested `a` workflow's `b` step therefore cannot overwrite the payload or suspension timestamp of a direct `a.b` step. The same root-local projection applies to status, authoritative status, recovered execution outcomes and lifecycle completion summaries.

Detailed resume preparation still reads nested steps so the selected child's suspension timestamp and prior resume count reach grant derivation. Nested-workflow metadata and deadline refusals remain intact; the naming constraints below still apply to ambiguous approval paths. This read correction does not activate generation-bound admission or the private replay protocol.

### Fence execution during a deployment migration

The execution fence controls one physical deployment, which is also one tenant boundary. It is never scoped to an actor or run. Each admission reads the current row without memoization, and storage failures fail closed.

The four states apply this matrix:

| Entry family | `open` | `draining` | `migration-locked` | `proof-only` |
| --- | --- | --- | --- | --- |
| New run start | Admit | Refuse | Refuse | Admit only when `idempotencyKey` matches `proofKey` |
| Resume, approval decision, or delivery to an existing run | Admit | Admit | Refuse | Admit only for the bound `proofRunId` |
| Schedule or objective authoring and due-fire claims | Admit | Refuse | Refuse | Refuse |
| Background tasks: new enqueue | Admit | Admit | Refuse | Refuse |
| Background tasks: dispatch or stale re-drive | Admit | Admit | Refuse | Refuse |
| Notification dispatch, provider polling, and webhook ingress | Admit | Admit | Refuse | Refuse |

Fence-parked task rows are still swept for resume under the lock and simply re-park. This churn is self-limiting, and no task body executes.

Schedule pause and delete, objective clear, reads, termination, cancellation, and timeout remain available in every state because they remove work or observe state. During `draining`, signal wakes that would mint a run degrade to persistence, so the next deployment can deliver them. The fence never preempts compute already in flight. Drain first, prove the work inventory empty, and only then transition to `migration-locked`.

A refused request returns `503` with `reason.code: 'EXECUTION_FENCED'` and the current state. `proof-only` admits only proof-bound operations: webhook and poll ingress cannot identify the target run and remain blocked. The package enforces state names, compare-and-set (CAS), and proof-key requirements, while the host owns transition policy.

#### Draining a 0.31.0 runner

Read categories and classes from the deployed runner's `GET /admin/inventory` index. Require `class === 'work'` categories to have no blocking rows. Standing and informational categories can remain. A 0.31.0 runner returns `400 unknown inventory category` if queried for the later `expired-remote-steps`, `remote-step-holds`, `pending-remote-step-close-notices`, `undelivered-remote-step-close-notices` or `abandoned-start-reservations` categories.

For a 0.31.0 inventory, import `classifyLegacyDrainRow` from `@proofoftech/flowsafe/host-kit/maintenance-capability`. In each sweep, collect the run IDs from the second element of the `key` in every page of `runs`. Include every deployment whose storage prefix shares the database. Pass `{ runIds, coversEveryPrefix: true }` as `liveRuns` only when that sweep covers them all. Pass the observed version, category, entry, and current time in milliseconds to the classifier. Keep every `blocking` row in the drain proof.

The classifier can pass a pending or dispatched remote step, or a workflow step with a retained result, 15 minutes after its deadline if the run is absent from `liveRuns` and the detail shows no operation. It can also pass a `started` reservation 15 minutes after its last update if it has no run ID or its run is absent from that set. The reservation detail omits the start token and binding, so this is evidence of age and run liveness. Use the reservation verdict where starts use D1 and each prefix has a maintenance pass configured. Bound reservations outside D1 still require settlement by their owner.

Classify both complete sweeps at least 60 seconds apart in `draining`, then classify the re-sweep in `migration-locked`. Stop executors that post remote-step results before taking the post-lock sweep. The 0.31.0 `recordResult` checks neither the deadline nor the fence, so a consumed permit can still produce a retained result after the lock.

After promotion, run the replacement runner's reservation maintenance for each D1 prefix and enable its remote-step expiry duty for each journal. The expiry duty processes a bounded batch per pass. If you roll back, keep using the classifier with the 0.31.0 index. The v5 detail identifies `failed` steps settled as `deadline-expired` or `terminal-not-success` with no operation state, so they can pass even if 0.31.0 lists them as work. The v4 detail omits the outcome, and those rows block. Abandoned start reservations read as settled after rollback.

### Start a run idempotently

An idempotent start stores a caller-supplied `idempotencyKey` before execution and binds it to one server-minted run ID. Callers never supply a run ID. `POST /runs` continues to return `400` when its body contains `runId`; the key is the request handle, not the run identity.

The key is accepted by `POST /runs`, trusted `AgentThreadStartInput` calls, and the internal `streamUntilPersisted()` start. `RunRouterOptions`, `AgentThreadTopologyOptions`, and `StorageInitOptions` require `startIdempotency` wiring. Pass `'none'` only when the host has no reservation database; a keyed start on that host returns `IDEMPOTENT_START_UNSUPPORTED`.

Retries use these outcomes:

- A matching nonpending generation returns its observed result without executing again
- A modern-unbound `reserved` row with no snapshot can claim the same reserved run ID after the owning liveness probe confirms it is not live
- A live `reserved`, `started`, or abandoned row with no snapshot returns `IDEMPOTENT_START_PENDING` and `pendingSince`
- A non-live, unbound claim with no snapshot can reclaim its original run ID after five minutes or after maintenance abandons it
- A non-live `started` row with no snapshot that cannot be reclaimed returns `IDEMPOTENT_START_UNRESOLVABLE`
- A spent bound or legacy `terminal` row whose snapshot expired returns `IDEMPOTENT_START_ALREADY_SETTLED`

Bound reservations compare namespace, workflow, run and execution token before classifying a snapshot as pending or a result. A replacement generation never supplies a replay or liveness answer for the original one. Valid pending snapshots are nonreplayable. Legacy nonterminal reservations remain unresolved; legacy terminal reservations stay spent. An unbound alias can bind a result observed in one authoritative read even if that snapshot disappears afterward; it returns that original value.

`IDEMPOTENT_START_UNRESOLVABLE` is a point-in-time probe. A read can occur between the Worker-side claim and the run object learning that execution started, so re-probe before investigating or choosing a fresh key. For an agent start, [keep re-probing](durable-agents.md#use-the-lower-level-durable-wrapper) for at least seven minutes after its last activity. A replayed suspended start returns the persisted `RunSummary` without the start response's `approval` and `approvals` fields; read `GET /runs/:workflowId/:runId` to reconcile approval state.

An agent stream can remain registered while Core finishes cleanup after a refused start. During that interval, retrying a released key returns pending without claiming it again. An unreadable liveness response returns `503` and leaves the reservation unchanged; it does not establish that the run is absent.

Pass `{ signal }` as the sixth argument to `beginIdempotentStart` to cancel reservation admission. The workflow router uses the request signal, and trusted agent callers can pass `AgentThreadStartInput.signal`. When admission observes an abort, it releases any claim it acquired and returns `503` with `IDEMPOTENT_START_ABORTED`.

An unbound reservation expires five minutes after its last update. Maintenance marks expired unbound reservations `terminal` in `open` and `draining`. The reservation reading exposes that shape as `abandoned`. A later claim must match the current reservation timestamp, so an expired caller cannot bind a claim that another caller reclaimed.

The reservation remains valid for its retention horizon. Once a spent reservation is purged, the same key is fresh and can start another run. Keep the horizon at least as long as callers can retry.

### Child runs

A workflow step can use `childRuns().start()` from `@proofoftech/flowsafe/do-runner` to start another workflow in the same deployment. Use a stable key of up to 128 UTF-8 bytes within the parent run. A retry with the same key and input returns the original child, including when Mastra runs the step again after a resume. Changing the input, workflow, or version for that key returns `CHILD_KEY_CONFLICT`. Include the iteration identifier in the key when a loop or `foreach` needs a separate child for each iteration.

```typescript
const children = childRuns();
const { runId } = await children.start({
  workflowId: 'verify-order',
  version: 'v1',
  key: `verify-${orderId}`,
  inputData: { orderId },
});
const { status, result } = await children.result(`verify-${orderId}`);
```

`start()` returns the child run ID and whether the key already had a reservation. The child runs its first leg on its own object after acknowledging admission. If the acknowledgement takes more than 25 seconds, the parent receives a start-pending error and keeps the reservation for resolution. `result(key)` reads the child's current run summary, including its full persisted result when available.

Pass your Worker's workflow catalog and `beforeStart` policy to `createFlowsafeRunnerLifecycle()`. It applies the public start gates to the parent's registered owner using the role in its verified start receipt. A parent without a matching receipt cannot start children. Use `beforeStartChild`, which receives the parent run identity and owner principal, to return `false` for starts the host disallows. The receiving object checks any supplied version pin against `workflowVersion` and refuses an unavailable version. Omitting the pin uses the registered workflow.

`createFlowsafeRunnerLifecycle()` uses the Durable Object topology for the configured runner namespace. A custom runner can supply its own `childRunTopology(env)` and child start authorization. `ChildRunTopology` requires `cascadeTerminate` to forward a parent's cancellation or timeout to the child's run object. If a run has unfinished children and the capability is unavailable, terminate and deadline requests return `409 CHILD_CASCADE_UNAVAILABLE`.

Configure the default limits of four levels below the root and sixteen children per parent through `init()`'s `childRuns` option. If you supply a custom ownership store, implement `reservedOwner` so a parent can start children while its first leg still holds an ownership reservation.

The child inherits the parent's registered owner and the root's stored `runRequester`, if present. The host's `requestContextForRun` builds the child context for its own run ID and receives the parent in the start leg's `parent` field. You can pass application values in `requestContext`. Flowsafe refuses reserved keys and keeps the parent's context out of the child. A child inherits the parent's deadline at start unless it requests a shorter one. When a child resume supplies `deadlineMs`, Flowsafe caps the replacement at the parent's current deadline. A resume that omits `deadlineMs` keeps the child's stored deadline.

#### Await child outcomes

Pass the payload from `awaitChildren()` to a top-level step's `suspend()` function. Use the same keys you passed to `start()`. The wait accepts 1 to 16 keys and follows the [suspension deadline limits](#per-suspension-deadlines). Flowsafe fails the run with `INVALID_CHILD_AWAIT` if the step submits a malformed descriptor or an await that cannot arm a deadline, including inside a nested workflow.

```typescript
if (!resumeData) {
  return suspend(childRuns().awaitChildren(['verify', 'price'], {
    mode: 'all',
    timeoutMs: 30_000,
  }));
}
```

Use `all` to wait for every named child to finish, or `any` to wait for the next undelivered outcome. Both modes require at least one undelivered outcome for an early resume. A failed child counts as terminal. A child that finished before the step suspended can satisfy the wait immediately if Flowsafe has yet to deliver its outcome.

The resumed step receives `flowsafe.children` with `mode` and a cumulative `outcomes` map keyed by child key. To process children as they finish, use `any`, handle keys you have yet to process, and await the same keys again while children remain outstanding. A timeout resume also includes `flowsafe.suspensionTimeout` and carries the outcomes recorded when Flowsafe evaluates the wait.

An outcome whose result exceeds 16 KiB in JSON includes `resultOmitted: 'too-large'`. A result nested more than 256 levels includes `resultOmitted: 'too-deep'`. Both omissions carry the JSON size in `resultBytes`. Flowsafe truncates error messages at a code-point boundary within 4,096 UTF-16 code units. Call `childRuns().result(key)` from the resumed step to read the full result or error.

If the step declares suspend and resume schemas, let them preserve the Flowsafe payload and envelopes. If the resume schema rejects a child resume, Flowsafe fails the run with `CHILD_AWAIT_RESUME_FAILED`. Other resume failures back off within the suspension's attempt budget. A deployment fence that stays closed through the final attempt leaves the run suspended for an authorized resume or termination.

Custom approval bridges must skip steps marked `children` in `RunSummary.suspensionKinds`. As with timer and question waits, an authorized public `/resume` or a decision on an approval filed for the wait can end it without child outcomes.

A custom child topology can implement `notifyChildSettled` to wake the parent as soon as the child finishes. Flowsafe also checks the ledger when the parent suspends and when the await deadline alarm fires. Without a settlement wake, a child that finishes during the wait can go undelivered until that deadline. Before downgrading, let these waits finish or expire, or terminate the waiting runs.

## Durable state

### D1 snapshot

Mastra's `mastra_workflow_snapshot` row is authoritative for:

- run status;
- step state and results;
- suspend payload and selected step paths;
- timestamps;
- durable-agent message-list state where applicable.

Flowsafe does not maintain a parallel custom workflow state object.

### Execution fence and start reservations

`flowsafe_execution_fence` stores the deployment's singleton fence state, optional proof key, bound proof run, mutation epoch, sticky epoch requirement, and transition revision. The epoch identifies artifact authority; an explicit `advanceMutationEpoch: true` increments it once and enables the requirement in the same compare-and-set. Every newly applied administrative command increments the revision, including same-state and legacy commands. Ordinary lock, proof, and reopen commands preserve the epoch and requirement.

A missing pre-0.20 table or empty five-column legacy table reads as optional `open`, with epoch and revision zero. Initialization seeds only that legacy shape, then adds mutation and proof metadata columns in order. Interrupted additive upgrades resume without changing the state, proof fields, or timestamp. A missing row once any metadata column exists is unreadable, never implicitly open or refilled. Readers allow one bounded re-observation when an empty legacy row read races a concurrent schema upgrade. Deleting the whole table or restoring an old-format backup is indistinguishable from genuine legacy absence.

Store reads are uncached and require an authoritative database binding. Upgrade the deployment's writers and configure their trusted artifact epoch before activating the requirement. Runtime initial admission and D1 schedule authoring enforce the original caller epoch in their final SQL.

Schedule mutations compare the captured semantic fence frame and schema in the same transaction as their writes. Owned deletion independently guards its schedule, trigger and ownership changes; zero affected rows do not roll back a batch. Pausing and deleting retain their state policy while enforcing the active epoch. Guarded no-op observations preserve timestamps and reject stale callers. A resume compares the cron/timezone used to calculate its next fire, returning a conflict if that configuration changed.

The schedules subpath exposes `FENCED_SCHEDULE_STORAGE` for custom facades using the configured fence's original database object. The capability is required before activation because activation can race a waiting request. Direct context-free D1 calls remain compatible while the requirement is optional. Ordinary reads and admitted trigger settlement do not acquire an external authoring epoch. See [schedule integration](durable-agents.md#add-schedules) for caller and outcome contracts.

`recordProofRun(key, runId, admitted)` retains legacy metadata compatibility at the admitted epoch and revision. Two-argument calls work only while the requirement is optional, and neither form can overwrite or acknowledge a modern proof identity. Initial admission binds modern proof identity atomically. Replay nomination separately checks its original proof round and caller epoch against the current exact snapshot and bound reservation at the final SQL write. It preserves the administrative revision, receipt and existing nomination timestamp.

`flowsafe_start_idempotency` stores owner, target, server-minted run ID, reservation state, and timestamps. The claim from `reserved` to `started` is the cross-isolate serializer. Terminal run cleanup pairs snapshot and reservation retention so a spent key remains distinguishable from a fresh key until its configured horizon expires.

Reservation reads also return a `binding`: `legacy` for an unassociated old-format row, `unbound` for a modern row awaiting association, or `bound` with an execution identity. A bound identity has `tablePrefix`, `workflowId`, `runId`, and `startToken`. A null prefix explicitly asserts no D1 namespace; it differs from the empty string, which identifies the default D1 tables.

Schema upgrades preserve existing rows and add nullable binding columns. New reservations explicitly use the modern-unbound representation. An exact claimed row travels through protected host channels to Runtime; public bodies and application context cannot supply one.

`StartIdempotencyStore` provides these exact reservation operations:

| Method | Required observation and result |
| --- | --- |
| `claimReservation` | Claims an exact modern-unbound reserved row and returns this caller’s successful `RETURNING` observation, or undefined on a known miss |
| `releaseReservation` | Releases an exact modern-unbound started row; a lost write response remains unreadable without a reread |
| `associateReservation` | Binds an alias to an already-observed nonpending execution without reading its snapshot again; one readback may converge on that exact binding after a miss or lost response |
| `bindPreparedStart` | Binds a newly prepared execution to the exact started claim; only a lost response permits readback, which must preserve the original claim state and timestamps |
| `settleExecution` | Settles all aliases matching the complete physical execution, owner, logical target and thread, preserving neighboring generations and already-terminal timestamps |

Claim and release compare every observed field and strictly advance `updatedAt` using the captured clock or the previous stamp plus one. This optimistic concurrency control stamp is neither an execution generation nor a host correlation token. A stopped or backward clock can make `pendingSince` lead wall time; an exhausted nonadvancing stamp refuses before database access. Only a successful claim response establishes that caller’s claim, because simultaneous contenders can propose the same stamp.

Binding preserves both timestamps. Alias readback can accept later state changes, including terminal settlement, while prepared-start readback must preserve the exact original claim. Settlement uses one finite captured clock even when it precedes the previous timestamp. These operations require the current schema without creating or upgrading tables; settlement alone treats a genuinely absent table as empty. The old run-only `claim`, `release`, `settleRun` methods and `rollbackFencedStart` helper are removed. Use the exact observation APIs and let Runtime or the owning host perform locally evidenced rollback; a generic HTTP 409/503 cannot establish that nothing executed.

The fence can retain a complete D1 proof identity alongside `proofRunId`. Store readings expose it as `proofExecution`; admin JSON excludes that identity and its token. Adding its nullable columns preserves active epochs, revisions, receipts, proof fields, and timestamps.

Provisioning validates structural schema metadata; Runtime additionally validates proof identifiers and canonical prefixes. Provisioning does not repair corrupt identity or receipt bytes. Proof-only existing-work gates require the complete D1 namespace/workflow/run/generation tuple. They retain the admitted generation across preparation and policy waits, including a final active-run check before agent delivery. They do not make external effects transactional with fence state.

### Validate execution identity data

The `do-runner` and `host-kit` entry points export identity and mutation-epoch helpers. The normalizers copy and freeze validated data; they do not authenticate a caller or establish execution authority:

| Helper | Result |
| --- | --- |
| `normalizeRunExecutionIdentity` | Validates workflow/run/token fields and normalizes a string prefix to lowercase, preserving explicit null |
| `normalizeD1RunExecutionIdentity` | Requires a string D1 prefix, including the empty default prefix |
| `normalizeStartIdentity` | Validates the original principal and a workflow or agent target; agent targets require a thread |
| `normalizeStartExecutionIdentity` | Validates both identity shapes without inferring an owner or root/child relationship |
| `normalizeMutationEpoch` | Accepts undefined or a nonnegative safe-integer number without string coercion |
| `assertMutationEpoch` | Compares an already-observed fence reading to a supplied epoch; it does not make a later write atomic |

Invalid identity or epoch input throws the corresponding `INVALID_EXECUTION_IDENTITY` or `INVALID_MUTATION_EPOCH` error with status 400. An active epoch mismatch throws `MUTATION_EPOCH_MISMATCH` with status 409 and a `missing`, `stale`, or `future` classification. Malformed reading metadata remains `EXECUTION_FENCE_UNREADABLE` with status 503.

`MUTATION_EPOCH_HEADER`, `mutationEpochFromHeader`, and `stampMutationEpoch` encode canonical decimal epochs for a trusted internal channel. Authenticate that channel before interpreting its header. Host composition now forwards the captured epoch through the protected internal header and trusted agent bridge. This transport does not enforce the current epoch at a write; activation still requires final-write support from every writer.

`createFlowsafeWorker()` accepts a numeric `mutationEpoch` or a synchronous environment callback. It captures the configuration source at construction and evaluates the callback once at fetch entry, before deployment checks, authentication, or body reads. Resolver and principal-context constructors accept a scalar epoch. Public requests cannot supply the protected header or start-authority fields in JSON.

Workflow and agent starts retain the original actor, principal, epoch and selectors across body, policy and ownership waits. Context snapshots preserve declared host methods on their original receiver, including class-backed methods. Both Durable Object shells capture header strings before asynchronous deployment verification and interpret only those captured strings afterward.

`RunnerRuntime.start()` captures the trusted epoch, original logical identity, agent mode, prepared callback, exact winning claim and resource-owner guard before waits. New starts write v2 with an independently generated execution token. Resumes preserve that token and original identity/epoch/mode while assigning a new current-leg token. Managed hosts supply real awaited preparation callbacks; direct callers may omit one. Before a modern start or resume resolves, Runtime requires the expected generation/current leg and a nonpending durable result from its captured storage source. `RUN_START_PENDING` is a fixed status 503 refusal; it supplies no rollback authority.

Economic-operation lists must contain an entry at every index. Start, resume and shared lifecycle parsing reject sparse lists with the existing lifecycle-format error instead of persisting null placeholders or silently dropping operations. Valid dense lists retain their existing validation and settlement behavior.

### Use explicit initial-admission scopes

`createD1Storage()` composes `FencedWorkflowsStorageD1` as its default workflow domain. Explicit custom or disabled workflow domains retain precedence. The serialized background workflow domain extends the same class and retains its existing per-run update lock.

Outside an explicit admission scope, a binding with transactional `batch()` persists through one conditional upsert that writes the same columns as the pinned D1 adapter. It reads nothing first and does not wrap a storage failure in `MastraError`, and it adds a settled-row guard. A stored row is settled when its run lifecycle records a terminal transition, an interruption, a start-recovery repair, or a write refused as state that cannot be stored. A write over a settled row lands only when it advances the lifecycle revision and carries those records unchanged; any other write throws `RunSettledConflictError`, which the run routes answer with 409. A write whose run provenance names another start than the stored row's, by its start token, throws `RunSettledConflictError` too, settled row or not, so a leg of an earlier run cannot write over a later run started under the same id; a write or a stored row that carries no start token is not refused for it. A leg still running on an outgoing instance therefore cannot overwrite a terminate, a timeout, an interruption or a start repair; its next touch aborts it and its next write is refused. The runtime runs a leg's workflow writes inside the capability's `withStoredRun`, where the upsert never inserts the row of a run whose leg already stored it, so once retention has removed the settled row the leg's next write throws `RunSettledConflictError` instead of storing the run again as unsettled. The `withStoredRun` scope is keyed by run address, workflow id and run id, so it guards only the leg's own run. Writes of any other run address are outside its guard: a nested workflow a step runs, which Mastra stores under the parent's run id and its own workflow id, and another run a step drives directly through Mastra rather than through `RunnerRuntime`. A run a step starts through the runtime gets its own scope. A write over a row that is not settled keeps the stored run lifecycle when its own lifecycle has a lower revision or none, and keeps the stored cancellation or timeout intent when its lifecycle has the same revision without one, so a leg's write serialized before a recorded intent cannot remove it unless an earlier flowsafe version runs that leg. The exceptions are the writes the intent was not checked against, described under Terminate: one that records a disputed economic operation, and one of the same revision that moved a run-deadline intent's deadline. A stored snapshot SQLite cannot parse, for example one nested past its JSON depth limit, fails the guard in SQL; the storage then reads that row, evaluates the same rule on the run lifecycle it parses from it, and writes an admitted snapshot with a compare-and-set against that row. Stored bytes that are not JSON hold no settlement and are written over. The upsert refuses a snapshot SQLite cannot parse with `RunStateNotStorableError` unless the stored row is already one, so only rows written by an earlier version, or by an older instance during a deploy, take that path. When a leg's write is refused this way, the runtime records the run as `failed` at once, with `errorEnvelope.code` `RUN_STATE_NOT_STORABLE`, over the last state it stored, and aborts the leg. Legs run by a flowsafe version without the guard still overwrite, during an upgrade, a rollback or a mixed-version deploy; so do legs run by an earlier version with the guard over a stored snapshot SQLite cannot parse, and their touch reports such a run live, so it does not abort them. A leg run by a version earlier than 0.25.0 is not aborted whatever its snapshot, because its touch reports no settlement. A guarded leg also overwrites a start repair made by a version that does not stamp it, such as a 0.24.x thread object after a rollback, because an unstamped repair records no settling marker. Standalone client and REST configurations delegate persistence to the adapter and have no guard. The capability's `replaceSnapshot`, which settlement uses, is an exact-row compare-and-set outside the guard. It refuses a replacement SQLite cannot parse over a row SQLite can parse with `RunStateNotStorableError`.

Advanced trusted integrations can obtain `FENCED_WORKFLOW_STORAGE` from the actual workflow domain. The capability exists only for a selected raw binding with transactional `batch()` support; standalone client and REST configurations retain ordinary adapter behavior without that capability. Fence and participating reservation stores must hold that exact binding. The capability reports its actual lowercase table prefix, with the empty string identifying the default namespace.

Runtime derives physical execution identity and a root-local summary from one stored v2 observation. It captures the registered workflow's actual storage source before reading; D1 results retain exact raw bytes, while custom storage results explicitly have no D1 namespace. Raw pending state remains initial regardless of lifecycle metadata or an admission stamp. Protected replay validates the actual workflow or agent wrapper's logical selectors and projects its public value from that same observation. Internal identity, raw rows and journals are not included in public responses.

| Runtime configuration | Admission and interrupted-start behavior |
| --- | --- |
| Configured fence | Require the actual capable D1 domain, matching database bindings and a positive initial-write witness; owning recovery may use exact initial-row repair |
| Capable D1 without a fence | Keep the actual string namespace and ordinary persistence options; bind a keyed prepared identity before creation, retaining uncertain outcomes |
| Custom storage without the capability or a fence | Use explicit null namespace and the same conservative prepared binding; missing or pending state supplies no initial-repair or rollback proof |

The fenced Runtime calls `withInitialAdmission(admission, () => workflow.createRun(...))` around initial Core creation only. Advanced trusted callers use the same boundary with a server-generated generation token, original caller epoch/proof observation and coherent v2 context. A keyed call requires its own successful modern-unbound started claim. Both callbacks are invoked as plain functions; use a closure or bound function when you need a receiver.

The initial conditional INSERT checks the captured fence schema, singleton and typed semantic frame, then atomically chains its winning reservation and proof bindings. A positive exact witness permits the caller to invoke the returned Run’s `start()` after the scope ends. A fence change after that commit does not revoke the admission. Suppressed pending persistence, a cached/existing Run, or another domain’s write does not supply that witness.

Admission stamps `initialAdmission: true` into the stored provenance. Ordinary updates can preserve that stamp while changing the row’s bytes or status. The marker alone proves neither an unchanged initial row, lack of progress, nor absence of effects. Recovery checks the full authoritative row and its execution identity.

The same capability exposes `terminalizeInitialAdmission({ expected, execution, attemptToken, nowMs, markOutcomeUnknown })` for explicit repair of an already-admitted initial row. It accepts the exact raw observation and generation/correlation tokens, not a caller-selected status or replacement snapshot. An eligible row is pending, admission-stamped, and still has the strict initial control and provenance fields. Legacy observations and valid but ineligible rows return an input error; malformed consumed snapshot or owned metadata returns `EXECUTION_FENCE_UNREADABLE`.

Before repair, the trusted owning host must establish exclusive quiescence for the exact attempt: no active execution can resume or write. Possessing a raw D1 binding and matching tokens does not prove inactivity. Neither the conditional update nor the background domain’s local queue establishes distributed quiescence.

Without a recorded cancellation or timeout intent, repair writes a fixed `StartOutcomeUnknown` failure: effects may have occurred, and the run must not be automatically re-executed. A stored intent supplies its own disposition and replay principals. Repair preserves economic metadata, refuses forced termination during a dispute, and returns any required terminal cleanup without performing it. Both outcomes clear active/suspension fields and remove the admission stamp from the replacement only. With `markOutcomeUnknown: true`, a repair without an intent also stamps the lifecycle's `startOutcomeUnknownAt`, so the settled-row guard refuses the stopped start leg's later writes; the run's summary does not change.

A `DurableObjectRunner` stamps its repairs on storage with `touchRun`. When the start route's own leg unwound in the object, it repairs at once. From its wake or another request, it repairs only once the row has gone six minutes without a write, because the start leg touches its row while it runs, so a start that stopped reads `StartOutcomeUnknown` about six to seven minutes later. The agent thread host applies the same rule to a pending agent start, and [Durable agents](durable-agents.md#use-the-lower-level-durable-wrapper) describes what the wait blocks. A capability without `touchRun` keeps no such evidence: its repair runs at once and is not stamped.

The write compares all six original raw-row fields in one UPDATE and joins the serialized background domain’s existing per-run queue. An exact result is `terminalized`; one readback can establish `already-terminalized` or same-generation, known nonpending `progressed` state. A pending readback is never progress, even without the stamp.

A known conditional miss can return `conflict`; an uncertain write remains unreadable unless exact replacement or progress is observed. Malformed returned data does not trigger recovery. This operation supplies no no-insert evidence and runs neither an engine nor cleanup. Runtime projects the returned row directly, then strictly settles its terminal execution before handing required cleanup to the owning host.

Lifecycle revisions and resume ordinals remain readable at `Number.MAX_SAFE_INTEGER`, but an operation that would increment an exhausted counter refuses before persistence or execution. Existing no-increment paths keep their behavior. Legacy provenance remains explicitly readable/resumable under its compatibility rules; it never acquires a manufactured v2 generation.

Normal hosts also validate v1 and absent-provenance observations from the actual selected storage source. With no recovery journal, a known raw terminal outcome and unchanged canonical owner, record and binding permit ordinary lifecycle completion and record cleanup. Legacy requester metadata may change during an authorized resume; it does not replace the saved run-record principal or actual resource owner. Legacy cleanup cannot infer a generation or change a start reservation. Termination and completion retain their existing lifecycle compare-and-swap writes.

A validated all-zero batch changes no participant. `isDefinitiveInitialAdmissionRefusal(error, execution)` recognizes only package-owned, in-process evidence for that exact execution, including bounded cause wrappers. It never authorizes deleting a durable snapshot. A thrown batch converges only on matching raw bytes and every required binding; malformed returned results and uncertain readbacks cannot grant a witness.

`readSnapshot()` returns an immutable observation of the six stored fields without Core cache fallback or timestamp conversion. Both managed hosts persist v2 `preparing`, `prepared` or `prepared-unfenced` journals at their existing recovery keys. They retain the original keyed claim and actual source owner, which may differ from the initiating principal. Preparation response loss converges only on the exact durable phase/identity. V1 journals stay unresolved.

Recovery requires awaited owning quiescence equal to true and exact journal/frame matching. A new Runtime's empty map proves no inactivity. Cold agent alarms reconstruct the actual registered wrapper from a principal-free instance scope before reading a workflow; the alarm passes its captured verified deployment tag. Runtime checks the host's expected target and agent mode against the same row it recovers, including any returned repair observation.

A workflow journal must match its named Durable Object before recovery can use that object's quiescence. Agent recovery rechecks the complete journal after the authoritative read and before rolling back H-owned reservations. Both hosts require a keyed journal's configured reservation store before bookkeeping, even when its selected outcome is nonterminal.

Strict terminal reservation settlement precedes managed approval, dispatch, owner and completion cleanup, with exact journal clearing last. Failures retain the journal and watchdog. A missing snapshot after fenced preparation also retains the journal and agent record/binding, preventing an unkeyed same-ID retry from executing again. Before either host commits a start's ownership claim, its journal records that the host read the start's outcome from the run's row; a snapshot missing after that read is a run that ended and that retention removed, so recovery clears the journal, deletes the agent record and releases an unthreaded run's thread and resource claims instead of retaining them. Only an actual local, matching zero-insert receipt with an unwound owning frame and an absent row permits complete rollback. Prepared-unfenced absence/pending never enters initial repair or unspends a bound key. Final schedule enforcement and deployment-wide acceptance remain required before enabling artifact epochs across the deployment.

### Continue a retained workflow result

A trusted host can resume a workflow suspension from a verified remote result. Pass a `verifyWorkflowCompletion` callback to `RemoteStepJournal` to verify the executor’s completion evidence, and mount `createWorkflowRemoteStepPreRoute` from `@proofoftech/flowsafe/agent-host` on the private state Worker. The route uses the existing private administrative credential and the run’s stored initiating principal. An ordinary actor bearer cannot invoke it.

The completion verifier must establish that the exact remote invocation has no remaining authority to change protected workflow or business resources. This includes resources covered by deployment drain. Accept authenticated evidence of stopped execution with its admitted effects settled, or trusted host evidence of permanent effect closure. Physical isolate termination is not required for permanent effect closure; a completed response alone establishes neither category.

For permanent effect closure, bind the evidence to the exact invocation, immutable retained result and enforced executor profile and identity. The profile must prevent authority from being introduced or reactivated for that invocation’s lifetime, including through deployment changes or retained state. Previously admitted effects must have settled or be unable to commit. A configuration read, empty capability list, expired permit, canceled request or best-effort stop request does not establish this guarantee. An executor that can still cause host effects requires verified settlement and cessation of that authority before acceptance.

The host must document the protected resource domain and residual private computation, cache, logs and resource charges. Residual data is untrusted: it cannot serve as a permission, receipt or completion proof. Future use of that data requires fresh host authorization and validation; it cannot reactivate the earlier invocation’s authority. Resource accounting and cleanup obligations remain separate. Do not interpret completion as proof that computation stopped, charges ended or executor resources are absent.

`executorQuiescentAt` records when the host accepted completion evidence, not a provider termination time. The evidence must remain valid for exact result replay and after cutover. Excluding a settled invocation from remote-step drain inventory requires no latent host effects from that invocation; it does not discharge residual executor resource obligations. These requirements leave owning-runner recovery and host-side effect receipt requirements unchanged. See the [remote executor trust boundary](security-threat-model.md#remote-executor-to-workflow-host).

Override `DurableObjectRunner.workflowRemoteSteps(env, runtime)` to construct and initialize the journal against the supplied runtime and that deployment’s D1 database and execution fence. Return the initialized journal. The default hook disables continuation; the host must opt in. Register the trusted workflow through the normal runtime registry, and use a top-level step ID without dots for the remote suspension.

After the private result operation retains verified bytes, call `POST /_flowsafe/workflow-remote-step/resume` with `{"invocationId":"your_invocation_id"}`. The owning RunDO checks stored start authority, current ownership, suspension and fence before admitting the continuation. It passes a `WorkflowRemoteStepResumeData` envelope under `WORKFLOW_REMOTE_STEP_RESULT_KEY` to the step’s `resumeData`. Both exports are available from `@proofoftech/flowsafe/do-runner`. The trusted workflow parses the retained `resultJson` and validates its application result schema. Result data cannot authorize further effects or supply execution identity.

Ordinary `/resume` refuses the reserved envelope. A successful private resume returns `{kind:'applied', invocationId, summary}`. A later call returns `{kind:'already-applied', invocationId}` without executing again, including after terminal ownership cleanup when retained start authority still verifies. A present conflicting owner refuses the request.

The resume lease permits one engine admission. If a process stops after admission without a matching persisted outcome witness, the invocation stays `resuming` and remains in drain inventory until its lease has expired and its run has ended. It then settles by what the run’s snapshot shows about its result, as described below. Neither an expired lease, a fresh isolate nor an unchanged suspension authorizes replay. The private route returns an error while the invocation is unresolved. General automatic Mastra continuation recovery is unsupported.

The snapshot keeps the last resume data of each step. A `resuming` invocation whose lease has expired and whose run has ended settles by that evidence, not by the run’s status:

| Evidence in the ended run’s snapshot | Record |
| --- | --- |
| The step’s resume data names this invocation | `settled` with `applied`, also when the run ended without success |
| The step never left the suspension that the invocation belongs to | `failed` with `terminal-not-success` |
| The step’s own suspension deadline was the next resume of that suspension | `failed` with `terminal-not-success`, also when the run succeeded |
| Anything else | None: the invocation stays `resuming` |

`applied` means that the engine started the step with the result. It does not mean that the step completed. `terminal-not-success` on a `resuming` invocation means that the run’s stored state never took the result. A workflow whose `shouldPersistSnapshot` filters out running snapshots does not store the start of a step, so a step that was interrupted with the result can also appear never to have left its suspension.

An invocation stays `resuming`, and stays in the `remote-steps` drain inventory, when the evidence is missing or can be read either way:

- The step was resumed again, or a loop started it again, after this result could have been applied. The later execution replaces the earlier resume data.
- An ordinary `/resume` continued the step, or the step’s `resumeSchema` drops the invocation id. The two look the same in the snapshot. Keep `invocationId` in the schema for the reserved envelope.
- The engine canceled the step before it executed.
- The run’s snapshot is gone, or belongs to another start of the same run id.

While the run is open, terminate it so that the invocation can settle. After the run has ended, the snapshot no longer changes and nothing in Flowsafe clears an undecided invocation.

If the object survives the resume, it records the outcome from the resumed leg instead: `applied` when the run succeeded or suspended again, and `terminal-not-success` when the run ended without success in that leg, even if the step took the result.

After termination or timeout cleanup, including cleanup during recovery, and when recovery finds that a run ended with an interrupted leg, the Durable Object calls the reader’s optional `settleClosedRunInvocations` hook. A hook failure leaves the run closed. The `remoteStepExpiry` duty can settle invocations without a result once their deadlines elapse. It can settle a retained workflow result as soon as the run is terminal or its snapshot is absent, preserving the result for audit. The duty also settles each `resuming` workflow invocation whose lease has expired, whose run is terminal and whose evidence decides the outcome, including those left by an earlier version. A lease that has not expired belongs to a resume that can still record its own outcome, so the invocation waits for a later pass.

#### Notify the host when an invocation closes

A host that keeps its own record of remote work can receive each settlement. Override `workflowRemoteStepHost` on the runner and return an object with `notifyClosed(notice, signal)`. Pass the same object as `host` to `createRemoteStepExpirySweep`. A host without the callback stores no notice, creates no notice table and arms no extra alarm.

Closing a run proceeds in this order:

1. The terminal state commits.
2. The Durable Object arms its alarm and stores a delivery record, then cleanup completes. A child wait that fails has no cleanup step, so its record is stored before the terminal state commits.
3. The journal settles the run’s open invocations and stores one notice row for each, in one D1 transaction.
4. The alarm repeats step 3, which covers a settlement that never ran, then calls `notifyClosed`.
5. When the callback resolves, the acknowledgement deletes the rows.

The terminate or deadline request never waits for the callback. If the object stops or a response is lost, recovery depends on the last step that committed:

| Lost after | Result |
| --- | --- |
| Terminal commit, before the delivery record is stored | Nothing retries until the terminate or deadline request is repeated. The repeat completes cleanup, stores the record and settles the invocations. |
| Delivery record, before cleanup commits | The alarm keeps the record and retries for up to 24 hours. It settles the invocations and delivers the notice once cleanup commits, which can take a repeat of the request. |
| Cleanup | The alarm settles the invocations and delivers the notice. |
| Settlement transaction | The rows are stored, so the alarm delivers them with the original prior status. |
| Callback accepted by the host | The alarm delivers the same notice again. |
| Acknowledgement | If the rows were deleted, nothing is delivered again. Otherwise the alarm delivers the same notice again. |

Delivery is at least once. Make the callback idempotent on `invocationId` and `writeGeneration`, and keep those keys for at least `REMOTE_STEP_CLOSE_NOTICE_WINDOW_MS`, which is 24 hours. The run’s Durable Object holds its operation lock during the call, so the callback must not wait for a request to the same run. The call is abandoned after 25 seconds and retried with a delay that starts at one minute and grows to eight.

The expiry sweep also stores a notice with each settlement it commits, then delivers pending notices. A run that ends through its own leg, by success or failure, does not settle its invocations from the Durable Object, so the sweep is what reports them. A run that recovery finds ended after its leg was interrupted settles them from the Durable Object. The sweep’s notice arrives after the invocation’s own deadline plus up to one `remoteStepExpiryIntervalMs`; a retained workflow result needs only the next sweep, and a `resuming` one the first sweep after its lease expires. A `resuming` invocation that settles as `applied`, or stays `resuming`, produces no notice. Without a configured sweep, those invocations produce no notice. The sweep and the alarm can both deliver one notice.

`runStatus` is the run’s status at settlement. It is nonterminal when an invocation passed its own deadline in a run that is still open, and absent when the run’s snapshot is gone. `permitConsumed` states whether an executor may have run the effect.

Retries stop 24 hours after the settlement. The row then stays in D1 and moves from `pending-remote-step-close-notices` to `undelivered-remote-step-close-notices` in the drain inventory. A Durable Object that gives up logs `remote-step-close-notice-abandoned`. Rows past that age are left out of later notices for the same run.

No notice is delivered while the execution fence refuses settlement. The Durable Object keeps retrying for as long as the refusal lasts, with the same growing delay. The refusal does not extend the 24 hours for a row already stored.

An invocation with an unresolved notification operation is not settled by either path and produces no notice.

### Control a workflow remote step from the host

A host that runs its own executors can replace a dispatch whose executor it has lost, hold one invocation, and keep a cancelled or expired run open until it has settled the remote work. All three are for workflow invocations; an agent invocation answers `404`.

A host that sets none of these options needs no extra step when it upgrades. The journal schema version does not change. A journal creates `flowsafe_remote_step_epochs`, `flowsafe_remote_step_holds` and the trigger that protects held invocations when it initializes, or on first use if the host initializes only at provisioning. On a host that overrides `workflowRemoteSteps`, an ordinary resume and a due suspension deadline first read the stored run. If that run is suspended on a workflow remote step, they also need the hook to succeed.

In this section, an invocation is **in custody** when an executor consumed a permit for it, in any dispatch epoch, and it has neither a recorded result nor a settlement.

The private route `/_flowsafe/workflow-remote-step/` accepts these operations as `POST` requests with exactly the listed fields:

| Operation | Body | Answer |
| --- | --- | --- |
| `ticket` | `invocationId`, `lifetimeMs`, optional `dispatchEpoch` | The dispatch ticket |
| `fence` | `invocationId`, `dispatchEpoch`, `permitGeneration`, `fenceDigest` | `kind` (`fenced` or `replay`) and the fenced epoch |
| `epochs` | `invocationId` | `{ current, permitGeneration, fenced }` |
| `hold` | `invocationId`, `permitGeneration`, `holdDigest` | `{ kind, hold }`, where `kind` is `held` or `replay` |
| `resolve-hold` | `invocationId`, `permitGeneration`, `outcome`, `digest` | `{ kind, hold }`, where `kind` is `resolved` or `replay` |
| `read-hold` | `invocationId`, `permitGeneration` | `{ hold }`, `null` when that generation has no hold |
| `settle-close` | `invocationId`, `digest`, `invocations` | `{ kind, status, settlementDigest }`, where `kind` is `committed` or `replay` |

Every digest is a SHA-256 value in 64 lowercase hexadecimal characters. It names the host’s own evidence: Flowsafe stores and compares it and does not verify what it stands for. A body can have 64 KB, and a `settle-close` body 1 MB.

`fence`, `epochs`, `hold`, `resolve-hold` and `read-hold` still work after the run has ended and released its ownership, because an executor can outlive its run. The private administrative credential and the invocation’s stored principal then authorize the request. `ticket`, `consume` and `result` require the run’s ownership. A `settle-close` request can be repeated after the release by the principal that started the run.

#### Dispatch an invocation again

Set `maxDispatchEpochs` to `2` or `3` on `RemoteStepJournal` to allow more than one dispatch of an invocation. The default is `1`. A dispatch epoch counts dispatches and is separate from the deployment’s mutation epoch. A permit that expires unconsumed is reissued in the same epoch with a higher `permitGeneration`.

1. Call `fenceDispatchEpoch` with the current epoch and generation once the executor is lost. The permit must have been consumed and no result recorded.
2. Call `issuePermit(invocationId, lifetimeMs, { dispatchEpoch })` with the next epoch. A call that omits `dispatchEpoch` asks for the current epoch and never starts another one.

A fence does not stop the executor and does not refuse its result. A result from any consumed epoch is accepted until one result is recorded or the invocation settles; the first result wins. If the earlier epoch’s result arrives before the next permit is consumed, that permit can no longer be consumed. The executor must therefore deduplicate the effect by `invocationId` across epochs. `verifyWorkflowCompletion` receives the `dispatchEpoch` and `permitGeneration` of the presented permit.

#### Hold one invocation

`holdInvocation({ invocationId, permitGeneration, holdDigest })` stops dispatch, resume, expiry and close settlement of one invocation. It needs no option. The journal still records a result for a held invocation, and the host can still fence its dispatch epoch. A retained result is not resumed until the hold is resolved.

`resolveHold` ends the hold with one outcome:

- `finalize` releases the invocation, which waits for its result or resumes with the retained one.
- `expire-no-effect` and `expire-settled-effect` settle it as `deadline-expired`.
- `cancel` settles it as `terminal-not-success`.

If a result was recorded, `hold.resultRecorded` is `true` in the answers of `holdInvocation`, `resolveHold` and `readHold`. While the run can still use that result, which is whenever `finalize` is accepted, a settling outcome answers `REMOTE_STEP_RESULT_RETAINED`. Use `finalize` to release the result to the run. Once `finalize` is refused, a settling outcome discards the result, and `resultRecorded` tells you that it did.

The stored hold keeps the exact outcome and digest. The outcomes a host can use depend on the run. In this table, a closing run has an accepted cancellation or expiry and has not ended. Its invocation is expired if `deadlineAt` is at or before the time the cancellation was accepted.

| Run state | `finalize` | `expire-no-effect`, `expire-settled-effect` | `cancel` |
| --- | --- | --- | --- |
| Open, before the invocation’s deadline | Accepted | Accepted without a recorded result, otherwise `REMOTE_STEP_RESULT_RETAINED` | Accepted without a recorded result, otherwise `REMOTE_STEP_RESULT_RETAINED` |
| Open, at or after the invocation’s deadline | `REMOTE_STEP_FINALIZE_UNAVAILABLE` | Accepted | `REMOTE_STEP_CANCEL_EXPIRED` |
| Closing as `cancelled`, invocation not expired | `REMOTE_STEP_FINALIZE_UNAVAILABLE` | Accepted | Accepted |
| Closing as `cancelled`, invocation expired | `REMOTE_STEP_FINALIZE_UNAVAILABLE` | Accepted | `REMOTE_STEP_CANCEL_EXPIRED` |
| Closing as `timed_out` | `REMOTE_STEP_FINALIZE_UNAVAILABLE` | Accepted | `REMOTE_STEP_CANCEL_EXPIRED` |
| Ended | `REMOTE_STEP_FINALIZE_UNAVAILABLE` | Accepted | Accepted if the invocation’s deadline is later than the recorded end of a `cancelled` run. Refused for a `timed_out` run. For any other ended run, or a run whose snapshot is gone, the deadline is compared with the current time. |

One generation can have one hold. After `finalize`, the same hold accepts one settling outcome if the invocation is still in custody and `finalize` would be refused. Before that point, or if the outcome differs from a recorded close settlement, it answers `REMOTE_STEP_HOLD_CONFLICT`.

Resolving a hold does not wake the run’s Durable Object. A step whose suspension deadline came due during the hold resumes when the object next checks it, up to 15 minutes later.

#### Settle a closing run from the host

With host-held close, a run of a covered workflow does not become `cancelled` or `timed_out` while one of its invocations is in custody or held. The host settles the listed invocations, and the run then ends with the digest of that settlement. There is no time limit: only the host can release the run.

Two settings turn it on, and both are required:

| `hostHeldClose` on the journal covers the workflow | `notifyClosePending` on `workflowRemoteStepHost` | Result |
| --- | --- | --- |
| Yes | Yes | The run waits for the host |
| Yes | No | The run closes at once. Its invocations in custody stay open and appear in [`awaitingHost`](#settle-invocations-reported-in-awaitinghost). |
| No, but it covers another workflow | Yes | The run closes at once and its invocations are settled with it |
| No, it is not set | Yes | Terminate and deadline requests answer `503` and store nothing |
| No | No | The run closes at once and its invocations are settled with it |

If `workflowRemoteStepHost` or `workflowRemoteSteps` throws, terminate and deadline requests answer `503` only for a run in which a step has suspended on a workflow remote step. Any other run ends as usual. If a run first reaches such a step while the request is in progress, the request also answers `503`, the cancellation stays stored, and the alarm finishes the close when the hooks work again.

`notifyClosed` alone does not turn it on. `hostHeldClose` requires `verifyWorkflowCompletion`. The run object needs Durable Object alarms and the storage that `createD1Storage()` composes.

`hostHeldClose` has two forms:

- `true` covers every workflow in the database.
- `{ workflowIds: ['your-workflow-id'] }` covers the listed workflows. The list must have at least one id, without duplicates.

A run of a workflow outside the list behaves as if `hostHeldClose` were not set. That includes a run with a held invocation: the run ends at once, and the invocation stays held until you resolve it.

The setting is stored in the database: the ids are rows of `flowsafe_remote_step_held_workflows`, with `*` for `true`, and the trigger `flowsafe_remote_step_custody` on the shared invocation table reads them. The stored list is the union of what every journal was built with, and it applies to every journal, including one built without the option. A journal adds ids and never removes one. To cover fewer workflows, [turn host-held close off](#turn-host-held-close-off), then on again with the shorter list.

Every deployment that shares the database must be able to settle its own invocations. Turn it on in this order:

1. Deploy a version that supports it to every Worker that writes the database, and replace every running instance. Set neither option.
2. Set both options in one deployment. Give `hostHeldClose` to every `RemoteStepJournal`, including the one the expiry sweep uses.
3. Replace every running instance again. A journal built without the option that read the schema before the trigger existed can still record a result on a closing run until it is initialized again or replaced.
4. Settle the invocations that were in custody when you turned it on. Those in a run that closes later are part of its settlement; the expiry sweep reports the others.

A close then proceeds in this order:

1. The Durable Object arms its alarm and stores the cancellation or expiry. From here no permit can be consumed, and a new result answers `REMOTE_STEP_RUN_CLOSING`. A repeat of a recorded result still replays.
2. It reads the run’s invocations. If none is in custody or held, the run ends as usual. A retained result does not hold the run open unless the host holds that invocation.
3. Otherwise it stores the list and answers `202` with a summary that has `closePending`. The run stays `suspended`, or `waiting` if a running leg was aborted, and remains under `runs` in the drain inventory. Its children are cancelled when it ends, not before.
4. The alarm calls `notifyClosePending(notice, signal)` about one second later and repeats the call until the host settles the close. The delay between calls starts at one minute and grows to 15.
5. The host stops its executors and sends `settle-close`. The run ends, its children are cancelled and cleanup runs. The summary then has `closeSettlementDigest`, and so does a `notifyClosed` notice for the run.

The composed Worker’s public terminate route returns the summary of step 3 with status `202` as well. Repeating terminate returns the same pending close. Once the close completes, a status poll answers `404`, and repeating terminate as the same principal returns the final result.

The callback runs outside the object’s operation lock, so it can settle the close before it resolves. The call is abandoned after 25 seconds. Delivery is at least once: make the callback idempotent on `runId`, `revision` and, when present, `stepDeadlineAt`.

A notice with `stepDeadlineAt` is not about a close. That step’s suspension deadline is due while its invocation is in custody or held, and Flowsafe does not resume the step. Hold the invocation if it is not held, then resolve it. An ordinary resume of such a step answers `REMOTE_STEP_HELD`.

A cancellation accepted at or after the run’s deadline ends the run as `timed_out` when the host holds closes of its workflow. Without host-held close it ends as `cancelled`. A cancellation accepted earlier stays `cancelled`, even if the host settles it after the deadline.

A parent that cancels a child does not wait for the child’s settlement. It records that child as `indeterminate`, retries as it does for other children, and ends.

Send `settle-close` with the exact invocations and generations of `closePending.invocations`. `invocationId` is any one of them; the route uses it to find the stored principal:

```json
{
  "invocationId": "your_invocation_id",
  "digest": "your_settlement_sha256_hex",
  "invocations": [
    {
      "invocationId": "your_invocation_id",
      "permitGeneration": 1,
      "outcome": "expire-no-effect"
    }
  ]
}
```

Each listed invocation has an `expired` flag. It is `true` in a `timed_out` close, and in a `cancelled` close if the invocation’s own deadline was at or before the time the cancellation was accepted. The flag and the invocation’s hold decide which outcomes are legal:

| Hold on the listed generation | `expired` is `false` | `expired` is `true` |
| --- | --- | --- |
| None, or resolved with `finalize` | `cancel`, `expire-no-effect` or `expire-settled-effect` | `expire-no-effect` or `expire-settled-effect` |
| Unresolved | None: `REMOTE_STEP_HELD` until you resolve the hold | None: `REMOTE_STEP_HELD` until you resolve the hold |
| Resolved with a settling outcome | That same outcome | That same outcome |

If a response is lost, repeat the request:

| Lost after | Result of a repeat |
| --- | --- |
| Fence, hold or resolution | `replay` for the same digest and outcome. Another digest or outcome is refused. |
| `ticket` for the next epoch | The live unconsumed permit, or a new generation of the same epoch if it expired |
| `consume` | `already-consumed`. The raw permit cannot be recovered: fence the epoch and ask for the next one, or hold the invocation. |
| Cancellation stored, before the invocations are read | The pending close or the ended run. The alarm also continues the close. |
| Settlement recorded, before the run ends | The same digest ends the run. The alarm does the same about one minute after the request. Another digest answers `RUN_CLOSE_SETTLEMENT_CONFLICT`. |
| Run ended | `replay` for the same digest. Another digest answers `RUN_CLOSE_SETTLEMENT_CONFLICT`. |

Close runs through the run object’s routes. `RunnerRuntime.terminate()` and `timeOut()` called directly respect a pending close but never create one.

#### Settle invocations reported in `awaitingHost`

Under `hostHeldClose`, the expiry sweep leaves invocations of covered workflows in custody alone and returns the ones only the host can settle in `awaitingHost`. An invocation appears there when its deadline has passed, or when its run has ended or its snapshot is gone. This covers runs that end as `failed` or `success`, which are never held open. Invocations that are held are left out. So are those of a run with an accepted cancellation or expiry, even if the list of its pending close is not stored yet: the run object finishes that close and names them in `closePending`.

For each entry, stop the executor or confirm that it stopped, then call `holdInvocation` and `resolveHold` with a settling outcome. If its hold was resolved with `finalize` earlier, call `resolveHold` alone. An entry is returned by later sweeps until it is settled.

A cancellation or expiry can still be accepted after a sweep has returned the entry. If you had already resolved the hold with a settling outcome, the run ends without waiting for that invocation. If the hold was still open, `closePending` lists the invocation. Resolve the hold, then send `settle-close` with the outcome you recorded on the hold, even if `expired` is `false`; any other outcome answers `RUN_CLOSE_SETTLEMENT_MISMATCH`.

Each sweep returns at most `limit` entries, starting at a random invocation, so later sweeps reach the rest. Read the list from the result of `createRemoteStepExpirySweep` or `settleExpiredInvocations`; the `remote-step-expiry` log also contains it. A sweep throws its first settlement failure and then returns no result. Pass `onAwaitingHost` to either function to receive a list that is not empty before that failure is thrown, so that one invocation that never settles cannot hide the others. The sweep waits for the callback, and throws the callback’s error if no settlement failed. Without `hostHeldClose` the list is empty.

#### Turn host-held close off

1. Stop dispatching remote steps. Settle every pending close and every invocation in custody, and wait until `remote-steps` and `remote-step-holds` have no rows in the drain inventory.
2. Deploy every Worker that writes the database without `hostHeldClose` and without `notifyClosePending`, and replace every running instance. An instance that still has the option can create the trigger again. While the trigger exists, a journal that reads the schema applies the stored list.
3. Drop the trigger:

   ```sql
   DROP TRIGGER flowsafe_remote_step_custody;
   ```

4. Replace every running instance again, because a journal keeps the setting it read.
5. Drop the stored list, then dispatch remote steps again. The first statement removes a trigger that was created again after step 3, because a trigger without its list makes every remote-step call fail:

   ```sql
   DROP TRIGGER IF EXISTS flowsafe_remote_step_custody;
   DROP TABLE flowsafe_remote_step_held_workflows;
   ```

Keep that order. While the trigger exists, or an instance that read it is running, updates and sweeps fail without the table. If you leave the table in place, its ids apply again the next time you turn host-held close on.

A journal still built with `hostHeldClose` creates both again on first use. If you drop the trigger while an invocation is in custody, the expiry sweep settles that invocation as `deadline-expired` without the host.

#### Roll back with stored holds or pending closes

Flowsafe 0.39.0 reads a database that has the new tables and triggers. Settle pending closes before you roll back, because that version cannot finish them:

| Stored data | Behavior of 0.39.0 |
| --- | --- |
| Epoch fenced, next permit not issued | It refuses a new permit and accepts the fenced epoch’s result |
| Next epoch’s permit issued or consumed | It refuses the fenced epoch’s result |
| Held invocation | It can record a result. Every other update of that invocation fails, so its expiry sweep reports a failure. |
| Invocation in custody, with the trigger | Its expiry and closed-run settlement fail for that invocation. A terminate still ends the run at once. After the upgrade is restored, `awaitingHost` reports the invocation. |
| Cancellation stored, list of invocations not yet stored | It ends the run without the host. The window is one D1 read and one write. After the upgrade is restored, `awaitingHost` reports the invocation. |
| Pending close | Status, terminate and deadline requests for that run answer `500`. The run continues when the upgrade is restored. |
| Result submitted to a pending close | It records the result. After the upgrade is restored, settle the invocation as listed. |

### Snapshot provenance

Flowsafe stores trusted run provenance under reserved request-context keys in the same authoritative snapshot as the workflow state. Provenance records the initiating actor, a per-leg attempt token, and a monotonic ordinal per run and step:

- absent on the first suspension;
- `1` after the first resume;
- `2` after the second;
- continuing on every resume, including a resume without payload.

Approvals bind `suspendedAt` with this ordinal. Because workflow state and provenance commit together, recovery can distinguish a committed resume from a pre-snapshot failure without a parallel counter in Durable Object storage.

The optional `flowsafe.runLifecycle` record stores deadlines, trusted economic-settlement projections, agent-schedule dispatch references, terminal intents, terminal reasons, replay principals, and cleanup completion. Ordinary runs omit this record. Start or resume adds it only when the trusted caller supplies lifecycle data.

Economic settlement projections enter through internal `StartRunOptions.economicOperations` or `ResumeRunOptions.economicOperations`. The host fixes them at the execution-leg boundary before the leg becomes cancellable. Public HTTP bodies cannot supply them. The runtime exposes no dynamic mid-leg mutation because an external snapshot update could race Mastra's own snapshot writes and lose a disputed marker.

The run's Durable Object alarm wakes at the earliest pending recovery, suspension deadline, child-run retry, run close or close notice. It can resume a suspended run to deliver a deadline, a stored question answer or child outcomes.

### Per-suspension deadlines

A suspended step can carry its own deadline. When it elapses before the awaited signal arrives, the run's own Durable Object resumes the run.

A step arms one by adding the reserved key to the payload it hands Mastra's `suspend()`:

```typescript
import {
  isSuspensionTimeoutResumeData,
  SUSPENSION_DEADLINE_PAYLOAD_KEY,
} from '@proofoftech/flowsafe/do-runner/constants';
import { z } from 'zod';

const gate = createStep({
  id: 'gate',
  inputSchema: z.object({ topic: z.string() }),
  outputSchema: z.object({ topic: z.string(), settledBy: z.string() }),
  execute: async ({ inputData, resumeData, suspend }) => {
    if (!resumeData) {
      return suspend({
        reason: 'awaiting approval',
        [SUSPENSION_DEADLINE_PAYLOAD_KEY]: 900_000,
      });
    }
    return {
      topic: inputData.topic,
      settledBy: isSuspensionTimeoutResumeData(resumeData)
        ? 'timeout'
        : 'signal',
    };
  },
});
```

The value is relative milliseconds, a safe integer between `MIN_SUSPENSION_DEADLINE_MS` and `MAX_SUSPENSION_DEADLINE_MS` (365 days). A step declaring a Zod `suspendSchema` must declare the reserved fields it sets, or use a loose object (`z.looseObject()`, or `.passthrough()` on a `z.object()`): Mastra validates the suspend payload and substitutes the parsed output, so a strict `z.object()` strips the key and nothing arms. A schema that declares the deadline but not the [timer](#timer-suspensions) marker arms the deadline and files an approval on every wait. A malformed or out-of-range value never fails the suspension — the suspension is already persisted — it is logged and left unarmed.

Only a top-level suspended step can arm one. Mastra reports a step suspended inside a nested workflow under its nested path, but keys the suspend payload, `suspendedAt`, and `resumeCount` by the enclosing top-level step, so a nested suspension has no fence of its own and an entry that cannot be fenced must never be armed. A nested path carrying the reserved key is therefore refused and logged, not armed. The refusal holds on both projections of that suspension: the live result reports the nested path, while the snapshot-rehydrated one collapses it to the enclosing step and is recognized by the nesting marker Mastra persists in the payload (`__workflow_meta.path`, pinned by a tripwire test).

A top-level step id that contains a dot does arm normally. Entries are keyed by the dot-joined suspended path, which is exactly how both projections key the payload and the two fence fields, so `['a.b']` from a live result and `['a','b']` from a rehydrated snapshot describe the same entry. Such an id must not coincide with a nested path, though: a top-level step `'a.b'` suspended alongside a nested workflow `'a'` whose inner step `'b'` suspends produces one key for two suspensions, which Mastra's own snapshot namespace also collides. Neither projection can then say which suspension an entry belongs to, so every deadline on that key is refused rather than armed. A refusal is logged by whichever boundary reads a projection that shows it, so a request visible on only one projection is still refused everywhere and reported where it shows. The constraint is run-design-wide, not deadline-specific: the same dot-joined key space is what the approval bridge fences approval records on, so a top-level id that coincides with a nested path muddies every consumer of that namespace. A payload that carries `__workflow_meta.path` itself implies an ambiguous or nested key — that field is Mastra's nesting marker, and an author must not set it.

The expiring resume delivers one flowsafe-defined envelope as its resume data:

```json
{
  "flowsafe.suspensionTimeout": {
    "step": "gate",
    "deadlineAt": 1751883300000,
    "expiredAt": 1751883300118
  }
}
```

Branch on `isSuspensionTimeoutResumeData()` rather than the literal key. A step that declares a `resumeSchema` must accept this shape as well as its signal shape: Mastra validates resume data before the engine runs, so a schema that rejects the envelope makes every timeout resume throw, and the deadline is dropped once the retry budget is spent. The detector checks structure, not provenance. Public resume requests containing the reserved key return HTTP 400, so only the alarm delivers the envelope.

### Timer suspensions

A step that sets `flowsafe.timer` (`SUSPENSION_TIMER_PAYLOAD_KEY`) to `true` beside an armable deadline waits as a timer: the run object resumes it when the deadline expires, and the approval bridges file no approval for it. A run that outlasts one invocation waits this way between steps.

`RunSummary.suspensionKinds` maps dot-joined step paths to the kinds of suspension the run object handles. If you maintain your own approval bridge, skip the paths in this map and continue to skip `suspensionTimers` for compatibility with older runners.

- `timer` for an armed timer, also listed in `suspensionTimers`
- `question` for a step waiting for an answer, marked by `flowsafe.question`
- `children` for a step waiting for child runs, marked by `flowsafe.awaitChildren`

The run object decides which steps are timers, from the payload's marker and its own wake state, because only it arms and abandons their wakes. Its start, recovered start, resume, status, dispatch-status and protected-replay responses list a step in `RunSummary.suspensionTimers` when:

- the current summary derives an armable deadline for the step, under the same acceptance rules as arming;
- the step's payload sets the marker to exactly `true`;
- the object's record holds no abandoned entry for this suspension;
- the object has an alarm scheduled.

The run object derives the timer list from the summary, so a status read outside the operation lock can list a timer between the leg persisting its suspension and the record write. Any scheduled alarm counts, because every wake runs the deadline duty. If the timeout resume keeps failing, the run object abandons it and drops the step from the timer list. A failed timer read omits timer entries.

`queueApprovalForSuspension` skips steps identified by `suspensionKinds` or `suspensionTimers`. `reconcileApprovalsForSummary` supersedes stale open records for those steps without filing replacements. An approval with a greater `resumeCount`, or the same count and a later `suspendedAt`, takes precedence over the summary. The run object supplies both fields in the HTTP responses used to file approvals. WebSocket frames omit both fields because approval bridges use HTTP responses.

An unlisted timer falls back to an ordinary approval, which a decision resumes with `{ approved, comment?, decidedBy? }`. This can happen when the run object abandons the timer, refuses its deadline, loses its alarm, or runs with a version of the Worker or run object that does not handle timer summaries. A timer step must therefore accept a decision as well as the timeout envelope, and re-check its wait condition on every resume. The run object files the approval for an abandoned timer, and for the gate a run reaches after a timer, itself: see [approvals the run object files](#approvals-the-run-object-files).

Set reserved suspend payload keys in trusted workflow code. Spreading untrusted data into the payload can let a step bypass approval. With `foreach` `concurrency` above 1, the first suspended iteration's payload applies to the batch.

### Question suspensions

Use `questionSuspendPayload()` from `@proofoftech/flowsafe/do-runner` when a workflow step needs a typed answer. Pass a path-safe `questionId` of up to 128 characters and a Flowsafe [answer schema](approval-system.md#collect-answers-with-a-decision). Give each question step its own ID. Call `suspend(questionSuspendPayload({ questionId, schema }))` from trusted workflow code.

Configure `createFlowsafeWorker({ authorizeAnswer: (env) => (question, principal) => … })` to decide who can answer each question. The Worker checks run write access, the caller’s run role, and the workflow’s `allowedRoles` before invoking the policy. With no policy, it returns HTTP 403 with `ANSWER_AUTHORIZATION_UNCONFIGURED`. The question list and detail routes use run read access.

List records at `GET /runs/:workflowId/:runId/questions` or fetch one at `GET /runs/:workflowId/:runId/questions/:questionId`. Submit `{ answers, idempotencyKey, suspension: { stepKey, suspendedAt, resumeCount } }` to `POST /runs/:workflowId/:runId/questions/:questionId/answer`. Copy the suspension fields from the record you intend to answer. Use a path-safe idempotency key and reuse the same body when retrying a submission.

For a submission naming a suspension, invalid answers return `ANSWERS_INVALID` with the offending field IDs. A competing valid submission for an answered record returns HTTP 409 with `already_answered`. A missing, expired, or superseded record returns HTTP 409 with `QUESTION_NOT_OPEN`.

To submit before a run opens its first record for a question ID, send `{ answers, idempotencyKey, early: true }` to the same route and omit `suspension`. HTTP 202 with `state: 'not-open'` confirms that Flowsafe retained the submission. A run can retain up to 32 early answers of up to 16 KiB each. A submission beyond the count limit returns HTTP 409 with `EARLY_ANSWER_LIMIT`.

The Worker calls `authorizeAnswer` with the question address and `state: 'not-open'`. Flowsafe binds the retained answer to the first suspension recorded for that ID. At that point the runner calls the policy with the full record and a third argument, `{ storedSubmission: true }`.

Pass the policy to `createFlowsafeRunnerLifecycle` as well as `createFlowsafeWorker`. For a stored submission, the host must resolve the principal’s current role from their identity before deciding. The role on the supplied principal records their authority at submission time.

Flowsafe discards and audits a retained submission if the policy denies it or the schema rejects its answers. A policy exception or an unreadable stored principal also causes a discard, with an audit decision of `error`. These audit events omit answer values.

If the step already suspended and the first record is missing, the runner opens the record and returns it with HTTP 200 after accepting the answer. When a record already exists, fetch it and submit its suspension fingerprint.

Pass `deadlineMs` to `questionSuspendPayload` to arm a deadline from the suspension time. The runner resumes with whichever outcome it stored first, even if the answer and the deadline arrive together. A recovery wake or status read can deliver a stored outcome after a restart. If delivery fails five times and the same suspension is still current, the run becomes `failed` with `errorEnvelope.code` set to `QUESTION_RESUME_FAILED`.

In the step, use `isQuestionAnswerResumeData(resumeData)` to read `resumeData[QUESTION_ANSWER_RESUME_KEY]`, then branch on `answered`. The `true` branch includes validated `answers` and `answeredBy`. The `false` branch gives `reason: 'expired'`. Both branches include `questionId`.

A question step that declares a `resumeSchema` must accept both envelope branches. Public raw resume rejects the reserved answer key.

### Approvals the run object files

The run object reaches these boundaries with no host request to reconcile their approvals, so it calls the optional `reconcileApprovals` member of the `runLifecycle()` hooks itself: from its alarm, or from the resume route for a refused resume. `createFlowsafeRunnerLifecycle()` fills it with a function that reconciles the summary with `reconcileApprovalsForSummary` on the Worker's approval service and, when the call names a suspension a timeout resume ended, then closes that suspension's approvals as described below. The boundaries are:

- a timeout resume, whatever the run did next. When it leaves the run suspended, at a timer that waits again, at the gate after it, or at a deadline gate that suspends again, the expired approval is superseded and filed afresh (notifying reviewers). Either way the hook also receives the suspension the resume ended;
- a wake that finds the suspension an entry was armed for has moved on, as when a timeout resume stopped after persisting the next suspension;
- a timer entry the object abandons after its retry budget;
- a start the object's alarm recovers as suspended;
- an interrupted leg whose run the object finds suspended;
- a resume the runtime refuses with `SuspensionChangedError` because its step moved to another suspension, called inside that resume request, which then answers `409`.

Each files from an authoritative read of the run with the suspension kinds and timer list applied. The call is best effort: a failure is logged as `reconcile-error`, never retried and never charged to a deadline, and the next host read with approval reconciliation files what it missed. Filing twice is a no-op. Hooks without the member, and a timer abandoned after 24 hours of unreadable run state (there is no readable state to file from, and no later wake), leave those approvals to a host read with reconciliation.

After a timeout resume, the object passes the hook the suspension that ended. `createFlowsafeRunnerLifecycle()` reconciles, then attempts to supersede the open approvals for that suspension, or the run's open approvals if it ended. A failed read or hook, an eviction before reconciliation, or a resume that throws after saving its result can leave an approval for the SLA sweep. See [suspension wake behavior](#suspension-wake-behavior).

After filing from a workflow status read or start replay, the Worker reads persisted run state again. It supersedes an open approval from that filing if the run is absent or terminal, or its current suspension no longer matches. A failed re-read leaves the filing in place and logs `approval-reconcile-reread-failed`. Hosts wiring their own reconciliation can pass an authoritative reader as `readCurrentSummary` to `reconcileApprovalsOnStatus()`.

### Inspect and test suspension deadlines

The `@proofoftech/flowsafe/do-runner/constants` entry exports `isArmableSuspensionDeadlineMs` with the deadline values and timeout detector. It uses the same duration predicate as deadline arming. The constants and testing entries load without the runner, Core, D1 adapter or jose runtime modules.

Use `suspensionDeadlinesOf(summary)` from `@proofoftech/flowsafe/do-runner` to inspect a `RunSummary`. It returns `{ entries, rejected }` without changing the summary or scheduling an alarm. Each entry is a deadline request derived from that summary, not a reading of the armed record the run object holds. The entries use suspension time and resume ordinal from that summary; obtaining an entry does not authorize a resume. The runner still checks authoritative state before acting.

A duration accepted by the predicate is insufficient to arm a deadline by itself. Derivation also requires a suspended run, an unambiguous top-level step and a usable suspension fence. Nested or ambiguous paths are refused as described above. Missing requests produce no entry, while invalid requests appear in `rejected` with their step and reason. `MAX_SUSPENSION_DEADLINES_PER_RUN` bounds the result. Use `SuspensionDeadlineEntry` and `RejectedSuspensionDeadline` from the main runner entry for these projections; the record parser and retry operations remain internal.

Build a timeout fixture with the same function the alarm uses:

```typescript
import { isSuspensionTimeoutResumeData } from
  '@proofoftech/flowsafe/do-runner/constants';
import { suspensionTimeoutResumeData } from
  '@proofoftech/flowsafe/do-runner/testing';

const resumeData = suspensionTimeoutResumeData(
  { step: 'gate', deadlineAt: 1_751_883_300_000 },
  1_751_883_300_123,
);
const isTimeout = isSuspensionTimeoutResumeData(resumeData);
```

The minter accepts the step, deadline and expiry time without validating or authorizing them. The testing entry also exports `SuspensionTimeoutEnvelope` and `SuspensionTimeoutResumeData` types. A fixture does not schedule a wake, establish system identity or grant approval.

### Suspension wake behavior

Behavior worth knowing before relying on it:

- The deadline is `suspendedAt + deadlineMs`, taken from the suspension itself, so repeated reconciliation cannot walk it forward.
- Before resuming, the object re-reads authoritative state and proceeds only while the run is still suspended at that step with the same `suspendedAt` and `resumeCount`. A real signal that arrived first drops the entry. Only a read that SUCCEEDED is evidence about the run. Mastra answers a state read from the in-memory run an isolate still holds whenever storage is unavailable or the row lookup comes back empty, and that answer reports the in-memory run's lifecycle status: `suspended` with no suspended paths, or `running`, with no request context. `status()` and the run status, dispatch-status and stream routes report that status rather than `pending`. Mastra marks it (`isFromInMemory`), a persisted row never carries the mark, and the runner's authoritative read refuses it, so neither a lagging read replica nor a storage fault can discard a live deadline or spend its retry budget. A suspended summary without paths cannot reconstruct a suspension and is refused as a second line of defence, including when the in-memory fallback produces that shape.
- A failure INSIDE the deadline duty that leaves an entry unconsumed — a failing timeout resume, a run that reads back absent or self-inconsistent at the fence check — is charged to that entry's retry ledger, backed off, and abandoned after five failures; every alarm is armed at least a second out, so an entry that stays due backs off instead of re-arming at its own past deadline, which Cloudflare would fire immediately. Only a wake whose authoritative read SUCCEEDED may spend that budget, with one standing exception in the other direction: a wake whose stored record names a run other than the object's own `idFromName` identity is refused before it reads anything, and that refusal IS charged — charging is what walks a foreign record to a tombstone in five wakes and quiets it, and no object reachable through the exported topology (`host-kit/do-run-topology.ts`) can be addressed under a name its record disagrees with. A read that did not succeed — Mastra's in-memory fallback, or a read that threw, whether from a workflow a later deploy unregistered or from a storage fault — charges nothing and keeps the 60 second watchdog cadence until it heals: bounded to one wake and one read per minute, never the floor, never a delete. A read that succeeded and found NOTHING is the other case: the store answered, and staleness windows are sub-second against a fifteen-minute budget, so a genuinely absent run is charged and terminates quietly as a tombstone. The uncharged side has one bound of its own — an entry that has been DUE for 24 hours with the run's state continuously unreadable is abandoned under its own log (`abandoned after 24 h of unreadable run state`), and abandoning it converges the wake, so an object with nothing else armed deletes its alarm instead of heart-beating forever for a registration a deploy dropped for good. That clock starts when an entry falls due, never when it is armed, and one failed read stamps every entry due at that wake: a record clears about a day after its last entry came due, not a day per entry, while an entry armed further out is left untouched until its own turn. A wake that cannot read its record, BUILD its runtime, or write its ledger keeps the same cadence for the same reason: none of those faults is evidence about any entry, and a misconfigured binding throws from `build(env)` on every wake, so charging it would tombstone every live deadline of the run in five wakes.
- A wake with a record in hand that cannot read authoritative state keeps that record: it re-arms nothing, keeps the 60 second cadence, and the entry is charged only once a wake that could read finds it due. On a wake with NO record, a read that succeeds with null converges instead — there is nothing to keep, so the wake arms nothing and deletes the alarm. Both of those are bounded and self-healing, though during a storage incident the affected population is every suspended run whose object takes a wake. Two cases are neither. A wake with NO record whose read THROWS has no record to keep, no entry to charge and none to stamp, so it keeps the 60 second heartbeat with no terminator until the read heals or the isolate is evicted, unless a run-close attempt due at the same wake met the same fault; the run-close backoff then sets the next wake. The heartbeat is accepted rather than converged — converging it would delete the alarm of a run whose deadline record a failed boundary write never landed, which is the failure that retry wake exists for — and reaching it takes a retry wake followed by the run's workflow itself going unreadable for good. A wake whose `build(env)` throws is the other, and it needs no record at all: a misconfigured binding fails before any entry is in hand, so the wake charges nothing and stamps nothing — not even the 24 hour clock, which runs only on entries a failed READ found due — and it too keeps the 60 second heartbeat with no terminator until the deployment is fixed. That is deliberate: the fault is the host's and says nothing about any deadline, and the alternative is tombstoning every live deadline of the run over a configuration mistake.
- The resume keeps the run's recorded `requestedBy` and `requestedByKind`, the principal who advanced the run to the expired suspension, so the gate the run reaches next is filed against that principal and separation of duties applies to it as it would without the timeout; only the envelope marks the resume as a timeout. A requester recorded without a kind, on a legacy snapshot, is kept with kind `human`, the approval bridge's legacy default. A run with no recorded requester resumes under the reserved system principal `flowsafe-suspension-deadline`, and a run whose recorded requester is already that principal keeps it. The resume broadcasts the new summary like any other resume.
- A timeout resume is NOT an approval decision. It mints no grant and records no reviewer. A step that gates a privileged action must treat the timeout branch as a denial, an escalation, or a no-op — never as consent.
- An armed deadline is not observable through `RunSummary`, except that `suspensionTimers` lists the steps the object treats as [timer suspensions](#timer-suspensions). `suspensionDeadlinesOf` reports the deadline requests a summary carries, not which of them the object armed. The record lives in the run object's own storage, no route projects it, and the bounds that describe it are exported so a consumer can validate its own `deadlineMs` before arming, while `MAX_SUSPENSION_DEADLINES_PER_RUN` is exported as an operational figure rather than as something to check a deadline against. The workerd spike needs a test-only introspection route on its Durable Object precisely because nothing else can see the armed state.
- A timeout resume takes no host route, so the hooks a resume normally passes through do not fire for it: `RunRouterOptions.beforeResume` cannot vet it (the run object resumes itself), and `RunRouterOptions.reconcileApprovals` does not run at that moment. The run object reconciles its approvals itself after the resume, and passes the hook the suspension the resume ended so that an approval still open for it can be closed ([approvals the run object files](#approvals-the-run-object-files)). A hook that ignores its `ended` argument leaves such a record open when the resume ends the run or suspends it at another step: approval reconciliation reads only a suspended run's current steps, retention does not purge open records, and the SLA sweep escalates it. Nothing closes a record left open, and a decision arriving late resumes nothing.
- A `foreach` step arms one deadline for the step as a whole, because one suspended path with one fence is all either projection reports for it. A default `foreach` is sequential: one iteration is suspended at a time, so each iteration's suspension gets its own deadline and clearing a whole `foreach` by timeout takes one deadline per item. With `concurrency` above 1, up to `concurrency` iterations suspend at once behind that one path, one `suspendedAt`, and the FIRST suspended iteration's payload, so only that iteration's `deadlineMs` is read per batch; the timeout resume delivers the envelope to every iteration suspended at that moment (at most `concurrency` of them), iterations not yet started then suspend afresh with their own deadline, and clearing the whole `foreach` takes `ceil(items / concurrency)` deadlines.
- Wake precision is the Durable Object alarm's, near the requested time rather than exact. There is no maintenance-sweep backstop, so a lost alarm is a lost deadline; run-level `deadlineMs` remains the swept mechanism. The record itself is a separate best-effort write made after Mastra has persisted the suspension, not part of it: a write that fails leaves a 60 second retry wake. Every wake that does not resume — that retry wake included — ends by re-deriving the run's deadlines from an authoritative read; the stored record is only the identity fallback for an object that carries no name, never the source the wake trusts over authoritative state. One re-derivation is not made from an authoritative read: the terminal deadline route's non-finalizing branch — the CAS-stale answer, and the already-cleaned-up replay — reconciles from `result.summary`, which `timeOutAsPrincipal` produced with a post-persist `getWorkflowRunById`, the read Mastra can answer from its in-memory fallback. A marked answer there would derive nothing and clear a record for a run that is still suspended. It is not guarded mechanically because reaching it takes that second read flipping to the fallback inside one held run lock, after the snapshot read the branch opens with has already succeeded on the same store; and if it ever did, the run's own next boundary or wake re-derives what was dropped, since the record is bookkeeping about a suspension the snapshot still holds.
- One entry fires per wake, at most 32 entries are armed per run, and a failing wake backs off and is abandoned after five failures — abandoned for that suspension: the spent entry stays in the record as a tombstone, never selected and never armed again, so reconciliation cannot re-derive the same suspension a fresh budget; a later suspension of the same step starts a fresh budget. A tombstone counts against the 32-entry cap, which stays bounded per run, and abandonment is therefore cap-conditional: entries are capped in deadline order, a tombstone belongs to an older suspension than the live ones around it, so past 32 concurrently armed suspensions a tombstone holds its slot while the newest live deadline is the one refused — and a tombstone that the cap does splice out re-derives with a fresh budget. A record left holding only tombstones arms no alarm at all and is cleared by the next lifecycle boundary or wake that reads a run which is no longer suspended there; for a run whose state is gone entirely, nothing reads it again and the record persists (about 150 bytes per entry, bounded by the cap). Both are accepted. The stored record, its parser, and the wake arithmetic are not exported: they are the run object's own state, and only the object that owns the alarm can act on them.
- Scope is `DurableObjectRunner`-hosted workflow runs. The durable-agent runner has its own resume path and does not arm suspension deadlines.

## Run summary

`RunSummary` is the public projection:

```typescript
import type {
  ExecutionPrincipalKind,
  RunClosePending,
  RunStatus,
} from '@proofoftech/flowsafe';

interface RunSummary {
  runId: string;
  status: RunStatus;
  result?: unknown;
  error?: string;
  errorEnvelope?: {
    code:
      | 'CANCELLED'
      | 'TIMED_OUT'
      | 'INTERRUPTED'
      | 'RUN_STATE_NOT_STORABLE'
      | 'QUESTION_RESUME_FAILED'
      | 'INVALID_CHILD_AWAIT'
      | 'CHILD_AWAIT_RESUME_FAILED';
    message: string;
  };
  deadlineAt?: number;
  pauseRequestedAt?: number;
  pausedAt?: number;
  pausedBy?: { kind: ExecutionPrincipalKind; id: string };
  pauseReason?: string;
  pauseGeneration?: number;
  closePending?: RunClosePending;
  closeSettlementDigest?: string;
  suspended?: string[][];
  suspendPayload?: unknown;
  suspendedAt?: Record<string, number>;
  resumedAt?: Record<string, number>;
  resumeCount?: Record<string, number>;
  suspensionTimers?: string[];
  requestedBy?: string;
  requestedByKind?: ExecutionPrincipalKind;
  createdAt?: string;
  updatedAt?: string;
}
```

The runtime maps serialized errors from existing failed runs to `error`. Flowsafe-owned `cancelled` and `timed_out` summaries use `errorEnvelope` without changing that failed-run shape. A `failed` run that the run object settled after its leg stopped also carries `errorEnvelope` with code `INTERRUPTED`, and one whose leg's write was refused as state that cannot be stored carries code `RUN_STATE_NOT_STORABLE`; a step error's name never produces either. `resumedAt` is informational because Mastra does not stamp it for every resume shape. Grant binding uses `resumeCount`. `suspensionTimers` holds the dot-joined keys of suspended steps the run object treats as timers, which approval bridges file no approval for; only `DurableObjectRunner` fills it ([timer suspensions](#timer-suspensions)). `requestedByKind` is paired with `requestedBy`; it is absent only on legacy snapshots written before principal kinds were persisted.

`pauseRequestedAt` records when the intent was accepted. `pausedBy` and `pauseReason` identify the request. `pausedAt` appears when the run pauses, and `pauseGeneration` identifies the current version of the pause.

`closePending` appears while a cancelled or expired run waits for its host. It holds the status the run will end with, when the close was accepted, the run’s deadline if it has one, and the invocations to settle. `closeSettlementDigest` appears on the ended run. See [settle a closing run from the host](#settle-a-closing-run-from-the-host).

Run WebSockets send a summary without `suspensionTimers` at start, resume, pause request, pause settlement, terminate, deadline expiry, and connection. Consumers can replace their cached summary.

## HTTP surface inside the object

The base object accepts:

```text
POST /runs
GET  /runs/:workflowId/:runId
GET  /runs/:workflowId/:runId/dispatch-status
GET  /runs/:workflowId/:runId/stream
POST /runs/:workflowId/:runId/resume
POST /runs/:workflowId/:runId/terminate
POST /runs/:workflowId/:runId/terminate-replay
POST /runs/:workflowId/:runId/deadline
```

The composed Worker also exposes these control-plane routes before tenant routers:

```text
GET  /admin/execution-fence
POST /admin/execution-fence
GET  /admin/inventory
```

All three require a bearer token matching `MAINTENANCE_ADMIN_SECRET`, which must differ from `DEPLOYMENT_IDENTITY_SECRET`. The deployment-identity gate still runs first. A mis-provisioned deployment therefore returns `503` before an operator can read or move its fence.

`GET` and successful `POST /admin/execution-fence` both return `{ state, mutationEpoch, requireMutationEpoch, transitionRevision, proofKey?, proofRunId? }`. `POST` accepts `{ expected, next, proofKey?, expectedMutationEpoch?, expectedRevision?, advanceMutationEpoch? }`. Supply both expected counters together as nonnegative safe-integer numbers. The advance flag is boolean, defaults to false, and requires the expected pair when true. Invalid fields return `400`; counters never wrap. The host continues to own transition policy, and `proofKey` is required only when entering `proof-only`.

An upgraded command compares state, epoch, and revision in one UPDATE. Its exact retry converges only while its canonical command remains the last applied upgraded command. A matching resulting state alone is insufficient. A successful retry preserves an already-bound proof run and the original timestamp; an intervening administrative command makes the old retry conflict. The internal receipt is never returned over HTTP.

A valid conditional miss returns `409` with `reason.code: 'FENCE_CAS_CONFLICT'`, the full current reading, and `reason.conflict: 'expectation-mismatch'`. Legacy state-only requests remain compatible before activation, retain their state-only ABA limitation, and clear the last upgraded receipt. After activation they return `versioned-expectation-required`. An uncertain write returns `503` unless strict readback proves the exact last command; malformed state or an invalid write-result envelope always returns `EXECUTION_FENCE_UNREADABLE`.

`GET /admin/inventory` returns an index or one keyset-paginated category selected with `?category&cursor&limit`. The index identifies each category as `work`, `standing`, or `informational`. A drain requires work to finish. Standing configuration remains available for reconciliation, and informational records remain available for inspection.

`expired-remote-steps` reports failed invocations with a `deadline-expired` or `terminal-not-success` outcome, including those with retained results. It also shows open, unconsumed invocations without a result whose deadline has elapsed and whose run is terminal or absent in the inventory’s table prefix. An expired invocation with a consumed permit or a live run remains `remote-steps` work until settlement, as does one that is held or has a fenced dispatch epoch. Invocations with an unresolved notification operation and outcomes of `advanced-without-proof` remain work.

When expiry settles an invocation for a suspended workflow with no run deadline, the maintenance log records `remote-step-expired-run-suspended`. The workflow still appears under `runs`. Terminate it to clear that remaining work.

`remote-step-holds` lists the holds that `holdInvocation` placed and nothing has resolved. Resolve each one to clear it. A run that waits for its host to settle a close stays under `runs`, and its invocations stay under `remote-steps`.

`pending-remote-step-close-notices` lists settlements that the host has not acknowledged and that are still retried. A callback that keeps failing can hold a drain open for up to 24 hours. After that the rows appear under `undelivered-remote-step-close-notices`, which does not block a drain; reconcile them with the host’s record.

`pending-notifications` lists every pending notification, due or not yet due, and reports the not-yet-due count as `notDue`. A notification scheduled for later keeps a drain unproven until it leaves the pending status (delivered or discarded) or is deleted; rescheduling alone does not clear it. A pending row carrying neither `deliverAt` nor `summaryAt` leaves through a direct write or deletion because no dispatch pass selects it and retention does not remove pending rows.

`INVENTORY_DRAIN_PROOF` defines a proof as two consecutive full sweeps with every work category empty, at least 60 seconds apart, while the fence remains `draining`. Each reading is a point-in-time observation rather than a snapshot and can move in either direction because draining still admits work. Empty results cannot over-count, and keyset pagination never skips a row that existed before the sweep began.

If a host needs a hard guarantee, it can re-sweep once after transitioning to `migration-locked`. An empty post-lock sweep is conclusive. A non-empty sweep means work is still outstanding: either it entered after the proof or the lock parked it before it finished. Return to `draining`, let it finish, and repeat the proof before locking again. An inventory read taken under `migration-locked` measures what the fence parked rather than what the deployment would otherwise be doing.

`INVENTORY_UNENUMERABLE` declares two visibility gaps instead of hiding them. The run-owner recovery journal can remain outside D1 for one 60-second alarm cadence. Persisted idle signals have no enumerable consumption marker and deliberately survive the migration. `FLOWSAFE_TABLES` accounts for every Flowsafe-owned table, including justified exclusions, so a new table cannot silently escape the inventory census.

The public Worker normally exposes its own authenticated route facade and forwards to these internal routes. A stream request requires a WebSocket upgrade and workerd's hibernatable socket API; otherwise it returns 426 and the client polls status.

The raw resume surface carries no approval grant. A protected connector still requires a matching stored decision.

Start and resume bodies accept an optional nonnegative `deadlineMs`. Resume replaces the previous deadline relative to the accepted leg. A resume body also accepts `expectedSuspension`, the `{ suspendedAt, resumeCount? }` that `expectedSuspensionFor(record)` returns for a decided approval: the object refuses a resume of a suspended run whose step is no longer at that suspension with `409` and `reason.code` `SUSPENSION_CHANGED`, a run that is not suspended answers `RUN_NOT_SUSPENDED` first, and a body without it resumes unchecked. The maintenance scanner reads expired candidates in bounded passes, then sends each revision-and-deadline compare-and-swap to the run's owner object. It never writes snapshots directly from maintenance. A run whose snapshot an earlier version stored nested past SQLite's JSON depth limit is not selected; the operations runbook gives the query that lists such rows.

The maintenance Durable Object persists a rotating tuple cursor after every selected row, including failures, so a permanently failing earliest row cannot starve later deadlines. Rows in `timed_out` with incomplete cleanup and any matching timeout intent remain eligible after an interrupted pass.

## Request context

`POST /runs` accepts an optional `requestContext` object after authenticated start authorization. The router rejects invalid shapes and keys identified by [`isReservedExecutionContextKey()`](../packages/flowsafe/src/do-runner/execution-context.ts) with HTTP 400 and `reason: "reserved-context-key"`. The validated record reaches `beforeStart` before reservation or execution; hosts enforce stricter application attribution policy there.

`RunStartInput.requestContext` crosses the authenticated Worker-to-Durable-Object channel and becomes `StartRunOptions.storedRequestContext`. A verified schedule target supplies its own context even when that value is absent; an ordinary-start body cannot fill that absence. `inputData` remains workflow input and does not populate request context. Start and resume refuse `inputData`, `initialState`, a request-context value or `resumeData` nested more than 256 levels deep with HTTP 400. An agent start's `inputData` is exempt, because it carries the thread history memory recalls; the agent host bounds the caller's messages and context instead.

Stored non-reserved application values have the lowest precedence. Application values from `requestContextForRun` override matching stored keys. Runtime-derived execution metadata and trusted provider capabilities/identity are applied after application values. `breakwater.isolationScope` remains reserved and is dropped from provider values because connector keys are deployment-wide.

Application context persists with the run and survives resume in a fresh Runtime or Durable Object. The provider runs again for each execution leg. A provider that revokes a capability must return an explicit empty value for that key; omission leaves a persisted value available to the context merge. A keyed replay revalidates the supplied context and executes host policy, then retains the winning run's context without comparing or overwriting it.

`approvalGrantProvider()` derives approval capabilities from persisted decisions. A provider failure aborts the execution leg before `createRun()` or resume.

## Import-safe workflow modules

`@proofoftech/flowsafe/host-kit/module` defines a workflow module that receives the factories and deployment dependencies rather than importing a singleton runtime. This supports:

- registering many modules on one runtime;
- testing a module with in-memory dependencies;
- keeping Cloudflare bindings out of module scope;
- avoiding a build-order dependency on generated `dist/`.

`assertWorkflowsRegistered()` compares host metadata with the committed runtime definitions.

## Error taxonomy

The runner preserves stable statuses and structured refusal reasons across Durable Object and host-router boundaries:

| Error | HTTP status | `reason.code` | Meaning |
| --- | --- | --- | --- |
| `ExecutionFencedError` | `503` | `EXECUTION_FENCED` | The current state refuses this execution entry |
| `ExecutionFenceUnreadableError` | `503` | `EXECUTION_FENCE_UNREADABLE` | Storage did not provide a trustworthy fence state or run row, or a run row kept changing under a write |
| `FenceTransitionConflictError` | `409` | `FENCE_CAS_CONFLICT` | The caller's expected state is stale |
| `InvalidExecutionFenceRequestError` | `400` | `INVALID_EXECUTION_FENCE_REQUEST` | A transition body contains an invalid state or proof key |
| `StartReservationOwnerMismatchError` | `403` | `IDEMPOTENT_START_OWNER_MISMATCH` | Another principal owns the key |
| `StartReservationTargetMismatchError` | `409` | `IDEMPOTENT_START_TARGET_MISMATCH` | The caller's key names another workflow or agent |
| `IdempotentStartPendingError` | `503` | `IDEMPOTENT_START_PENDING` | The keyed run is live but has no persisted summary yet |
| `IdempotentStartUnresolvableError` | `409` | `IDEMPOTENT_START_UNRESOLVABLE` | No snapshot or live execution currently resolves the claimed run |
| `IdempotentStartAlreadySettledError` | `409` | `IDEMPOTENT_START_ALREADY_SETTLED` | The run settled and its summary expired |
| `StartIdempotencyUnsupportedError` | `503` | `IDEMPOTENT_START_UNSUPPORTED` | The host did not wire reservation storage |
| `StartReservationUnreadableError` | `503` | `IDEMPOTENT_START_UNREADABLE` | The reservation store or row is unreadable |
| `InvalidStartIdempotencyRequestError` | `400` | `INVALID_START_IDEMPOTENCY_REQUEST` | The key or reservation request is malformed |
| `InvalidInventoryRequestError` | `400` | `INVALID_INVENTORY_REQUEST` | The category, cursor, or limit is invalid |
| `RunStateNotStorableError` | `422` | `RUN_STATE_NOT_STORABLE` | The run state SQLite cannot parse as JSON; it was not stored |
| `RunStateUnreadableError` | `503` | `RUN_STATE_UNREADABLE` | An authoritative run-state read did not reach storage; retry |
| `RunNotSuspendedError` | `409` | `RUN_NOT_SUSPENDED` | A resume found the run not suspended, for example ended |
| `RunTerminalConflictError` | `409` | `RUN_TERMINAL_CONFLICT` | The run's lifecycle state conflicts with the requested operation |
| `SuspensionChangedError` | `409` | `SUSPENSION_CHANGED` | A resume named a suspension its step has since left |

[Host control of remote steps](#control-a-workflow-remote-step-from-the-host) adds these codes. `REMOTE_STEP_CONTROL_REFUSALS` maps each one to its HTTP status:

| `reason.code` | Meaning |
| --- | --- |
| `REMOTE_STEP_EPOCH_CAP` | The requested dispatch epoch is above `maxDispatchEpochs` |
| `REMOTE_STEP_EPOCH_UNFENCED` | The next epoch was requested before the current one was fenced |
| `REMOTE_STEP_EPOCH_CHANGED` | The dispatch epoch or permit generation is not the current one |
| `REMOTE_STEP_FENCE_CONFLICT` | The epoch was fenced with another digest |
| `REMOTE_STEP_HELD` | The invocation is held, or is in custody and only the host can settle it |
| `REMOTE_STEP_HOLD_CONFLICT` | The generation has another hold, another resolution or a close settlement |
| `REMOTE_STEP_HOLD_NOT_FOUND` | The generation has no hold to resolve |
| `REMOTE_STEP_RESULT_RETAINED` | A settling outcome would discard a recorded result that the run can still use |
| `REMOTE_STEP_FINALIZE_UNAVAILABLE` | No result can arrive any more: the deadline passed, or the run is closing or ended |
| `REMOTE_STEP_CANCEL_EXPIRED` | The invocation’s own deadline came before the cancellation, or its run timed out |
| `REMOTE_STEP_RUN_CLOSING` | A result arrived after the close was accepted |
| `RUN_CLOSE_NOT_PENDING` | The run is not waiting for a settlement and has none on record |
| `RUN_CLOSE_SETTLEMENT_MISMATCH` | The settlement names other invocations or generations, or an outcome that is not legal |
| `RUN_CLOSE_SETTLEMENT_CONFLICT` | Another settlement is already recorded |

`UnknownWorkflowError` and `UnknownRunError` (`404`), `RunAlreadyExistsError` and `RunSettledConflictError` (`409`), and `InvalidRunRequestError` (`400`) carry no reason code. Each carries the status the run object answers it with as `status`, so code that reads `status` from one thrown in process, such as the approval service's `DecideResult.resume.error` report for a host wired with `resumeViaRuntime(runtime)`, reads the same status. Internal execution or storage failures carry neither and answer `500`.

The Durable Object maps known errors to stable HTTP status codes through `doErrorResponse()`. Unknown failures return an internal error without copying arbitrary thrown data to an audit sink.

`createRunRouter()` returns HTTP 500 with `{ "error": "internal error" }` for unexpected failures and retains the original error in server diagnostics. It classifies errors through the run object's own mapping, so a typed refusal answers the same status in process and through the run object, with its message and reason. A `5xx` that carries no reason code, such as a `DeploymentIdentityError`, answers its status with `{ "error": "internal error" }` and is logged. `doSummary()` and the run and agent topologies apply that rule to a run or thread object's answer. The signal ingestion router applies it to the thread object's answer it forwards, and the stream router to the run or hub object's answer to a WebSocket upgrade it forwards. The run, agent and stream routers pass each `RunRouteError` that reaches this mapping through with its status, message and reason. A non-ok answer whose body is not JSON keeps its status; below `500` it answers a status-only message. A refusal whose status is outside `400`-`599` answers `500`. Hosts that construct `RunRouteError` must supply caller-safe, JSON-compatible message/reason values; the router does not sanitize them. Runtime-authored `RunLifecycleBlockedError.reason` reports `DISPUTED_SETTLEMENT` with a fixed message. A host that constructs that error is responsible for its supplied message too.

An error thrown by `resolveRunRequester`, including a `RunRouteError`, returns `503` with `{ "error": "internal error" }`.

The runner does not provide an administrative “reset to last good state” API. Recovery uses authoritative D1 state, the approval redrive path, or deployment decommissioning.

## Retention

`purgeExpiredWorkflowRuns(db, options)` processes bounded pages of terminal snapshots and spent start reservations. It requires a transactional `db.batch()` and an `advanceCursor` callback. Persist the callback's `RunRetentionCursor` and pass it as `cursor` on the next invocation. The maintenance Durable Object handles this persistence for composed Workers.

For a lower-level caller with a D1 binding and Durable Object storage:

```typescript
import {
  createResourceOwnershipSchema,
  RESOURCE_OWNERSHIP_TABLE,
} from '@proofoftech/flowsafe/approval-api';
import {
  purgeExpiredWorkflowRuns,
  type RunRetentionCursor,
} from '@proofoftech/flowsafe/do-runner';

const cursorKey = 'workflow-retention-cursor';
const cursor = await state.storage.get<RunRetentionCursor>(cursorKey);
await createResourceOwnershipSchema(env.DB);
await purgeExpiredWorkflowRuns(env.DB, {
  ttlMs: 30 * 24 * 60 * 60 * 1000,
  resourceOwnerTable: RESOURCE_OWNERSHIP_TABLE,
  cursor,
  advanceCursor: (next) => state.storage.put(cursorKey, next),
});
```

Serialize calls that share a cursor. A scan finishes against its captured high-water mark; a subsequent cycle revisits earlier skipped rows even while new rows arrive. A failed artifact deletion leaves its snapshot and permits progress to later candidates. A failed cursor write or uncertain D1 outcome stops that phase without recording unproved progress.

Modern cleanup rechecks the physical address, execution token and owned provenance fields before deleting. Legacy cleanup rechecks its observed raw row. Run owners remain protected by reserved ownership or a matching run ID in another supported snapshot namespace. With `resourceOwnerTable`, a terminal snapshot whose run's `run` ownership claim is still reserved stays until a later pass: the run object and the agent thread object reserve that claim before admission and commit it once they have read the start's outcome. This protects only claims that the run object and the agent thread object record in that table of the same database; a host whose ownership store writes elsewhere gets no such protection and no log line. A `run` claim that stays reserved, because a start's journal was lost or never resolves, keeps the run's terminal snapshot and its artifacts, and the drain inventory lists it under `resource-owners`. A configured registry table that does not exist holds no claim, and each pass logs one `retention-config` line saying so; create it with `createResourceOwnershipSchema` before the first pass, as the composed Worker does. Bound reservations pair with the selected execution; an unreadable current generation is not evidence that an orphaned key can expire. Existing terminal timestamps remain unchanged; key expiry respects the configured retention horizon. Running and suspended rows remain; `cancelled` and `timed_out` require completed lifecycle cleanup.

Configure `storageTablePrefix` on `createFlowsafeWorker()` to match runtime storage. Direct purge cursors must match their configured namespace and reservation table. Managed maintenance starts a fresh scan when a valid stored cursor belongs to a changed configuration; malformed stored cursors fail retention. Approval and other domain purges retain their separate failure handling.

The composed Worker resolves its optional artifact purger from the current maintenance invocation's environment. Artifacts delete before D1 cleanup; use the runtime's bucket and matching `R2ArtifactStore.keyPrefix`. The artifact API addresses workflow/run pairs, so a D1 generation check cannot restore artifacts deleted during an uncoordinated replacement. Atomic owner-admission protection depends on fenced admission's owner guard; ordinary unfenced starts do not supply that transaction.

Decommissioning deletes the bound storage after credentials and traffic are revoked. There is no in-database tenant purge in the single-organization data plane.

See [Deployment reference](deployment-reference.md) for the full domain lifecycle.

## Worker constraints

- Initialize Mastra after bindings exist, not at module load.
- Use D1-backed storage on the execution path.
- Keep workflows and schemas compatible with the Workers bundle.
- Route every writer for a run through its one Durable Object.
- Add Durable Object migrations as new append-only tags.
- Keep WebSocket polling fallback because sockets and isolates can close.

The deterministic `spike:verify` command kills and restarts workerd around a suspension, then proves resume, forged-resume denial, deployment-sentinel mismatch refusal, stream recovery, and the advanced agent domains.
