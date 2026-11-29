# Approval system

Flowsafe turns a Mastra suspension into a durable approval request inside one physically isolated deployment. An approval resumes the run through its owning Durable Object and gives the resumed leg only the connector capabilities stored on that record. A rejection resumes with `approved: false` and no connector grant so the workflow can handle the denial.

Use this system for human authorization of side effects. Do not use a client-provided boolean, a raw resume body, or a model response as proof of approval.

## Lifecycle

```text
workflow or agent reaches a gate
        |
        v
run snapshot records suspendedAt + resumeCount
        |
        v
trusted host bridge creates one open approval
        |
        +--> notification sink and live-stream sink
        |
reviewer claims, delegates, approves, or rejects
        |
        v
CAS commits the terminal decision
        |
        +--> approved: rehydrate agent registry if needed, derive grants, resume with approved: true
        |
        +--> rejected: resume with approved: false and no grant
        |
        v
another suspension creates a new record; terminal run ends the loop
```

The database decision and the resume are separate operations. Once a CAS commits an approval or rejection, a failed resume does not roll the decision back. Redrive the decided record through the trusted resume path. A decided approval resumes its step only while the step is still at the suspension the approval was filed for; while the run is suspended, a resume after the step left that suspension, resumed and suspended again or no longer suspended, answers `409` with `reason.code` `SUSPENSION_CHANGED`, and a step that is suspended again gets an approval for its current suspension. The check applies to an approval filed for a step's suspension when the resumer passes the record's suspension, as the built-in resumers do; a run-scoped approval, a step approval without a captured suspension time (one from an earlier version, or one trusted code filed without `suspendedAt` and without connectors), and a resumer that builds its own resume call without `expectedSuspensionFor(record)` resume unchecked. A resume of a run that is not suspended, such as one that has ended, answers `409` with `reason.code` `RUN_NOT_SUSPENDED`, checked or unchecked. For a durable-agent run that has ended, cancelled and timed-out runs included, that answer goes to the principal that started the run, which is the principal its approval resumes as; any other principal gets `404`, and so does every principal for a run from an earlier version that recorded no execution owner.

## Approval states

| Status | Meaning | Decidable |
| --- | --- | --- |
| `pending` | Open and unclaimed | Yes |
| `claimed` | Assigned to a reviewer | Yes |
| `escalated` | SLA expired; still open with higher visibility | Yes |
| `approved` | Terminal approval | No |
| `rejected` | Terminal rejection | No |

Only terminal records are eligible for approval retention. An old open request is still a live authorization decision and is never age-purged.

## Create records at the trusted boundary

`queueApprovalForSuspension()` is the normal creation path. It observes the authoritative run summary and records:

- `workflowId` and server-minted `runId`
- the suspended `stepPath`
- `suspendedAt` and the runtime-owned `resumeCount`
- `requestedBy` and `requestedByKind` from the execution principal that advanced the run; a human approval resume is attributed to its decider, and a suspension-deadline resume keeps the run's recorded requester
- `onBehalfOf` from `RunSummary.runRequester.id` when the host starts a run on behalf of a human
- `connectors` from the server-authored suspend payload
- `grantScope` derived by the service
- `toolCallId` from a durable-agent approval suspension
- an optional server-authored durable-agent `resumeTarget`

It files nothing for a step listed in `RunSummary.suspensionTimers`: the run's Durable Object resumes that step itself (see [timer suspensions](do-runner-design.md#timer-suspensions)).

The HTTP create route is disabled by default. If a host enables it, the router requires write access to the named run and rejects every field that could select a capability, change attribution, or choose a resume target. An HTTP-created request can collect a human decision, but cannot mint a connector grant or resume execution.

Do not derive a workflow suspension's `connectors` array from workflow input, model output, signal attributes, or another client-controlled value. Durable-agent `toolName` and `toolCallId` come from Mastra's persisted approval payload in one of its two supported shapes.

### Start a run on behalf of a human

Set `resolveRunRequester` on `createRunRouter` or `createFlowsafeWorker` when a host starts a workflow with its own credential on behalf of an authenticated human. Return `{ id, kind: 'human' }` using the human’s identity from the host’s authentication system. Keep workflow input and caller-supplied metadata out of this identity lookup.

The router authenticates the actor, checks start permissions, and reads the body before calling the resolver. Use the parsed `workflowId` in the target argument. The router calls `beforeStart` after it resolves the requester. `POST /runs` returns `400` if its body includes `runRequester`, `requestedBy`, or `requestedByKind`.

`runRequesterRoles` defaults to `admin` and `operator`. A resolver that returns a requester for an actor outside this list causes every such start to return `403` with `run-requester-not-permitted`. Return `null` or `undefined` when a start has no on-behalf requester. An invalid result returns `500` with `run-requester-invalid`, and a thrown error returns `503`.

A retry with an idempotency key uses the original run’s recorded requester when it replays that run. The starting principal owns the run. If you validate run summaries against a strict schema, allow the optional `runRequester` field before enabling the resolver.

Enable the resolver in a separate deploy after the upgrade reaches every Worker and run object. Older code can file approvals without `onBehalfOf`, which stays absent for the life of the record.

## Collect answers with a decision

To ask a reviewer for typed input, set `flowsafe.answersSchema` in the step's suspend payload. Import `SUSPENSION_ANSWERS_SCHEMA_PAYLOAD_KEY` from `@proofoftech/flowsafe/do-runner/constants` to set the key. Keep the descriptor and its enclosing payload workflow-authored. Spreading untrusted data into a suspend payload can let it set reserved fields such as this key or the timer key.

```typescript
await suspend({
  [SUSPENSION_ANSWERS_SCHEMA_PAYLOAD_KEY]: {
    version: 1,
    fields: [
      { kind: 'text', id: 'note', label: 'Review note', required: true },
    ],
  },
});
```

The bridge validates the descriptor before creating the approval. If validation fails, it files a standard approval and emits an `approval.create` error with reason `invalid answers schema`. A host creating approvals in process can set `CreateApprovalInput.answersSchema` directly. The HTTP create route refuses that field.

`AnswerSchema` is a versioned form descriptor with these field kinds. Give each field a unique `id`, a `label`, and a boolean `required` flag.

| Kind | Descriptor options | Answer |
| --- | --- | --- |
| `choice` | Nonempty `options` with an `id` and `label` per option, plus a boolean `multiple`. Option IDs must be unique within the field. For multiple choice, `minSelected` and `maxSelected` bound the number of selections. | One option ID, or an array of distinct IDs when `multiple` is true |
| `text` | Optional `minLength` and `maxLength`. | String |
| `number` | Optional `min`, `max`, and boolean `integer`. The range for a required integer must include an integer. | Finite number |
| `boolean` | Common field keys. | Boolean |

Version 1 accepts up to 32 fields and 64 options per choice field. Both the descriptor and the submitted answers have a 16,384-byte limit when serialized as UTF-8 JSON. Text has a 4,000-character limit, counted in Unicode code points. Use `answerSchemaToJsonSchema(schema)` from `@proofoftech/flowsafe/approval-api` to render the stored descriptor to JSON Schema for your form.

Send `answers` as an object keyed by field ID with either an approve or reject decision. A missing required answer, an unknown field, or an invalid value returns HTTP 400 with `reason.code` set to `ANSWERS_INVALID`. The response reports invalid or missing schema fields in `reason.fieldIds` and counts any unknown fields in `reason.unknownFieldCount`. Supplying answers for an approval without a schema returns HTTP 400 with `ANSWERS_NOT_ACCEPTED`. Either refusal leaves the decision open.

Flowsafe stores the validated values in the same database update as the decision. Include `flowsafe.approvalAnswers` in the step’s resume schema and read the values from `resumeData['flowsafe.approvalAnswers']`. The default approval resume sets this key when the reviewer supplies answers, and the public raw resume route refuses it. Treat `resumeData.answers` as caller input. Approval decision audit events include the submitted field IDs.

## Collect an answer without an approval

Use a [question suspension](do-runner-design.md#question-suspensions) when a workflow needs an answer independent of a connector decision. Questions reuse the form schema and store their own records. Answering a question grants no connector permission. The approval bridge skips question suspensions, and deciding an approval does not submit a question answer.

## Derive grants from stored decisions

`approvalGrantProvider(deploymentStore)` reads approved records on every start or resume. A step-bound grant is available only when these values match the leg being resumed:

- workflow and run
- step path
- `suspendedAt`
- `resumeCount`

This pairing keeps multiple suspensions of the same step distinct even when their millisecond timestamps collide. An older approval is spent when the step suspends again.

A durable-agent approval also binds the connector's Mastra `toolCallId`. Mastra persists that ID in the durable tool-call input and reproduces it in `context.agent.toolCallId` after resume or Durable Object reconstruction. The grant scope is `tool-call`.

An arbitrary workflow gate has no reproducible tool-call identity. Its grant scope is `suspension`, which uses the exact leg fields above. A trusted host can create an explicit `runScoped` record for `run` scope. A step-less record without `runScoped: true` mints nothing. The suspend bridge never creates run-scoped grants.

The provider writes the structured grants to `breakwater.connectorGrants`. `RunnerRuntime` writes the current leg to `breakwater.connectorExecution`. Neither value crosses the public API in a resume payload. Missing scope, legacy connector ID arrays, and malformed records fail closed.

Retries of the same durable tool call reuse `toolCallId` and remain authorized. A new model tool call receives a new ID and requires approval. The grant does not make retries idempotent; configure the connector's idempotency policy when duplicate side effects are unsafe.

## Enforce separation of duties

`ApprovalService` enforces separation of duties by default. Use a different reviewer when a gate involves any of these people.

- The human requester recorded in `requestedBy`
- The human named in `onBehalfOf`, when trusted filing code supplies that principal ID
- A reviewer who approved or rejected an earlier gate of the same run at or before the new gate's creation time

Return the same principal ID from `resolveRunRequester` that the host uses to authenticate the human as a reviewer. Every gate filed from the run summary uses that ID for `onBehalfOf`, including gates filed after a resume. The field is immutable, and the HTTP create route rejects it.

The cross-gate check pages through the run's retained approvals and rejections. Approval retention can purge decided records while a long-running run is still active, removing those decisions from the check. A retained decision still counts if its resume returned `SUSPENSION_CHANGED` or a timeout advanced the run. Reviewers can decide parallel gates filed before either decision.

The check skips rejections marked as superseded. Older rejected records without that marker count when the stored decider ID matches.

Set `APPROVAL_ALLOW_SELF_DECISION` only when your operating model has no independent reviewer. Prefer a role list such as `admin` over `true`. Every permitted self-decision is marked in audit detail.

Roles are enforced server-side:

- `reviewer` and `admin` can perform review operations according to the service rules.
- Other roles may list or inspect only where the host's configured policy permits it.
- Per-workflow start, resume, and terminate authorization belongs to the run router, not the approval record.

Termination and deadline expiration never decide or resume an approval. They atomically fence new decisions against the terminal intent, then abandon every open record through system-attributed stale supersession. SLA escalation remains independent and never cancels a run.

Authentication and actor-to-role mapping remain host responsibilities.

## REST API

The default base path is `/api/approvals`.

| Method and path | Purpose |
| --- | --- |
| `GET /api/approvals` | List deployment records visible to the actor's role |
| `GET /api/approvals/metrics` | Return queue metrics |
| `GET /api/approvals/:id` | Read one record |
| `POST /api/approvals/:id/claim` | Claim an open record |
| `POST /api/approvals/:id/delegate` | Delegate to another reviewer |
| `POST /api/approvals/:id/decide` | Approve or reject one record |
| `POST /api/approvals/batch/decide` | Decide up to 100 records through the same per-record checks |
| `POST /api/approvals` | Optional, capability-free create route; disabled by default |

List filters include `status`, `workflowId`, `runId`, `claimedBy`, `requestedBy`, strict `createdBefore` and `createdAfter` bounds, `limit`, `after`, and `orderBy`.

`orderBy=created` is FIFO and supports cursor pagination. `orderBy=reviewer` sorts by priority, nearest SLA deadline, then FIFO; it cannot be combined with `after`.

Batch decisions return per-record outcomes. They are not a transaction across the batch, and partial success is expected when an id is unknown, record status conflicts, validation fails, or authorization and separation-of-duties checks differ.

## Concurrency behavior

Both D1 and in-memory stores implement compare-and-swap transitions:

- one open request exists for a suspension;
- competing claims cannot both win;
- a terminal decision cannot be overwritten;
- a delegate or decision that loses a race receives the current state;
- record creation retries the D1 decision race instead of returning a phantom conflict.

The service always routes batch work through the same single-record methods. Batch APIs do not bypass authorization, attribution, notification, audit, or resume logic.

When constructing `ApprovalService` or `buildHostApprovalService` directly, supply the trusted `workflowTablePrefix` for its D1 workflow storage. The empty string means the default namespace; omission means unknown. Built-in Worker and starter compositions pass their actual prefix. Proof-only decisions require a complete matching workflow/run/generation at that namespace and recheck the originally selected generation after separation-of-duties/history waits, before the approval CAS. A replacement run cannot inherit the earlier decision authority. These checks preserve the existing terminal-run SQL guard; they do not make approval storage and external resume effects one transaction.

## SLA and notifications

`sweepSLA(store, options)` reads the deployment store and transitions overdue open requests to `escalated`. Run it through the maintenance Durable Object duty, never an HTTP route.

`ApprovalNotificationSink` receives contained callbacks when a record is created or escalated. A transport failure does not undo the approval mutation; flowsafe writes an `approval.notify` audit failure.

`ApprovalStreamSink` carries mutation events to the live hub. It is also contained and must not be treated as the source of record truth.

### Durable delivery

Configure `humanNotifications.deliver` and `maintenance.humanNotificationIntervalMs` to deliver human notifications from the [maintenance Durable Object](deployment-reference.md#alarm-driven-maintenance). Flowsafe commits an intent in the same D1 batch as each new approval or SLA escalation. Creation uses the key `approval:<id>:created`. Each escalation uses `approval:<id>:escalated:<count>`, where the approval's counter advances in the same batch. You can use `notify` alongside durable delivery.

Flowsafe re-reads the approval before delivery. Creation intents apply while the approval is open. Escalation intents apply while its status is `escalated`. Flowsafe retires obsolete intents without calling the delivery function.

Your delivery function receives the intent, a record, and an `AbortSignal`. For approvals, the record contains `id`, `workflowId`, `runId`, `title`, `summary`, `payload`, `priority`, and `slaDeadlineAt`. A question creation intent delivers a `QuestionRecord`, which may already be answered or expired by delivery time. Check for `questionId` on the record to distinguish the two shapes. Project or redact workflow-provided fields before sending them to a lower-trust channel.

To enqueue question notifications, pass the same `humanNotifications` configuration to `createFlowsafeRunnerLifecycle()`. If you supply your own lifecycle hooks, set their `humanNotifications` flag when the deployment runs a human notification drain.

Return `delivered` after the transport accepts the notification or `retry` to defer it. Flowsafe aborts the signal after 10s or when the tick budget expires, whichever comes first. Each delivery claim counts toward the ten-attempt limit, including claims that expire after a crash. Delivery uses at-least-once semantics, so deduplicate retries by `intent.id`.

Approval reads include `deliveryState` when an intent is retained and durable notifications are enabled. The state comes from the latest retained escalation intent, or the creation intent if no escalation intent remains. It is `pending` while delivery is outstanding, `delivered` after acknowledgement or retirement, or `failed` when attempts are exhausted.

## Dashboard and live updates

`@proofoftech/flowsafe/approval-ui` provides:

- `ApprovalApiClient`, which has no DOM dependency;
- `createApprovalDashboard()` for a mounted plain-HTML dashboard;
- `useApprovalDashboard()` for headless React integration;
- queue, detail, filters, metrics, and batch-decision views;
- injected slots through `ApprovalUIComponents`;
- WebSocket transport, optimistic decision state, live merge, presence, toast slots, and polling reconciliation.

React and React DOM are optional peers required only for this subpath. The component contract supports React 18 and 19.

Live streaming is optional. When the host has both a `HUB` Durable Object binding and `STREAM_TICKET_SECRET`, an authenticated client can mint a short-lived HMAC ticket and open:

- a deployment queue channel at `/api/stream/hub`;
- a run channel at `/api/stream/run/:workflowId/:runId`.

The ticket carries addressing data, not approval authority. The Worker verifies it. The singleton hub and each run Durable Object rebind the addressed channel through `idFromName()`. Polling remains the reconciliation path if a socket fails or streaming is absent.

## Resume failure recovery

An approval may be terminal while its resume result reports failure. Causes include a transient Durable Object failure, an evicted durable-agent isolate that needs registry rehydration, or a downstream step error.

Recovery rules:

1. Read the stored record and authoritative run status.
2. Do not create another approval for the same suspension.
3. For a workflow, invoke the trusted resume bridge again. If the step has moved on to another suspension, the redrive answers `SUSPENSION_CHANGED`; decide the approval of the current suspension instead. A resumer that builds its own resume call or request body passes `expectedSuspensionFor(record)` to get this check. If the run is not suspended, the redrive answers `RUN_NOT_SUSPENDED`; read the run's status to learn whether it has ended, in which case the decision has nothing left to resume.
4. For a durable agent, validate the persisted memory binding and redrive the trusted approval-resume bridge. It derives fresh trusted context and invokes [only Breakwater's reserved `processInput` steps](durable-agents.md#host-a-guarded-agent-catalog) during rehydration. It then restores both Mastra registries with the complete runtime processor lists, observes and registers the stream, and resumes through `RunnerRuntime`. If the step has moved on to another suspension, the redrive answers `SUSPENSION_CHANGED` before rehydration; decide the approval of the current suspension instead. If the run has ended, the redrive answers `RUN_NOT_SUSPENDED`, and the decision has nothing left to resume.
5. Let `approvalGrantProvider()` derive the same approved capability from D1.
6. If the run immediately suspends at another gate, queue a new approval for the new fingerprint.

Do not call public `prepare()` for durable-agent recovery. It is an initial-execution API that runs application and policy input processors. Never copy `breakwater.connectorGrants` or `breakwater.connectorExecution` into a recovery request.

## Retention and audit

- `purgeExpiredApprovals()` deletes only `approved` and `rejected` records past the configured age.
- Approval retention removes delivered and failed notification intents past that age. It also removes intents whose approval record is gone.
- Deployment decommissioning deletes the bound D1 database after credentials and traffic have been revoked.
- Approval audit events use the same structural sink as Breakwater. Decision and connector-approval events identify `tool-call`, `suspension`, or `run` scope without recording connector inputs.
- The full `ApprovalRecord` may contain reviewer context. Treat notification and stream sinks as organization-confidential channels.

See [Deployment reference](deployment-reference.md), [Operations runbook](operations-runbook.md), and [Security threat model](security-threat-model.md) before production.
