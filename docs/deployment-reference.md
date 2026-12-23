# Deployment reference

Anchorage is a library, not a hosted control plane. Deploy one uniquely named Worker, D1 database, and set of Durable Object namespaces for each organization. The Worker script name is the Durable Object namespace boundary: replace the template's `replace-me` segment with the deployment tag and never reuse that script name for another organization. You also own optional R2 and Queue resources, the identity verifier, policies, maintenance schedules, and the provisioning system that keeps every resource set one-to-one.

This reference configures the tenant application Worker. Run account-level provisioning in a separate trusted control plane. Keep its provider token, provisioning databases, and export bucket out of these tenant bindings.

Choose one starting point:

| Starting point | Use it for |
| --- | --- |
| [`packages/flowsafe/deploy/`](../packages/flowsafe/deploy/README.md) | Workflow execution, approvals, live queue/run updates, retention, and audit export |
| [`packages/agent-starter/`](../packages/agent-starter/README.md) | The baseline plus durable agents, threads, memory, signals, goals, schedules, background tasks, and signal providers |

The baseline is intentionally smaller. Advanced features are supported and opt-in: they are tested and covered by package compatibility guarantees, but the host must explicitly wire the required routes, bindings, storage domains, or scheduled duties.

## Cloudflare compatibility

Use the Worker runtime with `nodejs_compat`, D1, and SQLite-backed Durable Objects. These settings belong to the tenant templates; a trusted provisioning control plane has its own runtime configuration. Treat Durable Object migration tags as append-only. Add a new migration tag when introducing the hub, thread, or provider-host class; never edit an already deployed tag.

The checked-in configurations pin a compatibility date that the repository verifies. Review Cloudflare release notes before changing it.

Do not perform a physical-isolation cutover as an in-place update of a pooled Worker. Allocate a new tag-suffixed script name, database, and Durable Object namespaces, deploy without traffic, verify the sentinel and internal credential, then move the route. Replacing only the D1 binding under an old script leaves the old Durable Object namespaces attached.

## Required baseline bindings

| Binding | Kind | Purpose |
| --- | --- | --- |
| `DB` | D1 | Deployment sentinel, Mastra workflow snapshots, and Flowsafe records |
| `DEPLOYMENT_TENANT` | Variable | Stable provisioning tag that must match the singleton D1 sentinel |
| `DEPLOYMENT_IDENTITY_SECRET` | Secret | Internal Worker-to-Durable-Object caller credential; 32–256 visible ASCII characters |
| `RUNNER` | Durable Object namespace | One runner object per workflow run |
| `MAINTENANCE` | Durable Object namespace | Fixed deployment singleton that runs the [alarm-driven maintenance](#alarm-driven-maintenance) duties |
| `MAINTENANCE_ADMIN_SECRET` | Secret | Control-plane credential for maintenance bootstrap and status; distinct from deployment identity |

Provision the sentinel before application migrations or traffic. Install host-provided Wrangler `>=4.118 <5` in the application, then run `npx flowsafe-provision --database <database> --tag <tag> --initial-fence-state <open|migration-locked> --remote --config wrangler.jsonc`. Set distinct `DEPLOYMENT_IDENTITY_SECRET` and `MAINTENANCE_ADMIN_SECRET` values with `wrangler secret put`. Wrangler is not installed as a Flowsafe peer. The CLI is published with Flowsafe. It verifies the exact singleton schema, refuses to re-home an owned database, and refuses to adopt an unowned database that already contains application tables.

The initial fence state is required and has no default. Choose `open` for an ordinary deployment or `migration-locked` for a deployment that must remain inert until a migration completes. A database created before Flowsafe 0.20 can lack the table or have an empty five-column legacy table; those cases read as optional `open`. A missing row after any epoch/revision metadata column exists is unreadable and is never reseeded. Initialization adds the metadata columns without changing an existing row's state, proof fields, or timestamp; interrupted supported prefixes resume on retry.

Treat `migration-locked` at birth as a verified postcondition. After provisioning, authenticate `GET /admin/execution-fence` and fail the provisioning operation unless the response state is `migration-locked`. This check also makes version skew loud: an older control plane that seeds a 0.20 database without establishing the required state cannot pass the postcondition.

The Worker compares `DEPLOYMENT_TENANT` with `flowsafe_deployment.tenant_tag`. Worker topologies stamp the internal credential on every Durable Object fetch, and the target compares it in constant time before reading storage. This additional caller check prevents an external or cross-script namespace binding from reaching another deployment's objects. Alarms validate the target environment and sentinel because they have no caller request.

The runner class extends `DurableObjectRunner`. Its identity is derived from `workflowId:runId`, and it refuses requests that disagree with its own `id.name`. Run ids are opaque, path-safe values minted by the host.

## Optional baseline bindings

| Binding or secret | Kind | Enables |
| --- | --- | --- |
| `HUB` | Durable Object namespace | Deployment-wide live approval fan-out |
| `STREAM_TICKET_SECRET` | Secret | HMAC ticket mint and WebSocket routes; requires `HUB` |
| `AUDIT_QUEUE` | Queue producer | Durable audit export to the shared control-plane consumer |
| R2 bucket chosen by the host | R2 | `R2ArtifactStore` and artifact-aware purge |

Streaming remains poll-only unless both `HUB` and `STREAM_TICKET_SECRET` are present. Use a dedicated ticket secret, not an OAuth, session, or model-provider key.

## Advanced bindings

The advanced starter adds:

| Binding | Kind | Purpose |
| --- | --- | --- |
| `THREAD` | Durable Object namespace | One runtime-driven agent host per opaque thread id |
| `SIGNAL_PROVIDER_HOST` | Durable Object namespace | Singleton alarm-driven provider host |
| `BACKGROUND_TASKS` | Durable Object namespace | Singleton recoverable background-task manager |

Binding names are host choices; these are the names in the advanced starter.
Schedules, notifications, goals, and background tasks share D1 through composed storage domains. No additional database is required. If a high-volume deployment splits domains into separate D1 databases, seed and verify the same deployment tag in every database and decommission the complete resource set together.

## Deployment and actor identity

`createFlowsafeWorker()` takes `buildVerifier(env)`. The baseline uses `parseActorTokens()` and `staticTokenVerifier()` as an inspectable seam. Replace it with verified JWT, OIDC, mTLS, or another mechanism that returns:

```typescript
{
  id: string;
  role: 'admin' | 'builder' | 'operator' | 'reviewer' | 'viewer';
}
```

The authenticated actor identifies a person inside the deployment. Internal `ExecutionPrincipal` values represent either a human actor or an authorized automated principal. Neither chooses the organization or a storage partition. The provisioning tag must match `^[a-z0-9]{3,32}$`; it comes only from `DEPLOYMENT_TENANT` and is used for the sentinel and audit attribution.

`ActorContext` records the owner of every server-minted run, thread, and schedule, plus validated host-owned resource keys, in `flowsafe_resource_owners`. Runs fired by a schedule inherit the schedule owner; runs woken by a signal inherit the thread owner instead of the automated delivery principal. Operators and builders can access only resources owned by their principal. Reviewers and viewers can read existing resources, and admins can administer them. Routes resolve resource access before role errors and return `404` when the principal cannot see the resource.

Do not:

- accept deployment identity from a token, query, body, model result, signal, schedule, or forwarded header;
- use client-selected run, thread, subscription, or schedule ids, or accept a full resource id from an untrusted request;
- bind more than one organization's traffic to the same data-plane resource set;
- expose raw Durable Object namespaces or deployment stores from request scope.

Host routing belongs to the provisioning control plane. It must resolve a hostname to exactly one physical deployment before Flowsafe sees the request.

## Baseline configuration

| Name | Default | Behavior |
| --- | --- | --- |
| `DEPLOYMENT_TENANT` | None | Required provisioning tag. Protected routes return `503` unless it matches the D1 sentinel |
| `DEPLOYMENT_IDENTITY_SECRET` | None | Required internal credential. Worker-to-Durable-Object requests fail before storage unless it matches |
| `MAINTENANCE_ADMIN_SECRET` | None | Shared-secret credential. Execution-fence and inventory routes always return `503` when it is absent or malformed. Ensure-maintenance and maintenance-status relay fleet capabilities when `FLEET_MAINTENANCE_CAPABILITIES=required`; a local Maintenance object retains this secret for receipt signing |
| `APPROVAL_ACTOR_TOKENS` | Empty | Static verifier map. Empty means every authenticated route returns 401 |
| `APPROVAL_SLA_SECONDS` | `14400` | SLA assigned to new approval records |
| `APPROVAL_ALLOW_SELF_DECISION` | Unset | Separation of duties enabled. Accepts `true` or a comma-separated role list |
| `RUN_RETENTION_DAYS` | `30` | Age for terminal workflow snapshot purge; `0` makes a terminal run eligible once the object that started it has read the start's outcome |
| `START_IDEMPOTENCY_RETENTION_DAYS` | `RUN_RETENTION_DAYS` | Age for terminal start-reservation purge; keep it at least as long as callers may retry a key |
| `APPROVAL_RETENTION_DAYS` | `30` | Age for approved/rejected approval purge |
| `THREAD_RETENTION_DAYS` | Unset | Idle thread and message purge. Unset keeps conversations |

Invalid optional retention variables leave the destructive duty disabled and emit configuration audit rather than selecting a fallback TTL.

The checked-in advanced starter additionally configures:

| Name | Starter value | Behavior |
| --- | --- | --- |
| `THREAD_RETENTION_DAYS` | `90` | Idle thread and message purge |
| `NOTIFICATION_RETENTION_DAYS` | `30` | Terminal notification purge |
| `THREAD_STATE_RETENTION_DAYS` | `90` | Signal state and goal purge |
| `SCHEDULE_TRIGGER_RETENTION_DAYS` | `30` | Schedule fire-history purge |

## Routes

`createFlowsafeWorker()` composes host-supplied routes before its approval and run stages. Mount only the stages you configure.

### Baseline routes

```text
GET  /healthz
GET  /workflows
POST /runs
GET  /runs/:workflowId/:runId
POST /runs/:workflowId/:runId/resume
POST /runs/:workflowId/:runId/terminate
GET  /api/approvals
GET  /api/approvals/metrics
GET  /api/approvals/:id
POST /api/approvals/:id/claim
POST /api/approvals/:id/decide
POST /api/approvals/:id/delegate
POST /api/approvals/batch/decide
POST /api/stream/ticket
GET  /api/stream/hub
GET  /api/stream/run/:workflowId/:runId
```

The stream routes mount only when streaming is configured. The approval create route is off unless the host explicitly enables its capability-free form.

`POST /runs` accepts optional `requestContext`, a JSON object for non-reserved application values. A malformed shape or reserved key returns HTTP 400 with `reason: "reserved-context-key"`; the existing request-body bound still applies. A request-context value, `inputData`, `deadlineMs`, or any field of a resume body nested more than 256 levels deep returns HTTP 400, whatever its depth, before the route reserves a start key or forwards the body. Validation follows authentication and workflow authorization. The value reaches the run through the protected ordinary-start topology. Schedule starts use their verified stored target instead, including when that target omits context.

Keyed retries validate context and execute host policy again. A valid divergent value does not replace the winning run's stored context or start another run. See [request-context precedence and persistence](do-runner-design.md#request-context).

### Control-plane routes

The composed Worker mounts operational routes before tenant routers:

```text
GET  /admin/execution-fence
POST /admin/execution-fence
GET  /admin/inventory
POST /admin/settle-unprogressable
POST /admin/ensure-maintenance
GET  /admin/maintenance-status
```

The execution-fence and inventory routes require `Authorization: Bearer <maintenance_admin_secret>`. `MAINTENANCE_ADMIN_SECRET` must contain 32 to 256 visible ASCII characters and must differ from `DEPLOYMENT_IDENTITY_SECRET`. If the secret is absent, both routes return `503`; they never delegate authentication to a fleet capability.

The ensure-maintenance and maintenance-status routes relay the caller’s Ed25519 fleet capability when `FLEET_MAINTENANCE_CAPABILITIES=required`, including when a local Maintenance object has a receipt-signing secret. A configured secret must still be well formed and distinct from deployment identity. The Maintenance object verifies the capability; a raw maintenance secret does not substitute for it. Without the required-capability marker, these routes use shared-secret authentication.

The deployment-identity gate runs before every control-plane route, so a binding or sentinel mismatch still returns `503` before administration.

`GET` and successful `POST /admin/execution-fence` return `{ state, mutationEpoch, requireMutationEpoch, transitionRevision, proofKey?, proofRunId? }`, without internal receipts. Optional mode has epoch zero and `requireMutationEpoch: false`. Every newly applied administrative command increments the revision, including a same-state command. Proof-run binding changes neither counter.

`POST` accepts `{ expected, next, proofKey?, expectedMutationEpoch?, expectedRevision?, advanceMutationEpoch? }`. Supply both expected counters together as nonnegative safe-integer numbers. `advanceMutationEpoch` must be boolean when supplied; `true` requires the expected pair, increments the epoch once, and sets the sticky requirement in that same CAS. Ordinary state changes preserve the epoch and requirement. Invalid input returns `400`, and exhausted counters never wrap. The host owns state-transition policy; entering `proof-only` requires a path-safe proof key.

An upgraded CAS compares state, epoch, and revision. An exact retry succeeds only while that exact command is the last applied upgraded command, preserving any subsequently bound proof run and the write timestamp. Matching the resulting state is not enough. An intervening admin command invalidates the retry. A valid mismatch returns `409` with `reason.code: 'FENCE_CAS_CONFLICT'`, the full current reading, and `reason.conflict: 'expectation-mismatch'`.

Legacy `{ expected, next, proofKey? }` requests remain valid only before activation. They increment the revision, clear the previous upgraded receipt, and retain state-only ABA semantics. After activation, they return `409` with `reason.conflict: 'versioned-expectation-required'`. Storage failures, corrupt metadata, and write outcomes that strict readback cannot prove return `503` with `EXECUTION_FENCE_UNREADABLE`.

Administrative metadata does not establish final-write run or schedule protection. Activate the requirement only for deployments whose writers all carry a final-write epoch check; schedule mutations do, asserting the caller epoch before the state gate and revalidating it inside the mutation's own batch, so a write that races an advancing epoch is refused or reported as an unknown outcome, never silently accepted. Use an authoritative D1 binding for administration and ordinary reads; an unconstrained replica facade cannot satisfy the store's freshness contract. The [runner design](do-runner-design.md#execution-fence-and-start-reservations) describes schema recovery, proof binding, and the legacy-absence limitation.

Additive proof-identity columns preserve an active fence's epoch, revision, receipt, state, and timestamps. A complete stored proof identity includes its D1 prefix, workflow, run, and token. Admin reads and conflicts expose neither this identity nor its token; a newly applied admin command clears it with the proof-run binding, while an exact retry preserves it.

Runtime, approval and signal proof gates compare the complete stored generation. The [identity-data helpers](do-runner-design.md#validate-execution-identity-data) validate representations without changing caller authority; an admin reading or validated identity alone cannot authorize execution or establish owning quiescence.

`GET /admin/inventory` returns the category index. Add `?category=<category>&cursor=<cursor>&limit=<limit>` to page one category. Prove a drain only from `draining`: sweep every work category to empty twice, at least 60 seconds apart. A pending agent-inbox notification scheduled for later, or carrying no due timestamp, is work and keeps the proof open. Standing categories remain present by design, and persisted idle signals deliberately carry across the migration.

`GET /admin/inventory?category=abandoned-start-reservations` lists expired and abandoned unbound reservations. Its class is `informational`, so those rows can remain during a drain proof. A bound reservation continues to count as work until it settles.

Send `POST /admin/settle-unprogressable` with `MAINTENANCE_ADMIN_SECRET` as a bearer credential to run a settlement pass in `open` or `draining`. An optional JSON body accepts `{ olderThanMs?, key? }`. The age defaults to `300000` ms and must be a safe integer at least that large. The optional `key` scopes unbound abandonment. Bound settlement scans the deployment’s configured D1 namespace, and remote step expiry uses the configured tick’s scope.

Bound settlement checks claims in pages after 15 minutes or the requested age, whichever is greater. It settles claims with a terminal snapshot and claims for fenced workflow runs with an absent snapshot. An absent agent snapshot leaves its bound claim in the drain inventory because the Worker cannot verify snapshot persistence for the thread runtime.

The response contains `{ abandoned, settledBound, remoteSteps? }`. The counts report committed unbound abandonments and bound settlements. `remoteSteps` contains the configured `remoteStepExpiryTick` result when that step completes. A fence refusal returns `503` if no reservations changed. If any reservations changed before the refusal, the route returns `200` with the committed counts and the fence refusal in `error` and `reason`.

### Configure the trusted caller epoch

Set `mutationEpoch` on `createFlowsafeWorker()` to a nonnegative safe-integer number or a synchronous callback of the deployment environment. The factory captures the configured source once; each fetch captures its value before the first deployment-verification await. A callback must return a number or `undefined`, not a string, Promise or thenable. Invalid values return `400` before authentication or route work; invalid scalar configuration fails at construction.

`createActorResolver()` and `createPrincipalActorContext()` also accept a scalar epoch. Custom resolvers must derive it from trusted host or verified credential data, never a client-selected field.

The topologies stamp `x-flowsafe-mutation-epoch` for internal calls, replacing or removing incoming values. `createActorResolver()` refuses that header on public requests. Both Durable Object shells capture it before deployment verification and decode the captured value only afterward.

Fenced Runtime starts enforce the captured caller epoch at the initial D1 write and bind their generated execution identity with the winning claim and proof. Both hosts journal preparation and recover only exact owned generations. Generation-aware retention still requires implementation and acceptance before enabling artifact epochs across the deployment. An explicitly unfenced Runtime retains ordinary persistence and supplies no atomic fence guarantee.

Custom run-router idempotency wiring must supply the topology's private `persistedStart(workflowId, runId)` callback alongside its store, fence and liveness probe. It carries one observed identity/result internally; ordinary public status is not a substitute. Use `claimReservation`, `releaseReservation`, `associateReservation`, `bindPreparedStart` and `settleExecution` with their exact observations. The old run-only methods and HTTP rollback helper are removed.

The liveness callback must observe the owning execution surface and reject when that observation is unavailable. Returning `false` permits reclaiming an existing reserved key with no persisted result. The built-in topologies require a valid boolean response, and the agent host includes Core's retained stream registrations.

### Fence unattended producers

Configure a trusted artifact epoch for unattended work before enabling `requireMutationEpoch`. Use `mutationEpoch` on `createScheduleTick()`, `createWebhookRouter()`, and `SignalProviderHostWiring`; each accepts a number or a synchronous zero-argument callback. These producers capture the value at event entry, before asynchronous work. For notification dispatch, return an epoch-bearing `ActorContext` from `resolveContext()`; the tick captures it before reading due records. A subscription router uses the epoch from its trusted actor resolver.

Preserve the captured value when adapting a schedule start or signal to your host. Forward the start input’s `mutationEpoch` into the topology context and the schedule dispatch store. Never replace a delayed caller’s epoch with a fresh database reading. External request headers and bodies cannot choose this value.

Use the owned storage admission contracts at the write boundary:

- Pass `MutationEpochContext` to direct schedule fire, due-time and agent-dispatch claims. The D1 store requires transactional `batch()`. A refused fire claim must leave its next fire time and trigger records unchanged.
- For custom notification storage, implement `MutationEpochNotificationsStorage.createNotificationWithAdmission()` with an atomic fence and epoch predicate. An asynchronous precheck followed by an unconditional insert or coalescing update does not satisfy this contract. `D1NotificationsStorage` implements the capability; its direct create and operation-receipt methods also accept a context.
- Pass the captured context to subscription creation and removal. Subscription creation requires an open fence. Notification enqueue with an omitted or zero caller epoch remains available while draining when the stored epoch is zero. A positive or required epoch needs open admission for new enqueue. Removal retains its drain allowance but still requires the current epoch after activation.

Keep the original epoch with deferred work. Scheduled signal retries use the epoch retained with their fire; a new caller cannot obtain an agent-dispatch lease for an older fire. Restricted remote notification recovery preserves the invocation’s retained permit epoch, separate from permit generation. Generic new effects cannot acquire current authority through recovery.

Compatibility mode has epoch zero and allows an omitted caller epoch. After activation, missing, stale and future epochs refuse new authority. A typed `MUTATION_EPOCH_MISMATCH` or execution-fence refusal is retryable for provider delivery; an unrelated `409` is not. Authentic deferred webhooks receive `503`, and notification dispatch preserves delivery attempts on these refusals. Poll adapters must retain events that the deployment has not accepted.

Immediate owner notification delivery and delayed notification dispatch refuse when the fence requires an epoch or the captured caller epoch is positive. They lack atomic execution admission and return `503` with `EXECUTION_FENCE_UNREADABLE`. Owner ingestion refuses before creating an inbox record, including the generic Mastra path.

Existing pending inbox records remain retained. Nonowner record-only ingestion can enqueue through the owned storage capability, but enqueue success does not promise delivery. Do not enable required epochs for a workload that depends on the refused paths.

For a restricted remote notification effect already accepted by `RemoteStepJournal.admitNotificationEffect()`, pass its retained invocation through `NotificationOperationContext.admittedInvocation` to `createNotificationOnce()`. The store verifies the held operation’s provenance, projected notification and generation inside the receipt transaction. This permits accepted completion during proof-only or cutover; the supplied object alone grants no authority. Generic new receipt creation remains fence-gated.

Retained operation receipts remain readable and replayable after cutover; accepted schedule receipt settlement remains available. These operations do not grant permission for a new effect. The schedule tick itself skips closed-fence passes, including deferred reconciliation, so use the owning settlement APIs when reconciliation must finish while closed.

These contracts do not prove a safe rollout of historical binaries. Keep new authority closed while upgrading writers, account for in-flight work, and verify the deployment’s final-write boundaries before advancing its epoch. Local storage tests do not establish production cutover or quiescence.

### Advanced routes

```text
GET    /agents
POST   /agents/:agentId/runs
GET    /agents/:agentId/runs/:threadId/:runId
GET    /agents/:agentId/runs/:threadId/:runId/stream?offset=N
POST   /agents/:agentId/runs/:threadId/:runId/terminate
POST   /api/threads/:threadId/message
POST   /api/threads/:threadId/queue
POST   /api/threads/:threadId/signal
POST   /api/threads/:threadId/state
POST   /api/threads/:threadId/notification
PUT    /api/threads/:threadId/goal
GET    /api/threads/:threadId/goal
PATCH  /api/threads/:threadId/goal
DELETE /api/threads/:threadId/goal
... schedule CRUD and trigger-history routes under the configured schedule base
... background-task routes under the configured task base
... subscription CRUD under the configured subscription base
... provider webhook routes under the configured webhook base
```

The agent host has no public resume route. An approval decision resumes the original authorized requester through the persisted `agent-thread` target. The agent event stream uses authenticated newline-delimited JSON with an offset cursor. If its short-lived replay cache is unavailable, the stream returns 409 and the client reads the authoritative status route.

Other route factories accept a `basePath` when the exact public prefix is host-specific. The generated [API reference](https://proofoftechorg.github.io/anchorage/) documents each option.

## Host composition

`createFlowsafeWorker()` owns the common fetch and maintenance-duty pipeline. It verifies deployment identity before protected routes or maintenance administration. Supply deployment-specific behavior through its typed seams:

- `workflows` and `systemPrincipalId`
- `buildVerifier`
- `maintenance` intervals
- `preRoutes` for deployment-specific routes
- `beforeStart` and `beforeResume` for budgets or other final mutation policy. `beforeResume` receives `resume` for `/resume` or `restart` for `/resume-paused` as its final argument.
- `buildAgentRouter` for the metadata-only public catalog and run routes
- `buildResumeRun` to compose approval-only agent resume with generic workflow resume
- `notify` for reviewer delivery
- `humanNotifications` for durable reviewer delivery
- `artifactStore(env)` to build the R2 purger from the current invocation and pair artifact deletion with snapshot retention
- `storageTablePrefix` to target the same prefix-aware D1 tables as runtime storage
- `backgroundTasks` for task cleanup
- `buildSignalRouter`
- `buildObjectiveRouter`
- `buildScheduleRouter`
- `scheduleTick`
- `notificationTick`
- `extraPurgeDuties` for deployment-owned domains

Use the exported router and topology factories rather than recreating their gate order.

The start policy receives the validated application context. The requester resolver receives the request and the parsed workflow target.

| Composition | Start policy | Requester resolver |
| --- | --- | --- |
| Direct router | `beforeStart(context, workflowId, inputData, requestContext)` | `resolveRunRequester(context, request, target)` |
| Composed Worker | `beforeStart(context, env, workflowId, inputData, requestContext)` | `resolveRunRequester(context, env, request, target)` |

Omitted context arrives as `undefined`. Existing hooks with fewer parameters remain compatible. The hook returns `Promise<void>`; reject a start by throwing a caller-safe `RunRouteError`. Its return value does not supply context. Apply business attribution rules here before the router chooses a new start or keyed replay.

Set `runRequesterRoles` on either configuration to choose which roles may start with a resolved requester. See [Start a run on behalf of a human](approval-system.md#start-a-run-on-behalf-of-a-human).

## Alarm-driven maintenance

The fixed maintenance Durable Object schedules these independent duties:

1. Run deadline expiry
2. Approval SLA sweep
3. Retention purge
4. Schedule fire tick, when enabled
5. Notification dispatch, when enabled
6. Human notification delivery, when enabled
7. Remote-step notification recovery, when enabled
8. Remote-step expiry, when enabled

Each alarm persists its successor before running the duty with the earliest due time. Duties with the same due time run in the order listed above. If several duties are due, the object schedules an immediate follow-up alarm.

Within the purge invocation, each domain is failure-isolated:

- terminal workflow runs, with paired artifacts when configured;
- decided approvals;
- idle threads and their messages;
- terminal notifications;
- thread state and goals;
- schedule trigger history;
- terminal background tasks;
- host-owned extra duties.

For [durable human notifications](approval-system.md#durable-delivery), configure `humanNotifications.deliver` to return the delivery function for the current environment. Set `maintenance.humanNotificationIntervalMs` to an integer of at least 2 ms and pass `humanNotifications` in the runner lifecycle configuration as well. The approval D1 binding must support transactional `batch`. Flowsafe creates `flowsafe_human_notification_intents` on demand.

The duty runs while the execution fence is `open` or `draining` and processes up to 25 intents per tick. Each tick stops waiting after half the configured interval, rounded down, or 20s, whichever is shorter. Pending intents appear as `pending-human-notifications` in the drain inventory, including those awaiting a retry or held by a delivery claim. Read `nextHumanNotificationAt`, `lastHumanNotificationAt`, `lastHumanNotificationAttemptAt`, and `lastHumanNotificationError` at `GET /admin/maintenance-status`.

If your host uses a remote-step journal, configure `remoteStepExpiryTick` to return `createRemoteStepExpirySweep({ journal })` from `@proofoftech/flowsafe/host-kit`. If the runner overrides `workflowRemoteStepHost`, pass the same object as `host`; see [close notifications](do-runner-design.md#notify-the-host-when-an-invocation-closes). Set `maintenance.remoteStepExpiryIntervalMs` to a positive integer in milliseconds. Configure both settings to enable the duty. The duty runs while the execution fence is `open` or `draining`.

Read `nextRemoteStepExpiryAt`, `lastRemoteStepExpiryAt`, `lastRemoteStepExpiryAttemptAt`, and `lastRemoteStepExpiryError` at `GET /admin/maintenance-status`. The `remote-step-expiry` log reports settlements, replays, skipped live runs, suspended runs, invocations that only the host can settle and that no pending close lists ([`awaitingHost`](do-runner-design.md#settle-invocations-reported-in-awaitinghost)), and refusals. The sweep’s `limit` defaults to 16 settlements and accepts integers from 1 to 100.

Provisioning must authenticate `POST /admin/ensure-maintenance` after deployment. The drift watchdog reads `GET /admin/maintenance-status` and re-arms a missing or stale alarm. Provider polling and background recovery also use Durable Object alarms.

## Storage lifecycle

TTL retention, authorized domain deletion, and deployment decommissioning are separate mechanisms. A TTL removes only eligible terminal or idle data. An authorized API operation can delete standing configuration. Decommissioning deletes the physical resource set after traffic and credentials are revoked.

| Domain | Retention rule |
| --- | --- |
| Workflow snapshots | Terminal-only TTL; suspended and running rows stay |
| Approvals | Approved/rejected-only TTL; open rows stay |
| Human notification intents | Approval retention TTL for delivered and failed intents. Intents also expire when their approval record is removed |
| Threads and messages | Opt-in idle-thread TTL; messages delete with the thread |
| Resources and working memory | No TTL; explicit host teardown or deployment decommissioning |
| Notifications | Opt-in terminal-row TTL; pending rows stay |
| Thread state and goals | Opt-in `updatedAt` TTL |
| Schedules | No TTL; authorized deletion or deployment decommissioning |
| Schedule triggers | Opt-in fire-history TTL |
| Background tasks | Terminal-state TTL |
| Provider subscriptions | No TTL; authorized deletion or deployment decommissioning |
| `flowsafe_execution_fence` | Singleton deployment state, epoch, requirement, revision, and private last-command receipt; no TTL. Only legacy absence reads as optional `open` |
| `flowsafe_start_idempotency` | Terminal reservations, including abandoned ones, remain for at least the run-summary horizon, then purge with run retention |
| `flowsafe_resource_owners` | Run retention and schedule deletion release their claims. Thread and resource claims require explicit host teardown or deployment decommissioning |
| R2 artifacts | Delete with the owning snapshot purge and deployment decommissioning |

Decommission the whole physical resource set after revoking traffic and credentials. There is no in-database organization purge. Build the retention artifact store from the current invocation's R2 binding and use the same bucket as runtime writes. Artifact deletion precedes snapshot deletion; a factory or deletion failure preserves the row for retry.

When `init()` or `createD1Storage()` receives `tablePrefix`, pass the same value as `storageTablePrefix` to `createFlowsafeWorker()`. The shared rule accepts an empty prefix or requires an ASCII letter or underscore first, followed by ASCII letters, numbers, or underscores. The prefix can contain at most 39 characters so every final Mastra table identifier stays within its 63-character limit. Maintenance applies it to workflow snapshots, threads/messages, background tasks and their snapshots, notifications, thread state, and schedule-trigger history. All six exported low-level purge functions validate the same contract before preparing D1 statements. Approval, resource-owner, deployment-sentinel, subscription, and other fixed-schema tables remain unprefixed. A valid but mismatched value targets a different table family; Flowsafe does not auto-discover it.

Host-owned notification effects register one receipt-writing table prefix and one receipt limit in the deployment's D1 database. The default limit is 100,000 retained receipts; a deployment can set a lower limit. Existing receipts remain available for replay at the limit. Ordinary notification storage can still use other prefixes, but those prefixes cannot write operation receipts in the same deployment.

To upgrade a deployment with retained operation receipts:

1. Lock its execution fence and wait for earlier receipt writers to finish. Keep every Worker and Durable Object that can write the D1 database under exclusive deployment control.
2. Inspect the D1 tables ending in `flowsafe_notification_operation_receipts`. If more than one prefix has retained rows, leave the fence locked and resolve the histories before enabling effects. Do not delete receipts to meet the limit.
3. Deploy the version that registers receipt scope to every writer of that D1 database. Set one prefix and one limit across those writers. Check the active versions before unlocking. An older writer can bypass the registration, so do not run mixed versions with the fence open.
4. Unlock the fence. The first new receipt operation registers the prefix and limit; later writes with a different value fail closed. Check the `flowsafe_notification_receipt_scope` row after the first operation. Fence the deployment again before any rollback to an older writer.

Idle-thread retention does not release thread or resource ownership. A thread can still have an agent binding, schedule, subscription, goal, or other standing wake source after its idle memory rows expire. An explicit host teardown must remove every authoritative standing record before it calls `ActorContext.releaseResource()` for the thread and resource claims.

## Egress and process execution

Breakwater's `runtime.fetch` protects only requests sent through that injected fetch. Route compatible SDK transports through it. Enforce socket-level policy with Cloudflare account controls, network architecture, or a separate proxy.

Claude Code and Codex connectors execute on Node, edit the configured workspace, and can run commands allowed by those CLIs. The built-in timeout tears down the inherited POSIX process group or Windows process tree, but it is not a process sandbox. Put them in a dedicated checkout or container, apply filesystem and process boundaries, pass `cwd` from trusted host configuration, and keep human approval enabled. See [Agent CLI connectors](agent-cli-connectors.md).

## Deployment validation

Before exposing traffic:

1. Run repository typecheck, tests, build, docs checks, and workerd spike.
2. Run the starter smoke test against a deterministic model.
3. Verify no route works without authentication except `/healthz` and
   explicitly configured signature-verified webhook routes.
4. Verify forged deployment, actor, role, and retired `x-flowsafe-tenant` headers cannot influence trusted context.
5. Verify a foreign run, thread, agent, or binding mismatch returns 404 without model or connector execution.
6. Confirm no public agent raw-resume route exists.
7. Kill the local Worker while an agent run is suspended, restart it, approve as a different reviewer, and confirm the connector runs once as the original requester.
8. Evict the agent stream cache and confirm the stream returns 409 while status remains available.
9. Verify the maintenance, provider, and background-task alarms emit a success or contained failure event.
10. Confirm Queue retries and dead-letter handling against a failing SIEM endpoint.
11. Confirm retention deletes matching artifacts and leaves live rows.
12. Exercise deployment decommissioning against a non-production resource set and confirm no Worker, route, D1 database, Durable Object namespace, R2 bucket, Queue binding, or secret remains attached.
13. Bind a scratch Worker to a database carrying a different sentinel and confirm protected requests fail with `503` before any application record is read.
14. Bind a scratch Worker namespace to another deployment's Durable Objects and confirm its different internal credential is rejected before object storage is read.

Operational procedures are in [Operations runbook](operations-runbook.md).
