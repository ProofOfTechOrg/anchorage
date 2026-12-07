# Durable agents

Flowsafe can run Mastra durable agents through the same `RunnerRuntime` that drives workflows. This keeps agent legs inside the run-id, request-context, approval-grant, snapshot-provenance, audit, and retention boundaries instead of creating a second execution path.

This surface is supported and opt-in: it is tested and covered by package compatibility guarantees, but the host must explicitly wire the required routes, bindings, storage domains, or scheduled duties.

Use the advanced starter in [`packages/agent-starter/`](../packages/agent-starter/README.md) for a consumer-sized composition. The baseline Worker in [`packages/flowsafe/deploy/`](../packages/flowsafe/deploy/README.md) remains the smaller workflow-and-approval starting point.

## Runtime topology

```text
authenticated Worker
  |
  +-- run routes ------------> one runner DO per run
  |
  +-- thread topology -------> one thread DO per server-minted thread
  |                               |
  |                               +-- runtime-driven durable agent
  |                               +-- message/signal/state/notification routes
  |                               +-- active-run registry and idle wake
  |
  +-- provider topology -----> one singleton provider host DO
  |
  +-- live routes -----------> one singleton hub DO
  |
  +-- D1 --------------------> snapshots, memory, inbox, state, schedules,
                                  tasks, subscriptions, approvals
```

Address thread and provider Durable Objects through the exported topologies. Do not forward the inbound request directly to a raw namespace stub.

## Host a guarded agent catalog

Use `@proofoftech/flowsafe/agent-host` for a public agent surface. Each catalog entry couples public metadata to a Breakwater `GuardedAgentHandle`:

```typescript
interface AgentModule {
  meta: {
    id: string;
    title: string;
    description: string;
    allowedRoles?: readonly ApprovalRole[];
    requiredPermissions?: readonly Permission[];
    allowedAutomation?: readonly {
      kind: 'service' | 'agent' | 'system';
      entryPaths: readonly AgentEntryPath[];
    }[];
  };
  agent: GuardedAgentHandle;
}
```

`allowedRoles` governs authenticated humans. `allowedAutomation` governs everything else, and **an omitted or empty list denies every automated entry.** A schedule tick, a signal-provider delivery, a notification dispatch, or a delegating agent reaches an agent only if that agent names the principal kind together with the exact entry path. Naming the path and not just the kind is what stops an agent that may fire on a schedule from also accepting webhook-delivered signals.

`AgentMeta.requiredPermissions` adds server-derived authorization for both human and automated principals. The list uses all-of semantics: the principal must hold every listed `Permission`. Each identifier contains two or more lowercase ASCII segments separated by dots. Every segment starts with a letter and continues with letters or digits. The complete identifier contains 3 to 200 characters.

Catalog construction rejects `requiredPermissions` when it is not an array, is empty, contains duplicates, or contains a malformed identifier. Omit the field to preserve role and automation authorization without a permission resolver.

`approval.resume` is never declared: resuming is implied by the kind that started the run. Requiring hosts to list it would mean an automated run that suspends for approval is stranded the moment a human approves it. A kind removed from the declaration entirely can still no longer resume.

The guarded handle must agree. `createGuardedAgent({ allowedPrincipalKinds })` decides which kinds may execute at all, and catalog construction refuses a module whose declared automation kinds differ from it — so a host cannot advertise automation Breakwater will refuse, or register an automation-capable agent its catalog will never route to.

```typescript
// An agent driven by a schedule and by provider deliveries.
allowedAutomation: [
  { kind: 'system', entryPaths: ['schedule.fire', 'notification.dispatch'] },
  { kind: 'service', entryPaths: ['signal.notification'] },
],
// and on the guarded agent:
allowedPrincipalKinds: ['human', 'system', 'service'],
```

Pass a server-owned `PrincipalPermissionResolver` through `ThreadAgentHostOptions.resolvePrincipalPermissions`. The resolver receives only the trusted `ExecutionPrincipal`. It returns a `PrincipalPermissionResolution` with effective permissions and the policy snapshot's `policyVersion`:

```typescript
import {
  type AgentModule,
  createThreadAgentHost,
  type PrincipalPermissionResolver,
} from '@proofoftech/flowsafe/agent-host';

function createReportAgentModule(): AgentModule {
  return {
    meta: {
      id: 'report-agent',
      title: 'Report agent',
      description: 'Builds and reads reports',
      allowedRoles: ['operator'],
      requiredPermissions: ['agents.report.run', 'reports.read'],
    },
    agent: createReportAgent(),
  };
}

const resolvePrincipalPermissions: PrincipalPermissionResolver =
  (principal) => ({
    permissions: principal.kind === 'human'
      ? permissionsForRole(principal.role)
      : permissionsForPrincipal(principal),
    policyVersion: accessPolicyVersion,
  });
```

The host installs the resolver beside its catalog module builder:

```typescript
const agentHost = createThreadAgentHost({
  ...threadHostOptions,
  buildModules: () => [createReportAgentModule()],
  resolvePrincipalPermissions,
});
```

The resolver can map a human role or an automated identity to the same `Permission` vocabulary. Keep `permissionsForRole`, `permissionsForPrincipal`, and `accessPolicyVersion` in trusted host configuration. Have `createReportAgent()` construct a fresh agent because each thread Durable Object wraps its own agent.

The thread host refuses a start containing a `role: 'system'` message or call-level provider options outside `assertAcceptedCallProviderOptions()` with `400`, before authorization or any write. For a threadless schedule fire, those call-level options come from its stored target; a refused fire records `failed` and the schedule advances. Put per-agent provider options on the agent's model entry (`model: [{ model, providerOptions }]`), which Mastra merges with precedence.

The thread host evaluates required permissions only after the human-role or automated-entry gate succeeds. For a permission-requiring agent, a thrown or rejected resolver call or malformed output refuses the entry with 503 so an automated caller such as the schedule tick retries it. A missing resolver or unsatisfied permissions refuse the entry with 403. Malformed output is a non-object resolution, a permission set that is not an array of canonical identifiers, or a `policyVersion` that is blank, longer than 200 characters, or contains ASCII control characters. Duplicate identifiers in the resolved set are tolerated because a repeat cannot change an all-of decision. A resolver failure surfaces only the generic audit reason `permission resolution failed`, so log failures inside the resolver itself.

A configured resolver runs on every authorized entry, including role-only agents, because its resolution is also the input to connector authorization. The host projects it into the run's derived request context as `breakwater.principalPermissions` on every start and resume leg — an explicit `null` when no resolution exists, so a resume retires a stale persisted projection instead of inheriting it. A connector that declares `PermissionManifest.requiredPermissions` enforces its own all-of list against that projection inside Breakwater, before its dry-run branch and approval grant. A role-only agent does not require the resolver: a failed resolution still starts the run, records an `agent.permissions.resolve` error event, and leaves the projection `null`, so permission-declaring connectors inside that run fail closed.

Permission authorization audit detail includes `requiredPermissions` and `permissionPolicyVersion`. The policy version is `null` when no valid resolution exists. The event does not include the effective permission set or identity-provider groups.

The Worker receives metadata only. The thread Durable Object constructs the complete module because its model, storage, runtime, pub/sub, connector, and database objects belong to that instance.

Catalog construction also rejects path-unsafe or duplicate ids, empty descriptions, invalid role lists, metadata/handle id mismatches, metadata roles that differ from the guarded handle, and automation declarations that name a human kind, an unknown entry path, `approval.resume`, a repeated kind, or a kind set differing from the guarded handle. An omitted role list uses `RUN_START_ROLES`; an omitted automation list denies all automated entry.

Mount `createAgentRouter()` through `createFlowsafeWorker({ buildAgentRouter })`. It exposes:

| Method and route | Purpose |
| --- | --- |
| `GET /agents` | List the registered metadata and authenticated actor |
| `POST /agents/:agentId/runs` | Mint ids and start a guarded durable run |
| `GET /agents/:agentId/runs/:threadId/:runId` | Read authoritative durable status |
| `POST /agents/:agentId/runs/:threadId/:runId/terminate` | Cancel a durable agent run |
| `GET /agents/:agentId/runs/:threadId/:runId/stream?offset=N` | Observe authenticated newline-delimited JSON events |

Every authenticated role may list agents. Run inspection follows resource ownership: the owning principal, reviewers, viewers, and admins may read a run; another operator or builder receives `404`. Starts require both `RUN_START_ROLES` and the agent's effective roles. There is no public agent-resume route.

The start body accepts only `{"prompt":"..."}`. The router caps the raw UTF-8 body at 16,384 bytes, requires non-whitespace prompt content, preserves that content, and rejects ids, trusted context, overrides, unknown fields, and prototype meta-keys.

An agent start refuses with HTTP 400 a caller message list, client context value or `providerOptions` value nested more than 256 levels deep, scheduled starts included. The message list counts as one level, and each client context value and each `providerOptions` value is checked on its own. The bound does not apply to the thread history memory recalls into the run. A run whose state cannot be stored, because a tool result or a recalled message nests past the depth SQLite's JSON functions parse, fails at once with `errorEnvelope.code` `RUN_STATE_NOT_STORABLE`, the runner publishes the run's terminal `error` event, and the thread is released. The refused write can come after the loop has finished, so the run's stream can end with a normal `finish` event: read the run's status, not its stream, for the outcome. While memory recalls such a message, every start on that thread fails the same way: continue on a new thread, or delete the message from the thread's memory.

Each stream line contains the next reconnect cursor and one event. Replay depends on the configured Mastra cache and is not process-restart durable. When the durable run exists but its replay cache does not, the stream route returns 409 and the client must use the status route. A run that the terminate route cancels ends its stream with an `error` event.

Approval records store an `agent-thread` target with the agent, thread, resource, and original authorized principal. `createAgentApprovalResumer()` re-authorizes that stored principal against the current catalog: a human against the agent's roles and an automated principal against its `allowedAutomation` declaration on the `approval.resume` entry path. The thread host then enforces any `requiredPermissions` through the current resolver policy. It reconstructs the guarded module after eviction and resumes as the original principal. Before resume, the wrapper rebuilds Mastra's local and global run registries from fresh trusted context. Rehydration invokes only the `processInput` hooks of Breakwater's reserved RBAC step and, when the guarded agent's memory processors do not resolve, its reserved memory-error step, then installs the complete input, LLM-request, and output processor lists for resumed loop execution. It does not replay application or policy `processInput` hooks. An authorization denial or memory resolution failure stops before registry installation, observation, or tool execution. The run stays suspended, and the resume can be redriven once memory resolves. The reviewer identity remains attached to the approval decision. A resume of a run that has ended, cancelled and timed-out runs included, answers `409` with `reason.code` `RUN_NOT_SUSPENDED`, which `DecideResult.resume.code` reports, when it resumes as the principal that started the run; any other principal gets `404`, and so does every principal for an ended run an earlier version stored without an execution owner. The wrapper observes the resumed run from the run stream's current position. If it suspends at another approval, it stays the thread's active run until the next decision, as at its first suspension. Its thread registration completes when the run reaches a terminal outcome, or when a resume fails after rehydration and the run is no longer suspended or a cancellation or timeout refused or cut the leg; a run that ends failed, cancelled or timed out, or such a failed resume, gets a terminal error event, which is `RunCancelledError` or `RunTimedOutError` when a cancellation or timeout recorded while the resume prepared refuses it, or cuts it in this isolate and the resume then throws; a run whose final write was refused after its stream delivered `finish` keeps that `finish`, and its status is authoritative. A start or resume that fails while the run stays suspended with nothing recorded to end it, after a transient storage failure for example, publishes no terminal event: the run, its stream and its thread registration stay as at a suspension until the next resume or a terminate ends them. The resume and `streamUntilPersisted()` still answer with the error; the thread host's start route answers such a start with the run's suspended state, as its start recovery does for any start whose run it can read. This needs the run's status read to succeed after the failure; when that read fails too, the leg publishes its error and its thread registration completes.

On Mastra's durable loop, output policies, including hold-back's terminal classification, stop the stream a subscriber receives. Mastra logs a result-phase refusal. The thread message it saves and the result it returns come from model output and are not filtered by output policies.

## Use the lower-level durable wrapper

`createFlowsafeDurableAgent()` is available for compatibility. Create an ordinary Mastra `Agent`, then wrap it:

```typescript
import { Agent } from '@mastra/core/agent';
import {
  createFlowsafeDurableAgent,
  DURABLE_AGENTIC_LOOP_WORKFLOW_ID,
} from '@proofoftech/flowsafe/agent-runner';

const baseAgent = new Agent({
  id: 'operations-agent',
  name: 'Operations agent',
  instructions: 'Act only through the supplied connectors.',
  model,
  tools,
});

const durableAgent = createFlowsafeDurableAgent({
  agent: baseAgent,
  runtime,
  threadRuntime: mastra.agentThreadStreamRuntime,
  maxSteps: 12,
});
```

`createFlowsafeDurableAgent()` registers Mastra's `durable-agentic-loop` workflow on the supplied runtime. Its `stream()`, `generate()`, and `prepare()` entry points require a host-minted opaque run id. Only a start registered through `streamUntilPersisted()` reaches `RunnerRuntime`; an unregistered start fails terminally after a bounded, best-effort attempt to preserve its input, decided by the guarded input chain's verdict. A registered start whose caller Breakwater's RBAC gate refuses during preparation never reaches `RunnerRuntime`: the wrapper rejects it with status 403 and creates no run, so the thread host answers 403 and a refused automated fire records `failed`. Other preparation refusals still enter the loop, whose first step stops on the refusal.

If Mastra's isolate-wide run registry (1,000 entries) evicts one of those other refused starts' entries between preparation and the first step, that step misses the refusal: the loop runs on the thread's retained history within its step budget, uses tools under their configured gates, saves its response, and the caller sees a successful run. The caller's refused input is not sent, but system messages an input processor added or rewrote can remain in the prompt.

When no input processor refused an unregistered start, its prepared input is preserved. When the start's input is a created signal, the call carries neither a host ticket nor a request context, and Breakwater's RBAC gate refuses the start, the signal is kept as received even if Mastra's isolate-wide run registry evicts the start's entry. Mastra starts such a call when it drains a signal after a run registered through `resumeViaRuntime()` completes: the drain inherits that run's options, which carry no request context, and the gate refuses it for its missing actor without reading content. On a guarded agent such a start has no actor, so the gate refuses it before any application input processor runs. Host code that calls `stream()` the same way, with a created signal or an object carrying the signal brand as input, has that input kept when the gate refuses it. After any other refusal nothing is preserved, so on a guarded agent content an input policy or processor refused never reaches the thread. Preservation is skipped when the thread is missing, memory is explicitly read-only, or the signal is transient. `prepare()` remains an initial-execution API and runs the full initial processor chain. `resumeViaRuntime()` uses the dedicated registry rehydration behavior described above.

The trusted host calls `streamUntilPersisted(messages, options, requestedBy, requestedByKind, attemptToken, scheduleDispatch, idempotencyKey, authority)`. The eighth argument is required; pass explicit `undefined` for unused positional options. Its `AgentStartAuthority` type is exported only from `agent-runner`. It carries the initiating owner, agent and thread identity, threaded mode, optional caller epoch, separate resource-owner guard and original successful start-reservation claim when keyed.

A host that calls `streamUntilPersisted()` itself applies Breakwater's `assertNoGuardedSystemMessages()` to the messages and `assertAcceptedCallProviderOptions()` to the call-level provider options first, as the thread host does. This direct path bypasses the guarded handle's checks. The wrapper still applies the [durable call-option restrictions](#durable-call-options).

The bridge captures that authority before streaming and keeps it out of Core input, stream options and public JSON. It preserves the original method caller's requester identity even when a schedule or thread has a different resource owner. Mutable caller objects cannot replace the captured values after an await.

The `onPreparedStartIdentity` property must exist on the authority. Managed hosts supply an awaited callback that persists the prepared execution identity before initial admission; direct integrations may explicitly omit the callback with `undefined`. A placeholder callback does not establish a durable journal. Runtime generates a v2 execution token independently of the host's leg token and acknowledges the persistence waiter only after observing the matching nonpending durable outcome.

Both threaded and ephemeral agent starts use exact preparation journals and preserve the actual source owner separately from the initiating principal. Recovery after eviction reconstructs the actual wrapper before reading its workflow, without a synthetic request principal. A valid pending generation stays unresolved; prepared-unfenced absence or pending state cannot authorize initial repair. Terminal reservation settlement precedes approval, dispatch, owner and lifecycle cleanup, with exact journal clearing last.

Owner recovery repairs a prepared start whose run row is still pending by the [start recovery rule](do-runner-design.md#use-explicit-initial-admission-scopes). On storage whose capability implements `touchRun`, as `FencedWorkflowsStorageD1` does, it waits until the row has gone six minutes without a write and stamps the repair, so the settled-row guard refuses a later write from a leg that outlived it; otherwise it repairs at once and does not stamp. An executing agent leg sets its row's `updatedAt` every 30 seconds, so a start whose leg stopped reads `StartOutcomeUnknown` about six to seven minutes after its last touch. When the start route sees its own leg fail in the object, it repairs at once and stamps. Until the repair the thread stays blocked, the run's status and terminate routes and a schedule dispatch status read answer `503 RUN_START_PENDING`, and the thread's alarm keeps the start's journal and logs an `agent-start-recovery-pending` line while it recovers the others. A journal whose recovery fails for another reason is kept and logged as an `agent-start-recovery-failed` line; the wake still recovers the other journals and then reports the failure. A keyed start replay answers `503 IDEMPOTENT_START_PENDING` only while the start is live in the thread object's current isolate. For a start whose leg stopped or runs on another instance it answers `409 IDEMPOTENT_START_UNRESOLVABLE` until the repair, so re-probe an agent start for at least seven minutes after its last activity before you choose a fresh key. Roll back to 0.24.x only after agent starts drain, as the [operations runbook](operations-runbook.md#deploy) describes.

A deploy from a flowsafe version earlier than 0.25.0 leaves outgoing agent legs that do not touch their row. When such a start goes more than six minutes without a write, the thread object repairs it as `StartOutcomeUnknown` and stamps the repair. From 0.24.x the settled-row guard then refuses the outgoing leg's final write, unless the run's stored snapshot is one SQLite cannot parse, such as one nested more than 1,000 levels deep: the 0.24.x guard writes over such a row. From a version earlier than 0.24.0 the outgoing leg writes without the guard, so its write can land over the repair after the journal and ownership are gone. A leg on another instance whose touches fail for six minutes, for example during a D1 outage, is repaired and stamped the same way, and [Interrupted legs](do-runner-design.md#interrupted-legs) describes how that leg then ends. A leg in the thread object's current isolate is never repaired.

When another instance has settled a run whose agent leg is still running, for example a terminate handled by the new instance during a deploy, the leg's next touch, within about 30 seconds, aborts it. A leg aborted this way ends the run's stream with the error of the run's stored outcome, `RunCancelledError` for a terminate, while the run is still stored and its status can be read; otherwise it ends the stream with the leg's own error. A leg run by a flowsafe version earlier than 0.25.0 is not aborted at all, and one run by a version earlier than 0.26.0 is not aborted over a stored snapshot SQLite cannot parse, such as one nested more than 1,000 levels deep, so its next write lands over the settlement. A leg that completes after the terminate recorded its intent is recorded as cancelled all the same, unless an earlier flowsafe version runs that leg, so a cancelled agent run may have made every model and tool call, with their effects, and cleanup still settles an executing agent-schedule receipt as discarded. Check a cancelled run's effects before running its work again. The abort reaches the model call and the tool calls in flight. A start leg uses the abort controller Mastra registers for the run, which also carries any `abortSignal` the caller passed, and a resumed leg registers one with its rehydrated run. A terminate that the agent's own thread object handles cuts the same calls. A tool stops mid-call only if it passes the `abortSignal` it receives to its own I/O, so pass it on. A call the abort cuts may already have taken effect, and its error does not always show that an abort cut it, so a tool that retries after an error should check `abortSignal.aborted` first. A keyed Breakwater connector call that throws after its signal fired keeps its idempotency key reserved until stale takeover or operator recovery, and a call with that key meanwhile is refused with `IDEMPOTENCY_CONFLICT`.

A host that ends an agent run itself, with `RunnerRuntime.cancelActiveExecution()` followed by `terminate()`, `terminateAsPrincipal()`, `timeOut()` or `timeOutAsPrincipal()`, calls the wrapper's `releaseEndedRun(runId)` after each such transition, once every `streamUntilPersisted()` and `resumeViaRuntime()` call for that run in the isolate has settled. It acts only on a run the isolate still holds whose stored status is `cancelled` or `timed_out`, so calling it after every transition is safe. Without it, a run that was suspended in the isolate when it ended keeps its stream open with no terminal `error` event and its registry entries in memory, and a threaded run keeps its thread active, so signals sent to the thread queue into the ended run. For an agent run, the terminal cleanup that [Runner and storage](flowsafe-architecture.md#runner-and-storage) describes runs only in the thread host, in its terminate route and its owner recovery: a direct host's transition records the run's end and runs none of that cleanup.

The blocking-run scan and new run-record installation share the same lock, including on an already bound thread whose ownership is committed. Recovery validates a keyed journal's reservation-store configuration before bookkeeping and rechecks the complete journal after storage waits before releasing reservations.

Ordinary v1 and absent-provenance runs retain validated status, resume and lifecycle completion. Their mode, binding, canonical run record and saved principal pass the same normal host checks. Only a confirmed raw terminal outcome with no recovery journal and no active owning execution permits legacy record cleanup. These compatibility reads supply no generation identity or start-key settlement authority. During termination, the canonical record remains until lifecycle completion confirms.

Protected keyed replay reads the actual wrapper's workflow once and pairs its public envelope with that observation's identity. A terminal ephemeral run does not need a retained thread binding to replay. Optional stored context may be pruned, but present selectors must agree with the original agent/thread/mode. The execution token, raw snapshot, claim and recovery journal remain internal. Proof-only signal delivery retains the selected generation through policy and memory waits and checks the active run again immediately before delivery.

The wrapper fixes its agent-level pub/sub at construction to `pubsub ?? runtime.pubsub`, or its own stream bus when both are absent. From its first start, every threaded run registers on the state that signal delivery and the run's drain read. A resumed run registers there when `threadRuntime` is passed. The constructor throws a `TypeError` when the wrapped agent has a pub/sub of its own that differs. The wrapper sets the wrapped agent's pub/sub, so that pub/sub follows the last wrapper constructed over the agent: do not wrap one agent in two thread Durable Objects that are live at once.

### Durable call options

For a guarded agent, `stream()`, `streamUntilPersisted()`, `generate()`, and `prepare()` check every call-level option before Mastra runs, and `resumeViaRuntime()` checks its `memory` the same way. A refused option throws a `TypeError`, even when its value is `undefined`.

Mastra would apply these refused options outside what the guarded agent fixes at construction:

- Options that put text before the model outside the input policies: `instructions`, `system`, `context`, `autoResumeSuspendedTools`, `onIterationComplete`, `isTaskComplete`
- Options that add or replace the model, tools, hooks, processors, or their settings: `model`, `clientTools`, `toolsets`, `hooks`, `delegation`, `versions`, `inputProcessors`, `outputProcessors`, `errorProcessors`, `prepareStep`, `scorers`, `transform`, `requireToolApproval`, `backgroundTaskPolicy`, `maxProcessorRetries`, `eagerToolExecution`
- Options that supply identity claims or execution ownership: `scopes`, `stepOwner`
- Options that release or save output outside the output policies: `structuredOutput`, `includeRawChunks`, `onChunk`, `experimentalTransform`, `savePerStep`. For `structuredOutput`, use a [guarded object workflow](#structured-output).

An own `__proto__` property is refused too: Mastra's option merge would make its value the prototype of the options it resolves.

A caller-supplied `requestContext` must contain no key starting with `mastra__` or `__mastra_`. Those namespaces include Mastra's scopes, execution claims, user identity, thread binding, and approval state. The wrapper copies accepted contexts before passing them to core and recognizes those execution contexts by object identity for core's signal drains. Known limit: a context core returns through `prepare()` or the run registry skips this check if passed back as the same object; use a fresh caller context. Stored schedule and agent contexts silently lose reserved keys when they fire. `_detachObserverOnCancel` is accepted because it changes reader cancellation without changing execution or policy processing.

`maxSteps`, `toolChoice`, and `disableBackgroundTasks` are accepted only with the guarded agent's own values (`disableBackgroundTasks: true`). An object-form `toolChoice` is compared by `type` and `toolName`. Mastra passes these values back when it drains a queued signal into the thread, which is why they are compared rather than refused. The wrapper checks the guarded agent's default options the same way when it is constructed, and they must carry `maxSteps`, `toolChoice`, and `disableBackgroundTasks`: Mastra merges them into every run it registers.

`memory` carries only `thread`, as an id or an object holding only `id`, and `resource`; the wrapper forwards a frozen copy. Memory configuration, tools, instructions, processors, hooks, and scorers belong on the guarded agent.

Other options pass to Mastra. `modelSettings` and `providerOptions` stay the host's responsibility: the thread host checks provider options with `assertAcceptedCallProviderOptions()`. A resumed leg arms the total time budget its run's start call resolved: `modelSettings.timeout.totalMs` from the start call, else from the agent's default options as they were when the run started. When the start resolved none, the leg arms the agent's current default. The budget starts again on each leg. When it elapses, the leg's model and tool calls in flight see their `abortSignal` aborted with a `MastraTimeoutError` whose `timeoutType` is `'total'`, and `resumeViaRuntime()` resolves with `status: 'success'` and `result.stepResult.reason: 'error'`. A host that treats the resumed leg's success as completion of the approved action must check that reason. `observe()` accepts `onChunk`, which receives chunks before the output processors run. Mastra's idle loop, which continues a run after background tasks finish, is not supported for a guarded agent: the agent dispatches no background tasks, and a continuation that is reached fails.

The check reads the options' own properties as data, so host code in the options is outside it. Mastra calls an own `then` method while it resolves the options. Options copied from ones Mastra already resolved keep its resolved marker, so Mastra does not merge the guarded agent's defaults into them, and a compared option the copy leaves out stays unset.

The guarded agent retains Breakwater's [input policy coverage](../packages/breakwater/README.md#input-policy-coverage), [input policies and memory](../packages/breakwater/README.md#input-policies-and-memory), [application processor rules](../packages/breakwater/README.md#application-processors), and [streaming rules](../packages/breakwater/README.md#understand-streaming-hold-back).

This wrapper does not add the guarded-agent brand or catalog authorization to a raw agent. Use `agent-host` for the supported protected public surface. Route clients through its authenticated run routes, which start each run at the host start seam. Direct `stream()` with an unregistered id resolves to a failed output; direct `generate()` rejects. `stream()`, `generate()`, `prepare()`, and `streamUntilPersisted()` synchronously refuse a live id. A successful `prepare({ runId: X })` keeps `X` live until core cleans up that prepared run.

The wrapper's constructor throws a `TypeError` when the agent it wraps has channels configured, declares Mastra agent schedules, sets the `durable` option, or is already a durable agent, such as a Mastra `DurableAgent` or another Flowsafe wrapper. Channels dispatch inbound messages and tool approval decisions to the wrapped agent outside `RunnerRuntime`, a Mastra schedule worker fires declared schedules on it outside `RunnerRuntime`, and a Mastra that registers a Mastra `DurableAgent`, or an agent with the `durable` option, exposes that agent's own recovery and run listing, which the runner does not guard. The guarded agent catalog applies the same checks to each module, so the thread host refuses such a module before its Mastra registers the agent. The wrapper itself cannot be registered on any Mastra; the Mastra host features that register it are listed after the grounds below.

Do not wrap an agent constructed with Mastra `signals`. Core connects configured signal providers to that raw agent before FlowSafe builds its runtime, so their deliveries use core's raw-agent notification and signal path instead of the thread topology and `RunnerRuntime`. Use FlowSafe's signal-provider host and thread delivery instead.

`RunnerRuntime` refuses a workflow object that another Mastra has registered. Register each workflow object on one runtime, and do not add a runtime's workflows, or the wrapper's `getWorkflow()`, to another Mastra.

The runner cannot reach the raw agent you still hold. Channels bound to it after wrapping dispatch to it outside `RunnerRuntime`, and schedules set on it fire on it from the schedule worker of any Mastra that registers it and runs `startWorkers()`. Registering the raw agent on another Mastra moves its memory when that memory has no storage of its own. Do not bind channels or declare schedules on the raw agent after wrapping it, and do not register it on another Mastra.

The runner refuses these inherited entry points, on these grounds:

- **Re-drives a persisted run below `RunnerRuntime`.** The recovery entries `recover()` and `recoverActiveRuns()`, and the resume family `resume()`, `resumeStream()`, `resumeGenerate()`, `approveToolCall()`, `declineToolCall()`, `approveToolCallGenerate()`, and `declineToolCallGenerate()`, which rehydrate from snapshot storage on a run-registry miss. `recoverResume()` enters core's private standard-loop resume path using a persisted resume claim and bypasses the public resume refusal.
- **Discovers runs or thread identities without the host topology's per-principal ownership checks**: the recovery discovery API `listActiveRuns()`, the agent-level `listSuspendedRuns()`, and `listActiveThreadRuns()`, which returns run, thread and resource ids across the pub/sub instance; `discoverThreadPeers()` returns advertised agent, resource, thread and source identities without a caller-named thread or principal.
- **Deletes snapshot rows that deployment-scoped retention owns**: `deleteRunSnapshots()`.
- **Is a second execution surface outside `RunnerRuntime`, or mints a run id below the caller.** The network family `network()`, `resumeNetwork()`, `approveNetworkToolCall()`, and `declineNetworkToolCall()` compile and drive the multi-agent loop's own workflow with `createRun` plus `run.stream` or `run.resumeStream` on the default engine. The AI SDK v4 legacy entries `generateLegacy()` and `streamLegacy()` run the agent's tools through Mastra's legacy handler, skipping the authorization check every supported entry point calls. And `sendToolApproval()` reads like a resume but starts a run through the thread runtime's continuation when given messages. `network()`, `generateLegacy()`, `streamLegacy()`, and `sendToolApproval()` through the thread runtime's continuation generate a run id when the caller omits one, which is the unowned-run-id fallback Flowsafe refuses, so blocking them extends the host-minted run id rule that `stream()`, `generate()`, and `prepare()` enforce. `__setThreadRuntimeAgent()`, `setChannels()`, and `__setDeclaredSchedules()` are refused on the same ground without starting anything themselves: each installs something that later runs the agent outside `RunnerRuntime`, whether a thread-runtime execution target, a channel dispatch target, or a schedule that a Mastra schedule worker fires.
- **Installs a runtime service after construction.** `__setMastra()` and `__registerMastra()` bind the wrapper and its wrapped agent to the Mastra they are given, so every later leg is prepared against that Mastra. Registered through `Mastra.addAgent()` once the runtime has built its own Mastra, they also repoint the runtime's loop workflow, and with it run state, to that Mastra's storage. `__inheritMastraForFork()` directly binds the wrapper's inherited Agent state to another Mastra. `__setMemory()` and `__setPubSub()` install a service on the wrapper and forward it to the wrapped agent; the wrapper's pub/sub is fixed at construction.
- **Cancels a run outside `RunnerRuntime`'s terminal lifecycle.** `abortRunStream()`, `abortThreadStream()`, `__abortThreadStreamAcrossProcesses()`, `__abortRunAcknowledged()`, and the runtime-public, TypeScript-private `__abortLocalRun()` bypass the terminate route's ownership and disputed-settlement checks. Cancel through the terminate route; the stream result's own `abort()` remains available for running runs. Its parked-run branch reaches the refused `abortRunStream()`. `requestRemoteAbort()` stays inherited because core's stream result and observation abort closures call it.

All blocked inherited entries throw. The runner's resume path is `resumeViaRuntime()`, and host starts use `streamUntilPersisted()`.

Mastra's own host features fail closed on the wrapper. `Mastra.addAgent()` throws, and so does constructing a `Mastra` or an `MCPServer` with the wrapper in `agents`. An `AgentController` over the wrapper throws during service installation when configured with memory or pub/sub that the wrapped agent does not own; otherwise, its `init()` still throws when it registers the wrapper on its Mastra through `__setMastra()`. A parent registered on a Mastra calls the wrapper's refused `__registerMastra()` during static sub-agent conversion. A parent with pub/sub also calls the refused `__setPubSub()` when the wrapped agent has no pub/sub of its own, even if the parent has no Mastra. Do not use the wrapper as a sub-agent. The signal and message senders remain inherited because every run outcome they can produce lands on the runner's terminal path. The `queue` and `state` routes persist rather than wake on idle. An owner notification is recorded in the durable inbox and delivered at ingestion under the owner's principal, into the owner's running run or persisted to memory; it never wakes a run. An accepted non-owner notification is recorded for the trusted dispatch tick, which delivers each row as the dispatch principal. A signal delivered into a running run remains in the isolate until the run's next step reads it; if the run suspends first, the signal can be lost with the isolate. Delivery into a suspended run persists to agent memory when the principal may persist and memory exists; otherwise the route answers `persistence-forbidden` or `memory-unavailable`. An explicit `discard` stays a discard. A default or `ifIdle: 'persist'` message or signal still delivers into a running run without memory; the memory gate responds only when core's outcome for the request replaced a persist (an idle discard substituted for a requested persist, or an active persist that no memory could write). If a direct sender call or Mastra completion drain reaches core's run-id mint, the runner persists the input when allowed, emits a terminal error, and lets Mastra clean up the thread state without entering `RunnerRuntime`.

## Structured output

Use `createGuardedObjectWorkflow()` to run a guarded structured-output call in a run Durable Object. Create a Breakwater agent with `structuredOutput` enabled and register it with the run object's runtime. Register the workflow on that runtime with a fixed agent ID and Zod schema. The guarded handle's TypeScript type omits the Mastra methods the runtime uses for registration, so cast the handle to `Agent` at that boundary.

```typescript
import type { Agent } from '@mastra/core/agent';
import { createGuardedObjectWorkflow } from '@proofoftech/flowsafe/agent-runner';
import { z } from 'zod';

runtime.registerAgent(guardedAgent as unknown as Agent);
runtime.register(
  createGuardedObjectWorkflow({
    workflowId: 'extract-answer',
    agentId: guardedAgent.id,
    schema: z.object({ answer: z.string() }),
  }),
);
```

Use the run router or topology to start the workflow with JSON input `{ messages }`. Supply the authenticated actor through the runtime's trusted `requestContextForRun` provider so Breakwater can apply its authorization and content policies. The agent must support Breakwater host protocol version 2 and the messages must be text-only.

Read the approved object at `result.object` on a successful run. The workflow skips thread memory. To keep the exchange in a thread, write it from the successful run's result.

If an executing leg stops before the success snapshot is written, the run object's alarm settles it as failed with `INTERRUPTED` and no stored object. An allowed `agent.output.object` audit event with digests may already exist. To retry, start a new run.

Upgrade Breakwater and Flowsafe together before registering this workflow. Older Breakwater releases lack the structured-output option, and older Flowsafe agent hosts refuse protocol version 2.

Stop starting this workflow and let active runs finish before downgrading Flowsafe to a version that lacks `createGuardedObjectWorkflow()`. That version cannot register the workflow, so reads fail with an unknown workflow error even for finished runs. The same lookup prevents the alarm from settling a run interrupted by the downgrade. Its stored status stays `running` after the alarm drops the leg marker.

## Create and protect memory identities

Mastra memory accepts caller-selected thread and resource ids. A Flowsafe host replaces those identities at its boundary:

```typescript
const threadId = context.newThreadId();
const resourceId = context.resourceIdFromKey(customerKey);
```

The exported `mintThreadId()` helper generates a thread id. `resourceIdFromKey()` validates a trusted host business key and returns that key unchanged; it does not generate a resource id.

Host rules:

1. Reject bodies that name `threadId` or `resourceId` with `assertNoClientMemoryIds()`.
2. Resolve the authenticated `ActorContext`.
3. Resolve existing resources before role errors when the route's 404 contract requires it.
4. Address the thread Durable Object through `createThreadTopology()`.
5. Let the topology stamp `x-flowsafe-principal` from the resolved context. It strips retired tenant, actor, and role headers on send and forward. `createActorResolver()` refuses an inbound request carrying any server-stamped identity header.
6. Let `ThreadDurableObject` project the actor from the stamped principal and use its own `id.name` as the authoritative thread id.

See [Agent memory isolation](agent-memory-isolation.md) for the exact identity, retention, and decommissioning rules.

## Compose D1 storage domains

`createD1Storage()` accepts injected Mastra composite domains. Add only the features you host:

| Feature | Composition helper | Storage |
| --- | --- | --- |
| Signals, notifications, thread state, goals | `createSignalStorageDomains()` | `mastra_notifications`, `mastra_thread_state` |
| Schedules | `createScheduleStorageDomains()` | `mastra_schedules`, `mastra_schedule_triggers` |
| Background tasks | `createBackgroundTaskD1Domains()` | serialized workflow and deployment task domains |

The signals helper is injected into do-runner rather than imported by it, which avoids a package cycle. The schedule store mirrors Mastra's schedule contract because the Cloudflare D1 adapter does not ship that domain. Flowsafe owns the signal tables and the subscription table.

When you adopt a storage domain, declare its retention or standing-state lifecycle in the same change. The package schema guard pins that correspondence internally; your host must still schedule each exported retention duty.

## Host the thread Durable Object

Subclass `ThreadDurableObject`, construct the catalog modules for that instance, and install `createThreadAgentHost()` and `createThreadSignalRoutes()` inside the subclass route. These factories share the asserted `ThreadScope` instead of mutable module or request-global state.

- sets the thread's pub/sub on an agent that is not runtime-driven before each call, and answers `503` when a runtime-driven agent's pub/sub is missing or differs from the thread's;
- serializes delivery into the thread;
- checks whether a run is already active;
- applies active and idle behavior;
- starts an idle run only through the injected `startIdleRun` seam;
- requires a runtime-driven agent before an idle wake;
- mints no approval capability.

Before production use, the host's idle-start seam must:

1. revalidate the stored thread and agent binding;
2. consult the unattended-run cap;
3. mint a fresh opaque run id;
4. start the durable agent through `RunnerRuntime`;
5. persist and report the authoritative run id.

The agent host persists a thread-to-agent binding and per-run principal record in Durable Object storage. It rejects a second simultaneous operation for the same run with 409 instead of replacing the active execution context.

Thread delivery is priority-planned across summaries and individual notifications, remains stable across chunks, and suppresses summarized high-priority rows while the thread was active. Summary items arise only from rows written by Mastra's delivery policy, which means an unbranded agent's owner notifications.

### Bound notification delivery

`createNotificationDispatchTick()` and `createThreadSignalRoutes()` accept `maxDeliveryAttempts`, a positive safe integer defaulting to `DEFAULT_MAX_NOTIFICATION_DELIVERY_ATTEMPTS`. Use the same value on both factories. They capture the policy at construction; request bodies cannot change it. A tick with `limit: 0` performs no delivery or storage work; invalid numeric policy still fails at construction, and storage without the conditional delivery operation fails construction at every `limit`.

`deliveryAttempts` counts persisted failed rounds. At the bound, the conditional write sets `discarded`, `deliveryReason: "delivery-attempts-exhausted"` and cleared delivery cursors. A row already at the bound is not sent; its conditional discard preserves the previous count, error and attempt time. Retry delays below the bound keep their backoff. Malformed counters remain unmodified and produce an unresolved failure. A due row whose other scalars cannot be read is not written: it is counted as a failed outcome, re-selected on every pass, holds its place in the bounded window and in the `pending-notifications` inventory category, and must be repaired or deleted directly.

Terminal receipts remain available through `getNotification()` and `listNotifications()` until the host's configured retention removes them. They include the last error/count and discard timestamp. The due scan excludes terminal notifications so a persistently refused target can release its place in the bounded dispatch window.

The tick requires `NotificationDeliveryStorage`. `D1NotificationsStorage` provides its `updateNotificationDeliveryIfUnchanged()` operation. Custom implementations must atomically compare the supplied `NotificationDeliveryObservation` and apply the narrow `NotificationDeliveryFailure` patch against their other writers. The observation uses detached scalar values, ISO timestamps and encoded JSON; the public types define its fields. A method implemented as an asynchronous read followed by an unconditional update does not satisfy that contract. Ordinary Core storage can serve notification ingestion in epoch-zero compatibility mode; driving dispatch requires the conditional operation. Required-epoch deployments must follow the [producer admission and notification limitations](deployment-reference.md#fence-unattended-producers).

Failure bookkeeping preserves newer summary, delivery and content-denial receipts. A conditional write with an uncertain response can be confirmed by an exact target readback. General delivery responses that are lost remain conservatively counted as failed; the dispatcher does not invent successful deliveries from another writer's state. Invocation counters do not promise exactly-once signal delivery: a signal can succeed before its receipt write fails.

Attempt time and retry cursors use the dispatch clock. Updated/discarded timestamps use a captured wall-clock value for retention. Identical same-ID replacements with no observable difference have no separate generation identity under this contract.

D1 compares notification timestamps as instants when selecting due rows, ordering lists and applying retention. Public storage methods accept finite `Date` values. Direct database writers must use ISO dates or ISO date-times with an explicit UTC or numeric offset. A date-time with no zone, or non-ISO text, is outside that grammar: such a value in `deliverAt` or `summaryAt` never matches due selection, and such a value in `updatedAt` never matches retention and sorts its row last in an unlimited `listNotifications` page, so repair or delete the row that carries it directly; supported raw encodings retain their stored bytes.

Summary source counts and a configured source delivery policy read own properties: the declared `@mastra/core` peer guards both lookups, so a source named after an `Object.prototype` member is counted under its own key and resolves the configured priority or default action. A core outside the declared peer range that predates [mastra-ai/mastra#23693](https://github.com/mastra-ai/mastra/issues/23693) and [mastra-ai/mastra#23694](https://github.com/mastra-ai/mastra/issues/23694) miscounts such a source and selects the inherited policy entry instead.

## Expose signal ingestion

Mount `createSignalRouter()` through `createFlowsafeWorker({ buildSignalRouter })`. The default prefix is `/api/threads`.

| Channel | Route | Purpose |
| --- | --- | --- |
| `message` | `POST /api/threads/:threadId/message` | Send a user-like message |
| `queue` | `POST /api/threads/:threadId/queue` | Queue a message for the next host-started turn (persisted; never wakes) |
| `signal` | `POST /api/threads/:threadId/signal` | Send a named signal |
| `state` | `POST /api/threads/:threadId/state` | Persist owner-authorized thread state for the next host-started turn; may return `principal-mismatch`, `persistence-forbidden`, or `memory-unavailable` |
| `notification` | `POST /api/threads/:threadId/notification` | Record a notification in the durable inbox. For a runtime-driven agent, an owner's notification is delivered at ingestion and a non-owner's waits for the host dispatch tick; see [Run alarm-driven duties](#run-alarm-driven-duties) |

Without agent memory, persist outcomes return `memory-unavailable`, except that a default or `ifIdle: 'persist'` message or signal still delivers into a running run (an active persist that no memory could write still answers `memory-unavailable`), and a persist-behavior agent-schedule fire settles a canonical `discard` receipt. Delivery into a suspended run needs memory.

A signal delivered into a running run whose entry Mastra's isolate-wide run registry has evicted is not drained into that run; it stays queued in Mastra's thread runtime. When the run ends, Mastra starts a follow-up for it with an unregistered run id, which the wrapper refuses while preserving the signal under the rules in [Use the lower-level durable wrapper](#use-the-lower-level-durable-wrapper).

Configure `SignalRouterOptions.validateThreadTarget` with the `BoundThreadTargetValidator` type to apply host-specific restrictions before body parsing or signal forwarding. `createAgentThreadTopology().requireBoundThread` verifies a durable binding. For strict ownership, compare the captured principal's `kind` and `id` with the owner returned by `await context.resourceOwnerFor('thread', target.threadId)`, and throw `RunRouteError` with status 404 on refusal. Omitting the callback keeps the router's resource-access policy, including its administrator access.

The router records acceptance after the downstream response succeeds and normalizes thread-not-found refusals from registry access, the validator and the receiving Durable Object. Audit-sink and diagnostic failures retain the selected response. The starter's limiter is isolate-local example protection; use shared durable state when the limit is contractual across the deployment.

The thread object refuses with `400` a state signal's `value` or `delta`, or a notification's `payload`, nested more than 256 levels deep, before it writes or delivers anything; a signal-provider delivery refused this way is recorded as failed.

Signals are untrusted model input. Core escapes the XML representation, while the route validates tag and attribute names and caps payload size. A receiving agent's ordinary `processInput` policy is not a complete signal boundary: Mastra can drain queued signals after the initiating input processor has run. Configure `createThreadSignalRoutes({ contentPolicy })` to inspect Mastra's canonical escaped XML inside the Thread Durable Object before delivery, persistence, wake, or run start. The same boundary covers direct routes, providers, schedules, and notification dispatch.

For a threaded schedule's stored provider options, configure `scheduleProviderOptionsPolicy`; `contentPolicy` does not inspect those options.

`SignalClient` is DOM-free and is also exported from `@proofoftech/flowsafe/signals/client`.

## Add objectives

Mount `createObjectiveRouter()` through `createFlowsafeWorker({ buildObjectiveRouter })`. It exposes:

```text
PUT    /api/threads/:threadId/goal
GET    /api/threads/:threadId/goal
PATCH  /api/threads/:threadId/goal
DELETE /api/threads/:threadId/goal
```

Objectives are standing instructions injected into future turns. Mutations require authenticated thread access. Audit-sink failures retain the selected mutation result.

The router writes through Mastra's objective helpers into the goal lane of `mastra_thread_state`, so the durable goal step reads the identical shape. Updates are deployment-local last-write-wins rather than a serialized thread lease.

## Add schedules

Create a `D1SchedulesStorage`, expose `createScheduleRouter()`, and pass `createScheduleTick()` to the maintenance singleton with a dedicated tick interval.

For a one-off workflow or agent schedule, send `at` in place of `cron`. Use epoch milliseconds or an ISO 8601 date-time ending in `Z` or a numeric offset. Resolve local times before sending the request. The instant must be at least `minFireIntervalMs` in the future and within 366 days. An active one-off that comes due during downtime becomes eligible on the next tick. The claim pauses the schedule and sets `completedAt`. The schedule view keeps `at` and returns an empty `cron`.

Resume a user-paused one-off before its scheduled instant. A completed schedule returns `409` with `schedule-completed` on resume. Set a new `at` or `cron` with `PATCH` to reactivate it and keep its trigger history. A timing update on a user-paused schedule preserves its pause unless the request sets its status to active.

The workflow start, agent start and agent signal seams receive a read-only `schedule` origin snapshot. Pass the resource ownership store as the tick's `ownership` option to include the registered owner. The trigger keeps the snapshot in `metadata.scheduleOrigin`. Use `createScheduleStartSource(store).resolveScheduleOrigin(scheduleId, dispatchId, runId)` to read it while the dispatch is prepared and deferred. On a run, `scheduleDispatch.dispatchId` is the trigger id. Use `D1SchedulesStorage.getTrigger(scheduleId, dispatchId)` to read the snapshot from trusted host code after settlement. The HTTP trigger history omits the snapshot.

Set `admit` on the tick to apply host policy to a due fire after target preflight. The hook receives the schedule origin, target identifiers, dispatch ID and the deployment tag when configured. It runs before the claim, so concurrent passes can call it with dispatch IDs that never become trigger records. Keep the hook side-effect free or make it idempotent by schedule ID and scheduled fire time.

Return `{ admit: true }` to continue to the claim and the existing run-cap check where applicable. Return `{ admit: false, reason }` to record a skipped trigger and audit event without calling the run cap or starting a run. Use 1 to 64 characters from `[a-z0-9._:-]` for the reason. The tick records `admission-invalid-reason` for a string outside that range or character set.

A deliberate refusal advances a cron schedule and completes a one-off. Use `pause: true` to pause either schedule without completing it. To retry, return a finite `retryAt` in epoch milliseconds. The tick rounds it to the nearest millisecond before checking that it falls after the pass time, within 24 hours of it, and before the next nominal occurrence for a cron schedule. The eleventh consecutive request for a valid retry pauses the schedule.

A hook that throws, reaches `admitTimeoutMs` or returns a malformed decision causes an `admission-unavailable` skip. The cron schedule advances and stays active. A one-off becomes due one minute after the pass time. Repeated outages for the same occurrence update its skipped trigger with the latest attempt time and count.

`admitTimeoutMs` defaults to 5,000 milliseconds. Once a call reaches that timeout, the tick refuses later fires that need admission in that pass as `admission-unavailable` without calling the hook. A throw or malformed decision affects only its own fire.

When you configure `admit`, the tick starts `passBudgetMs` after deferred reconciliation. The budget defaults to 30,000 milliseconds and can shorten an admission call. If the budget cuts a call short or expires before it starts, that fire and the remaining fires stay due for the next pass without a claim, refusal, or trigger record.

For a custom schedule store, implement `skipScheduleFire` to apply the refusal and record its trigger atomically. A refusal on a store without that method is audited as `admission-unsupported` and leaves the fire due.

Your `signalAgent` and `startAgent` seams report a refusal with the status the thread Durable Object answered, as `ScheduleTickSignalAgent` and `ScheduleTickStartAgent` document in the [API reference](api-reference.md#flowsafe-subpath-exports). A seam that starts the agent through `RunnerRuntime` in process can let the runtime's refusal escape as it is: the refusal carries the status the run object answers it with, so the tick records it as it records that answer. A signal the thread refuses with status 400, 403, 404 or 422, a content denial included, is recorded as `failed` while the schedule keeps firing. A threadless start refused with one of those statuses is recorded as `failed` once the `status` lookup states that the run does not exist, and is resolved from the run once the lookup returns it, at that fire or on a later reconcile pass; it stays deferred until then. A threadless start with no recorded refusal, such as one whose start response was lost or one an earlier version left deferred after a refusal, is recorded as `failed` with reason `dispatch-unresolved` once the `status` lookup throws with status 404 and its fire is an hour old. A lookup that returns `undefined` records any threadless start as `failed` at once, with reason `start-error-confirmed`. The [operations runbook](operations-runbook.md#deferred-schedule-fires) shows how to list the fires still deferred.

Use the same database object for the schedule store and its `ExecutionFenceStore`. A fenced custom facade must advertise `FENCED_SCHEDULE_STORAGE` before serving requests, including before epoch activation. `D1SchedulesStorage` and `createScheduleStorageDomains()` provide that capability. An explicit `executionFence: 'none'` supports a custom facade without the atomic storage contract.

Supply the artifact epoch through trusted resolver configuration or the composed Worker's `mutationEpoch` option. The router retains that authenticated value through asynchronous work. Direct D1 authoring methods accept a `MutationEpochContext` and require transactional `batch()`. Context-free calls through Core refuse once the epoch requirement is active. Request bodies and external headers cannot supply this authority.

Create, update and resume require an open fence. Pause and delete retain their state allowance but require the current epoch after activation. The router checks the epoch even when the requested pause/resume status matches the row. Direct `pauseSchedule` accepts no patch. Pass the observed timing and computed next fire to `resumeSchedule` so it can detect a concurrent timing change. Admitted trigger settlement can finish a pending deletion after the fence changes.

The schedules store refuses core's `runAt` and `endAt` fields on creation and update. Use `cron` for recurring schedules or Flowsafe's `at` for a one-off schedule. `updateScheduleNextFire` applies an optional `newStatus` in the same compare-and-set as the next fire time; one-off schedule responses carry `cron: ''`.

`SCHEDULE_MUTATION_CONFLICT` is a 409 for a changed fence frame or resume configuration. `SCHEDULE_MUTATION_OUTCOME_UNKNOWN` is a 503 when the write cannot be confirmed; it can follow a committed write and supplies no rollback authority. A later matching row is not an invocation receipt. See the [API reference](api-reference.md#flowsafe-subpath-exports) for the schedules entry.

The router:

- mints schedule ids server-side;
- lists deployment schedules under role checks;
- limits schedule count and fire rate;
- rejects reserved request-context keys on workflow and agent targets;
- refuses with 400 a target whose `inputData`, `initialState`, request-context value, `providerOptions` value or `ifIdle.streamOptions.requestContext` value nests more than 256 levels deep, and a `metadata` value nested that deep, on create and update;
- exposes trigger history as read-only data.

The tick:

- lists due schedules;
- claims each fire with a compare-and-swap update that also checks active status;
- attributes the fire from the infrastructure deployment tag;
- mints an opaque run id;
- consults the unattended-run cap when the host configures one;
- starts workflow targets through `RunnerRuntime`;
- starts agent targets through the injected thread topology callback;
- records a fire whose stored target holds a value nested more than 256 levels deep as `failed` (`input-too-deep`) without dispatching it, whichever writer stored the target;
- resolves a deferred fire whose stored dispatch holds such a value from the `status` lookup without sending it again, and settles it as `failed` (`invalid-deferred-dispatch`) when the lookup throws;
- settles as `failed` (`invalid-deferred-dispatch`) a deferred fire whose stored dispatch record is missing or does not parse, and audits each `invalid-deferred-dispatch` settlement as a `schedule.fire` event that names the stored dispatch's target, or its schedule's as the store reads it when no dispatch record parses; when that schedule cannot be read or is no longer stored (as when it is pending deletion), it logs `schedule-tick-bookkeeping-error` in place of the event;
- fires the due schedules when reconciling deferred fires fails, then fails the pass with that error;
- isolates each schedule's failure and records the actual joined run id.

A threadless agent schedule passes its stored `providerOptions` through the thread host's start check. A threaded fire carries them as the signal's message-level options whether the thread is busy or idle. On an idle wake, the host also forwards them as call-level options and applies `assertAcceptedCallProviderOptions()`. The guarded input chain reads message-level options on an idle wake, but an active run drains the signal after that chain runs. The starter's `scheduleProviderOptionsPolicy` denies options when either `providerOptionsCarryContent()` finds model-visible content or `assertAcceptedCallProviderOptions()` refuses the call-level options. Hosts that wire this policy should apply both Breakwater checks before the signal is created.

Threaded agent schedule delivery is at-least-once across a target-DO crash.
Every retry carries the same `dispatchId` as the signal id, waits for the
current target lease, and replays a settled receipt. If the target accepted the
signal immediately before an isolate loss but had not yet stored that receipt,
lease takeover can deliver it again. Scheduled instructions and any tools they
invoke must therefore use `dispatchId` as their idempotency key.

Set `runCap({ schedule, target, dispatchId })` to check a quota before starting a workflow or a threadless agent. The tick calls it after claiming the fire. Return `false` to record a `run-capped` skip. Existing zero-argument callbacks still work. A host that calls a `ScheduleTickRunCap` directly must pass a `ScheduleRunCapInput`.

An omitted cap callback means uncapped execution. The reference starter requires a shared durable quota before commercial unattended execution.

The shared execution-context boundary strips reserved keys from persisted compatibility paths and rejects them at external HTTP boundaries. Reserved keys include the `breakwater.*`, `mastra__*`, and `__mastra_*` namespaces, `mastra:goal`, run/thread/resource ids, and JavaScript prototype meta-keys.

Runtime workflow and execution values overwrite sanitized context. The exact-leg connector grant then overwrites any prior grant, including with an empty list, and trusted actor/audit correlation is merged last. The runtime drops provider-supplied isolation scope. A row planted directly in D1 cannot override a grant, principal, workflow scope, run id, thread id, resource id, or goal context.

Schedules are standing configuration and have no TTL. Trigger history has an opt-in retention duty.

### Preview cron fires and set fire policy

Call `GET /api/schedules/:id/preview?count=10` with the same read access as `GET /api/schedules/:id`. The count defaults to 10 and accepts integers from 1 to 50. The response includes the schedule ID, status, completion flag, effective `overlapPolicy`, and a list of fires. Each fire lists its nominal time as `scheduledFireAt` and its due time as `fireAt`, both in epoch milliseconds.

An active one-off returns its `at` instant. A paused or completed schedule returns an empty list. For a cron schedule, the preview uses the stored due time for an already scheduled occurrence and computes the jitter for future occurrences. The preview projects timing without evaluating catch-up, overlap, or admission. From host code, use `previewScheduleFires(schedule, { after, count })` from `@proofoftech/flowsafe/schedules`.

Cron previews use the same Mastra cron implementation as the tick. With the pinned Croner version, a daily time in a spring-forward gap shifts forward by the size of the gap. A daily time in a repeated hour runs at the first occurrence.

Set a policy when you create or update a cron schedule.

- Set `jitterMs` to an integer from 0 to 900,000, strictly below the cron's sampled fire interval. The offset depends on the schedule ID and nominal fire time. The planner caps the delay so it ends before the next nominal occurrence. The tick stores the due time with this offset and uses the nominal time as the trigger's `scheduledFireAt`. The trigger records the applied delay as `metadata.jitterOffsetMs` when it fires from a jittered due time.
- Set `catchUp: { maxMissed, windowMs }` to retain the latest `maxMissed + 1` occurrences newer than the start of the window. Use an integer from 0 to 10 for `maxMissed` and an integer from 60,000 to 86,400,000 for `windowMs`. The tick replays one retained occurrence per pass, with no added jitter for an overdue replay. With `overlapPolicy: 'skip'`, it can skip a replay while the previous run is still active.

The tick groups dropped occurrences into one skipped trigger with reason `catch-up-exceeded`. Its metadata gives the count and nominal time range in `skippedCount`, `firstScheduledFireAt`, and `lastScheduledFireAt`. When the window has expired for the entire backlog, the tick records the skip and arms the next future occurrence. Without a catch-up policy, the tick fires the stored occurrence once and advances past the pass time. It uses the same fallback and logs `schedule-catch-up-enumeration-capped` if catch-up would examine more than 1,500 occurrences.

If you provide a custom tick store, persist the supplied `nominalFireAt` alongside `newNextFireAt` in claims, skips, and holds. Implement `skipScheduleFire` to advance and record dropped occurrences atomically. A store without this operation leaves the group due and audits `catch-up-unsupported`.

### Control overlapping schedule runs

Use `overlapPolicy` on a workflow or threadless agent cron schedule to control what happens while its previous run is active. A host can set `defaultOverlapPolicy` on the router and tick to apply a policy to those schedules without a stored value. The default is `allow`. One-off schedules fire independently, and threaded agent schedules follow their thread’s `ifActive` policy. The router reports `allow` for both.

- `allow` starts the occurrence without checking the previous run.
- `skip` advances to the next occurrence and records a skipped trigger with reason `overlap`.
- `queue_one` holds one occurrence while the previous run is active and skips further overlaps. Due schedules take priority over held occurrences in each pass.

The tick uses the run authority’s status. An unresolved dispatch, an unknown or missing status on a returned run, or a failed lookup counts as active. A terminal status or an `undefined` result lets the occurrence proceed. Return `undefined` when your authority confirms the run is absent. The overlap lookup uses `statusTimeoutMs`, which defaults to 5,000 milliseconds and can be shortened by the configured admission pass budget.

The held occurrence keeps its original scheduled time regardless of the catch-up window. It passes target preflight and admission before it starts. A target preflight refusal records a failed trigger. An admission refusal clears the hold and records a skipped trigger. `pause: true` still pauses the schedule, and `retryAt` has no effect on the held occurrence.

The D1 schedules store keeps the last published dispatch reference with the schedule so the tick can check the run after trigger history expires. It adds the nullable column on first use. A legacy published trigger without a dispatch reference cannot identify the previous run and lets the occurrence proceed.

For custom stores, implement `latestDispatchedTrigger` and preserve the latest published dispatch reference across trigger-history expiry. Compare `expectedLastRunId` during `claimScheduleFire` when the tick supplies it, and implement `skipScheduleFire` to record overlap skips. For `queue_one`, also implement `holdScheduleFire`, `listHeldSchedules`, held claims, and held admission refusals. When the tick needs an unsupported overlap operation, it audits `overlap-unsupported` and leaves the occurrence eligible for another pass.

## Add background tasks

`createBackgroundTaskD1Domains()` supplies the serialized workflow adapter and deployment task storage. Host one singleton `BackgroundTaskHost` Durable Object and expose its routes with `createBackgroundTaskRoutes()`.

The host manager:

- validates deployment configuration synchronously;
- accepts the runtime's original pub/sub identity;
- unwinds partially started workers and subscriptions on boot failure;
- closes enqueue before workers on shutdown;
- scopes nested Mastra server-sent event payloads to the deployment host.

Pass `backgroundTasks` to `createFlowsafeWorker()` to add terminal-task TTL cleanup to the maintenance purge duty. The default cleanup windows are package-defined; set explicit values when your data policy differs.

Only connectors whose permission manifest is read-only may opt into background execution with `background: true`. Write, destructive, and idempotent connectors stay foreground-only. A read-only connector may separately require approval; its grant check still runs when the background task executes.

The connector wrapper refuses a call that Mastra's standard agent loop runs as a background task in the dispatching process, on every connector without the opt-in. The refusal does not reach a `BackgroundTaskHost` executor, Mastra's durable agent loop, a static background executor running a task queued or recovered after a restart or on a separate worker, or a connector called from inside background work: none of them passes a background flag to the connector. The refusal is not final: Mastra retries a refused task, and a Mastra that starts on the same storage can recover a task that is still queued, or running with retries left, through a static executor. `createGuardedAgent()` disables background dispatch, and Flowsafe's `RunnerRuntime` and agent thread host run no background-task manager. Do not register a connector without `background: true` as a `BackgroundTaskHost` executor, and do not make one background-eligible on a raw Mastra agent. See the [connector `background` contract](connector-interface.md#background).

## Add signal providers

Provider deliveries arrive as a `service` principal on the `signal.notification` entry path. The target agent must declare that pair in `allowedAutomation`, or delivery is refused.

Core signal providers deliver through an in-process agent registry, which is not durable enough for this topology. Flowsafe preserves the provider contract while routing delivery through the thread topology.

Wire:

- `D1SubscriptionStoreFactory` for deployment subscriptions;
- `createSubscriptionRouter()` for human-only subscribe and unsubscribe;
- `createWebhookRouter()` for raw-body verified webhooks;
- `createSignalProviderHostTopology()` for the singleton provider host Durable Object;
- `SignalProviderHost` for alarm-driven polling;
- `deliverNotification()` to send each delivery through the owned thread;
- a `reconcilePolling` callback so subscription mutations arm or cancel provider polling after the database commit.

Webhook processing verifies the signature before parsing, looks up the subscription row, rate-limits by provider, and bounds forgery audit. A webhook contains no trusted actor assertion.

Polling reconciliation is post-commit. If the lifecycle callback fails, the route returns the committed mutation, logs the failure, and marks the audit event with `pollingLifecycle: 'failed'`. It does not roll back the subscription. A retry reconciles the committed truth.

The host keeps an earlier alarm rather than postponing it. It deletes the alarm
when no pollable subscriptions remain. A zero or absent interval means
manual-only; negative, fractional, non-finite, or unsafe intervals are
rejected. Choose a production-safe positive cadence for each polling provider.

`githubSignalProvider()` is the reference WebCrypto HMAC implementation. Provide an ownership allowlist that maps each external resource to deployment threads.

## Run alarm-driven duties

Keep independent duties in separate alarm invocations. CPU termination is not a catchable JavaScript exception. The maintenance singleton persists its successor before each duty and schedules an immediate follow-up when another duty is due.

| Duty | When to enable |
| --- | --- |
| Approval SLA sweep | Always for approval hosts |
| Workflow snapshot and decided-approval purge | Always with an explicit retention policy |
| Thread purge | When conversations have an idle TTL |
| Notification purge | When terminal inbox rows have a TTL |
| Thread-state purge | When signal state and goals have a TTL |
| Schedule tick | When schedules are enabled |
| Schedule-trigger purge | When trigger history has a TTL |
| Background-task purge | When background tasks are enabled |
| Notification dispatch tick | When notifications are enabled |
| Provider polling alarm | Singleton host when a pollable subscription exists |

Each duty that reaches an agent carries an automated principal: the schedule tick fires as `system` on `schedule.fire`, the notification dispatch tick as `system` on `notification.dispatch`, and provider delivery as `service` on `signal.notification`. Enabling a duty is not enough — the target agent must declare that kind and entry path in `allowedAutomation`, or the run is refused at the host.

`/signal/notification` ingestion to a runtime-driven agent, or from a principal that `canPersist` refuses, requires the notifications storage domain and returns `409` without it. What follows the inbox write depends on the principal:

- **An owner notification to a runtime-driven agent** is delivered at ingestion under the owner's principal: into the owner's running run, or persisted to agent memory when the thread is idle or the owner's run is not running. It never wakes a run, and no dispatch tick selects its row. The running-to-suspended loss window is described under [Use the lower-level durable wrapper](#use-the-lower-level-durable-wrapper). A delivery that the run does not drain before it ends reaches the runner's terminal refusal, which publishes an error and keeps the signal in agent memory, when memory exists, unless the guarded agent's input chain refuses its content. Before writing anything, the route answers `409` with a `reason` when another principal's run holds the thread (`principal-mismatch`, with `retry: true`), when the delivery would need agent memory the agent lacks (`memory-unavailable`), or when a `dedupeKey` or `coalesceKey` matches a pending row the tick will deliver (`notification-pending`). After the write, the row is discarded when Mastra reports the thread blocked (`409`, `thread-blocked`), when the content policy denies the signal (`422`) or fails (`503`), and when storage or the send fails before acceptance (`502`). If the delivered receipt write fails after an accepted send, the route retries that write. If it fails again, the route answers `502` and leaves the row pending with no due time; provider redelivery can send the notification again.
- **An accepted non-owner notification** is written due now. When the host wires `notificationDispatchAllowed`, ingestion refuses an agent that does not declare `system` on `notification.dispatch` with `409` and `notification-dispatch-forbidden`. A keyed notification matching an owner row pending without a due time is refused with `409` and `notification-pending`. The host must run `createNotificationDispatchTick()`, which delivers each row individually as the dispatch principal; no Mastra delivery policy applies, neither the default nor a configured `notifications.deliveryPolicy`. On an idle thread the tick wakes a run whose principal and approval requester is the dispatch principal: the self-approval bar does not cover the notification's author, the row stores no author, and the run's permission projection and audit are `system`'s. Idle starts are limited only by `consultRunCap` where the host wires it. The tick counts a failed attempt when the run cap refuses the wake, when another principal's run holds the thread, when a host without `notificationDispatchAllowed` targets an agent that does not declare `system` on `notification.dispatch`, when that declaration is removed after ingestion, or when the host's automated-entry authorizer or required permissions refuse dispatch; the row is discarded after `maxDeliveryAttempts` failed attempts. Pass the tick to `createFlowsafeWorker()` as `notificationTick`, with `maintenance.notificationIntervalMs`, and the maintenance singleton runs it as its own duty, so a schedule pass that fails or is terminated does not hold delivery back. The advanced starter runs it every minute, so a row waits at least until the next tick, and longer while failed attempts back off. A host without the tick records these rows but never delivers them.
- **An unbranded agent's owner notification** follows Mastra's delivery policy and receives `409` when the agent's own Mastra has no notifications store.

When a host passes no `canPersist`, every principal is an owner, signal providers included, and a provider treats a `409` as a permanent drop.

An owner row stays pending with neither `deliverAt` nor `summaryAt` when the isolate dies, the execution fence refuses a settle, or both delivered receipt writes fail. No dispatch pass selects it, and the `pending-notifications` inventory category counts it. A matching keyed non-owner notification receives `notification-pending`. Clear the residue with a direct write that sets it `discarded`, or delete it, as the [drain inventory](do-runner-design.md#http-surface-inside-the-object) describes for pending rows without a due time.

The advanced starter makes these responsibilities visible in one host. The [Deployment reference](deployment-reference.md) lists bindings and configuration, and the [Operations runbook](operations-runbook.md) covers recovery and decommissioning.
