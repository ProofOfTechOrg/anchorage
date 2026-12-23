# API reference map

The generated TypeDoc site is published at [proofoftechorg.github.io/anchorage](https://proofoftechorg.github.io/anchorage/). This page explains which import path to use before you open the symbol reference.

Use public package exports only. Paths under `src/` and generated `dist/` files are implementation details and may change without a compatibility guarantee.

## breakwater exports

| Import path | Use it for |
| --- | --- |
| `@proofoftech/breakwater` | Convenience barrel for guarded agents, policy engine, RBAC, audit, connector SDK, and agent CLI adapters |
| `@proofoftech/breakwater/agent` | `createGuardedAgent`, its narrow invocation handle, validated application processor contracts, and guarded-handle validation |
| `@proofoftech/breakwater/policy-engine` | `PolicyEngine`, reusable opaque content gate, content inspection, output channels, hold-back, and tool evaluators |
| `@proofoftech/breakwater/rbac` | Actor roles, request-context lookup, `RBACMiddleware`, and the permission identifier/projection contract |
| `@proofoftech/breakwater/audit` | `AuditLogger`, metrics adapter, sink fan-out, and audit types |
| `@proofoftech/breakwater/connector-sdk` | `createConnector`, `invokeConnector`, redacted validation errors, manifests, context keys, guarded fetch, D1/in-memory idempotency and rate-limit stores |
| `@proofoftech/breakwater/egress-fetch` | `egressFetch`, its option and decision-record types, and its errors, without loading `@mastra/core` at runtime |
| `@proofoftech/breakwater/agent-cli` | Generic, Claude Code, and Codex CLI connectors plus injected execution types |

The root barrel re-exports every supported breakwater module. Prefer the
`agent-cli` subpath when a Node process boundary is part of the integration so
that requirement is visible at the import site. The adapters also work with an
injected `AgentCliExec` in another server runtime.

## flowsafe root export

`@proofoftech/flowsafe` is the compatibility barrel for the original workflow and approval surface. It mirrors:

- `@proofoftech/flowsafe/approval-api`
- `@proofoftech/flowsafe/do-runner`
- `@proofoftech/flowsafe/artifacts`
- `@proofoftech/flowsafe/audit-export`

New host-side and React features remain subpath-only so importing the root does not pull durable-agent or UI dependencies into every consumer.

## flowsafe subpath exports

| Import path | Use it for |
| --- | --- |
| `@proofoftech/flowsafe/agent-host` | Server-only guarded-agent catalogs, authenticated start/status/NDJSON routes, thread hosting, and approval-only resume |
| `@proofoftech/flowsafe/agent-runner` | Runtime-driven Mastra durable agents, approval suspend parsing, and restart resume |
| `@proofoftech/flowsafe/approval-api` | Records, actor resolver, deployment store, service, router, grant provider, retention, SLA, notifications, and stream events |
| `@proofoftech/flowsafe/background-tasks` | D1 task domains, deployment task host, fence-suspension marker, routes, and terminal-task purge |
| `@proofoftech/flowsafe/approval-ui` | React dashboard, client, headless hook, component slots, and live transport |
| `@proofoftech/flowsafe/artifacts` | R2 artifact store and in-memory bucket |
| `@proofoftech/flowsafe/audit-export` | Queue producer sink and NDJSON SIEM consumer |
| `@proofoftech/flowsafe/do-runner` | Runtime, Durable Object classes, D1 storage, deployment sentinel and caller attestation, identity helpers, pub/sub, retention, run summaries, execution fence, start reservations, and drain inventory |
| `@proofoftech/flowsafe/do-runner/constants` | Suspension deadline values, duration validation, timeout detection, and reserved payload keys `SUSPENSION_QUESTION_PAYLOAD_KEY` and `SUSPENSION_AWAIT_CHILDREN_PAYLOAD_KEY` without the runner graph |
| `@proofoftech/flowsafe/do-runner/testing` | Timeout resume fixtures for workflow tests |
| `@proofoftech/flowsafe/goals` | Objective HTTP router and goal request-context contract |
| `@proofoftech/flowsafe/host-kit` | Authenticator and verifier seams, run/thread/hub/provider topologies, routes, approval bridges, tickets, composed Worker, and execution-fence and inventory admin routes |
| `@proofoftech/flowsafe/host-kit/maintenance-capability` | Maintenance capability signing, verification, and result receipts |
| `@proofoftech/flowsafe/host-kit/module` | Workflow-module interface for import-safe host registration |
| `@proofoftech/flowsafe/schedules` | D1 schedule domain, atomic mutation capability and outcomes, deployment router, reserved-context guard, and CAS tick |
| `@proofoftech/flowsafe/signal-providers` | Provider adapters, host Durable Object, topology, subscriptions, verified webhooks, and GitHub provider |
| `@proofoftech/flowsafe/signals` | D1 signal domains, thread routes, canonical content-policy seam, ingress router, notification dispatch, and client |
| `@proofoftech/flowsafe/signals/client` | DOM-free `SignalClient` without host-side signal code |

The migration and idempotency surfaces are grouped by subpath:

| Import path | Operational exports |
| --- | --- |
| `@proofoftech/flowsafe/do-runner` | `ExecutionFenceStore`, `ExecutionFenceWiring`, `ExecutionFenceState`, `ExecutionFenceReading`, `ExecutionFenceTransition`, `executionFenceFor`, `readExecutionFence`, `admitsRunStart`, `admitsExistingRun`, `admitsWorkAuthoring`, `admitsDrainableExecution`, `ExecutionFencedError`, `ExecutionFenceUnreadableError`, `FenceTransitionConflictError`, `StartIdempotencyStore`, `StartIdempotencyWiring`, `startIdempotencyFor`, `beginIdempotentStart`, the start-reservation error classes and guards, `DeploymentInventory`, `INVENTORY_CATEGORIES`, `INVENTORY_DRAIN_PROOF`, `INVENTORY_UNENUMERABLE`, `FLOWSAFE_TABLES`, `WorkflowRemoteStepHost`, `RemoteStepCloseNotifier`, `RemoteStepCloseNotice`, `RemoteStepClosedInvocation`, `REMOTE_STEP_CLOSE_NOTICE_TABLE`, `REMOTE_STEP_CLOSE_NOTICE_WINDOW_MS`, and the [host control of remote steps](#host-control-of-remote-steps) names |
| `@proofoftech/flowsafe/host-kit` | `RunRouterOptions`, `RunRouterStartIdempotency`, `createRunRouter`, `FlowsafeWorkerEnv`, and `createFlowsafeWorker`; the composed Worker owns the execution-fence and inventory admin routes |
| `@proofoftech/flowsafe/agent-host` | `AgentThreadStartInput`, `AgentThreadTopologyOptions`, `AgentThreadTopology`, `WorkflowRemoteStepControls`, and `createAgentThreadTopology` |
| `@proofoftech/flowsafe/background-tasks` | `BackgroundTaskHost`, `BackgroundTaskReads`, and `EXECUTION_FENCE_SUSPEND_KEY` |
| `@proofoftech/flowsafe/deployment-identity-protocol` | `EXECUTION_FENCE_TABLE`, `EXECUTION_FENCE_ROW_ID`, `EXECUTION_FENCE_STATES`, `INITIAL_EXECUTION_FENCE_STATES`, `EXECUTION_FENCE_DDL`, `InitialExecutionFenceState`, `assertInitialExecutionFenceState`, and `provisionDeploymentIdentityProtocol` |

### Host control of remote steps

These options and methods let a host dispatch a workflow remote step again, hold it, and settle it before its run closes. The names are exported from `@proofoftech/flowsafe/do-runner`. [Control a workflow remote step from the host](do-runner-design.md#control-a-workflow-remote-step-from-the-host) explains when to use them.

| Name | Use it for |
| --- | --- |
| `RemoteStepJournal` option `maxDispatchEpochs` | The number of dispatches one invocation can have: `1` (default), `2` or `3` |
| `RemoteStepJournal` option `hostHeldClose` | Leaves invocations whose executor may still act for the host to settle: `true` for every workflow, or `{ workflowIds }` for the listed ones. Default `false` |
| `issuePermit(invocationId, lifetimeMs, { dispatchEpoch })` | A permit for the current dispatch epoch, or for the next one after a fence |
| `fenceDispatchEpoch`, `readDispatchEpochs` | Fencing a consumed dispatch, and reading the current and fenced epochs |
| `holdInvocation`, `resolveHold`, `readHold` | Placing, resolving and reading a hold on one permit generation |
| `WorkflowRemoteStepHost.notifyClosePending` | The callback that reports a close or a step that waits for the host |
| `RemoteClosePendingNotice`, `RemoteClosePendingNotifier` | The types of that callback |
| `RunSummary.closePending`, `RunSummary.closeSettlementDigest` | The pending close of a run, and the digest of the settlement that ended it |
| `RemoteCloseSettlement`, `RemoteCloseSettlementResult` | What the host sends to settle a close, and the answer |
| `RemoteStepHoldOutcome`, `RemoteStepSettlingOutcome` | The outcomes of a hold, and the ones that settle an invocation |
| `RemoteStepExpirySweepResult.awaitingHost` | Invocations that only the host can settle, in runs without an accepted cancellation or expiry |
| `onAwaitingHost` on `createRemoteStepExpirySweep` and `settleExpiredInvocations`, `RemoteStepAwaitingHostListener` | A callback that receives that list even when the sweep throws a settlement failure |
| `REMOTE_STEP_CONTROL_REFUSALS`, `RemoteStepControlRefusalCode` | The refusal codes and the HTTP status of each |
| `REMOTE_STEP_CUSTODY_TRIGGER`, `REMOTE_STEP_HELD_WORKFLOW_TABLE` | The names of the trigger and the table to drop when you [turn host-held close off](do-runner-design.md#turn-host-held-close-off) |

`createDoRunTopology` from `@proofoftech/flowsafe/host-kit` sends a settlement to the run object with `settleWorkflowRemoteStepClose`. Host-kit also exports the callback, settlement and `RunClosePending` types. `createAgentThreadTopology` implements `WorkflowRemoteStepControls`, which the private route from `createWorkflowRemoteStepPreRoute` uses for the other operations.

The run object reads the journal through `RemoteStepCloseReader`. `RemoteStepJournal` implements it, so you need the type only if `workflowRemoteSteps` returns your own reader. That reader must include `holdsClose`, which says whether the host settles closes of one workflow, and `readHold`, because the legal outcomes of a settlement depend on the hold.

`InventoryCategory` includes `remote-step-holds`. Code that switches over the categories must handle it.

## Browser and server boundaries

Safe browser imports:

- `@proofoftech/breakwater/policy-engine`, `@proofoftech/breakwater/rbac`, and `@proofoftech/breakwater/audit`
- `@proofoftech/flowsafe/approval-ui`
- `@proofoftech/flowsafe/signals/client`
- `@proofoftech/flowsafe/do-runner/constants` and `@proofoftech/flowsafe/do-runner/testing`, which load without the runner graph
- `ApprovalApiClient` and structural client types

Server or Worker imports:

- the `@proofoftech/breakwater` barrel, the `@proofoftech/breakwater/agent` processors, `@proofoftech/breakwater/connector-sdk`, and `@proofoftech/breakwater/egress-fetch`
- flowsafe approval API, agent host, the `@proofoftech/flowsafe/do-runner` entry, host kit, agents, schedules, signals, providers, tasks, artifacts, and audit export

Node-only execution:

- the default `@proofoftech/breakwater/agent-cli` runner

The agent CLI module can be constructed in another runtime when you inject `AgentCliExec`, but the built-in process runner requires Node's `child_process`.

## Optional peers

| Peer | Required by |
| --- | --- |
| `@mastra/core` | breakwater and flowsafe |
| `@proofoftech/breakwater` | flowsafe `agent-host`, host-kit module types, and grant-protected connector integrations |
| `react` and `react-dom` | flowsafe approval UI only |

Flowsafe does not impose a CSS or design-system dependency. Its default approval views render semantic HTML.

Wrangler is a host tool, not a peer dependency. Hosts that run `flowsafe-provision` must provide Wrangler `>=4.118 <5`.

## Compatibility policy

Both public packages are pre-1.0. Public exported types, documented behavior, and package subpaths are the compatibility surface. Changesets describe each release. A breaking change can occur in a minor version before 1.0 and will be called out in the changelog.

The repository runs a non-blocking canary against the newest Mastra 1.x. The declared peer range, not a passing canary, defines supported compatibility.

## Source guides

- [breakwater README](https://github.com/ProofOfTechOrg/anchorage/blob/main/packages/breakwater/README.md)
- [flowsafe README](https://github.com/ProofOfTechOrg/anchorage/blob/main/packages/flowsafe/README.md)
- [Connector authoring](https://github.com/ProofOfTechOrg/anchorage/blob/main/packages/breakwater/CONNECTORS.md)
- [Getting started](getting-started.md)
- [Approval system](approval-system.md)
- [Durable agents](durable-agents.md)
