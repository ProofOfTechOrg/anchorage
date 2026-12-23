# Breakwater architecture

Breakwater is the guardrail package in Anchorage. It integrates with Mastra at two different boundaries:

- Mastra processors authorize and inspect an agent's input and output.
- `createConnector()` wraps a Mastra tool so permission checks run immediately before every execution path.

These boundaries solve different problems. A processor cannot protect a tool invoked directly or from an ordinary workflow step, while a tool wrapper cannot inspect the model's full response stream.

## Public modules

| Module | Responsibility |
| --- | --- |
| `@proofoftech/breakwater/agent` | Guarded agent construction, mandatory processor composition, and narrow direct execution |
| `@proofoftech/breakwater/policy-engine` | Input/output processor, content policies, and tool-policy evaluators |
| `@proofoftech/breakwater/rbac` | Actor contract, five roles, and agent input authorization |
| `@proofoftech/breakwater/audit` | Shared audit logger, metrics adapter, and sink fan-out |
| `@proofoftech/breakwater/connector-sdk` | Enforced permission manifest, guarded fetch, replay, dry-run, rate limit, and stores |
| `@proofoftech/breakwater/egress-fetch` | The connector SDK's guarded fetch as a leaf entry that does not load Mastra at runtime |
| `@proofoftech/breakwater/agent-cli` | Approval-gated Claude Code and Codex workspace connectors |

The package root re-exports these modules, including the guarded agent and agent CLI. Prefer the explicit `@proofoftech/breakwater/agent-cli` subpath for CLI connectors so their Node-specific process boundary remains visible at the import site.

## Enforcement flow

```text
verified host identity
        |
        v
Mastra RequestContext
        |
        +--> guarded preauthorization -> allow or abort before app code
        |
        +--> application input -------> initial-input-only processing
        |
        +--> PolicyEngine input ------> inspect the prompt text of the call's input
        |
        v
model and agent loop
        |
        +--> createConnector tool ----> declaration egress
        |                              custom evaluators
        |                              required permissions
        |                              approval grant
        |                              idempotency reservation/replay
        |                              shared rate budget
        |                              runtime.fetch per-hop egress
        |
        v
PolicyEngine output stream/result ----> inspect answer, reasoning, object
        |
        v
client

Every gate ---------------------------> shared AuditLogger
```

Array order determines processor order. A denial aborts the chain, so `AuditLogger` is an injected sink rather than a processor placed after the gates.

## Agent-boundary integration

`createGuardedAgent()` is the supported construction path for protected agent execution:

```typescript
import {
  AuditLogger,
  createGuardedAgent,
  denyPatterns,
  piiSecrets,
} from '@proofoftech/breakwater';

const audit = new AuditLogger();
export const agent = createGuardedAgent({
  id: 'guarded-agent',
  name: 'Guarded agent',
  instructions: 'Act only within the supplied permissions.',
  model: 'openai/gpt-5',
  allowedRoles: ['operator', 'admin'],
  policies: [
    denyPatterns(['ignore previous instructions']),
    piiSecrets(),
  ],
  audit,
  maxSteps: 4,
  toolChoice: 'auto',
});
```

The factory constructs a protected `Agent` subclass but returns `GuardedAgentHandle`. Its package-local brand lets the Flowsafe agent host validate the object before its internal Mastra cast. No public unwrap operation exists.

Direct calls preauthorize the `breakwater.actor`, then pass exact application and mandatory processor arrays to Mastra. Initial durable preparation uses the subclass processor listing. Approval resume after isolate eviction uses Flowsafe's registry rehydration path, which authorizes the fresh trusted resume context without replaying initial application or policy input. These paths have these orders:

```text
direct: RBAC preauthorization -> memory input -> app input -> input assets -> client tool output -> policy input
initial durable: RBAC processor -> memory input -> app input -> input assets -> client tool output -> policy input
durable resume processInput during rehydration: RBAC -> breakwater-memory (only when its memory processors do not resolve)
output: model/tools -> app output -> policy output -> memory output
```

The input asset check also runs before each model step through Mastra's `processInputStep` on the message list as it stands, on both loops and resumed durable legs. The client tool output step also checks URLs in the tool outputs the call supplies; see [Input asset origins](../packages/breakwater/README.md#input-asset-origins) for coverage and limits.

The durable resume line describes which `processInput` hooks run during rehydration. Before installing the registries, Flowsafe restores the captured lists for later loop hooks. An RBAC denial or a `breakwater-memory` abort stops rehydration before registry installation or resumed tool execution. When resolving the memory processors fails, `breakwater-memory` aborts with an audited `agent.input.processor` error; the output list retains application output processors and the policy. A failed first memory lookup in durable preparation rejects the call or the rehydration with its own error and no audit event. A memory input processor error, such as a failed thread-history read, stops a durable call with `input processor failed` and one `agent.input.processor` error event naming the processor's id (`message-history` for history); on `generate()` and `stream()`, Mastra rejects the call and Breakwater writes no audit event.

The call allowlist contains `requestContext`, `runId`, `memory`, and `abortSignal`. Calls are copied into frozen allowlisted snapshots, and unknown own properties fail even when their value is `undefined`. `memory` carries only the thread, as an id or an object holding only its id, and the resource: Mastra takes memory configuration from the call and saves thread fields such as metadata, which working memory renders into the system prompt outside the input policies, so both belong on the agent's `Memory`. The guarded handle's `generate()` and `stream()` refuse a caller message with `role: 'system'`, and Flowsafe's durable start applies the same check through `assertNoGuardedSystemMessages()`, at the top level or in the nested list Mastra flattens, because Mastra would pass it to the model outside the input policies; system instructions belong in the agent's `instructions`. A list nested deeper than Mastra accepts is refused too. Call-level provider options are checked at Flowsafe's durable start through `assertAcceptedCallProviderOptions()`, not by the handle, which accepts none. Construction fixes `maxSteps` and `toolChoice`, enables policy hold-back, and disables background continuations. Mastra's per-call durable `clientTools` and `toolsets` are outside the client tool output step; the guarded handle and Flowsafe's durable wrapper refuse both, among the other [durable call-option restrictions](durable-agents.md#durable-call-options).

Application input processors may implement only `processInput`. The factory wraps each one, because Mastra's durable preparation runs the model past an input processor's error that is not a tripwire. The wrapper applies the processor's return value to the call's message list itself, with the steps of Mastra's durable runner on both loops, except that a returned message Mastra holds as both remembered and call input stays both, such as a remembered assistant message with the caller's client tool outcome. It returns the list, so no application step is left to Mastra: a processor that throws other than through its `abort` or a `TripWire`, or returns a value that cannot be applied, stops the call with an `agent.input.processor` error event. The wrapper forwards the processor's non-hook members that Mastra reads or calls, from a table typed against Mastra's `Processor`, so a registered processor receives its Mastra. Before and after the processor runs, the wrapper compares the list's system messages, with their provider options, and its messages outside the call's input, where a message whose id memory holds counts as history even when the list holds it as input, and records a copy of each one the processor added or changed, or that carried the caller's client tool outcome before the processor kept it but moved it out of the call's input; the policy engine evaluates those copies with the input. A moved message is read whole, stored history included. Its results receive no new `toModelOutput` mapping, which applies to messages of the call's input; cached output is read and sent. A system message whose content is not text, or a change the wrapper cannot copy, stops the call as a processor failure. The input asset check runs after these processors and before the policy engine. `RBACMiddleware` denies a failed actor lookup or an undeclared principal kind with an audit record, and a policy failure stops input, for the same reason. A call the input chain refuses has its input, its response messages, and every other non-system message its application input processors added or changed, the refusing processor's own included, and a remembered message carrying the caller's client tool outcome a processor keeps but moves out of the input, even before aborting or throwing, removed from Mastra's message list before it stops. It saves none of them to memory, Mastra's durable loop generates no thread title from them, and on `generate()` and `stream()` the result's `messages` and `rememberedMessages` omit them, a history message such a processor changed included. Application output processors must implement both stream and final-result enforcement. Processor workflows and reserved Breakwater processor IDs fail construction. See the [application processor rules](../packages/breakwater/README.md#application-processors) for post-policy hook and error-processor restrictions and retry behavior.

`RBACMiddleware` remains available for lower-level composition and reads `breakwater.actor` by default. The host must verify identity before creating that context. Its flat role membership check is intentionally smaller than an identity provider or general access-control list service.

`PolicyEngine` can gate:

- the text Mastra renders into the model prompt from the call's own messages,
  retained caller tool calls, tool results, reasoning, signals and stored
  model outputs included, and refusing the provider options a
  bundled model adapter renders as content. Inside a guarded agent, that text
  includes a client-only tool's mapped output, which the agent computes before
  policy input. The engine also reads what application input processors add to
  the prompt or change in it
  outside those messages. Memory filtering and merged client tool outcomes
  follow the [input and memory rules](../packages/breakwater/README.md#input-policies-and-memory).
  Other history that memory loads is not evaluated unless such a processor
  changes it, whichever message source the change uses, so content is checked
  where it is written to memory or returned by a tool. File and image media types and decoded `text/*` payloads,
  including `data:` URL payloads, reach the input policies as text; binary
  data does not. For `text/*` network URL data, policies read the URL string,
  not the downloaded content;
- answer deltas and final text;
- reasoning deltas;
- structured-object stream snapshots;
- custom synchronous or asynchronous policy evaluators.

`createContentPolicyGate()` exposes the same ordered input-policy decision as
an opaque host callback for content paths that do not traverse Mastra's input
processors. The host supplies the exact model-visible text and trusted request
context, then must stop before model, persistence, wake, or run-start side
effects on denial or evaluator failure.

Mastra's structured-output path can write parsed values into message metadata and trace inputs before the agent's output policies see them. For opted-in agents, Breakwater handles [structured generation](../packages/breakwater/README.md#structured-output) through a direct provider call. It buffers the response privately and validates and evaluates the object before returning it or saving the exchange to memory.

`PolicyEngine.evaluateOutputValue()` applies the same ordered evaluators used by the processor chain. The call records an `agent.output.object` decision with digests and token counts. It opens no Mastra span and performs no memory recall.

Mastra's thread title model call also bypasses input and output processing. A guarded agent therefore refuses `Memory` configuration that enables title generation, at construction for a `Memory` instance and whenever the agent resolves a `Memory`, including function-valued and inherited memory. The guarded agent never generates a thread title, even when a host starts the durable loop with call-level `memory.options.generateTitle`.

The guarded handle also carries a versioned host protocol. Flowsafe checks that protocol before durable wrapping and applies the [durable call-option restrictions](durable-agents.md#durable-call-options), preserving the guarded boundary even though Mastra's durable runner invokes the raw agent through processor lists.

## Streaming behavior

Guarded tool execution follows the [streaming rules](../packages/breakwater/README.md#understand-streaming-hold-back).

The engine accumulates each output channel independently. Built-in incremental policies keep scan cursors so work grows with the new data rather than rescanning the entire stream.

With `holdBack: true`, the engine retains the largest trailing window requested by policies on each answer or reasoning segment. Clean text behind the window is released; at the channel end or stream finish, the engine evaluates any held tail before releasing it. Structured-object intermediate snapshots are withheld until a passing result. On Mastra's durable loop, output policies, including hold-back's terminal classification, stop the stream a subscriber receives. Mastra logs a result-phase refusal; the saved thread message and returned result come from model output and are not filtered by output policies.

The guarantee is per stream segment. A custom policy participates only when it supplies an appropriate `holdBackChars` hint. An asynchronous classifier has no natural bounded window; use `Infinity` when the full segment must remain buffered until classification.

## Tool-boundary integration

`createConnector()` returns a Mastra `Tool` with a permission manifest compiled into its `execute` path. The gates apply to agent calls, workflow calls, nested calls, and direct calls.

The execution order is:

1. Validate connector construction and input.
2. Check declared egress against the host's organization allowlist.
3. Run custom tool evaluators such as opaque logical-scope and workflow isolation.
4. Require the trusted principal-permissions projection to hold every declared `requiredPermissions` identifier — before dry-run selection and before the approval grant, so an approval cannot elevate an unauthorized principal.
5. Select dry-run or real execution.
6. Require the server-derived connector grant when policy demands approval.
7. Reserve or replay an idempotency key.
8. Consume a shared fixed-window rate budget.
9. Call the connector with a `ConnectorRuntime.fetch` bound to declared egress.
10. Validate output and commit the replay record.
11. Audit the final decision or contained error at the gate that observed it.

Mastra's native `requireApproval` predicate is also set so an agent loop can pause for a reviewer. It does not replace the request-context grant. The wrapper remains the authority on every invocation path.

Read [Connector interface](connector-interface.md) for the complete contract.

## Egress boundary

The manifest declaration and injected fetch are separate checks:

- `networkEgress()` compares the connector's declared hosts with deployment policy before execution.
- `runtime.fetch` checks the actual URL and every redirect hop against the connector declaration.

`runtime.fetch` removes built-in and declared credential headers before each followed hop, including same-origin hops. It refuses HTTPS-to-HTTP redirects and effective port changes, except HTTP port 80 upgrading to HTTPS port 443. It also refuses 307/308 redirects that would replay a one-shot stream body. Declare secret-bearing header names in [`credentialHeaders`](connector-interface.md#runtime-fetch).

This is not socket interception. Code that calls global `fetch`, opens a socket, or uses an SDK with an independent HTTP stack bypasses runtime-fetch enforcement. Inject `runtime.fetch` into compatible SDKs and apply infrastructure egress controls around the process. A connector using an independent transport declares `egressEnforcement: 'declaration-only'`, readable through `connectorEgressPosture()` and recorded in connector audit events as `detail.egressEnforcement`.

## Replay and rate budgets

An idempotency record can be:

- absent, so the caller reserves it;
- pending, so a same-key caller waits or a durable store later takes over a stale reservation;
- complete, so the stored result is replayed without execution.

`AtomicIdempotencyStore` uses lease tokens for release and stale takeover. `D1IdempotencyStore` uses an insert claim and compare-and-swap updates across isolates. Set its pending TTL longer than the maximum connector execution.

The connector derives opaque v2 idempotency keys from tagged, encoded tuple
components. Before using v2 it inspects the exact legacy key. Safe unscoped
records replay, ambiguous scoped or colon-bearing records deny, and an absent
legacy row requires the host's explicit drained-writer acknowledgement.
`InspectableIdempotencyStore` makes pending legacy state visible without a
mutating reserve/release probe.

Rate limits use fixed windows. A burst across adjacent windows can approach twice the nominal count, and clock skew can amplify this across isolates. Use `D1RateLimitStore` when the budget must be shared across per-run Durable Objects.

Only actual executions consume the budget. Denials, dry-runs, stored replays, and joined in-flight twins do not.

## Isolation context

Breakwater remains organization-agnostic. Its `Actor` has no organization id.

A trusted generic host can write an opaque non-empty string to `breakwater.isolationScope`. The connector SDK uses it to segment idempotency and rate keys and to match grants, and `tenantIsolation()` refuses a call without it. Breakwater does not parse the scope; the connector SDK denies a present value of another kind with `ISOLATION_SCOPE_INVALID` rather than reading it as no scope.

Similarly, `breakwater.workflowScope` identifies the current runtime leg for `crossWorkflowIsolation()`. A connector-specific `targetScopeOf` extracts the workflow a call wants to access. Missing caller scope or a different target fails closed.

Flowsafe mints the workflow value on every run leg. It reserves and strips `breakwater.isolationScope` because each data plane serves one organization; connector keys remain deployment-wide.

## Audit and metrics

Every gate writes an `AuditEvent` with timestamp, actor, action, resource, decision, optional reason, and structured detail.

Agent authorization refusals and content policy failures use `decisionCode` from `AGENT_DECISIONS`. Use `isAgentDecisionCode` to distinguish these events in a sink that also receives connector decisions. Authorization refusals expose a fixed message to callers and keep role and principal-kind diagnostics in the audit reason.

Guarded agents use `agent:<agentId>` as the RBAC and policy resource. A trusted host may set `breakwater.auditContext` with `agentId`, `tenantId`, `runId`, `threadId`, `resourceId`, `entryPath`, and principal correlation. Breakwater copies only these scalar fields into agent, policy, and connector audit detail. Trusted context wins over same-named boundary detail. Flowsafe maps its verified deployment tag to the legacy `tenantId` audit field; request claims cannot set it. Breakwater does not copy prompts, tool inputs, URLs, secrets, or model output.

`AuditLogger` keeps a bounded in-memory ring and invokes its sink without making export availability part of the agent path. Supply `onSinkError` to surface failures.

`metricsAuditSink()` maps events to:

- `breakwater.audit.decision`, tagged by action and decision;
- `breakwater.audit.duration_seconds`, when a non-negative finite duration is present.

`combineAuditSinks()` runs every sink and aggregates failures after all settle. Flowsafe's Queue sink can carry the same events to a SIEM.

## Agent CLI boundary

The Claude Code and Codex adapters are write-class connectors. They preserve the connector grant, idempotency, rate-limit, audit, and dry-run behavior, then add:

- an argv array with no shell;
- an explicit `--` before the prompt;
- option values bound with `--flag=value`;
- a trusted working directory;
- timeout and bounded UTF-8 output capture;
- prompt-free commands, errors, validation, replay output, and audit summaries;
- static workspace-edit permission flags for the supported vendor CLIs.

The default runner requires Node. Infrastructure must still isolate the child process, workspace, credentials, and network.

See [Agent CLI connectors](agent-cli-connectors.md).

## Ownership split

Breakwater does not implement:

- authentication or OAuth;
- workflow route authorization;
- a deployment provisioner or organization registry;
- approval queue persistence or reviewer UX;
- durable workflow execution;
- data retention scheduling;
- network perimeter isolation.

Flowsafe owns workflow route authorization, durable approvals, runtime-derived grants, actor execution context, deployment-sentinel verification, D1 retention, and Cloudflare deployment helpers. The host owns identity, one-to-one resource provisioning, business policy, secrets, infrastructure boundaries, and which optional features are exposed.

See [Product boundaries](breakwater-purpose-and-boundaries.md) for the Mastra comparison.
