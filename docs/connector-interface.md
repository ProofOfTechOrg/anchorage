# Connector interface

A breakwater connector is a Mastra tool whose safety declaration is enforced in the returned tool's execution path.

Use `createConnector()` instead of `createTool()` for code that can reach a network, change state, require human review, need replay protection, or consume a shared budget.

## Basic connector

```typescript
import {
  createConnector,
  InMemoryIdempotencyStore,
  InMemoryRateLimitStore,
} from '@proofoftech/breakwater/connector-sdk';
import { z } from 'zod';

export const createContact = createConnector({
  id: 'salesforce.create-contact',
  description: 'Create one Salesforce contact',
  inputSchema: z.object({
    name: z.string(),
    email: z.string().email(),
  }),
  outputSchema: z.object({
    id: z.string(),
    simulated: z.boolean().optional(),
  }),
  permissions: {
    sideEffect: 'write',
    egress: ['api.salesforce.com'],
    requiresApproval: true,
    idempotencyKey: true,
    dryRun: true,
    rateLimit: '100/min',
  },
  policies: {
    idempotencyStore: new InMemoryIdempotencyStore(),
    idempotencyKeyMigration: 'legacy-writers-drained',
    rateLimitStore: new InMemoryRateLimitStore(),
  },
  execute: async (input, _context, runtime) => {
    const response = await runtime.fetch(
      'https://api.salesforce.com/services/data/contacts',
      {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(input),
      },
    );
    if (!response.ok) {
      throw new Error(`Salesforce returned ${response.status}`);
    }
    const body = (await response.json()) as { id: string };
    return { id: body.id };
  },
  dryRunExecute: async () => ({
    id: 'not-created',
    simulated: true,
  }),
});
```

`execute` and `dryRunExecute` receive `ConnectorRuntime` as their third argument. Its fetch is bound to the manifest's declared hosts.

The in-memory stores make this definition runnable in one process. Use the D1
stores and the physical-deployment preset when replay or budgets must survive
another isolate or restart.

## Invoke a connector directly

Use `invokeConnector()` from trusted host or workflow code. It supplies Mastra's required execution context without asking you to cast a partial object:

```typescript
import { invokeConnector } from '@proofoftech/breakwater/connector-sdk';

const contact = await invokeConnector(createContact, input, {
  requestContext,
  abortSignal,
  toolCallId: trustedToolCallId,
});
```

Omit `toolCallId` for suspension and run grants. For a tool-call grant, pass the exact runtime-owned ID. Never derive it from client input or store it in a shared `RequestContext`.

The options accept only `requestContext`, `abortSignal`, `observe` and `toolCallId`, and a present `requestContext` must be a Mastra `RequestContext`. Options that are not an object, carry another field, or pass another kind of `requestContext` throw `ConnectorInvocationError` with `CONNECTOR_INVOCATION_OPTIONS_INVALID` before the connector runs.

The helper accepts only an unmodified `Connector` created by `createConnector()`. It calls the public Mastra execution wrapper, so schema validation and every Breakwater gate remain active. Input or output validation throws `ConnectorValidationError`. The error identifies the connector and phase with a stable kind/code; it omits Mastra's raw message, schema issue text, invalid value, and cause.

## Permission manifest

```typescript
interface PermissionManifest {
  sideEffect: 'read' | 'write' | 'destructive' | 'idempotent';
  egress?: readonly string[];
  egressEnforcement?: 'enforced' | 'declaration-only';
  idempotencyKey?: boolean;
  requiresApproval?: boolean;
  dryRun?: boolean;
  rateLimit?: string;
  background?: boolean;
  requiredPermissions?: readonly Permission[];
}
```

A field the interface does not declare fails at construction, so a misspelled requirement is refused rather than ignored. The same holds for the connector definition's own fields.

### `sideEffect`

Classify by the strongest possible effect:

| Value | Meaning |
| --- | --- |
| `read` | No external or durable state change |
| `write` | Creates or updates state |
| `destructive` | Deletes or irreversibly changes state |
| `idempotent` | A write-class effect that is safe to repeat according to the connector's domain contract |

Destructive connectors require approval by default. Deployment write-policy patterns can require approval for any write-class connector.

The classification also produces truthful MCP annotations. Those annotations are descriptive; the wrapper is the enforcement.

### `egress`

List bare hostnames the connector may contact. An omitted or empty list gives `runtime.fetch` no network permission.

Hostnames:

- may use an exact name such as `api.example.com`;
- may use a leading wildcard such as `*.googleapis.com`;
- may not include a scheme, port, path, or allow-all token;
- may end in a number only as a dotted IPv4 address such as `192.0.2.1`, or a wildcard over the end of one; entries such as `127.1`, `2130706433`, and `foo.1` fail at construction because no parsed URL host can match them;
- are normalized for case and one trailing dot;
- use label-boundary wildcard matching, and a wildcard does not include its apex.

Declare redirect and regional hosts. Actual redirect hops must also remain within the list.

### `egressEnforcement`

`enforced` asserts that every HTTP request leaves through `ConnectorRuntime.fetch`. A connector that issues no HTTP request at all is covered by that assertion. This declaration concerns HTTP traffic; it excludes platform bindings such as D1, KV, R2, and service bindings, which the guard never sees. `declaration-only` states that a vendor SDK or child process uses its own transport: organization policy checks the declared hosts, but the guard cannot check its sockets.

An omitted field resolves to `declaration-only`, because enforcement has not been established. `connectorEgressPosture(tool)` reads the resolved value and returns `undefined` for a tool that `createConnector()` did not build. The manifest itself retains the author's declaration without inserting a default, and connector audit events record the resolved value as `detail.egressEnforcement`.

Set `policies.requireEgressEnforcement: true` to refuse construction unless the posture is `enforced`. The single-tenant preset accepts and pins the same flag. Construction rejects posture values outside the two literals.

### `idempotencyKey`

When `true`, every real call needs a non-empty key in `breakwater.idempotencyKey`. The wrapper stores the successful result and replays it on another call with the same scoped key. A present value must be a boolean.

The application chooses the business key. Flowsafe does not invent a connector-specific idempotency key or mint an organization isolation scope. Its shared store keys are deployment-wide.

Breakwater stores only `{ result }`; it does not canonicalize arbitrary input or compare request bodies. A gateway that promises mismatch detection owns the canonical request representation and stores its fingerprint with the result. The same key and fingerprint replays, while the same key with a different fingerprint is rejected at that gateway boundary.

### `requiresApproval`

When `true`, every real call needs a structured grant in `breakwater.connectorGrants`. A present value must be a boolean. Breakwater compares the grant with the runtime-owned `breakwater.connectorExecution` identity and the connector's actual Mastra `toolCallId` when the grant uses `tool-call` scope.

The same decision is compiled into Mastra's native `requireApproval` predicate so an agent can suspend. The native approval signal never replaces the request-context capability.

### `dryRun`

When `true`, `dryRunExecute` is required. A present value must be a boolean. A caller sets `breakwater.dryRun` to `true`. `false` requests a real call; any other present value is denied with `DRY_RUN_INVALID` before any side effect.

Dry-run:

- runs declaration egress and custom evaluators;
- runs the `requiredPermissions` authorization gate;
- uses the same egress-bound runtime fetch;
- skips the approval grant;
- skips Mastra's approval pause on the standard agent path;
- skips idempotency;
- skips rate-budget consumption;
- audits the simulation;
- never falls back to real execution.

Declaring `dryRun` without an implementation, or providing an implementation without the declaration, fails at construction.

### `rateLimit`

Use `<count>/<unit>`, where count is positive and unit is a supported singular second, minute, hour, or day spelling such as `100/min`.

The store atomically increments an epoch-aligned fixed window. Only a real, non-replayed execution consumes one count.

Fixed windows can admit a burst near twice the nominal count across adjacent windows. A hard rolling cap requires a different store contract.

### `background`

The default is foreground-only. `background: true` is allowed only for a read-only connector, and a present value must be a boolean.

A write, destructive, or idempotent-write connector cannot opt into Mastra background execution because moving it off the foreground path changes its timing and approval topology.

Mastra owns background eligibility: an agent's `backgroundTasks.tools: 'all'`, a per-tool entry, or an assigned `tool.background` makes a tool eligible, and Mastra then runs it as a deferred background task without any `_background` argument. For every connector whose manifest does not set `background: true`, the wrapper refuses a call that Mastra's standard agent loop runs as a background task in the process that dispatched it, with `BACKGROUND_TASK_DENIED`.

The refusal does not reach Mastra's durable agent loop, which passes no background flag; a task Mastra runs through a static executor, with no agent context, which a Mastra with background tasks enabled registers for every tool of every registered agent and uses when the dispatching process's task context is gone (a task queued or recovered after a restart, or run on a separate worker); a connector called from inside background work, such as a background sub-agent or workflow tool, or another tool's `execute`; or a Flowsafe `BackgroundTaskHost` executor.

The refusal is not final. Mastra's task runner retries a refused task up to the task's retry count, and the model can raise that count through `_background.maxRetries`, which overrides the tool and manager settings; each attempt records a denial. The code's `retryable: false` is Breakwater's flag for the caller, which Mastra's task runner does not read. While the task is still running with retries left, or still queued, a Mastra that starts on the same storage with `recoverStaleTasksOnStart` (Mastra's default, `true`) recovers it through a static executor, which the refusal does not reach. `recoverStaleTasksOnStart: false` stops that recovery for every task.

`createGuardedAgent()` disables background dispatch for its agent, and Flowsafe's `RunnerRuntime` and agent thread host run no background-task manager. On a raw Mastra agent, do not make a connector without `background: true` background-eligible, and do not register one as a `BackgroundTaskHost` executor.

The wrapper also rejects any call whose arguments carry `_background` on a connector that did not opt in, whatever the value. Mastra's standard agent loop removes a truthy `_background` before dispatch; a falsy value stays in the arguments and reaches this check, as does the field on no-schema, passthrough, workflow, and direct calls.

### `requiredPermissions`

Authorization and approval answer different questions: authorization asks whether this principal may ever invoke the connector, approval asks whether this particular proposed call may proceed now.

A declared list uses all-of semantics over canonical `Permission` identifiers (lowercase dotted form). Construction rejects a non-array, an empty list, duplicates, and malformed identifiers.

Every real call and every dry-run then requires the trusted `breakwater.principalPermissions` projection — `{ permissions, policyVersion }`, validated by `isPrincipalPermissions()` — to contain every listed identifier. The gate runs before the dry-run branch and before the approval grant, so a valid approval cannot elevate a principal that is not authorized to invoke the connector at all. A missing, `null`, or malformed projection fails closed.

Only trusted host or runtime code may mint the projection. Flowsafe's agent thread host derives it from its configured `PrincipalPermissionResolver` on every start and resume leg; a workflow host may return the key from its own `RequestContextProvider`. A path that mints no projection denies every permission-declaring connector.

Authorization audit records the required identifiers and the resolution's `policyVersion`, never the principal's effective permission set. Avoid hard-coding human role names into manifests; permissions keep the connector reusable across hosts and service principals.

## Deployment policy

`requireEgressEnforcement` refuses construction of a connector whose resolved egress posture is not `enforced`.

```typescript
interface ConnectorPolicies {
  networkEgress?: NetworkEgressOptions;
  writePermissions?: WritePermissionsPolicy;
  evaluators?: readonly ToolPolicyEvaluator[];
  idempotencyStore?: IdempotencyStore;
  idempotencyKeyMigration?: 'legacy-writers-drained';
  rateLimitStore?: RateLimitStore;
  audit?: AuditLogger;
  fetch?: EgressFetchBase;
  requireEgressEnforcement?: true;
}
```

The connector definition binds these values once. `fetch` is the underlying HTTP implementation wrapped by guarded fetch, and is the normal test seam. `policies` must be an object carrying only these fields. A present `networkEgress` must be an object, and a present `evaluators` an array of evaluators, each with a string `name` and an `evaluate` function.

### Apply the physical-deployment preset

Use `singleTenantConnectorPolicies()` when one physically isolated deployment serves one organization. Given a D1-compatible `db` and an `AuditLogger` with an external sink, construct the shared policy set once:

```typescript
import {
  D1IdempotencyStore,
  D1RateLimitStore,
  singleTenantConnectorPolicies,
} from '@proofoftech/breakwater/connector-sdk';

const policies = singleTenantConnectorPolicies({
  durableStores: {
    idempotency: new D1IdempotencyStore(db),
    rateLimit: new D1RateLimitStore(db),
  },
  idempotencyKeyMigration: 'legacy-writers-drained',
  audit: { mode: 'production', logger: audit },
  egress: { allowedDomains: ['api.example.com'] },
  permissions: { principalPermissions: 'configured' },
});
```

Pass `policies` to every connector in the deployment. The preset enforces these construction-time invariants:

- A manifest that declares idempotency or a rate limit has the matching D1-backed store.
- Production mode has an external audit sink. Only development mode can explicitly opt out of audit.
- Every declared egress host fits the organization allowlist.
- A permission-declaring connector runs only when the host declares principal-permission projection wiring.
- `backgroundExecution()` is installed once, destructive approval cannot be weakened, and `tenantIsolation()` is rejected because connector keys are deployment-wide.

The migration acknowledgement means every legacy connector writer sharing the D1 store has stopped and drained and existing legacy rows have been inventoried. For a new empty deployment, it confirms that no legacy writer exists. Do not set it during a mixed-version rollout.

The returned policy set is frozen. `createConnector()` rejects copied, mutated, or replaced preset members instead of accepting a weakened configuration.

## Execution order

```text
schema validation
  -> declared egress against organization allowlist
  -> custom evaluators in registration order
  -> required permissions against the trusted projection
  -> dry-run branch
  -> approval grant
  -> idempotency reservation or replay
  -> rate-limit increment for a new attempt
  -> connector execute with guarded fetch
  -> output validation
  -> idempotency commit
```

A denial throws `ConnectorPolicyError`; use its [decision code](#connector-decision-codes) for machine handling. Decisions that reach the configured audit wrapper retain their existing audit events. Connector decisions use `agentAuditDetail()`, so trusted `breakwater.auditContext` correlation overrides same-named decision detail. A present `breakwater.auditContext` that the reader cannot use whole makes the call record an `audit.context` error event first; the call is decided as it would be without it.

Before the evaluators, the wrapper denies a present `breakwater.isolationScope` that is not an opaque non-empty string with `ISOLATION_SCOPE_INVALID`, and a present `breakwater.dryRun` that is not a boolean with `DRY_RUN_INVALID`.

An arbitrary execution, store, evaluator, or parser throw is not copied verbatim into audit. Safe built-in errors can register a static reason and bounded metadata.

## Connector decision codes

Branch on `code`, `policyKind` and `retryable` from the exported error types instead of parsing human reasons. `ConnectorDecisionCode` names the patch-stable catalogue; `ConnectorPolicyName` describes canonical categories. Diagnostic `policy` values remain arbitrary strings, including custom evaluator names.

Import `CONNECTOR_DECISIONS`, `isConnectorDecisionCode`, `connectorDecisionRetryable` and the error types from `@proofoftech/breakwater/connector-sdk` or the root package. The catalogue and its entries are frozen. The retryability helper rejects unknown codes; a structural code check classifies data without establishing who produced it.

| Code | Emitted for | Retryable |
| --- | --- | --- |
| `CONNECTOR_ALLOWED` | Fresh execution, replay, joined execution or simulation returns a result | false |
| `PERMISSION_GRANTED` | existing connector.authorize allow event | false |
| `APPROVAL_GRANTED` | existing connector.approval allow event | false |
| `IDEMPOTENCY_TAKEOVER` | existing separate stale-reservation takeover event; no new takeover behavior | false |
| `EGRESS_INPUT_INVALID` | guard received neither a supported URL string nor a URL-like object, or an `init.redirect` other than `'follow'`, `'manual'` or `'error'`; with the [standalone guard options](#standalone-guard-options), also a refused `init` member or header, an unmeasurable request body, an invalid `init.signal`, or a protocol upgrade under a bound | false |
| `EGRESS_URL_INVALID` | initial URL parsing refusal | false |
| `EGRESS_SCHEME_NOT_ALLOWED` | initial non-http(s) scheme | false |
| `EGRESS_HOST_NOT_DECLARED` | initial actual request host outside manifest, or with an empty label | false |
| `EGRESS_REDIRECT_URL_INVALID` | unparseable redirect Location | false |
| `EGRESS_REDIRECT_SCHEME_NOT_ALLOWED` | redirect to non-http(s) scheme | false |
| `EGRESS_REDIRECT_HOST_DENIED` | redirect host outside manifest, or with an empty label | false |
| `EGRESS_REDIRECT_SCHEME_DOWNGRADE` | redirect from HTTPS to HTTP | false |
| `EGRESS_REDIRECT_PORT_CHANGED` | effective port changes between hops, except HTTP port 80 upgrading to HTTPS port 443 | false |
| `EGRESS_REDIRECT_UNVERIFIABLE` | opaque status-0 redirect; Location unavailable | false |
| `EGRESS_REDIRECT_LIMIT_EXCEEDED` | guard refuses to follow beyond configured cap | false |
| `EGRESS_REDIRECT_BODY_UNREPLAYABLE` | one-shot body cannot be resent safely | false |
| `EGRESS_IP_LITERAL_DENIED` | standalone guard: URL host is an IP address under `denyIpLiterals` | false |
| `EGRESS_HOST_DENYLISTED` | standalone guard: URL host matches `deniedHosts` | false |
| `EGRESS_PORT_NOT_ALLOWED` | standalone guard: effective port outside `allowedPorts` | false |
| `EGRESS_REQUEST_BODY_TOO_LARGE` | standalone guard: request body exceeds `maxRequestBytes` | false |
| `EGRESS_RESPONSE_BODY_TOO_LARGE` | standalone guard: response body exceeds `maxResponseBytes` | false |
| `EGRESS_TIMEOUT` | standalone guard: call exceeds `timeoutMs` | false |
| `EGRESS_RESPONSE_STATUS_UNSUPPORTED` | standalone guard: a metered response has a body and a status outside 200-599 | false |
| `EGRESS_DENIED` | backward-compatible manually constructed standalone EgressDeniedError without explicit metadata | false |
| `EGRESS_HOST_NOT_ALLOWED_BY_ORG` | networkEgress rejects a declared host; independent of name override | false |
| `PERMISSION_PROJECTION_INVALID` | required-permission projection absent or malformed | false |
| `PERMISSION_MISSING` | valid projection lacks one or more required identifiers | false |
| `APPROVAL_GRANT_MISSING` | no valid matching structured approval grant, including stale/wrong/malformed grants | false |
| `RATE_LIMIT_EXCEEDED` | increment succeeded and exhausted configured budget | true |
| `RATE_LIMIT_STORE_BYPASSED` | allowed audit event when `'allow'` admits a call after a rate-limit increment throws or returns an invalid count | false |
| `IDEMPOTENCY_KEY_MISSING` | manifest requires a nonempty key | false |
| `IDEMPOTENCY_CONFLICT` | legacy or current atomic pending execution owns the same key | true |
| `IDEMPOTENCY_LEGACY_AMBIGUOUS` | ambiguous legacy tuple needs external association | false |
| `IDEMPOTENCY_MIGRATION_REQUIRED` | legacy writer drain acknowledgement absent | false |
| `DRY_RUN_UNSUPPORTED` | simulation requested without declared implementation | false |
| `DRY_RUN_INVALID` | SDK refuses a present `breakwater.dryRun` that is not a boolean, before any side effect | false |
| `WORKFLOW_SCOPE_MISSING` | crossWorkflowIsolation addresses workflow state without caller scope | false |
| `CROSS_WORKFLOW_ACCESS_DENIED` | target differs from caller workflow | false |
| `ISOLATION_SCOPE_MISSING` | tenantIsolation has no valid opaque scope | false |
| `ISOLATION_SCOPE_INVALID` | SDK refuses a present `breakwater.isolationScope` that is not an opaque non-empty string, before the evaluators | false |
| `BACKGROUND_OVERRIDE_DENIED` | SDK hard presence check rejects foreground-only argument override | false |
| `BACKGROUND_TASK_DENIED` | SDK refuses a call Mastra's standard agent loop runs as a background task on a connector whose manifest does not opt into background execution; Mastra's task runner still retries the refused task (see [`background`](#background)) | false |
| `BACKGROUND_EXECUTION_DENIED` | backgroundExecution evaluator rejects a write-class call whose arguments carry `_background`, whatever its value, and a call whose `sideEffect` is not a side-effect member; a call Mastra runs as a background task carries no `_background`, and the SDK refuses it with `BACKGROUND_TASK_DENIED` on a connector without the opt-in | false |
| `EVALUATOR_DENIED` | custom/legacy evaluator denial without more specific metadata | false |
| `EVALUATOR_FAILED` | tool evaluator throws or returns invalid new decision metadata | false |
| `STORE_UNAVAILABLE` | pre-execution idempotency `get`, `inspect`, or `reserve` exception, or rate-limit increment that throws or returns an invalid count under `'deny'` | true |
| `STORE_COMMIT_FAILED` | post-success put failed; audit only, successful result still delivered | false |
| `STORE_RELEASE_FAILED` | best-effort release failed; audit only, original failure remains primary | false |
| `CONNECTOR_EXECUTION_FAILED` | existing generic execute-failure audit; arbitrary application exception still propagates unchanged | false |
| `CONNECTOR_INPUT_INVALID` | invokeConnector input validation boundary | false |
| `CONNECTOR_OUTPUT_INVALID` | wrapper output validation audit and invokeConnector validation boundary | false |
| `CONNECTOR_UNREGISTERED` | invokeConnector did not receive a registered connector | false |
| `CONNECTOR_BOUNDARY_MODIFIED` | registered execution boundary fingerprint differs | false |
| `CONNECTOR_INVOCATION_OPTIONS_INVALID` | invokeConnector options that are not an object, carry an option outside `ConnectorInvocationOptions`, a `requestContext` that is not a `RequestContext`, or an invalid `toolCallId` | false |
| `CONNECTOR_BOUNDARY_UNVERIFIABLE` | public execute returned without entering protected wrapper and was not recognized input validation | false |


A retryable refusal permits another attempt after its condition clears, with the same logical operation and idempotency identity. It does not authorize a fresh key or prove that uncertain external effects can be repeated. Breakwater adds no automatic retries. A redirect refusal remains non-retryable because the preceding request may already have caused an effect.

Retryability is a flag for the caller. Mastra's background task runner does not read it: it retries a refused task, `BACKGROUND_TASK_DENIED` included, up to the task's retry count.

`ConnectorPolicyError` retains `connector`, `policy`, `reason` and its three-string constructor. It adds `kind: 'connector-policy'`, code, canonical category, retryability and code-specific details. A manually constructed legacy error receives `EVALUATOR_DENIED`; names never determine codes. Custom evaluators may still return `{ allowed: false, reason }`, or supply a denial code and its supported details. Invalid new metadata becomes `ConnectorEvaluatorError` with `EVALUATOR_FAILED`.

`ConnectorStoreError` identifies the actual store and operation. Before execution, a store failure retains the original exception on native `cause`, with a fixed public message and `STORE_UNAVAILABLE`. After a successful effect, a failed `put` is audited as `STORE_COMMIT_FAILED` while the successful result remains returned. A failed best-effort release is audited as `STORE_RELEASE_FAILED` while the original failure remains primary. The [Agent CLI adapter](agent-cli-connectors.md#error-handling) preserves the taxonomy while omitting raw causes.

`ConnectorValidationError` has `kind: 'connector-validation'` and the input/output code while keeping schema values, issue text and causes private. `ConnectorInvocationError` extends `TypeError` for the public ownership, options and enforcement-boundary refusals. Arbitrary application execution exceptions retain their original identity; their audit event uses `CONNECTOR_EXECUTION_FAILED`.

Safe details describe an extracted host/hop, declared or missing permission identifiers, policy version, or configured rate limit/window where the code supports them. They are copied rather than merged from arbitrary objects. Effective grants, idempotency keys, request bodies, full URLs and raw causes do not enter these new details. Host-authored diagnostic names and reasons remain prose; do not put secrets in them.

SDK-owned audit events carry `decisionCode`, `policyKind` and `retryable` from the same classification as the thrown error. Nested connector errors retain their causal code even when the outer event's decision is `error`. Shared audit fields remain optional for non-connector events. Input validation or invocation refusal can precede the configured audit wrapper, so such a refusal does not imply that an audit event exists.

## Network egress

Egress has nested policies:

```text
actual request host <= connector declaration <= deployment allowlist
```

### Declaration gate

`networkEgress({ allowedDomains })` compares every manifest host with the deployment list before execution. It catches a connector that declares more access than deployment policy permits.

Omit the policy when the deployment intentionally does not restrict declarations. An empty allowlist denies every declared host.

### Runtime fetch

`runtime.fetch`:

- accepts HTTP and HTTPS only;
- rejects invalid URLs;
- refuses a host with an empty label, such as `.api.example.com` or `api..example.com`, on the first request and every hop, even when a wildcard would match it; one trailing dot is accepted;
- refuses an `init.redirect` other than `'follow'`, `'manual'` or `'error'` before any request;
- checks the initial request and every redirect hop;
- follows redirects manually;
- rejects a redirect response in `'error'` mode with a `TypeError` (`fetch failed`) on every runtime;
- sends the base fetch `redirect: 'manual'` in every mode;
- removes `authorization`, `cookie`, `proxy-authorization`, and headers listed in `policies.credentialHeaders` from the request headers it passes to the base fetch on each followed redirect, including same-origin redirects;
- refuses redirects from HTTPS to HTTP and effective port changes between hops, except HTTP port 80 upgrading to HTTPS port 443;
- rewrites method/body according to redirect status semantics;
- refuses a 307/308 that would require replaying a one-shot stream body;
- enforces a bounded redirect count;
- reports the hostname, not a full query-bearing URL, in denial audit.

The base fetch never runs for a denied hop.

Declare every secret-bearing header name in `policies.credentialHeaders` or in `credentialHeaders` for standalone `egressFetch()`. The guard requires valid HTTP token names and matches them case-insensitively.

Configure the final endpoint directly if it needs credentials. If an endpoint responds to a write with a redirect, call it with `redirect: 'manual'` and handle the redirect response in the connector. An unauthenticated follow-up can fail after the write commits. If the connector throws on that failure, retrying with the same idempotency key can repeat the write.

### Standalone guard options

Use `egressFetch(allowedHosts, options)` to guard requests outside a connector. Import it from `@proofoftech/breakwater/egress-fetch` when the bundle must not contain `@mastra/core`; that entry does not load it at runtime. The package still declares `@mastra/core` as a required peer, so a package manager can ask for it at install time.

```typescript
import { egressFetch } from '@proofoftech/breakwater/egress-fetch';

const guardedFetch = egressFetch(['*.example.com'], {
  denyIpLiterals: true,
  deniedHosts: ['**.internal.example.com'],
  allowedPorts: [443],
  maxRequestBytes: 1_000_000,
  maxResponseBytes: 5_000_000,
  timeoutMs: 30_000,
  strictInit: 'drop',
  onDecision: (record) => console.log(JSON.stringify(record)),
});
```

An invalid option value throws a `TypeError` when the guard is constructed. Connectors do not expose the options below the `credentialHeaders` row.

| Option | Default | Effect | Refusal code |
| --- | --- | --- | --- |
| `fetch` | The global `fetch`, resolved per call | Transport the guard wraps | None |
| `denied` | Creates an `EgressDeniedError` | Maps a request denial to your own error; it does not receive `EgressGuardError` refusals | None |
| `maxRedirects` | `20` | Limits followed redirects; `0` refuses the first one | `EGRESS_REDIRECT_LIMIT_EXCEEDED` |
| `credentialHeaders` | No additional names | Adds header names to strip on followed redirects | None |
| `denyIpLiterals` | `false` | Refuses a URL whose parsed host is an IPv4 or IPv6 address, in any form the URL parser accepts. An IP address or a wildcard over one in `allowedHosts` throws at construction | `EGRESS_IP_LITERAL_DENIED` |
| `deniedHosts` | No denied hosts | Refuses matching hosts even when `allowedHosts` admits them: `api.example.com` is exact, `*.example.com` covers subdomains, and `**.example.com` covers the apex and its subdomains. Unlike an `allowedHosts` entry, a label may contain an underscore | `EGRESS_HOST_DENYLISTED` |
| `allowedPorts` | Any port | Limits the effective port, counting an omitted port as 80 for HTTP or 443 for HTTPS. An empty list refuses every port | `EGRESS_PORT_NOT_ALLOWED` |
| `maxRequestBytes` | No limit | Limits each request body. A known or declared length over the limit is refused before sending; a stream is counted as it is sent and aborted past the limit. A body whose length cannot be measured, such as `FormData`, is refused | `EGRESS_REQUEST_BODY_TOO_LARGE`, or `EGRESS_INPUT_INVALID` for an unmeasurable body |
| `maxResponseBytes` | No limit | Limits response bytes as the caller reads them, after any decompression by the transport. Passing the limit errors the read and cancels the upstream body | `EGRESS_RESPONSE_BODY_TOO_LARGE` |
| `timeoutMs` | No limit | Limits the whole call, across redirects and until the response body is read to its end | `EGRESS_TIMEOUT` |
| `onDecision` | No records | Receives [decision records](#decision-records) synchronously | None |
| `waitUntil` | None | Receives one promise per call that resolves once the completion record has been delivered; see [completion records on Workers](#completion-records-on-workers). Requires `onDecision` | None |
| `strictInit` | Off; `init` members and headers are forwarded | `'drop'` removes members outside the standard fetch set (including `cf`, `fetcher`, and `encodeResponseBody`), `Host`, hop-by-hop headers, and headers named by `Connection`. `'refuse'` denies a call that carries any of them | `EGRESS_INPUT_INVALID` with `'refuse'` |

The guard applies the host, port, and IP-address checks to the first request and to every redirect hop. A deny match wins over an allow match. `allowedPorts` does not permit a redirect to change ports; the rule under [Runtime fetch](#runtime-fetch) still applies.

`EGRESS_REQUEST_BODY_TOO_LARGE`, `EGRESS_RESPONSE_BODY_TOO_LARGE`, `EGRESS_TIMEOUT`, and `EGRESS_RESPONSE_STATUS_UNSUPPORTED` arrive as `EgressGuardError`. The other codes this section adds arrive as `EgressDeniedError`, or as the error your `denied` mapper returns.

Setting `maxRequestBytes`, `maxResponseBytes`, `timeoutMs`, or `onDecision` changes what the guard returns and sends:

- A response with a body is a new platform `Response` over a counted copy of that body, not the base fetch's own object. The base fetch must resolve to a platform `Response`.
- A response with a body and a status outside 200-599 is refused with `EGRESS_RESPONSE_STATUS_UNSUPPORTED`, because a platform `Response` cannot carry that status. The origin has already received the request.
- The base fetch receives the guard's abort signal, which follows `init.signal`. An `init.signal` that is not an `AbortSignal` is refused with `EGRESS_INPUT_INVALID`.
- A stream request body is wrapped to count it. On Workers, a stream sent with a `content-length` header keeps that length, and a stream that yields more or fewer bytes than it declares fails. Without the header, or on another runtime, the transport may send the stream chunked. Pass bytes instead when the origin requires `Content-Length`.

### Decision records

`onDecision` receives a frozen `EgressDecisionRecord`. A `hop` record reports the decision on a request before it is sent. One `completion` record reports how the call ended. A call aborted before its first request is sent can produce only the completion record.

Both kinds contain:

| Field | Content |
| --- | --- |
| `kind` | `hop` or `completion` |
| `call` | Number of the call on this guard, starting at 1; joins the records of one call |
| `decision` | `allowed` or `denied` |
| `code` | Refusal code, or `null` when allowed |
| `rule` | Normalized `allowedHosts` or `deniedHosts` entry that decided the hop, or `null` when no entry did |
| `host`, `port`, `scheme` | Normalized hostname, effective port, and scheme without its colon; `null` when the URL is invalid. `port` is also `null` when a non-HTTP URL names none |
| `method` | Uppercase method, or `null` when it is not an HTTP token of at most 32 characters |
| `hop` | `0` for the first request, or the redirect number |

A redirect refused with `EGRESS_REDIRECT_LIMIT_EXCEEDED` or `EGRESS_REDIRECT_UNVERIFIABLE` reports the destination that sent the redirect, because the guard did not check a next one.

A completion record describes the last hop and adds:

| Field | Content |
| --- | --- |
| `reason` | `completed`, `cancelled` (the caller cancelled the response body), `aborted` (the caller's signal), `refused` (the guard; see `code`), or `failed` (the transport or the caller's input) |
| `bytesSent` | Request body bytes handed to the transport, summed over hops, or `null` when a body could not be measured |
| `bytesReceived` | Response body bytes read for the caller |
| `durationMs` | Milliseconds from the start of the call to its end |

Records never contain the path, query, headers, or body. A hostname can itself identify a customer or carry data, so handle the records accordingly.

A throw from `onDecision` on a hop record stops the call before that request is sent. A throw on the completion record is discarded.

### Completion records on Workers

When the caller of a Worker cancels the response, disconnects, or stops without reading the body, the runtime can end the Worker's context. The guard then gets no cancel callback and its `timeoutMs` timer does not run, so the call has hop records but no completion record. To receive one, do both of the following:

- Pass the incoming `request.signal` as `init.signal`. It aborts on a disconnect from compatibility date `2026-11-17`, or with the `enable_request_signal` compatibility flag on an earlier date. The completion record then has the reason `aborted`, not `cancelled`.
- Hold the context with the `waitUntil` option until the guard has delivered the record. `onDecision` is synchronous, so pass the promise of any asynchronous write to `ctx.waitUntil()` as well.

```typescript
export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContext) {
    const guardedFetch = egressFetch(['*.example.com'], {
      timeoutMs: 20_000,
      onDecision: (record) => ctx.waitUntil(storeRecord(env, record)),
      waitUntil: (delivered) => ctx.waitUntil(delivered),
    });
    const response = await guardedFetch(request.url, {
      method: request.method,
      headers: request.headers,
      body: request.body,
      signal: request.signal,
    });
    return response as unknown as Response;
  },
};
```

A guard built once at module scope can use the `waitUntil` export of `cloudflare:workers` instead of `ctx.waitUntil()`.

Workers cancels `waitUntil()` work 30 seconds after the response is sent or the client disconnects. Without `request.signal`, a call whose remaining `timeoutMs` is longer than that still loses its completion record. Treat a call that has an allowed hop record and no completion record as one whose outcome is unknown.

### Standalone guard limits

- The guard does not resolve DNS. A hostname that resolves to a private, loopback, or link-local address is not refused, with or without `denyIpLiterals`. Block those addresses at the network layer.
- A response whose body is neither read to its end nor cancelled produces no completion record unless `init.signal` or `timeoutMs` ends the call. On Workers, `timeoutMs` ends it only while the context is alive; see [completion records on Workers](#completion-records-on-workers).
- A body cut short can look complete to an HTTP client. When `maxResponseBytes`, `timeoutMs`, or an upstream failure stops a metered body that a Worker is already sending to its own HTTP client, the client can receive a normally terminated, shorter body with the original status. Code that reads the guarded response itself gets the error, including a Worker that calls the guarding Worker and reads its response. If an HTTP client relies on the whole body, read it with `arrayBuffer()` before responding, and send an error status when that read rejects. If you stream it instead, only a completion record with the reason `completed` shows that the guard passed on the whole body; the client needs its own check, such as a length or digest it compares.
- The guard cannot meter an upgraded connection such as a WebSocket. With `maxRequestBytes`, `maxResponseBytes`, or `timeoutMs` set, it refuses a request that carries an `Upgrade` header before sending it, and refuses a response that switched protocols. Both use `EGRESS_INPUT_INVALID`. `strictInit: 'drop'` removes the header first, so the request goes out as plain HTTP. `onDecision` alone does not refuse an upgrade, and its records do not cover the upgraded connection's traffic.

### Residual boundary

Headers that the transport adds through `policies.fetch` or a request option such as `init.dispatcher` are outside the guard.

The wrapper does not intercept:

- global `fetch`;
- sockets;
- a vendor SDK's private transport;
- the child process used by an Agent CLI connector.

Inject `runtime.fetch` into compatible SDKs. Apply infrastructure network policy for process-wide enforcement. A connector using a transport outside the guard declares `egressEnforcement: 'declaration-only'`; `connectorEgressPosture()` reads that declaration and connector audit events record it as `detail.egressEnforcement`.

The connector authoring guide shows how to [flag global fetch in connector modules](https://github.com/ProofOfTechOrg/anchorage/blob/main/packages/breakwater/CONNECTORS.md#flag-global-fetch-in-connector-modules) and [pass the guarded fetch to vendor SDKs](https://github.com/ProofOfTechOrg/anchorage/blob/main/packages/breakwater/CONNECTORS.md#pass-the-guarded-fetch-to-vendor-sdks).

## Approval context

`breakwater.connectorGrants` is a structured capability array in Mastra's `RequestContext`. `breakwater.connectorExecution` identifies the current runtime leg. `breakwater.principalPermissions` carries the executing principal's server-resolved permissions for the `requiredPermissions` gate. Whoever can write any of these values can affect authorization, so only trusted runtime code may populate them.

Flowsafe's approval provider reads approved D1 records and derives grants for each runtime leg, and its agent thread host projects the permission resolution the same way. A public resume body, signal, model output, workflow input, tool result, schedule row, or background task cannot supply any of these keys.

Breakwater supports these explicit scopes:

- `tool-call`: connector, workflow, run, exact suspension, and Mastra `toolCallId`
- `suspension`: connector, workflow, run, and exact suspension
- `run`: connector, workflow, and run for a trusted standing grant

Each scope can also carry Breakwater's optional opaque `isolationScope` when a trusted non-Flowsafe host defines another logical partition. Flowsafe grants omit it.

Durable-agent approvals use `tool-call` scope because Mastra persists and reproduces `toolCallId` through retry and reconstruction. Workflow gates use `suspension` scope because an arbitrary workflow suspension has no reproducible tool-call identity.

Grant checks run on every attempt. A retry of the same durable tool call keeps the same identity and remains authorized. A new model tool call receives a new ID and requires approval. Use `breakwater.idempotencyKey` when retrying a side effect must replay instead of execute again.

Legacy connector ID arrays and malformed structured grants fail closed. Breakwater does not hash inputs or consume one-shot nonces: canonical serialization, redaction, retry, and atomic consumption semantics are not established at this boundary.

The dry-run branch is the only approval exemption because its separate implementation is required to have no side effect.

## Idempotency

New records use a private versioned key whose tuple components are encoded
without an ambiguous delimiter. Store keys are opaque; applications must not
construct or parse them.

The legacy v1 key was:

```text
[isolationScope:]connectorId:idempotencyKey
```

The connector ID remains colon-free because rate-budget keys retain their
`[isolationScope:]connectorId` shape to preserve active windows. The isolation
prefix appears when the trusted host sets `breakwater.isolationScope`, an
opaque non-empty string.

Every call probes its exact v1 key before using v2:

- An unscoped key whose business key contains no colon is unambiguous. A completed record replays, and a pending record denies until retry.
- Every scoped key and every unscoped business key containing a colon is ambiguous. A pending or completed v1 row fails with `idempotency-key-migration`; Breakwater never guesses which tuple owns it.
- An absent v1 row can proceed only with `idempotencyKeyMigration: 'legacy-writers-drained'`. This prevents an old writer from creating the legacy row after the new writer inspected it.

To upgrade, stop and drain all old writers that share the store. Set
`idempotencyKeyMigration: 'legacy-writers-drained'` only after that drain.
Inventory legacy rows through the connector-bound helper; it derives the private
v1 key without exposing either storage format:

```typescript
import {
  inspectLegacyConnectorIdempotency,
  migrateLegacyConnectorIdempotency,
} from '@proofoftech/breakwater/connector-sdk';

const identity = {
  idempotencyKey: 'invoice:2026-08-12',
  isolationScope: 'acme',
};
const inventory = await inspectLegacyConnectorIdempotency(connector, identity);
```

Use business or audit evidence to associate each ambiguous row with exactly one
tuple. When that proof exists, pass the exact inventoried record back to the
supported D1 migration:

```typescript
if (inventory.state === 'replay') {
  const result = await migrateLegacyConnectorIdempotency(connector, {
    ...identity,
    expectedRecord: inventory.record,
  });
}
```

The expected record detects a row changed after inventory; it does not itself
prove tuple ownership. The helper requires an ambiguous identity, the
drained-writer acknowledgement, and `D1IdempotencyStore` with transactional
`batch()`. It validates and transforms the legacy output through the connector's
synchronous output schema, guards the exact source value, writes the validated
value under v2, and deletes v1 in one D1 transaction. Store keys remain opaque.

Successful states are `migrated` and idempotent `already-migrated`. Expected
non-mutating outcomes are `source-absent`, `source-pending`, `source-mismatch`,
`target-conflict`, and `output-invalid`. Pending, changed, invalid, conflicting,
and unproven rows remain in place so calls continue to fail closed. Safe legacy
rows remain a read-only replay fallback.

### In-memory store

`InMemoryIdempotencyStore` supports atomic reservation and same-isolate in-flight joining. It is bounded and evictable; its `maxEntries` bound must be a positive safe integer, and an option other than `maxEntries` is refused. It does not protect two Worker isolates or two per-run Durable Objects.

It also exposes non-mutating `inspect()` for migration tests and single-process
upgrades.

### D1 store

`D1IdempotencyStore` claims a key through an atomic insert. A reservation carries a lease token:

- `reserved`: this caller executes;
- `replay`: return the stored result;
- `pending`: another owner still executes.

A stale pending row can be taken over after `pendingTtlMs`. Token-guarded commit and release stop a stale holder from overwriting or deleting the new lease.

The normal `IdempotencyDatabase` seam remains prepare-only. Supported migration
additionally requires the exported `IdempotencyBatchDatabase` shape. Its
`batch()` must provide D1-compatible ordered transaction semantics and roll back
the whole sequence when a statement fails.

New v2 records contain the exact validated/transformed public output. Replays
return that value without rerunning a stateful schema. A safe legacy v1 record
is validated/transformed once on read because it predates the v2 commit
invariant.

Set the TTL above the longest connector or Agent CLI timeout. The constructor
requires a positive safe integer no greater than 8,640,000,000,000,000 ms.

Durable custom stores must implement both `AtomicIdempotencyStore` and
`InspectableIdempotencyStore`. `inspect()` distinguishes absent, pending, and
completed legacy rows without reserving or releasing them. An atomic store
without that capability is rejected at connector construction.

Execution or rate-limit failures before a successful side effect release the
reservation. If output validation fails after execution, Breakwater does not
commit the invalid result and leaves an atomic reservation pending until stale
takeover or operator recovery; releasing it immediately could duplicate the
completed side effect. A successful side effect followed by a failed
result-store write returns the result and audits degraded replay protection;
throwing at that point would likewise invite a duplicate retry.

`D1IdempotencyStore` persists JSON-native results and the established
top-level `undefined` result. Values that JSON would silently change—such as
`Date`, `Map`, repeated object references, non-finite numbers, sparse arrays,
or nested `undefined`—fail the final write before the row changes. The public
result is returned with a degraded-store audit and the atomic reservation
remains pending, so D1 never replays a different type or structure.

## Rate-limit store

`InMemoryRateLimitStore` is per isolate. In a one-Durable-Object-per-run host, that is effectively per run.

`D1RateLimitStore` shares the window across isolates. Flowsafe uses it for deployment-wide enforcement.

The declared count must be a safe integer from 1 through
`Number.MAX_SAFE_INTEGER`. D1 executes its post-increment count and guarded
expired-window cleanup in one transaction. If cleanup fails, the increment
rolls back and execution remains rejected, so the retry does not inherit
phantom quota spend.

The exported structural `RateLimitDatabase` seam requires D1-compatible
transactional `batch()` behavior. A custom adapter must roll back every
statement when any statement in the batch fails.

Both idempotency and rate identities include the isolation scope when present,
but their storage encodings differ. A generic host that requires logical
partitioning can add `tenantIsolation()` so a missing scope is denied. Do not
add it to a Flowsafe connector: the physically isolated runtime intentionally
reserves and omits that scope.

## Workflow isolation

Flowsafe writes the current workflow id to `breakwater.workflowScope`.

Register:

```typescript
crossWorkflowIsolation({
  targetScopeOf: ({ input }) => {
    if (
      typeof input === 'object' &&
      input !== null &&
      'workflowId' in input
    ) {
      return String(input.workflowId);
    }
    return undefined;
  },
});
```

No target means the call is not accessing workflow state. A target with a missing or different caller scope is denied.

The target extractor must identify a server-relevant state namespace. It must not transform a client value into trusted caller scope.

## Direct, workflow, and agent calls

The wrapped `execute` is the common enforcement point:

- direct application call;
- Mastra workflow step;
- nested tool call;
- ordinary agent tool call;
- durable-agent tool call;
- idempotent replay;
- dry-run.

Mastra input/output processors are complementary and do not replace this wrapper.

## Authoring and tests

Follow the [connector authoring guide](https://github.com/ProofOfTechOrg/anchorage/blob/main/packages/breakwater/CONNECTORS.md).

At minimum, test:

1. permitted execution;
2. declaration egress denial;
3. actual fetch denial, including redirect;
4. required-permission denial without a valid projection, where declared;
5. approval denial and grant success;
6. dry-run with zero side effects;
7. idempotent replay and concurrent callers;
8. rate-limit boundary;
9. missing opaque isolation scope when a generic host explicitly requires one;
10. workflow target mismatch where relevant;
11. audit safety for arbitrary throws;
12. packed npm consumer behavior.

For Agent CLIs, also read [Agent CLI connectors](agent-cli-connectors.md).

### Assert connector conformance

Use `assertConnectorConformance(factory, { manifest, cases, entryPoints? })` from the root or connector SDK export to certify supplied cases for an enforced connector. The synchronous factory must wire both supplied policy members, `fetch` and `audit`. The [connector authoring guide](https://github.com/ProofOfTechOrg/anchorage/blob/main/packages/breakwater/CONNECTORS.md#assert-connector-conformance) explains the expectations, preset wiring, instrumentation refusals, and timeout handling.

A conformant run returns a `ConnectorConformanceReport`; otherwise `ConnectorConformanceError.report` contains it. The report exposes `conformant`, the resolved `posture` when available, `instrumented` labels, per-case evidence, a flat `findings` list, and `limit`. Case results expose their name, `proved` outcome, observed `guardedHosts`, refused `escapes`, positional `decisionCodes`, `transportCalls`, `auditEvents`, and their view of the findings. A finding has a code, reason, optional case name, an optional policy member for wiring failures, and an optional `observedAfterCase` naming the settled case whose abandoned work produced a run-level finding.

On an absent or configurable entry point, the harness installs an accessor whose getter returns the trap. An assignment to that instrumented entry point is recorded when it happens as `INSTRUMENTATION_REPLACED` and is not applied; the trap stays in place. A writable non-configurable data property uses assignment installation, which offers no defence against assignments during execution. A redefinition or assignment still in place when the case settles or times out, or when the probe factory returns, is reported as `INSTRUMENTATION_REPLACED`. A redefinition or deletion the case itself reverses before it settles is one of the channels listed under [Conformance limits](https://github.com/ProofOfTechOrg/anchorage/blob/main/packages/breakwater/CONNECTORS.md#conformance-limits). When verification fails, the case is ineligible for the outcome check and proves `nothing`. An `INSTRUMENTATION_UNSUPPORTED` or `INSTRUMENTATION_REPLACED` finding during probe construction refuses the run.

| Finding | Meaning |
| --- | --- |
| `CASE_INVOCATION_FAILED` | Invocation failed before or during invocation; the reason names the error's constructor, uses `unknown` when that name is unavailable, unreadable, or not a plain identifier of at most 64 characters, or describes a thrown non-Error value by type, without the message or value. During invocation, policy denials, boundary errors, and harness refusals retain their existing classifications. |

The report states this finite-case limit:

> conformance covers only the supplied cases, in this isolate, for the duration of each case; channels a run observes, and channels it does not, are described under Conformance limits in the CONNECTORS.md that ships with this package, at https://github.com/ProofOfTechOrg/anchorage/blob/main/packages/breakwater/CONNECTORS.md#conformance-limits
