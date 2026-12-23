# Authoring connectors

A breakwater connector is a Mastra tool created with `createConnector()`
instead of `createTool()`. It has the same input, output, and execution model,
plus a permission manifest that the wrapper enforces on agent, workflow,
nested, and direct calls.

Use a connector for any tool that reads external data, changes state, calls a
network service, or needs a durable retry or execution budget. The manifest is
not documentation metadata. A mismatch between the manifest and the
implementation is a security defect.

The authoritative lower-level contract is the
[connector interface](https://github.com/ProofOfTechOrg/anchorage/blob/main/docs/connector-interface.md).
This guide explains how to implement and operate it.

## Install the authoring dependencies

```bash
npm install @proofoftech/breakwater @mastra/core zod
```

Import from the focused subpath:

```typescript
import {
  createConnector,
  type IdempotencyStore,
  type RateLimitStore,
} from '@proofoftech/breakwater/connector-sdk';
```

## Build a complete connector

This example declares every control required for a write connector with
network access, approval, idempotency, dry-run support, and a rate limit.
Stores are injected because their lifecycle is a deployment decision.

```typescript
import type { AuditLogger } from '@proofoftech/breakwater/audit';
import {
  createConnector,
  type IdempotencyStore,
  type RateLimitStore,
} from '@proofoftech/breakwater/connector-sdk';
import { z } from 'zod';

interface SlackPosterOptions {
  audit?: AuditLogger;
  idempotencyStore: IdempotencyStore;
  idempotencyKeyMigration: 'legacy-writers-drained';
  rateLimitStore: RateLimitStore;
  webhookHost?: string;
}

export function createSlackPoster(options: SlackPosterOptions) {
  const webhookHost = options.webhookHost ?? 'hooks.slack.com';

  return createConnector({
    id: 'slack.post-message',
    description: 'Post a message through a Slack incoming webhook',
    inputSchema: z.object({
      webhookPath: z.string().startsWith('/services/'),
      text: z.string().min(1),
    }),
    outputSchema: z.object({
      delivered: z.boolean(),
      simulated: z.boolean().optional(),
    }),
    permissions: {
      sideEffect: 'write',
      egress: [webhookHost],
      requiresApproval: true,
      idempotencyKey: true,
      dryRun: true,
      rateLimit: '60/min',
    },
    policies: {
      audit: options.audit,
      idempotencyStore: options.idempotencyStore,
      idempotencyKeyMigration: options.idempotencyKeyMigration,
      rateLimitStore: options.rateLimitStore,
      networkEgress: {
        allowedDomains: ['hooks.slack.com'],
      },
    },
    execute: async (input, _context, runtime) => {
      const response = await runtime.fetch(
        `https://${webhookHost}${input.webhookPath}`,
        {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ text: input.text }),
        },
      );
      if (!response.ok) {
        throw new Error(`Slack webhook returned ${response.status}`);
      }
      return { delivered: true };
    },
    dryRunExecute: async () => ({
      delivered: false,
      simulated: true,
    }),
  });
}
```

Keep connector IDs stable and colon-free. Dotted IDs such as
`slack.post-message` work with approval globs and cannot collide with the
unchanged `[scope:]connector` rate-limit keys. `createConnector()` rejects an
empty ID and an ID containing `:`, whitespace, or a control or format
character such as a zero-width space. Idempotency uses a separate
collision-proof v2 encoding.

## Understand the execution order

Mastra validates the input schema before the connector wrapper runs. The
wrapper then applies:

1. The foreground-only checks: a `_background` argument, and a call Mastra's
   standard agent loop runs as a background task.
2. The organization egress policy and custom evaluators, in registration
   order.
3. The required-permissions authorization check, when declared.
4. The dry-run branch, when requested.
5. The approval grant check.
6. The idempotency lookup or atomic reservation, when declared.
7. The rate-limit increment for an actual execution.
8. Your `execute()` function.
9. Per-request and per-redirect host checks whenever `runtime.fetch()` runs.
10. Wrapper output-schema validation and transformation before a replay result
    is committed.
11. The idempotency result commit for a valid fresh keyed result.
12. Mastra consumes that captured Standard Schema result without rerunning a
    stateful validator.

New v2 replay records store that exact validated/transformed public result, so
a replay does not execute or transform it again. A safe legacy v1 result still
crosses the schema boundary once because it predates this invariant.

Dry runs pass through the pre-execute evaluators and the
required-permissions check but skip approval, idempotency, and rate-limit
consumption. Replays and same-isolate in-flight joins do not consume rate
budget.

An execution or rate-limit failure before a successful side effect releases an
owned atomic reservation. If output validation fails after `execute()`
returns, the result is not committed and the reservation stays pending until
stale takeover or operator recovery; releasing it immediately could duplicate
the completed side effect.

Calls that reach the wrapper record the relevant allow, deny, or failure events
through the configured `AuditLogger`. Secondary events can also report a
degraded store or a stale idempotency reservation takeover.

## Declare the manifest honestly

| Field | Meaning | Enforced behavior |
| --- | --- | --- |
| `sideEffect` | The worst state change the connector can cause | `read` is read-only. `write`, `destructive`, and `idempotent` are write-class. `destructive` requires approval by default. Mastra MCP hints are derived from this value. |
| `egress` | Every hostname the connector contacts | Entries must be bare hosts or leading `*.` wildcards. The organization policy gates the declared list. `runtime.fetch` gates actual HTTP(S) requests and redirect hops against the declaration. An empty or absent list means no network through that fetch. |
| `egressEnforcement` | Whether the declared list binds actual traffic | `enforced` asserts every HTTP request leaves through `runtime.fetch`, and covers a connector that issues no HTTP request at all: it is a claim about HTTP traffic, not about platform bindings (D1, KV, R2, service bindings), which the guard never sees. `declaration-only` states a vendor SDK or child process carries its own transport. An omitted field resolves to `declaration-only`. `connectorEgressPosture()` reads the resolved value and every connector audit event carries it. |
| `requiresApproval` | This connector always needs human approval | Real execution requires a matching structured grant in `breakwater.connectorGrants`, regardless of call path. Mastra's native approval pause is also enabled, but the grant remains the authorization token. Must be a boolean when present. |
| `dryRun` | A side-effect-free simulation exists | Requires `dryRunExecute`. The wrapper rejects a `dryRunExecute` that the manifest does not declare. A dry-run request never falls through to real execution. Must be a boolean when present. |
| `idempotencyKey` | Repeated operation identities must replay | Requires `policies.idempotencyStore` and a non-empty `breakwater.idempotencyKey` for each real call. Must be a boolean when present. |
| `rateLimit` | Fixed-window execution budget | Uses `<count>/<unit>`, where unit is `s`, `sec`, `second`, `m`, `min`, `minute`, `h`, `hour`, `d`, or `day`. Requires `policies.rateLimitStore`. |
| `background` | The connector may run as a Mastra background task and receive a `_background` argument | Allowed only on `read` connectors, and must be a boolean. Without it, the wrapper refuses both; see [Run connectors in the background](#run-connectors-in-the-background) for where that refusal reaches and why it is not final. Write-class connectors are foreground-only in v1. This permission does not itself configure Mastra background-task eligibility. |
| `requiredPermissions` | Server-derived permissions the principal must hold to invoke the connector at all | All-of list of canonical dotted identifiers, validated at construction. Every call — dry-runs included — requires a trusted `breakwater.principalPermissions` projection holding every identifier, checked before the approval grant so an approval cannot elevate an unauthorized principal. Missing or malformed projections fail closed. |

A manifest field outside this table is refused at construction, as is a
connector configuration field outside `ConnectorConfig`, so a misspelled
requirement fails instead of being ignored.

Classify by the worst operation reachable from `execute()`. A create-or-replace
operation is destructive if it can overwrite existing state. An idempotent
write is still write-class; `idempotent` describes safe repetition, not lack
of side effects.

`connectorManifest(tool)` returns the immutable manifest associated with a
breakwater connector, or `undefined` for another Mastra tool. The wrapper also
derives MCP `readOnlyHint`, `destructiveHint`, `idempotentHint`, and
`openWorldHint` annotations from this manifest. These hints describe the tool;
the wrapper remains the enforcement boundary.

`connectorEgressPosture(tool)` reads the resolved egress posture, defaulting to
`declaration-only` when the manifest omits it and returning `undefined` for
a tool that `createConnector()` did not build.

### Run connectors in the background

`background: true` tells the breakwater wrapper that a read connector may run
as a Mastra background task and accept a `_background` argument. Mastra owns
whether an agent or tool is eligible for background execution: an agent's
`backgroundTasks.tools: 'all'`, a per-tool entry, or an assigned
`tool.background` makes a tool eligible, and Mastra then runs it as a deferred
background task without any `_background` argument.

For every connector whose manifest does not set `background: true`, the
wrapper refuses a call that Mastra's standard agent loop runs as a background
task in the process that dispatched it, with `BACKGROUND_TASK_DENIED`. The
refusal does not reach:

- Mastra's durable agent loop, which passes no background flag to the tool;
- a task Mastra runs through a static executor, with no agent context. A
  Mastra with background tasks enabled registers one for every tool of every
  registered agent, and uses it when the dispatching process's task context is
  gone: a task queued or recovered after a restart, or run on a separate
  worker;
- a connector called from inside background work, such as a background
  sub-agent or workflow tool, or another tool's `execute`;
- a Flowsafe `BackgroundTaskHost` executor.

The refusal is not final. Mastra's task runner retries a refused task up to
the task's retry count, and the model can raise that count through
`_background.maxRetries`, which overrides the tool and manager settings. Each
attempt records a denial. `BACKGROUND_TASK_DENIED` is not retryable only in
Breakwater's sense: `retryable` is a flag for the caller, and Mastra's task
runner does not read it. While the task is still running with retries left,
or still queued, a Mastra that starts on the same storage with
`recoverStaleTasksOnStart` (Mastra's default, `true`) recovers it through a
static executor, which the refusal does not reach.
`recoverStaleTasksOnStart: false` stops that recovery for every task.

`createGuardedAgent()` disables background dispatch for its agent, and
Flowsafe's `RunnerRuntime` and agent thread host run no background-task
manager. On a raw Mastra agent, do not make a connector without
`background: true` background-eligible, and do not register one as a
`BackgroundTaskHost` executor.

Mastra's standard agent loop removes a truthy `_background` from the tool
arguments before dispatch. A falsy value stays in the arguments and reaches the
wrapper, which refuses any call whose arguments carry `_background` on a
connector without the opt-in, whatever the value. The `backgroundExecution()`
evaluator applies the same presence test to write-class calls, for direct or
nested calls whose raw arguments still contain `_background`.

## Configure policies and stores

`ConnectorPolicies` supplies the deployment environment:

| Policy field | Purpose | Required when |
| --- | --- | --- |
| `networkEgress` | Organization allowlist for declared connector hosts | Optional. Omit it for no organization-level declaration gate. A present value must be an object. |
| `writePermissions` | Connector-ID globs that require approval, plus the destructive default | Optional. `permissions.requiresApproval` works without it. |
| `evaluators` | Additional `ToolPolicyEvaluator` instances | Optional. They run after `networkEgress` and before all execution branches. A present value must be an array of evaluators, each with a string `name` and an `evaluate` function. |
| `idempotencyStore` | Replay records and atomic reservations | `permissions.idempotencyKey` is true. |
| `idempotencyKeyMigration` | Acknowledge that legacy writers sharing the store are stopped and drained | A missing legacy record may execute under the v2 key format. |
| `rateLimitStore` | Atomic fixed-window counters | `permissions.rateLimit` is present. |
| `rateLimitStoreFailure` | Whether to execute after a rate-limit increment failure | Defaults to `'deny'`. `'allow'` requires `sideEffect: 'read'` and `policies.audit`. |
| `audit` | Structured decision logger | Required for `'allow'`. Recommended for production deployments. |
| `fetch` | Base fetch wrapped by `runtime.fetch` | Optional. Inject vendor mocks in tests or a platform fetch in nonstandard runtimes. |
| `requireEgressEnforcement` | Refuse a connector whose posture is not `enforced` | Optional. Pass it on a call whose connector must not rely on a boundary outside `runtime.fetch`. |

`policies` must be an object, and a field outside this table is refused.

The included tool evaluators are:

- `networkEgress()` denies a declaration outside an organization allowlist.
- `crossWorkflowIsolation()` compares a connector-specific target with the
  runtime-minted workflow scope.
- `tenantIsolation()` denies calls without a non-empty isolation scope,
  including dry runs.
- `backgroundExecution()` denies a write-class call whose arguments carry
  `_background`, whatever its value, and a call whose `sideEffect` is not a
  side-effect member. A call Mastra runs as a background task carries no
  `_background`; the wrapper refuses that call instead.

`approvalRequired()` is the shared resolver used by the wrapper. It combines
the connector's `requiresApproval`, destructive-by-default behavior, and
organization `requireApproval` globs, and refuses a `manifest` field outside
`PermissionManifest` and a present `requiresApproval`, `dryRun`,
`idempotencyKey` or `background` that is not a boolean, as `createConnector()`
does.

`WritePermissionsPolicy.requireApproval` accepts connector-ID patterns whose
only wildcard token is `*`, such as `salesforce.*`. Every other character is
literal, and a pattern follows the connector-ID character rule, so a pattern
with a trailing space or a zero-width character is refused instead of never
matching. `destructiveRequiresApproval` defaults to `true`; set it to `false`
only when another explicit policy owns every destructive call. A
`writePermissions` field other than `requireApproval` and
`destructiveRequiresApproval` is refused.

## Invoke a connector from a trusted host

Direct and workflow calls must carry the same context that an approved agent
resume would receive.

```typescript
import { RequestContext } from '@mastra/core/request-context';
import {
  CONNECTOR_EXECUTION_CONTEXT_KEY,
  CONNECTOR_GRANTS_CONTEXT_KEY,
  IDEMPOTENCY_KEY_CONTEXT_KEY,
  invokeConnector,
} from '@proofoftech/breakwater/connector-sdk';
import { WORKFLOW_SCOPE_CONTEXT_KEY } from '@proofoftech/breakwater/policy-engine';
import { PRINCIPAL_PERMISSIONS_CONTEXT_KEY } from '@proofoftech/breakwater/rbac';

const requestContext = new RequestContext();
requestContext.set(WORKFLOW_SCOPE_CONTEXT_KEY, 'incident-response');
requestContext.set('runId', 'server_minted_run_id');
const suspension = {
  stepPath: ['approve-notice'],
  suspendedAt: 1751882400000,
};
requestContext.set(CONNECTOR_EXECUTION_CONTEXT_KEY, {
  kind: 'resume',
  workflowId: 'incident-response',
  runId: 'server_minted_run_id',
  suspension,
});
requestContext.set(CONNECTOR_GRANTS_CONTEXT_KEY, [{
  scope: 'suspension',
  connectorId: 'slack.post-message',
  workflowId: 'incident-response',
  runId: 'server_minted_run_id',
  suspension,
}]);
// Only when the connector declares requiredPermissions: the executing
// principal's server-resolved permissions and the policy snapshot version.
requestContext.set(PRINCIPAL_PERMISSIONS_CONTEXT_KEY, {
  permissions: ['incidents.notify'],
  policyVersion: 'access-policy-2026-08',
});
requestContext.set(IDEMPOTENCY_KEY_CONTEXT_KEY, 'incident-481:notice');

const result = await invokeConnector(
  slackPoster,
  {
    webhookPath: '/services/...',
    text: 'Incident 481 is being investigated.',
  },
  { requestContext },
);
```

`invokeConnector()` accepts only an unmodified connector returned by `createConnector()`. It calls the connector's public Mastra execution boundary, so input and output schemas and every Breakwater gate still run. It creates the required observation context and forwards an optional `RequestContext`, abort signal, observer, and trusted tool-call ID. Options that are not an object, an option other than those four, and a `requestContext` that is not a `RequestContext` are refused with `CONNECTOR_INVOCATION_OPTIONS_INVALID`, since a misspelled `requestContext` would drop a dry-run request and run the real side effect.

This example shows the values a trusted runtime must produce. Application routes must not construct them from client data. Do not accept `CONNECTOR_GRANTS_CONTEXT_KEY`, `CONNECTOR_EXECUTION_CONTEXT_KEY`, `PRINCIPAL_PERMISSIONS_CONTEXT_KEY`, `ISOLATION_SCOPE_CONTEXT_KEY`, `runId`, or `WORKFLOW_SCOPE_CONTEXT_KEY` from clients. A multi-tenant host should also register `tenantIsolation()` so a missing scope becomes a denial instead of a shared cache or budget. The isolation scope is an opaque non-empty string; the wrapper denies any other present value with `ISOLATION_SCOPE_INVALID` before the evaluators, because reading it as no scope would share replay records, budgets and grant matches between tenants.

For a `tool-call` grant, pass the exact runtime-owned identity separately:

```typescript
await invokeConnector(connector, input, {
  requestContext,
  toolCallId: trustedToolCallId,
});
```

Do not store this value in `RequestContext` or build a partial Mastra agent context. Concurrent calls can share a `RequestContext` while carrying different tool-call identities. A validation failure throws `ConnectorValidationError` with a stable kind/code, connector ID and phase, `input` or `output`. It never exposes Mastra's message, schema issue text, invalid value, or cause.

To request simulation:

```typescript
import {
  DRY_RUN_CONTEXT_KEY,
} from '@proofoftech/breakwater/connector-sdk';

requestContext.set(DRY_RUN_CONTEXT_KEY, true);
```

A dry-run call does not need an approval grant or idempotency key. It still
passes the organization egress and custom evaluator gates, and — when the
manifest declares `requiredPermissions` — the authorization gate: a
simulation still needs an authorized principal. Only `true` requests a
simulation and `false` requests a real call; any other present value, such as
the string `'true'`, is denied with `DRY_RUN_INVALID` before any side effect.

## Use the right idempotency store

`InMemoryIdempotencyStore` is bounded, atomic within one isolate, and suitable
for tests or a single long-lived process. It cannot protect a write across
isolates or restarts. Its optional `maxEntries`, a positive safe integer,
defaults to 1,000 completed records; pending reservations are not evicted. An
option other than `maxEntries` is refused.

`D1IdempotencyStore` provides:

- lazy table creation;
- an atomic insert claim so only one isolate reserves a key;
- an opaque lease token on finalize and release;
- completed-result replay;
- stale-pending takeover after a crashed holder.

```typescript
import {
  D1IdempotencyStore,
  D1RateLimitStore,
  inspectLegacyConnectorIdempotency,
  migrateLegacyConnectorIdempotency,
} from '@proofoftech/breakwater/connector-sdk';

const idempotencyStore = new D1IdempotencyStore(env.DB, {
  table: 'breakwater_idempotency',
  pendingTtlMs: 15 * 60 * 1_000,
});
const rateLimitStore = new D1RateLimitStore(env.DB, {
  table: 'breakwater_rate_limit',
});
```

`pendingTtlMs` must exceed the longest real execution. A takeover that fires
while the original holder is still running can duplicate a write. The default
is 900,000 ms. The Agent CLI wrapper checks this against its own timeout when
both idempotency and a store exposing `pendingTtlMs` are configured. The
constructor accepts only positive safe integers up to 8,640,000,000,000,000 ms.
`D1IdempotencyStoreOptions.now` is a clock override for deterministic tests;
production should use the default clock. An option outside
`D1IdempotencyStoreOptions` is refused.

Durable custom stores must implement `AtomicIdempotencyStore` and
`InspectableIdempotencyStore`. The non-mutating `inspect()` call distinguishes
an absent legacy key from pending work during migration. A durable get-then-put
implementation can let two isolates miss and execute the same key at once.

Store failure handling is designed around side-effect safety:

- A read or reservation failure occurs before execution and fails closed.
- A final `put()` failure after the side effect is audited, but the successful
  result is returned. Failing the call would invite a duplicate retry.
- A reservation release failure is audited and recovered through stale
  takeover.

`D1IdempotencyStore` accepts JSON-native results plus the established top-level
`undefined` result. It rejects values that JSON would silently change, such as
`Date`, `Map`, repeated object references, non-finite numbers, sparse arrays,
or nested `undefined`, before finalizing the row. The wrapper returns the
successful public result, audits the failed `put()`, and leaves an atomic
reservation pending instead of storing a replay with a different type or
structure.

New idempotency records use an opaque, versioned composite key. Do not construct
or parse it. The previous `[isolationScope:]connectorId:idempotencyKey` form is
read only during migration. An unscoped legacy key without a colon remains
safe to replay. Every scoped legacy key and every unscoped business key that
contains a colon is ambiguous and fails closed instead of replaying into a
possibly different identity.

Before setting `idempotencyKeyMigration: 'legacy-writers-drained'`, stop and
drain every old writer sharing the store. Inventory legacy rows, and map any
ambiguous row to exactly one business identity using external evidence. Leave
an unproven row in place: affected calls continue to fail closed. Without the
acknowledgement, an absent legacy key cannot execute because an old writer
could still create it after inspection.

`createConnector()` validates `idempotencyKeyMigration` at construction for
inline `policies`. With caller-held `policies`, it reads the live property on each
execute that reaches the absent-legacy migration gate and on each validated,
ambiguous `migrate()` attempt that reaches the acknowledgement gate. A replay,
an `IDEMPOTENCY_CONFLICT` denial, or an `IDEMPOTENCY_LEGACY_AMBIGUOUS` denial
for an existing legacy key resolves before that execute read. Setting or
withdrawing the acknowledgement after construction therefore affects the next
eligible call. A connector built from `singleTenantConnectorPolicies()` reads
the preset's frozen snapshot, so later changes to the preset inputs do not
change its acknowledgement. A connector built from `policyBundle` uses the
acknowledgement validated when the bundle was compiled.

For the shipped D1 store, inventory and migrate through the connector-bound
helpers instead of constructing storage keys or writing ad hoc SQL:

```typescript
const identity = {
  idempotencyKey: 'invoice:2026-08-12',
  isolationScope: 'acme',
};
const inventory = await inspectLegacyConnectorIdempotency(connector, identity);

if (inventory.state === 'replay') {
  const migrated = await migrateLegacyConnectorIdempotency(connector, {
    ...identity,
    expectedRecord: inventory.record,
  });
}
```

The operator must first prove from business or audit evidence that exactly this
tuple owns the ambiguous row. `expectedRecord` binds the write to the inventoried
value but cannot prove ownership. The helper validates and transforms the legacy
result through the connector's output schema, guards the exact source value,
writes the validated value under v2, and deletes v1 in one D1 transaction. A
pending, changed, unproven, invalid, or conflicting row remains in place.
Repeating a completed migration returns `already-migrated`.

Breakwater stores only `{ result }`. It does not compare a retried request body
with the original input. A gateway that promises mismatch detection must own a
canonical request representation and store its fingerprint atomically with the
idempotency result. The same key and fingerprint may replay; the same key with
a different fingerprint must be rejected by that gateway.

## Use the right rate-limit store

`InMemoryRateLimitStore` counts one epoch-aligned fixed window in one isolate.
`D1RateLimitStore` shares atomic counters across every isolate using the same
database.

The wrapper increments the counter for fresh execution attempts. Earlier
policy denials, dry runs, stored replays, and same-isolate in-flight joins
skip the increment. The increment that detects an exceeded limit still counts.

On a `RATE_LIMIT_EXCEEDED` denial, `details.retryAfterMs` gives the milliseconds
from the increment's timestamp to the end of its epoch-aligned window.

An increment fails if the store throws or returns a value other than a positive
safe integer. The default `rateLimitStoreFailure: 'deny'` raises a retryable
`ConnectorStoreError` with code `STORE_UNAVAILABLE`. With `'allow'`, any
increment failure admits the call, including failures caused by callers
loading the store with requests. Keep `'deny'` when the rate limit serves as a
spend cap.

The required audit logger records one `RATE_LIMIT_STORE_BYPASSED` event per
bypass with the error class in `detail.errorClass`. An invalid count is
reported as `InvalidRateLimitCountError`. If the audit sink shares the
rate-limit store's database, the same outage can cause bypasses and lose their
audit events.

`D1RateLimitStore` batches the increment and expired-window cleanup in one D1
transaction. If cleanup fails, the transaction rolls back the increment.

A custom structural `RateLimitDatabase` adapter must provide D1-compatible
transactional `batch()` behavior. Sequentially executing its statements without
rollback does not satisfy the store contract.

The store's reach is the budget's reach. Under one Durable Object per run, an
in-memory limit is effectively per run. Use D1 or another shared implementation
for a tenant-wide or deployment-wide budget.

Custom `RateLimitStore` implementations must use epoch-aligned fixed windows.
A burst can use one window immediately before a boundary and another
immediately after it.

## Route all HTTP through the guarded fetch

The declaration gate and actual-request gate form this invariant:

```text
actual host through runtime.fetch
  ⊆ connector manifest egress
  ⊆ organization allowed domains
```

`runtime.fetch`:

- accepts an absolute HTTP(S) URL string or URL object, not a `Request`;
- validates exact hosts and leading `*.` wildcards on DNS label boundaries;
- follows redirects manually and validates every hop;
- strips `authorization`, `cookie`, `proxy-authorization`, and every header
  in `policies.credentialHeaders` on each followed redirect, including
  same-origin redirects;
- refuses HTTPS-to-HTTP redirects and changes to the effective port between
  hops, except HTTP port 80 upgrading to HTTPS port 443;
- applies normal 301, 302, and 303 method rewriting;
- preserves bodies for 307 and 308 only when they can be replayed;
- refuses one-shot stream bodies on a 307 or 308 redirect;
- defaults to 20 redirect hops and permits a lower non-negative limit through
  standalone `egressFetch()`.

Standalone `egressFetch(allowedHosts, options)` accepts an injected base
`fetch`, a denial-to-error mapper, `maxRedirects`, and `credentialHeaders`.
With these options the guarded fetch returns the base response object unchanged,
so runtime-specific response members remain available on the underlying value
even though the portable TypeScript surface models only common response methods.

The standalone guard also accepts deny, port, size, time, and decision-record
options that connectors do not expose. See the
[standalone guard options](https://github.com/ProofOfTechOrg/anchorage/blob/main/docs/connector-interface.md#standalone-guard-options)
for each default and refusal code. Import the guard from
`@proofoftech/breakwater/egress-fetch` to keep `@mastra/core` out of the bundle.

Declare every secret-bearing header name in `policies.credentialHeaders` or in
`credentialHeaders` for standalone `egressFetch()`. The names must be valid
HTTP tokens and match case-insensitively.

Configure the final endpoint directly if it needs credentials. If an endpoint
responds to a write with a redirect, call it with `redirect: 'manual'` and
handle the redirect response in the connector.

For redirects, an omitted port counts as 80 for HTTP or 443 for HTTPS.

If `redirect` is `manual`, the caller receives the 3xx and any follow-up
fetch must go through the guard again. If it is `error`, a redirect response
rejects with a `TypeError` (`fetch failed`) on every runtime. The base fetch
always receives `redirect: 'manual'`. A value other than `follow`, `manual` or
`error` is refused with `EGRESS_INPUT_INVALID` before any request.

The guard cannot see global `fetch`, a vendor SDK with its own transport, a raw
socket, or child-process traffic. Pass `runtime.fetch` into SDKs that support a
custom fetch or transport. Use a container, VM, or network policy when traffic
outside this seam must also be denied. Declare
`egressEnforcement: 'declaration-only'` when traffic bypasses the guard; the
posture makes that degradation explicit and auditable.

### Flag global fetch in connector modules

Add this override to `biome.json` and set `includes` to the paths where you define connectors.

```json
{
  "overrides": [
    {
      "includes": ["src/connectors/**"],
      "linter": {
        "rules": {
          "style": {
            "noRestrictedGlobals": {
              "level": "error",
              "options": {
                "deniedGlobals": {
                  "fetch": "Use the connector runtime's guarded fetch."
                }
              }
            }
          }
        }
      }
    }
  ]
}
```

The rule is a review aid that flags bare references to the global `fetch` binding. It does not catch `globalThis.fetch` or `self.fetch`. Use [connector conformance cases](#assert-connector-conformance) to check the HTTP paths you exercise. [Biome rule reference](https://biomejs.dev/linter/rules/no-restricted-globals/)

### Pass the guarded fetch to vendor SDKs

Create the client inside `execute` or `dryRunExecute` so it uses the current call's guarded fetch. If the SDK's `fetch` option accepts an `EgressGuardedFetch`, pass `runtime.fetch` directly.

```typescript
execute: async ({ orderId }, _context, runtime) => {
  const client = new VendorClient({ fetch: runtime.fetch });
  return client.getOrder(orderId);
},
```

If the SDK accepts a transport with a `request` method, forward its URL and request options to the guard. Match the method signature and response shape to the SDK's transport interface.

```typescript
execute: async ({ orderId }, _context, runtime) => {
  const client = new VendorClient({
    transport: {
      request: (url, init) => runtime.fetch(url, init),
    },
  });
  return client.getOrder(orderId);
},
```

For an SDK that passes a `Request` object, use a URL-based transport hook if the SDK exposes one. Keep `egressEnforcement: 'declaration-only'` when the SDK uses a transport outside the guard.

## Handle errors and audit safely

Use `ConnectorPolicyError.code` for machine handling and keep `policy`/`reason` for diagnostics. The error also exposes a stable kind, canonical `policyKind`, retryability and code-specific safe details. Custom policy names and the three-string constructor remain supported. The legacy constructor uses `EVALUATOR_DENIED`; it does not infer a code from the name.

Read the [decision-code catalogue](https://github.com/ProofOfTechOrg/anchorage/blob/main/docs/connector-interface.md#connector-decision-codes) for coverage and retry semantics. `CONNECTOR_DECISIONS`, `isConnectorDecisionCode` and `connectorDecisionRetryable` are exported from the SDK and root entries. SDK audit records carry matching `decisionCode`, `policyKind` and `retryable` fields.

Before execution, idempotency store failures throw `ConnectorStoreError` with `STORE_UNAVAILABLE`, the actual operation, and the original exception on native `cause`. The default [rate-limit store policy](#use-the-right-rate-limit-store) raises the same error for an increment failure. Post-effect commit and best-effort release failures remain audited and suppressed; their codes are non-retryable. Evaluator failures use `ConnectorEvaluatorError`. The Agent CLI adapter preserves these classifications while omitting raw causes.

Standalone `egressFetch()` emits coded `EgressDeniedError` and redirect `EgressGuardError` values. A custom `denied()` mapper receives the code and owns the error it returns.

The connector wrapper rethrows errors from your `execute()` implementation so
your caller can handle the original failure. It does not copy arbitrary thrown
messages into audit events. Generic execution failures use a static audit
reason. Built-in errors can register a private safe summary containing only
approved structured fields.

This boundary does not sanitize errors emitted by your application after they
leave the connector. Do not put secrets in thrown messages, connector IDs,
policy names, idempotency keys, or custom audit detail.

The egress denial object includes only the host and hop, never the full URL,
because paths and query strings often contain credentials.

## Wrap an agent CLI

Use `createAgentCliConnector()` for a positional-prompt CLI. The package
includes `createClaudeCodeConnector()` and `createCodexConnector()`.

```typescript
import {
  createAgentCliConnector,
  type AgentCliDefinition,
} from '@proofoftech/breakwater/agent-cli';

const MY_CLI: AgentCliDefinition = {
  id: 'agent-cli.my-cli',
  description: 'Run My CLI non-interactively',
  binary: 'my-cli',
  egress: ['api.example.com'],
  buildFlags: (input) => [
    'run',
    ...(input.model ? [`--model=${input.model}`] : []),
  ],
  parseOutput: (stdout) => stdout,
};

const myCli = createAgentCliConnector(MY_CLI);
```

The callback receives a frozen copy of `AgentCliInput` whose `prompt` is
`<prompt:redacted>`. Return subcommands and option flags only. The wrapper
appends the real prompt as:

```text
-- <real prompt>
```

This keeps a prompt beginning with `-` from becoming a flag. Bind
caller-controlled option values in one token, such as `--model=value`, for the
same reason. The returned display command redacts the prompt and every
`--flag=value` option value. The real argv still carries the original values.

The built-in definitions execute:

```text
claude -p --output-format=json --permission-mode=acceptEdits [--model=value] -- <real prompt>
codex exec --sandbox=workspace-write [--model=value] -- <real prompt>
```

Claude Code parses the JSON `result` field and falls back to raw stdout if the
envelope changes. Codex returns raw stdout.

The built-in definitions deliberately select workspace-edit permissions.
Claude Code uses `acceptEdits`; Codex uses `workspace-write`. These are coding
agents, so a read-only default would contradict the connector's purpose. The
flags do not sandbox the child process from the rest of its host.

`AgentCliConnectorOptions` exposes the whole adapter configuration:

| Option | Behavior |
| --- | --- |
| `exec` | Replace the default child-process runner with a container, remote executor, or test seam |
| `binaryPath` | Replace the definition's binary name with a path or alternate command |
| `cwd` | Fix the working directory from trusted host configuration, a non-empty string; removes `cwd` from the model's input schema. Recommended |
| `timeoutMs` | Set the execution deadline, default 600,000 ms |
| `maxOutputBytes` | Set the retained stdout and stderr tail per stream, default 1 MiB; applies only to the default runner |
| `requiresApproval` | Override the default `true` approval requirement with a boolean |
| `rateLimit` | Add the connector manifest fixed-window budget |
| `idempotencyKey` | Require keyed replay and a policy store; a boolean |
| `id` | Override the connector ID for parallel configurations |
| `policies` | Supply audit, organization policies, evaluators, and stores to `createConnector()` |

An option outside this table, or a definition field outside
`AgentCliDefinition`, is refused, and the definition's `egress` must be an
array.

### Know the CLI runtime boundary

The default runner:

- requires Node.js and resolves `node:child_process` at execution time;
- spawns without a shell;
- inherits the parent process environment and CLI authentication;
- runs in the connector's `cwd` option when it is set, and otherwise in the
  `cwd` the call's input supplies, which the model chooses;
- terminates the process tree after `timeoutMs`, default 600,000, using a
  dedicated POSIX process group or absolute
  `taskkill.exe /T /F` argv from a drive-absolute local `%SystemRoot%` or
  `%WINDIR%` on Windows;
- retains the UTF-8 tail of stdout and stderr, default 1 MiB per stream;
- supports `maxOutputBytes: 0` for exit-code-only use.

`timeoutMs` must be an integer from 1 through 2,147,483,647.

The Windows helper path is resolved before the CLI starts. A missing, relative,
root-relative, UNC, or device system root fails with `runtime-unavailable`, so a
writable current directory, network share, device path, or `PATH` cannot replace
taskkill. The timeout result is not returned until Windows taskkill completes or
the POSIX group is confirmed absent. POSIX waits up to five seconds; `ESRCH`
means the group is gone. Permission failures, unavailable process IDs, a group
that remains present after that bounded wait, and Windows taskkill spawn or
nonzero-exit failures surface as the stable `termination-failed` category with
only sanitized system code, numeric exit code, and `process-group` or
`taskkill` method metadata. No termination path invokes a shell. A process that
deliberately leaves its inherited POSIX session is outside this containment
boundary, so the surrounding container or host process limit remains required.
`maxOutputBytes` must be a non-negative safe integer. Invalid values fail at
connector construction, including when an injected `exec` would ignore them.

The adapter does not sandbox the child. The CLI can read credentials, run
commands, and modify everything available to its process and working
directory. Set `cwd` on the connector so the model cannot choose that
directory. Run it in
an appropriately scoped container or VM. `requiresApproval: false` removes the
human gate; use it only when another trusted boundary makes real execution
safe.

The child does not use `ConnectorRuntime.fetch`. Its provider egress list is
therefore enforced as a declaration against the organization policy, not as
socket-level interception. Apply host network controls for actual child
traffic. The adapter declares `egressEnforcement: 'declaration-only'`. A
`createConnector()` call whose `policies` set `requireEgressEnforcement`
therefore cannot register an Agent CLI adapter: construction throws a
`TypeError`. Pass that flag on the calls whose connectors declare `'enforced'`,
and put the child behind a host network boundary.

### Know the CLI data boundary

`AgentCliOutput.text` is functional CLI output and can contain sensitive data.
`AgentCliOutput.command` is a diagnostic display string with the prompt
replaced by `<prompt:redacted>` and `--flag=value` option values replaced by
`<value:redacted>`.

Internally created `AgentCliError` values have static messages and structured
metadata:

- `code`, `connectorId`, and the redacted `command`;
- safe numeric values such as `exitCode` and `timeoutMs`;
- a validated operating-system `systemCode`;
- the fixed `process-group` or `taskkill` termination method when termination
  itself failed;
- booleans stating whether stdout or stderr contained data.

They do not copy the prompt, captured stdout or stderr, parser exceptions,
executor exceptions, or Mastra validation payloads into errors or audit
events. The error codes are:

```text
unknown
runtime-unavailable
codec-unavailable
flags-failed
invalid-flags
spawn-failed
timeout
termination-failed
exec-failed
invalid-exec-result
nonzero-exit
parse-output-failed
connector-failed
```

An injected `AgentCliExec` is responsible for sandboxing, process limits, and
bounded capture. It must return string `stdout`, string `stderr`, and a safe
integer `exitCode`. A custom `parseOutput` must return a string or `undefined`.

## Test the enforcement contract

Test through the returned Mastra tool, not by calling your inner
`execute()` function. Inject a vendor mock as `policies.fetch`; do not mock the
breakwater wrapper.

Cover the paths your manifest declares:

1. A valid call reaches the declared host and returns output matching the
   schema.
2. A declaration outside `networkEgress.allowedDomains` is denied before
   execution.
3. A `runtime.fetch` request or redirect to an undeclared host is denied before
   the vendor mock receives that hop.
4. A write-class call without a grant is denied, and the same call with a
   trusted grant executes.
5. A declared `requiredPermissions` list denies a call without a valid
   `breakwater.principalPermissions` projection — a valid grant included —
   and executes once the projection holds every identifier.
6. A dry run returns the simulation without approval, vendor calls,
   idempotency activity, or budget consumption.
7. The same idempotency key replays without a second side effect.
8. Concurrent same-key calls produce one execution.
9. Rate-limit exhaustion denies the next actual execution.
10. Store and evaluator failures fail closed and produce static audit reasons.
11. Tenant and workflow scopes cannot cross boundaries.
12. A no-schema or passthrough direct call whose arguments reach the wrapper
    cannot enable `_background` on a write connector, while an opted-in read
    connector follows the intended host behavior.
13. Audit and error surfaces do not contain prompt, credential, request-body,
    stdout, or stderr sentinels — nor the principal's effective permission
    set.

For an Agent CLI adapter, also pin:

- the exact argv array, including the final `--` and real prompt;
- the redacted display command;
- flag-shaped prompt and model inputs;
- real and dry-run `buildFlags` failures;
- executor rejection, malformed results, parser failures, timeout, process-tree
  termination failure, nonzero exit, and spawn failure;
- validation errors and legacy cached result sanitization;
- the default runner's UTF-8 byte cap.

The repository examples use `#given`, `#when`, and `#then` comments. See
[`agent-cli.test.ts`](https://github.com/ProofOfTechOrg/anchorage/blob/main/packages/breakwater/src/agent-cli/agent-cli.test.ts)
and
[`connector-sdk.test.ts`](https://github.com/ProofOfTechOrg/anchorage/blob/main/packages/breakwater/src/connector-sdk/connector-sdk.test.ts).

### Assert connector conformance

Run `assertConnectorConformance(factory, { manifest, cases, entryPoints? })` in your connector's test suite. It certifies the supplied cases for a connector declaring `egressEnforcement: 'enforced'`. A non-conformant run rejects with `ConnectorConformanceError`; its `.report` contains the evidence and findings.

Supply a synchronous factory that constructs a fresh connector using both members of `conformance.policies`: the inert `fetch` transport and the harness's `audit` logger. A factory that instead closes over a fixed `policies` value — as the starter's `createRecordActionConnector(db)` does — cannot be certified as it stands: the harness's logger records no witness for the case, which the report names `POLICIES_NOT_WIRED`. Give such a connector a construction seam that accepts supplied policies first. For example:

```typescript
import {
  assertConnectorConformance,
  type ConnectorConformanceFactory,
  createConnector,
} from '@proofoftech/breakwater/connector-sdk';

const manifest = {
  sideEffect: 'read',
  egress: ['api.vendor.example'],
  egressEnforcement: 'enforced',
} as const;
const factory: ConnectorConformanceFactory<unknown, { ok: boolean }> = (
  conformance,
) =>
  createConnector({
    id: 'vendor.read',
    description: 'Read a vendor record',
    permissions: manifest,
    policies: conformance.policies,
    execute: async (_input, _context, { fetch }) => {
      const response = await fetch('https://api.vendor.example');
      return { ok: response.ok };
    },
  });
```

A run calls that factory once before any case and once for each case. The first call builds the **probe**: the connector the harness reads the registered manifest and posture from, and whose own instrumentation it verifies before a case runs. The probe's connector answers no case and is discarded; every case gets its own connector, its own transport and its own logger. Make the factory cheap and repeatable — it runs `1 + cases.length` times — and give it no state a second call would find already spent.

Name the case and the outcome it must demonstrate:

```typescript
const report = await assertConnectorConformance(factory, {
  manifest,
  cases: [{
    name: 'reads the declared vendor',
    input: {},
    expect: {
      outcome: 'guarded-request',
      hosts: ['api.vendor.example'],
    },
  }],
});
```

The `manifest` you pass is your claim about the connector, which the harness compares against the manifest the connector registered. The example above passes the object the factory itself declared, so that comparison is an object against itself and establishes nothing. Write the claim independently — a literal in the test file, or a fixture the connector module does not import — and `MANIFEST_MISMATCH` then reports a declaration that has drifted from what you expect to ship.

When using `singleTenantConnectorPolicies`, pass the supplied members into the preset. Spreading them around an already validated preset fails its tamper checks. Replace the factory's `policies` value with:

```typescript
singleTenantConnectorPolicies({
  audit: { mode: 'production', logger: conformance.policies.audit },
  egress: { allowedDomains: ['api.vendor.example'] },
  permissions: { principalPermissions: 'not-configured' },
  fetch: conformance.policies.fetch,
})
```

Import `singleTenantConnectorPolicies` from the connector SDK. Use the production audit arm: the development arm drops `audit` and silences the decisions the harness measures. The supplied logger already has the external sink that production requires; pass it through.

Read failures using the report's finding codes:

- `NETWORK_IO_OUTSIDE_RUNTIME_FETCH`: a trapped entry point received a request, or the supplied base transport refused one — an unparseable address, no bound egress declaration, or a host the registered declaration does not cover. The attempt is recorded before refusal, including when the connector catches it. The reason names the channel it reached. For `policies.fetch`, it also identifies the refused check: URL parsing, host parsing, a missing bound egress declaration, or an undeclared host. Escape records expose that classification through the required `cause` field; trapped entry points use `outside-runtime-fetch`. An attempt observed after its case has settled produces a run-level finding: it carries no `case` name, and `observedAfterCase` and the reason name the case whose transport or trap the attempt reached. After the report is built the attempt is dropped. Attribution follows the instrument, not the work: an attempt that abandoned work makes by reading an entry point afresh after its own case settled reaches whichever trap is installed when it lands, and is attributed to that trap's case.
- `MANIFEST_MISMATCH`: the registered manifest differs from your claim, or the case's subject differs from the probe. The comparison reads `egress` and `requiredPermissions` positionally, so two lists with the same hosts in a different order differ.
- `POSTURE_NOT_ENFORCED`: the connector declares a declaration-only posture, or its posture changes between the probe and a case.
- `SUBJECT_UNREGISTERED`: the factory returned an unregistered value, such as `undefined`, `null`, a plain Mastra tool, or a connector from a second copy of Breakwater.
- `CASE_EXPECTATION_UNMET`: the observed outcome, hosts, or decision code did not match the case, or the invocation never reached the connector's gate boundary.
- `CASE_INVOCATION_FAILED`: invocation failed before or during invocation; the reason names the error's constructor, uses `unknown` when that name is unavailable, unreadable, or not a plain identifier of at most 64 characters, or describes a thrown non-Error value by type, without the message or value. During invocation, policy denials, boundary errors, and harness refusals retain their existing classifications. A connector that rejects by design is outside what a case can express: put such a rejection in an ordinary connector test, not in a conformance case.
- `CASE_TIMEOUT`: the invocation exceeded its per-case bound. The run ends and names any skipped cases.
- `NO_TRANSPORT_EVIDENCE`: the connector declares egress, but no case called the harness's transport.
- `POLICIES_NOT_WIRED`: the report names `fetch`, `audit`, or `both`. A `fetch` finding cannot distinguish a factory that omitted `policies.fetch` from a connector calling ambient fetch directly for a declared host. Both leave an escape and zero harness transport calls. Read the escape record beside the finding for the authoritative request evidence. An `audit` finding means the subject reached its gate boundary without recording a witness on the supplied logger; where the invocation itself failed, it means the invocation ended before a witness could be recorded and says nothing about the boundary.
- `FACTORY_FAILED`: construction threw. For an `Error` with a string message, the reason is that message. An unreadable error becomes `unreadable error`; a non-Error object becomes `a non-Error object` or `null`; a thrown function becomes `a function`, never its source text. Other thrown values use their string representation.
- `INSTRUMENTATION_UNSUPPORTED`: an entry point could not be instrumented, or two entry points name the same property.
- `INSTRUMENTATION_REPLACED`: assignment to a harness-installed accessor was recorded without applying it, or the descriptor or effective value differs from the installed instrumentation, or could not be read, before restoration. The reason states what the harness established about calls made after the replacement — that they did not reach the trap, which covers an entry point deleted outright, or that it did not check, which is what it reports for a replacement that is itself an accessor. It carries no such clause where the entry point still holds the installed trap as its data property value, nor where the descriptor or the effective value could not be read. A case whose verification fails is ineligible for the outcome check under the eligibility rule below. Either finding during probe construction refuses the run.
- `INSTRUMENTATION_NOT_RESTORED`: restoration threw or its descriptor verification failed. The run ends and names any skipped cases.
- `RUN_OVERLAPPING`: another harness run owns instrumentation in this isolate.
- `ISOLATE_POISONED`: an earlier case timed out in this isolate; no further run is accepted.
- `NO_CASES`: the supplied case set is empty. This is one finding, without an additional absence-of-transport finding.

Choose expectations according to the path exercised:

| Expectation | Evidence checked |
| --- | --- |
| `guarded-request` with `hosts` | No subject denial, and the transport reached matching declared hosts |
| `guarded-denial` with `code` | A subject denial with `policyKind: 'egress-fetch'`, plus the expected subject decision code |
| `policy-denied` with `code` | A subject denial with another policy kind, plus the expected subject decision code |
| `no-network` | No subject denial and no allowed harness transport call |

A recorded denial takes precedence over a guarded request. An egress-fetch denial takes precedence over another denial.

A case reports observed hosts and is eligible for the outcome check only if its invocation ran, did not time out, and its instrumentation verified intact at settlement. Otherwise it proves `nothing` and its `guardedHosts` is empty, whether or not a denial was recorded. Within that condition, a boundary error without a subject audit witness also leaves the outcome as `nothing`, but does not clear the observed hosts. Every other eligible case runs the outcome check, including one that records `CASE_INVOCATION_FAILED` for a thrown value that is neither a policy denial, a boundary error, nor a harness refusal: without a denial, a case that reached an allowed host proves `guarded-request`; otherwise it proves `no-network`. An expected code must occur among the subject's witness events, independently of the outcome check.

`guarded-request` requires at least one host. Each host is validated at parse time using the manifest's hostname pattern; an empty list or malformed host rejects with `TypeError`. Matching uses the manifest's case-insensitive hostname and wildcard rules. Every expected host must match an observed host; extra observed hosts are allowed.

An egress-declaring connector needs an observed transport call somewhere in the run. The rule reads `transportCalls`, not an expectation's classification. A `guarded-request` case ordinarily supplies that evidence; a case that reaches a declared host and then gets denied on another call also supplies it. Denials before transport do not: an evaluator can emit an egress-fetch denial without making a request, and `EGRESS_HOST_NOT_DECLARED` occurs before the transport is called. `policy-denied` and `no-network` also supply no transport evidence by themselves.

Audit witnesses come from this case's supplied logger, during its invocation, with a `decisionCode` and `resource` equal to the subject connector's id. Setup logs, agent-policy records, and another connector's decisions cannot establish the subject's audit wiring or change its result. This attribution separates ordinary composition; it does not authenticate an arbitrary logger caller. `decisionCodes` preserves invocation-window events for diagnosis, including nested connector codes and `undefined` for events without a code; like `guardedHosts`, it is empty for a case the eligibility rule above excludes.

Egress is not separated the same way. Once a case binds its subject, the supplied base transport checks each host against that subject's registered `egress`, whatever code is holding it: a nested connector the subject composes, handed the subject's `policies.fetch`, reaches a host only its own manifest declares and the transport refuses it there, recorded with cause `host-not-declared`. A successfully parsed URL and host is refused with cause `no-egress-declaration` whenever no subject is bound to the transport: through the probe's transport, which never binds one, and through a case's transport until it binds that case's subject, including while the factory is constructing. `createConnector()` registers an omitted `egress` as an empty list, so after binding every undeclared host is refused with `host-not-declared`. Declare on the subject every host its composition reaches, or give the nested connector its own transport and accept that traffic through it is unobserved.

Input-schema failures and `invokeConnector` pre-flight refusals have no expectation arm. Test them in ordinary connector tests. Supplied here, they report `proved: 'nothing'` with `CASE_EXPECTATION_UNMET`, whatever the case declared, because the gate boundary was never reached. Cases refused before invocation by instrumentation, factory construction, registration, posture, or manifest checks, and cases with an invocation setup failure, never run their invocation and are ineligible under the eligibility rule above. These cases add no expectation or wiring failure. Any escape recorded during their setup still becomes `NETWORK_IO_OUTSIDE_RUNTIME_FETCH`.

A connector that rejects a well-formed input by design has the same shape here as one that is broken: every expectation arm describes what the connector did through its gate, and there is no arm for "rejected, as intended". Such a case reports `CASE_INVOCATION_FAILED` or `CASE_EXPECTATION_UNMET` and makes the run non-conformant. Certify the paths the connector completes, and keep the expected rejection in an ordinary connector test, which can assert the error itself.

The harness always instruments `globalThis.fetch`. Add other transports as `entryPoints: [{ label, target, property }]`. Entries are processed one at a time, global fetch first, so a supplied target's property callbacks run under the global trap. A consumer-supplied accessor, inherited accessor, locked data descriptor, ignored write, or effective property read that still returns the original causes refusal. A configurable entry point must start as a data property the harness can replace; the harness installs its own accessor in place of that data property. Each write is verified through both its own descriptor and its effective value; each restore is verified against the captured descriptor. A failed write or verification rolls back the stack including that attempted entry. A validation or descriptor-read failure occurs before capture, so rollback covers the preceding entries.

A duplicate `(target, property)` pair refuses the run before any case. Duplicate case names, duplicate labels, and the reserved labels `globalThis.fetch` and `policies.fetch` are malformed options and reject with `TypeError`, without a report. A supplied entry's property refusal is case-scoped. The global fetch descriptor is checked before probe construction and again for each case: an initially unsupported global refuses the run, while a global made unsupported mid-run refuses the affected case. A finding's `case` identifies the latter. Fix the target or options, stop earlier work redefining the global, or use a runtime whose global fetch is a writable or configurable data property.

On an absent or configurable entry point, the harness installs an accessor whose getter returns the trap. An assignment to that instrumented entry point is recorded when it happens as `INSTRUMENTATION_REPLACED` and is not applied; the trap stays in place. A writable non-configurable data property uses assignment installation, which offers no defence against assignments during execution. A redefinition or assignment still in place when the case settles or times out, or when the probe factory returns, is reported as `INSTRUMENTATION_REPLACED`. Restoration follows invocation settlement or timeout. It restores entry points before clearing the timer, attempts the remaining restores after a failure, and ends a run whose restoration fails. The harness never restores around an unfinished `await`: it puts the whole stack back in one synchronous step.

`INSTRUMENTATION_NOT_RESTORED` ends the run, and the properties it names are left holding whatever the failed restore left there — for `globalThis.fetch`, the harness's trap, which refuses every call and records an escape nothing reads. The isolate is not refused afterwards, so the repair is yours: the finding names each property it could not put back, and your test file must restore those from a descriptor it captured before the run, or discard the isolate rather than run anything else in it.

Each case has `timeoutMs`, defaulting to 2000 ms and accepting positive integers up to 2,147,483,647. Your test timeout must exceed `cases.length × timeoutMs` plus setup. Vitest defaults to 5000 ms per test, so three cases at the harness's default bound require a higher test timeout or lower per-case bounds. Cases must await their own work.

A run owns `globalThis.fetch` for its whole duration, so nothing else in the isolate may call `fetch` while it runs, and the failure goes both ways: an unrelated request made during a case reaches the trap, is refused, and is attributed to the subject as a security finding, while the code that made it fails on a refusal it cannot explain. Run the harness with no concurrent test in the same file or worker, and leave no fetch work un-awaited when a case settles — a promise the previous test abandoned is indistinguishable, to the trap, from one the subject started.

A timed-out case is ineligible under the eligibility rule above, with no expectation check or `CASE_EXPECTATION_UNMET`. It ends the run and permanently refuses later runs in the isolate, preventing abandoned work from being attributed to another case. Put a test that expects a timeout last in its file, or give it its own file. Vitest reuses a file's module graph, so later runs in that file receive `ISOLATE_POISONED`. The package's suite places its timeout test and then its poisoned-isolate assertion last. There is no reset API.

Use `respond(request)` to return `{ status?, headers?, body? }` for guarded traffic; the default is status 200 with an empty body. The request includes the exact URL, hostname, and uppercase method. The URL stays inside your test process and is not copied into harness-generated diagnostics, which use hostnames. `FACTORY_FAILED` is different: when a factory throws an `Error` with a readable string message, that message can contain URLs or other request data your code interpolated. String representations of other thrown values can also contain request data. `INSTRUMENTATION_NOT_RESTORED` and `INSTRUMENTATION_UNSUPPORTED` carry the same text from a second source: each interpolates the error your own `entryPoints` target raised on a write, a restore, or a descriptor read. Inspect all three before sharing a report.

### Conformance limits

Every report states its limit, and the limit names this section:

> conformance covers only the supplied cases, in this isolate, for the duration of each case; channels a run observes, and channels it does not, are described under Conformance limits in the CONNECTORS.md that ships with this package, at https://github.com/ProofOfTechOrg/anchorage/blob/main/packages/breakwater/CONNECTORS.md#conformance-limits

A run's evidence is finite. These items state what a run records on the paths it reaches, and the paths by which traffic can reach the network unobserved; the rules they refer to are stated under [Assert connector conformance](https://github.com/ProofOfTechOrg/anchorage/blob/main/packages/breakwater/CONNECTORS.md#assert-connector-conformance).

1. A run certifies the cases you supply, in the isolate that loads the harness, over each case's instrumented window: the install that precedes the case, the factory construction and invocation inside it, and the settlement that follows. A network path no case exercises and another isolate are outside that evidence. The harness keeps its overlapping-run and timed-out-isolate guards in module scope, so a second copy of this package loaded in the same isolate carries guards of its own; the package's `.` and `./connector-sdk` entry points resolve to one copy.
2. A `fetch` reference the subject captured before the harness installed its trap bypasses that trap, and a redefinition or deletion the case itself reverses before it settles is gone before the harness verifies the entry point; neither is observed. An assignment to a harness-installed accessor is a different channel: the `INSTRUMENTATION_REPLACED` description states what happens to it.
3. Traffic through an independent transport, one that reaches neither a harness trap nor the supplied base transport, is unobserved. Whether a factory that supplies such a transport in place of the harness's is reported depends on the declaration: a connector declaring `egress` is subject to the transport-evidence requirement, which can report the run as `NO_TRANSPORT_EVIDENCE`; a connector declaring no `egress` is outside that requirement, so the substitution is silently unobserved. A replacement transport that itself calls an instrumented entry point is still trapped. On workerd the independent transports are first-class and named: a service, Durable Object or other binding's own `fetch` method, a socket opened with `connect()` from `cloudflare:sockets`, and a `WebSocket` the connector constructs. None of them goes through `globalThis.fetch`, so none is trapped and no case observes one. Pass such a binding as an `entryPoints` target to instrument its method, or declare the connector `declaration-only` and certify nothing about that traffic.
4. A parseable request the connector makes on the supplied base transport for a host its registered manifest declares is served with a synthetic response. The case result's `transportCalls` is the transport's count read when the case settles; a call the retained transport serves after settlement is served the same way and counted by no case. `guardedHosts` is read at that same moment, so a host served only after settlement is not among them; for a host served during the case, whether it appears depends on the eligibility rule alone, and the precedence rule decides whether those hosts prove `guarded-request`. The harness records no escape for it, and no finding identifies it as a call made around the guarded `fetch`. `POLICIES_NOT_WIRED` reports absent wiring evidence rather than a served call.
5. A refusal on the supplied base transport — an unparseable address, no bound egress declaration, or an undeclared host — and a call through a trap reference the case kept alive both reach that case's recorder, where the `NETWORK_IO_OUTSIDE_RUNTIME_FETCH` rule routes them. The refusal still happens whether or not the attempt is recorded. The probe is a separate path: a transport or trap retained from probe construction reaches the run-level recorder, under no case name.
6. Work abandoned by one case that reads `globalThis.fetch` while a later case's trap is installed reaches that trap and is attributed to the later case. The harness records the instrument the call reached; it does not recover which case started the work.
7. A timed-out case ends the run and refuses later runs in this isolate. For it there is no interval in which a late attempt becomes a run-level finding: the case loop marks the case settled and the run closes with no `await` between the two, so work the case abandoned resumes to a closed run and nothing it then does is recorded. For work abandoned by any case, a read of `globalThis.fetch`, or of any restored entry point, when no trap is installed, including after the run closes, reaches the restored property if restoration succeeds. A request through it is neither trapped nor recorded and leaves the process.
8. Targets you pass as `entryPoints` are your own test fixtures. The install and restore verification detects concrete property mediation, and not a target that adapts to those checks. Instrument `globalThis.fetch` alone when you need that guarantee.

## Contribute a connector

1. Add the implementation and tests under
   `packages/breakwater/src/<connector-name>/`.
2. Export the supported public surface through the intended package entry
   point.
3. Explain the worst-case side-effect classification, every egress host, the
   credential source, dry-run behavior, retry identity, and production store.
4. Run:

   ```bash
   pnpm --filter @proofoftech/breakwater lint
   pnpm --filter @proofoftech/breakwater typecheck
   pnpm --filter @proofoftech/breakwater test
   pnpm --filter @proofoftech/breakwater build
   pnpm --filter @proofoftech/breakwater test:packed-consumer
   ```

5. Follow the
   [repository contribution guide](https://github.com/ProofOfTechOrg/anchorage/blob/main/CONTRIBUTING.md)
   when opening the pull request.
