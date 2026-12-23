// SPDX-License-Identifier: Apache-2.0
import { RequestContext } from '@mastra/core/request-context';
import {
  type PublicSchema,
  type StandardSchemaIssue,
  type StandardSchemaWithJSON,
  toStandardSchema,
} from '@mastra/core/schema';
import type { Tool, ToolExecutionContext } from '@mastra/core/tools';
import { createTool, isValidationError, noopObserve } from '@mastra/core/tools';
import {
  AuditLogger,
  agentAuditDetail,
  malformedAgentAuditContextEvent,
} from '../audit/index.js';
import { safeAuditErrorSummary } from '../audit/safe-error.js';
import {
  CONNECTOR_DECISIONS,
  type ConnectorDecisionCode,
  type ConnectorDenialMetadata,
  ConnectorEvaluatorError,
  ConnectorInvocationError,
  ConnectorPolicyError,
  ConnectorStoreError,
  ConnectorValidationError,
  captureConnectorDenialMetadata,
  captureConnectorEvaluatorMetadata,
  connectorErrorDecision,
  errorConstructorName,
  isInstanceOf,
  readProperty,
} from '../connector-decision.js';
import {
  assertKnownFields,
  describeEntry,
  readFrozenList,
  readNumberInRange,
  unknownFieldOf,
} from '../host-input.js';
import {
  type PolicyBundle,
  policyBundleMetadata,
} from '../policy-bundle-binding.js';
import type {
  ToolCallContext,
  ToolPolicyEvaluator,
} from '../policy-engine/tool-policy.js';
import {
  approvalRequired,
  assertEgressHostList,
  assertManifestBooleans,
  hasBackgroundOverride,
  ISOLATION_SCOPE_CONTEXT_KEY,
  isConnectorIdText,
  isSideEffect,
  isTenantIsolationEvaluator,
  LLM_BACKGROUND_OVERRIDE_KEY,
  MANIFEST_BOOLEAN_FIELD_SET,
  networkEgress,
  PERMISSION_MANIFEST_KEYS,
  SIDE_EFFECT_MEMBERS,
  snapshotWritePermissions,
  WORKFLOW_SCOPE_CONTEXT_KEY,
} from '../policy-engine/tool-policy.js';
import { actorFromRequestContext } from '../rbac/index.js';
import type { Permission } from '../rbac/permission.js';
import {
  isPermissionIdentifier,
  isPrincipalPermissions,
  PRINCIPAL_PERMISSIONS_CONTEXT_KEY,
} from '../rbac/permission.js';
import type {
  AtomicIdempotencyStore,
  BundledConnectorConfig,
  Connector,
  ConnectorConfig,
  ConnectorInvocationOptions,
  ConnectorPolicies,
  ConnectorRuntime,
  IdempotencyInspection,
  IdempotencyRecord,
  IdempotencyReservation,
  IdempotencyStore,
  InspectableIdempotencyStore,
  PermissionManifest,
  RateLimitStore,
} from './contracts.js';
import { D1IdempotencyStore } from './d1-idempotency-store.js';
import {
  type ConnectorConformanceFactory,
  type ConnectorConformanceOptions,
  type ConnectorConformanceReport,
  createConformanceAssertion,
} from './egress-conformance.js';
import {
  EgressDeniedError,
  EgressGuardError,
  egressFetch,
} from './egress-fetch.js';
import { resolveEgressPosture } from './egress-posture.js';
import {
  idempotencyStorageKey,
  isAmbiguousLegacyIdempotencyIdentity,
  legacyIdempotencyStorageKey,
} from './idempotency-key.js';
import {
  ATOMIC_LEGACY_IDEMPOTENCY_MIGRATION,
  isAtomicLegacyIdempotencyMigrator,
} from './idempotency-migration.js';
import {
  connectorEgressPosture,
  connectorManifest,
  registerConnectorInventory,
} from './inventory.js';
import {
  connectorInvocationBoundary,
  isConnectorInvocationBoundaryCurrent,
  registerConnectorInvocation,
} from './invocation-registry.js';
import { newToken } from './new-token.js';
import {
  assertSingleTenantConnectorPolicies,
  CONNECTOR_POLICIES_KEYS,
} from './single-tenant-preset.js';

export type {
  BundledConnectorConfig,
  ConnectorEgressPosture,
  IdempotencyRecord,
  PermissionManifest,
} from './contracts.js';

/** Business identity used to inspect one legacy connector idempotency row. */
export interface LegacyConnectorIdempotencyIdentity {
  /** Non-empty business idempotency key supplied by the trusted operator. */
  idempotencyKey: string;
  /** Opaque non-empty isolation scope, when the original call was scoped. */
  isolationScope?: string;
}

/** Exact inventoried record and identity approved for legacy migration. */
export interface LegacyConnectorIdempotencyMigrationRequest
  extends LegacyConnectorIdempotencyIdentity {
  /** Exact record observed during inventory, before external ownership proof. */
  expectedRecord: IdempotencyRecord;
}

/** Outcome of one supported ambiguous-v1 to v2 migration attempt. */
export type LegacyConnectorIdempotencyMigrationResult =
  | { state: 'migrated'; record: IdempotencyRecord }
  | { state: 'already-migrated'; record: IdempotencyRecord }
  | { state: 'source-absent' }
  | { state: 'source-pending' }
  | { state: 'source-mismatch'; record: IdempotencyRecord }
  | { state: 'target-conflict'; target: IdempotencyInspection }
  | { state: 'output-invalid'; issues: readonly StandardSchemaIssue[] };

export type {
  AtomicIdempotencyStore,
  IdempotencyInspection,
  IdempotencyReservation,
  IdempotencyStore,
  InspectableIdempotencyStore,
} from './contracts.js';

function isAtomicStore(
  store: IdempotencyStore,
): store is AtomicIdempotencyStore {
  return (
    typeof (store as Partial<AtomicIdempotencyStore>).reserve === 'function' &&
    typeof (store as Partial<AtomicIdempotencyStore>).release === 'function'
  );
}

function isInspectableStore(
  store: IdempotencyStore,
): store is InspectableIdempotencyStore {
  return (
    typeof (store as Partial<InspectableIdempotencyStore>).inspect ===
    'function'
  );
}

// Outcome of a keyed attempt, shareable with same-isolate twins before the
// store round-trip completes. Pre-marked handled: when no twin joins, a
// rejection must not surface as unhandled — the leader rethrows through its
// own path.
function sharedOutcome<T>(): {
  promise: Promise<T>;
  resolve: (value: T | Promise<T>) => void;
  reject: (error: unknown) => void;
} {
  let resolve!: (value: T | Promise<T>) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  promise.catch(() => {});
  return { promise, resolve, reject };
}

// What a keyed probe resolved to: a replayed stored result, or a fresh
// attempt for the caller (and any joined twins) to adopt.
type KeyedOutcome<T> =
  | { kind: 'replay'; result: T; validated: boolean }
  | { kind: 'attempt'; attempt: Promise<T> };

class OutputValidationFailure {
  constructor(
    readonly kind: 'issues' | 'exception',
    readonly cause: unknown = undefined,
    readonly issues: readonly StandardSchemaIssue[] = [],
  ) {}
}

class InvalidRateLimitCountError extends Error {}

const PREVALIDATED_OUTPUT = Symbol('breakwater.prevalidated-output');

type PrevalidatedOutput<T> = {
  [PREVALIDATED_OUTPUT]:
    | { value: T; issues?: undefined }
    | { issues: readonly StandardSchemaIssue[] };
};

function prevalidatedValue<T>(value: T): PrevalidatedOutput<T> {
  return { [PREVALIDATED_OUTPUT]: { value } };
}

function prevalidatedIssues<T>(
  issues: readonly StandardSchemaIssue[],
): PrevalidatedOutput<T> {
  return { [PREVALIDATED_OUTPUT]: { issues } };
}

function isPrevalidatedOutput<T>(
  value: unknown,
): value is PrevalidatedOutput<T> {
  return (
    typeof value === 'object' && value !== null && PREVALIDATED_OUTPUT in value
  );
}

function pinInputValidationBoundary<T>(
  schema: PublicSchema<T>,
): StandardSchemaWithJSON<T> {
  const standardized = toStandardSchema(schema);
  const standard = standardized['~standard'];
  const validate = standard.validate;
  // Capture the validator with its original receiver so a caller retaining the
  // configured schema cannot replace enforcement later. The facade preserves
  // schema-library behavior without violating a non-configurable `~standard`.
  const pinnedStandard: typeof standard = {
    version: standard.version,
    vendor: standard.vendor,
    jsonSchema: standard.jsonSchema,
    types: standard.types,
    validate(...args: Parameters<typeof validate>) {
      const validation = Reflect.apply(validate, standard, args);
      if (validation instanceof Promise) {
        // Mastra 1.50 rejects async tool-input schemas synchronously after the
        // validator has already returned its promise. Mark a later rejection
        // handled without awaiting it or changing Mastra's one-call contract.
        void validation.catch(() => undefined);
      }
      return validation;
    },
  };
  const facadeTarget =
    typeof standardized === 'function'
      ? function (this: unknown, ...args: unknown[]) {
          return Reflect.apply(standardized, this, args);
        }
      : Object.create(Reflect.getPrototypeOf(standardized));
  Object.setPrototypeOf(facadeTarget, Reflect.getPrototypeOf(standardized));
  Object.defineProperty(facadeTarget, '~standard', {
    configurable: false,
    enumerable: true,
    value: pinnedStandard,
    writable: false,
  });
  type SchemaMethod = (...args: never[]) => unknown;
  const boundMethods = new WeakMap<SchemaMethod, SchemaMethod>();
  return new Proxy(facadeTarget, {
    get(target, property) {
      const fixed = Reflect.getOwnPropertyDescriptor(target, property);
      if (fixed && !fixed.configurable && 'value' in fixed && !fixed.writable) {
        return fixed.value;
      }
      const value = Reflect.get(standardized, property, standardized);
      if (typeof value !== 'function') return value;
      const method = value as SchemaMethod;
      const existing = boundMethods.get(method);
      if (existing) return existing;
      const bound = method.bind(standardized) as SchemaMethod;
      boundMethods.set(method, bound);
      return bound;
    },
    has(target, property) {
      return (
        Reflect.has(target, property) || Reflect.has(standardized, property)
      );
    },
  }) as StandardSchemaWithJSON<T>;
}

const IN_MEMORY_IDEMPOTENCY_STORE_OPTION_KEYS = {
  maxEntries: true,
} satisfies Record<
  keyof NonNullable<ConstructorParameters<typeof InMemoryIdempotencyStore>[0]>,
  true
>;

/**
 * Dev/test store. Per-isolate and evictable — production replay protection
 * needs a durable store (D1IdempotencyStore).
 */
export class InMemoryIdempotencyStore
  implements AtomicIdempotencyStore, InspectableIdempotencyStore
{
  readonly #maxEntries: number;
  #entries = new Map<string, IdempotencyRecord>();
  // Reservations live outside the LRU: a pending key is never evictable. Value
  // is the reservation lease token so release()/put() can CAS on ownership.
  #pending = new Map<string, string>();

  constructor(options: { maxEntries?: number } = {}) {
    // A misspelled capacity would fall to the default and evict records the
    // host sized the store to keep.
    assertKnownFields(
      'InMemoryIdempotencyStore options',
      options,
      IN_MEMORY_IDEMPOTENCY_STORE_OPTION_KEYS,
    );
    // Eviction runs while the store holds more than this many records, so a
    // value below 1 evicts the record just written and replays nothing.
    this.#maxEntries = readNumberInRange(
      'InMemoryIdempotencyStore maxEntries',
      options.maxEntries ?? 1000,
      (value) => Number.isSafeInteger(value) && value >= 1,
      'a positive safe integer',
    );
  }

  /** Return a completed in-memory record, or `undefined` on a miss. */
  get(key: string): IdempotencyRecord | undefined {
    return this.#entries.get(key);
  }

  /** Inspect a key without changing its reservation or LRU state. */
  inspect(key: string): IdempotencyInspection {
    const record = this.#entries.get(key);
    if (record) return { state: 'replay', record };
    if (this.#pending.has(key)) return { state: 'pending' };
    return { state: 'absent' };
  }

  /** Atomically reserve a key within this JavaScript isolate. */
  reserve(key: string): IdempotencyReservation {
    const record = this.#entries.get(key);
    if (record) return { state: 'replay', record };
    if (this.#pending.has(key)) return { state: 'pending' };
    const token = newToken();
    this.#pending.set(key, token);
    return { state: 'reserved', token };
  }

  release(key: string, token?: string): void {
    // CAS on the lease: a token-less caller (legacy) drops any pending row; a
    // token-bearing caller drops only its own, so a taken-over stale holder
    // never deletes the current holder's claim (audit D2).
    if (token === undefined || this.#pending.get(key) === token) {
      this.#pending.delete(key);
    }
  }

  put(key: string, record: IdempotencyRecord, token?: string): void {
    // Lost the lease (taken over as stale) — do NOT overwrite the new holder's
    // in-flight claim or its record (audit D2). Token-less puts (legacy path)
    // finalize unconditionally.
    if (token !== undefined && this.#pending.get(key) !== token) return;
    this.#pending.delete(key);
    // Delete-before-set refreshes insertion order, so eviction drops the
    // least recently written key (Map iterates in insertion order).
    this.#entries.delete(key);
    this.#entries.set(key, record);
    if (this.#entries.size > this.#maxEntries) {
      const oldest = this.#entries.keys().next().value;
      if (oldest !== undefined) this.#entries.delete(oldest);
    }
  }

  /** Remove all completed records and pending reservations. */
  clear(): void {
    this.#entries.clear();
    this.#pending.clear();
  }
}

export type { RateLimitStore } from './contracts.js';

/** Dev/test store — per-isolate fixed windows, replaced on rollover. */
export class InMemoryRateLimitStore implements RateLimitStore {
  #windows = new Map<string, { windowStart: number; count: number }>();

  increment(key: string, windowMs: number, now: number): number {
    // Deterministic bucketing: the window containing `now`, aligned to the
    // epoch, so every isolate computes the same window boundaries.
    const windowStart = now - (now % windowMs);
    const entry = this.#windows.get(key);
    if (!entry || entry.windowStart !== windowStart) {
      this.#windows.set(key, { windowStart, count: 1 });
      return 1;
    }
    entry.count += 1;
    return entry.count;
  }
}

export type {
  Connector,
  ConnectorConfig,
  ConnectorInvocationOptions,
  ConnectorPolicies,
  ConnectorRuntime,
} from './contracts.js';

/** Exact suspension identity shared by a resume leg and its grants. */
export interface ConnectorApprovalSuspension {
  /** Suspended workflow step path. */
  stepPath: readonly string[];
  /** Epoch-ms timestamp of the suspension in Mastra's persisted snapshot. */
  suspendedAt: number;
  /** Runtime-owned ordinal; absent only for the step's first suspension. */
  resumeCount?: number;
}

/** Identity fields of a structured connector grant. */
export interface ConnectorApprovalGrantBase {
  /** Connector this grant can authorize. */
  connectorId: string;
  /** Workflow whose runtime minted the grant. */
  workflowId: string;
  /** Server-minted run whose runtime minted the grant. */
  runId: string;
  /** Opaque tenant/isolation scope, when the runtime has one. */
  isolationScope?: string;
}

/**
 * Structured connector capability. Tool-call grants are the default for
 * durable-agent approvals because Mastra persists and reproduces that identity.
 * Workflow gates without a reproducible tool call use exact suspension scope.
 * Run scope is a deliberate standing grant and is never inferred.
 */
export type ConnectorApprovalGrant =
  | (ConnectorApprovalGrantBase & {
      scope: 'tool-call';
      suspension: ConnectorApprovalSuspension;
      toolCallId: string;
    })
  | (ConnectorApprovalGrantBase & {
      scope: 'suspension';
      suspension: ConnectorApprovalSuspension;
    })
  | (ConnectorApprovalGrantBase & {
      scope: 'run';
    });

/** Runtime-owned identity of the leg currently executing the connector. */
export type ConnectorExecutionIdentity =
  | {
      kind: 'start';
      workflowId: string;
      runId: string;
      isolationScope?: string;
    }
  | {
      kind: 'resume';
      workflowId: string;
      runId: string;
      isolationScope?: string;
      suspension: ConnectorApprovalSuspension;
    };

/**
 * requestContext key containing readonly structured connector grants. Only
 * trusted runtime code may populate it. Connector-ID arrays are invalid and
 * fail closed.
 */
export const CONNECTOR_GRANTS_CONTEXT_KEY = 'breakwater.connectorGrants';

/**
 * requestContext key containing the runtime-owned current execution identity.
 * The connector compares grants against it so a stale exact-leg grant cannot
 * authorize a later suspension even if context propagation regresses.
 */
export const CONNECTOR_EXECUTION_CONTEXT_KEY = 'breakwater.connectorExecution';

const LEGACY_CONNECTOR_GRANTS_CONTEXT_KEY = 'breakwater.approvedConnectors';

/** requestContext key: per-call idempotency key (non-empty string). */
export const IDEMPOTENCY_KEY_CONTEXT_KEY = 'breakwater.idempotencyKey';

/**
 * requestContext key: set to `true` to request a dry-run simulation of the
 * call. Supported connectors run `dryRunExecute` (pre-execute gates still
 * apply; the approval grant, Mastra's native approval pause, the rate-limit
 * budget, and the idempotency machinery are skipped — a simulation has no
 * side effect to protect and must not poison the replay store). The native
 * pause is skipped via the compiled `requireApproval` predicate on the
 * standard agent path; runtime paths that evaluate the predicate without a
 * context still pause (fail closed). Connectors without dry-run support
 * deny. A present value that is not a boolean is denied with
 * `DRY_RUN_INVALID` before any side effect.
 */
export const DRY_RUN_CONTEXT_KEY = 'breakwater.dryRun';

const DIRECT_INVOCATION_STATE = Symbol('breakwater.direct-invocation-state');

interface DirectInvocationState {
  entered: boolean;
  validationPhase?: 'output';
  toolCallId?: string;
}

type DirectInvocationContext = ToolExecutionContext & {
  [DIRECT_INVOCATION_STATE]?: DirectInvocationState;
};

interface ConnectorIdempotencyMigration {
  inspect(
    identity: LegacyConnectorIdempotencyIdentity,
  ): Promise<IdempotencyInspection>;
  migrate(
    request: LegacyConnectorIdempotencyMigrationRequest,
  ): Promise<LegacyConnectorIdempotencyMigrationResult>;
}

const idempotencyMigrations = new WeakMap<
  object,
  ConnectorIdempotencyMigration
>();

function assertLegacyMigrationIdentity(
  identity: LegacyConnectorIdempotencyIdentity,
): void {
  if (
    typeof identity !== 'object' ||
    identity === null ||
    typeof identity.idempotencyKey !== 'string' ||
    identity.idempotencyKey.length === 0 ||
    (identity.isolationScope !== undefined &&
      (typeof identity.isolationScope !== 'string' ||
        identity.isolationScope.length === 0))
  ) {
    throw new TypeError(
      'legacy connector idempotency identity requires a non-empty idempotencyKey and an omitted or non-empty isolationScope',
    );
  }
}

/** Inspect the v1 row for one connector-bound business identity. */
export function inspectLegacyConnectorIdempotency(
  connector: object,
  identity: LegacyConnectorIdempotencyIdentity,
): Promise<IdempotencyInspection> {
  assertLegacyMigrationIdentity(identity);
  const migration = idempotencyMigrations.get(connector);
  if (!migration) {
    throw new TypeError(
      'legacy connector idempotency inspection requires an idempotent connector created by createConnector()',
    );
  }
  return migration.inspect(identity);
}

/** Atomically move one externally proven ambiguous v1 row to its v2 identity. */
export function migrateLegacyConnectorIdempotency(
  connector: object,
  request: LegacyConnectorIdempotencyMigrationRequest,
): Promise<LegacyConnectorIdempotencyMigrationResult> {
  assertLegacyMigrationIdentity(request);
  if (
    typeof request !== 'object' ||
    request === null ||
    typeof request.expectedRecord !== 'object' ||
    request.expectedRecord === null ||
    !('result' in request.expectedRecord)
  ) {
    throw new TypeError(
      'legacy connector idempotency migration requires the exact expectedRecord returned by inventory',
    );
  }
  const migration = idempotencyMigrations.get(connector);
  if (!migration) {
    throw new TypeError(
      'legacy connector idempotency migration requires an idempotent connector created by createConnector()',
    );
  }
  return migration.migrate(request);
}

function nonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0;
}

function validSuspension(value: unknown): value is ConnectorApprovalSuspension {
  if (value === null || typeof value !== 'object') return false;
  const suspension = value as Record<string, unknown>;
  return (
    Array.isArray(suspension.stepPath) &&
    suspension.stepPath.length > 0 &&
    suspension.stepPath.every(nonEmptyString) &&
    typeof suspension.suspendedAt === 'number' &&
    Number.isFinite(suspension.suspendedAt) &&
    suspension.suspendedAt > 0 &&
    (suspension.resumeCount === undefined ||
      (typeof suspension.resumeCount === 'number' &&
        Number.isInteger(suspension.resumeCount) &&
        suspension.resumeCount > 0))
  );
}

function validGrant(value: unknown): value is ConnectorApprovalGrant {
  if (value === null || typeof value !== 'object') return false;
  const grant = value as Record<string, unknown>;
  if (
    !nonEmptyString(grant.connectorId) ||
    !nonEmptyString(grant.workflowId) ||
    !nonEmptyString(grant.runId) ||
    (grant.isolationScope !== undefined &&
      !nonEmptyString(grant.isolationScope))
  ) {
    return false;
  }
  if (grant.scope === 'run') {
    return grant.suspension === undefined && grant.toolCallId === undefined;
  }
  if (
    (grant.scope !== 'suspension' && grant.scope !== 'tool-call') ||
    !validSuspension(grant.suspension)
  ) {
    return false;
  }
  return grant.scope === 'tool-call'
    ? nonEmptyString(grant.toolCallId)
    : grant.toolCallId === undefined;
}

function validExecutionIdentity(
  value: unknown,
): value is ConnectorExecutionIdentity {
  if (value === null || typeof value !== 'object') return false;
  const identity = value as Record<string, unknown>;
  if (
    !nonEmptyString(identity.workflowId) ||
    !nonEmptyString(identity.runId) ||
    (identity.isolationScope !== undefined &&
      !nonEmptyString(identity.isolationScope))
  ) {
    return false;
  }
  if (identity.kind === 'start') return identity.suspension === undefined;
  return identity.kind === 'resume' && validSuspension(identity.suspension);
}

function sameSuspension(
  left: ConnectorApprovalSuspension,
  right: ConnectorApprovalSuspension,
): boolean {
  return (
    left.suspendedAt === right.suspendedAt &&
    left.resumeCount === right.resumeCount &&
    left.stepPath.length === right.stepPath.length &&
    left.stepPath.every((segment, index) => segment === right.stepPath[index])
  );
}

function grantForExecution(
  context: ToolExecutionContext,
  connectorId: string,
  toolCallId: string | undefined,
  isolationScope: string | undefined,
): ConnectorApprovalGrant | undefined {
  const requestContext = context.requestContext;
  if (requestContext?.get(LEGACY_CONNECTOR_GRANTS_CONTEXT_KEY) !== undefined) {
    return undefined;
  }
  const grants = requestContext?.get(CONNECTOR_GRANTS_CONTEXT_KEY);
  const identity = requestContext?.get(CONNECTOR_EXECUTION_CONTEXT_KEY);
  if (
    !Array.isArray(grants) ||
    !grants.every(validGrant) ||
    !validExecutionIdentity(identity)
  ) {
    return undefined;
  }

  const workflowScope = requestContext?.get(WORKFLOW_SCOPE_CONTEXT_KEY);
  const requestRunId = requestContext?.get('runId');
  if (
    workflowScope !== identity.workflowId ||
    requestRunId !== identity.runId ||
    isolationScope !== identity.isolationScope ||
    (context.workflow !== undefined &&
      (context.workflow.workflowId !== identity.workflowId ||
        context.workflow.runId !== identity.runId))
  ) {
    return undefined;
  }

  return grants.find((grant) => {
    if (
      grant.connectorId !== connectorId ||
      grant.workflowId !== identity.workflowId ||
      grant.runId !== identity.runId ||
      grant.isolationScope !== identity.isolationScope
    ) {
      return false;
    }
    if (grant.scope === 'run') return true;
    if (
      identity.kind !== 'resume' ||
      !sameSuspension(grant.suspension, identity.suspension)
    ) {
      return false;
    }
    return grant.scope === 'suspension' || grant.toolCallId === toolCallId;
  });
}

function consumeDirectInvocation(
  context: ToolExecutionContext,
): DirectInvocationState | undefined {
  const directContext = context as DirectInvocationContext;
  const state = directContext[DIRECT_INVOCATION_STATE];
  delete directContext[DIRECT_INVOCATION_STATE];
  if (state) state.entered = true;
  return state;
}

// An in-memory store loses its cross-isolate reach the moment a host
// mints an isolation scope — the budget/replay cache narrows to per-isolate
// (per RUN under DO-per-run routing), not per-tenant, with no error. Warn
// once per STORE INSTANCE (not per call, not per connector — the same store
// can back several connectors) the first time this combination is seen.
const warnedInMemoryStores = new WeakSet<object>();

function warnOnceForInMemoryStore(store: object, message: string): void {
  if (warnedInMemoryStores.has(store)) return;
  warnedInMemoryStores.add(store);
  console.warn(message);
}

const RATE_LIMIT_PATTERN = /^(\d+)\/(s|sec|second|m|min|minute|h|hour|d|day)$/;

const RATE_LIMIT_WINDOW_MS: Record<string, number> = {
  s: 1_000,
  sec: 1_000,
  second: 1_000,
  m: 60_000,
  min: 60_000,
  minute: 60_000,
  h: 3_600_000,
  hour: 3_600_000,
  d: 86_400_000,
  day: 86_400_000,
};

function parseRateLimit(
  connectorId: string,
  expr: string,
): { limit: number; windowMs: number } {
  const match = RATE_LIMIT_PATTERN.exec(expr);
  const limit = match ? Number(match[1]) : 0;
  const windowMs = match?.[2] ? RATE_LIMIT_WINDOW_MS[match[2]] : undefined;
  if (!Number.isSafeInteger(limit) || limit < 1 || windowMs === undefined) {
    throw new TypeError(
      `connector ${connectorId}: rate limit '${expr}' must be '<count>/<unit>' with a safe-integer count from 1 through ${Number.MAX_SAFE_INTEGER} and unit s|sec|second|m|min|minute|h|hour|d|day`,
    );
  }
  return { limit, windowMs };
}

// A declared list must be non-empty, duplicate-free, and canonical — a
// permission gate that can never pass (or a typo that silently never matches)
// is a wiring bug, not a runtime denial.
function normalizedRequiredPermissions(
  connectorId: string,
  permissions: readonly Permission[] | undefined,
): readonly Permission[] | undefined {
  if (permissions === undefined) return undefined;
  const subject = `connector ${connectorId}: permissions.requiredPermissions`;
  const unique = new Set<Permission>();
  return readFrozenList(
    subject,
    permissions,
    (permission) => {
      if (!isPermissionIdentifier(permission)) {
        throw new TypeError(
          `${subject} contains a malformed permission identifier`,
        );
      }
      if (unique.has(permission)) {
        throw new TypeError(`${subject} contains duplicate '${permission}'`);
      }
      unique.add(permission);
      return permission;
    },
    true,
  );
}

function normalizedEgress(
  connectorId: string,
  egress: readonly string[] | undefined,
): readonly string[] {
  if (egress == null) return Object.freeze([]);
  if (!Array.isArray(egress)) {
    throw new TypeError(
      `connector ${connectorId}: permissions.egress must be an array`,
    );
  }
  return assertEgressHostList(
    `connector ${connectorId}: permissions.egress`,
    [...egress],
    (entry) =>
      `connector ${connectorId}: egress entry '${entry}' must be a bare hostname ('api.example.com') or wildcard ('*.example.com')`,
  );
}

const CONNECTOR_CONFIG_KEYS = {
  id: true,
  description: true,
  inputSchema: true,
  outputSchema: true,
  execute: true,
  dryRunExecute: true,
  permissions: true,
  policies: true,
} satisfies Record<keyof ConnectorConfig, true>;

const BUNDLED_CONNECTOR_CONFIG_KEYS = {
  id: true,
  description: true,
  inputSchema: true,
  outputSchema: true,
  execute: true,
  dryRunExecute: true,
  policyBundle: true,
  audit: true,
} satisfies Record<keyof BundledConnectorConfig, true>;

type ManifestBooleanField = {
  [K in keyof PermissionManifest]-?: NonNullable<
    PermissionManifest[K]
  > extends boolean
    ? K
    : never;
}[keyof PermissionManifest];

// The boolean-member table sits beside approvalRequired(), whose module cannot
// import PermissionManifest. The first Record fails to compile while the table
// lacks a boolean member, and the second while it names another member.
MANIFEST_BOOLEAN_FIELD_SET satisfies Record<ManifestBooleanField, true> &
  Record<
    Exclude<keyof typeof MANIFEST_BOOLEAN_FIELD_SET, ManifestBooleanField>,
    never
  >;

/** @internal Compile the policy portion before binding a connector's code. */
export function validateConnectorPolicy(
  id: string,
  permissions: PermissionManifest,
  configuredPolicies: ConnectorPolicies,
  declareEvaluator?: (
    name: string,
    evaluate: ToolPolicyEvaluator['evaluate'],
  ) => void,
) {
  if (typeof id !== 'string' || id.length === 0) {
    throw new TypeError(
      `connector id must be a non-empty string (got ${describeEntry(id)})`,
    );
  }
  // The rate-budget key is `[scope:]connector`; changing its format would
  // reset active windows. A colon-free final connector component keeps that
  // tuple injective.
  if (id.includes(':')) {
    throw new TypeError(
      `connector id '${id}' must not contain a colon: the rate-limit budget key remains '<scope>:<id>', so a colon in id can collide two distinct tuples on a shared store. Use a colon-free id (camelCase or dot-delimited).`,
    );
  }
  if (!isConnectorIdText(id)) {
    throw new TypeError(
      `connector id ${JSON.stringify(id)} must not contain whitespace or a control or format character, which an approval pattern cannot contain`,
    );
  }
  assertKnownFields(
    `connector ${id}: policies`,
    configuredPolicies,
    CONNECTOR_POLICIES_KEYS,
  );
  assertKnownFields(
    `connector ${id}: permissions`,
    permissions,
    PERMISSION_MANIFEST_KEYS,
  );
  const requiredPermissions = normalizedRequiredPermissions(
    id,
    permissions.requiredPermissions,
  );
  const egress = normalizedEgress(id, permissions.egress);
  const manifest = Object.freeze({
    ...permissions,
    egress,
    ...(requiredPermissions !== undefined ? { requiredPermissions } : {}),
  }) satisfies PermissionManifest;
  if (!isSideEffect(manifest.sideEffect)) {
    throw new TypeError(
      `connector ${id}: permissions.sideEffect must be ${SIDE_EFFECT_MEMBERS} (got ${describeEntry(manifest.sideEffect)})`,
    );
  }
  assertManifestBooleans(`connector ${id}: permissions`, manifest);
  const validatedPolicies = assertSingleTenantConnectorPolicies(
    id,
    manifest,
    configuredPolicies,
  );
  const policies = validatedPolicies.policies;
  // The runtime egress guard is call-invariant — declared egress and the base
  // fetch are frozen at construction — so build it ONCE.
  const baseEgressGuard = egressFetch(egress, {
    fetch: policies.fetch,
    credentialHeaders: policies.credentialHeaders,
  });
  const store = policies.idempotencyStore;
  if (manifest.idempotencyKey && !store) {
    throw new TypeError(
      `connector ${id}: permissions.idempotencyKey requires policies.idempotencyStore (InMemoryIdempotencyStore works for dev/tests)`,
    );
  }
  // Construction validates this sample.
  const declaredKeyMigration = policies.idempotencyKeyMigration;
  if (
    declaredKeyMigration !== undefined &&
    declaredKeyMigration !== 'legacy-writers-drained'
  ) {
    throw new TypeError(
      `connector ${id}: policies.idempotencyKeyMigration must be 'legacy-writers-drained' when provided`,
    );
  }
  if (
    manifest.egressEnforcement !== undefined &&
    manifest.egressEnforcement !== 'enforced' &&
    manifest.egressEnforcement !== 'declaration-only'
  ) {
    throw new TypeError(
      `connector ${id}: permissions.egressEnforcement must be 'enforced' or 'declaration-only'`,
    );
  }
  const egressEnforcement = resolveEgressPosture(manifest);
  if (policies.requireEgressEnforcement && egressEnforcement !== 'enforced') {
    throw new TypeError(
      `connector ${id}: policies.requireEgressEnforcement refuses a connector whose permissions.egressEnforcement is not 'enforced'`,
    );
  }
  // v1: only a read-only connector may opt into background execution (DL-005).
  // Any other connector carries a side effect whose approval topology the
  // background flip would move off the foreground path, so opting one in is a
  // construction-time error, not a runtime denial.
  if (manifest.background && manifest.sideEffect !== 'read') {
    throw new TypeError(
      `connector ${id}: permissions.background is only allowed on a read-only connector (sideEffect 'read'); a ${manifest.sideEffect}-class connector is foreground-only in v1`,
    );
  }
  const rateLimitStoreFailure = policies.rateLimitStoreFailure;
  if (
    rateLimitStoreFailure !== undefined &&
    rateLimitStoreFailure !== 'deny' &&
    rateLimitStoreFailure !== 'allow'
  ) {
    throw new TypeError(
      `connector ${id}: policies.rateLimitStoreFailure must be 'deny' or 'allow'`,
    );
  }
  if (rateLimitStoreFailure === 'allow' && manifest.sideEffect !== 'read') {
    throw new TypeError(
      `connector ${id}: policies.rateLimitStoreFailure 'allow' requires permissions.sideEffect 'read'`,
    );
  }
  const rateLimitSpec =
    manifest.rateLimit !== undefined
      ? parseRateLimit(id, manifest.rateLimit)
      : undefined;
  const rateLimitStore = rateLimitSpec ? policies.rateLimitStore : undefined;
  if (rateLimitSpec && !rateLimitStore) {
    throw new TypeError(
      `connector ${id}: permissions.rateLimit requires policies.rateLimitStore (InMemoryRateLimitStore works for dev/tests)`,
    );
  }
  const rateLimit =
    rateLimitSpec && rateLimitStore
      ? Object.freeze({ ...rateLimitSpec, store: rateLimitStore })
      : undefined;

  const networkEgressPolicy = policies.networkEgress;
  if (
    networkEgressPolicy != null &&
    (typeof networkEgressPolicy !== 'object' ||
      Array.isArray(networkEgressPolicy))
  ) {
    throw new TypeError(
      `connector ${id}: policies.networkEgress must be an object (got ${Array.isArray(networkEgressPolicy) ? 'an array' : describeEntry(networkEgressPolicy)})`,
    );
  }
  const configuredEvaluators = policies.evaluators;
  const evaluators =
    configuredEvaluators == null
      ? []
      : readFrozenList(
          `connector ${id}: policies.evaluators`,
          configuredEvaluators,
          (entry, index) => {
            if (
              typeof entry !== 'object' ||
              entry === null ||
              typeof (entry as Partial<ToolPolicyEvaluator>).name !==
                'string' ||
              typeof (entry as Partial<ToolPolicyEvaluator>).evaluate !==
                'function'
            ) {
              throw new TypeError(
                `connector ${id}: policies.evaluators entry ${index} must be an evaluator with a string name and an evaluate function (got ${describeEntry(entry)})`,
              );
            }
            return entry as ToolPolicyEvaluator;
          },
        );
  const requiresIsolationScope = evaluators.some(isTenantIsolationEvaluator);
  const gates = Object.freeze([
    ...(networkEgressPolicy != null
      ? [Object.freeze(networkEgress(networkEgressPolicy))]
      : []),
    ...evaluators.map((evaluator) => {
      if (declareEvaluator === undefined) return evaluator;
      const { name, evaluate } = evaluator;
      declareEvaluator(name, evaluate);
      return Object.freeze({ name, evaluate: evaluate.bind(evaluator) });
    }),
  ]);
  const writePermissions = snapshotWritePermissions(
    `connector ${id}: policies.writePermissions`,
    policies.writePermissions,
  );
  const needsApproval = approvalRequired(id, manifest, writePermissions);
  if (
    manifest.idempotencyKey &&
    store &&
    isAtomicStore(store) &&
    !isInspectableStore(store)
  ) {
    throw new TypeError(
      `connector ${id}: an atomic idempotency store must implement inspect() during the v2 key migration so legacy pending work cannot be mistaken for a miss`,
    );
  }
  return Object.freeze({
    audit: policies.audit,
    idempotencyKeyMigration: declaredKeyMigration,
    policies,
    manifest,
    egress,
    egressEnforcement,
    requiresIsolationScope,
    baseEgressGuard,
    store,
    rateLimit,
    rateLimitStoreFailure,
    needsApproval,
    gates,
    auditRecord: validatedPolicies.auditRecord,
  });
}

const bundledConnectorPolicies = new WeakMap<
  PolicyBundle,
  ReadonlyMap<string, ReturnType<typeof validateConnectorPolicy>>
>();

/** @internal Register the connector policies of a newly compiled bundle. */
export function registerBundledConnectorPolicies(
  bundle: PolicyBundle,
  connectors: ReadonlyMap<string, ReturnType<typeof validateConnectorPolicy>>,
): void {
  if (bundledConnectorPolicies.has(bundle)) {
    throw new TypeError('A bundle already has registered connector policies');
  }
  bundledConnectorPolicies.set(bundle, new Map(connectors));
}

/**
 * Compile a connector: a real Mastra createTool() call whose execute is
 * wrapped with the manifest's enforcement. `requiresApproval` (and the org
 * write policy) compile to Mastra's native `requireApproval` so agent runs
 * pause for approval before execute — but enforcement is the wrapper's
 * grant check, on every caller: an agent-shaped context is forwardable into
 * nested and direct calls, and the native approval outcome is not
 * observable at execute time, so approving a call means minting a structured
 * grant into the requestContext the resumed call executes under.
 */
export function createConnector<TInput = unknown, TOutput = unknown>(
  config:
    | ConnectorConfig<TInput, TOutput>
    | BundledConnectorConfig<TInput, TOutput>,
): Connector<TInput, TOutput> {
  const { id } = config;
  let compiled: ReturnType<typeof validateConnectorPolicy>;
  let audit: AuditLogger | undefined;
  let auditRecord: AuditLogger['record'] | undefined;
  let readKeyMigration: () => ConnectorPolicies['idempotencyKeyMigration'];
  if ('policyBundle' in config) {
    assertKnownFields(
      `connector ${id}: config`,
      config,
      BUNDLED_CONNECTOR_CONFIG_KEYS,
    );
    const bundle = config.policyBundle;
    const policy = bundledConnectorPolicies.get(bundle)?.get(id);
    if (!policy) {
      throw new TypeError(
        `createConnector: no compiled bundle policy for '${id}'`,
      );
    }
    compiled = policy;
    readKeyMigration = () => policy.idempotencyKeyMigration;
    audit = config.audit;
    if (audit !== undefined) {
      const metadata = policyBundleMetadata(bundle);
      auditRecord = AuditLogger.forPolicyBundle(audit, metadata).record;
    }
  } else {
    assertKnownFields(`connector ${id}: config`, config, CONNECTOR_CONFIG_KEYS);
    compiled = validateConnectorPolicy(
      id,
      config.permissions,
      config.policies ?? {},
    );
    const { policies } = compiled;
    readKeyMigration = () => policies.idempotencyKeyMigration;
    auditRecord = compiled.auditRecord;
    audit = compiled.audit;
  }
  const {
    manifest,
    egress,
    egressEnforcement,
    requiresIsolationScope,
    baseEgressGuard,
    store,
    rateLimit,
    rateLimitStoreFailure,
    needsApproval,
    gates,
  } = compiled;
  if (rateLimitStoreFailure === 'allow' && typeof auditRecord !== 'function') {
    const auditField =
      'policyBundle' in config ? 'config.audit' : 'policies.audit';
    throw new TypeError(
      `connector ${id}: policies.rateLimitStoreFailure 'allow' requires ${auditField}`,
    );
  }
  const inputSchema = config.inputSchema;
  const toolInputSchema =
    inputSchema === undefined
      ? undefined
      : pinInputValidationBoundary(inputSchema);
  const outputSchema = config.outputSchema;
  const outputValidator =
    outputSchema === undefined ? undefined : toStandardSchema(outputSchema);
  // Keep the backing validator and receiver fixed.
  const outputStandard = outputValidator?.['~standard'];
  const outputValidate = outputStandard?.validate;
  // Sampled once here.
  const dryRunExecute = config.dryRunExecute;
  if (manifest.dryRun && !dryRunExecute) {
    throw new TypeError(
      `connector ${id}: permissions.dryRun requires config.dryRunExecute (the side-effect-free simulation)`,
    );
  }
  if (dryRunExecute && !manifest.dryRun) {
    throw new TypeError(
      `connector ${id}: config.dryRunExecute requires permissions.dryRun (the manifest must declare what the connector supports)`,
    );
  }
  // Concurrent calls sharing a key await the same attempt instead of both
  // executing on a store miss.
  const inflight = new Map<string, Promise<TOutput>>();

  function record(
    requestContext: RequestContext | undefined,
    decision: 'allowed' | 'denied' | 'error',
    code: ConnectorDecisionCode,
    extra: { reason?: string; detail?: Record<string, unknown> } = {},
    action = 'connector.execute',
  ): void {
    auditRecord?.({
      actor: actorFromRequestContext(requestContext) ?? null,
      action,
      resource: id,
      decision,
      decisionCode: code,
      ...CONNECTOR_DECISIONS[code],
      reason: extra.reason,
      detail: agentAuditDetail(requestContext, {
        sideEffect: manifest.sideEffect,
        ...extra.detail,
        egressEnforcement,
      }),
    });
  }

  function deny(
    requestContext: RequestContext | undefined,
    policy: string,
    reason: string,
    metadata: ConnectorDenialMetadata,
    detail: Record<string, unknown> = {},
  ): never {
    const error = new ConnectorPolicyError(id, policy, reason, metadata);
    record(requestContext, 'denied', error.code, {
      reason: `${policy}: ${reason}`,
      detail: { policy, ...error.details, ...detail },
    });
    throw error;
  }

  function finishAllowed(
    requestContext: RequestContext | undefined,
    result: TOutput,
    detail?: Record<string, unknown>,
  ): TOutput {
    record(
      requestContext,
      'allowed',
      'CONNECTOR_ALLOWED',
      detail ? { detail } : {},
    );
    return result;
  }

  // Errors an earlier audit stage already recorded (e.g. a rate-limit store
  // crash inside a keyed attempt): recordExecuteError must not re-record
  // them as 'execute threw' when they propagate out through the attempt.
  const auditedErrors = new WeakSet<object>();

  function markAudited<T extends Error>(error: T): T {
    auditedErrors.add(error);
    return error;
  }

  function recordExecuteError(
    requestContext: RequestContext | undefined,
    error: unknown,
    detail: Record<string, unknown> = {},
  ): void {
    if (isInstanceOf(error, OutputValidationFailure)) return;
    // A policy denial this connector recognises as its own (e.g. the
    // rate-limit gate inside a keyed attempt) was already audited by deny();
    // a second 'execute threw' record would misattribute it to the
    // connector's code. A NESTED connector's denial still records here — that
    // composite call did fail in execute.
    if (
      isInstanceOf(error, ConnectorPolicyError) &&
      readProperty(error, 'connector') === id
    ) {
      return;
    }
    if (
      typeof error === 'object' &&
      error !== null &&
      auditedErrors.has(error)
    ) {
      return;
    }
    const safe = safeAuditErrorSummary(error);
    record(
      requestContext,
      'error',
      connectorErrorDecision(error)?.code ?? 'CONNECTOR_EXECUTION_FAILED',
      {
        reason: safe?.reason ?? 'connector execution failed',
        detail: { stage: 'execute', ...safe?.detail, ...detail },
      },
    );
  }

  function recordOutputValidationError(
    requestContext: RequestContext | undefined,
    detail: Record<string, unknown> = {},
  ): void {
    record(requestContext, 'error', 'CONNECTOR_OUTPUT_INVALID', {
      reason: 'connector output validation failed',
      detail: { stage: 'output-validation', ...detail },
    });
  }

  function validateOutput(result: TOutput): TOutput {
    if (outputStandard === undefined || outputValidate === undefined) {
      return result;
    }
    try {
      const validation = Reflect.apply(outputValidate, outputStandard, [
        result,
      ]);
      if (validation instanceof Promise) {
        // Mastra 1.50's public Tool boundary is synchronous-only. Accepting
        // and committing an async validation here would let Mastra reject the
        // public call after the replay record had already been finalized.
        validation.catch(() => {});
        throw new OutputValidationFailure(
          'exception',
          new Error(
            'Your schema is async, which is not supported. Please use a sync schema.',
          ),
        );
      }
      if (validation.issues !== undefined) {
        throw new OutputValidationFailure(
          'issues',
          undefined,
          validation.issues,
        );
      }
      return validation.value;
    } catch (error) {
      if (isInstanceOf(error, OutputValidationFailure)) throw error;
      throw new OutputValidationFailure('exception', error);
    }
  }

  async function consumeRateLimit(
    requestContext: RequestContext | undefined,
    scope: string | undefined,
  ): Promise<void> {
    if (!rateLimit) return;
    // Budget key segments by isolation scope: tenant A exhausting connector
    // `c` must not throttle tenant B. No scope => the connector id alone,
    // the unscoped key. The key only NAMES the budget — how far it
    // is shared is the store's reach: an in-memory store bounds the window
    // to this isolate (under DO-per-run routing, to this RUN), so a cap that
    // must hold across isolates needs a durable store (D1RateLimitStore).
    if (
      scope !== undefined &&
      rateLimit.store instanceof InMemoryRateLimitStore
    ) {
      warnOnceForInMemoryStore(
        rateLimit.store,
        `breakwater: connector '${id}' uses InMemoryRateLimitStore under isolation scope '${scope}' — the rate-limit budget becomes per-isolate, not per-tenant; use D1RateLimitStore on DO-per-run hosts.`,
      );
    }
    const budgetKey = scope === undefined ? id : `${scope}:${id}`;
    const now = Date.now();
    let count: number;
    try {
      count = await rateLimit.store.increment(
        budgetKey,
        rateLimit.windowMs,
        now,
      );
      if (!Number.isSafeInteger(count) || count < 1) {
        throw new InvalidRateLimitCountError(
          'rate-limit store increment must return a positive safe integer',
        );
      }
    } catch (error) {
      if (rateLimitStoreFailure === 'allow') {
        record(requestContext, 'allowed', 'RATE_LIMIT_STORE_BYPASSED', {
          detail: { errorClass: errorConstructorName(error) },
        });
        return;
      }
      const failure = new ConnectorStoreError(id, 'rate-limit', 'increment', {
        cause: error,
      });
      record(requestContext, 'error', failure.code, {
        reason: 'rate-limit store increment failed',
        detail: { stage: 'rate-limit-store' },
      });
      throw markAudited(failure);
    }
    if (count > rateLimit.limit) {
      deny(requestContext, 'rate-limit', `exceeded ${manifest.rateLimit}`, {
        code: 'RATE_LIMIT_EXCEEDED',
        details: {
          limit: rateLimit.limit,
          windowMs: rateLimit.windowMs,
          retryAfterMs: rateLimit.windowMs - (now % rateLimit.windowMs),
        },
      });
    }
  }

  function recordStoreError(
    requestContext: RequestContext | undefined,
    op: 'get' | 'inspect' | 'put' | 'reserve' | 'release',
    error: unknown,
    key: string,
  ): ConnectorStoreError {
    const failure = new ConnectorStoreError(id, 'idempotency', op, {
      cause: error,
    });
    record(requestContext, 'error', failure.code, {
      reason: `idempotency store ${op} failed`,
      detail: { stage: 'idempotency-store', idempotencyKey: key },
    });
    return failure;
  }

  // Join a same-isolate in-flight attempt for the same key. Await before
  // recording — the shared attempt may still reject, and this call's audit
  // record must reflect its actual outcome.
  async function joinInflight(
    requestContext: RequestContext | undefined,
    pending: Promise<TOutput>,
    key: string,
  ): Promise<TOutput> {
    try {
      return finishAllowed(requestContext, await pending, {
        replayed: true,
        idempotencyKey: key,
      });
    } catch (error) {
      recordExecuteError(requestContext, error, {
        replayed: true,
        idempotencyKey: key,
      });
      throw error;
    }
  }

  // Shared lifecycle of a keyed call: same-isolate twins join the in-flight
  // attempt via a placeholder registered synchronously BEFORE the store
  // round-trip — with an async store the claimed row can become visible to
  // a twin before the claimer's own store promise resumes, so a
  // set-after-await would leave a window where the twin misreads the store
  // state and races (or denies) instead of joining. `probe` performs the
  // store round-trip and returns the outcome; this lifecycle owns every
  // settle path, so no exit can leave a joined twin hanging. Each call's audit
  // trail reflects its own outcome.
  async function keyedFlow(
    requestContext: RequestContext | undefined,
    scoped: string,
    key: string,
    probe: () => Promise<KeyedOutcome<TOutput>>,
  ): Promise<TOutput> {
    const pending = inflight.get(scoped);
    if (pending) return joinInflight(requestContext, pending, key);
    const settle = sharedOutcome<TOutput>();
    inflight.set(scoped, settle.promise);
    try {
      const outcome = await probe();
      if (outcome.kind === 'replay') {
        // v2 records contain the exact validated/transformed public result.
        // Safe v1 records do not, so they cross the schema boundary once
        // before they are returned.
        const result = outcome.validated
          ? outcome.result
          : validateOutput(outcome.result);
        settle.resolve(result);
        return finishAllowed(requestContext, result, {
          replayed: true,
          idempotencyKey: key,
        });
      }
      settle.resolve(outcome.attempt);
      try {
        return finishAllowed(requestContext, await outcome.attempt, {
          idempotencyKey: key,
        });
      } catch (error) {
        recordExecuteError(requestContext, error, { idempotencyKey: key });
        throw error;
      }
    } catch (error) {
      // Probe throw (store crash, cross-isolate deny): joined twins must
      // settle too. A no-op after settle.resolve — first settle wins.
      settle.reject(error);
      throw error;
    } finally {
      inflight.delete(scoped);
    }
  }

  // Takes unknown because createTool's inference degrades over an abstract
  // PublicSchema<TInput>; Mastra's Tool wrapper validates inputData against
  // inputSchema before this runs, so the cast at the user-execute boundary
  // is checked at runtime whenever a schema is declared.
  async function gatedExecute(
    inputData: unknown,
    context: ToolExecutionContext,
  ): Promise<TOutput | PrevalidatedOutput<TOutput>> {
    const requestContext = context?.requestContext;
    const typedInput = inputData as TInput;
    const directInvocation = consumeDirectInvocation(context);
    const toolCallId =
      context.agent?.toolCallId ?? directInvocation?.toolCallId;

    const malformedAuditContext = malformedAgentAuditContextEvent(
      requestContext,
      id,
      actorFromRequestContext(requestContext) ?? null,
    );
    if (malformedAuditContext) auditRecord?.(malformedAuditContext);

    if (!manifest.background && hasBackgroundOverride(inputData)) {
      deny(
        requestContext,
        'background',
        `tool-call args carry a '${LLM_BACKGROUND_OVERRIDE_KEY}' override but this connector is foreground-only (the manifest does not opt into background execution)`,
        { code: 'BACKGROUND_OVERRIDE_DENIED' },
      );
    }
    // Mastra's standard agent loop marks the call it dispatches as a
    // background task; its durable loop and static executors pass no marker.
    if (!manifest.background && context.agent?.isBackgroundTask === true) {
      deny(
        requestContext,
        'background',
        'Mastra runs this call as a background task but this connector is foreground-only (the manifest does not opt into background execution)',
        { code: 'BACKGROUND_TASK_DENIED' },
      );
    }

    // Read once and used by the grant, budget and replay keys. Another kind
    // of value would read as no scope and share one tenant's grants, budget
    // and stored results with every other such tenant.
    const configuredScope: unknown = requestContext?.get(
      ISOLATION_SCOPE_CONTEXT_KEY,
    );
    if (
      configuredScope !== undefined &&
      (typeof configuredScope !== 'string' || configuredScope.length === 0)
    ) {
      deny(
        requestContext,
        'isolation-scope',
        `requestContext '${ISOLATION_SCOPE_CONTEXT_KEY}' must be an opaque non-empty string when present (got ${describeEntry(configuredScope)})`,
        { code: 'ISOLATION_SCOPE_INVALID' },
      );
    }
    const isolationScope = configuredScope;
    // Only `true` asks for a simulation, so any other present value but
    // `false` would run the real side effect the caller may have meant to
    // avoid.
    const dryRunRequest: unknown = requestContext?.get(DRY_RUN_CONTEXT_KEY);
    if (dryRunRequest !== undefined && typeof dryRunRequest !== 'boolean') {
      deny(
        requestContext,
        'dry-run',
        `requestContext '${DRY_RUN_CONTEXT_KEY}' must be a boolean when present (got ${describeEntry(dryRunRequest)})`,
        { code: 'DRY_RUN_INVALID' },
      );
    }

    const runtime: ConnectorRuntime = {
      fetch: async (input, init) => {
        try {
          return await baseEgressGuard(input, init);
        } catch (error) {
          if (
            error instanceof EgressDeniedError ||
            error instanceof EgressGuardError
          ) {
            deny(
              requestContext,
              'egress-fetch',
              error instanceof EgressDeniedError ? error.reason : error.message,
              captureConnectorDenialMetadata({
                code: error.code,
                details: error.details,
              }),
            );
          }
          throw error;
        }
      },
    };

    if (gates.length > 0) {
      const toolCall: ToolCallContext = {
        connectorId: id,
        sideEffect: manifest.sideEffect,
        egress,
        input: inputData,
        requestContext,
      };
      for (const gate of gates) {
        let refusal:
          | { reason: string; metadata: ConnectorDenialMetadata }
          | undefined;
        try {
          const decision = await gate.evaluate(toolCall);
          if (!decision.allowed) {
            refusal = {
              reason: decision.reason,
              metadata: captureConnectorEvaluatorMetadata(decision),
            };
          }
        } catch (error) {
          const failure = new ConnectorEvaluatorError(id, gate.name, {
            cause: error,
          });
          record(requestContext, 'error', failure.code, {
            reason: `${gate.name} evaluator failed`,
            detail: { policy: gate.name },
          });
          throw markAudited(failure);
        }
        if (refusal) {
          deny(requestContext, gate.name, refusal.reason, refusal.metadata);
        }
      }
    }

    if (manifest.requiredPermissions !== undefined) {
      const required = manifest.requiredPermissions;
      const projection = requestContext?.get(PRINCIPAL_PERMISSIONS_CONTEXT_KEY);
      if (!isPrincipalPermissions(projection)) {
        deny(
          requestContext,
          'required-permissions',
          'no valid principal permission projection is present; only a trusted host may mint it',
          {
            code: 'PERMISSION_PROJECTION_INVALID',
            details: { requiredPermissions: required },
          },
          { requiredPermissions: required, permissionPolicyVersion: null },
        );
      }
      const effective = new Set(projection.permissions);
      const missingPermissions = required.filter(
        (permission) => !effective.has(permission),
      );
      if (missingPermissions.length > 0) {
        deny(
          requestContext,
          'required-permissions',
          'required permissions are not satisfied',
          {
            code: 'PERMISSION_MISSING',
            details: {
              requiredPermissions: required,
              missingPermissions,
              permissionPolicyVersion: projection.policyVersion,
            },
          },
        );
      }
      record(
        requestContext,
        'allowed',
        'PERMISSION_GRANTED',
        {
          reason: 'required permissions are satisfied',
          detail: {
            policy: 'required-permissions',
            requiredPermissions: required,
            permissionPolicyVersion: projection.policyVersion,
          },
        },
        'connector.authorize',
      );
    }

    if (dryRunRequest === true) {
      // The caller asked for a simulation; an unsupported manifest fails
      // closed — executing for real would violate the caller's intent. This
      // branches BEFORE the approval gate on the documented no-side-effect
      // contract of dryRunExecute: there is no side effect to approve, no
      // budget to spend, and no replay store to poison. The pre-execute
      // gates above still applied.
      const simulate = config.dryRunExecute;
      if (!manifest.dryRun || !simulate) {
        deny(requestContext, 'dry-run', 'connector does not support dry-run', {
          code: 'DRY_RUN_UNSUPPORTED',
        });
      }
      try {
        const result = await simulate(typedInput, context, runtime);
        return finishAllowed(requestContext, validateOutput(result), {
          dryRun: true,
        });
      } catch (error) {
        if (isInstanceOf(error, OutputValidationFailure)) {
          recordOutputValidationError(requestContext, { dryRun: true });
          if (directInvocation) {
            directInvocation.validationPhase = 'output';
          }
          if (error.kind === 'exception') throw error.cause;
          return prevalidatedIssues<TOutput>(error.issues);
        }
        recordExecuteError(requestContext, error, { dryRun: true });
        throw error;
      }
    }

    // The grant is the only approval token, on every path. Mastra's native
    // requireApproval (compiled below) pauses agent runs for a decision and
    // an unapproved resume never reaches execute — but the approved outcome
    // is not observable here (the runtime strips the pure {approved} resume
    // before invoking the tool), and an agent-shaped context can be
    // forwarded into nested or direct calls. So context.agent is no proof
    // of approval and does not bypass this gate: whatever approves the call
    // must mint the grant into the requestContext the resumed call runs
    // under.
    if (needsApproval) {
      const grant = grantForExecution(context, id, toolCallId, isolationScope);
      if (!grant) {
        deny(
          requestContext,
          'write-permissions',
          'approval required and no matching structured grant was found',
          { code: 'APPROVAL_GRANT_MISSING' },
        );
      }
      record(
        requestContext,
        'allowed',
        'APPROVAL_GRANTED',
        {
          reason: 'structured approval grant matched',
          detail: {
            policy: 'write-permissions',
            grantScope: grant.scope,
            workflowId: grant.workflowId,
            runId: grant.runId,
            ...(grant.scope === 'run'
              ? {}
              : {
                  stepPath: [...grant.suspension.stepPath],
                  suspendedAt: grant.suspension.suspendedAt,
                  resumeCount: grant.suspension.resumeCount,
                }),
            ...(grant.scope === 'tool-call'
              ? { toolCallId: grant.toolCallId }
              : {}),
          },
        },
        'connector.approval',
      );
    }

    if (manifest.idempotencyKey && store) {
      const key = requestContext?.get(IDEMPOTENCY_KEY_CONTEXT_KEY);
      if (typeof key !== 'string' || key === '') {
        deny(
          requestContext,
          'idempotency',
          `manifest requires an idempotency key; set requestContext '${IDEMPOTENCY_KEY_CONTEXT_KEY}'`,
          { code: 'IDEMPOTENCY_KEY_MISSING' },
        );
      }
      // Replay-cache key segments by isolation scope: metamind's canonical
      // key is CROSS-RUN business identity ("never email this lead twice"),
      // which two tenants can legitimately share — without the scope segment
      // tenant B's send would replay tenant A's cached result object
      // (confidentiality AND availability). No scope => the unscoped key.
      if (
        isolationScope !== undefined &&
        store instanceof InMemoryIdempotencyStore
      ) {
        warnOnceForInMemoryStore(
          store,
          `breakwater: connector '${id}' uses InMemoryIdempotencyStore under isolation scope '${isolationScope}' — replay protection becomes per-isolate, not per-tenant; use D1IdempotencyStore on DO-per-run hosts.`,
        );
      }
      const identity = {
        connectorId: id,
        idempotencyKey: key,
        isolationScope,
      };
      const legacyKey = legacyIdempotencyStorageKey(identity);
      const storageKey = idempotencyStorageKey(identity);
      const ambiguousLegacyKey = isAmbiguousLegacyIdempotencyIdentity(identity);
      try {
        return await keyedFlow(requestContext, storageKey, key, async () => {
          let legacy: IdempotencyInspection;
          let inspectionOperation: 'get' | 'inspect' = 'get';
          try {
            if (isInspectableStore(store)) {
              inspectionOperation = 'inspect';
              legacy = await store.inspect(legacyKey);
            } else {
              const legacyRecord = await store.get(legacyKey);
              legacy = legacyRecord
                ? { state: 'replay', record: legacyRecord }
                : { state: 'absent' };
            }
          } catch (error) {
            throw markAudited(
              recordStoreError(requestContext, inspectionOperation, error, key),
            );
          }
          if (legacy.state !== 'absent') {
            if (ambiguousLegacyKey) {
              deny(
                requestContext,
                'idempotency-key-migration',
                'an ambiguous legacy idempotency record exists for this tuple; map it externally to exactly one v2 identity before retrying',
                { code: 'IDEMPOTENCY_LEGACY_AMBIGUOUS' },
              );
            }
            if (legacy.state === 'replay') {
              return {
                kind: 'replay',
                result: legacy.record.result as TOutput,
                validated: false,
              };
            }
            deny(
              requestContext,
              'idempotency',
              'a legacy execution for this key is in progress; retry to replay its result',
              { code: 'IDEMPOTENCY_CONFLICT' },
            );
          }
          if (readKeyMigration() !== 'legacy-writers-drained') {
            deny(
              requestContext,
              'idempotency-key-migration',
              `the legacy key is absent but v2 execution is disabled until policies.idempotencyKeyMigration acknowledges that every legacy writer sharing this store has been stopped and drained`,
              { code: 'IDEMPOTENCY_MIGRATION_REQUIRED' },
            );
          }

          if (isAtomicStore(store)) {
            // Atomic claim — exactly one isolate wins a key.
            let reservation: IdempotencyReservation;
            try {
              reservation = await store.reserve(storageKey);
            } catch (error) {
              // Fail closed: nothing has executed yet, so failing the call is
              // safe and preserves replay protection for the retry. Marked
              // audited: joined twins rethrow it via joinInflight, and
              // recordExecuteError must not re-record it as 'execute threw'.
              throw markAudited(
                recordStoreError(requestContext, 'reserve', error, key),
              );
            }
            if (reservation.state === 'replay') {
              return {
                kind: 'replay',
                result: reservation.record.result as TOutput,
                validated: true,
              };
            }
            if (reservation.state === 'pending') {
              // A promise cannot be shared across isolates, so deny — the
              // retry replays the winner's stored result.
              deny(
                requestContext,
                'idempotency',
                'another execution for this key is in progress; retry to replay its result',
                { code: 'IDEMPOTENCY_CONFLICT' },
              );
            }
            if (reservation.tookOver) {
              // D2: a dedicated signal, separate from this call's own outcome
              // record below — the previous holder may only have been slow,
              // not dead, if pendingTtlMs was set too low relative to the real
              // execute duration. A connector sizes the store's TTL above its
              // execute duration.
              record(requestContext, 'allowed', 'IDEMPOTENCY_TAKEOVER', {
                reason:
                  'stale-pending idempotency reservation taken over; the previous holder may still be executing',
                detail: { idempotencyKey: key, tookOver: true },
              });
            }
            // The reservation lease — put()/release() CAS on it so this holder
            // can only finalize or drop the row it still owns (audit D2).
            // Captured as a const OUTSIDE the attempt closure: narrowing on the
            // `let reservation` does not persist into the closure body.
            const { token } = reservation;
            // Reserved: consume the rate budget, execute, validate, then
            // put() finalizes the record. A failure before execute completes
            // releases the reservation. Any validation-stage failure keeps
            // it pending because the side effect may already have happened.
            // The consume stays INSIDE the attempt so denied calls, replays,
            // and joins never spend budget.
            const attempt = (async () => {
              let executeStarted = false;
              try {
                await consumeRateLimit(requestContext, isolationScope);
                executeStarted = true;
                const result = await config.execute(
                  typedInput,
                  context,
                  runtime,
                );
                const validatedResult = validateOutput(result);
                try {
                  await store.put(
                    storageKey,
                    { result: validatedResult },
                    token,
                  );
                } catch (error) {
                  // Returning the completed result avoids a retry that repeats
                  // its side effect. The pending reservation prevents immediate
                  // duplicate execution while replay persistence is unavailable.
                  recordStoreError(requestContext, 'put', error, key);
                }
                return validatedResult;
              } catch (error) {
                // Validation happens after the connector may already have
                // completed its side effect, so keep the reservation pending
                // instead of making an immediate retry duplicate it. An
                // execute cut by an abort signal may equally have taken effect
                // before the signal reached its request.
                const cutByAbort =
                  executeStarted && context.abortSignal?.aborted === true;
                if (
                  !isInstanceOf(error, OutputValidationFailure) &&
                  !cutByAbort
                ) {
                  try {
                    await store.release(storageKey, token);
                  } catch (releaseError) {
                    // Best effort.
                    recordStoreError(
                      requestContext,
                      'release',
                      releaseError,
                      key,
                    );
                  }
                }
                throw error;
              }
            })();
            return { kind: 'attempt', attempt };
          }
          // Non-atomic get/put store: same-isolate protection only (join → get
          // → attempt).
          let cached: IdempotencyRecord | undefined;
          try {
            cached = await store.get(storageKey);
          } catch (error) {
            // Fail closed: nothing has executed yet, so failing the call is
            // safe and preserves replay protection for the retry. Marked
            // audited so joined twins do not re-record it (see reserve probe).
            throw markAudited(
              recordStoreError(requestContext, 'get', error, key),
            );
          }
          if (cached) {
            return {
              kind: 'replay',
              result: cached.result as TOutput,
              validated: true,
            };
          }
          const attempt = (async () => {
            // Consume inside the attempt — see the reserve-probe note above.
            await consumeRateLimit(requestContext, isolationScope);
            const result = await config.execute(typedInput, context, runtime);
            const validatedResult = validateOutput(result);
            // Only successful results are replayable — a thrown execute must
            // stay retryable under the same key.
            try {
              await store.put(storageKey, { result: validatedResult });
            } catch (error) {
              // The side effect already succeeded; failing the call now would
              // invite a retry that re-executes it — the exact duplication this
              // store exists to prevent. Deliver the result and surface the
              // degraded replay protection in the audit log.
              recordStoreError(requestContext, 'put', error, key);
            }
            return validatedResult;
          })();
          return { kind: 'attempt', attempt };
        });
      } catch (error) {
        if (isInstanceOf(error, OutputValidationFailure)) {
          recordOutputValidationError(requestContext, {
            idempotencyKey: key,
          });
          if (directInvocation) {
            directInvocation.validationPhase = 'output';
          }
          if (error.kind === 'exception') throw error.cause;
          return prevalidatedIssues<TOutput>(error.issues);
        }
        throw error;
      }
    }

    await consumeRateLimit(requestContext, isolationScope);
    try {
      const result = await config.execute(typedInput, context, runtime);
      return finishAllowed(requestContext, validateOutput(result));
    } catch (error) {
      if (isInstanceOf(error, OutputValidationFailure)) {
        recordOutputValidationError(requestContext);
        if (directInvocation) {
          directInvocation.validationPhase = 'output';
        }
        if (error.kind === 'exception') throw error.cause;
        return prevalidatedIssues<TOutput>(error.issues);
      }
      recordExecuteError(requestContext, error);
      throw error;
    }
  }

  // createTool's generics key off concrete schema types; abstracting over
  // PublicSchema<TInput> degrades its inference, so pin the honest public
  // shape explicitly.
  const toolOutputSchema =
    outputStandard === undefined || outputValidate === undefined
      ? undefined
      : {
          '~standard': {
            version: 1 as const,
            vendor: 'breakwater',
            jsonSchema: outputStandard.jsonSchema,
            validate(...args: Parameters<NonNullable<typeof outputValidate>>) {
              const [value] = args;
              if (isPrevalidatedOutput<TOutput>(value)) {
                return value[PREVALIDATED_OUTPUT];
              }
              return Reflect.apply(outputValidate, outputStandard, args);
            },
          },
        };

  const tool = createTool({
    id,
    description: config.description,
    inputSchema: toolInputSchema,
    outputSchema: toolOutputSchema,
    // Compiled as a per-call predicate: Mastra resolves approval BEFORE
    // execute, so a static `true` would pause an agent's dry-run request
    // that the wrapper's dry-run branch never lets reach a side effect.
    // ctx is the plain-object view
    // of requestContext on the standard agent path; runtime paths that
    // omit ctx fall back to requiring approval — fail closed.
    requireApproval: needsApproval
      ? (
          _input: unknown,
          ctx?: { requestContext?: Record<string, unknown> },
        ): boolean => ctx?.requestContext?.[DRY_RUN_CONTEXT_KEY] !== true
      : undefined,
    // Truthful MCP annotations compiled from the manifest — descriptive
    // metadata for MCP clients; enforcement stays in the wrapper above.
    mcp: {
      annotations: {
        readOnlyHint: manifest.sideEffect === 'read',
        destructiveHint: manifest.sideEffect === 'destructive',
        idempotentHint:
          manifest.sideEffect === 'idempotent' ||
          manifest.idempotencyKey === true,
        openWorldHint: egress.length > 0,
      },
    },
    execute: (async (
      inputData: unknown,
      executionContext: ToolExecutionContext,
    ) => {
      const result = await gatedExecute(inputData, executionContext);
      if (outputValidator === undefined) return result;
      return isPrevalidatedOutput<TOutput>(result)
        ? result
        : prevalidatedValue(result);
    }) as never,
  }) as unknown as Tool<TInput, TOutput>;

  if (typeof tool.execute !== 'function') {
    throw new TypeError(
      `connector ${id}: Mastra did not create the required execution boundary`,
    );
  }
  const connector = tool as Connector<TInput, TOutput>;

  registerConnectorInventory(connector, manifest, {
    id,
    egressEnforcement,
    requiresApproval: needsApproval,
    hasIdempotencyStore: manifest.idempotencyKey === true && Boolean(store),
    hasExternalAuditSink:
      isInstanceOf(audit, AuditLogger) &&
      AuditLogger.prototype.hasExternalSink.call(audit),
    requiresIsolationScope,
    ...(manifest.idempotencyKey && isInstanceOf(store, D1IdempotencyStore)
      ? { knownDurableIdempotency: true as const }
      : {}),
  });
  registerConnectorInvocation(connector);
  if (manifest.idempotencyKey && store) {
    idempotencyMigrations.set(connector, {
      async inspect(identity) {
        assertLegacyMigrationIdentity(identity);
        if (!isInspectableStore(store)) {
          throw new TypeError(
            `connector ${id}: legacy idempotency inspection requires an inspectable store`,
          );
        }
        return store.inspect(
          legacyIdempotencyStorageKey({
            connectorId: id,
            ...identity,
          }),
        );
      },
      async migrate(request) {
        assertLegacyMigrationIdentity(request);
        if (
          !isAmbiguousLegacyIdempotencyIdentity(request) ||
          readKeyMigration() !== 'legacy-writers-drained'
        ) {
          throw new TypeError(
            `connector ${id}: ambiguous legacy idempotency migration requires a scoped or colon-bearing key and idempotencyKeyMigration 'legacy-writers-drained'`,
          );
        }
        if (!isAtomicLegacyIdempotencyMigrator(store)) {
          throw new TypeError(
            `connector ${id}: supported legacy idempotency migration requires D1IdempotencyStore with transactional batch() support`,
          );
        }
        const expectedRecord = { result: request.expectedRecord.result };
        let targetResult: TOutput;
        try {
          targetResult = validateOutput(expectedRecord.result as TOutput);
        } catch (error) {
          if (isInstanceOf(error, OutputValidationFailure)) {
            if (error.kind === 'issues') {
              return { state: 'output-invalid', issues: error.issues };
            }
            throw error.cause;
          }
          throw error;
        }
        const identity = { connectorId: id, ...request };
        return store[ATOMIC_LEGACY_IDEMPOTENCY_MIGRATION]({
          sourceKey: legacyIdempotencyStorageKey(identity),
          targetKey: idempotencyStorageKey(identity),
          expectedRecord,
          targetRecord: { result: targetResult },
        });
      },
    });
  }
  return connector;
}

const CONNECTOR_INVOCATION_OPTION_KEYS = {
  requestContext: true,
  abortSignal: true,
  observe: true,
  toolCallId: true,
} satisfies Record<keyof ConnectorInvocationOptions, true>;

/**
 * Invoke a Breakwater connector outside a Mastra agent loop while retaining
 * Mastra schema validation and every compiled Breakwater gate.
 */
export async function invokeConnector<TInput, TOutput>(
  connector: Connector<TInput, TOutput>,
  input: TInput,
  options: ConnectorInvocationOptions = {},
): Promise<TOutput> {
  if (
    (typeof connector !== 'object' && typeof connector !== 'function') ||
    connector === null ||
    connectorManifest(connector) === undefined
  ) {
    throw new ConnectorInvocationError(
      undefined,
      'CONNECTOR_UNREGISTERED',
      'invokeConnector requires a connector created by createConnector()',
    );
  }
  const invocation = connectorInvocationBoundary(connector);
  if (
    !invocation ||
    !isConnectorInvocationBoundaryCurrent(connector, invocation)
  ) {
    throw new ConnectorInvocationError(
      invocation?.id,
      'CONNECTOR_BOUNDARY_MODIFIED',
      'invokeConnector refuses a connector whose execution boundary was modified after construction',
    );
  }
  // A misspelled requestContext would run without it, and the absent dry-run
  // request then runs the real side effect.
  if (
    typeof options !== 'object' ||
    options === null ||
    Array.isArray(options)
  ) {
    throw new ConnectorInvocationError(
      invocation.id,
      'CONNECTOR_INVOCATION_OPTIONS_INVALID',
      `invokeConnector options must be an object (got ${Array.isArray(options) ? 'an array' : describeEntry(options)})`,
    );
  }
  const unknownOption = unknownFieldOf(
    options,
    CONNECTOR_INVOCATION_OPTION_KEYS,
  );
  if (unknownOption !== undefined) {
    throw new ConnectorInvocationError(
      invocation.id,
      'CONNECTOR_INVOCATION_OPTIONS_INVALID',
      `invokeConnector options has unknown field ${JSON.stringify(unknownOption)} (valid fields: ${Object.keys(CONNECTOR_INVOCATION_OPTION_KEYS).join(', ')})`,
    );
  }
  const requestContext: unknown = options.requestContext;
  if (
    requestContext !== undefined &&
    !(requestContext instanceof RequestContext)
  ) {
    throw new ConnectorInvocationError(
      invocation.id,
      'CONNECTOR_INVOCATION_OPTIONS_INVALID',
      `invokeConnector requestContext must be a RequestContext when provided (got ${describeEntry(requestContext)})`,
    );
  }
  const toolCallId = options.toolCallId;
  if (toolCallId !== undefined && !nonEmptyString(toolCallId)) {
    throw new ConnectorInvocationError(
      invocation.id,
      'CONNECTOR_INVOCATION_OPTIONS_INVALID',
      'invokeConnector toolCallId must be a non-empty string when provided',
    );
  }

  const state: DirectInvocationState = {
    entered: false,
    ...(toolCallId === undefined ? {} : { toolCallId }),
  };
  const context: DirectInvocationContext = {
    requestContext: requestContext ?? new RequestContext(),
    abortSignal: options.abortSignal,
    observe: options.observe ?? noopObserve,
    [DIRECT_INVOCATION_STATE]: state,
  };
  let result: Awaited<ReturnType<typeof invocation.execute>>;
  try {
    result = await Reflect.apply(invocation.execute, connector, [
      input,
      context,
    ]);
  } catch (error) {
    if (state.validationPhase === 'output') {
      throw new ConnectorValidationError(invocation.id, 'output');
    }
    if (!state.entered) {
      throw new ConnectorValidationError(invocation.id, 'input');
    }
    throw error;
  }
  if (state.validationPhase === 'output') {
    throw new ConnectorValidationError(invocation.id, 'output');
  }
  if (!state.entered && isValidationError(result)) {
    throw new ConnectorValidationError(invocation.id, 'input');
  }
  if (!state.entered) {
    throw new ConnectorInvocationError(
      invocation.id,
      'CONNECTOR_BOUNDARY_UNVERIFIABLE',
      'invokeConnector could not verify the connector enforcement boundary',
    );
  }
  return result as TOutput;
}

export type {
  ConnectorDecisionCode,
  ConnectorDecisionDetails,
  ConnectorDenialCode,
  ConnectorDenialMetadata,
  ConnectorInvocationCode,
  ConnectorPolicyName,
  ConnectorStoreName,
  ConnectorStoreOperation,
} from '../connector-decision.js';
export {
  CONNECTOR_DECISIONS,
  ConnectorEvaluatorError,
  ConnectorInvocationError,
  ConnectorPolicyError,
  ConnectorStoreError,
  ConnectorValidationError,
  connectorDecisionRetryable,
  isConnectorDecisionCode,
} from '../connector-decision.js';

export type {
  D1IdempotencyStoreOptions,
  IdempotencyBatchDatabase,
  IdempotencyBatchResult,
  IdempotencyDatabase,
  IdempotencyStatement,
} from './d1-idempotency-store.js';
export type {
  D1RateLimitStoreOptions,
  RateLimitBatchResult,
  RateLimitDatabase,
  RateLimitStatement,
} from './d1-rate-limit-store.js';
export { D1RateLimitStore } from './d1-rate-limit-store.js';
export { D1IdempotencyStore };
export const assertConnectorConformance: <TInput, TOutput>(
  factory: ConnectorConformanceFactory<TInput, TOutput>,
  options: ConnectorConformanceOptions<TInput>,
) => Promise<ConnectorConformanceReport> = createConformanceAssertion({
  connectorManifest,
  connectorEgressPosture,
  invokeConnector,
});
export type {
  ConnectorConformanceCase,
  ConnectorConformanceCaseResult,
  ConnectorConformanceEntryPoint,
  ConnectorConformanceEscape,
  ConnectorConformanceFactory,
  ConnectorConformanceFinding,
  ConnectorConformanceFindingCode,
  ConnectorConformanceOptions,
  ConnectorConformanceReport,
  ConnectorConformanceRequest,
  ConnectorConformanceResponse,
  ConnectorConformanceRuntime,
} from './egress-conformance.js';
export { ConnectorConformanceError } from './egress-conformance.js';
export type {
  EgressCompletionRecord,
  EgressDecisionRecord,
  EgressDenial,
  EgressFetchBase,
  EgressFetchOptions,
  EgressGuardedFetch,
  EgressGuardMetadata,
  EgressHopRecord,
  EgressRequestInit,
  EgressResponse,
  EgressResponseHeaders,
  EgressTerminalReason,
} from './egress-fetch.js';
// Fetch-level egress enforcement, usable standalone.
export {
  EgressDeniedError,
  EgressGuardError,
  egressFetch,
} from './egress-fetch.js';
export type {
  ConnectorInventoryRow,
  ConnectorPostureFinding,
  ConnectorPostureReport,
} from './inventory.js';
export {
  connectorEgressPosture,
  connectorInventory,
  connectorManifest,
  connectorPolicyDrift,
  validateConnectorPosture,
} from './inventory.js';
export type {
  SingleTenantAuditPosture,
  SingleTenantConnectorPolicies,
  SingleTenantConnectorPoliciesOptions,
  SingleTenantDurableStores,
  SingleTenantPermissionPosture,
} from './single-tenant-preset.js';
export { singleTenantConnectorPolicies } from './single-tenant-preset.js';
