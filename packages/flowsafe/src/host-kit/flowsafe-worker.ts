// SPDX-License-Identifier: Apache-2.0

import { drainHumanNotifications } from '../approval-api/human-notifications.js';
import type {
  ActorContext,
  ActorResolver,
  ApprovalAuditEvent,
  ApprovalDatabase,
  ApprovalNotificationSink,
  ApprovalRole,
  ApprovalService,
  ApprovalStore,
  ApprovalStreamSink,
  HumanNotificationDeliver,
  SelfDecisionPolicy,
} from '../approval-api/index.js';
import {
  APPROVAL_ROLES,
  createActorResolver,
  createApprovalRouter,
  createPrincipalActorContext,
  createResourceOwnershipSchema,
  DECIDER_ROLES,
  principalActor,
  RESOURCE_OWNERSHIP_TABLE,
  selfDecisionExempts,
  trustAutomationPrincipal,
} from '../approval-api/index.js';
import type { ExecutionPrincipal } from '../approval-api/principal.js';
import {
  type AuditProxyNamespaceLike,
  type AuditQueue,
  createAuditProxyDurableObjectBinding,
  createAuditProxyQueue,
  type InfrastructureAuditEnvelope,
} from '../audit-export/index.js';
import { ChildRunRefusedError } from '../do-runner/child-runs.js';
import { parseRunRetentionCursor } from '../do-runner/d1-storage.js';
import {
  credentialsMatch,
  isDatabaseBinding,
} from '../do-runner/deployment-identity.js';
import { isRefusalStatus, refusalBody } from '../do-runner/do-status-error.js';
import type {
  BeforeStartChild,
  DurableObjectRunLifecycleHooks,
  WorkflowVersion,
} from '../do-runner/durable-object.js';
import {
  assertMutationEpoch,
  InvalidMutationEpochError,
  normalizeMutationEpoch,
} from '../do-runner/execution-admission.js';
import type {
  DeploymentIdentityDatabase,
  ExecutionFenceStore,
  PurgeExpiredBackgroundTasksResult,
  RunArtifactPurger,
  RunDeadlineCursor,
  RunRetentionCursor,
  SnapshotDatabase,
  StartIdempotencyStore,
  UnreadableRunDeadlineCursor,
} from '../do-runner/index.js';
import {
  admitsDrainableExecution,
  assertExecutionFenceState,
  BOUND_RESERVATION_SETTLEMENT_AGE_MS,
  countUnreadableExpiredRunDeadlines,
  DEPLOYMENT_IDENTITY_HEADER,
  DeploymentIdentityError,
  DeploymentInventory,
  DoStatusError,
  deploymentIdentityHeaders,
  ExecutionFencedError,
  ensureDeploymentIdentityBindings,
  executionFenceFor,
  executionFenceReadingPayload,
  InvalidInventoryRequestError,
  isExecutionFenceRefusal,
  isInventoryCategory,
  purgeAbandonedStartReservations,
  purgeExpiredBackgroundTasks,
  purgeExpiredNotifications,
  purgeExpiredScheduleTriggers,
  purgeExpiredThreadState,
  purgeExpiredThreads,
  purgeExpiredWorkflowRuns,
  START_IDEMPOTENCY_TABLE,
  startIdempotencyFor,
  sweepExpiredRunDeadlines,
  UNBOUND_RESERVATION_EXPIRY_MS,
  verifyDurableObjectDeploymentIdentity,
  verifyDurableObjectDeploymentRequest,
} from '../do-runner/index.js';
import { isPathSafeId } from '../do-runner/path-safe-id.js';
import {
  type AuthorizeAnswer,
  getQuestionForNotification,
} from '../do-runner/questions.js';
import type { BoundReservationSettlementCursor } from '../do-runner/start-idempotency.js';
import { validateTablePrefix } from '../do-runner/table-prefix.js';
import { readBoundedBody } from '../http-body.js';
import {
  abandonApprovalsForRun,
  type ResumeRunFn,
  reconcileApprovalsForSummaryAndEndedSuspension,
} from './approval-bridge.js';
import { bearerActorAuthenticator } from './bearer-auth.js';
import {
  createDoRunTopology,
  type DoRunRemoteStepTopology,
  type DoRunTopology,
  type RunnerNamespaceLike,
} from './do-run-topology.js';
import {
  numberVar,
  optionalNumberVar,
  selfDecisionPolicyVar,
} from './env-vars.js';
import {
  approvalStoreFactoryFor,
  buildHostApprovalService,
  hostAuditSink,
  hostErrorText,
  type MaintenanceOutcome,
  maintenancePrincipal,
  reconcileApprovalsOnStatusDetached,
  runApprovalRetentionPurge,
  runSlaSweepMaintenance,
} from './host-approval-service.js';
import { createHubTopology, type HubNamespaceLike } from './hub-topology.js';
import {
  MAINTENANCE_RECEIPT_HEADER,
  type MaintenanceCapabilityClaims,
  type MaintenanceCapabilityJwk,
  type MaintenanceCapabilityOperation,
  mintMaintenanceReceipt,
  verifyAsymmetricMaintenanceCapability,
  verifyMaintenanceCapability,
} from './maintenance-capability.js';
import { RunRouteError } from './run-route-error.js';
import {
  assertRunStartRole,
  assertWorkflowStartAccess,
  createRunRouter,
  type RunRequesterResolver,
  type RunResumeAction,
} from './run-router.js';
import {
  type StateEgressBinding,
  type StateEgressEnv,
  validateStateEgressEnv,
} from './state-egress.js';
import { createStreamRouter } from './stream-router.js';
import type { TokenVerifier } from './verifier.js';
import type { WorkflowMeta } from './workflow-meta.js';

/** The ExecutionContext subset the composer needs (structural, like the rest of host-kit). */
export interface FlowsafeWorkerContext {
  waitUntil(promise: Promise<unknown>): void;
}

/** Fixed instance name used by every deployment maintenance namespace. */
export const MAINTENANCE_INSTANCE_NAME = 'deployment-maintenance';

export async function ensureRemoteStepNotificationRecoveryDuty(
  env: FlowsafeWorkerEnv,
): Promise<void> {
  const id = env.MAINTENANCE.idFromName(MAINTENANCE_INSTANCE_NAME);
  const response = await env.MAINTENANCE.get(id).fetch(
    'http://maintenance/ensure',
    {
      method: 'POST',
      headers: deploymentIdentityHeaders(env.DEPLOYMENT_IDENTITY_SECRET),
    },
  );
  if (!response.ok)
    throw new Error('remote step notification recovery duty is unavailable');
  let value: unknown;
  try {
    value = await response.json();
  } catch {
    throw new Error('remote step notification recovery duty is unreadable');
  }
  const health =
    value !== null && typeof value === 'object'
      ? (value as Record<string, unknown>)
      : undefined;
  const next = validTime(health?.nextRemoteStepRecoveryAt);
  const alarmAt = validTime(health?.alarmAt);
  if (
    next === undefined ||
    alarmAt === undefined ||
    alarmAt > Math.max(Date.now(), next)
  )
    throw new Error('remote step notification recovery duty is not armed');
}

export interface MaintenanceStubLike {
  fetch(
    url: string,
    init?: { method?: string; headers?: Record<string, string> },
  ): Promise<Response>;
}

export interface MaintenanceNamespaceLike<Id = unknown> {
  idFromName(name: string): Id;
  get(id: Id): MaintenanceStubLike;
}

export interface MaintenanceHealth {
  nextDeadlineAt?: number;
  nextSweepAt: number;
  nextPurgeAt: number;
  nextTickAt?: number;
  nextNotificationAt?: number;
  nextHumanNotificationAt?: number;
  nextRemoteStepRecoveryAt?: number;
  nextRemoteStepExpiryAt?: number;
  lastSweepAt?: number;
  lastPurgeAt?: number;
  lastTickAt?: number;
  lastNotificationAt?: number;
  lastHumanNotificationAt?: number;
  lastRemoteStepRecoveryAt?: number;
  lastRemoteStepExpiryAt?: number;
  lastDeadlineAt?: number;
  lastSweepAttemptAt?: number;
  lastPurgeAttemptAt?: number;
  lastTickAttemptAt?: number;
  lastNotificationAttemptAt?: number;
  lastHumanNotificationAttemptAt?: number;
  lastRemoteStepRecoveryAttemptAt?: number;
  lastRemoteStepExpiryAttemptAt?: number;
  lastDeadlineAttemptAt?: number;
  lastSweepError?: string;
  lastPurgeError?: string;
  lastTickError?: string;
  lastNotificationError?: string;
  lastHumanNotificationError?: string;
  lastRemoteStepRecoveryError?: string;
  lastRemoteStepExpiryError?: string;
  lastDeadlineError?: string;
}

type InitializedMaintenanceHealth = MaintenanceHealth & {
  nextDeadlineAt: number;
  nextSweepAt: number;
  nextPurgeAt: number;
};

export interface MaintenanceStorage {
  get<T = unknown>(key: string): Promise<T | undefined>;
  getAlarm(): Promise<number | null>;
  setAlarm(scheduledTime: number | Date): Promise<void>;
  transaction<T>(
    closure: (transaction: MaintenanceStorageTransaction) => Promise<T>,
  ): Promise<T>;
}

export interface MaintenanceStorageTransaction {
  get<T = unknown>(key: string): Promise<T | undefined>;
  put<T>(key: string, value: T): Promise<void>;
  setAlarm(scheduledTime: number | Date): Promise<void>;
}

export interface MaintenanceDurableObjectState {
  readonly id: { readonly name?: string };
  readonly storage: MaintenanceStorage;
}

/**
 * The env bindings the composed Worker reads. A host's own Env extends this
 * (its workers-typed D1Database/DurableObjectNamespace/Queue bindings satisfy
 * these structural subsets) and adds whatever its hooks need.
 */
export interface FlowsafeWorkerEnv {
  /** D1: the approval store AND the Mastra snapshot table live here. */
  DB: ApprovalDatabase & SnapshotDatabase & DeploymentIdentityDatabase;
  /** Provisioning-stamped deployment tag; must match the D1 sentinel. */
  DEPLOYMENT_TENANT: string;
  /** Optional fleet release identity returned only by authenticated maintenance routes. */
  FLEET_SPEC_DIGEST?: string;
  /** Fleet-controlled marker: maintenance routes relay one-shot capabilities. */
  FLEET_MAINTENANCE_CAPABILITIES?: 'required';
  /** Fleet Ed25519 public JWK used before external maintenance execution. */
  FLEET_MAINTENANCE_CAPABILITY_PUBLIC_KEY?: string;
  /** Fleet-controlled marker: audit export must use the trusted state proxy. */
  FLEET_AUDIT_PROXY?: 'required';
  /** Fleet-controlled marker: this private Worker terminates audit proxy calls. */
  FLEET_AUDIT_PROXY_INGRESS?: 'required';
  /** Fleet-controlled environment attribution for trusted state. */
  FLEET_ENVIRONMENT?: string;
  /** Fleet-controlled logical release-family name for trusted audit attribution. */
  FLEET_DEPLOYMENT_SCRIPT?: string;
  /** Fleet resource group stamped onto trusted state. */
  FLEET_RESOURCE_GROUP?: string;
  FLEET_RESOURCE_ROLE?: 'platform-state' | 'platform-catalog';
  /** Per-deployment Worker-to-Durable-Object credential. */
  DEPLOYMENT_IDENTITY_SECRET: string;
  /** The runner DO namespace createDoRunTopology drives. */
  RUNNER: RunnerNamespaceLike;
  /** Fixed-name singleton that owns deployment maintenance alarms. */
  MAINTENANCE: MaintenanceNamespaceLike;
  /**
   * Optional deployment hub Durable Object namespace for live streaming.
   * Present together with STREAM_TICKET_SECRET => the composer mounts the stream
   * stage and fans approval mutations out to the deployment hub; either absent =>
   * streaming stays unmounted and the client remains poll-only.
   */
  HUB?: HubNamespaceLike;
  /** Dedicated stream-ticket signing secret. Absent means no streaming. */
  STREAM_TICKET_SECRET?: string;
  /** Default SLA seconds for new approvals (var; default 14400 = 4h). */
  APPROVAL_SLA_SECONDS?: string;
  /**
   * Separation-of-duties exemption (var). Unset or a `false` spelling = SoD on
   * (default); `true` = every decider may self-decide; a comma-separated role
   * list (e.g. `admin` or `admin,reviewer`) = only those roles. Any invalid
   * value falls back to OFF (fail closed).
   */
  APPROVAL_ALLOW_SELF_DECISION?: string;
  /** Maintenance purges terminal run snapshots older than this (default 30 days). */
  RUN_RETENTION_DAYS?: string;
  /**
   * How long a spent idempotency key stays answerable after its run settled —
   * the key-validity horizon (var; defaults to RUN_RETENTION_DAYS, and is
   * floored at it).
   *
   * Set this ABOVE run retention when callers may retry a start later than this
   * deployment keeps run summaries: until the horizon elapses such a retry is
   * told ALREADY_SETTLED, and after it the same key reads as brand new and
   * starts a second run.
   */
  START_IDEMPOTENCY_RETENTION_DAYS?: string;
  /** Maintenance purges DECIDED approval records older than this (default 30 days). */
  APPROVAL_RETENTION_DAYS?: string;
  /**
   * Agent-memory thread TTL in days (docs/agent-memory-isolation.md#thread-retention):
   * the purge duty deletes threads untouched for longer than this, with their
   * messages. UNSET, EMPTY, or INVALID => the duty does not run and no thread
   * ever expires — the opt-in default, because a thread is a conversation a host
   * means to keep, not a terminal run snapshot that is finished by definition.
   * There is no safe number to pick on an operator's behalf here, so anything
   * short of a number the operator actually named is answered by NOT deleting
   * (a config-error line marks the invalid case). Unlike RUN_RETENTION_DAYS this
   * var decides whether an irreversible delete happens at all, so it does not
   * take numberVar's fallback — see optionalNumberVar in env-vars.ts.
   */
  THREAD_RETENTION_DAYS?: string;
  /**
   * Agent-inbox TTL in days. The purge duty reaps terminal
   * `mastra_notifications` rows past this age (pending rows are never reaped —
   * one may await a future deliverAt). UNSET/EMPTY/INVALID => the duty does not
   * run and no notification ever expires (opt-in, like THREAD_RETENTION_DAYS —
   * a durable inbox is meant to be readable until the host says otherwise).
   */
  NOTIFICATION_RETENTION_DAYS?: string;
  /**
   * Thread-state TTL in days. The purge duty reaps
   * `mastra_thread_state` rows (state-signal lanes + goals) untouched for longer
   * than this. UNSET/EMPTY/INVALID => the duty does not run (opt-in; an active
   * goal bumps updatedAt so it never ages out).
   */
  THREAD_STATE_RETENTION_DAYS?: string;
  /**
   * Schedule-trigger history TTL in days. The purge duty reaps
   * `mastra_schedule_triggers` rows past this age by their `actualFireAt`.
   * UNSET/EMPTY/INVALID => the duty does not run (opt-in; a schedule's fire
   * history is inspectable until the host sets a window). Schedule rows are
   * standing config with no TTL; an authorized DELETE removes them, and
   * deployment decommissioning removes any that remain.
   */
  SCHEDULE_TRIGGER_RETENTION_DAYS?: string;
  /** Optional audit queue producer; delivery belongs to the control plane. */
  AUDIT_QUEUE?: AuditQueue<ApprovalAuditEvent | InfrastructureAuditEnvelope>;
  /** Remote trusted-state Durable Object namespace used by external releases. */
  AUDIT_PROXY?: AuditProxyNamespaceLike;
  /** Named StateEgress service binding, present only on trusted state. */
  OUTBOUND_PROXY?: StateEgressBinding;
  /** Dedicated trusted-state credential for the shared outbound entrypoint. */
  OUTBOUND_PROXY_CREDENTIAL?: string;
  OUTBOUND_TENANT_ID?: string;
  OUTBOUND_ENVIRONMENT?: string;
  OUTBOUND_RESOURCE_GROUP_ID?: string;
  OUTBOUND_STATE_SCRIPT_NAME?: string;
  OUTBOUND_ROUTE_HOSTNAME?: string;
  OUTBOUND_ACTIVATION_VERSION?: string;
  OUTBOUND_ACTIVATION_KIND?: string;
  OUTBOUND_DISPATCH_KEY?: string;
  OUTBOUND_POLICY_ID?: string;
  /** Dedicated control-plane credential for maintenance administration. */
  MAINTENANCE_ADMIN_SECRET?: string;
}

/**
 * Background-task TTL cleanup config, surfaced through
 * FlowsafeWorkerConfig. Mirrors core BackgroundTaskManager.cleanup's
 * two windows.
 */
export interface BackgroundTasksCleanupConfig {
  /** Completed rows past this age expire. Default 3_600_000 (1h). */
  completedTtlMs?: number;
  /** Failed / cancelled / timed_out rows past this age expire. Default 86_400_000 (24h). */
  failedTtlMs?: number;
}

/** Structurally typed to keep host-kit independent of the agent-host subpath. */
export type AgentRouter = (request: Request) => Promise<Response | null>;

export interface FlowsafeRunnerLifecycleConfig<Env extends FlowsafeWorkerEnv> {
  /**
   * System-principal id for bridge bookkeeping and alarm maintenance
   * attribution. Requester kind is persisted separately, so ids may overlap
   * across principal kinds.
   */
  systemPrincipalId: string;
  /**
   * Compose approval-driven resume handling, including agent-thread targets.
   * `fallback` checks that the step is still at the record's suspension; a
   * resume the composed function builds itself passes
   * `expectedSuspensionFor(record)` for that check.
   */
  buildResumeRun?: (fallback: ResumeRunFn, env: Env) => ResumeRunFn;
  /** Reviewer-facing notification transport used by the same service. */
  notify?: (env: Env) => ApprovalNotificationSink | undefined;
  /** Write and deliver durable human notification intents for approvals and questions. */
  humanNotifications?: { deliver: (env: Env) => HumanNotificationDeliver };
  /**
   * Required for a caller to answer a question through the runs router.
   * When `context.storedSubmission` is true, resolve the principal's current
   * role before authorizing the retained answer.
   */
  authorizeAnswer?: (env: Env) => AuthorizeAnswer;
  /** Prefix used by the runner's existing Mastra snapshot table. */
  storageTablePrefix?: string;
  /** The public workflow catalog used to authorize child starts. */
  workflows?: ReadonlyArray<WorkflowMeta>;
  /** Host policy immediately before a validated start reaches the run DO. */
  beforeStart?: (
    context: ActorContext,
    env: Env,
    workflowId: string,
    inputData: unknown,
    requestContext: Record<string, unknown> | undefined,
  ) => Promise<void>;
  beforeStartChild?: (env: Env) => BeforeStartChild;
  workflowVersion?: (env: Env) => WorkflowVersion;
}

export interface FlowsafeWorkerConfig<Env extends FlowsafeWorkerEnv>
  extends FlowsafeRunnerLifecycleConfig<Env> {
  /**
   * Trusted host epoch, captured before request authentication and storage waits.
   * Callbacks return a number or undefined synchronously; client headers cannot supply it.
   */
  mutationEpoch?: number | ((env: Env) => unknown);
  /** The catalog createRunRouter serves and gates (hosts pass their metas). */
  workflows: ReadonlyArray<WorkflowMeta>;
  /**
   * The identity seam: env -> TokenVerifier. Called once per fetch, so hosts
   * keep their own per-isolate memoization —
   * re-parsing a token map on every request is pure waste, but that is the
   * host's trade to make.
   */
  buildVerifier: (env: Env) => TokenVerifier;
  /**
   * Recurrence intervals for the singleton maintenance Durable Object. Every
   * duty receives its own alarm invocation; `tickIntervalMs` is required when
   * `scheduleTick` is configured and omitted otherwise, and
   * `notificationIntervalMs` likewise with `notificationTick`,
   * `humanNotificationIntervalMs` with `humanNotifications`,
   * `remoteStepRecoveryIntervalMs` with `remoteStepRecoveryTick`, and
   * `remoteStepExpiryIntervalMs` with `remoteStepExpiryTick`.
   */
  maintenance: {
    sweepIntervalMs: number;
    purgeIntervalMs: number;
    tickIntervalMs?: number;
    notificationIntervalMs?: number;
    humanNotificationIntervalMs?: number;
    remoteStepRecoveryIntervalMs?: number;
    remoteStepExpiryIntervalMs?: number;
    /** Deadline duty cadence. Defaults to sweepIntervalMs. */
    deadlineIntervalMs?: number;
    /** Maximum runs per deadline pass. Default 100. */
    deadlineLimit?: number;
  };
  /**
   * Deployment-specific routes tried AFTER /healthz and BEFORE the approval
   * and run routers (the showcase mounts its demo sign-in here). `kit` hands
   * over the request's already-built resolver and DO topology so a pre-route
   * can share them. Return null to fall through.
   */
  preRoutes?: (
    request: Request,
    env: Env,
    ctx: FlowsafeWorkerContext,
    kit: {
      resolve: ActorResolver;
      topology: DoRunRemoteStepTopology;
      authorizePrivateWorkflowDispatch: (
        request: Request,
      ) => Promise<Response | undefined>;
      contextForStoredWorkflowStart: (
        workflowId: string,
        runId: string,
      ) => Promise<ActorContext | undefined>;
      contextForStoredWorkflowInvocation: (
        journal: {
          deploymentId: string;
          tablePrefix: string;
          getWorkflow: (invocationId: string) => Promise<
            | {
                invocationId: string;
                deploymentId: string;
                tablePrefix: string;
                principal: ExecutionPrincipal;
              }
            | undefined
          >;
        },
        invocationId: string,
      ) => Promise<ActorContext | undefined>;
      contextForStoredInvocation: (
        journal: {
          deploymentId: string;
          tablePrefix: string;
          get: (invocationId: string) => Promise<
            | {
                invocationId: string;
                deploymentId: string;
                tablePrefix: string;
                principal: ExecutionPrincipal;
              }
            | undefined
          >;
        },
        invocationId: string,
      ) => Promise<ActorContext | undefined>;
    },
  ) => Promise<Response | null>;
  /** Derive the requester from host-authenticated identity in the current Worker environment. */
  resolveRunRequester?: (
    context: ActorContext,
    env: Env,
    request: Request,
    target: { readonly workflowId: string },
  ) => ReturnType<RunRequesterResolver>;
  /** Roles that may start with a resolved requester. Defaults to admin and operator. */
  runRequesterRoles?: readonly ApprovalRole[];
  /** Host policy for validated `/resume` and `/resume-paused` requests. */
  beforeResume?: (
    context: ActorContext,
    env: Env,
    workflowId: string,
    runId: string,
    body: unknown,
    action: RunResumeAction,
  ) => Promise<void>;
  /**
   * Builds the artifact purger from the current invocation's environment.
   * When set, the retention purge deletes each expired run's R2 artifacts WITH
   * its snapshot row. The snapshot row is the only enumerable record of a run's
   * artifact keys, so a retention purge without this pairing strands artifacts
   * until deployment teardown. Return the same R2-backed store used for runtime
   * writes, or undefined for row-only purge. NOT via extraPurgeDuties: that hook
   * runs after the rows are deleted, when the keys are already unenumerable.
   */
  artifactStore?: (env: Env) => RunArtifactPurger | undefined;
  /**
   * Opt-in background-task TTL cleanup. When present, the purge duty
   * reaps terminal `mastra_background_tasks` rows past the TTL as its OWN
   * failure-isolated duty — the storage-layer belt to a hosting DO's manager
   * cleanup (which needs the DO alive). Absent => no duty, byte-identical
   * (background tasks are opt-in). NOT via extraPurgeDuties: this needs its own
   * try/catch and its own log fields, like every sibling purge duty.
   */
  backgroundTasks?: BackgroundTasksCleanupConfig;
  /**
   * Opt-in authenticated agent catalog/run router. Structurally typed so this
   * module does not import the server-only agent-host subpath.
   */
  buildAgentRouter?: (
    resolve: ActorResolver,
    env: Env,
  ) => AgentRouter | undefined;
  /**
   * Opt-in signal-ingestion stage. The host builds its
   * `createSignalRouter` (which needs its per-thread DO namespace via
   * createThreadTopology, plus its audit/rate/allowlist config) and returns it
   * here, closed over the request's ActorResolver; the composer mounts
   * it after preRoutes, ahead of approvals/runs (its `/api/threads/*` routes
   * don't overlap). INJECTED rather than built here because createSignalRouter
   * lives in `signals/`, which imports host-kit — host-kit importing it back
   * would cycle. Absent (or returns undefined) => no signal stage, byte-identical.
   */
  buildSignalRouter?: (
    resolve: ActorResolver,
    env: Env,
  ) => ((request: Request) => Promise<Response | null>) | undefined;
  /**
   * Opt-in goal-objective stage. Mirrors
   * buildSignalRouter: the host builds its `createObjectiveRouter` (which needs
   * the thread-state store from its D1 domains, plus its audit/maxRuns config)
   * and returns it here, closed over the request's ActorResolver; the
   * composer mounts it after the signal stage. Both live under `/api/threads/*`
   * but do not overlap — goals use the `/goal` segment, signals the channel
   * segments. INJECTED rather than built here because createObjectiveRouter lives
   * in `goals/`, which imports host-kit — host-kit importing it back would cycle.
   * Absent (or returns undefined) ⇒ no goal stage, byte-identical.
   */
  buildObjectiveRouter?: (
    resolve: ActorResolver,
    env: Env,
  ) => ((request: Request) => Promise<Response | null>) | undefined;
  /**
   * Opt-in schedule CRUD facade. Mirrors buildSignalRouter/
   * buildObjectiveRouter: the host builds its `createScheduleRouter` (which needs
   * the schedules store from its D1 domains + its audit/cap config) and returns it
   * here, closed over the request's ActorResolver; the composer mounts it
   * after the goal stage. Its `/api/schedules/*` routes don't overlap the others.
   * INJECTED (not built here, typed structurally) because createScheduleRouter
   * lives in `schedules/`, which transitively imports host-kit — importing it back
   * would cycle. Absent (or returns undefined) ⇒ no schedule surface, byte-identical.
   */
  buildScheduleRouter?: (
    resolve: ActorResolver,
    env: Env,
  ) => ((request: Request) => Promise<Response | null>) | undefined;
  /**
   * Opt-in schedule tick. The host builds its `createScheduleTick`
   * (which needs the schedules store, its run-start seam — topology.start — and
   * the run-cap + audit config) and returns the closure here. The composer runs
   * it as its OWN failure-isolated alarm duty (own try/catch,
   * own `schedule-tick` log line). The composer invokes THIS BUILDER outside
   * that try, so a builder that throws is logged as `maintenance-error` with
   * `surface: 'tick-duty'`; build a factory that can refuse at construction
   * inside the returned closure. INJECTED (not built here, structurally typed as
   * `() => Promise<unknown>`) because createScheduleTick lives in `schedules/`,
   * which transitively imports host-kit — host-kit importing it back would cycle.
   * Requires `maintenance.tickIntervalMs`; absent, the deployment runs no tick
   * duty. A builder that returns `undefined` fails the duty with a
   * `config-error` line on every pass.
   */
  scheduleTick?: (env: Env) => (() => Promise<unknown>) | undefined;
  /**
   * Opt-in notification dispatch tick. The host builds its
   * `createNotificationDispatchTick` and returns the closure here. The
   * composer runs it as its OWN failure-isolated alarm duty (own try/catch,
   * own `notification-dispatch` log line), so a schedule pass that throws or
   * is terminated costs it nothing. The composer invokes THIS BUILDER outside
   * that try, so a builder that throws is logged as `maintenance-error` with
   * `surface: 'notification-duty'`. INJECTED (not built here, structurally
   * typed as `() => Promise<unknown>`), like `scheduleTick`, because `signals/`
   * imports host-kit — host-kit importing it back would cycle. Requires
   * `maintenance.notificationIntervalMs`; absent, the deployment runs no
   * notification duty.
   */
  notificationTick?: (env: Env) => () => Promise<unknown>;
  remoteStepRecoveryTick?: (env: Env) => () => Promise<unknown>;
  remoteStepExpiryTick?: (env: Env) => () => Promise<unknown>;
  /**
   * Extra purge duties. The
   * returned fields fold into the ONE combined `{type:'maintenance'}` log
   * line. A throw reports the purge attempt as failed while the worker still
   * contains it, logs a maintenance-error, and emits the combined log.
   */
  extraPurgeDuties?: (env: Env) => Promise<Record<string, unknown>>;
}

export interface FlowsafeRunnerLifecycleOptions {
  waitUntil?: (promise: Promise<unknown>) => void;
  discardScheduleDispatch?: DurableObjectRunLifecycleHooks['discardScheduleDispatch'];
}

interface ConfiguredApprovalServiceOptions {
  store: ApprovalStore;
  waitUntil?: (promise: Promise<unknown>) => void;
  notify?: ApprovalNotificationSink;
  allowSelfDecision: SelfDecisionPolicy;
  stream?: ApprovalStreamSink;
  /** Every composed service uses the captured database fence and namespace. */
  executionFence: ExecutionFenceStore;
  workflowTablePrefix: string;
}

function buildConfiguredApprovalService<Env extends FlowsafeWorkerEnv>(
  config: FlowsafeRunnerLifecycleConfig<Env>,
  env: Env,
  topology: Pick<DoRunTopology, 'resumeRecord'>,
  options: ConfiguredApprovalServiceOptions,
): ApprovalService {
  return buildHostApprovalService(options.store, {
    deploymentTag: env.DEPLOYMENT_TENANT,
    systemPrincipalId: config.systemPrincipalId,
    defaultSlaSeconds: numberVar(
      env.APPROVAL_SLA_SECONDS,
      4 * 60 * 60,
      'APPROVAL_SLA_SECONDS',
    ),
    resumeRun: config.buildResumeRun
      ? config.buildResumeRun(topology.resumeRecord, env)
      : topology.resumeRecord,
    queue: auditQueueFor(env),
    waitUntil: options.waitUntil,
    notify: options.notify,
    allowSelfDecision: options.allowSelfDecision,
    stream: options.stream,
    executionFence: options.executionFence,
    workflowTablePrefix: options.workflowTablePrefix,
  });
}

/**
 * Builds the Runner DO's lifecycle hooks (terminal cleanup, and the approvals
 * the object files on its own through `reconcileApprovals`) from the same
 * approval-service configuration as createFlowsafeWorker. Hosts supply only
 * the optional DO keepalive and their receipt-protocol-specific dispatch
 * settler.
 */
export function createFlowsafeRunnerLifecycle<Env extends FlowsafeWorkerEnv>(
  config: FlowsafeRunnerLifecycleConfig<Env>,
  env: Env,
  options: FlowsafeRunnerLifecycleOptions = {},
): DurableObjectRunLifecycleHooks {
  const storageTablePrefix = validateTablePrefix(
    config.storageTablePrefix,
    'storageTablePrefix',
  );
  const topology = createDoRunTopology(
    env.RUNNER,
    env.DEPLOYMENT_IDENTITY_SECRET,
  );
  const allowSelfDecision = selfDecisionPolicyVar(
    env.APPROVAL_ALLOW_SELF_DECISION,
    'APPROVAL_ALLOW_SELF_DECISION',
    APPROVAL_ROLES,
  ) as SelfDecisionPolicy;
  const hubTopology = env.HUB
    ? createHubTopology(env.HUB, env.DEPLOYMENT_IDENTITY_SECRET)
    : undefined;
  const service = buildConfiguredApprovalService(config, env, topology, {
    store: approvalStoreFactoryFor(
      env.DB,
      storageTablePrefix,
      config.humanNotifications !== undefined,
    ).store(),
    executionFence: executionFenceForEnv(env),
    workflowTablePrefix: (storageTablePrefix ?? '').toLowerCase(),
    waitUntil: options.waitUntil,
    notify: config.notify?.(env),
    allowSelfDecision,
    stream: hubTopology
      ? (event) => {
          const send = hubTopology.publish(event);
          options.waitUntil?.(send);
          return send;
        }
      : undefined,
  });
  return {
    childRunTopology: topology,
    authorizeChildStart: async ({ owner }, request, mutationEpoch) => {
      const { workflowId, inputData, requestContext } = request;
      const { role } = principalActor(owner);
      try {
        assertRunStartRole(role);
        assertWorkflowStartAccess(
          workflowId,
          config.workflows?.find((meta) => meta.id === workflowId),
          role,
        );
        if (config.beforeStart) {
          const context = createPrincipalActorContext({
            principal: owner,
            mutationEpoch,
            storeFactory: approvalStoreFactoryFor(
              env.DB,
              storageTablePrefix,
              config.humanNotifications !== undefined,
            ),
            deploymentTag: env.DEPLOYMENT_TENANT,
            buildService: () => service,
            canSelfDecide: (actorRole) =>
              DECIDER_ROLES.includes(actorRole) &&
              selfDecisionExempts(allowSelfDecision, actorRole),
          });
          await config.beforeStart(
            context,
            env,
            workflowId,
            inputData,
            requestContext,
          );
        }
      } catch (error) {
        if (error instanceof RunRouteError && error.status < 500)
          throw new ChildRunRefusedError('HOST_REFUSED');
        throw error;
      }
    },
    beforeStartChild: config.beforeStartChild?.(env),
    workflowVersion: config.workflowVersion?.(env),
    humanNotifications: config.humanNotifications !== undefined,
    authorizeAnswer: config.authorizeAnswer?.(env),
    audit: hostAuditSink({
      deploymentTag: env.DEPLOYMENT_TENANT,
      queue: auditQueueFor(env),
      keepAlive: options.waitUntil,
    }),
    abandonApprovals: (workflowId, runId, status) =>
      abandonApprovalsForRun(
        service,
        workflowId,
        runId,
        status,
        config.systemPrincipalId,
      ).then(() => undefined),
    reconcileApprovals: (workflowId, summary, ended) =>
      reconcileApprovalsForSummaryAndEndedSuspension(
        service,
        workflowId,
        summary,
        config.systemPrincipalId,
        ended,
      ).then(() => undefined),
    ...(options.discardScheduleDispatch
      ? { discardScheduleDispatch: options.discardScheduleDispatch }
      : {}),
  };
}

function auditQueueFor<Env extends FlowsafeWorkerEnv>(
  env: Env,
): AuditQueue<ApprovalAuditEvent> | undefined {
  if (env.FLEET_AUDIT_PROXY === 'required') {
    if (!env.AUDIT_PROXY) {
      throw new Error('external fleet release has no trusted audit proxy');
    }
    if (env.AUDIT_QUEUE) {
      throw new Error(
        'external fleet release has a direct audit queue binding',
      );
    }
    return createAuditProxyQueue(
      createAuditProxyDurableObjectBinding(env.AUDIT_PROXY),
      env.DEPLOYMENT_IDENTITY_SECRET,
    );
  }
  return env.AUDIT_QUEUE;
}

const STATE_EGRESS_ENV_KEYS = [
  'OUTBOUND_PROXY',
  'OUTBOUND_PROXY_CREDENTIAL',
  'OUTBOUND_TENANT_ID',
  'OUTBOUND_ENVIRONMENT',
  'OUTBOUND_RESOURCE_GROUP_ID',
  'OUTBOUND_STATE_SCRIPT_NAME',
  'OUTBOUND_ROUTE_HOSTNAME',
  'OUTBOUND_ACTIVATION_VERSION',
  'OUTBOUND_ACTIVATION_KIND',
  'OUTBOUND_DISPATCH_KEY',
  'OUTBOUND_POLICY_ID',
] as const;

async function validateFleetChannelTopology<Env extends FlowsafeWorkerEnv>(
  env: Env,
): Promise<void> {
  const hasStateEgressBinding = STATE_EGRESS_ENV_KEYS.some(
    (key) => env[key] !== undefined,
  );
  if (env.FLEET_RESOURCE_ROLE === 'platform-state') {
    if (
      env.FLEET_AUDIT_PROXY === 'required' ||
      env.AUDIT_PROXY ||
      !env.FLEET_ENVIRONMENT ||
      !env.FLEET_RESOURCE_GROUP ||
      !hasStateEgressBinding
    ) {
      throw new Error(
        'trusted state channel topology is incomplete or ambiguous',
      );
    }
    if (
      env.OUTBOUND_TENANT_ID !== env.DEPLOYMENT_TENANT ||
      env.OUTBOUND_ENVIRONMENT !== env.FLEET_ENVIRONMENT ||
      env.OUTBOUND_RESOURCE_GROUP_ID !== env.FLEET_RESOURCE_GROUP
    ) {
      throw new Error('trusted state outbound attribution is inconsistent');
    }
    if (
      env.FLEET_AUDIT_PROXY_INGRESS === 'required'
        ? !env.AUDIT_QUEUE || !env.FLEET_DEPLOYMENT_SCRIPT
        : env.AUDIT_QUEUE !== undefined
    ) {
      throw new Error(
        'trusted state audit topology is incomplete or ambiguous',
      );
    }
    await validateStateEgressEnv(env as unknown as StateEgressEnv);
    return;
  }
  if (env.FLEET_AUDIT_PROXY_INGRESS === 'required' || hasStateEgressBinding) {
    throw new Error('non-state Worker has trusted state channel bindings');
  }
  if (env.FLEET_AUDIT_PROXY === 'required') {
    if (!env.AUDIT_PROXY || env.AUDIT_QUEUE) {
      throw new Error(
        'external fleet audit topology is incomplete or ambiguous',
      );
    }
    createAuditProxyDurableObjectBinding(env.AUDIT_PROXY);
  } else if (env.AUDIT_PROXY) {
    throw new Error('unmarked Worker has an audit proxy namespace');
  }
  if (env.FLEET_MAINTENANCE_CAPABILITIES === 'required' && env.AUDIT_QUEUE) {
    throw new Error('external fleet release has a direct audit queue binding');
  }
}

export type MaintenanceDuty =
  | 'deadline'
  | 'sweep'
  | 'purge'
  | 'tick'
  | 'notification'
  | 'humanNotification'
  | 'remoteStepRecovery'
  | 'remoteStepExpiry';

/**
 * A caller supplies the cursor and callback for the scan it drives. The
 * deadline duty uses each saved cursor when its callback is present.
 */
export interface MaintenanceDutyContext {
  deadlineCursor?: RunDeadlineCursor;
  advanceDeadlineCursor?(cursor: RunDeadlineCursor): Promise<void>;
  unreadableDeadlineCursor?: UnreadableRunDeadlineCursor;
  advanceUnreadableDeadlineCursor?(
    cursor: UnreadableRunDeadlineCursor | undefined,
  ): Promise<void>;
  retentionCursor?: RunRetentionCursor;
  advanceRetentionCursor?(cursor: RunRetentionCursor): Promise<void>;
}

/**
 * The retention purge's own context. `advanceRetentionCursor` is required here
 * because the layer it feeds requires it: `purgeExpiredWorkflowRuns` declares
 * `advanceCursor` non-optional (do-runner/d1-storage.ts), and a purge with
 * nowhere to record its progress rescans the same terminal rows on every
 * alarm. The type keeps a typed host from omitting it; `hasRetentionCursorSeam`
 * refuses an untyped one under `config-error` before any purge surface runs,
 * rather than letting the purge report a `retention-purge` failure.
 */
export interface MaintenancePurgeDutyContext extends MaintenanceDutyContext {
  advanceRetentionCursor(cursor: RunRetentionCursor): Promise<void>;
  boundReservationCursor?: BoundReservationSettlementCursor;
  advanceBoundReservationCursor?(
    cursor: BoundReservationSettlementCursor | undefined,
  ): Promise<void>;
}

const RETENTION_CURSOR_SEAM_REASON =
  'retention purge requires advanceRetentionCursor';

function hasRetentionCursorSeam(
  context: MaintenanceDutyContext | undefined,
): context is MaintenancePurgeDutyContext {
  return typeof context?.advanceRetentionCursor === 'function';
}

const INJECTED_TICK_DUTIES = {
  tick: {
    builder: 'scheduleTick',
    interval: 'tickIntervalMs',
    logType: 'schedule-tick',
  },
  notification: {
    builder: 'notificationTick',
    interval: 'notificationIntervalMs',
    logType: 'notification-dispatch',
  },
  remoteStepRecovery: {
    builder: 'remoteStepRecoveryTick',
    interval: 'remoteStepRecoveryIntervalMs',
    logType: 'remote-step-notification-recovery',
  },
  remoteStepExpiry: {
    builder: 'remoteStepExpiryTick',
    interval: 'remoteStepExpiryIntervalMs',
    logType: 'remote-step-expiry',
  },
} as const;

type InjectedTickDuty = keyof typeof INJECTED_TICK_DUTIES;

/** The Worker handler plus the maintenance duty seam consumed by its DO. */
export interface FlowsafeWorker<Env extends FlowsafeWorkerEnv> {
  fetch(
    request: Request,
    env: Env,
    ctx: FlowsafeWorkerContext,
  ): Promise<Response>;
  /** The purge duty requires the retention cursor seam; the others do not. */
  runMaintenanceDuty(
    duty: 'purge',
    env: Env,
    context: MaintenancePurgeDutyContext,
  ): Promise<MaintenanceOutcome>;
  runMaintenanceDuty(
    duty: Exclude<MaintenanceDuty, 'purge'>,
    env: Env,
    context?: MaintenanceDutyContext,
  ): Promise<MaintenanceOutcome>;
}

function json(payload: unknown, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: {
      'content-type': 'application/json',
      'cache-control': 'no-store',
    },
  });
}

const MAINTENANCE_ADMIN_SECRET_PATTERN = /^[\x21-\x7e]{32,256}$/;
const FLEET_SPEC_DIGEST_PATTERN = /^[a-f0-9]{64}$/;

type AdminCredentialDecision =
  | {
      readonly authorized: true;
      readonly credential: string;
      /**
       * The credential is a downstream-verified capability token relayed by
       * this Worker, not a match against MAINTENANCE_ADMIN_SECRET.
       */
      readonly delegated: boolean;
    }
  | { readonly authorized: false; readonly response: Response };

async function authorizeAdminCredential<Env extends FlowsafeWorkerEnv>(
  request: Request,
  env: Env,
  options: {
    /** Names the surface in the config-error log and the 503 body. */
    readonly surface: string;
    readonly delegateCapability: boolean;
  },
): Promise<AdminCredentialDecision> {
  const { surface } = options;
  const unavailable = (reason: string): AdminCredentialDecision => {
    console.error(
      JSON.stringify({
        type: 'config-error',
        var: 'MAINTENANCE_ADMIN_SECRET',
        reason,
      }),
    );
    return {
      authorized: false,
      response: json({ error: `${surface} unavailable` }, 503),
    };
  };
  const unauthenticated = (): AdminCredentialDecision => ({
    authorized: false,
    response: json({ error: 'authentication required' }, 401),
  });
  const expected = env.MAINTENANCE_ADMIN_SECRET;
  const delegating = options.delegateCapability;
  if (expected === undefined) {
    if (!delegating) return unavailable(`${surface} is not configured`);
  } else {
    if (!MAINTENANCE_ADMIN_SECRET_PATTERN.test(expected)) {
      return unavailable(`${surface} is not configured`);
    }
    if (await credentialsMatch(expected, env.DEPLOYMENT_IDENTITY_SECRET)) {
      return unavailable(
        'maintenance and deployment identity credentials must differ',
      );
    }
  }
  const credential = bearerCredential(request);
  const maximumCredentialLength = delegating ? 2_048 : 256;
  if (!credential || credential.length > maximumCredentialLength) {
    return unauthenticated();
  }
  // When maintenance routes delegate a fleet capability
  // (FLEET_MAINTENANCE_CAPABILITIES=required), the Maintenance object verifies
  // it; a raw maintenance secret cannot substitute for the capability.
  // Delegation skips the Bearer comparison here. Without delegation, the
  // Bearer must match MAINTENANCE_ADMIN_SECRET when it is configured.
  if (
    !delegating &&
    expected !== undefined &&
    !(await credentialsMatch(credential, expected))
  ) {
    return unauthenticated();
  }
  return { authorized: true, credential, delegated: delegating };
}

/** The Bearer credential a request presents, if it presents a well-formed one. */
function bearerCredential(request: Request): string | undefined {
  return request.headers.get('authorization')?.match(/^Bearer\s+(.+)$/i)?.[1];
}

async function maintenanceAdminResponse<Env extends FlowsafeWorkerEnv>(
  request: Request,
  env: Env,
): Promise<Response | null> {
  const url = new URL(request.url);
  const operation =
    url.pathname === '/admin/ensure-maintenance'
      ? 'ensure'
      : url.pathname === '/admin/maintenance-status'
        ? 'status'
        : undefined;
  if (!operation) return null;
  const expectedMethod = operation === 'ensure' ? 'POST' : 'GET';
  if (request.method !== expectedMethod) {
    return json({ error: 'method not allowed' }, 405);
  }
  const gate = await authorizeAdminCredential(request, env, {
    surface: 'maintenance administration',
    delegateCapability: env.FLEET_MAINTENANCE_CAPABILITIES === 'required',
  });
  if (!gate.authorized) return gate.response;
  const deploymentSpecDigest = env.FLEET_SPEC_DIGEST;
  if (
    deploymentSpecDigest !== undefined &&
    !FLEET_SPEC_DIGEST_PATTERN.test(deploymentSpecDigest)
  ) {
    console.error(
      JSON.stringify({
        type: 'config-error',
        var: 'FLEET_SPEC_DIGEST',
        reason: 'fleet specification digest is malformed',
      }),
    );
    return json({ error: 'maintenance administration unavailable' }, 503);
  }
  const id = env.MAINTENANCE.idFromName(MAINTENANCE_INSTANCE_NAME);
  const response = await env.MAINTENANCE.get(id).fetch(
    `http://maintenance/${operation}`,
    {
      method: expectedMethod,
      // The gate's own verdict, not a second reading of the env var it decided
      // on: a delegated request carries a capability the maintenance DO
      // verifies, so this Worker relays the credential unchanged; anything else
      // was authenticated HERE and travels on the deployment identity.
      headers: gate.delegated
        ? { authorization: `Bearer ${gate.credential}` }
        : deploymentIdentityHeaders(env.DEPLOYMENT_IDENTITY_SECRET),
    },
  );
  // Nothing to enrich on the delegated path: the digest check below belongs to
  // the deployment this Worker authenticated for, and a relayed response is the
  // maintenance DO's own answer.
  if (gate.delegated) return response;
  if (!response.ok || deploymentSpecDigest === undefined) return response;
  const payload: unknown = await response.json();
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) {
    return json({ error: 'maintenance response is malformed' }, 502);
  }
  return json({
    ...(payload as Record<string, unknown>),
    deploymentSpecDigest,
  });
}

/**
 * This composer's env-shaped view of the ONE per-database fence memo
 * (do-runner/execution-fence.ts). Every call site here holds an `env` rather
 * than a binding, so the unwrapping happens once instead of at each of them;
 * the identity guarantee — admin route, approval service, and runner runtime
 * all on the same store for the same database — belongs to the shared memo.
 */
function executionFenceForEnv<Env extends FlowsafeWorkerEnv>(
  env: Env,
): ExecutionFenceStore {
  return executionFenceFor(env.DB);
}

/**
 * The same env-shaped view of the ONE per-database start-reservation memo
 * (do-runner/start-idempotency.ts), for the same reason: the run router
 * reserves here, and the runtime inside the run object settles there, and both
 * must be the store built from THIS env's binding.
 */
function startIdempotencyForEnv<Env extends FlowsafeWorkerEnv>(
  env: Env,
): StartIdempotencyStore {
  return startIdempotencyFor(env.DB);
}

const EXECUTION_FENCE_ADMIN_PATH = '/admin/execution-fence';
const EXECUTION_FENCE_ADMIN_MAX_BODY_BYTES = 4_096;

/**
 * The deployment execution fence's control-plane surface, behind the SAME gate
 * `maintenanceAdminResponse` uses (`authorizeAdminCredential`) — it is the same
 * trust boundary (the provisioning TCB, docs/security-threat-model.md), and
 * splitting the credential would only add a second secret an operator can get
 * wrong.
 *
 * `GET` reports the state; `POST` moves it, compare-and-set on `expected`.
 * Transition POLICY is the HOST's: this package enforces only the state
 * vocabulary, the CAS, and the rule that entering 'proof-only' names a proof
 * key. Which sequence of states a migration walks is the control plane's
 * business, and hard-coding it here would freeze an operational procedure into
 * a published package.
 *
 * Answers on a mis-provisioned deployment are NOT reachable: the identity gate
 * 503s before this dispatch. Accepted — an operator whose bindings are wrong
 * has a bigger problem than the fence, and relaxing the identity gate to serve
 * this route would put an unverified database behind a control-plane write.
 */
async function executionFenceAdminResponse<Env extends FlowsafeWorkerEnv>(
  request: Request,
  env: Env,
): Promise<Response | null> {
  const url = new URL(request.url);
  if (url.pathname !== EXECUTION_FENCE_ADMIN_PATH) return null;
  if (request.method !== 'GET' && request.method !== 'POST') {
    return json({ error: 'method not allowed' }, 405);
  }
  const gate = await authorizeAdminCredential(request, env, {
    surface: 'execution fence administration',
    // Unconfigured is 503, never open: the fence is the control that stops a
    // deployment executing, so an unauthenticated caller must never move it.
    // There is no capability-token relay behind this route to delegate to.
    delegateCapability: false,
  });
  if (!gate.authorized) return gate.response;
  const fence = executionFenceForEnv(env);
  try {
    if (request.method === 'GET') {
      return json(executionFenceReadingPayload(await fence.read()));
    }
    const raw = await readBoundedBody(
      request,
      EXECUTION_FENCE_ADMIN_MAX_BODY_BYTES,
      'execution fence body exceeds limit',
    );
    if (!raw.ok) {
      return json(
        { error: 'a JSON object body is required' },
        raw.reason === 'payload-too-large' ? 413 : 400,
      );
    }
    let parsed: unknown;
    try {
      parsed = raw.text === '' ? undefined : JSON.parse(raw.text);
    } catch {
      parsed = undefined;
    }
    if (
      parsed === null ||
      typeof parsed !== 'object' ||
      Array.isArray(parsed)
    ) {
      return json({ error: 'a JSON object body is required' }, 400);
    }
    const body = parsed as {
      expected?: unknown;
      next?: unknown;
      proofKey?: unknown;
      expectedMutationEpoch?: unknown;
      expectedRevision?: unknown;
      advanceMutationEpoch?: unknown;
    };
    const reading = await fence.transition({
      expected: assertExecutionFenceState(body.expected, 'expected'),
      next: assertExecutionFenceState(body.next, 'next'),
      ...(body.proofKey === undefined ? {} : { proofKey: body.proofKey }),
      expectedMutationEpoch: body.expectedMutationEpoch,
      expectedRevision: body.expectedRevision,
      advanceMutationEpoch: body.advanceMutationEpoch,
    });
    return json(executionFenceReadingPayload(reading));
  } catch (error) {
    if (error instanceof DoStatusError && isRefusalStatus(error.status)) {
      return json(refusalBody(error.message, error.reason), error.status);
    }
    console.error(
      JSON.stringify({
        type: 'execution-fence-admin-error',
        reason: hostErrorText(error, true),
      }),
    );
    return json({ error: 'execution fence administration failed' }, 500);
  }
}

const INVENTORY_ADMIN_PATH = '/admin/inventory';

/**
 * The deployment's drain-proof surface uses the same credential helper as the
 * fence and maintenance routes. Their absent-secret policies differ:
 * maintenance routes may delegate to a fleet capability; fence and inventory
 * routes never do.
 *
 * WHAT IT IS FOR. An operator holds the fence in `draining` and needs to prove,
 * with no side effects, that this deployment holds no executable or resumable
 * work before locking it for a migration. Without such a proof the only
 * available answer is a wait-and-hope, and a suspended run that survives it
 * gets resumed by two deployments at once.
 *
 * HOW TO READ THE ANSWER — the contract the index response also states, in
 * full, because this is the part a hurried operator skips:
 *
 *   Each result is a point-in-time observation, not a snapshot. Rows can enter
 *   or leave `work` categories while draining admits work. An empty result
 *   cannot over-count work, and keyset pagination never skips a row that
 *   existed before the sweep started.
 *
 *   The proof is TWO consecutive full sweeps, at least one 60-second
 *   RUN_OWNER_RECOVERY_DELAY_MS cadence apart, in which every `work` category
 *   comes back empty. One sweep cannot cover the window in which a run object
 *   has journalled its recovery key but not yet written its D1 owner row; two,
 *   spaced that far, can.
 *
 *   An empty sweep from `draining` contributes to the two-sweep proof. After
 *   the transition to `migration-locked`, an empty post-lock re-sweep is
 *   conclusive because the lock refuses new work. A non-empty one means work is
 *   still outstanding, either because it entered after the proof or because
 *   the lock parked it before it finished. Return to `draining` and repeat the
 *   proof.
 *
 * `standing` categories (schedules, provider subscriptions) are reported for
 * reconciliation and are never required to be empty: they are configuration a
 * migration carries across.
 *
 * GET only. Every query underneath is a bare SELECT that never creates schema,
 * so running this against a deployment about to be copied does not change what
 * is being copied.
 */
async function inventoryAdminResponse<Env extends FlowsafeWorkerEnv>(
  request: Request,
  env: Env,
  storageTablePrefix: string | undefined,
): Promise<Response | null> {
  const url = new URL(request.url);
  if (url.pathname !== INVENTORY_ADMIN_PATH) return null;
  if (request.method !== 'GET') {
    return json({ error: 'method not allowed' }, 405);
  }
  const gate = await authorizeAdminCredential(request, env, {
    surface: 'deployment inventory',
    // Unconfigured is 503, never open: this read enumerates every outstanding
    // run, approval, and reservation on the deployment. There is no capability
    // relay behind it to delegate to, either.
    delegateCapability: false,
  });
  if (!gate.authorized) return gate.response;
  try {
    const inventory = new DeploymentInventory(env.DB, {
      ...(storageTablePrefix === undefined
        ? {}
        : { tablePrefix: storageTablePrefix }),
    });
    const category = url.searchParams.get('category');
    if (category === null || category === '') {
      return json(inventory.index());
    }
    if (!isInventoryCategory(category)) {
      throw new InvalidInventoryRequestError(
        `unknown inventory category '${category}'`,
      );
    }
    const rawLimit = url.searchParams.get('limit');
    // Parsed here rather than coerced inside the store: `Number('abc')` is NaN
    // and `Number('')` is 0, and both would otherwise reach the clamp as a
    // number that means something the caller never asked for.
    if (rawLimit !== null && !/^[0-9]{1,4}$/.test(rawLimit)) {
      throw new InvalidInventoryRequestError(
        'inventory limit must be a positive integer',
      );
    }
    const cursor = url.searchParams.get('cursor');
    return json(
      await inventory.read(category, {
        ...(cursor === null ? {} : { cursor }),
        ...(rawLimit === null ? {} : { limit: Number(rawLimit) }),
      }),
    );
  } catch (error) {
    if (error instanceof DoStatusError && isRefusalStatus(error.status)) {
      return json(refusalBody(error.message, error.reason), error.status);
    }
    console.error(
      JSON.stringify({
        type: 'inventory-admin-error',
        reason: hostErrorText(error, true),
      }),
    );
    return json({ error: 'deployment inventory failed' }, 500);
  }
}

const SETTLE_UNPROGRESSABLE_PATH = '/admin/settle-unprogressable';
const SETTLE_UNPROGRESSABLE_SURFACE = 'unprogressable settlement';

interface StartReservationSettlementCounts {
  abandoned: number;
  settledBound: number;
}

async function settleStartReservations(
  env: FlowsafeWorkerEnv,
  tablePrefix: string | undefined,
  options: { olderThanMs: number; key?: string; principal?: string },
  counts: StartReservationSettlementCounts,
  cursor: BoundReservationSettlementCursor | undefined,
  advanceCursor: (
    cursor: BoundReservationSettlementCursor | undefined,
  ) => void | Promise<void>,
): Promise<void> {
  const store = startIdempotencyForEnv(env);
  const fence = executionFenceForEnv(env);
  counts.abandoned = await store.abandonUnboundReservations({
    ...options,
    fence,
  });
  await store.settleOrphanedBoundReservations({
    fence,
    tablePrefix,
    // The workflow DO requires a fenced runtime when it verifies its D1
    // binding. Custom thread runtimes need separate evidence.
    settleAbsentWorkflowRuns: isDatabaseBinding(env.DB),
    cursor,
    onPage: (settled, next) => {
      counts.settledBound += settled;
      return advanceCursor(next);
    },
    olderThanMs: Math.max(
      options.olderThanMs,
      BOUND_RESERVATION_SETTLEMENT_AGE_MS,
    ),
  });
}

async function settlementAdminResponse<Env extends FlowsafeWorkerEnv>(
  request: Request,
  env: Env,
  tablePrefix: string | undefined,
  remoteStepExpiryTick: FlowsafeWorkerConfig<Env>['remoteStepExpiryTick'],
  cursors: WeakMap<Env['DB'], BoundReservationSettlementCursor>,
): Promise<Response | null> {
  if (new URL(request.url).pathname !== SETTLE_UNPROGRESSABLE_PATH) return null;
  if (request.method !== 'POST')
    return json({ error: 'method not allowed' }, 405);
  const gate = await authorizeAdminCredential(request, env, {
    surface: SETTLE_UNPROGRESSABLE_SURFACE,
    delegateCapability: false,
  });
  if (!gate.authorized) return gate.response;

  const raw = await readBoundedBody(request, 4_096);
  if (!raw.ok)
    return json(
      { error: 'a JSON object body is required' },
      raw.reason === 'payload-too-large' ? 413 : 400,
    );
  let parsed: unknown;
  try {
    parsed = raw.text === '' ? {} : JSON.parse(raw.text);
  } catch {
    return json({ error: 'a JSON object body is required' }, 400);
  }
  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed))
    return json({ error: 'a JSON object body is required' }, 400);
  const { olderThanMs = UNBOUND_RESERVATION_EXPIRY_MS, key } = parsed as {
    olderThanMs?: unknown;
    key?: unknown;
  };
  if (
    typeof olderThanMs !== 'number' ||
    !Number.isSafeInteger(olderThanMs) ||
    olderThanMs < UNBOUND_RESERVATION_EXPIRY_MS
  )
    return json(
      {
        error: `olderThanMs must be a safe integer of at least ${UNBOUND_RESERVATION_EXPIRY_MS}`,
      },
      400,
    );
  if (key !== undefined && !isPathSafeId(key))
    return json({ error: 'key must be a URL-path-safe identifier' }, 400);

  const counts = { abandoned: 0, settledBound: 0 };
  try {
    const fence = executionFenceForEnv(env);
    const reading = await fence.read();
    if (!admitsDrainableExecution(reading))
      throw new ExecutionFencedError(reading.state);
    await settleStartReservations(
      env,
      tablePrefix,
      { olderThanMs, key, principal: SETTLE_UNPROGRESSABLE_SURFACE },
      counts,
      cursors.get(env.DB),
      (next) => {
        if (next) cursors.set(env.DB, next);
        else cursors.delete(env.DB);
      },
    );
    if (!remoteStepExpiryTick) return json(counts);

    const after = await fence.read();
    if (!admitsDrainableExecution(after))
      throw new ExecutionFencedError(after.state);
    return json({ ...counts, remoteSteps: await remoteStepExpiryTick(env)() });
  } catch (error) {
    if (isExecutionFenceRefusal(error)) {
      const refusal = refusalBody(error.message, error.reason);
      return counts.abandoned > 0 || counts.settledBound > 0
        ? json({ ...counts, ...refusal })
        : json(refusal, error.status);
    }
    if (error instanceof DoStatusError && isRefusalStatus(error.status))
      return json(refusalBody(error.message, error.reason), error.status);
    console.error(
      JSON.stringify({
        type: 'unprogressable-settlement-admin-error',
        reason: hostErrorText(error, true),
      }),
    );
    return json({ error: 'unprogressable settlement failed' }, 500);
  }
}

export function createFlowsafeWorker<Env extends FlowsafeWorkerEnv>(
  config: FlowsafeWorkerConfig<Env>,
): FlowsafeWorker<Env> {
  const humanNotificationInterval =
    config.maintenance.humanNotificationIntervalMs;
  if (humanNotificationInterval === 1) {
    throw new Error('humanNotificationIntervalMs must be at least 2');
  }
  const epochSource = config.mutationEpoch;
  if (typeof epochSource !== 'function') normalizeMutationEpoch(epochSource);
  const storageTablePrefix = validateTablePrefix(
    config.storageTablePrefix,
    'storageTablePrefix',
  );
  const approvalFactory = (env: Env) =>
    approvalStoreFactoryFor(
      env.DB,
      storageTablePrefix,
      config.humanNotifications !== undefined,
    );
  const adminSettlementCursors = new WeakMap<
    Env['DB'],
    BoundReservationSettlementCursor
  >();
  // Authenticate before constructing request-scoped services.
  const buildContexts = (
    env: Env,
    topology: DoRunTopology,
    waitUntil: (promise: Promise<unknown>) => void,
    notify: ApprovalNotificationSink | undefined,
    selfDecision: SelfDecisionPolicy,
    stream: ApprovalStreamSink | undefined,
    mutationEpoch: number | undefined,
  ) => {
    const storeFactory = approvalFactory(env);
    const buildService = (store: ApprovalStore) =>
      buildConfiguredApprovalService(config, env, topology, {
        store,
        executionFence: executionFenceForEnv(env),
        workflowTablePrefix: (storageTablePrefix ?? '').toLowerCase(),
        waitUntil,
        notify,
        stream,
        allowSelfDecision: selfDecision,
      });
    const resolve = createActorResolver({
      mutationEpoch,
      authenticate: bearerActorAuthenticator(config.buildVerifier(env)),
      storeFactory,
      deploymentTag: env.DEPLOYMENT_TENANT,
      buildService,
      // The resolver's canSelfDecide display hint reads the SAME policy the
      // service enforces (passed to the shared service builder above), so the
      // /workflows echo can never contradict decide().
      allowSelfDecision: selfDecision,
    });
    const contextForPrincipal = (principal: ExecutionPrincipal): ActorContext =>
      createPrincipalActorContext({
        principal,
        mutationEpoch,
        storeFactory,
        deploymentTag: env.DEPLOYMENT_TENANT,
        buildService,
        canSelfDecide: (role) =>
          DECIDER_ROLES.includes(role) &&
          selfDecisionExempts(selfDecision, role),
      });
    return { resolve, contextForPrincipal };
  };

  // Parse ONCE per deployment value, memoized by the RAW
  // APPROVAL_ALLOW_SELF_DECISION string — NOT by env identity: a host mutates
  // the same env object across values (unset -> 'admin' -> 'nonsense'), so an
  // env-keyed cache would serve the first policy for all of them. The
  // enforcement (service) and the catalog echo (run-router, via the resolver's
  // canSelfDecide) must read the SAME policy, or the SPA's "you may
  // self-decide" hint could contradict the server's verdict. Roles are
  // validated against APPROVAL_ROLES, so the { roles } branch is an
  // ApprovalRole[] by construction. selfDecisionPolicyVar never throws (garbage
  // -> false + config-error log), so nothing thrown is cached; a policy is
  // never undefined, so a get() miss unambiguously means "not yet computed".
  const selfDecisionCache = new Map<string | undefined, SelfDecisionPolicy>();
  const parseSelfDecision = (env: Env): SelfDecisionPolicy => {
    const raw = env.APPROVAL_ALLOW_SELF_DECISION;
    const cached = selfDecisionCache.get(raw);
    if (cached !== undefined) return cached;
    const policy = selfDecisionPolicyVar(
      raw,
      'APPROVAL_ALLOW_SELF_DECISION',
      APPROVAL_ROLES,
    ) as SelfDecisionPolicy;
    selfDecisionCache.set(raw, policy);
    return policy;
  };

  async function runPurgeMaintenance(
    env: Env,
    trigger: string,
    context: MaintenancePurgeDutyContext,
  ): Promise<MaintenanceOutcome> {
    const failures: string[] = [];
    const recordFailure = (surface: string, error: unknown): void => {
      const failure = hostErrorText(error).slice(0, 256);
      failures.push(`${surface}: ${failure}`);
      console.error(
        JSON.stringify({
          type: 'maintenance-error',
          surface,
          trigger,
          error: failure,
        }),
      );
    };
    const settlements = { abandoned: 0, settledBound: 0 };
    try {
      await settleStartReservations(
        env,
        storageTablePrefix,
        {
          olderThanMs: UNBOUND_RESERVATION_EXPIRY_MS,
        },
        settlements,
        context.advanceBoundReservationCursor
          ? context.boundReservationCursor
          : undefined,
        (next) => context.advanceBoundReservationCursor?.(next),
      );
    } catch (error) {
      if (isExecutionFenceRefusal(error)) {
        console.log(
          JSON.stringify({
            type: 'maintenance-idle',
            surface: 'start-reservation-abandon',
            trigger,
            reason: error.reason,
          }),
        );
      } else recordFailure('start-reservation-abandon', error);
    }
    const dayMs = 24 * 60 * 60 * 1_000;
    const ttlMs =
      numberVar(env.RUN_RETENTION_DAYS, 30, 'RUN_RETENTION_DAYS', {
        allowZero: true,
      }) * dayMs;
    const startIdempotencyTtlMs =
      env.START_IDEMPOTENCY_RETENTION_DAYS === undefined
        ? undefined
        : numberVar(
            env.START_IDEMPOTENCY_RETENTION_DAYS,
            30,
            'START_IDEMPOTENCY_RETENTION_DAYS',
            {
              allowZero: true,
            },
          ) * dayMs;
    const now = Date.now();
    // Capture the approval binding before the artifact factory can change it.
    const approvalPurgeFactory = approvalFactory(env);
    let purged: number | undefined;
    try {
      const advanceCursor = context.advanceRetentionCursor;
      const db = env.DB;
      const prepare = db.prepare;
      const batch = db.batch;
      if (typeof prepare !== 'function' || typeof batch !== 'function') {
        throw new Error(
          'retention purge requires database.prepare() and batch()',
        );
      }
      const retentionDb = {
        prepare: prepare.bind(db),
        batch: batch.bind(db),
      };
      const storedCursor = parseRunRetentionCursor(context.retentionCursor);
      const cursor =
        storedCursor?.tablePrefix ===
          (storageTablePrefix?.toLowerCase() ?? '') &&
        storedCursor.startIdempotencyTable === START_IDEMPOTENCY_TABLE
          ? storedCursor
          : undefined;
      const artifactStore = config.artifactStore?.(env);
      // The resource registry is lazy like Mastra's snapshot table. Retention
      // may be the first resource-aware operation in a fresh deployment, so
      // initialize it before asking the atomic purge to reference it.
      await createResourceOwnershipSchema(retentionDb);
      purged = await purgeExpiredWorkflowRuns(retentionDb, {
        cursor,
        advanceCursor,
        ttlMs,
        now: () => now,
        artifactStore,
        tablePrefix: storageTablePrefix,
        resourceOwnerTable: RESOURCE_OWNERSHIP_TABLE,
        startIdempotencyTable: START_IDEMPOTENCY_TABLE,
        startIdempotencyTtlMs,
      });
    } catch (error) {
      recordFailure('retention-purge', error);
    }
    let abandonedStartReservationsPurged: number | undefined;
    try {
      abandonedStartReservationsPurged = await purgeAbandonedStartReservations(
        env.DB,
        {
          table: START_IDEMPOTENCY_TABLE,
          keyCutoff: now - Math.max(ttlMs, startIdempotencyTtlMs ?? ttlMs),
        },
      );
    } catch (error) {
      recordFailure('start-reservation-abandoned-purge', error);
    }
    const approvalPurge = await runApprovalRetentionPurge({
      store: approvalPurgeFactory.store(),
      retentionDays: env.APPROVAL_RETENTION_DAYS,
      trigger,
    });
    if (!approvalPurge.ok) {
      failures.push(`approval-retention-purge: ${approvalPurge.error}`);
    }
    const approvalsPurged = approvalPurge.ok ? approvalPurge.value : undefined;
    let threadsPurged: number | undefined;
    let threadMessagesPurged: number | undefined;
    // optionalNumberVar, not numberVar: this var GATES the duty rather than
    // tuning it, so unset/empty/garbage must all mean "do not delete" — never a
    // silent fallback threshold (see its contract in env-vars.ts).
    // allowZero: THREAD_RETENTION_DAYS=0 means "expire idle threads now", the
    // same operator intent RUN_RETENTION_DAYS=0 states.
    const threadRetentionDays = optionalNumberVar(
      env.THREAD_RETENTION_DAYS,
      'THREAD_RETENTION_DAYS',
      { allowZero: true },
    );
    if (threadRetentionDays !== undefined) {
      try {
        const purgedThreads = await purgeExpiredThreads(env.DB, {
          ttlMs: threadRetentionDays * 24 * 60 * 60 * 1000,
          tablePrefix: storageTablePrefix,
        });
        threadsPurged = purgedThreads.threads;
        threadMessagesPurged = purgedThreads.messages;
      } catch (error) {
        recordFailure('thread-retention-purge', error);
      }
    }
    let backgroundTasksPurged: PurgeExpiredBackgroundTasksResult | undefined;
    if (config.backgroundTasks) {
      try {
        backgroundTasksPurged = await purgeExpiredBackgroundTasks(env.DB, {
          completedTtlMs: config.backgroundTasks.completedTtlMs,
          failedTtlMs: config.backgroundTasks.failedTtlMs,
          tablePrefix: storageTablePrefix,
        });
      } catch (error) {
        recordFailure('background-task-purge', error);
      }
    }
    let notificationsPurged: number | undefined;
    const notificationRetentionDays = optionalNumberVar(
      env.NOTIFICATION_RETENTION_DAYS,
      'NOTIFICATION_RETENTION_DAYS',
      { allowZero: true },
    );
    if (notificationRetentionDays !== undefined) {
      try {
        notificationsPurged = await purgeExpiredNotifications(env.DB, {
          ttlMs: notificationRetentionDays * 24 * 60 * 60 * 1000,
          tablePrefix: storageTablePrefix,
        });
      } catch (error) {
        recordFailure('notification-purge', error);
      }
    }
    let threadStatePurged: number | undefined;
    const threadStateRetentionDays = optionalNumberVar(
      env.THREAD_STATE_RETENTION_DAYS,
      'THREAD_STATE_RETENTION_DAYS',
      { allowZero: true },
    );
    if (threadStateRetentionDays !== undefined) {
      try {
        threadStatePurged = await purgeExpiredThreadState(env.DB, {
          ttlMs: threadStateRetentionDays * 24 * 60 * 60 * 1000,
          tablePrefix: storageTablePrefix,
        });
      } catch (error) {
        recordFailure('thread-state-purge', error);
      }
    }
    let scheduleTriggersPurged: number | undefined;
    const scheduleTriggerRetentionDays = optionalNumberVar(
      env.SCHEDULE_TRIGGER_RETENTION_DAYS,
      'SCHEDULE_TRIGGER_RETENTION_DAYS',
      { allowZero: true },
    );
    if (scheduleTriggerRetentionDays !== undefined) {
      try {
        scheduleTriggersPurged = await purgeExpiredScheduleTriggers(env.DB, {
          ttlMs: scheduleTriggerRetentionDays * 24 * 60 * 60 * 1000,
          tablePrefix: storageTablePrefix,
        });
      } catch (error) {
        recordFailure('schedule-trigger-purge', error);
      }
    }
    let extra: Record<string, unknown> = {};
    if (config.extraPurgeDuties) {
      try {
        extra = await config.extraPurgeDuties(env);
      } catch (error) {
        recordFailure('extra-purge-duties', error);
      }
    }
    console.log(
      JSON.stringify({
        type: 'maintenance',
        trigger,
        purged,
        approvalsPurged,
        abandonedStartReservations: settlements.abandoned,
        settledBoundStartReservations: settlements.settledBound,
        abandonedStartReservationsPurged,
        threadsPurged,
        threadMessagesPurged,
        backgroundTasksCompletedPurged: backgroundTasksPurged?.completed,
        backgroundTasksFailedPurged: backgroundTasksPurged?.failed,
        notificationsPurged,
        threadStatePurged,
        scheduleTriggersPurged,
        ...extra,
      }),
    );
    return failures.length === 0
      ? { ok: true, value: undefined }
      : { ok: false, error: failures.join('; ') };
  }

  async function runHumanNotificationDuty(
    env: Env,
  ): Promise<MaintenanceOutcome> {
    const notifications = config.humanNotifications;
    if (!notifications) {
      return {
        ok: false,
        error: 'humanNotification duty requires humanNotifications',
      };
    }
    const drain = async (signal: AbortSignal) => {
      try {
        const epoch = normalizeMutationEpoch(
          typeof epochSource === 'function' ? epochSource(env) : epochSource,
        );
        const fence = await executionFenceForEnv(env).read();
        assertMutationEpoch(fence, epoch);
        if (!admitsDrainableExecution(fence)) return;
      } catch (error) {
        console.error(
          JSON.stringify({
            type: 'human-notification-fence-error',
            reason: hostErrorText(error, true),
          }),
        );
        return;
      }
      if (signal.aborted) return;
      const store = approvalFactory(env).store();
      return drainHumanNotifications({
        db: env.DB,
        getApproval: (id) => store.get(id),
        getQuestion: (id) => getQuestionForNotification(env.DB, id),
        deliver: notifications.deliver(env),
        signal,
      });
    };
    const maxBudgetMs = 20_000;
    const budgetMs =
      humanNotificationInterval === undefined
        ? maxBudgetMs
        : Math.min(maxBudgetMs, Math.floor(humanNotificationInterval / 2));
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    const deadline = new Promise<undefined>((resolve) => {
      timer = setTimeout(() => {
        resolve(undefined);
        controller.abort();
      }, budgetMs);
    });
    try {
      const result = await Promise.race([drain(controller.signal), deadline]);
      if (result || controller.signal.aborted) {
        console.log(
          JSON.stringify({
            type: 'human-notification',
            trigger: 'humanNotification',
            result,
            budgetExhausted: controller.signal.aborted || undefined,
          }),
        );
      }
    } finally {
      clearTimeout(timer);
    }
    return { ok: true, value: undefined };
  }

  // A host-injected tick is its OWN failure-isolated duty (own try/catch, own
  // log line). A wedged pass must cost the other duties nothing, and vice
  // versa (the same failure-isolation rationale).
  async function runInjectedTickDuty(
    duty: InjectedTickDuty,
    env: Env,
  ): Promise<MaintenanceOutcome> {
    const { builder, logType } = INJECTED_TICK_DUTIES[duty];
    if (
      duty === 'remoteStepExpiry' &&
      config.remoteStepExpiryTick &&
      !admitsDrainableExecution(await executionFenceForEnv(env).read())
    )
      return { ok: true, value: undefined };
    const tick = config[builder]?.(env);
    if (!tick) {
      // The duty ran but its builder is not wired — a misconfig. Do not fall
      // through to another duty; this invocation is this duty's.
      const reason = `${duty} duty ran but no ${builder} builder is configured`;
      console.error(
        JSON.stringify({
          type: 'config-error',
          var: `maintenance.${duty}`,
          trigger: duty,
          reason,
        }),
      );
      return { ok: false, error: reason };
    }
    try {
      const result = await tick();
      console.log(JSON.stringify({ type: logType, trigger: duty, result }));
      return { ok: true, value: undefined };
    } catch (error) {
      const failure = hostErrorText(error);
      console.error(
        JSON.stringify({
          type: `${logType}-error`,
          trigger: duty,
          error: failure,
        }),
      );
      return { ok: false, error: failure };
    }
  }

  async function runDeadlineDuty(
    env: Env,
    trigger: string,
    context?: MaintenanceDutyContext,
  ): Promise<MaintenanceOutcome> {
    const topology = createDoRunTopology(
      env.RUNNER,
      env.DEPLOYMENT_IDENTITY_SECRET,
    );
    const principal = trustAutomationPrincipal({
      kind: 'system',
      id: config.systemPrincipalId,
      purpose: 'run-deadline-maintenance',
    });
    try {
      const processed = await sweepExpiredRunDeadlines(env.DB, {
        tablePrefix: storageTablePrefix,
        limit: config.maintenance.deadlineLimit,
        ...(context?.advanceDeadlineCursor
          ? {
              ...(context.deadlineCursor
                ? { cursor: context.deadlineCursor }
                : {}),
              advanceCursor: context.advanceDeadlineCursor,
            }
          : {}),
        ...(context?.advanceUnreadableDeadlineCursor
          ? {
              unreadableCursor: context.unreadableDeadlineCursor,
              advanceUnreadableCursor: context.advanceUnreadableDeadlineCursor,
            }
          : {}),
        transition: async (candidate) => {
          await topology.timeOut(
            candidate.workflowId,
            candidate.runId,
            {
              expectedRevision: candidate.revision,
              expectedDeadlineAt: candidate.deadlineAt,
            },
            principal,
          );
        },
      });
      console.log(
        JSON.stringify({ type: 'deadline-sweep', trigger, processed }),
      );
      return { ok: true, value: undefined };
    } catch (error) {
      const failure = hostErrorText(error);
      console.error(
        JSON.stringify({
          type: 'deadline-sweep-error',
          trigger,
          error: failure,
        }),
      );
      return { ok: false, error: failure };
    }
  }

  return {
    async fetch(request, env, ctx) {
      try {
        const mutationEpoch = normalizeMutationEpoch(
          typeof epochSource === 'function' ? epochSource(env) : epochSource,
        );
        await ensureDeploymentIdentityBindings(env);
        await validateFleetChannelTopology(env);
        const url = new URL(request.url);

        if (request.method === 'GET' && url.pathname === '/healthz') {
          return json({ ok: true });
        }

        const maintenanceAdmin = await maintenanceAdminResponse(request, env);
        if (maintenanceAdmin) return maintenanceAdmin;

        // The execution fence's control plane, beside the maintenance admin
        // routes and ahead of every tenant router: it must answer while the
        // deployment is refusing tenant traffic, which is the whole state it
        // exists to report and clear.
        const fenceAdmin = await executionFenceAdminResponse(request, env);
        if (fenceAdmin) return fenceAdmin;

        // Beside the fence for the same reason: the drain proof is read WHILE
        // the deployment is refusing tenant traffic, so it must not sit behind
        // a router that a drain is trying to empty.
        const inventoryAdmin = await inventoryAdminResponse(
          request,
          env,
          storageTablePrefix,
        );
        if (inventoryAdmin) return inventoryAdmin;

        const settlementAdmin = await settlementAdminResponse(
          request,
          env,
          storageTablePrefix,
          config.remoteStepExpiryTick,
          adminSettlementCursors,
        );
        if (settlementAdmin) return settlementAdmin;

        const waitUntil = (promise: Promise<unknown>): void =>
          ctx.waitUntil(promise);
        const topology = createDoRunTopology(
          env.RUNNER,
          env.DEPLOYMENT_IDENTITY_SECRET,
        );
        const notify = config.notify?.(env);
        const selfDecision = parseSelfDecision(env);
        // Fetch-scope live fan-out sink: present iff a hub is bound (streaming is
        // opt-in). Each publish rides ctx.waitUntil and is
        // contained — a failed fan-out logs and never fails the mutation.
        const hub = env.HUB;
        let streamSink: ApprovalStreamSink | undefined;
        if (hub) {
          const hubTopology = createHubTopology(
            hub,
            env.DEPLOYMENT_IDENTITY_SECRET,
          );
          streamSink = (event) =>
            waitUntil(
              hubTopology.publish(event).catch((error: unknown) =>
                console.error(
                  JSON.stringify({
                    type: 'stream-publish-error',
                    reason: hostErrorText(error, true),
                  }),
                ),
              ),
            );
        }
        const { resolve, contextForPrincipal } = buildContexts(
          env,
          topology,
          waitUntil,
          notify,
          selfDecision,
          streamSink,
          mutationEpoch,
        );

        if (config.preRoutes) {
          const contextForStoredInvocation = async (
            journal: {
              deploymentId: string;
              tablePrefix: string;
              get: (invocationId: string) => Promise<
                | {
                    invocationId: string;
                    deploymentId: string;
                    tablePrefix: string;
                    principal: ExecutionPrincipal;
                  }
                | undefined
              >;
            },
            invocationId: string,
          ) => {
            if (!isPathSafeId(invocationId)) return undefined;
            const invocation = await journal.get(invocationId);
            if (
              !invocation ||
              invocation.invocationId !== invocationId ||
              invocation.deploymentId !== journal.deploymentId ||
              invocation.tablePrefix !== journal.tablePrefix ||
              invocation.tablePrefix !==
                (storageTablePrefix ?? '').toLowerCase()
            )
              return undefined;
            return contextForPrincipal(invocation.principal);
          };
          const preResponse = await config.preRoutes(request, env, ctx, {
            resolve,
            topology,
            authorizePrivateWorkflowDispatch: async (privateRequest) => {
              const gate = await authorizeAdminCredential(privateRequest, env, {
                surface: 'private workflow dispatch',
                delegateCapability: false,
              });
              return gate.authorized ? undefined : gate.response;
            },
            contextForStoredWorkflowStart: async (workflowId, runId) => {
              if (!isPathSafeId(workflowId) || !isPathSafeId(runId))
                return undefined;
              const receipt = await topology.startPrincipal(workflowId, runId);
              if (
                !receipt ||
                receipt.execution.tablePrefix !==
                  (storageTablePrefix ?? '').toLowerCase()
              )
                return undefined;
              return contextForPrincipal(receipt.principal);
            },
            contextForStoredWorkflowInvocation: (journal, invocationId) =>
              contextForStoredInvocation(
                {
                  deploymentId: journal.deploymentId,
                  tablePrefix: journal.tablePrefix,
                  get: journal.getWorkflow.bind(journal),
                },
                invocationId,
              ),
            contextForStoredInvocation,
          });
          if (preResponse) return preResponse;
        }

        const agentRouter = config.buildAgentRouter?.(resolve, env);
        if (agentRouter) {
          const agentResponse = await agentRouter(request);
          if (agentResponse) return agentResponse;
        }

        // Optional stream stage: mounted only when BOTH the hub
        // binding and the ticket secret are present. Every route is under
        // /api/stream/, so it composes ahead of the approval router without
        // touching the /api/* run_worker_first entry.
        if (env.HUB && env.STREAM_TICKET_SECRET) {
          const streamResponse = await createStreamRouter({
            resolve,
            ticketSecret: env.STREAM_TICKET_SECRET,
            hub: env.HUB,
            runner: env.RUNNER,
            runStatus: topology.status,
            deploymentIdentitySecret: env.DEPLOYMENT_IDENTITY_SECRET,
          })(request);
          if (streamResponse) return streamResponse;
        }

        // Optional signal stage: the host-built createSignalRouter closes over
        // THIS request's resolver. `/api/threads/*` composes ahead of
        // approvals/runs without overlap. Absent seam => unmounted.
        const signalRouter = config.buildSignalRouter?.(resolve, env);
        if (signalRouter) {
          const signalResponse = await signalRouter(request);
          if (signalResponse) return signalResponse;
        }

        // Optional goal stage: the host-built createObjectiveRouter closes over
        // THIS request's resolver. `/api/threads/:threadId/goal` composes after
        // signals and ahead of approvals/runs. Absent seam => unmounted and
        // byte-identical.
        const objectiveRouter = config.buildObjectiveRouter?.(resolve, env);
        if (objectiveRouter) {
          const objectiveResponse = await objectiveRouter(request);
          if (objectiveResponse) return objectiveResponse;
        }

        // Optional schedule CRUD stage: the host-built createScheduleRouter
        // closes over THIS request's resolver. `/api/schedules/*` composes
        // after goals and ahead of approvals/runs. Absent seam => unmounted
        // and byte-identical.
        const scheduleRouter = config.buildScheduleRouter?.(resolve, env);
        if (scheduleRouter) {
          const scheduleResponse = await scheduleRouter(request);
          if (scheduleResponse) return scheduleResponse;
        }

        const approvalResponse = await createApprovalRouter({ resolve })(
          request,
        );
        if (approvalResponse) return approvalResponse;

        const resolveRunRequester = config.resolveRunRequester;
        const beforeStart = config.beforeStart;
        const beforeResume = config.beforeResume;
        const authorizeAnswer = config.authorizeAnswer;
        const runResponse = await createRunRouter({
          workflows: config.workflows,
          resolve,
          systemPrincipalId: config.systemPrincipalId,
          start: topology.start,
          status: topology.status,
          resume: topology.resume,
          pause: topology.pause,
          resumePaused: topology.resumePaused,
          terminate: topology.terminate,
          questions: topology.questions,
          authorizeAnswer: authorizeAnswer
            ? (question, answeringPrincipal) =>
                authorizeAnswer(env)(question, answeringPrincipal)
            : undefined,
          // Both halves come from this env's own bindings: the store from the
          // per-database memo (so the runtime inside the run object settles the
          // very rows this router reserved), and the probe from the same DO
          // topology every other run operation travels through (so "is it
          // live?" is asked of the one object that could be running it).
          startIdempotency: {
            store: startIdempotencyForEnv(env),
            live: topology.startLiveness,
            persistedStart: topology.persistedStart,
            executionFence: executionFenceForEnv(env),
          },
          resolveRunRequester: resolveRunRequester
            ? (resolveContext, startRequest, startTarget) =>
                resolveRunRequester(
                  resolveContext,
                  env,
                  startRequest,
                  startTarget,
                )
            : undefined,
          runRequesterRoles: config.runRequesterRoles,
          beforeStart: beforeStart
            ? (context, workflowId, inputData, requestContext) =>
                beforeStart(context, env, workflowId, inputData, requestContext)
            : undefined,
          beforeResume: beforeResume
            ? (context, workflowId, runId, body, action) =>
                beforeResume(context, env, workflowId, runId, body, action)
            : undefined,
          // Self-healing approval reconciliation is waitUntil-detached; the
          // shared wrapper owns the detach + reconcile-error logging.
          reconcileApprovals: reconcileApprovalsOnStatusDetached(
            config.systemPrincipalId,
            waitUntil,
            { readCurrentSummary: topology.authoritativeStatus },
          ),
        })(request);
        if (runResponse) return runResponse;

        return json({ error: 'not found' }, 404);
      } catch (error) {
        if (error instanceof DeploymentIdentityError) {
          console.error(
            JSON.stringify({
              type: 'deployment-identity-error',
              reason: hostErrorText(error, true),
            }),
          );
          return json({ error: 'deployment unavailable' }, 503);
        }
        if (error instanceof InvalidMutationEpochError) {
          return json(
            { error: error.message, reason: error.reason },
            error.status,
          );
        }
        // Backstop: a mounted router (or any handler fault) that THROWS before
        // returning a Response — e.g. a future unguarded path decode — is
        // contained as a generic 500 here rather than rejecting out of fetch()
        // as an unhandled promise. Never surface error.message to the client.
        console.error(
          JSON.stringify({
            type: 'worker-fetch-error',
            reason: hostErrorText(error, true),
          }),
        );
        return json({ error: 'internal error' }, 500);
      }
    },

    async runMaintenanceDuty(
      duty: MaintenanceDuty,
      env: Env,
      context?: MaintenanceDutyContext,
    ): Promise<MaintenanceOutcome> {
      try {
        await ensureDeploymentIdentityBindings(env);
        await validateFleetChannelTopology(env);
        if (duty === 'deadline') {
          return await runDeadlineDuty(env, duty, context);
        }
        if (duty === 'humanNotification') {
          return await runHumanNotificationDuty(env);
        }
        if (duty === 'sweep') {
          const hub = env.HUB;
          const hubTopology = hub
            ? createHubTopology(hub, env.DEPLOYMENT_IDENTITY_SECRET)
            : undefined;
          return await runSlaSweepMaintenance({
            store: approvalFactory(env).store(),
            systemPrincipal: maintenancePrincipal(config.systemPrincipalId),
            deploymentTag: env.DEPLOYMENT_TENANT,
            queue: auditQueueFor(env),
            trigger: duty,
            notify: config.notify?.(env),
            stream: hubTopology
              ? (event) => hubTopology.publish(event)
              : undefined,
          });
        }
        if (duty === 'purge') {
          if (!hasRetentionCursorSeam(context)) {
            // The same refusal the tick duty makes below for an unwired
            // builder: the cursor seam is part of the purge's wiring, not one
            // of its surfaces, so a host that omits it gets the misconfig
            // named rather than its remaining surfaces purged and the run
            // retention reported as failed. MaintenancePurgeDutyContext
            // requires the seam; this is the check for hosts types do not
            // reach.
            console.error(
              JSON.stringify({
                type: 'config-error',
                var: 'maintenance.purge.advanceRetentionCursor',
                trigger: duty,
                reason: RETENTION_CURSOR_SEAM_REASON,
              }),
            );
            return { ok: false, error: RETENTION_CURSOR_SEAM_REASON };
          }
          return await runPurgeMaintenance(env, duty, context);
        }
        return await runInjectedTickDuty(duty, env);
      } catch (error) {
        const failure = hostErrorText(error);
        console.error(
          JSON.stringify({
            type: 'maintenance-error',
            surface: `${duty}-duty`,
            trigger: duty,
            error: failure,
          }),
        );
        return { ok: false, error: failure };
      }
    },
  };
}

const MAINTENANCE_HEALTH_KEY = 'flowsafe:maintenance-health:v1';
const MAINTENANCE_NONCES_KEY = 'flowsafe:maintenance-nonces:v1';
const MAINTENANCE_DEADLINE_CURSOR_KEY =
  'flowsafe:maintenance-deadline-cursor:v1';
const MAINTENANCE_DEADLINE_UNREADABLE_CURSOR_KEY =
  'flowsafe:maintenance-deadline-unreadable-cursor:v1';
const MAINTENANCE_DEADLINE_COUNT_CACHE_MS = 30_000;
const MAINTENANCE_RUN_RETENTION_CURSOR_KEY =
  'flowsafe:maintenance-run-retention-cursor:v1';
const MAINTENANCE_CHILD_RUN_RETENTION_CURSOR_KEY =
  'flowsafe:maintenance-child-run-retention-cursor:v1';
const MAINTENANCE_BOUND_RESERVATION_CURSOR_KEY =
  'flowsafe:maintenance-bound-reservation-cursor:v1';
const DUTY_ORDER = [
  'deadline',
  'sweep',
  'purge',
  'tick',
  'notification',
  'humanNotification',
  'remoteStepRecovery',
  'remoteStepExpiry',
] as const;

export type MaintenanceDurableObjectConstructor<Env extends FlowsafeWorkerEnv> =
  new (
    state: MaintenanceDurableObjectState,
    env: Env,
  ) => {
    fetch(request: Request): Promise<Response>;
    alarm(): Promise<void>;
  };

/** Build the fixed-name maintenance Durable Object class for one host. */
export function createFlowsafeMaintenanceDurableObject<
  Env extends FlowsafeWorkerEnv,
>(config: FlowsafeWorkerConfig<Env>): MaintenanceDurableObjectConstructor<Env> {
  const intervals: Record<MaintenanceDuty, number | undefined> = {
    deadline:
      config.maintenance.deadlineIntervalMs ??
      config.maintenance.sweepIntervalMs,
    sweep: config.maintenance.sweepIntervalMs,
    purge: config.maintenance.purgeIntervalMs,
    tick: config.maintenance.tickIntervalMs,
    notification: config.maintenance.notificationIntervalMs,
    humanNotification: config.maintenance.humanNotificationIntervalMs,
    remoteStepRecovery: config.maintenance.remoteStepRecoveryIntervalMs,
    remoteStepExpiry: config.maintenance.remoteStepExpiryIntervalMs,
  };
  for (const duty of DUTY_ORDER) {
    const interval = intervals[duty];
    if (
      interval !== undefined &&
      (!Number.isSafeInteger(interval) || interval <= 0)
    ) {
      throw new Error(
        `${duty} maintenance interval must be a positive integer`,
      );
    }
  }
  for (const duty of Object.keys(INJECTED_TICK_DUTIES) as InjectedTickDuty[]) {
    const { builder, interval } = INJECTED_TICK_DUTIES[duty];
    if ((intervals[duty] === undefined) !== (config[builder] === undefined)) {
      throw new Error(
        `${interval} and ${builder} must either both be configured or both be absent`,
      );
    }
  }
  if (
    (intervals.humanNotification === undefined) !==
    (config.humanNotifications === undefined)
  ) {
    throw new Error(
      'humanNotificationIntervalMs and humanNotifications must either both be configured or both be absent',
    );
  }
  const worker = createFlowsafeWorker(config);
  const { storageTablePrefix } = config;
  const boundReservationCursorKey = `${MAINTENANCE_BOUND_RESERVATION_CURSOR_KEY}:${storageTablePrefix?.toLowerCase() ?? ''}`;

  return class FlowsafeMaintenanceDurableObject {
    readonly #state: MaintenanceDurableObjectState;
    readonly #env: Env;
    #unreadableDeadlineCountCache?: {
      expiresAt: number;
      result: Promise<
        | Awaited<ReturnType<typeof countUnreadableExpiredRunDeadlines>>
        | { error: string }
      >;
    };

    constructor(state: MaintenanceDurableObjectState, env: Env) {
      this.#state = state;
      this.#env = env;
    }

    #assertInstanceName(): void {
      if (this.#state.id.name !== MAINTENANCE_INSTANCE_NAME) {
        throw new Error(
          `maintenance must be addressed as '${MAINTENANCE_INSTANCE_NAME}'`,
        );
      }
    }

    async #health(now: number): Promise<InitializedMaintenanceHealth> {
      const stored = await this.#state.storage.get<MaintenanceHealth>(
        MAINTENANCE_HEALTH_KEY,
      );
      const health: InitializedMaintenanceHealth = {
        nextDeadlineAt: validTime(stored?.nextDeadlineAt) ?? now,
        nextSweepAt: validTime(stored?.nextSweepAt) ?? now,
        nextPurgeAt: validTime(stored?.nextPurgeAt) ?? now,
      };
      for (const duty of DUTY_ORDER) {
        if (intervals[duty] === undefined) continue;
        // The required duties start from the literal above; the optional ones
        // start here.
        if (nextAt(health, duty) === undefined) {
          setNextAt(health, duty, validTime(nextAt(stored, duty)) ?? now);
        }
        const last = validTime(lastAt(stored, duty));
        if (last !== undefined) setLastAt(health, duty, last);
        const attempted = validTime(lastAttemptAt(stored, duty));
        if (attempted !== undefined) setLastAttemptAt(health, duty, attempted);
        const error = lastError(stored, duty);
        if (error !== undefined) setLastError(health, duty, error);
      }
      return health;
    }

    async #persistAndArm(
      health: InitializedMaintenanceHealth,
      alarmAt: number,
    ): Promise<void> {
      await this.#state.storage.transaction(async (transaction) => {
        await transaction.put(MAINTENANCE_HEALTH_KEY, health);
        await transaction.setAlarm(alarmAt);
      });
    }

    async #recordOutcome(
      duty: MaintenanceDuty,
      completedAt: number,
      outcome: MaintenanceOutcome,
    ): Promise<void> {
      await this.#state.storage.transaction(async (transaction) => {
        const latest = await transaction.get<MaintenanceHealth>(
          MAINTENANCE_HEALTH_KEY,
        );
        if (!latest) throw new Error('maintenance health disappeared');
        setLastAttemptAt(latest, duty, completedAt);
        if (outcome.ok) {
          setLastAt(latest, duty, completedAt);
          clearLastError(latest, duty);
        } else {
          setLastError(latest, duty, outcome.error);
        }
        await transaction.put(MAINTENANCE_HEALTH_KEY, latest);
      });
    }

    async #authorizeCapability(
      request: Request,
      operation: MaintenanceCapabilityOperation,
    ): Promise<MaintenanceCapabilityClaims | undefined> {
      const token = request.headers
        .get('authorization')
        ?.match(/^Bearer\s+(.+)$/i)?.[1];
      if (!token || token.length > 2_048) return undefined;
      const environment = this.#env.FLEET_ENVIRONMENT;
      if (!environment) return undefined;
      let capability: MaintenanceCapabilityClaims | undefined;
      if (this.#env.FLEET_MAINTENANCE_CAPABILITIES === 'required') {
        const encodedPublicKey =
          this.#env.FLEET_MAINTENANCE_CAPABILITY_PUBLIC_KEY;
        if (!encodedPublicKey) return undefined;
        let publicKey: MaintenanceCapabilityJwk;
        try {
          const parsed = JSON.parse(encodedPublicKey) as Readonly<
            Record<string, unknown>
          >;
          if (
            !parsed ||
            typeof parsed !== 'object' ||
            Array.isArray(parsed) ||
            parsed.kty !== 'OKP' ||
            parsed.crv !== 'Ed25519' ||
            parsed.alg !== 'EdDSA' ||
            typeof parsed.kid !== 'string' ||
            !parsed.kid ||
            typeof parsed.x !== 'string' ||
            parsed.d !== undefined
          ) {
            return undefined;
          }
          publicKey = {
            kty: parsed.kty,
            crv: parsed.crv,
            alg: parsed.alg,
            kid: parsed.kid,
            x: parsed.x,
          };
        } catch {
          return undefined;
        }
        capability = await verifyAsymmetricMaintenanceCapability({
          publicKey,
          token,
          operation,
          tenantTag: this.#env.DEPLOYMENT_TENANT,
          environment,
        });
      } else {
        const secret = this.#env.MAINTENANCE_ADMIN_SECRET;
        if (!secret || !MAINTENANCE_ADMIN_SECRET_PATTERN.test(secret)) {
          return undefined;
        }
        capability = await verifyMaintenanceCapability({
          secret,
          token,
          operation,
          tenantTag: this.#env.DEPLOYMENT_TENANT,
          environment,
        });
      }
      if (!capability) return undefined;
      if (
        this.#env.FLEET_RESOURCE_ROLE === 'platform-catalog' &&
        (capability.scriptName !== this.#env.FLEET_DEPLOYMENT_SCRIPT ||
          capability.specDigest !== this.#env.FLEET_SPEC_DIGEST)
      )
        return undefined;
      if (operation === 'maintenance-status') return capability;
      const nowSeconds = Math.floor(Date.now() / 1_000);
      const consumed = await this.#state.storage.transaction(
        async (transaction) => {
          const stored =
            (await transaction.get<Record<string, number>>(
              MAINTENANCE_NONCES_KEY,
            )) ?? {};
          if (stored[capability.nonce] !== undefined) return false;
          const live = Object.fromEntries(
            Object.entries(stored).filter(
              ([, expiresAt]) =>
                Number.isSafeInteger(expiresAt) && expiresAt >= nowSeconds,
            ),
          );
          live[capability.nonce] = capability.expiresAt;
          await transaction.put(MAINTENANCE_NONCES_KEY, live);
          return true;
        },
      );
      return consumed ? capability : undefined;
    }

    async #authorizedRequest(
      request: Request,
      operation: MaintenanceCapabilityOperation,
    ): Promise<MaintenanceCapabilityClaims | undefined | false> {
      if (
        this.#env.FLEET_MAINTENANCE_CAPABILITIES !== 'required' &&
        request.headers.has(DEPLOYMENT_IDENTITY_HEADER)
      ) {
        await verifyDurableObjectDeploymentRequest(
          request,
          this.#state,
          this.#env,
        );
        return undefined;
      }
      await verifyDurableObjectDeploymentIdentity(this.#state, this.#env);
      return (await this.#authorizeCapability(request, operation)) ?? false;
    }

    async #response(
      payload: unknown,
      capability: MaintenanceCapabilityClaims | undefined,
    ): Promise<Response> {
      if (!capability) return json(payload);
      const secret = this.#env.MAINTENANCE_ADMIN_SECRET;
      if (!secret) return json({ error: 'maintenance unavailable' }, 503);
      const receipt = await mintMaintenanceReceipt(secret, capability, payload);
      const response = json(payload);
      response.headers.set(MAINTENANCE_RECEIPT_HEADER, receipt);
      return response;
    }

    #readUnreadableDeadlineCount() {
      const now = Date.now();
      const cached = this.#unreadableDeadlineCountCache;
      if (cached && now < cached.expiresAt) return cached.result;

      const result = countUnreadableExpiredRunDeadlines(this.#env.DB, {
        tablePrefix: storageTablePrefix,
        now: () => now,
      }).catch(() => ({ error: 'deadline-count-unavailable' }));
      this.#unreadableDeadlineCountCache = {
        expiresAt: now + MAINTENANCE_DEADLINE_COUNT_CACHE_MS,
        result,
      };
      return result;
    }

    async fetch(request: Request): Promise<Response> {
      try {
        this.#assertInstanceName();
        const path = new URL(request.url).pathname;
        if (request.method === 'POST' && path === '/ensure') {
          const authorized = await this.#authorizedRequest(
            request,
            'ensure-maintenance',
          );
          if (authorized === false) {
            return json({ error: 'authentication required' }, 401);
          }
          const now = Date.now();
          const health = await this.#health(now);
          const next = nextAlarmAt(health, intervals);
          await this.#persistAndArm(health, Math.max(now, next));
          return this.#response(
            { ...health, alarmAt: Math.max(now, next) },
            authorized,
          );
        }
        if (request.method === 'GET' && path === '/status') {
          const authorized = await this.#authorizedRequest(
            request,
            'maintenance-status',
          );
          if (authorized === false) {
            return json({ error: 'authentication required' }, 401);
          }
          const health = await this.#state.storage.get<MaintenanceHealth>(
            MAINTENANCE_HEALTH_KEY,
          );
          const unreadableExpiredRunDeadlines =
            await this.#readUnreadableDeadlineCount();
          return this.#response(
            {
              ...(health ?? {}),
              alarmAt: await this.#state.storage.getAlarm(),
              unreadableExpiredRunDeadlines,
            },
            authorized,
          );
        }
        return json({ error: 'not found' }, 404);
      } catch (error) {
        if (error instanceof DeploymentIdentityError) {
          return json({ error: 'deployment unavailable' }, 503);
        }
        console.error(
          JSON.stringify({
            type: 'maintenance-do-error',
            reason: hostErrorText(error, true),
          }),
        );
        return json({ error: 'internal error' }, 500);
      }
    }

    async alarm(): Promise<void> {
      this.#assertInstanceName();
      await verifyDurableObjectDeploymentIdentity(this.#state, this.#env);
      const now = Date.now();
      const health = await this.#health(now);
      let duty: MaintenanceDuty | undefined;
      let dueAt = Infinity;
      for (const candidate of DUTY_ORDER) {
        const candidateAt = nextAt(health, candidate);
        if (
          intervals[candidate] !== undefined &&
          candidateAt !== undefined &&
          candidateAt <= now &&
          candidateAt < dueAt
        ) {
          duty = candidate;
          dueAt = candidateAt;
        }
      }
      if (!duty) {
        await this.#persistAndArm(health, nextAlarmAt(health, intervals));
        return;
      }

      const interval = intervals[duty];
      if (interval === undefined) {
        throw new Error(`maintenance duty '${duty}' has no schedule`);
      }
      setNextAt(health, duty, advancePast(dueAt, interval, now));
      const followUpAt = nextAlarmAt(health, intervals);
      await this.#persistAndArm(
        health,
        hasDueDuty(health, intervals, now) ? now : followUpAt,
      );

      // Each duty carries the cursors it owns, so the call sits inside the
      // branch that builds it: the purge seam is required by its context type,
      // which a single call over the whole duty union cannot satisfy.
      let outcome: MaintenanceOutcome;
      if (duty === 'deadline') {
        const [deadlineCursor, storedUnreadableCursor] = await Promise.all([
          this.#state.storage.get<RunDeadlineCursor>(
            MAINTENANCE_DEADLINE_CURSOR_KEY,
          ),
          this.#state.storage.get<UnreadableRunDeadlineCursor | null>(
            MAINTENANCE_DEADLINE_UNREADABLE_CURSOR_KEY,
          ),
        ]);
        let unreadableDeadlineCursor = storedUnreadableCursor ?? undefined;
        outcome = await worker.runMaintenanceDuty(duty, this.#env, {
          ...(deadlineCursor ? { deadlineCursor } : {}),
          advanceDeadlineCursor: (cursor) =>
            this.#state.storage.transaction(async (transaction) => {
              await transaction.put(MAINTENANCE_DEADLINE_CURSOR_KEY, cursor);
            }),
          unreadableDeadlineCursor,
          advanceUnreadableDeadlineCursor: async (cursor) => {
            if (cursor === undefined && unreadableDeadlineCursor === undefined)
              return;
            await this.#state.storage.transaction((transaction) =>
              transaction.put(
                MAINTENANCE_DEADLINE_UNREADABLE_CURSOR_KEY,
                cursor ?? null,
              ),
            );
            unreadableDeadlineCursor = cursor;
          },
        });
      } else if (duty === 'purge') {
        const [
          storedRetentionCursor,
          boundReservationCursor,
          storedChildRunCursor,
        ] = await Promise.all([
          this.#state.storage.get<RunRetentionCursor>(
            MAINTENANCE_RUN_RETENTION_CURSOR_KEY,
          ),
          this.#state.storage.get<BoundReservationSettlementCursor | null>(
            boundReservationCursorKey,
          ),
          this.#state.storage.get<RunRetentionCursor['childRuns'] | null>(
            MAINTENANCE_CHILD_RUN_RETENTION_CURSOR_KEY,
          ),
        ]);
        const retentionCursor =
          storedRetentionCursor === undefined || storedChildRunCursor == null
            ? storedRetentionCursor
            : { ...storedRetentionCursor, childRuns: storedChildRunCursor };
        let childRunCursor = storedChildRunCursor ?? undefined;
        outcome = await worker.runMaintenanceDuty(duty, this.#env, {
          ...(retentionCursor === undefined ? {} : { retentionCursor }),
          boundReservationCursor: boundReservationCursor ?? undefined,
          advanceBoundReservationCursor: (cursor) =>
            this.#state.storage.transaction((transaction) =>
              transaction.put(boundReservationCursorKey, cursor ?? null),
            ),
          advanceRetentionCursor: async ({ childRuns, ...cursor }) => {
            await this.#state.storage.transaction(async (transaction) => {
              await transaction.put(
                MAINTENANCE_RUN_RETENTION_CURSOR_KEY,
                cursor,
              );
              // Older releases reject unrecognized fields in the run cursor.
              if (childRunCursor !== childRuns)
                await transaction.put(
                  MAINTENANCE_CHILD_RUN_RETENTION_CURSOR_KEY,
                  childRuns ?? null,
                );
            });
            childRunCursor = childRuns;
          },
        });
      } else {
        outcome = await worker.runMaintenanceDuty(duty, this.#env);
      }
      await this.#recordOutcome(duty, Date.now(), outcome);
    }
  };
}

function validTime(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
    ? value
    : undefined;
}

/** The health fields each duty owns. */
const DUTY_HEALTH_FIELDS = {
  deadline: {
    next: 'nextDeadlineAt',
    last: 'lastDeadlineAt',
    attempt: 'lastDeadlineAttemptAt',
    error: 'lastDeadlineError',
  },
  sweep: {
    next: 'nextSweepAt',
    last: 'lastSweepAt',
    attempt: 'lastSweepAttemptAt',
    error: 'lastSweepError',
  },
  purge: {
    next: 'nextPurgeAt',
    last: 'lastPurgeAt',
    attempt: 'lastPurgeAttemptAt',
    error: 'lastPurgeError',
  },
  tick: {
    next: 'nextTickAt',
    last: 'lastTickAt',
    attempt: 'lastTickAttemptAt',
    error: 'lastTickError',
  },
  notification: {
    next: 'nextNotificationAt',
    last: 'lastNotificationAt',
    attempt: 'lastNotificationAttemptAt',
    error: 'lastNotificationError',
  },
  humanNotification: {
    next: 'nextHumanNotificationAt',
    last: 'lastHumanNotificationAt',
    attempt: 'lastHumanNotificationAttemptAt',
    error: 'lastHumanNotificationError',
  },
  remoteStepRecovery: {
    next: 'nextRemoteStepRecoveryAt',
    last: 'lastRemoteStepRecoveryAt',
    attempt: 'lastRemoteStepRecoveryAttemptAt',
    error: 'lastRemoteStepRecoveryError',
  },
  remoteStepExpiry: {
    next: 'nextRemoteStepExpiryAt',
    last: 'lastRemoteStepExpiryAt',
    attempt: 'lastRemoteStepExpiryAttemptAt',
    error: 'lastRemoteStepExpiryError',
  },
} as const satisfies Record<
  MaintenanceDuty,
  {
    readonly next: keyof MaintenanceHealth;
    readonly last: keyof MaintenanceHealth;
    readonly attempt: keyof MaintenanceHealth;
    readonly error: keyof MaintenanceHealth;
  }
>;

function nextAt(
  health: MaintenanceHealth | undefined,
  duty: MaintenanceDuty,
): number | undefined {
  return health?.[DUTY_HEALTH_FIELDS[duty].next];
}

function lastAt(
  health: MaintenanceHealth | undefined,
  duty: MaintenanceDuty,
): number | undefined {
  return health?.[DUTY_HEALTH_FIELDS[duty].last];
}

function lastAttemptAt(
  health: MaintenanceHealth | undefined,
  duty: MaintenanceDuty,
): number | undefined {
  return health?.[DUTY_HEALTH_FIELDS[duty].attempt];
}

function lastError(
  health: MaintenanceHealth | undefined,
  duty: MaintenanceDuty,
): string | undefined {
  const value = health?.[DUTY_HEALTH_FIELDS[duty].error];
  return typeof value === 'string' && value.length > 0 ? value : undefined;
}

function setNextAt(
  health: MaintenanceHealth,
  duty: MaintenanceDuty,
  value: number,
): void {
  health[DUTY_HEALTH_FIELDS[duty].next] = value;
}

function setLastAt(
  health: MaintenanceHealth,
  duty: MaintenanceDuty,
  value: number,
): void {
  health[DUTY_HEALTH_FIELDS[duty].last] = value;
}

function setLastAttemptAt(
  health: MaintenanceHealth,
  duty: MaintenanceDuty,
  value: number,
): void {
  health[DUTY_HEALTH_FIELDS[duty].attempt] = value;
}

function setLastError(
  health: MaintenanceHealth,
  duty: MaintenanceDuty,
  value: string,
): void {
  const text = value.length > 0 ? value : 'unknown error';
  health[DUTY_HEALTH_FIELDS[duty].error] = text.slice(0, 1_024);
}

function clearLastError(
  health: MaintenanceHealth,
  duty: MaintenanceDuty,
): void {
  delete health[DUTY_HEALTH_FIELDS[duty].error];
}

function advancePast(dueAt: number, interval: number, now: number): number {
  return dueAt + (Math.floor((now - dueAt) / interval) + 1) * interval;
}

function hasDueDuty(
  health: MaintenanceHealth,
  intervals: Record<MaintenanceDuty, number | undefined>,
  now: number,
): boolean {
  return DUTY_ORDER.some((duty) => {
    const dueAt = nextAt(health, duty);
    return intervals[duty] !== undefined && dueAt !== undefined && dueAt <= now;
  });
}

function nextAlarmAt(
  health: MaintenanceHealth,
  intervals: Record<MaintenanceDuty, number | undefined>,
): number {
  const scheduled = DUTY_ORDER.flatMap((duty) => {
    const dueAt = nextAt(health, duty);
    return intervals[duty] !== undefined && dueAt !== undefined ? [dueAt] : [];
  });
  const next = Math.min(...scheduled);
  if (!Number.isFinite(next)) throw new Error('maintenance has no duties');
  return next;
}
