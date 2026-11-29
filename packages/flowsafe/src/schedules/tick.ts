// SPDX-License-Identifier: Apache-2.0

import {
  assertMutationEpoch,
  isRunStartPendingError,
  normalizeMutationEpoch,
} from '../do-runner/execution-admission.js';
// createScheduleTick. WE OWN THE TICK: a Durable Object alarm drives
// listDueSchedules -> CAS updateScheduleNextFire claim -> fire, bypassing
// core's pubsub worker loop entirely under the "one chokepoint, no second
// execution path" rule. It does not adopt core's pubsub-driven schedule worker.
//
// TARGET KINDS:
//  - WORKFLOW targets: mint a fresh path-safe runId and fire
//    through the host's run-start seam (topology.start / RunnerRuntime.start),
//    so the run inherits host-owned run ids, per-leg requestContext derivation,
//    and snapshot provenance. This is the fully-owned path.
//  - AGENT targets: `startAgent` routes the claimed target through the host's
//    runtime-driven thread DO. Without that seam, the tick retains the audited
//    `agent-target-unsupported` skip and never adopts core's worker.
//
// CAP: every unattended workflow start consults an INJECTABLE run-cap seam.
// The showcase's demo caps are one implementation. A capped deployment yields
// an audited skip and the schedule stays healthy: the CAS claim already
// advanced nextFireAt, so the capped fire is consumed without a hot retry.
//
// STORED-CONTEXT BARRIER: a schedule's stored WorkflowSchedule.requestContext
// is not forwarded verbatim into a fired leg. The tick strips the shared
// RESERVED_EXECUTION_CONTEXT_KEYS inventory before handing the remainder to the
// start seam. buildScheduledLegContext keeps stored context first and
// runtime-derived context last, so a reserved key that escapes stripping still
// loses to the runtime value. The DO target resolves this sanitized context
// from the prepared trigger snapshot. RunnerRuntime merges it below
// provider/runtime-derived values rather than trusting a forwarded body copy.

import { ScheduleInputSchema } from '@mastra/core/schedules';
import type {
  ApprovalRole,
  ResourceOwnershipStore,
} from '../approval-api/index.js';
import {
  admitsWorkAuthoring,
  type ExecutionFenceWiring,
  isPathSafeId,
  isReservedExecutionContextKey,
  RESERVED_EXECUTION_CONTEXT_KEYS,
  readExecutionFence,
  resolveScheduleStartOwner,
  stripReservedExecutionContext,
} from '../do-runner/index.js';
import {
  exceedsDepth,
  exceedsRunInputDepth,
  MAX_RUN_INPUT_DEPTH,
  runInputDepthMessage,
} from '../do-runner/run-input-depth.js';
import { isTerminalRunStatus } from '../do-runner/run-terminal-state.js';
import {
  nonnegativeSafeInteger,
  positiveSafeInteger,
} from '../numeric-config.js';
import {
  planScheduleFire,
  previewScheduleFires,
  type ScheduleFirePlan,
} from './fire-plan.js';
import {
  type FlowsafeSchedule,
  SCHEDULE_ADMISSION_MAX_RETRIES,
  type ScheduleOrigin,
  type ScheduleOverlapPolicy,
} from './schedule-extensions.js';
import {
  parseScheduleAgentDispatchReceipt,
  type Schedule,
  type ScheduleAgentDispatchReceipt,
  type ScheduleFireClaim,
  type ScheduleFireHold,
  type ScheduleFireSkip,
  type ScheduleTrigger,
} from './schedules-d1.js';
import {
  type ScheduleTargetPolicy,
  scheduleCreatorRole,
} from './target-policy.js';

/**
 * Compatibility alias for the former schedule-specific inventory. New code
 * should use RESERVED_EXECUTION_CONTEXT_KEYS from do-runner.
 */
export const RESERVED_SCHEDULE_CONTEXT_KEYS = RESERVED_EXECUTION_CONTEXT_KEYS;

/** Delegates schedule context admission to RESERVED_EXECUTION_CONTEXT_KEYS. */
export function isReservedScheduleContextKey(key: string): boolean {
  return isReservedExecutionContextKey(key);
}

/** Drop every reserved key from a stored schedule context (barrier b's core job). */
export function stripReservedScheduleContext(
  stored: Record<string, unknown> | undefined,
): Record<string, unknown> {
  return stripReservedExecutionContext(stored);
}

/**
 * Build a fired leg's context: the stored NON-reserved keys UNDER the
 * runtime-derived context. Stored values are spread first and runtime-derived
 * values last so the runtime value wins on any collision — the same
 * last-spread-wins ordering
 * #requestContextFor uses (runtime.ts:701). After stripping, the stored keys
 * share no key with the runtime-derived set (the reserved set IS the
 * runtime-owned set), so the order is defense-in-depth: a reserved key that ever
 * slipped the strip still loses. A pure helper a host applies when it seeds a
 * fired run's context from the tick-provided stored context.
 */
export function buildScheduledLegContext(
  stored: Record<string, unknown> | undefined,
  runtimeDerived: Record<string, unknown>,
): Record<string, unknown> {
  return { ...stripReservedScheduleContext(stored), ...runtimeDerived };
}

/** The storage subset the tick reads/writes (a subset of D1SchedulesStorage). */
export interface ScheduleTickStore {
  listDueSchedules(now: number, limit?: number): Promise<FlowsafeSchedule[]>;
  /** Active schedules with a held occurrence and a future `nextFireAt`. */
  listHeldSchedules?(now: number, limit?: number): Promise<FlowsafeSchedule[]>;
  getSchedule(id: string): Promise<Schedule | null>;
  claimScheduleFire(claim: ScheduleFireClaim): Promise<boolean>;
  /** Read a claim by ID when its write throws. */
  getTrigger?(
    scheduleId: string,
    triggerId: string,
  ): Promise<ScheduleTrigger | null>;
  holdScheduleFire?(hold: ScheduleFireHold): Promise<boolean>;
  /** Read the latest deferred or published dispatch, even after history expires. */
  latestDispatchedTrigger?(scheduleId: string): Promise<ScheduleTrigger | null>;
  /**
   * Atomically updates a due schedule and records a skipped fire. Persist
   * `admissionRefusals` and `nominalFireAt` and return them from
   * `listDueSchedules`. Repeated admission outages use the same trigger ID for
   * the occurrence. Update its latest refusal time and increment
   * `metadata.unavailableAttempts`.
   *
   * Without this method, refused fires stay due and occupy slots in later
   * `listDueSchedules` pages.
   */
  skipScheduleFire?(skip: ScheduleFireSkip): Promise<boolean>;
  /** Settle a trigger while preserving its claimed schedule origin. */
  recordTrigger(trigger: ScheduleTrigger): Promise<void>;
  /** Merge reconciliation metadata without replacing target-owned dispatch state. */
  touchDeferredTrigger(
    id: string,
    scheduleId: string,
    error: string | undefined,
    metadata: Record<string, unknown>,
  ): Promise<void>;
  /**
   * Records a confirmed failure while the trigger is deferred, merges `metadata`
   * into stored metadata, and resolves true when a row changes. A trigger whose
   * target has settled a receipt stays unchanged.
   */
  failDeferredTrigger(
    id: string,
    scheduleId: string,
    error: string,
    metadata: Record<string, unknown>,
  ): Promise<boolean>;
  listDeferredTriggers(limit?: number): Promise<ScheduleTrigger[]>;
}

/** Ownership-bearing workflow dispatch input. A schedule-aware host adapter
 * must resolve `scheduleId` to its registered owner before starting `runId`.
 */
export interface ScheduleTickStartInput {
  mutationEpoch?: number;
  scheduleId: string;
  readonly schedule: ScheduleOrigin;
  /** Prepared trigger that authorizes this one fire. */
  dispatchId: string;
  workflowId: string;
  runId: string;
  inputData: unknown;
  initialState: unknown;
  requestContext: Record<string, unknown>;
}

/** The required schedule-aware workflow run-start seam. */
export type ScheduleTickStart = (
  input: ScheduleTickStartInput,
) => Promise<{ runId: string; status?: string }>;

export type AgentScheduleTarget = Extract<
  Schedule['target'],
  { type: 'agent' }
>;
export type WorkflowScheduleTarget = Extract<
  Schedule['target'],
  { type: 'workflow' }
>;
export type ScheduleStartSourceTarget =
  | WorkflowScheduleTarget
  | AgentScheduleTarget;

export interface ScheduleTickStartAgentInput {
  mutationEpoch?: number;
  /** The schedule whose owner must own all resources minted by this fire. */
  scheduleId: string;
  readonly schedule: ScheduleOrigin;
  /** Prepared trigger that authorizes this one fire. */
  dispatchId: string;
  target: AgentScheduleTarget;
  /** Infrastructure-verified tag for audit attribution. */
  deploymentTag?: string;
  runId: string;
  /** Stable target DO address, including for an unthreaded fire. */
  topologyThreadId: string;
  threaded: boolean;
  entryPath: 'schedule.fire';
  requestContext: Record<string, unknown>;
  streamRequestContext: Record<string, unknown>;
  /** JSON-safe provider options with authoritative schedule correlation. */
  providerOptions: Record<string, unknown>;
}

/**
 * Runtime-driven agent start for a threadless target. A startAgent that throws
 * for a non-2xx response carries the status answered by the thread Durable
 * Object's start route as a numeric `status` property. An adapter that reaches
 * the route through another hop must not forward that hop's own status as a
 * refusal. A startAgent that starts the agent through `RunnerRuntime` in
 * process can let the runtime's refusal escape: it carries the status the run
 * object answers it with. Statuses 400, 403, 404 and 422 fail this fire, and the schedule keeps
 * firing, once {@link ScheduleTickStatus} states that the run does not exist,
 * at that fire or on a later pass. A lookup that returns `undefined` fails the
 * fire after any other failure too, and one that returns a run resolves the
 * fire from it; one that throws with `status` 404 fails it once the fire is an
 * hour old, and any other answer leaves the fire deferred for later
 * reconciliation.
 */
export type ScheduleTickStartAgent = (
  input: ScheduleTickStartAgentInput,
) => Promise<{ runId: string; status?: string }>;

export interface ScheduleTickSignalAgentInput
  extends ScheduleTickStartAgentInput {
  threaded: true;
}

/**
 * Target-thread signal dispatch. Direct starts are reserved for threadless targets.
 * A signalAgent that throws for a non-2xx response carries the status answered by
 * the thread Durable Object's signal route as a numeric `status` property.
 * An adapter that reaches the route through another hop must not forward that
 * hop's own status as a refusal. Statuses 400, 403, 404 and 422, which includes
 * a signal content denial, fail this fire, and the schedule keeps firing,
 * unless the target already stored a receipt for the fire, which then decides
 * it. Any other failure is retried on a later pass. A signalAgent that calls
 * the thread host in process and lets a runtime refusal escape fails the fire
 * when the refusal's `status`, the one the run object answers it with, is 400
 * or 404, while the same refusal through a thread object's signal route
 * answers 502 and is retried. The 404
 * classification assumes D1 reads see the tick's own writes, using the default
 * primary-consistent D1 access without read-replication sessions.
 */
export type ScheduleTickSignalAgent = (
  input: ScheduleTickSignalAgentInput,
) => Promise<ScheduleAgentDispatchReceipt>;

/**
 * Authorize durable persistence requested by a schedule while keeping the
 * executing principal as SYSTEM. The schedule and its fixed thread/resource
 * must share one committed registered owner.
 */
export async function canPersistScheduledAgentSignal(
  store: ScheduleStartSource,
  resources: Pick<ResourceOwnershipStore, 'owner'>,
  input: {
    scheduleId: string;
    dispatchId: string;
    runId: string;
    agentId: string;
    threadId: string;
    resourceId: string;
  },
): Promise<boolean> {
  return (
    (await resolveScheduleStartOwner(
      store,
      resources,
      input.scheduleId,
      input.dispatchId,
      input.runId,
      {
        type: 'agent',
        mode: 'threaded-signal',
        agentId: input.agentId,
        threadId: input.threadId,
        resourceId: input.resourceId,
      },
    )) !== undefined
  );
}

export type ScheduleTickDispatchRef =
  | {
      scheduleId: string;
      dispatchId: string;
      target: 'workflow';
      workflowId: string;
      runId: string;
      /** Canonical target snapshot claimed for this exact fire. */
      workflowTarget: WorkflowScheduleTarget;
    }
  | {
      scheduleId: string;
      dispatchId: string;
      target: 'agent';
      agentId: string;
      threadId: string;
      runId: string;
      mode: 'start';
      /** Canonical target snapshot claimed for this exact fire. */
      agentTarget: AgentScheduleTarget;
    }
  | {
      scheduleId: string;
      dispatchId: string;
      target: 'agent';
      agentId: string;
      threadId: string;
      runId: string;
      mode: 'signal';
      /** Canonical target needed to retry an indeterminate at-least-once dispatch. */
      agentTarget: AgentScheduleTarget;
    };

export interface ScheduleTickStatusResult {
  runId?: string;
  status?: string;
  /** Status in the agent topology's threadless start envelope. */
  summary?: { status?: string };
  dispatchReceipt?: ScheduleAgentDispatchReceipt;
}

/**
 * The target's answer for the run a fire dispatched, read after the dispatch
 * failed and on each reconcile pass. `undefined` states that the target holds
 * no such run, and the tick records the fire `failed`. A throw with a numeric
 * `status` of 404 states the same for a threadless agent start. The tick
 * records such a fire `failed` on that answer when the target refused the start
 * with 400, 403, 404 or 422, and otherwise on the first such answer once the
 * fire is an hour old. A threaded signal the target refused with one of those
 * statuses is recorded `failed` whatever the lookup throws, unless the target
 * already stored a receipt for the fire, which then decides it. Any other
 * throw, including a 404 for a workflow or threaded dispatch, leaves the
 * dispatch indeterminate: the fire stays deferred, and a reconcile pass sends a
 * threaded signal again unless the throw carries `status` 503 with
 * `reason.code` `RUN_START_PENDING`. An adapter that reaches the thread Durable
 * Object through another hop must answer with the thread object's own status,
 * never that hop's: a relayed 404 fails a threadless start that is an hour old.
 * A reconcile pass also looks up a dispatch stored with a target nested past
 * the run-input bound, which only an earlier version stores; it never sends
 * such a dispatch again, resolves the fire from the answer, and records it
 * `failed` when the lookup throws.
 */
export type ScheduleTickStatus = (
  input: ScheduleTickDispatchRef,
) => Promise<ScheduleTickStatusResult | undefined>;

export type ScheduleAdmissionTarget =
  | { readonly kind: 'workflow'; readonly workflowId: string }
  | {
      readonly kind: 'agent';
      readonly agentId: string;
      readonly threadId?: string;
    };

export interface ScheduleRunCapInput {
  readonly schedule: ScheduleOrigin;
  readonly target: ScheduleAdmissionTarget;
  readonly dispatchId: string;
}

/** Return false to skip an unattended workflow or threadless agent start. */
export type ScheduleTickRunCap = (
  input: ScheduleRunCapInput,
) => boolean | Promise<boolean>;

export interface ScheduleAdmissionInput extends ScheduleRunCapInput {
  readonly deploymentTag?: string;
}

export type ScheduleAdmission =
  | { readonly admit: true }
  | {
      readonly admit: false;
      readonly reason: string;
      readonly pause?: boolean;
      readonly retryAt?: number;
    };

export type ScheduleAdmissionHook = (
  input: ScheduleAdmissionInput,
) => ScheduleAdmission | Promise<ScheduleAdmission>;

/** Outcome of one due-schedule fire attempt in a tick pass. */
export type ScheduleFireOutcome =
  | 'published' // a workflow run was dispatched
  | 'succeeded' // a threaded schedule woke an idle run
  | 'delivered' // a threaded schedule joined an active run
  | 'persisted' // a threaded schedule durably queued its signal
  | 'discarded' // a threaded schedule deliberately dropped its signal
  | 'deferred' // dispatch may have committed; status reconciliation will decide
  | 'skipped' // the fire was refused or deliberately dropped
  | 'failed' // invalid stored target OR the start seam threw
  | 'lost'; // the row advanced, paused, or disappeared before the claim

/** The structured audit event a tick emits per fire attempt (accepted OR not). */
export interface ScheduleTickAuditEvent {
  type: 'schedule.fire';
  scheduleId: string;
  /** Infrastructure-verified deployment tag for audit attribution. */
  deploymentTag?: string;
  /**
   * The fire's target kind, with `workflow` as the audit label for an unknown
   * kind. A deferred fire settled without a dispatch record that parses names
   * its schedule's target as the store reads it at settlement.
   */
  target: 'workflow' | 'agent';
  outcome: ScheduleFireOutcome;
  /** The minted runId for a published fire. */
  runId?: string;
  /** Present for non-published outcomes: the structured reason. */
  reason?: string;
  timestamp: string;
}

/** The audit seam — a host bridges this to its AuditLogger / SIEM sink. */
export type ScheduleTickAuditSink = (
  event: ScheduleTickAuditEvent,
) => void | Promise<void>;

export interface ScheduleTickOptions {
  /** Trusted deployment epoch captured synchronously at each tick entry. */
  mutationEpoch?: number | (() => unknown);
  /** The schedules store (a D1SchedulesStorage) the tick claims + records over. */
  store: ScheduleTickStore;
  /** Reads the committed resource owner for the fire's origin snapshot. */
  ownership?: Pick<ResourceOwnershipStore, 'owner'>;
  /** The same catalog policy enforced at create/update, rechecked per fire. */
  targetPolicy: ScheduleTargetPolicy;
  /** A schedule-aware run-start adapter that preserves registered ownership. */
  start: ScheduleTickStart;
  /** Runtime-driven agent start. Absent preserves the guarded skip. */
  startAgent?: ScheduleTickStartAgent;
  /** Thread-targeted dispatch through {@link ScheduleTickSignalAgent}. */
  signalAgent?: ScheduleTickSignalAgent;
  /** Authoritative target status for overlap and dispatch reconciliation. */
  status: ScheduleTickStatus;
  /** Default for workflow and threadless agent cron schedules without a policy. */
  defaultOverlapPolicy?: ScheduleOverlapPolicy;
  /** Positive safe integer in milliseconds for overlap status reads. Default 5,000. */
  statusTimeoutMs?: number;
  /** Infrastructure-verified deployment tag for audit attribution. */
  deploymentTag?: string;
  /**
   * Decides whether to fire after target preflight and before the claim. The
   * hook may receive a dispatch ID that is never claimed. It must be side-effect
   * free or idempotent per (schedule ID, scheduled fire time).
   */
  admit?: ScheduleAdmissionHook;
  /** Positive safe integer in milliseconds. Default 5,000. */
  admitTimeoutMs?: number;
  /**
   * Positive safe integer in milliseconds for processing due fires after
   * deferred reconciliation when `admit` is set. Default 30,000.
   */
  passBudgetMs?: number;
  /** The deployment run cap. Absent means uncapped. */
  runCap?: ScheduleTickRunCap;
  /**
   * Every fire attempt is audited through this (accepted OR skipped/failed),
   * except a deferred fire settled without a dispatch record that parses
   * whose schedule is not stored or cannot be read, and a lost claim whose
   * schedule cannot be read: the tick logs `schedule-tick-bookkeeping-error`
   * for them instead. Absent ⇒ no audit.
   */
  audit?: ScheduleTickAuditSink;
  /**
   * The deployment execution fence, read ONCE per pass and BEFORE any CAS
   * claim, or `'none'` for a tick with no database behind it.
   *
   * REQUIRED, and this is the option the requirement exists for: a fenced pass
   * must do nothing at all, because claiming a fire it will not run CONSUMES it
   * — the claim advances `nextFireAt` — and the fenced runtime then refuses the
   * start, so the fire is lost rather than deferred. A host that wires the
   * runtime's fence but forgets this one gets exactly that, and nothing reports
   * it. See ExecutionFenceWiring.
   */
  executionFence: ExecutionFenceWiring;
  /**
   * Max due and held schedules processed per tick pass. Must be a nonnegative safe
   * integer; zero is an intentional no-op. Default 100.
   */
  limit?: number;
  /** Clock override for tests. */
  now?: () => number;
}

/** Per-pass tally the tick returns for its maintenance log line. */
export interface ScheduleTickResult {
  /** Due and held schedules the pass selected. */
  due: number;
  /** Workflow or agent runs dispatched, counted once the pass records the fire. */
  fired: number;
  /** Fires skipped before dispatch or deliberately dropped at the target. */
  skipped: number;
  /** Errors (invalid target + start threw); the schedule was still advanced. */
  failed: number;
  /** Fires whose trigger stays deferred after this pass; a later pass reconciles them. */
  deferred: number;
  /** Earlier deferred triggers this pass settled. */
  reconciled: number;
  /** CAS claims lost because the row advanced, paused, or disappeared. */
  lost: number;
}

function mintPathSafeId(label: string): string {
  const id = crypto.randomUUID();
  if (!isPathSafeId(id)) {
    throw new Error(`${label}: generated id must be URL-path-safe`);
  }
  return id;
}

function contextObject(
  value: unknown,
): Record<string, unknown> | undefined | null {
  if (value === undefined) return undefined;
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return null;
  }
  return value as Record<string, unknown>;
}

/**
 * The first part of a stored schedule target nested past MAX_RUN_INPUT_DEPTH,
 * named as a refusal names it. A fire's dispatch record embeds the target in
 * trigger metadata that SQLite's JSON functions read. The whole-target bound
 * sits four levels above the run-input bound, the depth of the deepest field
 * named here, so a field a later Core version adds cannot pass unbounded.
 */
export function deepScheduleTargetField(target: unknown): string | undefined {
  const stored = contextObject(target) ?? {};
  const values = (field: string, value: unknown): Array<[string, unknown]> =>
    Object.values(contextObject(value) ?? {}).map((item) => [field, item]);
  const streamOptions = contextObject(
    contextObject(stored.ifIdle)?.streamOptions,
  );
  const fields: Array<[string, unknown]> = [
    ['inputData', stored.inputData],
    ['initialState', stored.initialState],
    ...values('a requestContext value', stored.requestContext),
    ...values('a providerOptions value', stored.providerOptions),
    ...values(
      'an ifIdle.streamOptions.requestContext value',
      streamOptions?.requestContext,
    ),
  ];
  const deep = fields.find(([, value]) => exceedsRunInputDepth(value));
  if (deep) return deep[0];
  return exceedsDepth(target, MAX_RUN_INPUT_DEPTH + 4)
    ? 'the schedule target'
    : undefined;
}

function normalizeAndSanitizeWorkflowTarget(
  stored: WorkflowScheduleTarget,
): WorkflowScheduleTarget | undefined {
  if (!isPathSafeId(stored.workflowId)) return undefined;
  const requestContext = contextObject(stored.requestContext);
  if (requestContext === null) return undefined;
  return {
    type: 'workflow',
    workflowId: stored.workflowId,
    ...(stored.inputData !== undefined ? { inputData: stored.inputData } : {}),
    ...(stored.initialState !== undefined
      ? { initialState: stored.initialState }
      : {}),
    ...(requestContext !== undefined
      ? { requestContext: stripReservedScheduleContext(requestContext) }
      : {}),
  };
}

export function normalizeAndSanitizeAgentTarget(
  scheduleId: string,
  stored: AgentScheduleTarget,
): AgentScheduleTarget | undefined {
  if (
    !isPathSafeId(stored.agentId) ||
    typeof stored.prompt !== 'string' ||
    stored.prompt.length === 0 ||
    (stored.name !== undefined && typeof stored.name !== 'string')
  ) {
    return undefined;
  }
  const legacyContext = contextObject(stored.requestContext);
  if (legacyContext === null) return undefined;

  const rawIdle = stored.ifIdle;
  let normalizedIdle = rawIdle;
  if (
    rawIdle !== undefined &&
    typeof rawIdle === 'object' &&
    rawIdle !== null &&
    !Array.isArray(rawIdle) &&
    rawIdle.streamOptions !== undefined
  ) {
    const rawStreamOptions = rawIdle.streamOptions;
    if (
      typeof rawStreamOptions !== 'object' ||
      rawStreamOptions === null ||
      Array.isArray(rawStreamOptions)
    ) {
      return undefined;
    }
    const streamContext = contextObject(rawStreamOptions.requestContext);
    if (streamContext === null) return undefined;
    normalizedIdle = {
      ...rawIdle,
      streamOptions: {
        ...rawStreamOptions,
        ...(streamContext !== undefined
          ? {
              requestContext: stripReservedScheduleContext(streamContext),
            }
          : {}),
      },
    };
  }

  const parsed = ScheduleInputSchema.safeParse({
    scheduleId,
    agentId: stored.agentId,
    prompt: stored.prompt,
    threadId: stored.threadId,
    resourceId: stored.resourceId,
    signalType: stored.signalType,
    tagName: stored.tagName,
    attributes: stored.attributes,
    providerOptions: stored.providerOptions,
    ifActive: stored.ifActive,
    ifIdle: normalizedIdle,
  });
  if (!parsed.success) return undefined;

  const {
    scheduleId: _scheduleId,
    agentId,
    prompt,
    ...runtimeFields
  } = parsed.data;
  if (
    (runtimeFields.threadId !== undefined &&
      !isPathSafeId(runtimeFields.threadId)) ||
    (runtimeFields.resourceId !== undefined &&
      !isPathSafeId(runtimeFields.resourceId)) ||
    (runtimeFields.threadId !== undefined &&
      runtimeFields.resourceId === undefined) ||
    (runtimeFields.threadId === undefined &&
      (runtimeFields.resourceId !== undefined ||
        runtimeFields.signalType !== undefined ||
        runtimeFields.ifActive !== undefined ||
        runtimeFields.ifIdle !== undefined))
  ) {
    return undefined;
  }
  return {
    type: 'agent',
    agentId,
    prompt,
    ...(stored.name !== undefined ? { name: stored.name } : {}),
    ...runtimeFields,
    ...(legacyContext !== undefined
      ? { requestContext: stripReservedScheduleContext(legacyContext) }
      : {}),
  };
}

function agentScheduleProviderOptions(
  scheduleId: string,
  target: AgentScheduleTarget,
): Record<string, unknown> {
  const base = target.providerOptions ?? {};
  const mastra =
    typeof base.mastra === 'object' &&
    base.mastra !== null &&
    !Array.isArray(base.mastra)
      ? (base.mastra as Record<string, unknown>)
      : {};
  return {
    ...base,
    mastra: {
      ...mastra,
      schedule: {
        scheduleId,
        ...(target.threadId !== undefined ? { threadId: target.threadId } : {}),
      },
    },
  };
}

/**
 * Parse a stored dispatch reference and report whether its target nests past
 * the run-input bound.
 */
function storedDispatchRef(
  value: unknown,
): { ref: ScheduleTickDispatchRef; deep: boolean } | undefined {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    return undefined;
  }
  const candidate = value as Record<string, unknown>;
  if (
    !isPathSafeId(candidate.scheduleId) ||
    !isPathSafeId(candidate.dispatchId) ||
    !isPathSafeId(candidate.runId)
  ) {
    return undefined;
  }
  if (candidate.target === 'workflow' && isPathSafeId(candidate.workflowId)) {
    const stored = candidate.workflowTarget;
    if (
      stored === null ||
      typeof stored !== 'object' ||
      Array.isArray(stored) ||
      (stored as { type?: unknown }).type !== 'workflow'
    ) {
      return undefined;
    }
    const workflowTarget = normalizeAndSanitizeWorkflowTarget(
      stored as WorkflowScheduleTarget,
    );
    if (!workflowTarget || workflowTarget.workflowId !== candidate.workflowId) {
      return undefined;
    }
    return {
      ref: {
        scheduleId: candidate.scheduleId,
        dispatchId: candidate.dispatchId,
        target: 'workflow',
        workflowId: candidate.workflowId,
        runId: candidate.runId,
        workflowTarget,
      },
      deep: deepScheduleTargetField(stored) !== undefined,
    };
  }
  if (
    candidate.target !== 'agent' ||
    !isPathSafeId(candidate.agentId) ||
    !isPathSafeId(candidate.threadId) ||
    (candidate.mode !== 'start' && candidate.mode !== 'signal')
  ) {
    return undefined;
  }
  const stored = candidate.agentTarget;
  if (
    stored === null ||
    typeof stored !== 'object' ||
    Array.isArray(stored) ||
    (stored as { type?: unknown }).type !== 'agent'
  ) {
    return undefined;
  }
  const agentTarget = normalizeAndSanitizeAgentTarget(
    candidate.scheduleId,
    stored as AgentScheduleTarget,
  );
  if (
    !agentTarget ||
    agentTarget.agentId !== candidate.agentId ||
    (candidate.mode === 'start' && agentTarget.threadId !== undefined) ||
    (candidate.mode === 'signal' && agentTarget.threadId !== candidate.threadId)
  ) {
    return undefined;
  }
  return {
    ref: {
      scheduleId: candidate.scheduleId,
      dispatchId: candidate.dispatchId,
      target: 'agent',
      agentId: candidate.agentId,
      threadId: candidate.threadId,
      runId: candidate.runId,
      mode: candidate.mode,
      agentTarget,
    },
    deep: deepScheduleTargetField(stored) !== undefined,
  };
}

/** A stored dispatch reference a dispatch path may send or execute. */
function scheduleTickDispatchRef(
  value: unknown,
): ScheduleTickDispatchRef | undefined {
  const stored = storedDispatchRef(value);
  return stored?.deep ? undefined : stored?.ref;
}

/** A dispatch reference without its target snapshot. */
function dispatchIdentifiers(
  ref: ScheduleTickDispatchRef,
): Record<string, unknown> {
  if (ref.target === 'workflow') {
    const { workflowTarget: _target, ...identifiers } = ref;
    return identifiers;
  }
  const { agentTarget: _target, ...identifiers } = ref;
  return identifiers;
}

/** Narrow prepared-trigger read required by target-side schedule dispatch. */
export interface ScheduleStartSourceStore {
  getClaimedScheduleDispatch(
    scheduleId: string,
    dispatchId: string,
    runId: string,
  ): Promise<ScheduleTrigger | null>;
}

/** Target-side source consumed structurally by run and thread Durable Objects. */
export interface ScheduleStartSource {
  resolveScheduleTarget(
    scheduleId: string,
    dispatchId: string,
    runId: string,
  ): Promise<ScheduleStartSourceTarget | undefined>;
  resolveScheduleOrigin?(
    scheduleId: string,
    dispatchId: string,
    runId: string,
  ): Promise<ScheduleOrigin | undefined>;
}

function storedScheduleOrigin(
  trigger: ScheduleTrigger,
): ScheduleOrigin | undefined {
  const origin = contextObject(trigger.metadata?.scheduleOrigin);
  if (
    origin?.id === trigger.scheduleId &&
    origin.scheduledFireAt === trigger.scheduledFireAt &&
    (origin.timing === 'cron' || origin.timing === 'at')
  ) {
    return origin as unknown as ScheduleOrigin;
  }
}

/**
 * Resolve the canonical target snapshot bound to one atomically claimed fire.
 * A reusable schedule id alone never authorizes a start.
 */
export function createScheduleStartSource(
  store: ScheduleStartSourceStore,
): Required<ScheduleStartSource> {
  const resolve = async (
    scheduleId: string,
    dispatchId: string,
    runId: string,
  ) => {
    const trigger = await store.getClaimedScheduleDispatch(
      scheduleId,
      dispatchId,
      runId,
    );
    const metadata = trigger?.metadata;
    if (
      trigger?.id !== dispatchId ||
      trigger.scheduleId !== scheduleId ||
      trigger.runId !== runId ||
      trigger.outcome !== 'deferred' ||
      !metadata ||
      !['prepared', 'executing', 'settled'].includes(
        String(metadata.dispatchState),
      )
    ) {
      return undefined;
    }
    const ref = scheduleTickDispatchRef(metadata.dispatchRef);
    if (
      !ref ||
      ref.scheduleId !== scheduleId ||
      ref.dispatchId !== dispatchId ||
      ref.runId !== runId
    ) {
      return undefined;
    }
    return { trigger, ref };
  };
  return {
    async resolveScheduleTarget(scheduleId, dispatchId, runId) {
      const resolved = await resolve(scheduleId, dispatchId, runId);
      if (!resolved) return undefined;
      const { ref } = resolved;
      return ref.target === 'workflow'
        ? ref.workflowTarget
        : {
            ...ref.agentTarget,
            providerOptions: agentScheduleProviderOptions(
              scheduleId,
              ref.agentTarget,
            ),
          };
    },
    async resolveScheduleOrigin(scheduleId, dispatchId, runId) {
      const resolved = await resolve(scheduleId, dispatchId, runId);
      return resolved && storedScheduleOrigin(resolved.trigger);
    },
  };
}

function statusOf(error: unknown): unknown {
  try {
    if (error === null || typeof error !== 'object') return undefined;
    return (error as { status?: unknown }).status;
  } catch {
    return undefined;
  }
}

/**
 * A refusal status a retry does not change. It does not say the host stored no
 * run: a 422 can follow an engine that entered and a 400 can follow admission,
 * so a start also needs the run's status lookup to state that the run is absent.
 */
function isPermanentDispatchError(error: unknown): boolean {
  const status = statusOf(error);
  return status === 400 || status === 403 || status === 404 || status === 422;
}

function auditTargetOfKind(kind: unknown): ScheduleTickAuditEvent['target'] {
  return kind === 'agent' ? 'agent' : 'workflow';
}

/**
 * The audit target of a fire settled without a dispatch record that parses:
 * its schedule's stored kind mapped as auditTargetOfKind maps it, or
 * `undefined` for a schedule that is not stored.
 */
function scheduleAuditTarget(
  schedule: Schedule | null,
): ScheduleTickAuditEvent['target'] | undefined {
  return schedule ? auditTargetOfKind(schedule.target.type) : undefined;
}

/**
 * Age at which a lookup's 404 decides a threadless agent start the target did
 * not refuse. The tick sends a start only at its fire, and the target commits
 * an admitted start's run ownership, or its start recovery resolves the start,
 * well within this age. Settling the fire also ends the target's admission of a
 * late start.
 */
const UNRESOLVED_START_SETTLE_MS = 60 * 60_000;

/** The tally an outcome counts under: an outcome that ran nothing is skipped. */
function outcomeCounter(outcome: ScheduleFireOutcome): 'fired' | 'skipped' {
  return outcome === 'persisted' ||
    outcome === 'discarded' ||
    outcome === 'skipped'
    ? 'skipped'
    : 'fired';
}

const DEADLINE_EXPIRED = Symbol('deadline-expired');

async function withDeadline<T>(
  call: () => T | Promise<T>,
  deadline: number,
): Promise<T | typeof DEADLINE_EXPIRED> {
  if (performance.now() >= deadline) return DEADLINE_EXPIRED;
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const expired = new Promise<typeof DEADLINE_EXPIRED>((resolve) => {
      const expire = (): void => {
        const remaining = deadline - performance.now();
        if (remaining <= 0) {
          resolve(DEADLINE_EXPIRED);
          return;
        }
        // Timers backed by a signed 32-bit delay wrap or shorten larger values.
        timer = setTimeout(
          expire,
          Math.min(Math.ceil(remaining), 2_147_483_647),
        );
      };
      expire();
    });
    const value = await Promise.race([call(), expired]);
    return performance.now() < deadline ? value : DEADLINE_EXPIRED;
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

function normalizeAdmission(value: unknown): ScheduleAdmission | undefined {
  const decision = contextObject(value);
  if (!decision) return undefined;
  const { admit } = decision;
  if (admit === true) return { admit: true };
  const { reason, pause, retryAt } = decision;
  if (
    admit !== false ||
    typeof reason !== 'string' ||
    (pause !== undefined && typeof pause !== 'boolean') ||
    (retryAt !== undefined &&
      (typeof retryAt !== 'number' || !Number.isFinite(retryAt)))
  ) {
    return undefined;
  }
  return {
    admit: false,
    reason:
      reason.length === 0 || reason.length > 64 || /[^a-z0-9._:-]/u.test(reason)
        ? 'admission-invalid-reason'
        : reason,
    ...(pause === undefined ? {} : { pause }),
    ...(retryAt === undefined ? {} : { retryAt: Math.round(retryAt) }),
  };
}

type TargetPreflight =
  | { target: AgentScheduleTarget | WorkflowScheduleTarget }
  | { reason: string; error: string };

function scheduleAdmissionTarget(
  target: AgentScheduleTarget | WorkflowScheduleTarget,
): ScheduleAdmissionTarget {
  return target.type === 'agent'
    ? {
        kind: 'agent',
        agentId: target.agentId,
        ...(target.threadId === undefined ? {} : { threadId: target.threadId }),
      }
    : { kind: 'workflow', workflowId: target.workflowId };
}

interface ScheduleTickPass {
  readonly deadline: number;
  admissionTimedOut: boolean;
}

/**
 * Build the schedule tick: a `() => Promise<ScheduleTickResult>` a host slots
 * into its alarm dispatch as its OWN failure-isolated duty (own try/catch, own
 * log line — the purge-availability lesson). Each due schedule is processed
 * independently: one bad row (a start throw, a corrupt cron) is contained and the
 * rest still fire.
 */
export function createScheduleTick(
  options: ScheduleTickOptions,
): () => Promise<ScheduleTickResult> {
  const { store, start, admit, defaultOverlapPolicy } = options;
  if (
    defaultOverlapPolicy !== undefined &&
    defaultOverlapPolicy !== 'allow' &&
    defaultOverlapPolicy !== 'skip' &&
    defaultOverlapPolicy !== 'queue_one'
  ) {
    throw new RangeError(
      'defaultOverlapPolicy must be allow, skip, or queue_one',
    );
  }
  const now = options.now ?? Date.now;
  const limit = nonnegativeSafeInteger(
    options.limit ?? 100,
    'schedule tick limit',
  );
  const admitTimeoutMs = positiveSafeInteger(
    options.admitTimeoutMs ?? 5_000,
    'schedule tick admission timeout',
  );
  const statusTimeoutMs = positiveSafeInteger(
    options.statusTimeoutMs ?? 5_000,
    'schedule tick overlap status timeout',
  );
  const passBudgetMs = positiveSafeInteger(
    options.passBudgetMs ?? 30_000,
    'schedule tick pass budget',
  );

  const audit = async (
    event: Omit<ScheduleTickAuditEvent, 'type' | 'timestamp'>,
  ): Promise<void> => {
    if (!options.audit) return;
    await options.audit({
      type: 'schedule.fire',
      timestamp: new Date().toISOString(),
      ...(options.deploymentTag !== undefined
        ? { deploymentTag: options.deploymentTag }
        : {}),
      ...event,
    });
  };

  const logBookkeepingError = (
    scheduleId: string,
    runId: string | undefined,
    error: unknown,
  ): void => {
    console.error(
      JSON.stringify({
        type: 'schedule-tick-bookkeeping-error',
        scheduleId,
        runId,
        error: error instanceof Error ? error.message : String(error),
      }),
    );
  };

  const triggerMetadata = (
    extra: Record<string, unknown> = {},
  ): Record<string, unknown> => ({
    ...(options.deploymentTag !== undefined
      ? { deploymentTag: options.deploymentTag }
      : {}),
    ...extra,
  });

  const auditOrLog = async (
    event: Omit<ScheduleTickAuditEvent, 'type' | 'timestamp'>,
    runId: string | undefined,
  ): Promise<void> => {
    try {
      await audit(event);
    } catch (error) {
      logBookkeepingError(event.scheduleId, runId, error);
    }
  };

  /**
   * Writes a trigger, then counts the fire under `counter` and audits it. A
   * failed write counts the fire as deferred, because its trigger stays
   * deferred for a later pass, and a failed audit changes no count. Resolves
   * to whether the write changed the trigger; a write that resolves `false`
   * changed nothing and counts nothing.
   */
  const settleTrigger = async (
    result: ScheduleTickResult,
    write: () => Promise<unknown>,
    counter: 'fired' | 'skipped' | 'failed',
    event: Omit<ScheduleTickAuditEvent, 'type' | 'timestamp'>,
    logRunId: string | undefined,
  ): Promise<boolean> => {
    let changed: unknown;
    try {
      changed = await write();
    } catch (error) {
      result.deferred += 1;
      logBookkeepingError(event.scheduleId, logRunId, error);
      return false;
    }
    if (changed === false) return false;
    result[counter] += 1;
    await auditOrLog(event, logRunId);
    return true;
  };

  const recordResolvedDispatch = (
    ref: ScheduleTickDispatchRef,
    trigger: ScheduleTrigger,
    summary: ScheduleTickStatusResult | undefined,
    result: ScheduleTickResult,
    recordedRef: Record<string, unknown> = ref,
  ): Promise<boolean> => {
    const published = summary !== undefined;
    const receipt = summary?.dispatchReceipt;
    const outcome = receipt?.outcome ?? (published ? 'published' : 'failed');
    const resolvedRunId = receipt?.runId ?? summary?.runId ?? ref.runId;
    const { error: priorError, ...resolvedTrigger } = trigger;
    return settleTrigger(
      result,
      () =>
        store.recordTrigger({
          ...resolvedTrigger,
          runId: published ? resolvedRunId : ref.runId,
          outcome,
          ...(published ? {} : { error: priorError ?? 'start failed' }),
          metadata: triggerMetadata({
            ...(trigger.metadata ?? {}),
            dispatchRef: recordedRef,
            reason: published ? 'dispatch-reconciled' : 'start-error-confirmed',
          }),
        }),
      published ? outcomeCounter(outcome) : 'failed',
      {
        scheduleId: ref.scheduleId,
        target: ref.target,
        outcome,
        runId: resolvedRunId,
        ...(published ? {} : { reason: 'start-error-confirmed' }),
      },
      ref.runId,
    );
  };

  /** Resolves to whether the write changed the deferred row. */
  const recordFailedDispatch = (
    ref: ScheduleTickDispatchRef,
    trigger: ScheduleTrigger,
    error: unknown,
    reason: 'dispatch-refused' | 'dispatch-unresolved',
    result: ScheduleTickResult,
  ): Promise<boolean> =>
    settleTrigger(
      result,
      () =>
        store.failDeferredTrigger(
          trigger.id ?? '',
          trigger.scheduleId,
          error instanceof Error ? error.message : String(error),
          triggerMetadata({ dispatchRef: ref, reason }),
        ),
      'failed',
      {
        scheduleId: ref.scheduleId,
        target: ref.target,
        outcome: 'failed',
        reason,
        runId: ref.runId,
      },
      ref.runId,
    );

  /**
   * Settles as `failed` (`invalid-deferred-dispatch`) a deferred fire whose
   * stored dispatch can be neither sent again nor decided by a lookup, counts
   * it, and audits it with the stored dispatch's target when it parsed, or
   * else its schedule's. A failed write counts the fire as deferred and
   * audits nothing.
   */
  const settleMalformedDispatch = async (
    trigger: ScheduleTrigger,
    result: ScheduleTickResult,
    error = 'stored deferred dispatch is malformed',
    recorded: Record<string, unknown> = {},
    target?: ScheduleTickAuditEvent['target'],
  ): Promise<void> => {
    const runId = trigger.runId ?? undefined;
    const jitterOffsetMs = trigger.metadata?.jitterOffsetMs;
    try {
      await store.recordTrigger({
        ...trigger,
        outcome: 'failed',
        error,
        metadata: triggerMetadata({
          reason: 'invalid-deferred-dispatch',
          ...(typeof jitterOffsetMs === 'number' ? { jitterOffsetMs } : {}),
          ...recorded,
        }),
      });
    } catch (bookkeepingError) {
      result.deferred += 1;
      logBookkeepingError(trigger.scheduleId, runId, bookkeepingError);
      return;
    }
    result.failed += 1;
    result.reconciled += 1;
    if (!options.audit) return;
    let auditTarget = target;
    if (auditTarget === undefined) {
      try {
        auditTarget = scheduleAuditTarget(
          await store.getSchedule(trigger.scheduleId),
        );
      } catch (readError) {
        logBookkeepingError(
          trigger.scheduleId,
          runId,
          `the fire is not audited: its schedule cannot be read: ${
            readError instanceof Error ? readError.message : String(readError)
          }`,
        );
        return;
      }
    }
    if (auditTarget === undefined) {
      logBookkeepingError(
        trigger.scheduleId,
        runId,
        'the fire is not audited: its schedule target is unavailable',
      );
      return;
    }
    await auditOrLog(
      {
        scheduleId: trigger.scheduleId,
        target: auditTarget,
        outcome: 'failed',
        reason: 'invalid-deferred-dispatch',
        ...(runId === undefined ? {} : { runId }),
      },
      runId,
    );
  };

  const reconcileDeferred = async (
    result: ScheduleTickResult,
  ): Promise<void> => {
    const pending = await store.listDeferredTriggers(limit);
    for (const trigger of pending) {
      const mutationEpoch = normalizeMutationEpoch(
        trigger.metadata?.mutationEpoch,
      );
      const storedRef = trigger.metadata?.dispatchRef;
      const ref = scheduleTickDispatchRef(storedRef);
      if (!ref) {
        const stored = storedDispatchRef(storedRef);
        if (!stored?.deep) {
          await settleMalformedDispatch(trigger, result);
          continue;
        }
        // A target nested past the run-input bound is never dispatched again,
        // so the target's own state is the evidence of whether this fire ran.
        let summary: ScheduleTickStatusResult | undefined;
        try {
          summary = await options.status(stored.ref);
        } catch (lookupError) {
          // With nothing to send again, a lookup that cannot decide the fire
          // settles it, keeping the lookup's error.
          await settleMalformedDispatch(
            trigger,
            result,
            runInputDepthMessage('stored deferred dispatch'),
            {
              dispatchRef: dispatchIdentifiers(stored.ref),
              statusError:
                lookupError instanceof Error
                  ? lookupError.message
                  : String(lookupError),
            },
            stored.ref.target,
          );
          continue;
        }
        if (
          await recordResolvedDispatch(
            stored.ref,
            trigger,
            summary,
            result,
            dispatchIdentifiers(stored.ref),
          )
        ) {
          result.reconciled += 1;
        }
        continue;
      }
      try {
        const summary = await options.status(ref);
        if (await recordResolvedDispatch(ref, trigger, summary, result)) {
          result.reconciled += 1;
        }
      } catch (error) {
        if (
          ref.target === 'agent' &&
          ref.mode === 'start' &&
          statusOf(error) === 404
        ) {
          // A start the target refused before it reserved a run leaves none in
          // flight, so a lookup that states the run does not exist decides it.
          const refused = isPermanentDispatchError({
            status: trigger.metadata?.refusedStatus,
          });
          if (
            refused ||
            now() - trigger.actualFireAt >= UNRESOLVED_START_SETTLE_MS
          ) {
            if (
              await recordFailedDispatch(
                ref,
                trigger,
                trigger.error ?? 'agent start outcome unresolved',
                refused ? 'dispatch-refused' : 'dispatch-unresolved',
                result,
              )
            ) {
              result.reconciled += 1;
            }
            continue;
          }
        }
        let pendingError = error;
        if (
          !isRunStartPendingError(error) &&
          ref.target === 'agent' &&
          ref.mode === 'signal' &&
          options.signalAgent
        ) {
          try {
            const receipt = await options.signalAgent({
              ...(mutationEpoch === undefined ? {} : { mutationEpoch }),
              scheduleId: ref.scheduleId,
              // Legacy deferred signals have a scheduled time and cron timing.
              schedule: storedScheduleOrigin(trigger) ?? {
                id: ref.scheduleId,
                scheduledFireAt: trigger.scheduledFireAt,
                timing: 'cron',
              },
              target: ref.agentTarget,
              ...(options.deploymentTag !== undefined
                ? { deploymentTag: options.deploymentTag }
                : {}),
              dispatchId: ref.dispatchId,
              runId: ref.runId,
              topologyThreadId: ref.threadId,
              threaded: true,
              entryPath: 'schedule.fire',
              requestContext: ref.agentTarget.requestContext ?? {},
              streamRequestContext:
                ref.agentTarget.ifIdle?.streamOptions?.requestContext ?? {},
              providerOptions: agentScheduleProviderOptions(
                ref.scheduleId,
                ref.agentTarget,
              ),
            });
            if (
              await recordResolvedDispatch(
                ref,
                trigger,
                {
                  ...(receipt.runId !== undefined
                    ? { runId: receipt.runId }
                    : {}),
                  dispatchReceipt: receipt,
                },
                result,
              )
            ) {
              result.reconciled += 1;
            }
            continue;
          } catch (retryError) {
            if (isPermanentDispatchError(retryError)) {
              // A receipt the target stored decided the fire; refusing a later
              // redelivery does not change that decision.
              const stored = parseScheduleAgentDispatchReceipt(
                trigger.metadata?.dispatchReceipt,
              );
              if (stored) {
                if (
                  await recordResolvedDispatch(
                    ref,
                    trigger,
                    { dispatchReceipt: stored },
                    result,
                  )
                ) {
                  result.reconciled += 1;
                }
              } else if (
                await recordFailedDispatch(
                  ref,
                  trigger,
                  retryError,
                  'dispatch-refused',
                  result,
                )
              ) {
                result.reconciled += 1;
              }
              continue;
            }
            pendingError = retryError;
          }
        }
        result.deferred += 1;
        const priorAttempts = trigger.metadata?.reconcileAttempts;
        const attempts =
          typeof priorAttempts === 'number' &&
          Number.isSafeInteger(priorAttempts) &&
          priorAttempts >= 0
            ? priorAttempts
            : 0;
        const priorAfter = trigger.metadata?.reconcileAfter;
        const reconcileAfter = Math.max(
          now(),
          typeof priorAfter === 'number' && Number.isSafeInteger(priorAfter)
            ? priorAfter + 1
            : trigger.actualFireAt + 1,
        );
        try {
          await store.touchDeferredTrigger(
            trigger.id ?? '',
            trigger.scheduleId,
            trigger.error,
            triggerMetadata({
              reconcileAttempts: attempts + 1,
              reconcileAfter,
              statusError:
                pendingError instanceof Error
                  ? pendingError.message
                  : String(pendingError),
            }),
          );
        } catch (bookkeepingError) {
          logBookkeepingError(ref.scheduleId, ref.runId, bookkeepingError);
        }
      }
    }
  };

  const reconcileStartError = async (
    ref: ScheduleTickDispatchRef,
    trigger: ScheduleTrigger,
    error: unknown,
    result: ScheduleTickResult,
  ): Promise<void> => {
    try {
      const summary = await options.status(ref);
      await recordResolvedDispatch(ref, trigger, summary, result);
    } catch (statusError) {
      if (
        ref.target === 'agent' &&
        isPermanentDispatchError(error) &&
        (ref.mode === 'signal' || statusOf(statusError) === 404)
      ) {
        await recordFailedDispatch(
          ref,
          trigger,
          error,
          'dispatch-refused',
          result,
        );
        return;
      }
      result.deferred += 1;
      try {
        await store.touchDeferredTrigger(
          trigger.id ?? '',
          trigger.scheduleId,
          error instanceof Error ? error.message : String(error),
          triggerMetadata({
            dispatchRef: ref,
            reason: 'dispatch-indeterminate',
            reconcileAttempts: 0,
            reconcileAfter: trigger.actualFireAt,
            statusError:
              statusError instanceof Error
                ? statusError.message
                : String(statusError),
            ...(ref.target === 'agent' && isPermanentDispatchError(error)
              ? { refusedStatus: statusOf(error) }
              : {}),
          }),
        );
        await audit({
          scheduleId: ref.scheduleId,
          target: ref.target,
          outcome: 'deferred',
          runId: ref.runId,
          reason: 'dispatch-indeterminate',
        });
      } catch (bookkeepingError) {
        logBookkeepingError(ref.scheduleId, ref.runId, bookkeepingError);
      }
    }
  };

  const prepareDispatch = async (
    ref: ScheduleTickDispatchRef,
    trigger: ScheduleFireClaim['trigger'],
    result: ScheduleTickResult,
  ): Promise<boolean> => {
    try {
      await store.recordTrigger({
        ...trigger,
        metadata: triggerMetadata({
          ...(trigger.metadata ?? {}),
          dispatchRef: ref,
          dispatchState: 'prepared',
          reason: 'dispatch-indeterminate',
        }),
      });
      return true;
    } catch (error) {
      result.deferred += 1;
      logBookkeepingError(ref.scheduleId, ref.runId, error);
      return false;
    }
  };

  const targetPreflight = (
    scheduleId: string,
    storedTarget: FlowsafeSchedule['target'],
    creatorRole: ApprovalRole | undefined,
  ): TargetPreflight => {
    const { type: targetKind } = storedTarget;
    if (targetKind !== 'workflow' && targetKind !== 'agent') {
      const reason = 'unknown-target-kind';
      return { reason, error: reason };
    }

    let targetDecision:
      | ReturnType<ScheduleTargetPolicy['authorize']>
      | undefined;
    try {
      if (creatorRole !== undefined) {
        targetDecision = options.targetPolicy.authorize(
          storedTarget,
          creatorRole,
        );
      }
    } catch {
      // A policy exception is settled as a refusal after the claim.
    }
    if (!targetDecision?.allowed) {
      const reason = targetDecision?.reason ?? 'invalid-creator-role';
      return { reason, error: reason };
    }

    const deepField = deepScheduleTargetField(storedTarget);
    if (deepField !== undefined) {
      return {
        reason: 'input-too-deep',
        error: runInputDepthMessage(deepField),
      };
    }

    if (targetKind === 'agent') {
      const agentTarget = normalizeAndSanitizeAgentTarget(
        scheduleId,
        storedTarget,
      );
      return agentTarget
        ? { target: agentTarget }
        : { reason: 'invalid-agent-target', error: 'invalid agent target' };
    }
    const workflowTarget = normalizeAndSanitizeWorkflowTarget(storedTarget);
    return workflowTarget
      ? { target: workflowTarget }
      : { reason: 'invalid-workflow-target', error: 'invalid workflow target' };
  };

  const recordLostFire = async (
    result: ScheduleTickResult,
    scheduleId: string,
    target: ScheduleTickAuditEvent['target'],
  ): Promise<void> => {
    result.lost += 1;
    await auditOrLog(
      { scheduleId, target, outcome: 'lost', reason: 'lost: concurrent-claim' },
      undefined,
    );
  };

  const skipAdmission = async (
    schedule: FlowsafeSchedule,
    input: ScheduleAdmissionInput,
    decision: Extract<ScheduleAdmission, { admit: false }> | undefined,
    advance: Pick<
      ScheduleFireSkip,
      'expectedNextFireAt' | 'newNextFireAt' | 'nominalFireAt'
    >,
    at: number,
    result: ScheduleTickResult,
    mutationEpoch: number | undefined,
    heldFireAt: number | undefined,
    jitterOffsetMs: number | undefined,
  ): Promise<void> => {
    const event = { scheduleId: schedule.id, target: input.target.kind };
    if (!store.skipScheduleFire) {
      result.skipped += 1;
      await auditOrLog(
        { ...event, outcome: 'skipped', reason: 'admission-unsupported' },
        undefined,
      );
      return;
    }

    const oneOff = schedule.at !== undefined;
    const unavailable = decision === undefined;
    const priorRefusals =
      advance.expectedNextFireAt === schedule.nextFireAt
        ? (schedule.admissionRefusals ?? 0)
        : 0;
    const pauseRequested = decision?.pause === true;
    const requestedRetry = decision?.retryAt;
    const wantsRetry =
      heldFireAt === undefined &&
      !pauseRequested &&
      requestedRetry !== undefined &&
      requestedRetry > at &&
      requestedRetry <= at + 86_400_000 &&
      (oneOff ||
        requestedRetry < (advance.nominalFireAt ?? advance.newNextFireAt));
    const retryExhausted =
      wantsRetry && priorRefusals >= SCHEDULE_ADMISSION_MAX_RETRIES;
    const retryAt =
      wantsRetry && !retryExhausted
        ? requestedRetry
        : unavailable && oneOff
          ? at + 60_000
          : undefined;
    const complete =
      oneOff &&
      !unavailable &&
      retryAt === undefined &&
      !pauseRequested &&
      !retryExhausted;
    const paused = pauseRequested || retryExhausted || complete;
    const admissionRefusals =
      unavailable || retryExhausted
        ? priorRefusals
        : wantsRetry
          ? priorRefusals + 1
          : 0;
    const reason = unavailable ? 'admission-unavailable' : 'admission-refused';
    const admissionReason = decision?.reason ?? reason;
    const scheduledFireAt = input.schedule.scheduledFireAt;
    const skipped = await store.skipScheduleFire({
      ...(mutationEpoch === undefined ? {} : { mutationEpoch }),
      scheduleId: schedule.id,
      ...advance,
      ...(heldFireAt === undefined ? {} : { expectedHeldFireAt: heldFireAt }),
      ...(retryAt !== undefined
        ? {
            newNextFireAt: retryAt,
            ...(oneOff ? {} : { nominalFireAt: scheduledFireAt }),
          }
        : {}),
      ...(paused ? { status: 'paused' } : {}),
      ...(complete ? { completedAt: at } : {}),
      admissionRefusals,
      trigger: {
        id: unavailable
          ? `scheduleAdmissionUnavailable:${schedule.id}:${scheduledFireAt}`
          : input.dispatchId,
        scheduleId: schedule.id,
        runId: null,
        scheduledFireAt,
        actualFireAt: at,
        outcome: 'skipped',
        metadata: triggerMetadata({
          reason,
          admissionReason,
          refusedAt: at,
          ...(retryAt === undefined ? {} : { retryAt }),
          ...(paused ? { paused: true } : {}),
          ...(retryExhausted ? { retryExhausted: true } : {}),
          ...(unavailable ? { unavailableAttempts: 1 } : {}),
          ...(heldFireAt === undefined ? {} : { heldFrom: heldFireAt }),
          ...(jitterOffsetMs === undefined ? {} : { jitterOffsetMs }),
          scheduleOrigin: input.schedule,
        }),
      },
    });
    if (!skipped) {
      await recordLostFire(result, event.scheduleId, event.target);
      return;
    }
    result.skipped += 1;
    await auditOrLog(
      {
        ...event,
        outcome: 'skipped',
        reason: unavailable ? reason : `${reason}:${admissionReason}`,
      },
      undefined,
    );
  };

  const previousRunActive = async (
    scheduleId: string,
    deadline: number,
  ): Promise<boolean> => {
    const trigger = await store.latestDispatchedTrigger?.(scheduleId);
    if (performance.now() >= deadline) return true;
    if (trigger?.outcome === 'deferred') return true;
    const storedRef = trigger?.metadata?.dispatchRef;
    if (storedRef === undefined) return false;
    const dispatch = storedDispatchRef(storedRef)?.ref;
    if (!dispatch || dispatch.scheduleId !== scheduleId) return true;
    const threadlessAgentStart =
      dispatch.target === 'agent' && dispatch.mode === 'start';
    let answer: ScheduleTickStatusResult | undefined;
    try {
      answer = await options.status(dispatch);
    } catch (error) {
      if (threadlessAgentStart && statusOf(error) === 404) return false;
      throw error;
    }
    if (answer === undefined) return false;
    const status = threadlessAgentStart
      ? (answer.summary?.status ?? answer.status)
      : answer.status;
    return !isTerminalRunStatus(status);
  };

  const fireOne = async (
    schedule: FlowsafeSchedule,
    at: number,
    result: ScheduleTickResult,
    mutationEpoch: number | undefined,
    pass: ScheduleTickPass,
  ): Promise<void | 'budget-spent'> => {
    const storedTarget = schedule.target;
    const targetType = auditTargetOfKind(storedTarget.type);
    const oneOff = schedule.at !== undefined;
    const heldOnly =
      !oneOff && schedule.heldFireAt !== undefined && schedule.nextFireAt > at;
    let plan: ScheduleFirePlan;
    let nextEligibleFireAt: number;
    try {
      plan = planScheduleFire(
        heldOnly
          ? { ...schedule, catchUp: undefined, jitterMs: undefined }
          : schedule,
        at,
      );
      nextEligibleFireAt = plan.fire.nominal;
      if (plan.dropped && nextEligibleFireAt > at && schedule.jitterMs) {
        const [next] = previewScheduleFires(schedule, { after: at, count: 1 });
        nextEligibleFireAt = next?.fireAt ?? nextEligibleFireAt;
      }
    } catch {
      // A corrupt cron stays due until its timing is repaired.
      result.failed += 1;
      await auditOrLog(
        {
          scheduleId: schedule.id,
          target: targetType,
          outcome: 'failed',
          reason: 'invalid-cron',
        },
        undefined,
      );
      return;
    }
    let creatorRole: ApprovalRole | undefined;
    try {
      creatorRole = scheduleCreatorRole(schedule);
    } catch {
      // Legacy rows without a creator role can be claimed for audit.
    }
    const preflight = targetPreflight(schedule.id, storedTarget, creatorRole);
    const policy =
      !oneOff &&
      'target' in preflight &&
      (preflight.target.type === 'workflow' ||
        preflight.target.threadId === undefined)
        ? (schedule.overlapPolicy ?? defaultOverlapPolicy)
        : undefined;
    const checkOverlap = policy === 'skip' || policy === 'queue_one';
    const recordOverlapSkip = async (reason: string): Promise<void> => {
      result.skipped += 1;
      await auditOrLog(
        {
          scheduleId: schedule.id,
          target: targetType,
          outcome: 'skipped',
          reason,
        },
        undefined,
      );
    };
    let previousActive = false;
    if (checkOverlap) {
      if (!store.latestDispatchedTrigger) {
        await recordOverlapSkip('overlap-unsupported');
        return;
      }
      const statusStartedAt = performance.now();
      if (statusStartedAt >= pass.deadline) return 'budget-spent';
      const statusDeadline = statusStartedAt + statusTimeoutMs;
      const deadline = Math.min(statusDeadline, pass.deadline);
      const active = await withDeadline(
        () => previousRunActive(schedule.id, deadline),
        deadline,
      ).catch(() => true);
      if (active === DEADLINE_EXPIRED && pass.deadline < statusDeadline) {
        return 'budget-spent';
      }
      previousActive = active !== false;
      if (previousActive && schedule.nextFireAt > at) return;
    }

    // Claiming a hold leaves the newer due time armed for the next overlap check.
    const heldFireAt =
      !oneOff && !previousActive ? schedule.heldFireAt : undefined;
    if (heldFireAt === undefined && plan.catchUpEnumerationCapped) {
      console.warn(
        JSON.stringify({
          type: 'schedule-catch-up-enumeration-capped',
          scheduleId: schedule.id,
        }),
      );
    }
    const owner = await options.ownership?.owner('schedule', schedule.id);
    const scheduleOrigin: ScheduleOrigin = {
      id: schedule.id,
      ...(owner === undefined
        ? {}
        : { owner: { id: owner.id, kind: owner.kind } }),
      ...(creatorRole === undefined ? {} : { creatorRole }),
      ...(schedule.ownerType === undefined
        ? {}
        : { ownerType: schedule.ownerType }),
      ...(schedule.ownerId === undefined ? {} : { ownerId: schedule.ownerId }),
      ...(schedule.metadata === undefined
        ? {}
        : { metadata: structuredClone(schedule.metadata) }),
      scheduledFireAt: heldFireAt ?? plan.fire.nominal,
      timing: oneOff ? 'at' : 'cron',
    };
    const { successor } = plan;
    const dropped = heldFireAt === undefined ? plan.dropped : undefined;
    if (dropped) {
      if (performance.now() >= pass.deadline) return 'budget-spent';
      const event = { scheduleId: schedule.id, target: targetType };
      if (!store.skipScheduleFire) {
        result.skipped += 1;
        await auditOrLog(
          { ...event, outcome: 'skipped', reason: 'catch-up-unsupported' },
          undefined,
        );
        return;
      }
      const reason = 'catch-up-exceeded';
      const skipped = await store.skipScheduleFire({
        ...(mutationEpoch === undefined ? {} : { mutationEpoch }),
        scheduleId: schedule.id,
        expectedNextFireAt: schedule.nextFireAt,
        newNextFireAt: nextEligibleFireAt,
        nominalFireAt: plan.fire.nominal,
        admissionRefusals: 0,
        trigger: {
          id: mintPathSafeId('scheduleTrigger'),
          scheduleId: schedule.id,
          runId: null,
          scheduledFireAt: dropped.first,
          actualFireAt: at,
          outcome: 'skipped',
          metadata: triggerMetadata({
            reason,
            skippedCount: dropped.count,
            firstScheduledFireAt: dropped.first,
            lastScheduledFireAt: dropped.last,
            scheduleOrigin: {
              ...scheduleOrigin,
              scheduledFireAt: dropped.first,
            },
          }),
        },
      });
      if (!skipped) {
        await recordLostFire(result, schedule.id, targetType);
        return;
      }
      result.skipped += 1;
      await auditOrLog({ ...event, outcome: 'skipped', reason }, undefined);
      if (nextEligibleFireAt > at) return;
    }

    const advance = {
      expectedNextFireAt: dropped ? nextEligibleFireAt : schedule.nextFireAt,
      newNextFireAt:
        heldFireAt === undefined
          ? (successor?.fireAt ?? plan.fire.nominal)
          : schedule.nextFireAt,
      ...(heldFireAt === undefined && successor !== undefined
        ? { nominalFireAt: successor.nominal }
        : {}),
    };
    // A hook-chosen retry replaces the due time with its own delay.
    const armedJitter =
      schedule.nominalFireAt === plan.fire.nominal
        ? Math.max(0, schedule.nextFireAt - plan.fire.nominal)
        : 0;
    const jitterOffsetMs =
      !oneOff &&
      heldFireAt === undefined &&
      !schedule.admissionRefusals &&
      (armedJitter > 0 || schedule.jitterMs !== undefined)
        ? armedJitter
        : undefined;
    const fireMetadata = (
      extra: Record<string, unknown>,
    ): Record<string, unknown> =>
      triggerMetadata({
        ...extra,
        ...(heldFireAt === undefined ? {} : { heldFrom: heldFireAt }),
        ...(jitterOffsetMs === undefined ? {} : { jitterOffsetMs }),
        scheduleOrigin,
      });

    const dispatchId = mintPathSafeId('scheduleTrigger');
    if (previousActive) {
      const overlapAdvance = {
        ...(mutationEpoch === undefined ? {} : { mutationEpoch }),
        scheduleId: schedule.id,
        ...advance,
      };
      if (policy === 'queue_one' && schedule.heldFireAt === undefined) {
        if (!store.holdScheduleFire || !store.listHeldSchedules) {
          await recordOverlapSkip('overlap-unsupported');
        } else {
          const held = await store.holdScheduleFire({
            ...overlapAdvance,
            heldFireAt: scheduleOrigin.scheduledFireAt,
          });
          if (!held) await recordLostFire(result, schedule.id, targetType);
        }
      } else if (!store.skipScheduleFire) {
        await recordOverlapSkip('overlap-unsupported');
      } else {
        const skipped = await store.skipScheduleFire({
          ...overlapAdvance,
          admissionRefusals: 0,
          trigger: {
            id: dispatchId,
            scheduleId: schedule.id,
            runId: null,
            scheduledFireAt: scheduleOrigin.scheduledFireAt,
            actualFireAt: at,
            outcome: 'skipped',
            metadata: fireMetadata({ reason: 'overlap' }),
          },
        });
        if (skipped) await recordOverlapSkip('overlap');
        else await recordLostFire(result, schedule.id, targetType);
      }
      return;
    }

    if ('target' in preflight && admit) {
      const input: ScheduleAdmissionInput = {
        schedule: scheduleOrigin,
        target: scheduleAdmissionTarget(preflight.target),
        dispatchId,
        ...(options.deploymentTag === undefined
          ? {}
          : { deploymentTag: options.deploymentTag }),
      };
      const admissionStartedAt = performance.now();
      if (admissionStartedAt >= pass.deadline) return 'budget-spent';
      let decision: ScheduleAdmission | undefined;
      if (!pass.admissionTimedOut) {
        const hookDeadline = admissionStartedAt + admitTimeoutMs;
        try {
          const answer = await withDeadline(
            () => admit(structuredClone(input)),
            Math.min(hookDeadline, pass.deadline),
          );
          if (answer === DEADLINE_EXPIRED) {
            if (pass.deadline < hookDeadline) return 'budget-spent';
            pass.admissionTimedOut = true;
          } else {
            decision = normalizeAdmission(answer);
          }
        } catch {
          // A broken hook cannot authorize the fire.
        }
      }
      if (!decision?.admit) {
        await skipAdmission(
          schedule,
          input,
          decision,
          advance,
          at,
          result,
          mutationEpoch,
          heldFireAt,
          jitterOffsetMs,
        );
        return;
      }
    }

    // 2. Mint the provisional runId before the CAS so lastRunId identifies this
    // claim even when a cap later consumes it without dispatch.
    const runId = mintPathSafeId('scheduleTick');

    // 3. CAS claim — the single-claim gate. The LOSER of two
    // concurrent ticks gets false here and dispatches nothing. This serializes
    // the claim only; downstream dispatch remains recoverable/at-least-once.
    // The cap is consulted AFTER the claim, so `runId` is minted before
    // we know whether the fire will actually dispatch: on a capped fire the row's
    // `lastRunId` records this CLAIM's id though no run started. The trigger row
    // is the authoritative record of what happened (outcome + its own runId,
    // null for a skip); `lastRunId` is a best-effort last-claim marker, not a
    // guarantee the run was dispatched.
    const claimTrigger: ScheduleFireClaim['trigger'] = {
      id: dispatchId,
      scheduleId: schedule.id,
      runId,
      scheduledFireAt: scheduleOrigin.scheduledFireAt,
      actualFireAt: at,
      outcome: 'deferred',
      error: 'dispatch has not reached an authoritative target state',
      metadata: fireMetadata({
        ...(mutationEpoch === undefined ? {} : { mutationEpoch }),
        reason: 'dispatch-preparing',
        reconcileAttempts: 0,
        reconcileAfter: at,
      }),
    };
    const settleClaimFailure = (
      reason: 'run-cap-error' | 'post-claim-error',
      error: unknown,
    ): Promise<boolean> =>
      settleTrigger(
        result,
        () =>
          store.failDeferredTrigger(
            claimTrigger.id,
            schedule.id,
            error instanceof Error ? error.message : String(error),
            fireMetadata({ reason }),
          ),
        'failed',
        {
          scheduleId: schedule.id,
          target: targetType,
          outcome: 'failed',
          reason,
        },
        runId,
      );

    let claimed: boolean;
    try {
      claimed = await store.claimScheduleFire({
        ...(mutationEpoch === undefined ? {} : { mutationEpoch }),
        scheduleId: schedule.id,
        ...advance,
        expectedNextFireAt: heldFireAt ?? advance.expectedNextFireAt,
        ...(checkOverlap
          ? { expectedLastRunId: schedule.lastRunId ?? null }
          : {}),
        ...(oneOff ? { complete: true } : {}),
        ...(heldFireAt === undefined ? {} : { held: true }),
        actualFireAt: at,
        runId,
        trigger: claimTrigger,
      });
    } catch (error) {
      let storedClaim: ScheduleTrigger | null | undefined;
      try {
        storedClaim = store.getTrigger
          ? await store.getTrigger(schedule.id, claimTrigger.id)
          : (await store.listDeferredTriggers()).find(
              (trigger) =>
                trigger.scheduleId === schedule.id &&
                trigger.id === claimTrigger.id,
            );
      } catch (readError) {
        result.deferred += 1;
        logBookkeepingError(schedule.id, runId, readError);
        return;
      }
      if (!storedClaim) throw error;
      if (storedClaim.outcome === 'deferred') {
        await settleClaimFailure('post-claim-error', error);
      }
      return;
    }
    if (!claimed) {
      result.lost += 1;
      try {
        const current = await store.getSchedule(schedule.id);
        const reason = !current
          ? 'disappeared'
          : current.status === 'paused'
            ? 'paused'
            : 'concurrent-claim';
        await audit({
          scheduleId: schedule.id,
          target: targetType,
          outcome: 'lost',
          reason: `lost: ${reason}`,
        });
      } catch (error) {
        logBookkeepingError(schedule.id, runId, error);
      }
      return;
    }

    const recordUndispatched = async (
      outcome: 'failed' | 'skipped',
      reason: string,
      error?: string,
    ): Promise<void> => {
      await store.recordTrigger({
        ...claimTrigger,
        runId: null,
        outcome,
        error,
        metadata: fireMetadata({ reason }),
      });
      result[outcome] += 1;
      await auditOrLog(
        { scheduleId: schedule.id, target: targetType, outcome, reason },
        runId,
      );
    };

    const recordPublished = (
      auditTarget: ScheduleTickAuditEvent['target'],
      dispatchedRunId: string,
      dispatchRef: ScheduleTickDispatchRef,
    ): Promise<boolean> =>
      settleTrigger(
        result,
        () =>
          store.recordTrigger({
            ...claimTrigger,
            runId: dispatchedRunId,
            outcome: 'published',
            error: undefined,
            metadata: fireMetadata({ dispatchRef }),
          }),
        'fired',
        {
          scheduleId: schedule.id,
          target: auditTarget,
          outcome: 'published',
          runId: dispatchedRunId,
        },
        dispatchedRunId,
      );

    const buildClaimedDispatch = async () => {
      let failureReason: 'run-cap-error' | 'post-claim-error' =
        'post-claim-error';
      try {
        if ('reason' in preflight) {
          await recordUndispatched('failed', preflight.reason, preflight.error);
          return;
        }

        const { target } = preflight;
        const consultRunCap = async () => {
          if (!options.runCap) return true;
          const input = {
            schedule: structuredClone(scheduleOrigin),
            target: scheduleAdmissionTarget(target),
            dispatchId,
          };
          failureReason = 'run-cap-error';
          const allowed = await options.runCap(input);
          failureReason = 'post-claim-error';
          return allowed;
        };
        const identifiers = { scheduleId: schedule.id, dispatchId, runId };
        if (target.type === 'agent') {
          const threaded = target.threadId !== undefined;
          const threadId = target.threadId ?? mintPathSafeId('scheduleThread');
          const providerOptions = agentScheduleProviderOptions(
            schedule.id,
            target,
          );
          const agent = {
            ...identifiers,
            target: 'agent' as const,
            agentId: target.agentId,
            threadId,
            agentTarget: target,
          };
          if (threaded) {
            const signalAgent = options.signalAgent;
            if (!signalAgent) {
              await recordUndispatched('skipped', 'agent-target-unsupported');
              return;
            }
            return {
              dispatch: {
                ...agent,
                mode: 'signal',
              } satisfies ScheduleTickDispatchRef,
              providerOptions,
              signalAgent,
            };
          }

          const startAgent = options.startAgent;
          if (!startAgent) {
            await recordUndispatched('skipped', 'agent-target-unsupported');
            return;
          }
          if (!(await consultRunCap())) {
            await recordUndispatched('skipped', 'run-capped');
            return;
          }
          return {
            dispatch: {
              ...agent,
              mode: 'start',
            } satisfies ScheduleTickDispatchRef,
            providerOptions,
            startAgent,
          };
        }

        if (!(await consultRunCap())) {
          await recordUndispatched('skipped', 'run-capped');
          return;
        }
        return {
          dispatch: {
            ...identifiers,
            target: 'workflow',
            workflowId: target.workflowId,
            workflowTarget: target,
          } satisfies ScheduleTickDispatchRef,
        };
      } catch (error) {
        await settleClaimFailure(failureReason, error);
      }
    };

    const pending = await buildClaimedDispatch();
    if (!pending) return;
    if (!(await prepareDispatch(pending.dispatch, claimTrigger, result)))
      return;
    if (pending.providerOptions !== undefined) {
      const { dispatch, providerOptions } = pending;
      const {
        agentTarget: target,
        threadId: topologyThreadId,
        runId: firedRunId,
      } = dispatch;
      if (pending.signalAgent) {
        let receipt: ScheduleAgentDispatchReceipt;
        try {
          receipt = await pending.signalAgent.call(options, {
            ...(mutationEpoch === undefined ? {} : { mutationEpoch }),
            scheduleId: schedule.id,
            schedule: scheduleOrigin,
            target,
            ...(options.deploymentTag !== undefined
              ? { deploymentTag: options.deploymentTag }
              : {}),
            dispatchId: claimTrigger.id,
            runId: firedRunId,
            topologyThreadId,
            threaded: true,
            entryPath: 'schedule.fire',
            requestContext: target.requestContext ?? {},
            streamRequestContext:
              target.ifIdle?.streamOptions?.requestContext ?? {},
            providerOptions,
          });
        } catch (error) {
          await reconcileStartError(
            dispatch,
            {
              ...claimTrigger,
              error: error instanceof Error ? error.message : String(error),
              metadata: triggerMetadata({
                ...(claimTrigger.metadata ?? {}),
                dispatchRef: dispatch,
              }),
            },
            error,
            result,
          );
          return;
        }
        await settleTrigger(
          result,
          () =>
            store.recordTrigger({
              ...claimTrigger,
              runId: receipt.runId ?? null,
              outcome: receipt.outcome,
              error: undefined,
              metadata: fireMetadata({
                action: receipt.action,
                ...(receipt.signalId !== undefined
                  ? { signalId: receipt.signalId }
                  : {}),
              }),
            }),
          outcomeCounter(receipt.outcome),
          {
            scheduleId: schedule.id,
            target: 'agent',
            outcome: receipt.outcome,
            ...(receipt.runId !== undefined ? { runId: receipt.runId } : {}),
          },
          receipt.runId ?? firedRunId,
        );
        return;
      }
      let summary: { runId: string };
      try {
        summary = await pending.startAgent.call(options, {
          ...(mutationEpoch === undefined ? {} : { mutationEpoch }),
          scheduleId: schedule.id,
          schedule: scheduleOrigin,
          dispatchId: claimTrigger.id,
          target,
          ...(options.deploymentTag !== undefined
            ? { deploymentTag: options.deploymentTag }
            : {}),
          runId: firedRunId,
          topologyThreadId,
          threaded: false,
          entryPath: 'schedule.fire',
          requestContext: target.requestContext ?? {},
          streamRequestContext:
            target.ifIdle?.streamOptions?.requestContext ?? {},
          providerOptions,
        });
      } catch (error) {
        await reconcileStartError(
          dispatch,
          {
            ...claimTrigger,
            error: error instanceof Error ? error.message : String(error),
            metadata: triggerMetadata({
              ...(claimTrigger.metadata ?? {}),
              dispatchRef: dispatch,
            }),
          },
          error,
          result,
        );
        return;
      }
      await recordPublished('agent', summary.runId ?? firedRunId, dispatch);
      return;
    }

    const { dispatch: workflowDispatch } = pending;
    const { workflowTarget } = workflowDispatch;
    // The try wraps ONLY the start() dispatch. A post-dispatch bookkeeping
    // failure (a transient recordTrigger/audit throw) must NOT be reclassified as
    // a start failure — that would double-count and audit a run that actually ran
    // as `failed`/`start-error`, corrupting the very trail operators rely on.
    let summary: { runId: string };
    try {
      summary = await start({
        ...(mutationEpoch === undefined ? {} : { mutationEpoch }),
        scheduleId: schedule.id,
        schedule: scheduleOrigin,
        dispatchId: claimTrigger.id,
        workflowId: workflowTarget.workflowId,
        runId,
        inputData: workflowTarget.inputData,
        initialState: workflowTarget.initialState,
        requestContext: workflowTarget.requestContext ?? {},
      });
    } catch (error) {
      await reconcileStartError(
        workflowDispatch,
        {
          ...claimTrigger,
          error: error instanceof Error ? error.message : String(error),
          metadata: triggerMetadata({
            ...(claimTrigger.metadata ?? {}),
            dispatchRef: workflowDispatch,
          }),
        },
        error,
        result,
      );
      return;
    }
    // The run WAS dispatched. Record it as `published` (write-once at dispatch,
    // per core's ScheduleTriggerOutcome doc). Bookkeeping failures are logged
    // locally and do not reclassify the successful dispatch as a start failure.
    await recordPublished('workflow', summary.runId ?? runId, workflowDispatch);
  };

  const idlePass = (): ScheduleTickResult => ({
    due: 0,
    fired: 0,
    skipped: 0,
    failed: 0,
    deferred: 0,
    reconciled: 0,
    lost: 0,
  });

  return async () => {
    const mutationEpoch = normalizeMutationEpoch(
      typeof options.mutationEpoch === 'function'
        ? options.mutationEpoch()
        : options.mutationEpoch,
    );
    if (limit === 0) return idlePass();
    // ONE fence read per pass, before the due list and before any claim.
    // Nothing at all runs on a fenced pass — not the deferred reconciliation
    // either, since its agent-signal retry can dispatch. Every due fire stays
    // due, so it fires when the fence reopens: neither lost nor duplicated.
    //
    // A fence that cannot be read skips the pass too. This is a cron/alarm
    // path, so it degrades closed by DOING NOTHING and logging: throwing would
    // fail the maintenance duty, and proceeding would claim fires on a
    // deployment whose state is unknown.
    let admitted: boolean;
    try {
      const fence = await readExecutionFence(options.executionFence);
      assertMutationEpoch(fence, mutationEpoch);
      admitted = admitsWorkAuthoring(fence);
    } catch (error) {
      console.error(
        JSON.stringify({
          type: 'schedule-tick-fence-error',
          reason: error instanceof Error ? error.message : String(error),
        }),
      );
      return idlePass();
    }
    if (!admitted) return idlePass();
    const at = now();
    const due = [...(await store.listDueSchedules(at, limit))];
    const heldSlots = limit - due.length;
    if (heldSlots > 0 && store.listHeldSchedules) {
      const dueIds = new Set(due.map(({ id }) => id));
      const held = await store.listHeldSchedules(at, heldSlots);
      for (const schedule of held) {
        if (!dueIds.has(schedule.id)) due.push(schedule);
      }
    }
    const result: ScheduleTickResult = {
      due: due.length,
      fired: 0,
      skipped: 0,
      failed: 0,
      deferred: 0,
      reconciled: 0,
      lost: 0,
    };
    // Reconciliation and the due fires are independent: a failed deferred
    // listing can fail while there is still time to process due fires. The
    // pass rethrows that failure after the due loop so maintenance reports it.
    let reconcileFailure: { error: unknown } | undefined;
    try {
      await reconcileDeferred(result);
    } catch (error) {
      reconcileFailure = { error };
    }
    const pass: ScheduleTickPass = {
      deadline: admit ? performance.now() + passBudgetMs : Infinity,
      admissionTimedOut: false,
    };
    for (const [index, schedule] of due.entries()) {
      // Per-schedule isolation: one wedged row (an unexpected store/audit throw)
      // must not abort the pass and strand every due schedule behind it.
      try {
        if (
          performance.now() < pass.deadline &&
          (await fireOne(schedule, at, result, mutationEpoch, pass)) !==
            'budget-spent'
        ) {
          continue;
        }
      } catch (error) {
        result.failed += 1;
        console.error(
          JSON.stringify({
            type: 'schedule-tick-error',
            scheduleId: schedule.id,
            error: error instanceof Error ? error.message : String(error),
          }),
        );
        continue;
      }
      console.warn(
        JSON.stringify({
          type: 'schedule-tick-pass-budget-spent',
          remaining: due.length - index,
        }),
      );
      break;
    }
    if (reconcileFailure) throw reconcileFailure.error;
    return result;
  };
}
