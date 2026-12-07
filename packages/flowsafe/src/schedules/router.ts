// SPDX-License-Identifier: Apache-2.0
// createScheduleRouter, the authenticated facade over the deployment schedules
// domain. Ids are SERVER-MINTED `${prefix}${uuid}` (agent_/schedule_): a client
// cannot name the id, so it cannot collide with or probe for another schedule.
// The host-owned run-id posture applies to schedule ids; core's slugified
// client-id path is avoided because it exposes slug drift and existence probes.
//
// The write path is an ingestion trust boundary with the same gate order that
// createSignalRouter and createObjectiveRouter enforce:
//
//   1. resolve and validate the actor              -> 401 / 403
//   2. verify existing-schedule ownership          -> 404
//   3. require RUN_START_ROLES for mutations       -> 403
//   4. cap the raw body, then parse JSON           -> 413 / 400
//   5. validate fields, count cap, and rate cap    -> 400
//   6. reject reserved request-context keys        -> 400
//   7. audit (schedule.route) + persist
//
// STORED-CONTEXT BARRIER: a stored WorkflowSchedule.requestContext
// / agent ScheduleStreamOptions.requestContext replays into a future run, so it is
// a stored-capability channel — the same class as the approval create-route leak.
// Create/update REJECT any requestContext naming a reserved key (the whole
// `breakwater.` namespace + core's 'mastra:goal'), matching the tick's strip
// (barrier b). Both kinds are guarded (workflow requestContext + agent
// ifIdle.streamOptions.requestContext).
//
// Every MUTATION is audited on ACCEPT and on EVERY post-auth denial (role 403,
// missing 404, cap/field/reserved-key 400). A GET/list is audited only on a
// post-auth denial; a benign successful read is not. A
// pre-auth failure (401 / resolver throw -> 403) is NOT audited: an
// unauthenticated flood must never be able to write the log.
//
// AGENT schedules are creatable/manageable here. Their firing belongs solely to
// the tick's optional runtime-driven `startAgent` seam; without it, the tick
// retains the audited fail-closed skip. This surface mints no capability and
// starts no runs.

import {
  AGENT_SCHEDULE_PREFIX,
  type AnySchedule,
  type CreateAgentScheduleInput,
  type CreateWorkflowScheduleInput,
  ScheduleInputSchema,
  toScheduleView,
  type UpdateAgentScheduleInput,
  type UpdateWorkflowScheduleInput,
  WORKFLOW_SCHEDULE_PREFIX,
} from '@mastra/core/schedules';
import type {
  Schedule,
  ScheduleFilter,
  ScheduleTarget,
  ScheduleTrigger,
  ScheduleTriggerListOptions,
} from '@mastra/core/storage';
import { computeNextFireAt, validateCron } from '@mastra/core/workflows';
import { captureActorContext } from '../approval-api/actor-context.js';
import {
  type ActorContext,
  ActorResolutionError,
  type ActorResolver,
  type ApprovalRole,
  type ResourceOwner,
  RUN_START_ROLES,
} from '../approval-api/index.js';
import { isRefusalStatus } from '../do-runner/do-status-error.js';
import {
  InvalidMutationEpochError,
  type MutationEpochContext,
  MutationEpochMismatchError,
} from '../do-runner/execution-admission.js';
import {
  admitsWorkAuthoring,
  type ExecutionFenceWiring,
  executionFencedResponse,
  isExecutionFenceRefusal,
  readExecutionFence,
} from '../do-runner/index.js';
import {
  runInputDepthMessage,
  someValueExceedsRunInputDepth,
} from '../do-runner/run-input-depth.js';
import { hostErrorText } from '../host-kit/host-approval-service.js';
import {
  type BoundThreadTargetValidator,
  RunRouteError,
  requireMemoryId,
  requireResourceAccess,
} from '../host-kit/index.js';
import { safeDecodeSegment } from '../host-kit/route-path.js';
import { readBoundedBody } from '../http-body.js';
import { internalErrorResponse } from '../internal-error-response.js';
import {
  nonnegativeSafeInteger,
  positiveSafeInteger,
} from '../numeric-config.js';
import {
  previewScheduleFires,
  SCHEDULE_PREVIEW_MAX_COUNT,
  type ScheduleFirePreview,
} from './fire-plan.js';
import {
  FENCED_SCHEDULE_STORAGE,
  type FencedScheduleMutationCapability,
  ScheduleMutationConflictError,
  ScheduleMutationOutcomeUnknownError,
} from './mutation-contract.js';
import {
  type FlowsafeSchedule,
  type FlowsafeScheduleUpdate,
  SCHEDULE_AT_MAX_HORIZON_MS,
  SCHEDULE_CATCH_UP_MAX_MISSED,
  SCHEDULE_CATCH_UP_MAX_WINDOW_MS,
  SCHEDULE_JITTER_MAX_MS,
  type ScheduleOverlapPolicy,
} from './schedule-extensions.js';
import {
  type AuthorizedSchedule,
  type ScheduleTargetPolicy,
  scheduleCreatorRole,
  scheduleWithCreatorRole,
} from './target-policy.js';
import {
  deepScheduleTargetField,
  isReservedScheduleContextKey,
} from './tick.js';

/** The storage subset the facade reads/writes (a subset of D1SchedulesStorage). */
export interface ScheduleFacadeStore {
  readonly [FENCED_SCHEDULE_STORAGE]?: FencedScheduleMutationCapability;
  createOwnedSchedule(
    schedule: AuthorizedSchedule & FlowsafeSchedule,
    owner: ResourceOwner,
    maxSchedules: number,
    context?: MutationEpochContext,
  ): Promise<FlowsafeSchedule | null>;
  getSchedule(id: string): Promise<FlowsafeSchedule | null>;
  listSchedules(filter?: ScheduleFilter): Promise<FlowsafeSchedule[]>;
  updateSchedule(
    id: string,
    patch: FlowsafeScheduleUpdate,
    context?: MutationEpochContext,
  ): Promise<FlowsafeSchedule>;
  deleteOwnedSchedule(
    id: string,
    context?: MutationEpochContext,
  ): Promise<'deleted' | 'pending'>;
  listTriggers(
    scheduleId: string,
    opts?: ScheduleTriggerListOptions,
  ): Promise<ScheduleTrigger[]>;
}

/** The operations, one per route. */
export type ScheduleOperation =
  | 'create'
  | 'get'
  | 'list'
  | 'update'
  | 'delete'
  | 'pause'
  | 'resume'
  | 'preview'
  | 'triggers';

/** The structured audit event a mutation (and a denied read) emits. */
export interface ScheduleRouteAuditEvent {
  type: 'schedule.route';
  deploymentTag?: string;
  actorId: string;
  operation: ScheduleOperation;
  /** Present once an id is in play (all but create/list). */
  scheduleId?: string;
  outcome: 'accepted' | 'rejected';
  /** Present for rejected outcomes — WHY. */
  reason?: string;
  timestamp: string;
}

/** The audit seam — a host bridges this to its AuditLogger / SIEM sink. */
export type ScheduleRouteAuditSink = (
  event: ScheduleRouteAuditEvent,
) => void | Promise<void>;

export interface ScheduleRouterOptions {
  /** Authenticate and validate the actor; undefined means 401. */
  resolve: ActorResolver;
  /** The schedules domain the facade reads/writes. */
  store: ScheduleFacadeStore;
  /** Catalog-backed target authorization shared with the fire-time tick. */
  targetPolicy: ScheduleTargetPolicy;
  /** Prove fixed-thread agent targets are durable bound memory. */
  validateThreadTarget: BoundThreadTargetValidator;
  /** Roles allowed to mutate schedules. Defaults to RUN_START_ROLES. */
  roles?: readonly ApprovalRole[];
  /** Every mutation (and denied read) is audited through this. Absent ⇒ no audit. */
  audit?: ScheduleRouteAuditSink;
  /**
   * Deployment count cap. A create at or over it is REJECTED. Must be a
   * nonnegative safe integer; zero denies
   * every create. Default 100.
   */
  maxSchedules?: number;
  /**
   * Per-schedule fire-rate cap: the minimum interval between two
   * consecutive fires of a schedule's cron, in ms. A cron whose interval is
   * shorter is REJECTED at create/update — bounding the aggregate fire rate a
   * deployment can schedule (with the count cap). Must be a positive safe integer.
   * Default 60000 (1 minute).
   */
  minFireIntervalMs?: number;
  /** Default for cron workflows and threadless agents without a stored policy. */
  defaultOverlapPolicy?: ScheduleOverlapPolicy;
  /**
   * Max raw request-body size in bytes. Must be a nonnegative safe integer;
   * zero denies every non-empty body. Default 16384 (16 KiB).
   */
  maxContentBytes?: number;
  /**
   * The early state gate. A configured fence requires the store's same-binding
   * mutation capability before epoch activation can race a waiting request.
   * `'none'` supports method-only custom facades; an advertised capability still
   * applies its storage-level mutation guards.
   */
  executionFence: ExecutionFenceWiring;
  /** Route prefix. Default '/api/schedules'. */
  basePath?: string;
}

export type ScheduleRouter = (request: Request) => Promise<Response | null>;

function json(payload: unknown, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: {
      'content-type': 'application/json',
      'cache-control': 'no-store',
    },
  });
}

function targetRefusalResponse(status: number): Response {
  if (status === 400) return json({ error: 'invalid-target' }, status);
  return json({ error: status === 404 ? 'not found' : 'forbidden' }, status);
}

function sameOwner(left: ResourceOwner, right: ResourceOwner): boolean {
  return left.kind === right.kind && left.id === right.id;
}

async function requireTargetOwner(
  context: ActorContext,
  target: Schedule['target'],
  owner: ResourceOwner,
  validateThreadTarget: BoundThreadTargetValidator,
): Promise<void> {
  if (
    target.type !== 'agent' ||
    target.threadId === undefined ||
    target.resourceId === undefined
  ) {
    return;
  }
  await requireResourceAccess(
    context,
    'thread',
    target.threadId,
    'write',
    'thread',
  );
  await requireResourceAccess(
    context,
    'resource',
    target.resourceId,
    'write',
    'resource',
  );
  const [threadOwner, resourceOwner] = await Promise.all([
    context.resourceOwnerFor('thread', target.threadId),
    context.resourceOwnerFor('resource', target.resourceId),
  ]);
  if (
    !threadOwner ||
    !resourceOwner ||
    !sameOwner(threadOwner, owner) ||
    !sameOwner(resourceOwner, owner)
  ) {
    throw new RunRouteError(404, 'target resource not found');
  }
  await validateThreadTarget(context, {
    agentId: target.agentId,
    threadId: target.threadId,
    resourceId: target.resourceId,
  });
}

interface Rejection {
  reason: string;
  message: string;
  status: number;
  publicReason?: true;
}
type Validated<T> = { ok: true; value: T } | { ok: false; error: Rejection };

function reject(reason: string, message: string, status = 400): Rejection {
  return { reason, message, status };
}

function timingReject(
  reason: string,
  message: string,
  status = 400,
): Rejection {
  return { ...reject(reason, message, status), publicReason: true };
}

function rejectionResponse(error: Rejection): Response {
  return json(
    {
      error: error.message,
      ...(error.publicReason ? { reason: error.reason } : {}),
    },
    error.status,
  );
}

/** The refusal of a target with a value nested past the run-input bound. */
function targetDepthRejection(target: ScheduleTarget): Rejection | undefined {
  const field = deepScheduleTargetField(target);
  return field === undefined
    ? undefined
    : reject('input-too-deep', runInputDepthMessage(field));
}

/**
 * The stored-context barrier over both requestContext-carrying surfaces of a create/update
 * body: the top-level `requestContext` (workflow + non-standard agent) and the
 * agent `ifIdle.streamOptions.requestContext` (core's only other stored-context
 * location — `ScheduleIfActive` has none). Returns a Rejection naming the offending
 * key, or undefined when both surfaces are clean. One helper so the create and
 * update paths cannot drift on which surfaces are guarded.
 */
function reservedContextRejection(
  body: Record<string, unknown>,
  target: 'workflow' | 'agent',
): Rejection | undefined {
  const idle = body.ifIdle as
    | { streamOptions?: { requestContext?: unknown } }
    | undefined;
  const surfaces: Array<[string, unknown]> =
    target === 'workflow'
      ? [['requestContext', body.requestContext]]
      : [
          [
            'ifIdle.streamOptions.requestContext',
            idle?.streamOptions?.requestContext,
          ],
        ];
  for (const [label, ctx] of surfaces) {
    if (ctx === undefined) continue;
    if (typeof ctx !== 'object' || ctx === null || Array.isArray(ctx)) {
      return reject('reserved-context-key', `${label} must be an object`);
    }
    const offending = Object.keys(ctx).find(isReservedScheduleContextKey);
    if (offending !== undefined) {
      return reject(
        'reserved-context-key',
        `${label} may not carry the reserved key '${offending}'`,
      );
    }
  }
  return undefined;
}

/**
 * computeNextFireAt, but a calendrically-impossible cron — one `validateCron`
 * accepts (syntactically legal) yet that has NO future occurrence, e.g.
 * `0 0 30 2 *` — yields a `cron-invalid` Rejection instead of a raw throw. Without
 * this the throw would escape to the router's outer catch and surface as an
 * UNAUDITED 500 with the raw error, where every other cron failure is a clean,
 * audited 400.
 */
function nextFireOrReject(
  cron: string,
  timezone: string | undefined,
  after: number,
): Validated<number> {
  try {
    return {
      ok: true,
      value: computeNextFireAt(cron, {
        ...(timezone !== undefined ? { timezone } : {}),
        after,
      }),
    };
  } catch (error) {
    return {
      ok: false,
      error: reject(
        'cron-invalid',
        error instanceof Error
          ? error.message
          : 'cron has no future occurrence',
      ),
    };
  }
}

function sampleFireInterval(
  cron: string,
  timezone: string | undefined,
  now: number,
): Validated<{ nextFireAt: number; intervalMs: number }> {
  const first = nextFireOrReject(cron, timezone, now);
  if (!first.ok) return first;
  const second = nextFireOrReject(cron, timezone, first.value);
  if (!second.ok) return second;
  return {
    ok: true,
    value: { nextFireAt: first.value, intervalMs: second.value - first.value },
  };
}

/** Reject a cron whose sampled fire interval is under the floor. */
function checkFireRate(
  intervalMs: number,
  minFireIntervalMs: number,
): Rejection | undefined {
  // NOTE: this samples only the NEXT two fires at request
  // time. A non-uniform cron (e.g. a dense minute cluster + a long gap) can pass
  // when sampled during the gap yet still fire the dense cluster later; the
  // deployment COUNT cap and the tick's run-cap seam are the real aggregate
  // backstops. A precise cycle-wide bound is deliberately not attempted here.
  if (intervalMs < minFireIntervalMs) {
    return reject(
      'fire-rate-too-high',
      `cron fires more often than the ${minFireIntervalMs}ms floor`,
    );
  }
  return undefined;
}

function ambiguousTiming(): Rejection {
  return timingReject(
    'schedule-timing-ambiguous',
    'specify exactly one of cron or at',
  );
}

function completedSchedule(): Rejection {
  return timingReject(
    'schedule-completed',
    'give the completed schedule new timing to reactivate it',
    409,
  );
}

function atInPast(): Rejection {
  return timingReject('at-in-past', 'at must be in the future');
}

function oneOffOptionsRejection(
  body: Record<string, unknown>,
): Rejection | undefined {
  if (body.timezone !== undefined) {
    return timingReject(
      'timezone-not-applicable',
      'timezone requires a cron schedule',
    );
  }
  if (body.overlapPolicy !== undefined && body.overlapPolicy !== 'allow') {
    return timingReject(
      'overlap-policy-not-applicable',
      'one-off schedules only support the allow overlap policy',
    );
  }
  if (body.catchUp !== undefined) {
    return timingReject(
      'catch-up-not-applicable',
      'catchUp requires a cron schedule',
    );
  }
  if (body.jitterMs !== undefined) {
    return timingReject(
      'jitter-not-applicable',
      'jitterMs requires a cron schedule',
    );
  }
}

const ABSOLUTE_ISO_DATETIME =
  /^(?:\d{4}|[+-]\d{6})-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:\d{2})$/;

function oneOffFireOrReject(
  body: Record<string, unknown>,
  now: number,
  minFireIntervalMs: number,
): Validated<{ at: number; cron: string; nextFireAt: number }> {
  const value = body.at;
  const at =
    typeof value === 'string' && ABSOLUTE_ISO_DATETIME.test(value)
      ? Date.parse(value)
      : value;
  if (typeof at !== 'number' || !Number.isSafeInteger(at)) {
    return {
      ok: false,
      error: timingReject(
        'at-offset-required',
        'at must be epoch milliseconds or an ISO date-time with Z or a numeric offset',
      ),
    };
  }
  const options = oneOffOptionsRejection(body);
  if (options) return { ok: false, error: options };
  if (at <= now) return { ok: false, error: atInPast() };
  if (at - now < minFireIntervalMs) {
    return {
      ok: false,
      error: timingReject(
        'at-too-soon',
        'at is closer than the minimum fire interval',
      ),
    };
  }
  if (at - now > SCHEDULE_AT_MAX_HORIZON_MS) {
    return {
      ok: false,
      error: timingReject('at-beyond-horizon', 'at must be within 366 days'),
    };
  }
  return { ok: true, value: { at, cron: '', nextFireAt: at } };
}

function cronFireOrReject(
  cron: unknown,
  timezone: unknown,
  now: number,
  minFireIntervalMs: number,
): Validated<{
  cron: string;
  timezone?: string;
  nextFireAt: number;
  intervalMs: number;
}> {
  if (!nonEmptyString(cron)) {
    return {
      ok: false,
      error: reject('cron-invalid', 'cron must be a string'),
    };
  }
  if (timezone !== undefined && typeof timezone !== 'string') {
    return {
      ok: false,
      error: reject('timezone-invalid', 'timezone must be a string'),
    };
  }
  try {
    validateCron(cron, timezone);
  } catch (error) {
    return {
      ok: false,
      error: reject(
        'cron-invalid',
        error instanceof Error ? error.message : 'invalid cron',
      ),
    };
  }
  const sample = sampleFireInterval(cron, timezone, now);
  if (!sample.ok) return sample;
  const fireRate = checkFireRate(sample.value.intervalMs, minFireIntervalMs);
  if (fireRate) return { ok: false, error: fireRate };
  return {
    ok: true,
    value: {
      cron,
      ...(timezone !== undefined ? { timezone } : {}),
      ...sample.value,
    },
  };
}

// A body may only carry the keys of the kind it declares — an unknown key is a
// 400 (defense-in-depth, the goals/signals allowlist posture). id/nextFireAt/
// lastFireAt/lastRunId/createdAt/
// updatedAt/ownerType/ownerId are server-owned.
type SchedulePolicy = Pick<
  FlowsafeSchedule,
  'overlapPolicy' | 'catchUp' | 'jitterMs'
>;
type ExtensionField = 'at' | keyof SchedulePolicy;
type UnsupportedTimingField = 'runAt' | 'endAt';
type WorkflowCreateField =
  | Exclude<keyof CreateWorkflowScheduleInput, 'id' | UnsupportedTimingField>
  | ExtensionField;
type AgentCreateField =
  | Exclude<keyof CreateAgentScheduleInput, 'id' | UnsupportedTimingField>
  | ExtensionField;
const POLICY_FIELDS = ['overlapPolicy', 'catchUp', 'jitterMs'] as const;

const WORKFLOW_CREATE_FIELDS = new Set<WorkflowCreateField>([
  'workflowId',
  'cron',
  'at',
  ...POLICY_FIELDS,
  'timezone',
  'inputData',
  'initialState',
  'requestContext',
  'metadata',
  'status',
]);
const AGENT_CREATE_FIELDS = new Set<AgentCreateField>([
  'agentId',
  'cron',
  'at',
  ...POLICY_FIELDS,
  'prompt',
  'name',
  'timezone',
  'threadId',
  'resourceId',
  'signalType',
  'tagName',
  'attributes',
  'providerOptions',
  'ifActive',
  'ifIdle',
  'metadata',
  'status',
]);
const WORKFLOW_UPDATE_FIELDS = new Set<
  | Exclude<keyof UpdateWorkflowScheduleInput, UnsupportedTimingField>
  | ExtensionField
>([
  'cron',
  'at',
  ...POLICY_FIELDS,
  'timezone',
  'status',
  'inputData',
  'initialState',
  'requestContext',
  'metadata',
]);
const AGENT_UPDATE_FIELDS = new Set<
  | Exclude<keyof UpdateAgentScheduleInput, UnsupportedTimingField>
  | ExtensionField
>([
  'cron',
  'at',
  ...POLICY_FIELDS,
  'timezone',
  'status',
  'prompt',
  'name',
  'signalType',
  'tagName',
  'attributes',
  'providerOptions',
  'ifActive',
  'ifIdle',
  'metadata',
]);

function firstUnknownField(
  body: Record<string, unknown>,
  allowed: ReadonlySet<string>,
): string | undefined {
  return Object.keys(body).find((key) => !allowed.has(key));
}

function parseFirePolicy(
  body: Record<string, unknown>,
  threaded: boolean,
): Validated<SchedulePolicy> {
  const { overlapPolicy, catchUp, jitterMs } = body;
  if (
    overlapPolicy !== undefined &&
    overlapPolicy !== 'allow' &&
    overlapPolicy !== 'skip' &&
    overlapPolicy !== 'queue_one'
  ) {
    return {
      ok: false,
      error: timingReject(
        'overlap-policy-invalid',
        "overlapPolicy must be 'allow', 'skip', or 'queue_one'",
      ),
    };
  }
  if (threaded && overlapPolicy !== undefined && overlapPolicy !== 'allow') {
    return {
      ok: false,
      error: timingReject(
        'overlap-policy-not-applicable',
        'threaded agent schedules only support the allow overlap policy',
      ),
    };
  }
  let parsedCatchUp: FlowsafeSchedule['catchUp'];
  if (catchUp !== undefined) {
    const { maxMissed, windowMs } =
      catchUp && typeof catchUp === 'object' && !Array.isArray(catchUp)
        ? (catchUp as Record<string, unknown>)
        : {};
    if (
      typeof maxMissed !== 'number' ||
      !Number.isInteger(maxMissed) ||
      maxMissed < 0 ||
      maxMissed > SCHEDULE_CATCH_UP_MAX_MISSED ||
      typeof windowMs !== 'number' ||
      !Number.isInteger(windowMs) ||
      windowMs < 60_000 ||
      windowMs > SCHEDULE_CATCH_UP_MAX_WINDOW_MS
    ) {
      return {
        ok: false,
        error: timingReject(
          'catch-up-out-of-range',
          `catchUp requires an integer maxMissed from 0 to ${SCHEDULE_CATCH_UP_MAX_MISSED} and an integer windowMs from 60000 to ${SCHEDULE_CATCH_UP_MAX_WINDOW_MS}`,
        ),
      };
    }
    parsedCatchUp = { maxMissed, windowMs };
  }
  if (
    jitterMs !== undefined &&
    (typeof jitterMs !== 'number' ||
      !Number.isInteger(jitterMs) ||
      jitterMs < 0 ||
      jitterMs > SCHEDULE_JITTER_MAX_MS)
  ) {
    return {
      ok: false,
      error: timingReject(
        'jitter-out-of-range',
        `jitterMs must be an integer from 0 to ${SCHEDULE_JITTER_MAX_MS}`,
      ),
    };
  }
  return {
    ok: true,
    value: {
      ...(overlapPolicy !== undefined ? { overlapPolicy } : {}),
      ...(parsedCatchUp !== undefined ? { catchUp: parsedCatchUp } : {}),
      ...(jitterMs !== undefined ? { jitterMs } : {}),
    },
  };
}

function jitterIntervalRejection(
  jitterMs: number | undefined,
  intervalMs: number,
): Rejection | undefined {
  if (jitterMs !== undefined && jitterMs >= intervalMs) {
    return timingReject(
      'jitter-out-of-range',
      'jitterMs must be below the sampled cron interval',
    );
  }
}

function nonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0;
}

function metadataOrReject(value: unknown): Validated<Record<string, unknown>> {
  if (
    value === undefined ||
    typeof value !== 'object' ||
    value === null ||
    Array.isArray(value)
  ) {
    return {
      ok: false,
      error: reject('metadata-invalid', 'metadata must be an object'),
    };
  }
  if (someValueExceedsRunInputDepth(value)) {
    return {
      ok: false,
      error: reject('input-too-deep', runInputDepthMessage('a metadata value')),
    };
  }
  return { ok: true, value: value as Record<string, unknown> };
}

function validateMemoryIds(
  body: Record<string, unknown>,
): Rejection | undefined {
  const hasThread = body.threadId !== undefined;
  const hasResource = body.resourceId !== undefined;
  if (hasThread && !nonEmptyString(body.threadId)) {
    return reject('threadId-invalid', 'threadId must be a non-empty string');
  }
  if (hasResource && !nonEmptyString(body.resourceId)) {
    return reject(
      'resourceId-invalid',
      'resourceId must be a non-empty string',
    );
  }
  if (!hasThread) {
    const offender = ['resourceId', 'signalType', 'ifActive', 'ifIdle'].find(
      (field) => body[field] !== undefined,
    );
    if (offender !== undefined) {
      return reject(
        `threadless-field:${offender}`,
        `${offender} requires threadId`,
      );
    }
    return undefined;
  }
  if (!hasResource) {
    return reject(
      'resourceId-required',
      'resourceId is required when threadId is set',
    );
  }
  requireMemoryId(body.threadId as string, 'threadId');
  requireMemoryId(body.resourceId as string, 'resourceId');
  return undefined;
}

function normalizeAgentTarget(
  scheduleId: string,
  values: Record<string, unknown>,
): Validated<ScheduleTarget> {
  const parsed = ScheduleInputSchema.safeParse({
    scheduleId,
    agentId: values.agentId,
    prompt: values.prompt,
    threadId: values.threadId,
    resourceId: values.resourceId,
    signalType: values.signalType,
    tagName: values.tagName,
    attributes: values.attributes,
    providerOptions: values.providerOptions,
    ifActive: values.ifActive,
    ifIdle: values.ifIdle,
  });
  if (!parsed.success) {
    return {
      ok: false,
      error: reject(
        'agent-options-invalid',
        parsed.error.issues[0]?.message ?? 'invalid agent schedule options',
      ),
    };
  }
  const {
    scheduleId: _scheduleId,
    agentId,
    prompt,
    ...runtimeFields
  } = parsed.data;
  return {
    ok: true,
    value: {
      type: 'agent',
      agentId,
      prompt,
      ...(values.name !== undefined ? { name: values.name as string } : {}),
      ...runtimeFields,
    },
  };
}

/** Build a fresh server-id'd Schedule row from a create body. */
function buildCreateRow(
  body: Record<string, unknown>,
  now: number,
  minFireIntervalMs: number,
): Validated<FlowsafeSchedule> {
  const unsupportedTiming = ['runAt', 'endAt'].find((field) =>
    Object.hasOwn(body, field),
  );
  if (unsupportedTiming !== undefined) {
    return {
      ok: false,
      error: reject(
        `field-not-allowed:${unsupportedTiming}`,
        `field '${unsupportedTiming}' is not settable on a Flowsafe schedule`,
      ),
    };
  }
  const hasWorkflow = 'workflowId' in body && body.workflowId !== undefined;
  const hasAgent = 'agentId' in body && body.agentId !== undefined;
  if (hasWorkflow === hasAgent) {
    return {
      ok: false,
      error: reject(
        'target-ambiguous',
        'exactly one of workflowId or agentId is required',
      ),
    };
  }
  const oneOff = body.at !== undefined;
  if (oneOff === (body.cron !== undefined)) {
    return { ok: false, error: ambiguousTiming() };
  }
  const timing = oneOff
    ? oneOffFireOrReject(body, now, minFireIntervalMs)
    : cronFireOrReject(body.cron, body.timezone, now, minFireIntervalMs);
  if (!timing.ok) return timing;
  const { intervalMs, ...timingFields } =
    'intervalMs' in timing.value
      ? timing.value
      : { ...timing.value, intervalMs: undefined };
  const policy = parseFirePolicy(body, hasAgent && body.threadId !== undefined);
  if (!policy.ok) return policy;
  if (intervalMs !== undefined) {
    const jitter = jitterIntervalRejection(policy.value.jitterMs, intervalMs);
    if (jitter) return { ok: false, error: jitter };
  }

  const status =
    body.status === undefined ? 'active' : (body.status as Schedule['status']);
  if (status !== 'active' && status !== 'paused') {
    return {
      ok: false,
      error: reject('status-invalid', "status must be 'active' or 'paused'"),
    };
  }

  let clientMetadata: Record<string, unknown> = {};
  if (body.metadata !== undefined) {
    const parsedMetadata = metadataOrReject(body.metadata);
    if (!parsedMetadata.ok) return parsedMetadata;
    clientMetadata = parsedMetadata.value;
  }
  const common = {
    ...timingFields,
    ...policy.value,
    status,
    createdAt: now,
    updatedAt: now,
    ...(body.metadata !== undefined ? { metadata: clientMetadata } : {}),
  };

  if (hasWorkflow) {
    const unknown = firstUnknownField(body, WORKFLOW_CREATE_FIELDS);
    if (unknown !== undefined) {
      return {
        ok: false,
        error: reject(
          `field-not-allowed:${unknown}`,
          `field '${unknown}' is not settable on a workflow schedule`,
        ),
      };
    }
    if (!nonEmptyString(body.workflowId)) {
      return {
        ok: false,
        error: reject(
          'workflowId-invalid',
          'workflowId must be a non-empty string',
        ),
      };
    }
    const reserved = reservedContextRejection(body, 'workflow');
    if (reserved) return { ok: false, error: reserved };
    const target: ScheduleTarget = {
      type: 'workflow',
      workflowId: body.workflowId,
      ...(body.inputData !== undefined ? { inputData: body.inputData } : {}),
      ...(body.initialState !== undefined
        ? { initialState: body.initialState }
        : {}),
      ...(body.requestContext !== undefined
        ? { requestContext: body.requestContext as Record<string, unknown> }
        : {}),
    };
    const deep = targetDepthRejection(target);
    if (deep) return { ok: false, error: deep };
    return {
      ok: true,
      value: {
        id: `${WORKFLOW_SCHEDULE_PREFIX}${crypto.randomUUID()}`,
        target,
        ...common,
      },
    };
  }

  // Agent schedule.
  const unknown = firstUnknownField(body, AGENT_CREATE_FIELDS);
  if (unknown !== undefined) {
    return {
      ok: false,
      error: reject(
        `field-not-allowed:${unknown}`,
        `field '${unknown}' is not settable on an agent schedule`,
      ),
    };
  }
  if (!nonEmptyString(body.agentId)) {
    return {
      ok: false,
      error: reject('agentId-invalid', 'agentId must be a non-empty string'),
    };
  }
  if (!nonEmptyString(body.prompt)) {
    return {
      ok: false,
      error: reject('prompt-invalid', 'prompt must be a non-empty string'),
    };
  }
  if (body.name !== undefined && typeof body.name !== 'string') {
    return {
      ok: false,
      error: reject('name-invalid', 'name must be a string'),
    };
  }
  const memory = validateMemoryIds(body);
  if (memory) return { ok: false, error: memory };
  const reserved = reservedContextRejection(body, 'agent');
  if (reserved) return { ok: false, error: reserved };
  const agentTarget = normalizeAgentTarget('pending', body);
  if (!agentTarget.ok) return agentTarget;
  const deep = targetDepthRejection(agentTarget.value);
  if (deep) return { ok: false, error: deep };
  return {
    ok: true,
    value: {
      id: `${AGENT_SCHEDULE_PREFIX}${crypto.randomUUID()}`,
      target: agentTarget.value,
      ...common,
      ownerType: 'agent',
      ownerId: body.agentId,
    },
  };
}

const FENCE_GATED_SCHEDULE_OPERATIONS = new Set<ScheduleOperation>([
  'create',
  'update',
  'resume',
]);

function captureScheduleMutations(
  store: ScheduleFacadeStore,
  executionFence: ExecutionFenceWiring,
): FencedScheduleMutationCapability | undefined {
  const capability = store[FENCED_SCHEDULE_STORAGE];
  if (capability === undefined) {
    if (executionFence !== 'none') {
      throw new Error('fenced schedule storage capability is unavailable');
    }
    return undefined;
  }
  if (
    capability === null ||
    typeof capability !== 'object' ||
    Array.isArray(capability)
  ) {
    throw new Error('schedule mutation capability is malformed');
  }
  const {
    database,
    createOwnedSchedule,
    updateSchedule,
    pauseSchedule,
    resumeSchedule,
    deleteOwnedSchedule,
    observeScheduleMutation,
  } = capability;
  if (
    !database ||
    typeof database !== 'object' ||
    Array.isArray(database) ||
    typeof database.prepare !== 'function' ||
    typeof database.batch !== 'function' ||
    typeof createOwnedSchedule !== 'function' ||
    typeof updateSchedule !== 'function' ||
    typeof pauseSchedule !== 'function' ||
    typeof resumeSchedule !== 'function' ||
    typeof deleteOwnedSchedule !== 'function' ||
    typeof observeScheduleMutation !== 'function'
  ) {
    throw new Error('schedule mutation capability is malformed');
  }
  if (executionFence !== 'none' && !executionFence.usesDatabase(database)) {
    throw new Error('schedule storage binding disagrees with execution fence');
  }
  return {
    database,
    createOwnedSchedule: createOwnedSchedule.bind(capability),
    updateSchedule: updateSchedule.bind(capability),
    pauseSchedule: pauseSchedule.bind(capability),
    resumeSchedule: resumeSchedule.bind(capability),
    deleteOwnedSchedule: deleteOwnedSchedule.bind(capability),
    observeScheduleMutation: observeScheduleMutation.bind(capability),
  };
}

export function createScheduleRouter(
  options: ScheduleRouterOptions,
): ScheduleRouter {
  const {
    executionFence,
    resolve,
    store,
    targetPolicy,
    defaultOverlapPolicy = 'allow',
    audit: auditSink,
  } = options;
  const mutations = captureScheduleMutations(store, executionFence);
  const roles = options.roles ?? RUN_START_ROLES;
  const maxSchedules = nonnegativeSafeInteger(
    options.maxSchedules ?? 100,
    'maxSchedules',
  );
  const minFireIntervalMs = positiveSafeInteger(
    options.minFireIntervalMs ?? 60_000,
    'minFireIntervalMs',
  );
  const maxContentBytes = nonnegativeSafeInteger(
    options.maxContentBytes ?? 16_384,
    'schedule maxContentBytes',
  );
  const base = options.basePath ?? '/api/schedules';
  const baseSegments = base.split('/').filter(Boolean);
  const view = (schedule: FlowsafeSchedule) =>
    toView(schedule, defaultOverlapPolicy);

  return async (request) => {
    const url = new URL(request.url);
    const segments = url.pathname.split('/').filter(Boolean);
    if (
      segments.length < baseSegments.length ||
      segments.length > baseSegments.length + 2 ||
      baseSegments.some((seg, i) => segments[i] !== seg)
    ) {
      return null;
    }
    // Malformed percent-encoding in the id is not a real route target —
    // route-absent, never a pre-auth decodeURIComponent throw out of the handler.
    let id: string | undefined;
    if (segments.length > baseSegments.length) {
      id = safeDecodeSegment(segments[baseSegments.length]);
      if (id === undefined) return null;
    }
    const sub =
      segments.length === baseSegments.length + 2
        ? segments[baseSegments.length + 1]
        : undefined;

    // Resolve the (method, path shape) into an operation, or fall through / 405.
    const operation = resolveOperation(request.method, id, sub);
    if (operation === null) return null;
    if (operation === undefined) {
      return json({ error: 'method not allowed' }, 405);
    }
    const isMutation =
      operation !== 'get' &&
      operation !== 'list' &&
      operation !== 'preview' &&
      operation !== 'triggers';

    // `context` is hoisted so the audit closure can read it. It stays undefined
    // until resolve succeeds, and the closure
    // no-ops while it is — so a pre-auth failure never writes the log (an
    // unauthenticated flood cannot spam the audit sink).
    let context: ActorContext | undefined;
    const reportError = (
      type: 'schedule.route-audit-error' | 'schedule.route-mutation-error',
      error: unknown,
    ): void => {
      try {
        console.error(
          JSON.stringify({
            type,
            operation,
            ...(id !== undefined ? { scheduleId: id } : {}),
            reason: hostErrorText(error, true),
          }),
          error,
        );
      } catch {
        // Diagnostics cannot change the request's selected outcome.
      }
    };
    const audit = async (
      outcome: 'accepted' | 'rejected',
      reason?: string,
    ): Promise<void> => {
      if (!auditSink || !context) return;
      // A benign read is not audited; only its denial is.
      if (!isMutation && outcome === 'accepted') return;
      try {
        await auditSink.call(options, {
          type: 'schedule.route',
          ...(context.deploymentTag !== undefined
            ? { deploymentTag: context.deploymentTag }
            : {}),
          actorId: context.actor.id,
          operation,
          ...(id !== undefined ? { scheduleId: id } : {}),
          outcome,
          ...(reason !== undefined ? { reason } : {}),
          timestamp: new Date().toISOString(),
        });
      } catch (error) {
        reportError('schedule.route-audit-error', error);
      }
    };

    try {
      // 1. Resolve.
      const resolved = await resolve(request);
      if (!resolved) return json({ error: 'authentication required' }, 401);
      context = captureActorContext(resolved);
      const mutation: MutationEpochContext = Object.freeze({
        mutationEpoch: context.mutationEpoch,
      });

      // CREATE has no resource to resolve yet, so its coarse role gate comes
      // immediately after authentication.
      if (operation === 'create' && !roles.includes(context.actor.role)) {
        await audit('rejected', 'forbidden-role');
        return json({ error: 'forbidden' }, 403);
      }

      // The execution fence, after authentication so a refusal is auditable
      // and tells an anonymous caller nothing about the deployment's state.
      // Only the operations that ARM future fires are gated: pause and delete
      // remove work, which is the direction a drain is going, and reads stay
      // open in every state.
      if (FENCE_GATED_SCHEDULE_OPERATIONS.has(operation)) {
        const reading = await readExecutionFence(executionFence);
        if (!admitsWorkAuthoring(reading)) {
          await audit('rejected', 'execution-fenced');
          return executionFencedResponse(
            reading.state,
            `schedule ${operation}`,
          );
        }
      }

      // LIST returns only schedules this principal may read. Reviewer/admin
      // policy is applied by canAccessResource; owners always retain access.
      if (operation === 'list') {
        const accessContext = context;
        const all = await store.listSchedules();
        const accessible = await Promise.all(
          all.map(async (schedule) => ({
            schedule,
            allowed: await accessContext.canAccessResource(
              'schedule',
              schedule.id,
              'read',
            ),
          })),
        );
        return json({
          schedules: accessible
            .filter((entry) => entry.allowed)
            .map((entry) => view(entry.schedule)),
        });
      }

      // CREATE — count cap, field/cron/fire-rate/reserved-key checks, persist.
      if (operation === 'create') {
        const parsed = await readBody(request, maxContentBytes);
        if (parsed instanceof Response) {
          await audit(
            'rejected',
            parsed.status === 413 ? 'payload-too-large' : 'malformed-body',
          );
          return parsed;
        }
        const built = buildCreateRow(parsed, Date.now(), minFireIntervalMs);
        if (!built.ok) {
          await audit('rejected', built.error.reason);
          return rejectionResponse(built.error);
        }
        const targetDecision = targetPolicy.authorize(
          built.value.target,
          context.actor.role,
        );
        if (!targetDecision.allowed) {
          await audit('rejected', targetDecision.reason);
          return targetRefusalResponse(targetDecision.status);
        }
        await requireTargetOwner(
          context,
          built.value.target,
          context.resourceOwner,
          options.validateThreadTarget,
        );
        const row = scheduleWithCreatorRole(built.value, context.actor.role);
        const created = mutations
          ? await mutations.createOwnedSchedule(
              row,
              context.resourceOwner,
              maxSchedules,
              mutation,
            )
          : await store.createOwnedSchedule(
              row,
              context.resourceOwner,
              maxSchedules,
            );
        if (!created) {
          await audit('rejected', 'schedule-count-cap');
          return json(
            { error: `deployment schedule cap of ${maxSchedules} reached` },
            400,
          );
        }
        await audit('accepted');
        return json({ schedule: view(created) }, 201);
      }

      // Everything below addresses ONE schedule by id — 404 (no oracle) on a
      // missing or foreign one, before role checks or storage access.
      const scheduleId = id as string;
      await requireResourceAccess(
        context,
        'schedule',
        scheduleId,
        isMutation ? 'write' : 'read',
        'schedule',
      );
      if (isMutation && !roles.includes(context.actor.role)) {
        await audit('rejected', 'forbidden-role');
        return json({ error: 'forbidden' }, 403);
      }
      if (operation === 'triggers') {
        // A delete-requested schedule remains owned while an indeterminate
        // dispatch is reconciled. Its trigger history is the only public handle
        // for that run, so keep it readable until settlement finalizes deletion.
        // Default the limit so an omitted/garbage `?limit` never returns an
        // UNBOUNDED history (trigger rows grow per fire; SCHEDULE_TRIGGER_
        // RETENTION_DAYS is opt-in/unset by default).
        const limit = clampLimit(url.searchParams.get('limit')) ?? 100;
        const triggers = await store.listTriggers(scheduleId, { limit });
        return json({ triggers: triggers.map(toTriggerView) });
      }

      if (operation === 'delete') {
        const outcome = mutations
          ? await mutations.deleteOwnedSchedule(scheduleId, mutation)
          : await store.deleteOwnedSchedule(scheduleId);
        await audit('accepted');
        return outcome === 'pending'
          ? json({ ok: true, pending: true }, 202)
          : json({ ok: true });
      }

      let existing = await store.getSchedule(scheduleId);
      if (
        existing &&
        mutations &&
        ((operation === 'pause' && existing.status === 'paused') ||
          (operation === 'resume' && existing.status === 'active'))
      ) {
        existing = await mutations.observeScheduleMutation(
          scheduleId,
          operation,
          mutation,
        );
      }
      if (!existing) {
        await audit('rejected', 'not-found');
        return json({ error: 'not found' }, 404);
      }

      if (operation === 'get') {
        return json({ schedule: view(existing) });
      }

      if (operation === 'preview') {
        const rawCount = url.searchParams.get('count');
        const count = rawCount === null ? 10 : Number(rawCount);
        if (
          (rawCount !== null && !/^\d+$/.test(rawCount)) ||
          !Number.isInteger(count) ||
          count < 1 ||
          count > SCHEDULE_PREVIEW_MAX_COUNT
        ) {
          const error = timingReject(
            'count-invalid',
            `count must be an integer from 1 to ${SCHEDULE_PREVIEW_MAX_COUNT}`,
          );
          await audit('rejected', error.reason);
          return rejectionResponse(error);
        }
        let fires: ScheduleFirePreview[];
        try {
          fires = previewScheduleFires(existing, { after: Date.now(), count });
        } catch (error) {
          await audit('rejected', 'cron-invalid');
          return json(
            { error: error instanceof Error ? error.message : 'invalid cron' },
            400,
          );
        }
        return json({
          scheduleId,
          status: existing.status,
          completed: existing.completedAt !== undefined,
          overlapPolicy: effectiveOverlapPolicy(existing, defaultOverlapPolicy),
          fires,
        });
      }

      if (operation === 'pause') {
        if (existing.status === 'paused') {
          await audit('accepted');
          return json({ schedule: view(existing) });
        }
        const updated = mutations
          ? await mutations.pauseSchedule(scheduleId, mutation)
          : await store.updateSchedule(scheduleId, { status: 'paused' });
        await audit('accepted');
        return json({ schedule: view(updated) });
      }

      if (operation === 'resume') {
        const now = Date.now();
        const refusal =
          existing.completedAt !== undefined
            ? completedSchedule()
            : existing.at !== undefined && existing.at <= now
              ? atInPast()
              : undefined;
        if (refusal) {
          await audit('rejected', refusal.reason);
          return rejectionResponse(refusal);
        }
        if (existing.status === 'active') {
          await audit('accepted');
          return json({ schedule: view(existing) });
        }
        // Re-activating recomputes nextFireAt from now (core's resume semantics).
        // Guarded: a legacy row with a calendrically-impossible cron would else
        // throw an unaudited 500 here (create now rejects such crons, so this is
        // defense-in-depth for pre-existing rows).
        const nextFire =
          existing.at === undefined
            ? nextFireOrReject(existing.cron, existing.timezone, now)
            : { ok: true as const, value: existing.at };
        if (!nextFire.ok) {
          await audit('rejected', nextFire.error.reason);
          return json({ error: nextFire.error.message }, nextFire.error.status);
        }
        const nextFireAt = nextFire.value;
        const updated = mutations
          ? await mutations.resumeSchedule(
              scheduleId,
              {
                expectedCron: existing.cron,
                expectedTimezone: existing.timezone,
                ...(existing.at === undefined
                  ? {}
                  : { expectedAt: existing.at }),
                nextFireAt,
              },
              mutation,
            )
          : await store.updateSchedule(scheduleId, {
              status: 'active',
              nextFireAt,
            });
        await audit('accepted');
        return json({ schedule: view(updated) });
      }

      // UPDATE (PATCH).
      const parsed = await readBody(request, maxContentBytes);
      if (parsed instanceof Response) {
        await audit(
          'rejected',
          parsed.status === 413 ? 'payload-too-large' : 'malformed-body',
        );
        return parsed;
      }
      const patch = buildUpdatePatch(
        existing,
        parsed,
        minFireIntervalMs,
        Date.now(),
      );
      if (!patch.ok) {
        await audit('rejected', patch.error.reason);
        return rejectionResponse(patch.error);
      }
      if (patch.value.target !== undefined) {
        const targetDecision = targetPolicy.authorize(
          patch.value.target,
          scheduleCreatorRole(existing),
        );
        if (!targetDecision.allowed) {
          await audit('rejected', targetDecision.reason);
          return targetRefusalResponse(targetDecision.status);
        }
        const scheduleOwner = await context.resourceOwnerFor(
          'schedule',
          scheduleId,
        );
        if (!scheduleOwner) {
          throw new RunRouteError(404, 'schedule not found');
        }
        await requireTargetOwner(
          context,
          patch.value.target,
          scheduleOwner,
          options.validateThreadTarget,
        );
      }
      const checksTiming =
        patch.value.nextFireAt !== undefined ||
        patch.value.status === 'active' ||
        POLICY_FIELDS.some((field) => patch.value[field] !== undefined);
      const updated = mutations
        ? await mutations.updateSchedule(
            scheduleId,
            patch.value,
            mutation,
            ...(checksTiming
              ? ([
                  { at: existing.at, completedAt: existing.completedAt },
                ] as const)
              : []),
          )
        : await store.updateSchedule(scheduleId, patch.value);
      await audit('accepted');
      return json({ schedule: view(updated) });
    } catch (error) {
      // A fence that could not be READ is not evidence the deployment is open,
      // so it degrades closed with its own retryable 503 rather than the
      // generic 500 below — an operator must be able to tell a deployment
      // that is being migrated from one that is broken.
      if (isExecutionFenceRefusal(error)) {
        await audit(
          'rejected',
          error.reason.code === 'EXECUTION_FENCED'
            ? 'execution-fenced'
            : 'execution-fence-unreadable',
        );
        return json(
          { error: error.message, reason: error.reason },
          error.status,
        );
      }
      if (
        error instanceof InvalidMutationEpochError ||
        error instanceof MutationEpochMismatchError ||
        error instanceof ScheduleMutationConflictError ||
        error instanceof ScheduleMutationOutcomeUnknownError
      ) {
        if (error instanceof ScheduleMutationOutcomeUnknownError) {
          reportError('schedule.route-mutation-error', error);
        }
        await audit(
          'rejected',
          'classification' in error.reason
            ? `${error.reason.code}:${error.reason.classification}`
            : error.reason.code,
        );
        return json(
          { error: error.message, reason: error.reason },
          error.status,
        );
      }
      if (error instanceof RunRouteError && isRefusalStatus(error.status)) {
        await audit(
          'rejected',
          error.status === 404
            ? 'resource-not-found'
            : `route-error-${error.status}`,
        );
        return json({ error: error.message }, error.status);
      }
      if (error instanceof ActorResolutionError) {
        // Pre-auth: unauthenticated, so not audited.
        return json({ error: 'forbidden' }, 403);
      }
      return internalErrorResponse('schedules', error);
    }
  };
}

/**
 * Map (method, path shape) to an operation. `null` = not our route (fall
 * through); `undefined` = our path but a wrong method (405).
 */
function resolveOperation(
  method: string,
  id: string | undefined,
  sub: string | undefined,
): ScheduleOperation | null | undefined {
  if (id === undefined) {
    if (method === 'POST') return 'create';
    if (method === 'GET') return 'list';
    return undefined;
  }
  if (sub === undefined) {
    if (method === 'GET') return 'get';
    if (method === 'PATCH') return 'update';
    if (method === 'DELETE') return 'delete';
    return undefined;
  }
  if (sub === 'pause') return method === 'POST' ? 'pause' : undefined;
  if (sub === 'resume') return method === 'POST' ? 'resume' : undefined;
  if (sub === 'preview') return method === 'GET' ? 'preview' : undefined;
  if (sub === 'triggers') return method === 'GET' ? 'triggers' : undefined;
  return null;
}

function buildUpdatePatch(
  existing: FlowsafeSchedule,
  body: Record<string, unknown>,
  minFireIntervalMs: number,
  now: number,
): Validated<FlowsafeScheduleUpdate> {
  const hasAt = body.at !== undefined;
  const hasCron = body.cron !== undefined;
  if (hasAt && hasCron) return { ok: false, error: ambiguousTiming() };
  const at = hasAt
    ? oneOffFireOrReject(body, now, minFireIntervalMs)
    : undefined;
  if (at && !at.ok) return at;
  const oneOff = hasAt || (!hasCron && existing.at !== undefined);
  if (oneOff && !hasAt) {
    const options = oneOffOptionsRejection(body);
    if (options) return { ok: false, error: options };
  }
  const allowed =
    existing.target.type === 'workflow'
      ? WORKFLOW_UPDATE_FIELDS
      : AGENT_UPDATE_FIELDS;
  const unknown = firstUnknownField(body, allowed);
  if (unknown !== undefined) {
    return {
      ok: false,
      error: reject(
        `field-not-allowed:${unknown}`,
        `field '${unknown}' is not updatable`,
      ),
    };
  }

  const threaded =
    existing.target.type === 'agent' && existing.target.threadId !== undefined;
  const policy = parseFirePolicy(body, threaded);
  if (!policy.ok) return policy;
  const patch: FlowsafeScheduleUpdate = at
    ? { ...at.value, timezone: undefined, ...policy.value }
    : { ...policy.value };
  if (at) {
    if (existing.at === undefined) {
      patch.overlapPolicy = policy.value.overlapPolicy ?? null;
      patch.catchUp = null;
      patch.jitterMs = null;
    }
  } else if (hasCron || body.timezone !== undefined) {
    const timing = cronFireOrReject(
      hasCron ? body.cron : existing.cron,
      body.timezone !== undefined ? body.timezone : existing.timezone,
      now,
      minFireIntervalMs,
    );
    if (!timing.ok) return timing;
    const jitter = jitterIntervalRejection(
      policy.value.jitterMs ?? existing.jitterMs,
      timing.value.intervalMs,
    );
    if (jitter) return { ok: false, error: jitter };
    patch.cron = timing.value.cron;
    if (body.timezone !== undefined) patch.timezone = timing.value.timezone;
    if (hasCron) patch.at = null;
    patch.nextFireAt = timing.value.nextFireAt;
  } else if (policy.value.jitterMs !== undefined) {
    const sample = sampleFireInterval(existing.cron, existing.timezone, now);
    if (!sample.ok) return sample;
    const jitter = jitterIntervalRejection(
      policy.value.jitterMs,
      sample.value.intervalMs,
    );
    if (jitter) return { ok: false, error: jitter };
  }

  if (body.status !== undefined) {
    if (body.status !== 'active' && body.status !== 'paused') {
      return {
        ok: false,
        error: reject('status-invalid', "status must be 'active' or 'paused'"),
      };
    }
    patch.status = body.status;
  }

  if (existing.completedAt !== undefined) {
    if (hasAt || hasCron) {
      patch.completedAt = null;
      patch.status = 'active';
    } else if (patch.status === 'active') {
      return { ok: false, error: completedSchedule() };
    }
  } else if (
    !hasAt &&
    !hasCron &&
    patch.status === 'active' &&
    existing.status === 'paused' &&
    existing.at !== undefined &&
    existing.at <= now
  ) {
    return { ok: false, error: atInPast() };
  }

  const reserved = reservedContextRejection(body, existing.target.type);
  if (reserved) return { ok: false, error: reserved };

  // Patch the target in place (kind is fixed at create — a workflow schedule
  // stays a workflow schedule). Only the settable target fields are merged.
  const nextTarget = patchTarget(existing, body);
  if (!nextTarget.ok) return nextTarget;
  if (nextTarget.value !== undefined) {
    const deep = targetDepthRejection(nextTarget.value);
    if (deep) return { ok: false, error: deep };
    patch.target = nextTarget.value;
  }

  if (body.metadata !== undefined) {
    const clientMeta = metadataOrReject(body.metadata);
    if (!clientMeta.ok) return clientMeta;
    patch.metadata = clientMeta.value;
  }

  return { ok: true, value: patch };
}

/** Merge the settable target fields; returns undefined when nothing target-side changed. */
function patchTarget(
  existing: Schedule,
  body: Record<string, unknown>,
): Validated<ScheduleTarget | undefined> {
  const target = existing.target;
  if (target.type === 'workflow') {
    const changed =
      body.inputData !== undefined ||
      body.initialState !== undefined ||
      body.requestContext !== undefined;
    if (!changed) return { ok: true, value: undefined };
    return {
      ok: true,
      value: {
        ...target,
        ...(body.inputData !== undefined ? { inputData: body.inputData } : {}),
        ...(body.initialState !== undefined
          ? { initialState: body.initialState }
          : {}),
        ...(body.requestContext !== undefined
          ? { requestContext: body.requestContext as Record<string, unknown> }
          : {}),
      },
    };
  }
  const agentKeys = [
    'prompt',
    'name',
    'signalType',
    'tagName',
    'attributes',
    'providerOptions',
    'ifActive',
    'ifIdle',
  ];
  if (!agentKeys.some((key) => body[key] !== undefined)) {
    return { ok: true, value: undefined };
  }
  const merged = { ...target } as Record<string, unknown>;
  for (const key of agentKeys) {
    if (body[key] !== undefined) merged[key] = body[key];
  }
  if (!nonEmptyString(merged.prompt)) {
    return {
      ok: false,
      error: reject('prompt-invalid', 'prompt must be a non-empty string'),
    };
  }
  if (merged.name !== undefined && typeof merged.name !== 'string') {
    return {
      ok: false,
      error: reject('name-invalid', 'name must be a string'),
    };
  }
  if (
    merged.threadId === undefined &&
    ['resourceId', 'signalType', 'ifActive', 'ifIdle'].some(
      (field) => merged[field] !== undefined,
    )
  ) {
    return {
      ok: false,
      error: reject(
        'threadless-options',
        'resourceId, signalType, ifActive, and ifIdle require threadId',
      ),
    };
  }
  if (merged.threadId !== undefined && merged.resourceId === undefined) {
    return {
      ok: false,
      error: reject(
        'resourceId-required',
        'resourceId is required when threadId is set',
      ),
    };
  }
  const normalized = normalizeAgentTarget(existing.id, merged);
  return normalized.ok ? { ok: true, value: normalized.value } : normalized;
}

function effectiveOverlapPolicy(
  schedule: FlowsafeSchedule,
  defaultOverlapPolicy: ScheduleOverlapPolicy,
): ScheduleOverlapPolicy {
  if (
    schedule.at !== undefined ||
    (schedule.target.type === 'agent' && schedule.target.threadId !== undefined)
  ) {
    return 'allow';
  }
  return schedule.overlapPolicy ?? defaultOverlapPolicy;
}

function toView(
  schedule: FlowsafeSchedule,
  defaultOverlapPolicy: ScheduleOverlapPolicy,
): AnySchedule & Pick<FlowsafeSchedule, 'at' | 'completedAt'> & SchedulePolicy {
  const view = toScheduleView(schedule);
  if (!view) {
    // Unreachable for a well-formed row; return a minimal fallback rather than
    // throw (a corrupt row must not 500 a whole list).
    return { id: schedule.id } as AnySchedule;
  }
  return {
    ...view,
    ...(schedule.at === undefined ? {} : { at: schedule.at, cron: '' }),
    ...(schedule.completedAt === undefined
      ? {}
      : { completedAt: schedule.completedAt }),
    overlapPolicy: effectiveOverlapPolicy(schedule, defaultOverlapPolicy),
    ...(schedule.catchUp === undefined ? {} : { catchUp: schedule.catchUp }),
    ...(schedule.jitterMs === undefined ? {} : { jitterMs: schedule.jitterMs }),
  };
}

function toTriggerView(trigger: ScheduleTrigger): ScheduleTrigger {
  if (trigger.metadata?.scheduleOrigin === undefined) return trigger;
  const { scheduleOrigin: _origin, ...metadata } = trigger.metadata;
  return { ...trigger, metadata };
}

function clampLimit(raw: string | null): number | undefined {
  if (raw === null) return undefined;
  const parsed = Number(raw);
  if (!Number.isInteger(parsed) || parsed < 1) return undefined;
  return Math.min(parsed, 200);
}

/** Size-cap the raw body at the wire, THEN parse it to a JSON object. */
async function readBody(
  request: Request,
  maxContentBytes: number,
): Promise<Record<string, unknown> | Response> {
  const raw = await readBoundedBody(
    request,
    maxContentBytes,
    'schedule body exceeds limit',
  );
  if (!raw.ok && raw.reason === 'payload-too-large') {
    return json({ error: `payload exceeds ${maxContentBytes} bytes` }, 413);
  }
  if (!raw.ok) {
    return json({ error: 'a JSON object body is required' }, 400);
  }
  try {
    const parsed = raw.text === '' ? {} : JSON.parse(raw.text);
    if (
      typeof parsed !== 'object' ||
      parsed === null ||
      Array.isArray(parsed)
    ) {
      return json({ error: 'a JSON object body is required' }, 400);
    }
    return parsed as Record<string, unknown>;
  } catch {
    return json({ error: 'a JSON object body is required' }, 400);
  }
}
