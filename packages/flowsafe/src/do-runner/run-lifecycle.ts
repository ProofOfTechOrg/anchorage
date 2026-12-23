// SPDX-License-Identifier: Apache-2.0

import {
  type ExecutionPrincipalKind,
  isExecutionPrincipalId,
  isExecutionPrincipalKind,
} from '../approval-api/principal-identity.js';
import { DoStatusError } from './do-status-error.js';
import { isPathSafeId } from './path-safe-id.js';
import {
  type HeldCloseInvocation,
  MAX_REMOTE_STEP_DISPATCH_EPOCHS,
  REMOTE_STEP_CONTROL_REFUSALS,
  type RunClosePending,
} from './remote-step-control.js';

/** Runtime-owned request-context key for durable run lifecycle metadata. */
export const RUN_LIFECYCLE_CONTEXT_KEY = 'flowsafe.runLifecycle';

export type RunTerminalStatus = 'cancelled' | 'timed_out';

const RUN_TERMINAL_ERRORS = {
  cancelled: { name: 'RunCancelledError', message: 'run was cancelled' },
  timed_out: { name: 'RunTimedOutError', message: 'run deadline expired' },
} as const satisfies Record<
  RunTerminalStatus,
  { name: string; message: string }
>;

/** The stored error of a terminal transition: the name consumers match on, and its message. */
export function runTerminalError(
  status: RunTerminalStatus,
): (typeof RUN_TERMINAL_ERRORS)[RunTerminalStatus] {
  return { ...RUN_TERMINAL_ERRORS[status] };
}

/**
 * The reason the runtime aborts a leg with: named `AbortError`, which Mastra
 * and the AI SDK read as an abort, with `cause` as its cause.
 */
export function legAbortReason(cause: Error): Error {
  return Object.assign(new Error(cause.message, { cause }), {
    name: 'AbortError',
  });
}

/**
 * The reason a leg's abort carries when a cancellation or timeout ends it:
 * one handled in its isolate that cuts it, or one recorded before its engine
 * run exists, by any instance, that refuses it. Its cause is the run's
 * terminal error: the engine reports a cut leg only as `canceled`, whichever
 * transition cut it.
 */
export function terminalLegAbortReason(status: RunTerminalStatus): Error {
  const { name, message } = runTerminalError(status);
  return legAbortReason(Object.assign(new Error(message), { name }));
}

export function pauseLegAbortReason(): Error {
  return legAbortReason(
    Object.assign(new Error('run paused at an entry boundary'), {
      name: 'RunPausedError',
    }),
  );
}

export function isPauseLegAbort(reason: unknown): boolean {
  return (
    reason instanceof Error &&
    reason.name === 'AbortError' &&
    reason.cause instanceof Error &&
    reason.cause.name === 'RunPausedError'
  );
}

/** The terminal status a {@link terminalLegAbortReason} names, if `reason` is one. */
export function terminalStatusOfLegAbort(
  reason: unknown,
): RunTerminalStatus | undefined {
  if (!(reason instanceof Error) || !(reason.cause instanceof Error))
    return undefined;
  const { name } = reason.cause;
  return (Object.keys(RUN_TERMINAL_ERRORS) as RunTerminalStatus[]).find(
    (status) => RUN_TERMINAL_ERRORS[status].name === name,
  );
}

/**
 * Whether `reason` is a {@link legAbortReason} for a leg whose run another
 * instance settled or whose row is no longer stored, so a caller cannot assume
 * a stored row to read.
 */
export function isSettledLegAbort(reason: unknown): boolean {
  return (
    reason instanceof Error && reason.cause instanceof RunSettledConflictError
  );
}

const RUN_TERMINAL_ERROR_CODES = [
  'CANCELLED',
  'TIMED_OUT',
  'INTERRUPTED',
  'RUN_STATE_NOT_STORABLE',
  'QUESTION_RESUME_FAILED',
  'INVALID_CHILD_AWAIT',
  'CHILD_AWAIT_RESUME_FAILED',
] as const;

export interface RunTerminalErrorEnvelope {
  code: (typeof RUN_TERMINAL_ERROR_CODES)[number];
  message: string;
}

export function isRunTerminalErrorCode(
  value: unknown,
): value is RunTerminalErrorEnvelope['code'] {
  return (RUN_TERMINAL_ERROR_CODES as readonly unknown[]).includes(value);
}

/** The `INTERRUPTED` envelope message of a run whose execution leg ended mid-step. */
export const RUN_INTERRUPTED_MESSAGE =
  'Run execution stopped mid-step before a durable outcome was recorded; external effects may have occurred. This run will not be automatically re-executed.';

/** The `RUN_STATE_NOT_STORABLE` envelope message of a run whose state could not be stored. */
export const RUN_STATE_NOT_STORABLE_MESSAGE =
  'Run state could not be stored because SQLite cannot parse it as JSON; the step that produced it may have had external effects. This run will not be automatically re-executed.';

export interface RunLifecycleBlockedReason {
  code: 'DISPUTED_SETTLEMENT';
  message: string;
}

export class RunLifecycleBlockedError extends Error {
  readonly reason: RunLifecycleBlockedReason;

  constructor(reason: RunLifecycleBlockedReason) {
    super(reason.message);
    this.name = 'RunLifecycleBlockedError';
    this.reason = reason;
  }
}

/**
 * A snapshot write over a settled run row that does not advance the row's
 * lifecycle, or one whose run provenance names another start than the stored
 * row's, settled or not: the stored row stands, and the writer (typically an
 * execution leg still running on another instance) is refused. Status 409, a
 * plain `status` field (see DoStatusError for why it is not a subclass).
 */
export class RunSettledConflictError extends Error {
  readonly status = 409;

  constructor(workflowId: string, runId: string) {
    super(
      `run '${runId}' of workflow '${workflowId}' is already settled; the write does not advance its lifecycle`,
    );
    this.name = 'RunSettledConflictError';
  }
}

/** A run snapshot SQLite cannot parse as JSON, refused before it is stored. */
export class RunStateNotStorableError extends DoStatusError {
  readonly status = 422;
  readonly reason = { code: 'RUN_STATE_NOT_STORABLE' } as const;

  constructor(workflowId: string, runId: string) {
    super(
      `run '${runId}' of workflow '${workflowId}' state cannot be stored: SQLite cannot parse it as JSON`,
    );
    this.name = 'RunStateNotStorableError';
  }
}

export interface RunTerminalCleanup {
  revision: number;
  status: RunTerminalStatus;
  cleanupCompleted: boolean;
  scheduleDispatch?: RunScheduleDispatch;
}

/**
 * Trusted settlement projection supplied by an economic-operation host.
 * Flowsafe only interprets `disputed`; every other state remains host-defined.
 */
export interface RunEconomicOperation {
  id: string;
  settlementState: string;
}

export interface RunScheduleDispatch {
  scheduleId: string;
  dispatchId: string;
}

export interface RunLifecyclePrincipal {
  kind: ExecutionPrincipalKind;
  id: string;
}

/** What a close waits for: the invocations its host must settle. */
export interface RunCloseHold {
  heldAt: number;
  invocations: HeldCloseInvocation[];
}

export interface RunLifecycleState {
  /** See {@link lifecycleVersion}. */
  version: 1 | 2;
  /** Monotonic compare-and-swap revision owned by the run's Durable Object. */
  revision: number;
  /** Epoch milliseconds. */
  deadlineAt?: number;
  /**
   * Epoch milliseconds at which the run object settled a run whose execution
   * leg ended mid-step as `failed`. Only the run object writes it. A settling
   * marker: see RUN_SETTLING_MARKERS.
   */
  interruptedAt?: number;
  /**
   * Epoch milliseconds at which start recovery ended a run whose start leg
   * stopped as `StartOutcomeUnknown`. A settling marker only
   * (RUN_SETTLING_MARKERS), so the guard refuses that leg's later writes; it
   * is not part of the run's summary.
   */
  startOutcomeUnknownAt?: number;
  /**
   * Epoch milliseconds at which the runtime recorded as `failed` a run whose
   * leg's write was refused as state that cannot be stored. A settling marker
   * (RUN_SETTLING_MARKERS).
   */
  stateNotStorableAt?: number;
  questionResumeFailedAt?: number;
  invalidChildAwaitAt?: number;
  childAwaitResumeFailedAt?: number;
  economicOperations?: RunEconomicOperation[];
  scheduleDispatch?: RunScheduleDispatch;
  pause?: {
    requestedAt: number;
    requestedBy: RunLifecyclePrincipal;
    reason: string;
    generation: number;
    honoringAt?: number;
    pausedAt?: number;
    restartAttemptToken?: string;
  };
  transitionIntent?: {
    status: RunTerminalStatus;
    requestedAt: number;
    replayPrincipals: RunLifecyclePrincipal[];
    expectedRevision?: number;
    expectedDeadlineAt?: number;
    childCascadeStarted?: true;
    /** Present only while the run is close-pending. */
    closeHold?: RunCloseHold;
  };
  terminal?: {
    status: RunTerminalStatus;
    error: RunTerminalErrorEnvelope & { code: 'CANCELLED' | 'TIMED_OUT' };
    transitionedAt: number;
    /** Exact identities allowed to replay this terminal transition after ownership release. */
    replayPrincipals: RunLifecyclePrincipal[];
    /** Set only after approval/dispatch/ownership cleanup has completed. */
    cleanupCompletedAt?: number;
    /** The host settlement that ended a held close. */
    settlement?: { digest: string; settledAt: number };
  };
}

/**
 * Lifecycle fields whose presence settles a run row. A write over a settled
 * row is admitted only when it advances the revision and carries
 * RUN_SETTLED_IDENTITY_PATHS unchanged; `FencedWorkflowsStorageD1` renders its
 * settled-row guard from both lists.
 */
export const RUN_SETTLING_MARKERS = [
  'terminal',
  'interruptedAt',
  'startOutcomeUnknownAt',
  'stateNotStorableAt',
  'questionResumeFailedAt',
  'invalidChildAwaitAt',
  'childAwaitResumeFailedAt',
] as const satisfies readonly (keyof RunLifecycleState)[];

type SettlingTimeMarker = Exclude<
  (typeof RUN_SETTLING_MARKERS)[number],
  'terminal'
>;

const SETTLING_TIME_MARKERS = RUN_SETTLING_MARKERS.filter(
  (marker): marker is SettlingTimeMarker => marker !== 'terminal',
);

type RunSettledIdentityPath =
  | SettlingTimeMarker
  | `terminal.${keyof NonNullable<RunLifecycleState['terminal']>}`;

/**
 * The failure a settling marker records for a run the runtime fails itself:
 * the error the snapshot stores and the envelope its summary carries.
 */
export const RUN_FAILURE_MARKERS = {
  interruptedAt: {
    errorName: 'RunInterruptedError',
    envelope: { code: 'INTERRUPTED', message: RUN_INTERRUPTED_MESSAGE },
  },
  stateNotStorableAt: {
    errorName: 'RunStateNotStorableError',
    envelope: {
      code: 'RUN_STATE_NOT_STORABLE',
      message: RUN_STATE_NOT_STORABLE_MESSAGE,
    },
  },
  questionResumeFailedAt: {
    errorName: 'QuestionResumeFailedError',
    envelope: {
      code: 'QUESTION_RESUME_FAILED',
      message: 'The question could not resume after repeated attempts.',
    },
  },
  invalidChildAwaitAt: {
    errorName: 'InvalidChildAwaitError',
    envelope: {
      code: 'INVALID_CHILD_AWAIT',
      message:
        'A children wait requires a valid descriptor and an armable top-level suspension.',
    },
  },
  childAwaitResumeFailedAt: {
    errorName: 'ChildAwaitResumeFailedError',
    envelope: {
      code: 'CHILD_AWAIT_RESUME_FAILED',
      message: 'The children wait could not resume.',
    },
  },
} as const satisfies Partial<
  Record<
    SettlingTimeMarker,
    { errorName: string; envelope: RunTerminalErrorEnvelope }
  >
>;

/** The envelope of the failure marker a lifecycle carries, if any. */
export function failureEnvelope(
  lifecycle: RunLifecycleState | undefined,
): RunTerminalErrorEnvelope | undefined {
  for (const marker of Object.keys(
    RUN_FAILURE_MARKERS,
  ) as (keyof typeof RUN_FAILURE_MARKERS)[])
    if (lifecycle?.[marker] !== undefined)
      return { ...RUN_FAILURE_MARKERS[marker].envelope };
  return undefined;
}

export const RUN_SETTLED_IDENTITY_PATHS = [
  ...SETTLING_TIME_MARKERS,
  'terminal.status',
  'terminal.transitionedAt',
] as const satisfies readonly RunSettledIdentityPath[];

export function nextLifecycleRevision(current: number): number {
  if (
    !Number.isSafeInteger(current) ||
    current < 0 ||
    current === Number.MAX_SAFE_INTEGER
  )
    throw new Error('run lifecycle revision cannot advance');
  return current + 1;
}

/** Version 2 marks a close-pending lifecycle, which a reader that does not know the hold must refuse. */
function lifecycleVersion(
  state: Pick<RunLifecycleState, 'transitionIntent'>,
): 1 | 2 {
  return state.transitionIntent?.closeHold ? 2 : 1;
}

/** The next revision of a lifecycle, or of a new one, with `patch` applied. */
export function advanceLifecycle(
  lifecycle: RunLifecycleState | undefined,
  patch: Omit<Partial<RunLifecycleState>, 'version' | 'revision'>,
): RunLifecycleState {
  const next = { ...lifecycle, ...patch };
  return {
    ...next,
    version: lifecycleVersion(next),
    revision: nextLifecycleRevision(lifecycle?.revision ?? 0),
  };
}

const RUN_CLOSE_REFUSALS = {
  RUN_CLOSE_NOT_PENDING: 'run is not waiting for a close settlement',
  RUN_CLOSE_SETTLEMENT_MISMATCH:
    'settlement does not match the pending run close',
  RUN_CLOSE_SETTLEMENT_CONFLICT: 'run close has a different settlement',
  REMOTE_STEP_HELD: 'remote step invocation is held',
} as const;

/** A refusal of a held close, or of an action a held invocation blocks. */
export class RunCloseRefusedError extends DoStatusError {
  readonly status: number;
  override readonly reason: { code: keyof typeof RUN_CLOSE_REFUSALS };

  constructor(code: keyof typeof RUN_CLOSE_REFUSALS) {
    super(RUN_CLOSE_REFUSALS[code]);
    this.name = 'RunCloseRefusedError';
    this.status = REMOTE_STEP_CONTROL_REFUSALS[code];
    this.reason = { code };
  }
}

/** The close a stored hold leaves pending, or undefined when nothing is held. */
export function runClosePending(
  lifecycle: RunLifecycleState | undefined,
): RunClosePending | undefined {
  const intent = lifecycle?.transitionIntent;
  if (!intent?.closeHold || lifecycle?.terminal) return undefined;
  return {
    status: intent.status,
    requestedAt: intent.requestedAt,
    ...(lifecycle?.deadlineAt === undefined
      ? {}
      : { runDeadlineAt: lifecycle.deadlineAt }),
    invocations: intent.closeHold.invocations,
  };
}

export function terminalCleanupFor(
  lifecycle: RunLifecycleState | undefined,
): RunTerminalCleanup | undefined {
  const terminalState = lifecycle?.terminal;
  if (!lifecycle || !terminalState) return undefined;
  return {
    revision: lifecycle.revision,
    status: terminalState.status,
    cleanupCompleted: terminalState.cleanupCompletedAt !== undefined,
    ...(lifecycle.scheduleDispatch
      ? { scheduleDispatch: lifecycle.scheduleDispatch }
      : {}),
  };
}

export function projectTerminalLifecycle(
  lifecycle: RunLifecycleState | undefined,
  status: RunTerminalStatus,
  nowMs: number,
  replayPrincipals: RunLifecyclePrincipal[],
  settlement?: { digest: string; settledAt: number },
): RunLifecycleState & {
  terminal: NonNullable<RunLifecycleState['terminal']>;
} {
  const base = lifecycle
    ? Object.fromEntries(
        Object.entries(lifecycle).filter(
          ([key]) => key !== 'transitionIntent' && key !== 'pause',
        ),
      )
    : { version: 1 as const, revision: 0 };
  return {
    ...base,
    version: 1,
    revision: nextLifecycleRevision(lifecycle?.revision ?? 0),
    terminal: {
      status,
      error: {
        code: status === 'cancelled' ? 'CANCELLED' : 'TIMED_OUT',
        message: runTerminalError(status).message,
      },
      transitionedAt: nowMs,
      replayPrincipals,
      ...(settlement ? { settlement } : {}),
    },
  };
}

function record(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

function validTime(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) >= 0;
}

const SHA256_HEX = /^[a-f0-9]{64}$/;

export function isSettlementDigest(value: unknown): value is string {
  return typeof value === 'string' && SHA256_HEX.test(value);
}

function positiveInteger(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) > 0;
}

function closeHold(value: unknown): RunCloseHold | undefined {
  if (value === undefined) return undefined;
  const stored = record(value);
  if (
    !stored ||
    !validTime(stored.heldAt) ||
    !Array.isArray(stored.invocations) ||
    stored.invocations.length === 0
  )
    throw new Error('stored run lifecycle is malformed');
  const ids = new Set<string>();
  const invocations = stored.invocations.map((entry): HeldCloseInvocation => {
    const invocation = record(entry);
    if (
      !invocation ||
      !isPathSafeId(invocation.invocationId) ||
      ids.has(invocation.invocationId) ||
      !positiveInteger(invocation.permitGeneration) ||
      !positiveInteger(invocation.dispatchEpoch) ||
      invocation.dispatchEpoch > MAX_REMOTE_STEP_DISPATCH_EPOCHS ||
      !positiveInteger(invocation.deadlineAt) ||
      typeof invocation.expired !== 'boolean'
    )
      throw new Error('stored run lifecycle is malformed');
    ids.add(invocation.invocationId);
    return {
      invocationId: invocation.invocationId,
      permitGeneration: invocation.permitGeneration,
      dispatchEpoch: invocation.dispatchEpoch,
      deadlineAt: invocation.deadlineAt,
      expired: invocation.expired,
    };
  });
  return { heldAt: stored.heldAt, invocations };
}

export function isPauseReason(value: unknown): value is string {
  return typeof value === 'string' && value.length >= 1 && value.length <= 500;
}

function parsePause(value: unknown): NonNullable<RunLifecycleState['pause']> {
  const pause = record(value);
  const requestedBy = record(pause?.requestedBy);
  if (
    !pause ||
    !validTime(pause.requestedAt) ||
    !isExecutionPrincipalKind(requestedBy?.kind) ||
    !isExecutionPrincipalId(requestedBy?.id) ||
    !isPauseReason(pause.reason) ||
    !validTime(pause.generation) ||
    pause.generation === 0 ||
    (pause.honoringAt !== undefined && !validTime(pause.honoringAt)) ||
    (pause.pausedAt !== undefined && !validTime(pause.pausedAt)) ||
    (pause.restartAttemptToken !== undefined &&
      (!isPathSafeId(pause.restartAttemptToken) ||
        pause.pausedAt === undefined ||
        pause.honoringAt !== undefined))
  )
    throw new Error('stored run lifecycle is malformed');
  return {
    requestedAt: pause.requestedAt,
    requestedBy: { kind: requestedBy.kind, id: requestedBy.id },
    reason: pause.reason,
    generation: pause.generation,
    ...(pause.honoringAt === undefined ? {} : { honoringAt: pause.honoringAt }),
    ...(pause.pausedAt === undefined ? {} : { pausedAt: pause.pausedAt }),
    ...(pause.restartAttemptToken === undefined
      ? {}
      : { restartAttemptToken: pause.restartAttemptToken }),
  };
}

function economicOperations(
  value: unknown,
): RunEconomicOperation[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value))
    throw new Error('stored run lifecycle is malformed');
  const length = value.length;
  if (!Number.isSafeInteger(length) || length < 0 || length > 0xffff_ffff) {
    throw new Error('stored run lifecycle is malformed');
  }
  const operations: RunEconomicOperation[] = [];
  for (let index = 0; index < length; index++) {
    if (!(index in value)) throw new Error('stored run lifecycle is malformed');
    const operation = record(value[index]);
    if (!operation) throw new Error('stored run lifecycle is malformed');
    const { id, settlementState } = operation;
    if (
      !isPathSafeId(id) ||
      typeof settlementState !== 'string' ||
      settlementState.length === 0 ||
      settlementState.length > 100
    ) {
      throw new Error('stored run lifecycle is malformed');
    }
    operations.push({ id, settlementState });
  }
  return operations;
}

function scheduleDispatch(value: unknown): RunScheduleDispatch | undefined {
  if (value === undefined) return undefined;
  const dispatch = record(value);
  if (
    !dispatch ||
    !isPathSafeId(dispatch.scheduleId) ||
    !isPathSafeId(dispatch.dispatchId)
  ) {
    throw new Error('stored run lifecycle is malformed');
  }
  return {
    scheduleId: dispatch.scheduleId,
    dispatchId: dispatch.dispatchId,
  };
}

function terminal(value: unknown): RunLifecycleState['terminal'] | undefined {
  if (value === undefined) return undefined;
  const stored = record(value);
  const error = record(stored?.error);
  const settlement = record(stored?.settlement);
  if (
    !stored ||
    (stored.status !== 'cancelled' && stored.status !== 'timed_out') ||
    !validTime(stored.transitionedAt) ||
    !error ||
    (error.code !== 'CANCELLED' && error.code !== 'TIMED_OUT') ||
    typeof error.message !== 'string' ||
    error.message.length === 0 ||
    error.message.length > 500 ||
    (stored.status === 'cancelled' && error.code !== 'CANCELLED') ||
    (stored.status === 'timed_out' && error.code !== 'TIMED_OUT') ||
    !Array.isArray(stored.replayPrincipals) ||
    (stored.cleanupCompletedAt !== undefined &&
      !validTime(stored.cleanupCompletedAt)) ||
    (stored.settlement !== undefined &&
      (!isSettlementDigest(settlement?.digest) ||
        !validTime(settlement?.settledAt)))
  ) {
    throw new Error('stored run lifecycle is malformed');
  }
  const replayPrincipals = stored.replayPrincipals.map((principalValue) => {
    const principal = record(principalValue);
    if (
      !principal ||
      !isExecutionPrincipalKind(principal.kind) ||
      !isExecutionPrincipalId(principal.id)
    ) {
      throw new Error('stored run lifecycle is malformed');
    }
    return { kind: principal.kind, id: principal.id };
  });
  if (replayPrincipals.length === 0 || replayPrincipals.length > 2) {
    throw new Error('stored run lifecycle is malformed');
  }
  return {
    status: stored.status,
    error: { code: error.code, message: error.message },
    transitionedAt: stored.transitionedAt,
    replayPrincipals,
    ...(stored.cleanupCompletedAt === undefined
      ? {}
      : { cleanupCompletedAt: stored.cleanupCompletedAt }),
    ...(settlement
      ? {
          settlement: {
            digest: settlement.digest as string,
            settledAt: settlement.settledAt as number,
          },
        }
      : {}),
  };
}

function transitionIntent(
  value: unknown,
): RunLifecycleState['transitionIntent'] | undefined {
  if (value === undefined) return undefined;
  const stored = record(value);
  if (
    !stored ||
    (stored.status !== 'cancelled' && stored.status !== 'timed_out') ||
    !validTime(stored.requestedAt) ||
    !Array.isArray(stored.replayPrincipals) ||
    (stored.childCascadeStarted !== undefined &&
      stored.childCascadeStarted !== true) ||
    (stored.expectedRevision !== undefined &&
      (!Number.isSafeInteger(stored.expectedRevision) ||
        (stored.expectedRevision as number) < 1)) ||
    (stored.expectedDeadlineAt !== undefined &&
      !validTime(stored.expectedDeadlineAt))
  ) {
    throw new Error('stored run lifecycle is malformed');
  }
  const replayPrincipals = canonicalReplayPrincipals(
    stored.replayPrincipals as RunLifecyclePrincipal[],
  );
  const hold = closeHold(stored.closeHold);
  return {
    status: stored.status,
    requestedAt: stored.requestedAt,
    replayPrincipals,
    ...(hold ? { closeHold: hold } : {}),
    ...(stored.childCascadeStarted === true
      ? { childCascadeStarted: true }
      : {}),
    ...(stored.expectedRevision === undefined
      ? {}
      : { expectedRevision: stored.expectedRevision as number }),
    ...(stored.expectedDeadlineAt === undefined
      ? {}
      : { expectedDeadlineAt: stored.expectedDeadlineAt as number }),
  };
}

function sameLifecyclePrincipal(
  left: RunLifecyclePrincipal,
  right: RunLifecyclePrincipal,
): boolean {
  return left.kind === right.kind && left.id === right.id;
}

export function canonicalReplayPrincipals(
  values: readonly RunLifecyclePrincipal[],
): RunLifecyclePrincipal[] {
  const principals: RunLifecyclePrincipal[] = [];
  for (const value of values) {
    if (
      !isExecutionPrincipalKind(value.kind) ||
      !isExecutionPrincipalId(value.id)
    ) {
      throw new Error('run lifecycle principal is malformed');
    }
    if (!principals.some((stored) => sameLifecyclePrincipal(stored, value))) {
      principals.push({ kind: value.kind, id: value.id });
    }
  }
  if (principals.length === 0 || principals.length > 2) {
    throw new Error('run lifecycle requires one or two replay principals');
  }
  return principals;
}

export function parseRunLifecycle(
  value: unknown,
): RunLifecycleState | undefined {
  if (value === undefined) return undefined;
  const stored = record(value);
  if (
    (stored?.version !== 1 && stored?.version !== 2) ||
    !Number.isSafeInteger(stored.revision) ||
    (stored.revision as number) < 1 ||
    (stored.deadlineAt !== undefined && !validTime(stored.deadlineAt)) ||
    SETTLING_TIME_MARKERS.some(
      (marker) => stored[marker] !== undefined && !validTime(stored[marker]),
    )
  ) {
    throw new Error('stored run lifecycle is malformed');
  }
  const intent = transitionIntent(stored.transitionIntent);
  const version = lifecycleVersion({ transitionIntent: intent });
  if (stored.version !== version)
    throw new Error('stored run lifecycle is malformed');
  return {
    version,
    revision: stored.revision as number,
    ...(stored.deadlineAt === undefined
      ? {}
      : { deadlineAt: stored.deadlineAt as number }),
    ...Object.fromEntries(
      SETTLING_TIME_MARKERS.filter(
        (marker) => stored[marker] !== undefined,
      ).map((marker) => [marker, stored[marker] as number]),
    ),
    ...(stored.economicOperations === undefined
      ? {}
      : { economicOperations: economicOperations(stored.economicOperations) }),
    ...(stored.scheduleDispatch === undefined
      ? {}
      : { scheduleDispatch: scheduleDispatch(stored.scheduleDispatch) }),
    ...(stored.pause === undefined ? {} : { pause: parsePause(stored.pause) }),
    ...(intent ? { transitionIntent: intent } : {}),
    ...(stored.terminal === undefined
      ? {}
      : { terminal: terminal(stored.terminal) }),
  };
}

export function lifecycleFromRequestContext(
  requestContext: Record<string, unknown> | undefined,
): RunLifecycleState | undefined {
  return parseRunLifecycle(requestContext?.[RUN_LIFECYCLE_CONTEXT_KEY]);
}

export function canonicalEconomicOperations(
  value: readonly RunEconomicOperation[] | undefined,
): RunEconomicOperation[] | undefined {
  return economicOperations(value);
}

export function canonicalScheduleDispatch(
  value: RunScheduleDispatch | undefined,
): RunScheduleDispatch | undefined {
  return scheduleDispatch(value);
}

export function hasDisputedSettlement(
  lifecycle: RunLifecycleState | undefined,
): boolean {
  return (
    lifecycle?.economicOperations?.some(
      (operation) => operation.settlementState === 'disputed',
    ) ?? false
  );
}
