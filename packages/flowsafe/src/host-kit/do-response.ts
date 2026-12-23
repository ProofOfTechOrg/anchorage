// SPDX-License-Identifier: Apache-2.0
// Reading a Durable Object's answer back as a RunSummary.
//
// Hosts that reach their runs through a DO stub (the showcase, the deploy
// template) all need this: the DO already mapped the runtime's typed errors to
// 404/409/400, so a non-ok answer must carry that status through the run
// router's error mapping rather than collapse into a generic 500.

import {
  assertExecutionPrincipal,
  type ExecutionPrincipal,
  isExecutionPrincipalId,
  isExecutionPrincipalKind,
} from '../approval-api/principal.js';
import { isPublishedRefusal } from '../do-runner/do-status-error.js';
import {
  type D1RunExecutionIdentity,
  normalizeD1RunExecutionIdentity,
  normalizeStartExecutionIdentity,
  type StartExecutionIdentity,
} from '../do-runner/execution-admission.js';
import type { RunSummary } from '../do-runner/index.js';
import { ownDataCopy } from '../do-runner/own-data-copy.js';
import { isPathSafeId } from '../do-runner/path-safe-id.js';
import {
  MAX_REMOTE_STEP_DISPATCH_EPOCHS,
  type RemoteCloseSettlementResult,
  type RunClosePending,
} from '../do-runner/remote-step-control.js';
import type { WorkflowRemoteStepResumeResult } from '../do-runner/remote-step-journal.js';
import {
  isPauseReason,
  isRunTerminalErrorCode,
  isSettlementDigest,
} from '../do-runner/run-lifecycle.js';
import {
  isChildRunDepth,
  RUN_LINEAGE_CONTEXT_KEY,
} from '../do-runner/run-lineage.js';
import { isRunRequester } from '../do-runner/run-requester.js';
import { isRunStatus } from '../do-runner/run-terminal-state.js';
import type { PersistedStartResult } from '../do-runner/start-idempotency.js';
import { isSuspensionKind } from '../do-runner/suspension-kinds.js';
import {
  internalErrorMessage,
  internalErrorResponse,
} from '../internal-error-response.js';
import { RunRouteError } from './run-route-error.js';

/** The subset of a DO fetch Response this reader touches. */
export interface DoResponseLike {
  ok: boolean;
  status: number;
  json(): Promise<unknown>;
}

/**
 * The answer's message and reason. A body without a message gets a status-only
 * message naming `subject`.
 */
async function readObjectAnswer(
  response: DoResponseLike,
  subject: string,
): Promise<{ message: string; reason?: unknown }> {
  const fallback = `${subject} request failed with status ${response.status}`;
  let payload: unknown;
  try {
    payload = await response.json();
  } catch {
    return { message: fallback };
  }
  if (payload === null || typeof payload !== 'object')
    return { message: fallback };
  const { error, reason } = payload as { error?: unknown; reason?: unknown };
  return { message: typeof error === 'string' ? error : fallback, reason };
}

/**
 * @internal A run or thread object's non-ok answer as a RunRouteError. The
 * object answers a fault it did not classify with the fault's own message,
 * which can name storage or deployment detail, so a 5xx without a reason code
 * keeps its status, its message is logged under `route`, and the error carries
 * the generic message. Any other answer keeps its message, or a status-only
 * message naming `subject` when the body has none, and its reason. A body that
 * is not JSON keeps the status.
 */
export async function objectAnswerError(
  route: string,
  response: DoResponseLike,
  subject: string,
): Promise<RunRouteError> {
  const { message, reason } = await readObjectAnswer(response, subject);
  const { status } = response;
  return isPublishedRefusal(status, reason)
    ? new RunRouteError(status, message, reason)
    : new RunRouteError(status, internalErrorMessage(route, message));
}

/**
 * @internal A run or thread object's answer, forwarded as it is unless it is a
 * 5xx without a reason code, which objectAnswerError's rule replaces with the
 * generic answer at the same status. The original response is left unread.
 */
export async function objectAnswerResponse(
  route: string,
  response: Response,
  subject: string,
): Promise<Response> {
  if (response.status < 500) return response;
  const { message, reason } = await readObjectAnswer(response.clone(), subject);
  return isPublishedRefusal(response.status, reason)
    ? response
    : internalErrorResponse(route, message, response.status);
}

/** @internal */
export async function doStartLiveness(
  response: DoResponseLike,
): Promise<boolean> {
  try {
    if (response.status !== 200) throw new Error('unexpected status');
    const payload = await response.json();
    if (
      payload === null ||
      typeof payload !== 'object' ||
      Array.isArray(payload)
    )
      throw new Error('invalid liveness');
    const live = Object.getOwnPropertyDescriptor(payload, 'live')?.value;
    if (typeof live !== 'boolean') throw new Error('invalid liveness');
    return live;
  } catch {
    throw new RunRouteError(503, 'run start liveness is not readable');
  }
}

/**
 * Parse a DO response as a RunSummary, translating a non-ok answer into a
 * RunRouteError carrying the DO's own status, message and reason. A 5xx
 * without a reason code is a fault the DO did not classify: its message is
 * logged and the error carries `internal error`. A non-ok answer whose body is
 * not JSON keeps its status.
 */
export async function doSummary(response: DoResponseLike): Promise<RunSummary> {
  if (!response.ok) {
    throw await objectAnswerError('run-object', response, 'run');
  }
  return (await response.json()) as RunSummary;
}

/** @internal */
export async function doWorkflowRemoteStepResume(
  response: DoResponseLike,
  invocationId: string,
  runId: string,
): Promise<WorkflowRemoteStepResumeResult> {
  if (!response.ok)
    throw await objectAnswerError('run-object', response, 'run');
  const value: unknown = await response.json();
  if (value !== null && typeof value === 'object' && !Array.isArray(value)) {
    const body = value as Record<string, unknown>;
    if (body.invocationId === invocationId) {
      if (body.kind === 'already-applied' && Object.keys(body).length === 2)
        return { kind: 'already-applied', invocationId };
      if (body.kind === 'applied' && Object.keys(body).length === 3)
        return {
          kind: 'applied',
          invocationId,
          summary: publicRunSummary(body.summary, runId),
        };
    }
  }
  throw new RunRouteError(503, 'remote step outcome is unreadable');
}

/** @internal */
export async function doRemoteStepCloseSettlement(
  response: DoResponseLike,
  digest: string,
): Promise<RemoteCloseSettlementResult> {
  if (!response.ok)
    throw await objectAnswerError('run-object', response, 'run');
  const value: unknown = await response.json();
  if (value !== null && typeof value === 'object' && !Array.isArray(value)) {
    const { kind, status, settlementDigest } = value as Record<string, unknown>;
    if (
      (kind === 'committed' || kind === 'replay') &&
      (status === 'cancelled' || status === 'timed_out') &&
      settlementDigest === digest
    )
      return { kind, status, settlementDigest: digest };
  }
  throw new RunRouteError(503, 'run close outcome is unreadable');
}

function positiveInteger(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) > 0;
}

/** The public copy of a pending close, or undefined when it is malformed. */
function closePendingCopy(value: unknown): RunClosePending | undefined {
  const { status, requestedAt, runDeadlineAt, invocations } =
    persistedStartRecord(value);
  if (
    (status !== 'cancelled' && status !== 'timed_out') ||
    typeof requestedAt !== 'number' ||
    !Number.isFinite(requestedAt) ||
    (runDeadlineAt !== undefined &&
      (typeof runDeadlineAt !== 'number' || !Number.isFinite(runDeadlineAt))) ||
    !Array.isArray(invocations) ||
    invocations.length === 0
  )
    return undefined;
  const copies: RunClosePending['invocations'] = [];
  for (const entry of invocations) {
    const {
      invocationId,
      permitGeneration,
      dispatchEpoch,
      deadlineAt,
      expired,
    } = persistedStartRecord(entry);
    if (
      !isPathSafeId(invocationId) ||
      !positiveInteger(permitGeneration) ||
      !positiveInteger(dispatchEpoch) ||
      dispatchEpoch > MAX_REMOTE_STEP_DISPATCH_EPOCHS ||
      !positiveInteger(deadlineAt) ||
      typeof expired !== 'boolean'
    )
      return undefined;
    copies.push({
      invocationId,
      permitGeneration,
      dispatchEpoch,
      deadlineAt,
      expired,
    });
  }
  return {
    status,
    requestedAt,
    ...(runDeadlineAt === undefined ? {} : { runDeadlineAt }),
    invocations: copies,
  };
}

const EXECUTION_AUTHORITY_FIELDS = new Set([
  'execution',
  'startIdentity',
  'startReservation',
  'startToken',
  'attemptToken',
  'runOwnerGuard',
  'onPreparedStartIdentity',
  'mutationEpoch',
  'agentStart',
  'tablePrefix',
  'initialAdmission',
  'resumeCounts',
  'requestContext',
  'snapshot',
  'provenance',
  'raw',
  'flowsafe.runProvenance',
  'flowsafe.runLifecycle',
  RUN_LINEAGE_CONTEXT_KEY,
]);

/** @internal Strict private transport objects never invoke accessors. */
export function persistedStartRecord(value: unknown): Record<string, unknown> {
  return ownDataCopy(value, () => {
    throw new RunRouteError(503, 'persisted start is not readable');
  });
}

/** @internal Canonical complete identity for protected replay only. */
export function persistedStartExecution(
  value: unknown,
): StartExecutionIdentity {
  const source = persistedStartRecord(value);
  const owner = persistedStartRecord(source.owner);
  const target = persistedStartRecord(source.target);
  const execution = normalizeStartExecutionIdentity({
    ...source,
    owner,
    target,
  });
  if (execution.tablePrefix !== source.tablePrefix) {
    throw new RunRouteError(503, 'persisted start is not readable');
  }
  return execution;
}

/** @internal Project only public structure; application payloads remain opaque. */
export function publicStartFields(
  value: unknown,
  keys: readonly string[],
): Record<string, unknown> {
  const source = persistedStartRecord(value);
  if (Object.keys(source).some((key) => EXECUTION_AUTHORITY_FIELDS.has(key))) {
    throw new RunRouteError(503, 'persisted start is not readable');
  }
  return Object.fromEntries(
    keys
      .filter((key) => Object.hasOwn(source, key))
      .map((key) => [key, source[key]]),
  );
}

/** @internal The same projection is used by private producers and consumers. */
export function publicRunSummary(value: unknown, runId: string): RunSummary {
  const summary = publicStartFields(value, [
    'runId',
    'status',
    'parentWorkflowId',
    'parentRunId',
    'rootWorkflowId',
    'rootRunId',
    'depth',
    'requestedBy',
    'requestedByKind',
    'runRequester',
    'result',
    'error',
    'errorEnvelope',
    'closePending',
    'closeSettlementDigest',
    'deadlineAt',
    'pauseRequestedAt',
    'pausedAt',
    'pausedBy',
    'pauseReason',
    'pauseGeneration',
    'suspended',
    'suspendPayload',
    'suspendedAt',
    'resumedAt',
    'resumeCount',
    'suspensionKinds',
    'suspensionTimers',
    'createdAt',
    'updatedAt',
  ]);
  const invalid = (): never => {
    throw new RunRouteError(503, 'persisted start is not readable');
  };
  if (
    summary.runId !== runId ||
    !isRunStatus(summary.status) ||
    summary.status === 'pending'
  )
    invalid();
  const { depth, parentWorkflowId, parentRunId, rootWorkflowId, rootRunId } =
    summary;
  if (
    [depth, parentWorkflowId, parentRunId, rootWorkflowId, rootRunId].some(
      (field) => field !== undefined,
    ) &&
    (!isPathSafeId(rootWorkflowId) ||
      !isPathSafeId(rootRunId) ||
      (depth === 0
        ? rootRunId !== runId ||
          parentWorkflowId !== undefined ||
          parentRunId !== undefined
        : !isChildRunDepth(depth) ||
          !isPathSafeId(parentWorkflowId) ||
          !isPathSafeId(parentRunId)))
  )
    invalid();
  if (
    (summary.requestedBy !== undefined ||
      summary.requestedByKind !== undefined) &&
    (!isExecutionPrincipalId(summary.requestedBy) ||
      !isExecutionPrincipalKind(summary.requestedByKind))
  )
    invalid();
  if (summary.runRequester !== undefined) {
    const { id, kind } = persistedStartRecord(summary.runRequester);
    const runRequester = { id, kind };
    if (!isRunRequester(runRequester)) invalid();
    summary.runRequester = runRequester;
  }
  for (const key of ['error', 'createdAt', 'updatedAt']) {
    if (summary[key] !== undefined && typeof summary[key] !== 'string')
      invalid();
  }
  if (
    summary.deadlineAt !== undefined &&
    (typeof summary.deadlineAt !== 'number' ||
      !Number.isFinite(summary.deadlineAt))
  )
    invalid();
  for (const key of ['pauseRequestedAt', 'pausedAt', 'pauseGeneration']) {
    const field = summary[key];
    if (
      field !== undefined &&
      (typeof field !== 'number' ||
        !Number.isSafeInteger(field) ||
        field < (key === 'pauseGeneration' ? 1 : 0))
    )
      invalid();
  }
  if (summary.pauseReason !== undefined && !isPauseReason(summary.pauseReason))
    invalid();
  if (summary.pausedBy !== undefined) {
    const { kind, id } = persistedStartRecord(summary.pausedBy);
    if (!isExecutionPrincipalKind(kind) || !isExecutionPrincipalId(id))
      invalid();
    summary.pausedBy = { kind, id };
  }
  if (summary.closePending !== undefined)
    summary.closePending = closePendingCopy(summary.closePending) ?? invalid();
  if (
    summary.closeSettlementDigest !== undefined &&
    !isSettlementDigest(summary.closeSettlementDigest)
  )
    invalid();
  if (
    summary.suspended !== undefined &&
    (!Array.isArray(summary.suspended) ||
      summary.suspended.some(
        (path) =>
          !Array.isArray(path) || path.some((part) => typeof part !== 'string'),
      ))
  )
    invalid();
  if (
    summary.suspensionTimers !== undefined &&
    (!Array.isArray(summary.suspensionTimers) ||
      summary.suspensionTimers.some((step) => typeof step !== 'string'))
  )
    invalid();
  if (summary.suspensionKinds !== undefined) {
    const map = persistedStartRecord(summary.suspensionKinds);
    if (!Object.values(map).every(isSuspensionKind)) invalid();
    summary.suspensionKinds = { ...map };
  }
  for (const key of ['suspendedAt', 'resumedAt', 'resumeCount']) {
    if (summary[key] === undefined) continue;
    const map = persistedStartRecord(summary[key]);
    if (
      Object.values(map).some(
        (item) =>
          typeof item !== 'number' ||
          !Number.isFinite(item) ||
          (key === 'resumeCount' && (!Number.isSafeInteger(item) || item < 0)),
      )
    )
      invalid();
    summary[key] = { ...map };
  }
  if (summary.errorEnvelope !== undefined) {
    const error = persistedStartRecord(summary.errorEnvelope);
    if (
      !isRunTerminalErrorCode(error.code) ||
      typeof error.message !== 'string'
    )
      invalid();
    summary.errorEnvelope = { code: error.code, message: error.message };
  }
  return summary as unknown as RunSummary;
}

export async function doPersistedStart(
  response: DoResponseLike,
  expected: { workflowId: string; runId: string },
): Promise<PersistedStartResult<RunSummary>> {
  if (!response.ok) {
    throw await objectAnswerError('run-object', response, 'run');
  }
  try {
    const payload = persistedStartRecord(await response.json());
    const execution = persistedStartExecution(payload.execution);
    if (
      execution.workflowId !== expected.workflowId ||
      execution.runId !== expected.runId ||
      execution.target.kind !== 'workflow' ||
      execution.target.id !== expected.workflowId
    )
      throw new Error('selector mismatch');
    if (payload.kind === 'initial' && !Object.hasOwn(payload, 'value'))
      return { kind: 'initial', execution };
    if (payload.kind !== 'result' || !Object.hasOwn(payload, 'value'))
      throw new Error('invalid result');
    return {
      kind: 'result',
      execution,
      value: publicRunSummary(payload.value, expected.runId),
    };
  } catch {
    throw new RunRouteError(503, 'persisted start is not readable');
  }
}

export interface StartPrincipalReceipt {
  readonly version: 1;
  readonly execution: D1RunExecutionIdentity;
  readonly owner: {
    readonly kind: ExecutionPrincipal['kind'];
    readonly id: string;
  };
  readonly principal: ExecutionPrincipal;
}

/** @internal A private DO receipt is trusted only after exact selector and owner checks. */
export async function doStartPrincipal(
  response: DoResponseLike,
  expected: { workflowId: string; runId: string },
): Promise<StartPrincipalReceipt> {
  if (!response.ok) {
    throw await objectAnswerError('run-object', response, 'run');
  }
  try {
    if (response.status !== 200) throw new Error('invalid status');
    const payload = persistedStartRecord(await response.json());
    if (
      Object.keys(payload).sort().join(',') !==
        'execution,owner,principal,version' ||
      payload.version !== 1
    )
      throw new Error('invalid receipt');
    const rawExecution = persistedStartRecord(payload.execution);
    if (
      Object.keys(rawExecution).sort().join(',') !==
      'runId,startToken,tablePrefix,workflowId'
    )
      throw new Error('invalid execution');
    const execution = normalizeD1RunExecutionIdentity(rawExecution);
    if (
      rawExecution.tablePrefix !== execution.tablePrefix ||
      execution.workflowId !== expected.workflowId ||
      execution.runId !== expected.runId
    )
      throw new Error('selector mismatch');
    const owner = persistedStartRecord(payload.owner);
    if (
      Object.keys(owner).sort().join(',') !== 'id,kind' ||
      !isExecutionPrincipalKind(owner.kind) ||
      !isExecutionPrincipalId(owner.id)
    )
      throw new Error('invalid owner');
    const rawPrincipal = persistedStartRecord(payload.principal);
    const principal = assertExecutionPrincipal(rawPrincipal, 'start receipt');
    const principalKeys =
      principal.kind === 'human'
        ? 'id,kind,role'
        : principal.kind === 'agent' && principal.delegatedBy !== undefined
          ? 'delegatedBy,id,kind,purpose'
          : 'id,kind,purpose';
    if (
      Object.keys(rawPrincipal).sort().join(',') !== principalKeys ||
      principal.kind !== owner.kind ||
      principal.id !== owner.id
    )
      throw new Error('principal mismatch');
    return Object.freeze({
      version: 1,
      execution,
      owner: Object.freeze({ kind: owner.kind, id: owner.id }),
      principal,
    });
  } catch {
    throw new RunRouteError(503, 'run start principal is not readable');
  }
}
