// SPDX-License-Identifier: Apache-2.0

import { AsyncLocalStorage } from 'node:async_hooks';
import type { ExecutionPrincipal } from '../approval-api/principal.js';
import { DURABLE_AGENTIC_LOOP_WORKFLOW_ID } from '../durable-agent-workflow-id.js';
import { DoStatusError } from './do-status-error.js';
import { RunStartPendingError } from './execution-admission.js';
import { assertNoReservedExecutionContext } from './execution-context.js';
import { isPathSafeId } from './path-safe-id.js';
import type {
  RunTerminalErrorEnvelope,
  RunTerminalStatus,
} from './run-lifecycle.js';
import {
  assertRunInputDepth,
  currentWorkflowLeg,
  InvalidRunRequestError,
  type RunSummary,
} from './runtime.js';
import {
  isArmableSuspensionDeadlineMs,
  SUSPENSION_DEADLINE_PAYLOAD_KEY,
} from './suspension-deadline.js';
import {
  CHILDREN_RESUME_KEY,
  childAwaitOf,
  SUSPENSION_AWAIT_CHILDREN_PAYLOAD_KEY,
} from './suspension-kinds.js';

export interface ChildRunStartRequest {
  readonly workflowId: string;
  readonly version?: string;
  readonly inputData: unknown;
  readonly key: string;
  readonly deadlineMs?: number;
  readonly requestContext?: Record<string, unknown>;
}

export interface ChildRunStartResult {
  key: string;
  runId: string;
  existing: boolean;
}

export interface ChildRunStartDispatch {
  readonly workflowId: string;
  readonly runId: string;
  readonly inputData: unknown;
  readonly deadlineMs?: number;
  readonly requestContext?: Record<string, unknown>;
}

export interface ChildRunTopology {
  startChild(input: ChildRunStartDispatch): Promise<void>;
  startPrincipal(
    workflowId: string,
    runId: string,
  ): Promise<{ readonly principal: ExecutionPrincipal } | undefined>;
  /** Resolve the shared ledger reservation on the object that admits the child. */
  resolveChildStart(workflowId: string, runId: string): Promise<void>;
  status(workflowId: string, runId: string): Promise<RunSummary | undefined>;
  cascadeTerminate(
    workflowId: string,
    runId: string,
    parent: {
      parentWorkflowId: string;
      parentRunId: string;
      status: RunTerminalStatus;
    },
    signal: AbortSignal,
  ): Promise<void>;
  notifyChildSettled?(
    workflowId: string,
    runId: string,
    signal: AbortSignal,
  ): Promise<'acknowledged' | 'parent-missing'>;
}

export type ChildRunTerminalStatus =
  | 'success'
  | 'failed'
  | 'tripwire'
  | 'canceled'
  | 'bailed'
  | 'skipped'
  | 'cancelled'
  | 'timed_out';

export type ChildRunOutcome = {
  status: ChildRunTerminalStatus;
  errorEnvelope?: { code?: RunTerminalErrorEnvelope['code']; message: string };
} & (
  | { result?: unknown }
  | { resultOmitted: 'too-large' | 'too-deep'; resultBytes: number }
);

export type ChildrenResumeData = {
  [CHILDREN_RESUME_KEY]: {
    mode: 'all' | 'any';
    outcomes: Record<string, ChildRunOutcome>;
  };
};

/** @internal */
export const CHILD_RUN_CALL_TIMEOUT_MS = 25_000;

/** @internal The call may still complete on the receiving object. */
export async function withinChildRunCall<T>(call: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      call,
      new Promise<never>((_, reject) => {
        timer = setTimeout(
          () => reject(new RunStartPendingError()),
          CHILD_RUN_CALL_TIMEOUT_MS,
        );
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

export interface ChildRuns {
  start(request: ChildRunStartRequest): Promise<ChildRunStartResult>;
  result(key: string): Promise<RunSummary>;
  awaitChildren(
    keys: readonly string[],
    options: { mode: 'all' | 'any'; timeoutMs: number },
  ): Record<string, unknown>;
}

export type ChildRunRefusalCode =
  | 'DEPTH_EXCEEDED'
  | 'CHILD_LIMIT_EXCEEDED'
  | 'HOST_REFUSED'
  | 'CHILD_CASCADE_UNAVAILABLE'
  | 'VERSION_UNAVAILABLE'
  | 'CHILD_KEY_CONFLICT';

const REFUSALS: Record<ChildRunRefusalCode, string> = {
  DEPTH_EXCEEDED: 'child run depth limit exceeded',
  CHILD_LIMIT_EXCEEDED: 'child run limit for this parent exceeded',
  HOST_REFUSED: 'child workflow start refused',
  CHILD_CASCADE_UNAVAILABLE: 'child run topology requires cascadeTerminate',
  VERSION_UNAVAILABLE: 'requested child workflow version is unavailable',
  CHILD_KEY_CONFLICT: 'child run key is already bound to another request',
};

export class ChildRunRefusedError extends DoStatusError {
  readonly status = 409;
  readonly reason: { code: ChildRunRefusalCode };

  constructor(readonly code: ChildRunRefusalCode) {
    super(REFUSALS[code]);
    this.name = 'ChildRunRefusedError';
    this.reason = { code };
  }
}

/** @internal */
export function isChildRunRefusalCode(
  value: unknown,
): value is ChildRunRefusalCode {
  return typeof value === 'string' && Object.hasOwn(REFUSALS, value);
}

const childRunHost = new AsyncLocalStorage<{
  workflowId: string;
  runId: string;
  operations: Pick<ChildRuns, 'start' | 'result'>;
}>();

/** @internal Bind operations to the object that owns the executing run. */
export function withChildRunHost<T>(
  workflowId: string,
  runId: string,
  operations: Pick<ChildRuns, 'start' | 'result'>,
  body: () => Promise<T>,
): Promise<T> {
  return childRunHost.run({ workflowId, runId, operations }, body);
}

/** Access child runs by key from the current workflow leg. */
export function childRuns(): ChildRuns {
  const leg = currentWorkflowLeg();
  if (!leg?.isActive())
    throw new Error('childRuns() requires an active Flowsafe workflow leg');
  const host = childRunHost.getStore();
  const operations = () => {
    if (
      currentWorkflowLeg() !== leg ||
      !leg.isActive() ||
      host?.workflowId !== leg.workflowId ||
      host.runId !== leg.runId
    ) {
      throw new ChildRunRefusedError('HOST_REFUSED');
    }
    return host.operations;
  };
  return {
    start: async (request) => operations().start(request),
    result: async (key) => operations().result(key),
    awaitChildren: (keys, options) => {
      operations();
      const descriptor = childAwaitOf({ keys, mode: options?.mode });
      if (!descriptor)
        throw new InvalidRunRequestError(
          'awaitChildren requires 1 to 16 nonempty child keys and mode all or any',
        );
      const timeoutMs = options?.timeoutMs;
      if (!isArmableSuspensionDeadlineMs(timeoutMs))
        throw new InvalidRunRequestError('invalid awaitChildren timeoutMs');
      return {
        [SUSPENSION_AWAIT_CHILDREN_PAYLOAD_KEY]: descriptor,
        [SUSPENSION_DEADLINE_PAYLOAD_KEY]: timeoutMs,
      };
    },
  };
}

/** @internal */
export function assertChildRunKey(key: unknown): asserts key is string {
  if (typeof key !== 'string' || key.length === 0)
    throw new InvalidRunRequestError('child run key must be a nonempty string');
  if (key.length > 128 || encoder.encode(key).length > 128)
    throw new ChildRunRefusedError('HOST_REFUSED');
}

function jsonCopy(value: unknown): unknown {
  if (value === undefined) return undefined;
  const serialized = JSON.stringify(value);
  if (serialized === undefined)
    throw new InvalidRunRequestError('child run values must be JSON data');
  return JSON.parse(serialized);
}

/** @internal Snapshot the same JSON data that crosses the child topology. */
export function captureChildRunStart(
  request: ChildRunStartRequest,
): ChildRunStartRequest {
  if (
    !request ||
    typeof request !== 'object' ||
    Array.isArray(request) ||
    'agentId' in request ||
    'target' in request ||
    'targetKind' in request
  ) {
    throw new ChildRunRefusedError('HOST_REFUSED');
  }
  const { workflowId, version, key, inputData, deadlineMs, requestContext } =
    request;
  if (!isPathSafeId(workflowId))
    throw new InvalidRunRequestError('child workflowId must be URL-path-safe');
  if (workflowId === DURABLE_AGENTIC_LOOP_WORKFLOW_ID)
    throw new ChildRunRefusedError('HOST_REFUSED');
  assertChildRunKey(key);
  if (version !== undefined && typeof version !== 'string')
    throw new InvalidRunRequestError('child workflow version must be a string');
  if (
    deadlineMs !== undefined &&
    (!Number.isSafeInteger(deadlineMs) || deadlineMs < 0)
  ) {
    throw new InvalidRunRequestError(
      'deadlineMs must be a nonnegative safe integer',
    );
  }
  assertRunInputDepth('inputData', inputData);
  const input = jsonCopy(inputData);
  assertRunInputDepth('inputData', input);

  let context: Record<string, unknown> | undefined;
  if (requestContext !== undefined) {
    if (
      requestContext === null ||
      typeof requestContext !== 'object' ||
      Array.isArray(requestContext)
    ) {
      throw new InvalidRunRequestError(
        'child requestContext must be an object',
      );
    }
    assertNoReservedExecutionContext(requestContext);
    context = Object.fromEntries(
      Object.entries(requestContext).flatMap(([name, value]) => {
        if (value === undefined) return [];
        assertRunInputDepth('a requestContext value', value);
        const copied = jsonCopy(value);
        assertRunInputDepth('a requestContext value', copied);
        return [[name, copied] as const];
      }),
    );
  }
  return {
    workflowId,
    version,
    key,
    inputData: input,
    deadlineMs,
    requestContext: context,
  };
}

function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  if (value !== null && typeof value === 'object') {
    const entries = Object.entries(value).sort(([left], [right]) =>
      left < right ? -1 : left > right ? 1 : 0,
    );
    return `{${entries
      .map(([key, entry]) => `${JSON.stringify(key)}:${canonicalJson(entry)}`)
      .join(',')}}`;
  }
  return JSON.stringify(value) ?? 'undefined';
}

const encoder = new TextEncoder();
const BASE32 = 'abcdefghijklmnopqrstuvwxyz234567';

/** @internal */
export async function childJsonDigest(input: unknown): Promise<string> {
  const digest = await crypto.subtle.digest(
    'SHA-256',
    encoder.encode(canonicalJson(input)),
  );
  return Array.from(new Uint8Array(digest), (byte) =>
    byte.toString(16).padStart(2, '0'),
  ).join('');
}

/** @internal */
export async function deriveChildRunId(
  parentWorkflowId: string,
  parentRunId: string,
  key: string,
): Promise<string> {
  const digest = await crypto.subtle.digest(
    'SHA-256',
    encoder.encode(JSON.stringify([parentWorkflowId, parentRunId, key])),
  );
  const bytes = new DataView(digest);
  let id = 'c';
  for (let bit = 0; bit < 26 * 5; bit += 5) {
    const offset = Math.floor(bit / 8);
    const pair = bytes.getUint16(offset);
    id += BASE32[(pair >> (11 - (bit % 8))) & 31];
  }
  return id;
}
