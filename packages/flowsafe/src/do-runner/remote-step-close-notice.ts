// SPDX-License-Identifier: Apache-2.0

import type { RemoteStepInvocation } from './execution-admission.js';
import type { RemoteClosePendingNotifier } from './remote-step-control.js';
import type { RunSummary } from './runtime.js';

/** A row is a settlement the host has not acknowledged. */
export const REMOTE_STEP_CLOSE_NOTICE_TABLE =
  'flowsafe_remote_step_close_notices';
/** How long delivery is retried after an invocation settles. */
export const REMOTE_STEP_CLOSE_NOTICE_WINDOW_MS = 86_400_000;
export const MAX_REMOTE_STEP_CLOSE_NOTICE_INVOCATIONS = 100;
export const REMOTE_STEP_CLOSE_CALL_TIMEOUT_MS = 25_000;

export interface RemoteStepClosedInvocation {
  invocationId: string;
  /** With `invocationId`, the host's duplicate key. */
  writeGeneration: number;
  targetKind: 'agent' | 'workflow';
  /** The status the settlement replaced. */
  priorStatus: Extract<
    RemoteStepInvocation['status'],
    'pending' | 'dispatched' | 'result-retained' | 'resuming'
  >;
  permitGeneration: number;
  /** Whether an executor consumed the permit and may have run the effect. */
  permitConsumed: boolean;
  settlementOutcome: Extract<
    RemoteStepInvocation['settlementOutcome'],
    'terminal-not-success' | 'deadline-expired'
  >;
  settledAt: number;
}

export interface RemoteStepCloseNotice {
  /** Switch on this value: later versions can add members. */
  phase: 'closed';
  workflowId: string;
  runId: string;
  /**
   * The run's status when the invocations settled. It is nonterminal when an
   * invocation reached its own deadline in an open run, and absent when the
   * run record was already removed.
   */
  runStatus?: RunSummary['status'];
  invocations: readonly RemoteStepClosedInvocation[];
  /** The settlement that closed the run, when the host settled a held close. */
  closeSettlementDigest?: string;
}

/**
 * Resolving accepts the notice. Delivery is at least once, and the run object
 * holds its operation lock during the call, so the callback must not wait for
 * a request to the same run.
 */
export type RemoteStepCloseNotifier = (
  notice: RemoteStepCloseNotice,
  signal: AbortSignal,
) => Promise<void>;

/** Host callbacks for workflow remote steps. Every member is optional. */
export interface WorkflowRemoteStepHost {
  notifyClosed?: RemoteStepCloseNotifier;
  notifyClosePending?: RemoteClosePendingNotifier;
}

/** Settles with `call`, or rejects when `signal` aborts first. */
export async function waitForSignal<T>(
  call: Promise<T>,
  signal: AbortSignal,
): Promise<T> {
  let onAbort: () => void = () => {};
  const aborted = new Promise<never>((_resolve, reject) => {
    onAbort = () => reject(signal.reason);
    if (signal.aborted) onAbort();
    else signal.addEventListener('abort', onAbort, { once: true });
  });
  try {
    return await Promise.race([call, aborted]);
  } finally {
    signal.removeEventListener('abort', onAbort);
  }
}
