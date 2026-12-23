// SPDX-License-Identifier: Apache-2.0

import { errorMessageOf } from './cause-chain.js';
import {
  REMOTE_STEP_CLOSE_CALL_TIMEOUT_MS,
  type RemoteStepCloseNotifier,
  type WorkflowRemoteStepHost,
  waitForSignal,
} from './remote-step-close-notice.js';
import {
  type RemoteStepAwaitingHostListener,
  type RemoteStepExpirySweepResult,
  type RemoteStepJournal,
  RemoteStepSettlementFencedError,
} from './remote-step-journal.js';

/**
 * `host` takes the object the runner returns from `workflowRemoteStepHost`.
 * With its `notifyClosed`, each pass stores a notice with every settlement and
 * then delivers one page of notices for up to `limit` runs.
 *
 * `onAwaitingHost` receives the pass's `awaitingHost` even when the pass then
 * throws a settlement failure. The pass waits for it.
 */
export function createRemoteStepExpirySweep({
  journal,
  limit = 16,
  host,
  onAwaitingHost,
}: {
  journal: RemoteStepJournal;
  limit?: number;
  host?: WorkflowRemoteStepHost;
  onAwaitingHost?: RemoteStepAwaitingHostListener;
}): () => Promise<RemoteStepExpirySweepResult> {
  return async () => {
    const notifyClosed = host?.notifyClosed?.bind(host);
    if (!notifyClosed)
      return journal.settleExpiredInvocations({ limit, onAwaitingHost });
    let swept: RemoteStepExpirySweepResult | undefined;
    let failure: { error: unknown } | undefined;
    try {
      swept = await journal.settleExpiredInvocations({
        limit,
        closeNotices: true,
        onAwaitingHost,
      });
    } catch (error) {
      failure = { error };
    }
    // An invocation that cannot settle must not hold back stored notices.
    const closeNotices = await deliverCloseNotices(
      journal,
      limit,
      notifyClosed,
    );
    if (!swept) throw failure?.error;
    return { ...swept, closeNotices };
  };
}

async function deliverCloseNotices(
  journal: RemoteStepJournal,
  limit: number,
  notifyClosed: RemoteStepCloseNotifier,
): Promise<{ delivered: number; failed: number }> {
  const counts = { delivered: 0, failed: 0 };
  // Bounds when a call can start, so a hanging host cannot spend one timeout
  // for each run.
  const lastStartAt = Date.now() + REMOTE_STEP_CLOSE_CALL_TIMEOUT_MS;
  const runs = await journal.readPendingCloseNoticeRuns(limit);
  for (const { workflowId, runId } of runs) {
    if (Date.now() >= lastStartAt) break;
    try {
      const notice = await journal.readCloseNotice(workflowId, runId);
      if (!notice) continue;
      await journal.recordCloseNoticeAttempt(workflowId, runId);
      const signal = AbortSignal.timeout(REMOTE_STEP_CLOSE_CALL_TIMEOUT_MS);
      await waitForSignal(notifyClosed(notice, signal), signal);
      await journal.acknowledgeCloseNotice(notice);
      counts.delivered += 1;
    } catch (error) {
      if (error instanceof RemoteStepSettlementFencedError) throw error;
      counts.failed += 1;
      console.error(
        JSON.stringify({
          type: 'remote-step-close-notice-error',
          workflowId,
          runId,
          error: errorMessageOf(error),
        }),
      );
    }
  }
  return counts;
}
