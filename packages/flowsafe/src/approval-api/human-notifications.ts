// SPDX-License-Identifier: Apache-2.0

import { missingTableReadsEmpty } from '../do-runner/cause-chain.js';
import { d1Changes } from '../do-runner/d1-storage.js';
import { ensureHumanNotificationSchema } from '../human-notification-storage.js';
import {
  DEFAULT_MAX_NOTIFICATION_DELIVERY_ATTEMPTS,
  notificationRetryDelayMs,
} from '../notification-retry.js';
import {
  APPROVALS_TABLE,
  type ApprovalDatabase,
  type ApprovalPreparedStatement,
  type ApprovalRecord,
  OPEN_STATUSES,
  type QuestionRecord,
  HUMAN_NOTIFICATION_INTENTS_TABLE as TABLE,
} from './types.js';

export {
  ensureHumanNotificationSchema,
  requireHumanNotificationBatch,
} from '../human-notification-storage.js';

export interface HumanNotificationIntent {
  id: string;
  recordKind: 'approval' | 'question';
  recordId: string;
  event: 'created' | 'escalated';
  state: NonNullable<ApprovalRecord['deliveryState']>;
  attempts: number;
}

/** The approval fields a notification delivery receives. */
export type HumanNotificationApproval = Pick<
  ApprovalRecord,
  | 'id'
  | 'workflowId'
  | 'runId'
  | 'title'
  | 'summary'
  | 'payload'
  | 'priority'
  | 'slaDeadlineAt'
>;

/**
 * Use intent.id to deduplicate repeated delivery attempts.
 * The workflow-provided payload and summary can contain sensitive context.
 * Project or redact them before sending to a lower-trust channel.
 */
export type HumanNotificationDeliver = (
  intent: HumanNotificationIntent,
  record: HumanNotificationApproval | QuestionRecord,
  signal: AbortSignal,
) => Promise<'delivered' | 'retry'>;

interface IntentRow {
  id: string;
  record_kind: HumanNotificationIntent['recordKind'];
  record_id: string;
  event: HumanNotificationIntent['event'];
  state: HumanNotificationIntent['state'];
  attempts: number;
}

const CLAIM_MS = 60_000;
const DELIVERY_TIMEOUT_MS = 10_000;
const MAX_PER_TICK = 25;

export function prepareApprovalNotification(
  db: ApprovalDatabase,
  recordId: string,
  event: HumanNotificationIntent['event'],
  at: string,
): ApprovalPreparedStatement {
  const time = Date.parse(at);
  const escalationSuffix =
    event === 'escalated' ? " || ':' || notification_escalation_count" : '';
  return db
    .prepare(`INSERT INTO ${TABLE}
    (id, operation_key, record_kind, record_id, event, state,
     next_attempt_at, created_at, updated_at)
    SELECT ?, ?${escalationSuffix}, 'approval', id, ?, 'pending', ?, ?, ?
    FROM ${APPROVALS_TABLE} WHERE id = ? AND changes() = 1
    ON CONFLICT(operation_key) DO NOTHING`)
    .bind(
      crypto.randomUUID(),
      `approval:${recordId}:${event}`,
      event,
      time,
      time,
      time,
      recordId,
    );
}

type DeliveryOutcome = 'delivered' | 'retry' | 'timeout' | 'error' | 'not-open';

async function attemptDelivery(
  deliver: HumanNotificationDeliver,
  intent: HumanNotificationIntent,
  record: HumanNotificationApproval | QuestionRecord,
  tickSignal: AbortSignal | undefined,
): Promise<DeliveryOutcome> {
  const controller = new AbortController();
  let abortDelivery!: () => void;
  const timeout = new Promise<'timeout'>((resolve) => {
    abortDelivery = () => {
      resolve('timeout');
      controller.abort(
        new DOMException('notification delivery timed out', 'TimeoutError'),
      );
    };
  });
  const timer = setTimeout(abortDelivery, DELIVERY_TIMEOUT_MS);
  tickSignal?.addEventListener('abort', abortDelivery, { once: true });
  try {
    const result = await Promise.race([
      deliver(intent, record, controller.signal),
      timeout,
    ]);
    if (controller.signal.aborted) return 'timeout';
    return result === 'delivered' ? 'delivered' : 'retry';
  } catch {
    return controller.signal.aborted ? 'timeout' : 'error';
  } finally {
    clearTimeout(timer);
    tickSignal?.removeEventListener('abort', abortDelivery);
  }
}

function approvalForDelivery(
  approval: ApprovalRecord | null,
  event: HumanNotificationIntent['event'],
): HumanNotificationApproval | null {
  if (
    !approval ||
    (event === 'escalated'
      ? approval.status !== 'escalated'
      : !OPEN_STATUSES.includes(approval.status))
  )
    return null;
  const {
    id,
    workflowId,
    runId,
    title,
    summary,
    payload,
    priority,
    slaDeadlineAt,
  } = approval;
  return {
    id,
    workflowId,
    runId,
    title,
    summary,
    payload,
    priority,
    slaDeadlineAt,
  };
}

export async function drainHumanNotifications(options: {
  db: ApprovalDatabase;
  getApproval: (id: string) => Promise<ApprovalRecord | null>;
  getQuestion?: (id: string) => Promise<QuestionRecord | null>;
  deliver: HumanNotificationDeliver;
  signal?: AbortSignal;
  now?: () => number;
}): Promise<{
  due: number;
  delivered: number;
  retired: number;
  retried: number;
  failed: number;
}> {
  const {
    db,
    deliver,
    getApproval,
    getQuestion,
    signal,
    now = Date.now,
  } = options;
  const counts = { due: 0, delivered: 0, retired: 0, retried: 0, failed: 0 };
  await ensureHumanNotificationSchema(db);
  if (signal?.aborted) return counts;
  const dueAt = now();
  const approvalScope = `(record_kind = 'approval'
    AND EXISTS (SELECT 1 FROM ${APPROVALS_TABLE} WHERE id = intent.record_id))`;
  const questionScope = "record_kind = 'question'";
  const readDue = (scope: string) =>
    db
      .prepare(`SELECT id FROM ${TABLE} AS intent
    WHERE (${scope}) AND state = 'pending' AND next_attempt_at <= ?
      AND (claimed_until IS NULL OR claimed_until <= ?)
    ORDER BY next_attempt_at, attempts, id LIMIT ?`)
      .bind(dueAt, dueAt, MAX_PER_TICK)
      .all<{ id: string }>();
  const { results } = await readDue(
    getQuestion ? `${approvalScope} OR ${questionScope}` : approvalScope,
  ).catch((error: unknown) => {
    if (missingTableReadsEmpty(error, APPROVALS_TABLE))
      return getQuestion ? readDue(questionScope) : { results: [] };
    throw error;
  });
  counts.due = results.length;
  const exhausted = `attempts >= ${DEFAULT_MAX_NOTIFICATION_DELIVERY_ATTEMPTS}`;
  for (const { id } of results) {
    if (signal?.aborted) break;
    const claimedAt = now();
    const claimedUntil = claimedAt + CLAIM_MS;
    // Move the due time with the claim so a crash leaves older due work ahead.
    const row = await db
      .prepare(`UPDATE ${TABLE}
      SET state = CASE WHEN ${exhausted} THEN 'failed' ELSE 'pending' END,
          claimed_until = CASE WHEN ${exhausted} THEN NULL ELSE ? END,
          attempts = CASE WHEN ${exhausted} THEN attempts ELSE attempts + 1 END,
          next_attempt_at = ?,
          updated_at = ?,
          last_error = CASE WHEN ${exhausted} THEN 'claim-expired' ELSE last_error END
      WHERE id = ? AND state = 'pending' AND next_attempt_at <= ?
        AND (claimed_until IS NULL OR claimed_until <= ?)
      RETURNING id, record_kind, record_id, event, state, attempts`)
      .bind(claimedUntil, claimedUntil, claimedAt, id, claimedAt, claimedAt)
      .first<IntentRow>();
    if (!row) continue;
    if (row.state === 'failed') {
      counts.failed++;
      continue;
    }
    if (signal?.aborted) break;
    const record =
      row.record_kind === 'question'
        ? await getQuestion?.(row.record_id)
        : approvalForDelivery(await getApproval(row.record_id), row.event);
    if (signal?.aborted) break;
    const intent: HumanNotificationIntent = {
      id: row.id,
      recordKind: row.record_kind,
      recordId: row.record_id,
      event: row.event,
      state: row.state,
      attempts: row.attempts,
    };
    let outcome: DeliveryOutcome = 'not-open';
    if (record && (!('state' in record) || record.state === 'open')) {
      outcome = await attemptDelivery(deliver, intent, record, signal);
    }
    const state =
      outcome === 'delivered' || outcome === 'not-open'
        ? 'delivered'
        : row.attempts >= DEFAULT_MAX_NOTIFICATION_DELIVERY_ATTEMPTS
          ? 'failed'
          : 'pending';
    const updatedAt = now();
    const nextAttemptAt =
      state === 'pending'
        ? updatedAt + notificationRetryDelayMs(row.attempts)
        : updatedAt;
    const result = await db
      .prepare(`UPDATE ${TABLE}
      SET state = ?, next_attempt_at = ?, claimed_until = NULL,
          last_error = ?, updated_at = ?
      WHERE id = ? AND state = 'pending' AND claimed_until = ? AND attempts = ?`)
      .bind(
        state,
        nextAttemptAt,
        outcome === 'delivered' ? null : outcome,
        updatedAt,
        row.id,
        claimedUntil,
        row.attempts,
      )
      .run();
    if (d1Changes(result) === 1) {
      const count = outcome === 'not-open' ? 'retired' : state;
      counts[count === 'pending' ? 'retried' : count]++;
    }
  }
  return counts;
}
