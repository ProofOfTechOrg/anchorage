// SPDX-License-Identifier: Apache-2.0

import { missingTableReadsEmpty } from '../do-runner/cause-chain.js';
import { d1Changes } from '../do-runner/d1-storage.js';
import {
  DEFAULT_MAX_NOTIFICATION_DELIVERY_ATTEMPTS,
  notificationRetryDelayMs,
} from '../notification-retry.js';
import {
  APPROVALS_TABLE,
  type ApprovalDatabase,
  type ApprovalPreparedStatement,
  type ApprovalRecord,
  HUMAN_NOTIFICATION_INTENTS_TABLE as TABLE,
} from './types.js';

export interface HumanNotificationIntent {
  id: string;
  recordKind: 'approval' | 'question';
  recordId: string;
  event: 'created' | 'escalated';
  state: NonNullable<ApprovalRecord['deliveryState']>;
  attempts: number;
}

/** Deliver at least once. Use intent.id to deduplicate repeated attempts. */
export type HumanNotificationDeliver = (
  intent: HumanNotificationIntent,
  record: ApprovalRecord,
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

const schemaReady = new WeakMap<ApprovalDatabase, Promise<void>>();

export function requireHumanNotificationBatch(
  db: ApprovalDatabase,
): NonNullable<ApprovalDatabase['batch']> {
  if (typeof db.batch !== 'function') {
    throw new Error(
      'humanNotifications requires an approval database with batch',
    );
  }
  return db.batch.bind(db);
}

async function createSchema(db: ApprovalDatabase): Promise<void> {
  await db
    .prepare(`CREATE TABLE IF NOT EXISTS ${TABLE} (
    id TEXT PRIMARY KEY NOT NULL,
    operation_key TEXT UNIQUE NOT NULL,
    record_kind TEXT NOT NULL CHECK (record_kind IN ('approval', 'question')),
    record_id TEXT NOT NULL,
    event TEXT NOT NULL CHECK (event IN ('created', 'escalated')),
    state TEXT NOT NULL CHECK (state IN ('pending', 'delivered', 'failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL,
    claimed_until INTEGER,
    last_error TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
    )`)
    .run();
  await db
    .prepare(`CREATE INDEX IF NOT EXISTS ${TABLE}_due
      ON ${TABLE} (record_kind, next_attempt_at, id) WHERE state = 'pending'`)
    .run();
  await db
    .prepare(`CREATE INDEX IF NOT EXISTS ${TABLE}_record
      ON ${TABLE} (record_kind, record_id, event)`)
    .run();
}

export function ensureHumanNotificationSchema(
  db: ApprovalDatabase,
): Promise<void> {
  let ready = schemaReady.get(db);
  if (!ready) {
    ready = createSchema(db).catch((error: unknown) => {
      schemaReady.delete(db);
      throw error;
    });
    schemaReady.set(db, ready);
  }
  return ready;
}

export function prepareApprovalNotification(
  db: ApprovalDatabase,
  recordId: string,
  event: HumanNotificationIntent['event'],
  at: string,
): ApprovalPreparedStatement {
  const time = Date.parse(at);
  return db
    .prepare(`INSERT INTO ${TABLE}
    (id, operation_key, record_kind, record_id, event, state,
     next_attempt_at, created_at, updated_at)
    SELECT ?, ?, 'approval', ?, ?, 'pending', ?, ?, ?
    WHERE changes() = 1 AND EXISTS (SELECT 1 FROM ${APPROVALS_TABLE} WHERE id = ?)`)
    .bind(
      crypto.randomUUID(),
      `approval:${recordId}:${event}`,
      recordId,
      event,
      time,
      time,
      time,
      recordId,
    );
}

type DeliveryOutcome = 'delivered' | 'retry' | 'timeout' | 'error';

async function attemptDelivery(
  deliver: HumanNotificationDeliver,
  intent: HumanNotificationIntent,
  record: ApprovalRecord,
): Promise<DeliveryOutcome> {
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<'timeout'>((resolve) => {
    timer = setTimeout(() => {
      resolve('timeout');
      controller.abort(
        new DOMException('notification delivery timed out', 'TimeoutError'),
      );
    }, DELIVERY_TIMEOUT_MS);
  });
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
  }
}

export async function drainHumanNotifications(options: {
  db: ApprovalDatabase;
  getApproval: (id: string) => Promise<ApprovalRecord | null>;
  deliver: HumanNotificationDeliver;
  now?: () => number;
}): Promise<{
  due: number;
  delivered: number;
  retried: number;
  failed: number;
}> {
  const { db, deliver, getApproval, now = Date.now } = options;
  await ensureHumanNotificationSchema(db);
  const dueAt = now();
  const { results } = await db
    .prepare(`SELECT id FROM ${TABLE} AS intent
    WHERE record_kind = 'approval' AND state = 'pending' AND next_attempt_at <= ?
      AND (claimed_until IS NULL OR claimed_until <= ?)
      AND EXISTS (SELECT 1 FROM ${APPROVALS_TABLE} WHERE id = intent.record_id)
    ORDER BY next_attempt_at, id LIMIT ?`)
    .bind(dueAt, dueAt, MAX_PER_TICK)
    .all<{ id: string }>()
    .catch((error: unknown) => {
      if (missingTableReadsEmpty(error, APPROVALS_TABLE))
        return { results: [] };
      throw error;
    });
  const counts = { due: results.length, delivered: 0, retried: 0, failed: 0 };
  for (const { id } of results) {
    const claimedAt = now();
    const claimedUntil = claimedAt + CLAIM_MS;
    const row = await db
      .prepare(`UPDATE ${TABLE} SET claimed_until = ?
      WHERE id = ? AND state = 'pending' AND next_attempt_at <= ?
        AND (claimed_until IS NULL OR claimed_until <= ?)
      RETURNING id, record_kind, record_id, event, state, attempts`)
      .bind(claimedUntil, id, claimedAt, claimedAt)
      .first<IntentRow>();
    if (!row) continue;
    const record = await getApproval(row.record_id);
    if (!record) continue;
    const intent: HumanNotificationIntent = {
      id: row.id,
      recordKind: row.record_kind,
      recordId: row.record_id,
      event: row.event,
      state: row.state,
      attempts: row.attempts,
    };
    const outcome = await attemptDelivery(deliver, intent, record);
    const attempts = row.attempts + 1;
    const state =
      outcome === 'delivered'
        ? 'delivered'
        : attempts >= DEFAULT_MAX_NOTIFICATION_DELIVERY_ATTEMPTS
          ? 'failed'
          : 'pending';
    const updatedAt = now();
    const nextAttemptAt =
      state === 'pending'
        ? updatedAt + notificationRetryDelayMs(attempts)
        : updatedAt;
    const result = await db
      .prepare(`UPDATE ${TABLE}
      SET state = ?, attempts = ?, next_attempt_at = ?, claimed_until = NULL,
          last_error = ?, updated_at = ?
      WHERE id = ? AND state = 'pending' AND claimed_until = ?`)
      .bind(
        state,
        attempts,
        nextAttemptAt,
        outcome === 'delivered' ? null : outcome,
        updatedAt,
        row.id,
        claimedUntil,
      )
      .run();
    if (d1Changes(result) === 1)
      counts[state === 'pending' ? 'retried' : state]++;
  }
  return counts;
}
