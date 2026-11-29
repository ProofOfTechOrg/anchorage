// SPDX-License-Identifier: Apache-2.0

import {
  type ApprovalDatabase,
  type ApprovalPreparedStatement,
  HUMAN_NOTIFICATION_INTENTS_TABLE as TABLE,
} from './approval-api/types.js';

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

export function prepareQuestionNotification(
  db: ApprovalDatabase,
  recordId: string,
  at: string,
): ApprovalPreparedStatement {
  const time = Date.parse(at);
  return db
    .prepare(`INSERT INTO ${TABLE}
      (id, operation_key, record_kind, record_id, event, state,
       next_attempt_at, created_at, updated_at)
      SELECT ?, ?, 'question', ?, 'created', 'pending', ?, ?, ?
      WHERE changes() = 1 ON CONFLICT(operation_key) DO NOTHING`)
    .bind(
      crypto.randomUUID(),
      `question:${recordId}:created`,
      recordId,
      time,
      time,
      time,
    );
}
