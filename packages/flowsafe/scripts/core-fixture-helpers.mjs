// SPDX-License-Identifier: Apache-2.0

import { ACTOR_CONTEXT_KEY } from '@proofoftech/breakwater';
import { D1ApprovalStore } from '../dist/approval-api/d1-store.js';
import { approvalGrantProvider } from '../dist/approval-api/grants.js';
import { D1ResourceOwnershipStore } from '../dist/approval-api/resource-ownership.js';
import { ApprovalService } from '../dist/approval-api/service.js';
import { createD1Storage } from '../dist/do-runner/d1-storage.js';
import { ExecutionFenceStore } from '../dist/do-runner/execution-fence.js';
import { init } from '../dist/do-runner/init.js';
import { createHostPubSub } from '../dist/do-runner/pubsub.js';
import { D1SchedulesStorage } from '../dist/schedules/schedules-d1.js';
import { createScheduleStartSource } from '../dist/schedules/tick.js';
import { openSqlite, sqliteUnitDatabase } from '../test-support/sqlite.ts';
import {
  owner,
  principal,
  requireEqual,
} from './core-fixture-reconstruction.mjs';

export {
  approvalAgentHost,
  comparableSignalPrompt,
  hostResume,
  owner,
  principal,
  requireCapture,
  requireEqual,
  reviewer,
  suspension,
  toolId,
  waitingWorkflow,
} from './core-fixture-reconstruction.mjs';

const identifier = (name) => `"${name.replaceAll('"', '""')}"`;

export function dump(sql) {
  const schema = sql
    .prepare(
      "SELECT type, name, tbl_name, sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY type DESC, name",
    )
    .all();
  const tables = {};
  for (const { type, name } of schema) {
    if (type !== 'table') continue;
    tables[name] = sql
      .prepare(`SELECT * FROM ${identifier(name)} ORDER BY rowid`)
      .all();
  }
  return JSON.parse(JSON.stringify({ schema, tables }));
}

export function restore(sql, fixture) {
  for (const { sql: ddl } of fixture.schema) sql.exec(ddl);
  for (const [name, rows] of Object.entries(fixture.tables)) {
    for (const row of rows) {
      const keys = Object.keys(row);
      sql
        .prepare(
          `INSERT INTO ${identifier(name)} (${keys.map(identifier).join(',')}) VALUES (${keys.map(() => '?').join(',')})`,
        )
        .run(...keys.map((key) => row[key]));
    }
  }
}

export async function harness(fixture) {
  const sql = openSqlite();
  if (fixture) restore(sql, fixture);
  const binding = sqliteUnitDatabase(sql);
  const storage = createD1Storage({ binding });
  await storage.init();
  const fence = new ExecutionFenceStore(binding);
  if (!fixture) await fence.seed('open');
  const approvals = new D1ApprovalStore(binding);
  const ownership = new D1ResourceOwnershipStore(binding);
  const schedules = new D1SchedulesStorage(binding);
  const grants = approvalGrantProvider(approvals);
  let host;
  const app = init(
    { storage },
    {
      executionFence: fence,
      startIdempotency: 'none',
      pubsub: createHostPubSub(),
      requestContextForRun: async (...args) =>
        host
          ? host.requestContextForRun(grants)(...args)
          : { ...(await grants(...args)), [ACTOR_CONTEXT_KEY]: principal },
    },
  );
  const state = new Map(fixture?.hostState?.entries ?? []);
  let alarm = fixture?.hostState?.alarm ?? null;
  const stateStorage = {
    get: async (key) => structuredClone(state.get(key)),
    put: async (key, value) => {
      state.set(key, structuredClone(value));
    },
    delete: async (key) => state.delete(key),
    list: async ({ prefix, startAfter, limit }) =>
      new Map(
        [...state]
          .filter(
            ([key]) =>
              key.startsWith(prefix) &&
              (startAfter === undefined || key > startAfter),
          )
          .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
          .slice(0, limit),
      ),
    getAlarm: async () => alarm,
    setAlarm: async (value) => {
      alarm = Number(value);
    },
    deleteAlarm: async () => {
      alarm = null;
    },
  };
  const service = new ApprovalService({
    store: approvals,
    executionFence: fence,
  });
  return {
    sql,
    binding,
    storage,
    fence,
    approvals,
    ownership,
    schedules,
    scheduleSource: createScheduleStartSource(schedules),
    service,
    ...app,
    stateStorage,
    hostState: () => JSON.parse(JSON.stringify({ entries: [...state], alarm })),
    setHost: (value) => {
      host = value;
    },
  };
}

export async function requireOwner(h, kind, id) {
  requireEqual(await h.ownership.owner(kind, id), owner, `${kind} ownership`);
}
