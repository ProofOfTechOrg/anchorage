// SPDX-License-Identifier: Apache-2.0

import { describe, expect, it } from 'vitest';
import { openSqlite, sqliteUnitDatabase } from '../../test-support/sqlite.js';
import { D1ApprovalStore } from './d1-store.js';
import type { ApprovalRecord } from './types.js';

describe('D1ApprovalStore answer columns', () => {
  it('upgrades an existing queue and reloads answers with the stored decision', async () => {
    const sqlite = openSqlite();
    const db = sqliteUnitDatabase(sqlite);
    const old: ApprovalRecord = {
      id: 'existing',
      workflowId: 'workflow',
      runId: 'run',
      title: 'Review',
      connectors: [],
      priority: 'normal',
      status: 'pending',
      createdAt: '2026-07-06T12:00:00.000Z',
      updatedAt: '2026-07-06T12:00:00.000Z',
    };
    await new D1ApprovalStore(db).create(old);
    sqlite.exec(`ALTER TABLE flowsafe_approvals DROP COLUMN answers_schema;
      ALTER TABLE flowsafe_approvals DROP COLUMN answers;`);

    const store = new D1ApprovalStore(db);
    await expect(store.get(old.id)).resolves.toEqual(old);

    const approval: ApprovalRecord = {
      ...old,
      id: 'with-answers',
      runId: 'another-run',
      answersSchema: {
        version: 1,
        fields: [
          {
            kind: 'boolean',
            id: 'confirmed',
            label: 'Confirm receipt',
            required: true,
          },
        ],
      },
    };
    await store.create(approval);
    await store.transition(approval.id, ['pending'], {
      status: 'approved',
      decision: 'approve',
      answers: { confirmed: false },
      updatedAt: '2026-07-06T12:00:01.000Z',
    });

    const reopened = new D1ApprovalStore(db);
    await expect(reopened.get(approval.id)).resolves.toMatchObject({
      status: 'approved',
      decision: 'approve',
      answersSchema: {
        version: 1,
        fields: [
          {
            kind: 'boolean',
            id: 'confirmed',
            label: 'Confirm receipt',
            required: true,
          },
        ],
      },
      answers: { confirmed: false },
    });
  });
});
