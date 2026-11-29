// SPDX-License-Identifier: Apache-2.0

import { describe, expect, it } from 'vitest';
import { openSqlite, sqliteUnitDatabase } from '../../test-support/sqlite.js';
import { ChildRunLedger } from './child-run-ledger.js';

const child = {
  parentWorkflowId: 'parent',
  parentRunId: 'parent-1',
  childKey: 'work',
  childWorkflowId: 'child',
  childRunId: 'child-1',
  versionPin: 'v1',
  inputDigest: 'first-digest',
  rootRunId: 'parent-1',
  depth: 1,
};

describe('child-run ledger', () => {
  it('keeps one reservation for a key within the parent workflow and run pair', async () => {
    const db = sqliteUnitDatabase(openSqlite());
    const ledger = new ChildRunLedger(db);
    const competingLedger = new ChildRunLedger(db);
    const [first, second] = await Promise.all([
      ledger.reserve(child, 100),
      competingLedger.reserve(
        { ...child, inputDigest: 'different-digest' },
        100,
      ),
    ]);
    expect([first.existing, second.existing].sort()).toEqual([false, true]);
    expect(first.entry).toEqual(second.entry);
    expect(await ledger.list(child)).toHaveLength(1);

    await expect(
      ledger.reserve(
        { ...child, parentWorkflowId: 'second-parent', childRunId: 'child-2' },
        101,
      ),
    ).resolves.toMatchObject({ existing: false });
    await expect(
      ledger.reserve(
        { ...child, parentRunId: 'parent-2', childRunId: 'child-3' },
        101,
      ),
    ).resolves.toMatchObject({ existing: false });
  });

  it('refuses to assign a child run ID to a second key', async () => {
    const ledger = new ChildRunLedger(sqliteUnitDatabase(openSqlite()));
    await ledger.reserve(child, 100);
    await expect(
      ledger.reserve({ ...child, childKey: 'another-key' }, 101),
    ).rejects.toThrow();
    expect(await ledger.getByRunId(child.childRunId)).toMatchObject({
      childKey: 'work',
    });
  });

  it('keeps the first terminal outcome when settlement precedes the start acknowledgement', async () => {
    const ledger = new ChildRunLedger(sqliteUnitDatabase(openSqlite()));
    await ledger.reserve(child, 100);
    const errorEnvelope = {
      code: 'CANCELLED',
      message: 'run was cancelled',
    } as const;
    expect(
      await ledger.settle(
        child.childRunId,
        { status: 'cancelled', errorEnvelope },
        110,
      ),
    ).toBe(true);
    expect(await ledger.markStarted(child.childRunId, 120)).toBe(false);
    expect(
      await ledger.settle(
        child.childRunId,
        { status: 'success', result: {} },
        130,
      ),
    ).toBe(false);
    expect(await ledger.get(child)).toMatchObject({
      state: 'terminal',
      terminalStatus: 'cancelled',
      outcome: { status: 'cancelled', errorEnvelope },
      updatedAt: 110,
    });
  });

  it('stores results at the UTF-8 limit and records the byte count above it', async () => {
    const db = sqliteUnitDatabase(openSqlite());
    const ledger = new ChildRunLedger(db);
    const larger = { ...child, childKey: 'larger', childRunId: 'child-2' };
    await ledger.reserve(child, 100);
    await ledger.reserve(larger, 100);
    const fits = 'é'.repeat(8_191);
    await ledger.settle(
      child.childRunId,
      { status: 'success', result: fits },
      110,
    );
    await ledger.settle(
      larger.childRunId,
      { status: 'success', result: `${fits}é` },
      110,
    );

    expect((await ledger.get(child))?.outcome).toEqual({
      status: 'success',
      result: fits,
    });
    expect((await ledger.get(larger))?.outcome).toEqual({
      status: 'success',
      resultOmitted: 'too-large',
      resultBytes: 16_386,
    });
  });
});
