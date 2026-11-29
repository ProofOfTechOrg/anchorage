// SPDX-License-Identifier: Apache-2.0

import { expect, it, vi } from 'vitest';

import { openSqlite, sqliteUnitDatabase } from '../../test-support/sqlite.js';
import { D1ApprovalStore } from './d1-store.js';
import {
  drainHumanNotifications,
  type HumanNotificationDeliver,
} from './human-notifications.js';
import { purgeExpiredApprovals } from './retention.js';
import { ApprovalService, sweepSLA } from './service.js';
import {
  type ApprovalRecord,
  HUMAN_NOTIFICATION_INTENTS_TABLE as TABLE,
} from './types.js';

const START = 1_700_000_000_000;
const operator = { id: 'operator', role: 'operator' } as const;
const systemPrincipal = {
  kind: 'system',
  id: 'sweep',
  purpose: 'approval-sla',
} as const;

function approval(
  id: string,
  fields: Partial<ApprovalRecord> = {},
): ApprovalRecord {
  return {
    id,
    workflowId: 'workflow',
    runId: `run-${id}`,
    title: 'Review a request',
    connectors: [],
    priority: 'normal',
    status: 'pending',
    createdAt: new Date(START).toISOString(),
    updatedAt: new Date(START).toISOString(),
    ...fields,
  };
}

function harness() {
  const sqlite = openSqlite();
  const db = sqliteUnitDatabase(sqlite);
  const makeStore = () => new D1ApprovalStore(db, { humanNotifications: true });
  const store = makeStore();
  let time = START;
  const now = () => time;
  const service = new ApprovalService({ store, executionFence: 'none' });
  return {
    sqlite,
    store,
    service,
    now,
    advance: (ms: number) => {
      time += ms;
    },
    drain: (deliver: HumanNotificationDeliver) => {
      const reader = makeStore();
      return drainHumanNotifications({
        db,
        deliver,
        getApproval: (id) => reader.get(id),
        now,
      });
    },
  };
}

it('requires batch when notification intents are enabled', () => {
  const { prepare } = sqliteUnitDatabase(openSqlite());
  expect(
    () => new D1ApprovalStore({ prepare }, { humanNotifications: true }),
  ).toThrow(/batch/);
});

it('delivers a committed intent on a later drain and projects its delivery state on approval reads', async () => {
  const { store, service, drain } = harness();
  const deliver = vi
    .fn<HumanNotificationDeliver>()
    .mockResolvedValue('delivered');
  await store.create(
    approval('first', {
      summary: 'Review context',
      payload: { step: 'review' },
      slaDeadlineAt: new Date(START + 1_000).toISOString(),
      decidedBy: 'reviewer',
      decision: 'approve',
      comment: 'Decision comment',
      answersSchema: {
        version: 1,
        fields: [
          { id: 'reason', kind: 'text', label: 'Reason', required: true },
        ],
      },
      answers: { reason: 'Answer value' },
    }),
  );
  expect(deliver).not.toHaveBeenCalled();
  expect(await service.get('first', operator)).toMatchObject({
    deliveryState: 'pending',
  });

  await drain(deliver);
  await drain(deliver);
  expect(deliver).toHaveBeenCalledExactlyOnceWith(
    expect.objectContaining({
      recordKind: 'approval',
      recordId: 'first',
      event: 'created',
    }),
    {
      id: 'first',
      workflowId: 'workflow',
      runId: 'run-first',
      title: 'Review a request',
      summary: 'Review context',
      payload: { step: 'review' },
      priority: 'normal',
      slaDeadlineAt: new Date(START + 1_000).toISOString(),
    },
    expect.any(AbortSignal),
  );
  expect(await service.list({}, operator)).toMatchObject([
    { deliveryState: 'delivered' },
  ]);
});

it('retries with backoff and records failure after the tenth unsuccessful attempt', async () => {
  const { store, drain, advance } = harness();
  const deliver = vi.fn<HumanNotificationDeliver>().mockResolvedValue('retry');
  await store.create(approval('first'));

  for (const delay of [
    1_000, 2_000, 4_000, 8_000, 16_000, 32_000, 64_000, 128_000, 256_000,
  ]) {
    expect(await drain(deliver)).toMatchObject({ retried: 1, failed: 0 });
    advance(delay - 1);
    expect(await drain(deliver)).toMatchObject({ due: 0 });
    advance(1);
  }
  expect(await drain(deliver)).toMatchObject({ retried: 0, failed: 1 });
  advance(300_000);
  expect(await drain(deliver)).toMatchObject({ due: 0 });
  expect(deliver).toHaveBeenCalledTimes(10);
  expect(await store.get('first')).toMatchObject({ deliveryState: 'failed' });
});

it('queues a separate escalation intent and projects its state after creation has delivered', async () => {
  const { store, drain } = harness();
  const deliver = vi
    .fn<HumanNotificationDeliver>()
    .mockResolvedValue('delivered');
  const slaDeadlineAt = new Date(START - 1).toISOString();
  await store.create(approval('first', { slaDeadlineAt }));
  await drain(deliver);

  const sweep = () =>
    sweepSLA(store, { systemPrincipal, now: () => new Date(START) });
  await sweep();
  await sweep();
  expect(await store.get('first')).toMatchObject({
    status: 'escalated',
    deliveryState: 'pending',
  });
  await drain(deliver);
  expect(deliver.mock.calls.map(([intent]) => intent.event)).toEqual([
    'created',
    'escalated',
  ]);
  expect(await store.get('first')).toMatchObject({
    deliveryState: 'delivered',
  });
});

it('queues each escalation even when two sweeps use the same timestamp', async () => {
  const { store, service, drain } = harness();
  const deliver = vi
    .fn<HumanNotificationDeliver>()
    .mockResolvedValue('delivered');
  const slaDeadlineAt = new Date(START - 1).toISOString();
  const sweep = () =>
    sweepSLA(store, { systemPrincipal, now: () => new Date(START) });
  await store.create(
    approval('first', {
      slaDeadlineAt,
      createdAt: new Date(START - 2).toISOString(),
    }),
  );
  await sweep();
  await drain(deliver);

  await service.claim('first', { id: 'reviewer', role: 'reviewer' });
  await store.create(approval('later', { slaDeadlineAt }));
  expect((await sweep()).map((record) => record.id)).toEqual([
    'first',
    'later',
  ]);
  expect(await sweep()).toEqual([]);
  expect(await store.get('first')).toMatchObject({
    status: 'escalated',
    deliveryState: 'pending',
  });
  expect(await store.get('later')).toMatchObject({ status: 'escalated' });

  await drain(deliver);
  const firstEscalations = deliver.mock.calls
    .map(([intent]) => intent)
    .filter(
      (intent) => intent.recordId === 'first' && intent.event === 'escalated',
    );
  expect(firstEscalations).toHaveLength(2);
  expect(firstEscalations[0]?.id).not.toBe(firstEscalations[1]?.id);
});

it('retires closed creation intents and escalation intents for claimed approvals', async () => {
  const { store, service, advance, drain } = harness();
  await store.create(approval('closed'));
  await store.transition('closed', ['pending'], {
    status: 'approved',
    updatedAt: new Date(START).toISOString(),
  });
  await store.create(
    approval('claimed', { slaDeadlineAt: new Date(START - 1).toISOString() }),
  );
  await sweepSLA(store, { systemPrincipal, now: () => new Date(START) });
  await service.claim('claimed', { id: 'reviewer', role: 'reviewer' });
  const deliver = vi
    .fn<HumanNotificationDeliver>()
    .mockResolvedValue('delivered');

  await drain(deliver);
  expect(
    deliver.mock.calls.map(([intent]) => [intent.recordId, intent.event]),
  ).toEqual([['claimed', 'created']]);
  expect(await store.get('closed')).toMatchObject({
    deliveryState: 'delivered',
  });
  advance(60_000);
  expect(await drain(deliver)).toMatchObject({ due: 0 });
});

it('deduplicates the intent when an approval create replays a captured suspension', async () => {
  const { store, drain } = harness();
  const deliver = vi
    .fn<HumanNotificationDeliver>()
    .mockResolvedValue('delivered');
  const first = approval('first', { stepPath: ['review'], suspendedAt: START });
  await store.create(first);
  const replay = await store.create({ ...first, id: 'replay' });
  expect(replay).toMatchObject({ created: false, record: { id: 'first' } });
  await drain(deliver);
  expect(deliver).toHaveBeenCalledOnce();
});

it.each([
  'created',
  'escalated',
] as const)('rolls back the approval write when the %s intent insert fails', async (event) => {
  const { sqlite, store } = harness();
  const record = approval('first', {
    slaDeadlineAt: new Date(START - 1).toISOString(),
  });
  if (event === 'escalated') {
    await store.create(record);
  } else {
    await store.get('first');
  }
  sqlite.exec(`CREATE TRIGGER fail_intent BEFORE INSERT ON ${TABLE}
    WHEN NEW.event = '${event}' BEGIN SELECT RAISE(ABORT, 'intent insert failed'); END`);

  const write =
    event === 'created'
      ? store.create(record)
      : sweepSLA(store, { systemPrincipal, now: () => new Date(START) });
  await expect(write).rejects.toThrow('intent insert failed');
  expect(
    sqlite.prepare(`SELECT id FROM ${TABLE} WHERE event = ?`).all(event),
  ).toEqual([]);
  const persisted = await store.get('first');
  if (event === 'created') expect(persisted).toBeNull();
  else expect(persisted).toMatchObject({ status: 'pending' });
});

it('holds the claim through delivery and redelivers the same id after a crash before acknowledgement', async () => {
  const { sqlite, store, drain, advance } = harness();
  await store.create(approval('first'));
  const other = vi
    .fn<HumanNotificationDeliver>()
    .mockResolvedValue('delivered');
  sqlite.exec(`CREATE TRIGGER fail_ack BEFORE UPDATE OF state ON ${TABLE}
    WHEN NEW.state = 'delivered'
    BEGIN SELECT RAISE(ABORT, 'acknowledgement interrupted'); END`);
  const deliver = vi.fn<HumanNotificationDeliver>(async () => {
    await drain(other);
    return 'delivered';
  });

  await expect(drain(deliver)).rejects.toThrow('acknowledgement interrupted');
  sqlite.exec('DROP TRIGGER fail_ack');
  advance(59_999);
  await drain(other);
  expect(other).not.toHaveBeenCalled();
  advance(1);
  await drain(other);
  expect(other).toHaveBeenCalledOnce();
  expect(other.mock.calls[0]?.[0].id).toBe(deliver.mock.calls[0]?.[0].id);
  expect(await store.get('first')).toMatchObject({
    deliveryState: 'delivered',
  });
});

it('counts lost acknowledgements against the retry cap and delivers earlier-due work first', async () => {
  const { sqlite, store, drain, now, advance } = harness();
  const deliver = vi
    .fn<HumanNotificationDeliver>()
    .mockResolvedValue('delivered');
  await store.create(approval('first'));
  sqlite.exec(`CREATE TRIGGER fail_ack BEFORE UPDATE OF state ON ${TABLE}
    WHEN NEW.record_id = 'first' AND NEW.state = 'delivered'
    BEGIN SELECT RAISE(ABORT, 'acknowledgement interrupted'); END`);

  await expect(drain(deliver)).rejects.toThrow('acknowledgement interrupted');
  advance(1);
  await store.create(
    approval('later', { createdAt: new Date(now()).toISOString() }),
  );
  advance(59_999);
  for (let claim = 2; claim <= 10; claim++) {
    await expect(drain(deliver)).rejects.toThrow('acknowledgement interrupted');
    advance(60_000);
  }

  expect(await drain(deliver)).toMatchObject({ failed: 1 });
  expect(await store.get('first')).toMatchObject({ deliveryState: 'failed' });
  expect(await store.get('later')).toMatchObject({
    deliveryState: 'delivered',
  });
  expect(
    deliver.mock.calls.map(([intent]) => [intent.recordId, intent.attempts]),
  ).toEqual([
    ['first', 1],
    ['later', 1],
    ...[2, 3, 4, 5, 6, 7, 8, 9, 10].map((attempt) => ['first', attempt]),
  ]);
});

it('aborts a hung delivery after ten seconds and retries it', async () => {
  const { store, drain, advance } = harness();
  await store.create(approval('first'));
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
  try {
    let started!: (signal: AbortSignal) => void;
    const entered = new Promise<AbortSignal>((resolve) => {
      started = resolve;
    });
    const tick = drain((_intent, _record, deliverySignal) => {
      started(deliverySignal);
      return new Promise<never>(() => undefined);
    });
    const signal = await entered;
    await vi.advanceTimersByTimeAsync(9_999);
    expect(signal.aborted).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    expect(signal.aborted).toBe(true);
    expect(await tick).toMatchObject({ retried: 1, failed: 0 });
    advance(1_000);
    expect(await drain(async () => 'delivered')).toMatchObject({
      delivered: 1,
    });
  } finally {
    vi.useRealTimers();
  }
});

it('takes at most 25 intents per tick and leaves the remaining intent due', async () => {
  const { store, drain } = harness();
  for (let index = 0; index < 26; index++) {
    await store.create(approval(`request-${index}`));
  }
  const deliver = vi
    .fn<HumanNotificationDeliver>()
    .mockResolvedValue('delivered');
  expect(await drain(deliver)).toMatchObject({ due: 25, delivered: 25 });
  expect(await drain(deliver)).toMatchObject({ due: 1, delivered: 1 });
});

it('purges delivered and failed intents on the approval retention horizon', async () => {
  const { sqlite, store, now, advance } = harness();
  await store.create(approval('delivered'));
  await store.create(approval('failed'));
  await store.create(approval('pending'));
  sqlite.exec(`UPDATE ${TABLE} SET state = record_id`);

  await purgeExpiredApprovals(store, { ttlMs: 1_000, now });
  expect(await store.list()).toMatchObject([
    { id: 'delivered', deliveryState: 'delivered' },
    { id: 'failed', deliveryState: 'failed' },
    { id: 'pending', deliveryState: 'pending' },
  ]);
  advance(1_001);
  expect(await purgeExpiredApprovals(store, { ttlMs: 1_000, now })).toBe(0);
  expect(sqlite.prepare(`SELECT record_id FROM ${TABLE}`).all()).toEqual([
    { record_id: 'pending' },
  ]);
});

it('purges pending intents whose approvals were removed or are being purged', async () => {
  const { sqlite, store, now, advance } = harness();
  await store.create(approval('orphan'));
  await store.create(approval('decided', { status: 'approved' }));
  await store.create(approval('open'));
  sqlite.exec("DELETE FROM flowsafe_approvals WHERE id = 'orphan'");

  advance(1);
  expect(await purgeExpiredApprovals(store, { ttlMs: 0, limit: 1, now })).toBe(
    1,
  );
  expect(await store.get('decided')).toBeNull();
  expect(sqlite.prepare(`SELECT record_id FROM ${TABLE}`).all()).toEqual([
    { record_id: 'open' },
  ]);
});
