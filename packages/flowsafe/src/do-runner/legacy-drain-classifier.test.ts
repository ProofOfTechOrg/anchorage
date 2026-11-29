// SPDX-License-Identifier: Apache-2.0

import { describe, expect, it, vi } from 'vitest';
import { openSqlite, sqliteUnitDatabase } from '../../test-support/sqlite.js';
import {
  createFlowsafeWorker,
  type FlowsafeWorkerEnv,
} from '../host-kit/flowsafe-worker.js';
import { classifyLegacyDrainRow } from '../host-kit/maintenance-capability.js';
import { staticTokenVerifier } from '../host-kit/verifier.js';
import { projectNotificationOperation } from '../signals/notifications-d1.js';
import { createD1Storage } from './d1-storage.js';
import { seedDeploymentIdentity } from './deployment-identity.js';
import { ExecutionFenceStore } from './execution-fence.js';
import { DeploymentInventory, type InventoryEntry } from './inventory.js';
import { createRemoteStepExpirySweep } from './remote-step-expiry.js';
import {
  REMOTE_STEP_MARKER,
  REMOTE_STEP_TABLE,
  RemoteStepJournal,
  WORKFLOW_REMOTE_STEP_MARKER,
} from './remote-step-journal.js';
import {
  START_IDEMPOTENCY_TABLE,
  StartIdempotencyStore,
} from './start-idempotency.js';

const NOW = 1_800_000_000_000;
const MARGIN = 900_000;
const OLD = NOW - MARGIN;
const PREFIX = 'primary_';
const OTHER_PREFIX = 'secondary_';
const DEPLOYMENT = 'inventoryfixture';
const REMOTE_STEPS = 'remote-steps';
const START_RESERVATIONS = 'start-reservations';
const PROJECTION = {
  [REMOTE_STEPS]: `invocation_id AS key, workflow_id, run_id, agent_id, thread_id,
    status, deadline_at, permit_generation, permit_consumed_at`,
  [START_RESERVATIONS]: `key, state, owner_kind, owner_id, target_kind, target_id,
    run_id, thread_id, updated_at`,
};

type LegacyCategory = keyof typeof PROJECTION;
type ClassifierInput = Parameters<typeof classifyLegacyDrainRow>[0];

const completeCensus = {
  runIds: new Set<string>(),
  coversEveryPrefix: true,
} as const;

function input(
  category: LegacyCategory,
  entry: InventoryEntry,
): ClassifierInput {
  return {
    sourceVersion: '0.31.0',
    category,
    entry,
    now: NOW,
    liveRuns: completeCensus,
  };
}

async function fixture() {
  const sqlite = openSqlite();
  const db = sqliteUnitDatabase(sqlite);
  const fence = new ExecutionFenceStore(db);
  await seedDeploymentIdentity(db, DEPLOYMENT, 'open');
  for (const tablePrefix of [PREFIX, OTHER_PREFIX]) {
    await createD1Storage({ binding: db as never, tablePrefix }).init();
  }
  const journal = new RemoteStepJournal({
    db,
    fence,
    runtime: {
      authoritativeStartState: async () => null,
      authoritativeStatus: async () => null,
    },
    deploymentId: DEPLOYMENT,
    tablePrefix: PREFIX,
    allowedToolIds: ['tool'],
    verifyCompletion: async () => undefined,
    now: () => NOW,
  });
  await journal.initialize();

  function snapshot(runId: string, status: string, prefix = PREFIX) {
    const stamp = new Date(OLD - 100).toISOString();
    sqlite
      .prepare(`INSERT INTO ${prefix}mastra_workflow_snapshot
      (workflow_name, run_id, resourceId, snapshot, createdAt, updatedAt)
      VALUES ('workflow', ?, NULL, ?, ?, ?)`)
      .run(runId, JSON.stringify({ status }), stamp, stamp);
  }

  function step(
    id: string,
    {
      status = 'pending',
      outcome = null,
      consumed = false,
      deadline = OLD,
    }: {
      status?: string;
      outcome?: string | null;
      consumed?: boolean;
      deadline?: number;
    } = {},
  ) {
    const retained = status === 'result-retained';
    sqlite
      .prepare(`INSERT INTO ${REMOTE_STEP_TABLE} (
        invocation_id, principal_json, start_token, deployment_id, table_prefix,
        workflow_id, run_id, step_path, suspended_at, resume_count, request_json,
        deadline_at, status, permit_generation, permit_consumed_at, permit_digest,
        result_json, result_digest, quiescence_digest, executor_quiescent_at,
        settled_at, settlement_outcome, target_kind, suspension_marker, request_digest,
        write_generation)
      VALUES (?, ?, 'generation', ?, ?, 'workflow', ?, '["step"]', ?, -1, '{}',
        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'workflow', ?, ?, 1)`)
      .run(
        id,
        '{"kind":"human","id":"operator","role":"operator"}',
        DEPLOYMENT,
        PREFIX,
        id,
        OLD - 100,
        deadline,
        status,
        status === 'pending' ? 0 : 1,
        consumed ? OLD - 1 : null,
        consumed ? 'a'.repeat(64) : null,
        retained ? '{}' : null,
        retained ? 'b'.repeat(64) : null,
        retained ? 'c'.repeat(64) : null,
        retained ? NOW : null,
        outcome === null ? null : OLD,
        outcome,
        WORKFLOW_REMOTE_STEP_MARKER,
        'd'.repeat(64),
      );
  }

  async function reservation(key: string, prefix?: string, updatedAt = OLD) {
    let now = updatedAt - 1;
    const store = new StartIdempotencyStore(db, { now: () => now });
    const { reservation: reserved } = await store.reserve({
      key,
      owner: { kind: 'human', id: 'operator' },
      targetKind: 'workflow',
      targetId: 'workflow',
      mintRunId: () => `run-${key}`,
    });
    now = updatedAt;
    const claim = await store.claimReservation(reserved);
    if (!claim) throw new Error('Missing fixture claim');
    if (prefix !== undefined)
      await store.bindPreparedStart(claim, {
        tablePrefix: prefix,
        workflowId: 'workflow',
        runId: claim.runId,
        startToken: 'generation',
        owner: claim.owner,
        target: { kind: 'workflow', id: 'workflow' },
      });
    return claim.runId;
  }

  function legacyReservation(key: string, runId: string, threadId?: string) {
    sqlite
      .prepare(`INSERT INTO ${START_IDEMPOTENCY_TABLE}
        (key, owner_kind, owner_id, target_kind, target_id, run_id, thread_id,
         state, created_at, updated_at)
        VALUES (?, 'human', 'operator', ?, ?, ?, ?, 'started', ?, ?)`)
      .run(
        key,
        threadId === undefined ? 'workflow' : 'agent',
        threadId === undefined ? 'workflow' : 'agent',
        runId,
        threadId ?? null,
        OLD - 1,
        OLD,
      );
  }

  function legacyRows(
    category: LegacyCategory,
    journalVersion = 5,
  ): InventoryEntry[] {
    // The 0.31.0 inventory SQL keeps rows that the current reader filters out.
    const remote = category === REMOTE_STEPS;
    const hasOperations = remote && journalVersion === 5;
    const operations = hasOperations
      ? ', operation_state, resume_admitted_at, settlement_outcome'
      : '';
    const unresolvedOperations = hasOperations
      ? `OR (operation_state IN ('resume-admitted', 'unresolved')
        AND status IN ('failed', 'settled') AND settlement_outcome IS NOT 'applied')`
      : '';
    const work = remote
      ? `status NOT IN ('failed', 'settled')
        OR settlement_outcome IN ('advanced-without-proof', 'deadline-expired')
        OR (status = 'settled' AND (settlement_outcome IS NOT 'applied'
          OR result_json IS NULL OR result_digest IS NULL OR executor_quiescent_at IS NULL))
        OR (permit_consumed_at IS NOT NULL AND executor_quiescent_at IS NULL)
        ${unresolvedOperations}`
      : `state IN ('reserved', 'started')`;
    const rows = sqlite
      .prepare(`SELECT ${PROJECTION[category]}${operations}
      FROM ${remote ? REMOTE_STEP_TABLE : START_IDEMPOTENCY_TABLE} WHERE ${work} ORDER BY key`)
      .all() as ({ key: string } & InventoryEntry['detail'])[];
    return rows.map(({ key, ...columns }) => ({
      key: [key],
      detail: Object.fromEntries(
        Object.entries(columns).filter(([, value]) => value !== null),
      ),
    }));
  }

  function legacyRow(
    category: LegacyCategory,
    key: string,
    journalVersion?: number,
  ) {
    const row = legacyRows(category, journalVersion).find(
      (entry) => entry.key[0] === key,
    );
    if (row === undefined) throw new Error(`Missing legacy fixture row ${key}`);
    return row;
  }

  function inventory(prefix = PREFIX) {
    return new DeploymentInventory(db, { tablePrefix: prefix, now: () => NOW });
  }

  async function readLiveRuns() {
    const pages = await Promise.all(
      [PREFIX, OTHER_PREFIX].map((prefix) => inventory(prefix).read('runs')),
    );
    if (pages.some((page) => page.cursor !== undefined))
      throw new Error('Fixture run inventory exceeds one page per prefix');
    return {
      runIds: new Set(
        pages.flatMap((page) =>
          page.entries.map(({ key }) => key[1] as string),
        ),
      ),
      coversEveryPrefix: true,
    } as const;
  }

  return {
    sqlite,
    db,
    fence,
    journal,
    step,
    snapshot,
    reservation,
    legacyReservation,
    legacyRows,
    legacyRow,
    inventory,
    readLiveRuns,
  };
}

describe('classifyLegacyDrainRow', () => {
  it.each([
    'pending',
    'dispatched',
  ] as const)('passes an expired %s step after the margin', async (status) => {
    const h = await fixture();
    h.snapshot(status, 'failed');
    h.step(status, { status, consumed: status === 'dispatched' });
    const row = h.legacyRow(REMOTE_STEPS, status);
    const verdict = classifyLegacyDrainRow(input(REMOTE_STEPS, row));
    expect(verdict).toMatchObject({
      classification: 'expired-unprogressable',
      key: [status],
    });
    expect(verdict.key).not.toBe(row.key);
  });

  it.each([
    { name: 'old unbound', prefix: undefined, terminal: false },
    { name: 'bound to a terminal run', prefix: PREFIX, terminal: true },
    { name: 'bound to an absent run', prefix: OTHER_PREFIX, terminal: false },
  ])('passes a start reservation that is $name after the margin', async ({
    prefix,
    terminal,
  }) => {
    const h = await fixture();
    const runId = await h.reservation('reservation', prefix);
    if (terminal) h.snapshot(runId, 'success');
    const row = h.legacyRow(START_RESERVATIONS, 'reservation');
    expect(
      classifyLegacyDrainRow({
        ...input(START_RESERVATIONS, row),
        liveRuns: await h.readLiveRuns(),
      }).classification,
    ).toBe('expired-unprogressable');
  });

  it.each([
    'deadline-expired',
    'terminal-not-success',
  ] as const)('passes a v5 step already settled as %s without a run census', async (outcome) => {
    const h = await fixture();
    h.step(outcome, { status: 'failed', outcome, consumed: true });
    const row = h.legacyRow(REMOTE_STEPS, outcome);
    expect(
      classifyLegacyDrainRow({
        sourceVersion: '0.31.0',
        category: REMOTE_STEPS,
        entry: row,
        now: OLD,
      }).classification,
    ).toBe('expired-unprogressable');
  });

  it.each([
    { outcome: 'deadline-expired', journalVersion: 4 },
    { outcome: 'advanced-without-proof', journalVersion: 5 },
  ])('blocks $outcome from v$journalVersion without evidence of expiry settlement', async ({
    outcome,
    journalVersion,
  }) => {
    const h = await fixture();
    h.step(outcome, { status: 'failed', outcome, consumed: true });
    const row = h.legacyRow(REMOTE_STEPS, outcome, journalVersion);
    expect(
      classifyLegacyDrainRow(input(REMOTE_STEPS, row)).classification,
    ).toBe('blocking');
  });

  it('blocks an expired step one millisecond before the margin', async () => {
    const h = await fixture();
    h.step('before-margin', { deadline: OLD + 1 });
    expect(
      classifyLegacyDrainRow(
        input(REMOTE_STEPS, h.legacyRow(REMOTE_STEPS, 'before-margin')),
      ).classification,
    ).toBe('blocking');
  });

  it.each([
    'pending',
    'result-retained',
  ] as const)('blocks an expired %s step whose run is live', async (status) => {
    const h = await fixture();
    h.step('live-step', { status, consumed: status === 'result-retained' });
    h.snapshot('live-step', 'suspended');
    const row = h.legacyRow(REMOTE_STEPS, 'live-step');
    expect(
      classifyLegacyDrainRow({
        ...input(REMOTE_STEPS, row),
        liveRuns: await h.readLiveRuns(),
      }).classification,
    ).toBe('blocking');
  });

  it('blocks a retained result whose detail identifies an agent step', async () => {
    const h = await fixture();
    h.step('late-result', { status: 'result-retained', consumed: true });
    const row = h.legacyRow(REMOTE_STEPS, 'late-result');
    expect(
      classifyLegacyDrainRow(
        input(REMOTE_STEPS, {
          ...row,
          detail: { ...row.detail, agent_id: 'agent', thread_id: 'thread' },
        }),
      ).classification,
    ).toBe('blocking');
  });

  it('blocks a settled-outcome step with an operation state', async () => {
    const h = await fixture();
    const notification = {
      id: 'e'.repeat(64),
      threadId: 'thread',
      source: 'remote-step',
      kind: 'result',
      summary: 'Remote work completed',
      createdAt: new Date(OLD - 40),
    };
    const projection = await projectNotificationOperation(notification);
    // Legacy resume settlement preserves the result and the admitted operation.
    h.sqlite
      .prepare(`INSERT INTO ${REMOTE_STEP_TABLE} (
        invocation_id, principal_json, start_token, deployment_id, table_prefix,
        workflow_id, agent_id, thread_id, resource_id, run_id, step_path,
        suspended_at, resume_count, request_json, deadline_at, status,
        permit_generation, permit_epoch, permit_revision, permit_expires_at,
        permit_consumed_at, permit_digest, result_json, result_digest,
        quiescence_digest, executor_quiescent_at, settled_at, settlement_outcome,
        target_kind, suspension_marker, write_revision, write_generation,
        operation_key, operation_id, notification_id, notification_request_json,
        notification_projection_version, notification_projection_json,
        notification_request_digest, operation_state, effect_admitted_at,
        receipt_recorded_at, resume_admitted_at)
      VALUES ('operation', '{"kind":"human","id":"operator","role":"operator"}',
        'generation', :deployment, :prefix, 'workflow', 'agent', 'thread',
        'resource', 'operation', '["step"]', :deadline - 100, -1, '{}',
        :deadline, 'failed', 1, 1, 1, :deadline, :deadline - 80,
        :permitDigest, '{}', :resultDigest, :quiescenceDigest, :deadline - 60,
        :deadline, 'deadline-expired', 'agent', :marker, 8, 9,
        :notificationId, 'operation-id', :notificationId, :requestJson,
        :projectionVersion, :projectionJson, :requestDigest, 'resume-admitted',
        :deadline - 30, :deadline - 20, :deadline - 10)`)
      .run({
        deployment: DEPLOYMENT,
        prefix: PREFIX,
        deadline: OLD,
        permitDigest: 'a'.repeat(64),
        resultDigest: 'b'.repeat(64),
        quiescenceDigest: 'c'.repeat(64),
        marker: REMOTE_STEP_MARKER,
        notificationId: notification.id,
        requestJson: JSON.stringify(notification),
        projectionVersion: projection.version,
        projectionJson: projection.requestJson,
        requestDigest: projection.requestDigest,
      });
    const row = h.legacyRow(REMOTE_STEPS, 'operation');
    expect(
      classifyLegacyDrainRow(input(REMOTE_STEPS, row)).classification,
    ).toBe('blocking');
  });

  it('blocks a recent unbound reservation', async () => {
    const h = await fixture();
    await h.reservation('recent', undefined, OLD + 1);
    expect(
      classifyLegacyDrainRow(
        input(START_RESERVATIONS, h.legacyRow(START_RESERVATIONS, 'recent')),
      ).classification,
    ).toBe('blocking');
  });

  it.each([
    'bound',
    'legacy',
  ] as const)('keeps a %s reservation for a live run in another prefix as work', async (binding) => {
    const h = await fixture();
    const key = 'live-reservation';
    const runId =
      binding === 'bound'
        ? await h.reservation(key, OTHER_PREFIX)
        : 'legacy-live-run';
    if (binding === 'legacy') {
      await h.reservation(key);
      h.sqlite
        .prepare(`DELETE FROM ${START_IDEMPOTENCY_TABLE} WHERE key = ?`)
        .run(key);
      h.legacyReservation(key, runId);
    }
    h.snapshot(runId, 'suspended', OTHER_PREFIX);
    expect(
      classifyLegacyDrainRow({
        ...input(START_RESERVATIONS, h.legacyRow(START_RESERVATIONS, key)),
        liveRuns: await h.readLiveRuns(),
      }).classification,
    ).toBe('blocking');
    const store = new StartIdempotencyStore(h.db, { now: () => NOW });
    await store.settleOrphanedBoundReservations({
      tablePrefix: PREFIX,
      olderThanMs: MARGIN,
      fence: h.fence,
      settleAbsentWorkflowRuns: true,
    });
    expect(await h.inventory().read(START_RESERVATIONS)).toMatchObject({
      entries: [{ key: [key], detail: { state: 'started' } }],
    });
  });

  it.each([
    REMOTE_STEPS,
    START_RESERVATIONS,
  ] as const)('blocks %s without complete census attestation', async (category) => {
    const h = await fixture();
    h.step('open');
    await h.reservation('open');
    const row = h.legacyRow(category, 'open');
    const withoutCensus = {
      sourceVersion: '0.31.0',
      category,
      entry: row,
      now: NOW,
    };
    expect(classifyLegacyDrainRow(withoutCensus).classification).toBe(
      'blocking',
    );
    for (const liveRuns of [
      { runIds: new Set<string>() },
      { ...completeCensus, coversEveryPrefix: false },
    ]) {
      expect(
        classifyLegacyDrainRow({
          ...withoutCensus,
          liveRuns,
        } as unknown as ClassifierInput).classification,
      ).toBe('blocking');
    }
  });

  it.each([
    { sourceVersion: '0.32.0' },
    { category: 'unknown' },
    { now: Number.NaN },
  ])('blocks an unsupported input %j', async (override) => {
    const h = await fixture();
    h.step('open');
    expect(
      classifyLegacyDrainRow({
        ...input(REMOTE_STEPS, h.legacyRow(REMOTE_STEPS, 'open')),
        ...override,
      }).classification,
    ).toBe('blocking');
  });

  it.each([
    'status',
    'deadline_at',
    'run_id',
  ])('blocks a remote step missing %s', async (field) => {
    const h = await fixture();
    h.step('open');
    const row = h.legacyRow(REMOTE_STEPS, 'open');
    const { [field]: _missing, ...detail } = row.detail;
    expect(
      classifyLegacyDrainRow(input(REMOTE_STEPS, { ...row, detail }))
        .classification,
    ).toBe('blocking');
  });

  it('blocks a reservation with a nonnumeric timestamp', async () => {
    const h = await fixture();
    await h.reservation('reservation');
    const row = h.legacyRow(START_RESERVATIONS, 'reservation');
    expect(
      classifyLegacyDrainRow(
        input(START_RESERVATIONS, {
          ...row,
          detail: { ...row.detail, updated_at: String(OLD) },
        }),
      ).classification,
    ).toBe('blocking');
  });
});

it('settles the rows passed by the legacy drain on the first maintenance pass after promotion', async () => {
  const h = await fixture();
  h.snapshot('pending', 'failed');
  h.snapshot('consumed', 'failed');
  h.snapshot('late-result', 'failed');
  h.step('pending');
  h.step('consumed', { status: 'dispatched', consumed: true });
  h.step('late-result', { status: 'result-retained', consumed: true });
  h.step('rollback-expired', {
    status: 'failed',
    outcome: 'deadline-expired',
    consumed: true,
  });
  h.step('rollback-terminal', {
    status: 'failed',
    outcome: 'terminal-not-success',
    consumed: true,
  });
  await h.reservation('unbound');
  const terminalRunId = await h.reservation('bound-terminal', PREFIX);
  h.snapshot(terminalRunId, 'success');
  await h.reservation('bound-absent', OTHER_PREFIX);
  h.legacyReservation('legacy-no-run', '');
  h.legacyReservation('legacy-absent', 'legacy-absent-run');
  h.legacyReservation('legacy-terminal', 'legacy-terminal-run', 'thread');
  h.snapshot('legacy-terminal-run', 'success', OTHER_PREFIX);

  await h.fence.transition({ expected: 'open', next: 'draining' });
  await h.fence.transition({ expected: 'draining', next: 'migration-locked' });
  const liveRuns = await h.readLiveRuns();
  for (const [category, keys] of [
    [
      REMOTE_STEPS,
      [
        'consumed',
        'late-result',
        'pending',
        'rollback-expired',
        'rollback-terminal',
      ],
    ],
    [
      START_RESERVATIONS,
      [
        'bound-absent',
        'bound-terminal',
        'legacy-absent',
        'legacy-no-run',
        'legacy-terminal',
        'unbound',
      ],
    ],
  ] as const) {
    expect(
      h
        .legacyRows(category)
        .map((row) =>
          classifyLegacyDrainRow({ ...input(category, row), liveRuns }),
        ),
    ).toMatchObject(
      keys.map((key) => ({
        key: [key],
        classification: 'expired-unprogressable',
      })),
    );
  }
  expect(
    await h.inventory().read('abandoned-start-reservations'),
  ).toMatchObject({
    class: 'informational',
    entries: [
      { key: ['legacy-no-run'], detail: { state: 'started' } },
      { key: ['unbound'], detail: { state: 'started' } },
    ],
  });

  const unused = () => {
    throw new Error('Unexpected Durable Object call');
  };
  const env: FlowsafeWorkerEnv = {
    DB: h.db as FlowsafeWorkerEnv['DB'],
    DEPLOYMENT_TENANT: DEPLOYMENT,
    DEPLOYMENT_IDENTITY_SECRET: 'test-deployment-identity-secret-0001',
    RUNNER: { idFromName: unused, get: unused },
    MAINTENANCE: { idFromName: unused, get: unused },
  };
  const worker = (storageTablePrefix: string) =>
    createFlowsafeWorker<FlowsafeWorkerEnv>({
      storageTablePrefix,
      workflows: [],
      systemPrincipalId: 'test-maintenance',
      buildVerifier: () => staticTokenVerifier(new Map()),
      maintenance: {
        sweepIntervalMs: 60_000,
        purgeIntervalMs: 60_000,
        remoteStepExpiryIntervalMs: 60_000,
      },
      remoteStepExpiryTick: () =>
        createRemoteStepExpirySweep({ journal: h.journal }),
    });
  const clock = vi.spyOn(Date, 'now').mockReturnValue(NOW);
  try {
    await h.fence.transition({ expected: 'migration-locked', next: 'open' });
    const primary = worker(PREFIX);
    await expect(
      primary.runMaintenanceDuty('remoteStepExpiry', env),
    ).resolves.toMatchObject({ ok: true });
    for (const runner of [primary, worker(OTHER_PREFIX)]) {
      await expect(
        runner.runMaintenanceDuty('purge', env, {
          advanceRetentionCursor: async () => undefined,
        }),
      ).resolves.toMatchObject({ ok: true });
    }
  } finally {
    clock.mockRestore();
  }

  expect(await h.inventory().read('expired-remote-steps')).toMatchObject({
    class: 'informational',
    entries: [
      {
        key: ['consumed'],
        detail: { status: 'failed', settlement_outcome: 'deadline-expired' },
      },
      {
        key: ['late-result'],
        detail: {
          status: 'failed',
          settlement_outcome: 'terminal-not-success',
        },
      },
      {
        key: ['pending'],
        detail: { status: 'failed', settlement_outcome: 'deadline-expired' },
      },
      {
        key: ['rollback-expired'],
        detail: { status: 'failed', settlement_outcome: 'deadline-expired' },
      },
      {
        key: ['rollback-terminal'],
        detail: {
          status: 'failed',
          settlement_outcome: 'terminal-not-success',
        },
      },
    ],
  });
  const store = new StartIdempotencyStore(h.db);
  for (const key of [
    'bound-absent',
    'bound-terminal',
    'legacy-absent',
    'legacy-no-run',
    'legacy-terminal',
    'unbound',
  ]) {
    await expect(store.read(key)).resolves.toMatchObject({ state: 'terminal' });
  }
  for (const prefix of [PREFIX, OTHER_PREFIX]) {
    expect(
      (await h.inventory(prefix).sweep()).filter(
        (page) => page.class === 'work' && page.entries.length > 0,
      ),
    ).toEqual([]);
  }
});
