// SPDX-License-Identifier: Apache-2.0

import { describe, expect, it, vi } from 'vitest';

import { openSqlite, sqliteUnitDatabase } from '../../test-support/sqlite.js';
import {
  type ApprovalActor,
  type ApprovalAuditEvent,
  type ApprovalRecord,
  ApprovalService,
  connectorGrantsForLeg,
  D1ApprovalStoreFactory,
  InMemoryApprovalStore,
  trustAutomationPrincipal,
} from '../approval-api/index.js';
import {
  SUSPENSION_ANSWERS_SCHEMA_PAYLOAD_KEY,
  SUSPENSION_DEADLINE_PAYLOAD_KEY,
  SUSPENSION_TIMER_PAYLOAD_KEY,
} from '../do-runner/constants.js';
import type { RunSummary } from '../do-runner/index.js';
// requestedConnectors is module-internal (not on the barrel): it is the
// primitive beneath queueApprovalForSuspension, tested here directly. The run
// object's hook body is internal too.
import {
  reconcileApprovalsForSummaryAndEndedSuspension,
  requestedConnectors,
} from './approval-bridge.js';
import {
  abandonApprovalsForRun,
  queueApprovalForSuspension,
  type ResumeRunFn,
  reconcileApprovalsForSummary,
  resumeRunWithRequeue,
} from './index.js';

const SYSTEM = 'sys';
// The direct-service calls below bypass the bridge, so they must vouch the way
// a host would; the bridge itself now mints from the id.
const SYSTEM_PRINCIPAL = trustAutomationPrincipal({
  kind: 'system',
  id: SYSTEM,
  purpose: 'test-reconcile',
});
const REVIEWER: ApprovalActor = {
  id: 'ray',
  role: 'reviewer',
};

const filingFailures = [
  {
    name: 'ordinary Error',
    create: () => new Error('store unavailable'),
    diagnostic: 'store unavailable',
  },
  {
    name: 'throwing message getter',
    create: () =>
      Object.defineProperty(new Error(), 'message', {
        get() {
          throw new Error('message getter failed');
        },
      }),
    diagnostic: 'unreadable error',
  },
  {
    name: 'BigInt message',
    create: () => Object.defineProperty(new Error(), 'message', { value: 1n }),
    diagnostic: '1',
  },
  {
    name: 'null-prototype rejection',
    create: () => Object.create(null),
    diagnostic: 'unreadable error',
  },
];

describe('abandonApprovalsForRun', () => {
  it('closes open approvals as stable system bookkeeping and a later decision cannot resume', async () => {
    const store = new InMemoryApprovalStore();
    const resumeRun = async () => {
      throw new Error('abandoned approval must never resume');
    };
    const events: ApprovalAuditEvent[] = [];
    const service = new ApprovalService({
      store,
      // In-memory store, no database to fence against: the opt-out is written down
      // rather than defaulted — see ExecutionFenceWiring.
      executionFence: 'none',
      resumeRun,
      audit: (event) => events.push(event),
    });
    const [approval] = await queueApprovalForSuspension(
      service,
      'product-launch',
      suspendedSummary('run-abandoned', 'gate', ['deploy'], 1234),
      'starter',
      SYSTEM,
    );
    if (!approval) throw new Error('approval missing');

    await expect(
      abandonApprovalsForRun(
        service,
        'product-launch',
        'run-abandoned',
        'cancelled',
        SYSTEM,
      ),
    ).resolves.toMatchObject([
      {
        id: approval.id,
        status: 'rejected',
        decision: 'reject',
        decidedBy: SYSTEM,
        comment: 'abandoned: run cancelled',
      },
    ]);
    await expect(
      service.decide(
        approval.id,
        { decision: 'approve' },
        { id: 'reviewer-2', role: 'reviewer' },
      ),
    ).rejects.toThrow(/cannot decide.*status 'rejected'/i);
    await expect(
      abandonApprovalsForRun(
        service,
        'product-launch',
        'run-abandoned',
        'cancelled',
        SYSTEM,
      ),
    ).resolves.toEqual([]);
    expect(
      events.filter((event) => event.action === 'approval.supersede'),
    ).toHaveLength(1);
  });

  it('makes a decision that interleaves after terminal intent lose its atomic D1 CAS', async () => {
    const sqlite = openSqlite();
    sqlite
      .prepare(
        `CREATE TABLE mastra_workflow_snapshot (
        workflow_name TEXT NOT NULL,
        run_id TEXT NOT NULL,
        snapshot TEXT NOT NULL
      )`,
      )
      .run();
    const store = new D1ApprovalStoreFactory(
      sqliteUnitDatabase(sqlite) as never,
      { workflowSnapshotTable: 'mastra_workflow_snapshot' },
    ).store();
    let transitionEntered!: () => void;
    let releaseTransition!: () => void;
    const entered = new Promise<void>((resolve) => {
      transitionEntered = resolve;
    });
    const blocked = new Promise<void>((resolve) => {
      releaseTransition = resolve;
    });
    const originalTransition = store.transition.bind(store);
    (store as { transition: typeof store.transition }).transition = async (
      ...args
    ) => {
      if (args[3]?.requireRunDecidable) {
        transitionEntered();
        await blocked;
      }
      return originalTransition(...args);
    };
    const service = new ApprovalService({
      store,
      executionFence: 'none',
      resumeRun: async () => {
        throw new Error('a fenced decision must never resume');
      },
    });
    const [approval] = await queueApprovalForSuspension(
      service,
      'product-launch',
      suspendedSummary('run-racing-terminate', 'gate', ['deploy'], 1234),
      'starter',
      SYSTEM,
    );
    if (!approval) throw new Error('approval missing');

    const deciding = service.decide(
      approval.id,
      { decision: 'approve' },
      REVIEWER,
    );
    await entered;
    sqlite
      .prepare(
        `INSERT INTO mastra_workflow_snapshot (workflow_name, run_id, snapshot)
       VALUES (?, ?, ?)`,
      )
      .run(
        'product-launch',
        'run-racing-terminate',
        JSON.stringify({
          status: 'suspended',
          requestContext: {
            'flowsafe.runLifecycle': {
              version: 1,
              revision: 2,
              transitionIntent: {
                status: 'cancelled',
                requestedAt: 1,
                replayPrincipals: [{ kind: 'human', id: 'starter' }],
              },
            },
          },
        }),
      );
    releaseTransition();

    await expect(deciding).rejects.toMatchObject({
      name: 'ApprovalConflictError',
    });
    await expect(store.get(approval.id)).resolves.toMatchObject({
      status: 'pending',
    });
    await abandonApprovalsForRun(
      service,
      'product-launch',
      'run-racing-terminate',
      'cancelled',
      SYSTEM,
    );
    await expect(store.get(approval.id)).resolves.toMatchObject({
      status: 'rejected',
      decision: 'reject',
      comment: 'abandoned: run cancelled',
    });
  });

  it('fails a human decision closed when its matching run snapshot is malformed', async () => {
    const sqlite = openSqlite();
    sqlite
      .prepare(
        `CREATE TABLE mastra_workflow_snapshot (
        workflow_name TEXT NOT NULL,
        run_id TEXT NOT NULL,
        snapshot TEXT NOT NULL
      )`,
      )
      .run();
    const store = new D1ApprovalStoreFactory(
      sqliteUnitDatabase(sqlite) as never,
      { workflowSnapshotTable: 'mastra_workflow_snapshot' },
    ).store();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const [approval] = await queueApprovalForSuspension(
      service,
      'product-launch',
      suspendedSummary('run-malformed-fence', 'gate', ['deploy'], 1234),
      'starter',
      SYSTEM,
    );
    if (!approval) throw new Error('approval missing');
    sqlite
      .prepare(
        `INSERT INTO mastra_workflow_snapshot (workflow_name, run_id, snapshot)
       VALUES (?, ?, ?)`,
      )
      .run('product-launch', 'run-malformed-fence', '{');

    await expect(
      service.decide(approval.id, { decision: 'approve' }, REVIEWER),
    ).rejects.toMatchObject({ name: 'ApprovalConflictError' });
    await expect(store.get(approval.id)).resolves.toMatchObject({
      status: 'pending',
    });
  });

  it('preserves plain approval decisions before the lazy workflow snapshot table exists', async () => {
    const sqlite = openSqlite();
    const store = new D1ApprovalStoreFactory(
      sqliteUnitDatabase(sqlite) as never,
      { workflowSnapshotTable: 'mastra_workflow_snapshot' },
    ).store();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const { record } = await service.createAsPrincipal(
      {
        workflowId: 'plain-queue',
        runId: 'plain-record',
        title: 'Plain decision',
        requestedBy: 'starter',
        requestedByKind: 'human',
      },
      SYSTEM_PRINCIPAL,
    );

    await expect(
      service.decide(record.id, { decision: 'approve' }, REVIEWER),
    ).resolves.toMatchObject({ record: { status: 'approved' } });
  });

  it('refuses an approval create whose atomic insert interleaves after terminal intent', async () => {
    const sqlite = openSqlite();
    sqlite
      .prepare(
        `CREATE TABLE mastra_workflow_snapshot (
        workflow_name TEXT NOT NULL,
        run_id TEXT NOT NULL,
        snapshot TEXT NOT NULL
      )`,
      )
      .run();
    const store = new D1ApprovalStoreFactory(
      sqliteUnitDatabase(sqlite) as never,
      { workflowSnapshotTable: 'mastra_workflow_snapshot' },
    ).store();
    let createEntered!: () => void;
    let releaseCreate!: () => void;
    const entered = new Promise<void>((resolve) => {
      createEntered = resolve;
    });
    const blocked = new Promise<void>((resolve) => {
      releaseCreate = resolve;
    });
    const originalCreate = store.create.bind(store);
    (store as { create: typeof store.create }).create = async (record) => {
      createEntered();
      await blocked;
      return originalCreate(record);
    };
    const service = new ApprovalService({ store, executionFence: 'none' });
    const filing = queueApprovalForSuspension(
      service,
      'product-launch',
      suspendedSummary('run-create-race', 'gate', ['deploy'], 1234),
      'starter',
      SYSTEM,
    );
    await entered;
    sqlite
      .prepare(
        `INSERT INTO mastra_workflow_snapshot (workflow_name, run_id, snapshot)
       VALUES (?, ?, ?)`,
      )
      .run(
        'product-launch',
        'run-create-race',
        JSON.stringify({
          status: 'suspended',
          requestContext: {
            'flowsafe.runLifecycle': {
              version: 1,
              revision: 2,
              transitionIntent: {
                status: 'cancelled',
                requestedAt: 1,
                replayPrincipals: [{ kind: 'human', id: 'starter' }],
              },
            },
          },
        }),
      );
    releaseCreate();

    await expect(filing).rejects.toThrow(/terminating or terminal/);
    await expect(
      store.list({ workflowId: 'product-launch', runId: 'run-create-race' }),
    ).resolves.toEqual([]);
  });
});

describe('requestedConnectors', () => {
  it.each([
    ['null', null, []],
    ['undefined', undefined, []],
    ['a number', 42, []],
    ['a string', 'connectors', []],
    ['an object without connectors', { reason: 'x' }, []],
    ['connectors as a non-array', { connectors: 'a' }, []],
    ['connectors with a non-string element', { connectors: ['a', 2] }, []],
    ['a valid connectors array', { connectors: ['a', 'b'] }, ['a', 'b']],
    // An AGENT gate declares no connectors array — the tool the
    // model called is derived from its (flat or nested) suspend shape.
    [
      'a FLAT agent gate',
      { type: 'approval', toolCallId: 'c', toolName: 'send-email' },
      ['send-email'],
    ],
    [
      'a NESTED agent gate',
      {
        type: 'approval',
        requireToolApproval: { toolCallId: 'c', toolName: 'send-email' },
      },
      ['send-email'],
    ],
    // Collision narrowing: a bare {type:'approval', toolName} without the
    // toolCallId a real agent gate carries mints nothing (fail closed).
    [
      'an agent shape missing toolCallId',
      { type: 'approval', toolName: 'send-email' },
      [],
    ],
    // A workflow gate with no complete agent identity uses its explicit array.
    [
      'an explicit connectors array beside a toolName',
      { type: 'approval', toolName: 'ignored', connectors: ['real'] },
      ['real'],
    ],
    // A complete agent identity wins over a co-present array, so an ambiguous
    // payload cannot widen exact tool-call authority to workflow suspension
    // scope.
    [
      'a complete agent identity beside an explicit connectors array',
      {
        type: 'approval',
        toolCallId: 'call-1',
        toolName: 'send-email',
        connectors: ['broader-workflow-connector'],
      },
      ['send-email'],
    ],
    // A non-'approval' suspend type is not an agent gate.
    [
      'a non-approval type with a toolName',
      { type: 'suspension', toolName: 'x' },
      [],
    ],
  ])('returns %s -> the right list', (_label, payload, expected) => {
    expect(requestedConnectors(payload)).toEqual(expected);
  });
});

function suspendedSummary(
  runId: string,
  stepId: string,
  connectors: string[],
  suspendedAt: number,
  resumeCount?: number,
  requestedBy: string | null = 'starter',
): RunSummary {
  return {
    runId,
    status: 'suspended',
    suspended: [[stepId]],
    suspendPayload: { [stepId]: { reason: `gate ${stepId}`, connectors } },
    suspendedAt: { [stepId]: suspendedAt },
    ...(requestedBy === null ? {} : { requestedBy }),
    ...(resumeCount !== undefined
      ? { resumeCount: { [stepId]: resumeCount } }
      : {}),
  };
}

describe('queueApprovalForSuspension', () => {
  it('files the schema from the suspended step payload', async () => {
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const summary = suspendedSummary('run-answer-schema', 'gate', [], 1234);
    summary.suspendPayload = {
      gate: {
        [SUSPENSION_ANSWERS_SCHEMA_PAYLOAD_KEY]: {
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
      },
    };

    const [record] = await queueApprovalForSuspension(
      service,
      'wf',
      summary,
      'starter',
      SYSTEM,
    );

    expect(record).toMatchObject({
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
    });
  });

  it('files an approval without an invalid schema and audits the validation error', async () => {
    const store = new InMemoryApprovalStore();
    const events: ApprovalAuditEvent[] = [];
    const service = new ApprovalService({
      store,
      executionFence: 'none',
      audit: (event) => events.push(event),
    });
    const summary = suspendedSummary(
      'run-invalid-answer-schema',
      'gate',
      [],
      1234,
    );
    summary.suspendPayload = {
      gate: {
        [SUSPENSION_ANSWERS_SCHEMA_PAYLOAD_KEY]: { version: 2, fields: [] },
      },
    };

    const [record] = await queueApprovalForSuspension(
      service,
      'wf',
      summary,
      'starter',
      SYSTEM,
    );

    expect(record).toMatchObject({ status: 'pending' });
    expect(record).not.toHaveProperty('answersSchema');
    expect(events).toContainEqual(
      expect.objectContaining({
        action: 'approval.create',
        resource: `approval:${record?.id}`,
        decision: 'error',
        reason: 'invalid answers schema',
      }),
    );
  });

  it.each(
    filingFailures,
  )('files sibling gates after a failure with $name', async ({
    create,
    diagnostic,
  }) => {
    const store = new InMemoryApprovalStore();
    const originalCreate = store.create.bind(store);
    store.create = async (record) => {
      if (record.stepPath?.[0] === 'gateA') throw create();
      return originalCreate(record);
    };
    const service = new ApprovalService({ store, executionFence: 'none' });
    const summary: RunSummary = {
      runId: 'acme_run-partial',
      status: 'suspended',
      suspended: [['gateA'], ['gateB']],
      suspendedAt: { gateA: 111, gateB: 222 },
    };

    await expect(
      queueApprovalForSuspension(service, 'wf', summary, 'starter', SYSTEM),
    ).rejects.toThrow(`gateA: ${diagnostic}`);

    const open = await store.list({ status: 'pending' });
    expect(open.map(({ stepPath }) => stepPath)).toEqual([['gateB']]);
  });

  it('persists tool-call scope when an agent payload also carries connectors', async () => {
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const summary: RunSummary = {
      runId: 'acme_agent-ambiguous',
      status: 'suspended',
      suspended: [['tool-call']],
      suspendPayload: {
        'tool-call': {
          type: 'approval',
          toolCallId: 'call-1',
          toolName: 'send-email',
          connectors: ['broader-workflow-connector'],
        },
      },
      suspendedAt: { 'tool-call': 1717 },
      resumeCount: { 'tool-call': 1 },
    };

    const [record] = await queueApprovalForSuspension(
      service,
      'durable-agentic-loop',
      summary,
      'starter',
      SYSTEM,
    );

    expect(record).toMatchObject({
      connectors: ['send-email'],
      grantScope: 'tool-call',
      toolCallId: 'call-1',
    });
  });

  it('captures the suspended step, its (suspendedAt, resumeCount) pair, and connectors', async () => {
    // #given — a run suspended at gate2 on its second suspension
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const summary = suspendedSummary(
      'acme_run-1',
      'gate2',
      ['deploy-conn'],
      1717,
      2,
    );

    // #when — the bridge queues the approval
    const records = await queueApprovalForSuspension(
      service,
      'product-launch',
      summary,
      'reviewer-of-gate1',
      SYSTEM,
      {
        kind: 'thread',
        threadId: 'acme_thread',
        resourceId: 'acme_resource',
      },
    );

    // #then — the binding fingerprint is copied verbatim from the summary
    expect(records).toHaveLength(1);
    expect(records[0]).toMatchObject({
      workflowId: 'product-launch',
      runId: 'acme_run-1',
      stepPath: ['gate2'],
      suspendedAt: 1717,
      resumeCount: 2,
      connectors: ['deploy-conn'],
      requestedBy: 'reviewer-of-gate1',
      resumeTarget: {
        kind: 'thread',
        threadId: 'acme_thread',
        resourceId: 'acme_resource',
      },
      status: 'pending',
    });
  });

  it('files one record PER suspended path when parallel branches suspend together', async () => {
    // #given — a .parallel() run suspended at TWO gates in one summary
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const summary: RunSummary = {
      runId: 'acme_run-parallel',
      status: 'suspended',
      suspended: [['gateA'], ['gateB']],
      suspendPayload: {
        gateA: { reason: 'gate A', connectors: ['conn-a'] },
        gateB: { reason: 'gate B', connectors: ['conn-b'] },
      },
      suspendedAt: { gateA: 111, gateB: 222 },
    };

    // #when — the bridge queues the suspension
    const records = await queueApprovalForSuspension(
      service,
      'parallel-gates',
      summary,
      'starter',
      SYSTEM,
    );

    // #then — BOTH gates reach the queue, each bound to its own suspension
    // and carrying its own connectors. A gate that never files can never be
    // decided: its connector would deny on every resume with nothing telling
    // a reviewer why the run is stuck.
    expect(records).toHaveLength(2);
    expect(records.map((record) => record.stepPath)).toEqual([
      ['gateA'],
      ['gateB'],
    ]);
    expect(records[0]).toMatchObject({
      suspendedAt: 111,
      connectors: ['conn-a'],
    });
    expect(records[1]).toMatchObject({
      suspendedAt: 222,
      connectors: ['conn-b'],
    });
    expect(await store.list({ status: 'pending' })).toHaveLength(2);
  });

  it('isolates a failing gate filing: siblings still file and the error aggregates', async () => {
    // #given — a store that rejects gateA's record but accepts gateB's (a
    // transient D1 hiccup mid-loop). The run is already suspended by now and
    // a POST /runs retry mints a FRESH runId, so abandoning the loop on the
    // first failure would strand gateB with no record and no retry path.
    const store = new InMemoryApprovalStore();
    const originalCreate = store.create.bind(store);
    (store as { create: typeof store.create }).create = async (record) => {
      if (record.stepPath?.[0] === 'gateA') throw new Error('d1 hiccup');
      return originalCreate(record);
    };
    const service = new ApprovalService({ store, executionFence: 'none' });
    const summary: RunSummary = {
      runId: 'acme_run-partial',
      status: 'suspended',
      suspended: [['gateA'], ['gateB']],
      suspendPayload: {
        gateA: { reason: 'gate A', connectors: ['conn-a'] },
        gateB: { reason: 'gate B', connectors: ['conn-b'] },
      },
      suspendedAt: { gateA: 111, gateB: 222 },
    };

    // #when / #then — the failure still surfaces, aggregated...
    await expect(
      queueApprovalForSuspension(
        service,
        'parallel-gates',
        summary,
        'starter',
        SYSTEM,
      ),
    ).rejects.toThrow(/1 of 2 gate filing\(s\) failed/);

    // ...but gateB's filing landed rather than being abandoned
    const open = await store.list({ status: 'pending' });
    expect(open).toHaveLength(1);
    expect(open[0]?.stepPath).toEqual(['gateB']);
  });

  it.each([
    {
      listed: 'the run object lists the timer step',
      suspensionTimers: ['wait'] as unknown,
      filed: [['gate']],
    },
    {
      listed: 'the payload marks a timer the run object does not list',
      suspensionTimers: undefined,
      filed: [['gate'], ['wait']],
    },
    {
      listed: 'the list is not an array',
      suspensionTimers: 'wait' as unknown,
      filed: [['gate'], ['wait']],
    },
  ])('files only what no alarm resumes when $listed', async ({
    suspensionTimers,
    filed,
  }) => {
    // #given — a timer and an ordinary gate suspended together
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const summary = {
      runId: 'acme_run-timer',
      status: 'suspended',
      suspended: [['wait'], ['gate']],
      suspendPayload: {
        wait: {
          [SUSPENSION_TIMER_PAYLOAD_KEY]: true,
          [SUSPENSION_DEADLINE_PAYLOAD_KEY]: 900_000,
        },
        gate: { reason: 'approve' },
      },
      suspendedAt: { wait: 111, gate: 222 },
      ...(suspensionTimers === undefined ? {} : { suspensionTimers }),
    } as RunSummary;

    // #when
    await queueApprovalForSuspension(service, 'wf', summary, 'starter', SYSTEM);

    // #then
    const open = await store.list({ status: 'pending' });
    expect(open.map(({ stepPath }) => stepPath).sort()).toEqual(filed);
  });

  it('files only the approval gate alongside run-object-owned suspensions', async () => {
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const summary: RunSummary = {
      runId: 'run-1',
      status: 'suspended',
      suspended: [['ask'], ['parallel', 'collect'], ['sleep'], ['gate']],
      suspensionKinds: {
        ask: 'question',
        'parallel.collect': 'children',
        sleep: 'timer',
      },
    };

    await queueApprovalForSuspension(service, 'wf', summary, 'starter', SYSTEM);

    const open = await store.list({ status: 'pending' });
    expect(open.map(({ stepPath }) => stepPath)).toEqual([['gate']]);
  });
});

describe('resumeRunWithRequeue', () => {
  it.each(
    filingFailures,
  )('audits a service lookup failure with $name and preserves the original rejection', async ({
    create,
    diagnostic,
  }) => {
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const { record } = await service.createAsPrincipal(
      {
        workflowId: 'wf',
        runId: 'acme_run-lookup',
        title: 'approval',
        requestedBy: 'starter',
        requestedByKind: 'human',
      },
      SYSTEM_PRINCIPAL,
    );
    const decided = await service.decide(
      record.id,
      { decision: 'approve' },
      REVIEWER,
    );
    const original = create();
    const events: ApprovalAuditEvent[] = [];
    const base: ResumeRunFn = async () =>
      suspendedSummary(record.runId, 'gate2', ['c'], 9);
    const wrapped = resumeRunWithRequeue(
      base,
      () => {
        throw original;
      },
      SYSTEM,
      (event) => {
        events.push(event);
      },
    );

    await expect(wrapped(decided.record, 'approve')).rejects.toBe(original);
    expect(events).toEqual([
      expect.objectContaining({
        action: 'approval.requeue',
        decision: 'error',
        reason: diagnostic,
        resource: `approval:${record.id}`,
      }),
    ]);
  });

  it('re-queues the next gate attributed to the decider (SoD across gates)', async () => {
    // #given — a service whose base resume re-suspends the run at a 2nd gate
    const store = new InMemoryApprovalStore();
    const base: ResumeRunFn = async () =>
      suspendedSummary(
        'acme_run-1',
        'confirmRollout',
        ['deploy-conn'],
        2020,
        1,
        null,
      );
    // service forward-references itself in the resumeRun closure (invoked only
    // on a later decision); the same const-with-deferred-ref shape worker.ts uses.
    const service: ApprovalService = new ApprovalService({
      store,
      executionFence: 'none',
      resumeRun: resumeRunWithRequeue(base, () => service, SYSTEM),
    });

    // a first-gate approval, requested by someone OTHER than the reviewer
    const { record: gate1 } = await service.createAsPrincipal(
      {
        workflowId: 'product-launch',
        runId: 'acme_run-1',
        stepPath: ['approveLaunch'],
        suspendedAt: 1000,
        title: 'Approve launch',
        connectors: ['deploy-conn'],
        requestedBy: 'starter',
        requestedByKind: 'human',
      },
      SYSTEM_PRINCIPAL,
      {
        kind: 'thread',
        threadId: 'acme_thread',
        resourceId: 'acme_resource',
      },
    );

    // #when — the reviewer approves gate1; resume re-suspends at gate2
    await service.decide(gate1.id, { decision: 'approve' }, REVIEWER);

    // #then — a second approval exists, attributed to the gate1 decider, bound
    // to the new suspension. The decider therefore cannot decide it themselves.
    const open = await store.list({ status: 'pending' });
    expect(open).toHaveLength(1);
    expect(open[0]).toMatchObject({
      stepPath: ['confirmRollout'],
      suspendedAt: 2020,
      resumeCount: 1,
      requestedBy: REVIEWER.id,
      resumeTarget: {
        kind: 'thread',
        threadId: 'acme_thread',
        resourceId: 'acme_resource',
      },
    });
  });

  it('blocks the on-behalf requester and prior decider at the next gate', async () => {
    const store = new InMemoryApprovalStore();
    const runId = 'run-on-behalf';
    const runRequester = { id: 'human-1', kind: 'human' } as const;
    const base: ResumeRunFn = async (record) =>
      record.stepPath?.[0] === 'gate-A'
        ? {
            ...suspendedSummary(runId, 'gate-B', [], 2000, 1, REVIEWER.id),
            requestedByKind: 'human',
            runRequester,
          }
        : { runId, status: 'success' };
    const service: ApprovalService = new ApprovalService({
      store,
      executionFence: 'none',
      resumeRun: resumeRunWithRequeue(base, () => service, SYSTEM),
    });
    const [gateA] = await queueApprovalForSuspension(
      service,
      'wf',
      { ...suspendedSummary(runId, 'gate-A', [], 1000), runRequester },
      'starter',
      SYSTEM,
    );
    if (!gateA) throw new Error('first gate approval missing');
    await service.decide(gateA.id, { decision: 'approve' }, REVIEWER);

    const [gateB] = await store.list({ runId, status: 'pending' });
    if (!gateB) throw new Error('second gate approval missing');
    expect(gateB).toMatchObject({
      stepPath: ['gate-B'],
      requestedBy: REVIEWER.id,
      requestedByKind: 'human',
      onBehalfOf: 'human-1',
    });
    const decide = (actor: ApprovalActor) =>
      service.decide(gateB.id, { decision: 'approve' }, actor);
    await expect(decide({ id: 'human-1', role: 'reviewer' })).rejects.toThrow(
      /separation of duties/,
    );
    await expect(decide(REVIEWER)).rejects.toThrow(/separation of duties/);
    await expect(
      decide({ id: 'reviewer-3', role: 'reviewer' }),
    ).resolves.toMatchObject({
      record: { status: 'approved', decidedBy: 'reviewer-3' },
    });
  });

  it('does not re-queue when the resumed run reaches a terminal status', async () => {
    // #given — a base resume that completes the run
    const store = new InMemoryApprovalStore();
    const base: ResumeRunFn = async () => ({
      runId: 'acme_run-2',
      status: 'success',
      result: { done: true },
    });
    const service: ApprovalService = new ApprovalService({
      store,
      executionFence: 'none',
      resumeRun: resumeRunWithRequeue(base, () => service, SYSTEM),
    });
    const { record } = await service.createAsPrincipal(
      {
        workflowId: 'gtm-outbound',
        runId: 'acme_run-2',
        stepPath: ['reviewAndApprove'],
        suspendedAt: 5,
        title: 'Approve',
        connectors: ['outreach-email'],
        requestedBy: 'starter',
        requestedByKind: 'human',
      },
      SYSTEM_PRINCIPAL,
    );

    // #when — the reviewer approves and the run finishes
    await service.decide(record.id, { decision: 'approve' }, REVIEWER);

    // #then — no new pending approval was queued
    expect(await store.list({ status: 'pending' })).toHaveLength(0);
  });

  it('keeps the original agent principal across a reviewer-driven re-suspension', async () => {
    const store = new InMemoryApprovalStore();
    const base: ResumeRunFn = async () =>
      suspendedSummary('acme_run-agent', 'gate2', ['connector'], 2020, 1, null);
    const service: ApprovalService = new ApprovalService({
      store,
      executionFence: 'none',
      resumeRun: resumeRunWithRequeue(base, () => service, SYSTEM),
    });
    const { record } = await service.createAsPrincipal(
      {
        workflowId: 'durable-agentic-loop',
        runId: 'acme_run-agent',
        stepPath: ['gate1'],
        suspendedAt: 1010,
        title: 'Approve agent action',
        connectors: ['connector'],
        requestedBy: 'starter',
        requestedByKind: 'human',
      },
      SYSTEM_PRINCIPAL,
      {
        kind: 'agent-thread',
        agentId: 'writer',
        threadId: 'acme_thread',
        resourceId: 'acme_resource',
        principal: {
          kind: 'human',
          id: 'starter',
          role: 'operator',
        },
      },
    );

    await service.decide(record.id, { decision: 'approve' }, REVIEWER);

    const open = await store.list({ status: 'pending' });
    expect(open).toHaveLength(1);
    expect(open[0]).toMatchObject({
      stepPath: ['gate2'],
      requestedBy: 'ray',
      resumeTarget: {
        kind: 'agent-thread',
        principal: {
          kind: 'human',
          id: 'starter',
          role: 'operator',
        },
      },
    });
  });

  it('fails closed: refuses to re-queue a suspension with no decider', async () => {
    // #given — the wrapper invoked directly with a record lacking decidedBy
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const base: ResumeRunFn = async () =>
      suspendedSummary('acme_run-3', 'gate2', ['c'], 9, undefined, null);
    const wrapped = resumeRunWithRequeue(base, () => service, SYSTEM);
    const record = { workflowId: 'wf', runId: 'acme_run-3' } as ApprovalRecord;

    // #when / #then — re-queue without a requester is a hard error, not a
    // silent fall back to the system id
    await expect(wrapped(record, 'approve')).rejects.toThrow(/decidedBy unset/);
    expect(await store.list({ status: 'pending' })).toHaveLength(0);
  });

  it('still emits the re-queue event, unattributed, when minting its own principal fails', async () => {
    // #given — a blank systemPrincipalId: the vouch itself throws, which is the
    // SAME input class that makes the re-queue throw. The event names the
    // suspended step paths and is the only signal an operator gets, so it must
    // not die of the cause it is reporting. There is no identity to derive, so
    // it is attributed to nobody rather than to a fabricated actor.
    const store = new InMemoryApprovalStore();
    const events: ApprovalAuditEvent[] = [];
    const audit = (event: ApprovalAuditEvent) => events.push(event);
    const base: ResumeRunFn = async () =>
      suspendedSummary('acme_run-9', 'gate2', ['deploy-conn'], 3030, 1, null);
    const service: ApprovalService = new ApprovalService({
      store,
      executionFence: 'none',
      audit,
      resumeRun: resumeRunWithRequeue(base, () => service, '', audit),
    });
    const { record: gate1 } = await service.createAsPrincipal(
      {
        workflowId: 'product-launch',
        runId: 'acme_run-9',
        stepPath: ['approveLaunch'],
        suspendedAt: 1000,
        title: 'Approve launch',
        connectors: ['deploy-conn'],
        requestedBy: 'starter',
        requestedByKind: 'human',
      },
      SYSTEM_PRINCIPAL,
    );

    // #when
    const decided = await service.decide(
      gate1.id,
      { decision: 'approve' },
      REVIEWER,
    );

    // #then — the resume is reported failed, not swallowed
    expect(decided.resume).toMatchObject({ attempted: true, ok: false });

    // #then — the event still fires with the mint error, no actor and no
    // provenance
    const requeue = events.filter(
      (event) => event.action === 'approval.requeue',
    );
    expect(requeue).toHaveLength(1);
    expect(requeue[0]).toMatchObject({
      decision: 'error',
      reason: expect.stringMatching(/only a valid automated principal/),
      actor: null,
      detail: { runId: 'acme_run-9', suspended: [['gate2']] },
    });
    expect(requeue[0]?.detail).not.toHaveProperty('principalKind');
  });

  it('emits an audit event and reports resume.ok=false when the post-resume re-queue throws', async () => {
    // #given — deciding gate1 durably resumes to a re-suspended gate2, but
    // the store rejects gate2's filing (a transient D1 failure) — the base
    // resume has already landed by the time this fires
    const store = new InMemoryApprovalStore();
    const originalCreate = store.create.bind(store);
    (store as { create: typeof store.create }).create = async (record) => {
      if (record.stepPath?.[0] === 'gate2') throw new Error('d1 hiccup');
      return originalCreate(record);
    };
    const events: ApprovalAuditEvent[] = [];
    const audit = (event: ApprovalAuditEvent) => events.push(event);
    const base: ResumeRunFn = async () =>
      suspendedSummary('acme_run-4', 'gate2', ['deploy-conn'], 3030, 1, null);
    const service: ApprovalService = new ApprovalService({
      store,
      executionFence: 'none',
      audit,
      resumeRun: resumeRunWithRequeue(base, () => service, SYSTEM, audit),
    });
    const { record: gate1 } = await service.createAsPrincipal(
      {
        workflowId: 'product-launch',
        runId: 'acme_run-4',
        stepPath: ['approveLaunch'],
        suspendedAt: 1000,
        title: 'Approve launch',
        connectors: ['deploy-conn'],
        requestedBy: 'starter',
        requestedByKind: 'human',
      },
      SYSTEM_PRINCIPAL,
    );

    // #when — the reviewer approves gate1; the base resume durably advances
    // the run, then filing gate2's approval fails
    const decided = await service.decide(
      gate1.id,
      { decision: 'approve' },
      REVIEWER,
    );

    // #then — the decision is durable regardless, but its resume is reported
    // failed rather than silently swallowed
    expect(decided.resume).toMatchObject({ attempted: true, ok: false });

    // #then — an explicit audit event flags the wedge: the run is now
    // suspended at gate2 with no approval record and no other signal
    const requeueEvents = events.filter(
      (event) => event.action === 'approval.requeue',
    );
    expect(requeueEvents).toHaveLength(1);
    expect(requeueEvents[0]).toMatchObject({
      decision: 'error',
      reason: expect.stringMatching(/gate filing\(s\) failed/),
      resource: `approval:${gate1.id}`,
      // The event is emitted by automation, so it is attributed to the
      // platform's own bookkeeping principal — a derived least-privileged role
      // and full provenance, never a hand-shaped viewer actor.
      actor: { id: SYSTEM, role: 'viewer' },
      detail: {
        workflowId: 'product-launch',
        runId: 'acme_run-4',
        suspended: [['gate2']],
        principalKind: 'system',
        principalId: SYSTEM,
        purpose: 'approval-suspension-reconcile',
      },
    });
  });
});

describe('reconcileApprovalsForSummary', () => {
  it('refuses to file a suspension with missing requester provenance', async () => {
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const summary = suspendedSummary(
      'acme_run-missing-requester',
      'gate1',
      ['deploy-conn'],
      999,
      undefined,
      null,
    );

    await expect(
      reconcileApprovalsForSummary(service, 'product-launch', summary, SYSTEM),
    ).rejects.toThrow('no durable requester provenance');
    expect(await store.list({})).toEqual([]);
  });

  it('files a fresh approval for a suspended step with no matching record at all', async () => {
    // #given — a run reported suspended, nothing ever queued for it (the
    // approval reconciliation wedge: the original filing never landed)
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const summary = suspendedSummary(
      'acme_run-5',
      'gate1',
      ['deploy-conn'],
      1000,
    );

    // #when
    const filed = await reconcileApprovalsForSummary(
      service,
      'product-launch',
      summary,
      SYSTEM,
    );

    // #then
    expect(filed).toHaveLength(1);
    expect(filed[0]).toMatchObject({
      stepPath: ['gate1'],
      suspendedAt: 1000,
      connectors: ['deploy-conn'],
      status: 'pending',
    });
    expect(await store.list({ status: 'pending' })).toHaveLength(1);
  });

  it('preserves the durable execution requester on every reconciled record', async () => {
    // #given — two gates suspended together, neither ever queued
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const summary: RunSummary = {
      runId: 'acme_run-parallel-2',
      status: 'suspended',
      suspended: [['gateA'], ['gateB']],
      suspendPayload: {
        gateA: { reason: 'gate A', connectors: ['conn-a'] },
        gateB: { reason: 'gate B', connectors: ['conn-b'] },
      },
      suspendedAt: { gateA: 111, gateB: 222 },
      requestedBy: 'schedule-fire',
      requestedByKind: 'system',
    };

    // #when
    const filed = await reconcileApprovalsForSummary(
      service,
      'parallel-gates',
      summary,
      SYSTEM,
    );

    // #then — reconciliation never invents the bookkeeping principal as the
    // execution requester.
    expect(filed).toHaveLength(2);
    expect(
      filed.every(
        (record) =>
          record.requestedBy === 'schedule-fire' &&
          record.requestedByKind === 'system',
      ),
    ).toBe(true);
  });

  it('uses an explicitly recovered agent principal for reconcile attribution', async () => {
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const summary = suspendedSummary(
      'acme_agent-reconcile',
      'gate',
      ['connector'],
      333,
    );

    const filed = await reconcileApprovalsForSummary(
      service,
      'durable-agentic-loop',
      summary,
      SYSTEM,
      {
        kind: 'agent-thread',
        agentId: 'writer',
        threadId: 'acme_thread',
        resourceId: 'acme_resource',
        principal: {
          kind: 'human',
          id: 'starter',
          role: 'operator',
        },
      },
      'starter',
    );

    expect(filed).toHaveLength(1);
    expect(filed[0]).toMatchObject({
      requestedBy: 'starter',
      resumeTarget: {
        kind: 'agent-thread',
        principal: { id: 'starter' },
      },
    });
  });

  it('does not file when a PENDING record already matches the current fingerprint', async () => {
    // #given — the normal path already queued gate1's approval
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const summary = suspendedSummary(
      'acme_run-6',
      'gate1',
      ['deploy-conn'],
      2000,
    );
    await queueApprovalForSuspension(
      service,
      'product-launch',
      summary,
      'starter',
      SYSTEM,
    );

    // #when — a status() poll reconciles the same still-suspended run
    const filed = await reconcileApprovalsForSummary(
      service,
      'product-launch',
      summary,
      SYSTEM,
    );

    // #then — nothing new queued; the existing pending record is untouched
    expect(filed).toHaveLength(0);
    expect(await store.list({ status: 'pending' })).toHaveLength(1);
  });

  it('does not file when a DECIDED record matches the current fingerprint (decide -> resume in-flight window)', async () => {
    // #given — gate1 was decided, but this summary still reports the run
    // suspended at the exact fingerprint the decision targeted — the window
    // between decide() landing and its resume completing
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const summary = suspendedSummary(
      'acme_run-7',
      'gate1',
      ['deploy-conn'],
      3000,
    );
    const [queued] = await queueApprovalForSuspension(
      service,
      'product-launch',
      summary,
      'starter',
      SYSTEM,
    );
    await service.decide(queued?.id ?? '', { decision: 'approve' }, REVIEWER);

    // #when
    const filed = await reconcileApprovalsForSummary(
      service,
      'product-launch',
      summary,
      SYSTEM,
    );

    // #then — no second record for the same suspension; re-filing here would
    // double-file a gate that is correctly waiting on its own resume
    expect(filed).toHaveLength(0);
    expect(
      await store.list({ workflowId: 'product-launch', runId: 'acme_run-7' }),
    ).toHaveLength(1);
  });

  it('files when the only existing record carries a PREVIOUS fingerprint (post-resume re-suspension)', async () => {
    // #given — gate1's first suspension was queued and decided...
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const firstSuspension = suspendedSummary(
      'acme_run-8',
      'gate1',
      ['deploy-conn'],
      4000,
    );
    const [queued] = await queueApprovalForSuspension(
      service,
      'product-launch',
      firstSuspension,
      'starter',
      SYSTEM,
    );
    await service.decide(queued?.id ?? '', { decision: 'approve' }, REVIEWER);
    // ...then the SAME step id suspended again with a NEW fingerprint
    // (suspendedAt advanced, resumeCount incremented) — the only record on
    // file is the decided one, still bound to the FIRST suspension
    const reSuspension = suspendedSummary(
      'acme_run-8',
      'gate1',
      ['deploy-conn'],
      5000,
      1,
    );

    // #when
    const filed = await reconcileApprovalsForSummary(
      service,
      'product-launch',
      reSuspension,
      SYSTEM,
    );

    // #then — the stale fingerprint does not suppress the new suspension
    expect(filed).toHaveLength(1);
    expect(filed[0]).toMatchObject({
      stepPath: ['gate1'],
      suspendedAt: 5000,
      resumeCount: 1,
      requestedBy: 'starter',
    });
  });

  it('heals a stale OPEN record in one reconcile pass; a second reconcile is a no-op (QA loop regression)', async () => {
    // #given — the QA probe: a stale open record survives 5 reconcile rounds
    // with no fingerprint healing and the same record id returned each time
    // (produced e.g. by the raw grant-free resume route re-suspending the
    // step while the old request still sits open)
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const staleSuspension = suspendedSummary(
      'acme_run-11',
      'gate1',
      ['deploy-conn'],
      10000,
    );
    const [stale] = await queueApprovalForSuspension(
      service,
      'product-launch',
      staleSuspension,
      'starter',
      SYSTEM,
    );
    const current = suspendedSummary(
      'acme_run-11',
      'gate1',
      ['deploy-conn'],
      11000,
      1,
    );

    // #when — first reconcile: supersedes the stale record and heals the
    // fingerprint in one pass
    const firstRound = await reconcileApprovalsForSummary(
      service,
      'product-launch',
      current,
      SYSTEM,
    );

    // #then — exactly one fresh record, bound to the CURRENT fingerprint
    expect(firstRound).toHaveLength(1);
    const freshId = firstRound[0]?.id;
    expect(freshId).not.toBe(stale?.id);

    // #when — four more reconcile rounds against the same still-suspended
    // summary (mirrors the QA probe's 5 rounds)
    for (let round = 0; round < 4; round += 1) {
      const again = await reconcileApprovalsForSummary(
        service,
        'product-launch',
        current,
        SYSTEM,
      );
      expect(again).toHaveLength(0);
    }

    // #then — the SAME fresh record the whole time; the stale one stayed
    // superseded, never re-touched
    const open = await store.list({ status: 'pending' });
    expect(open).toHaveLength(1);
    expect(open[0]?.id).toBe(freshId);
    expect((await store.get(stale?.id ?? ''))?.status).toBe('rejected');
  });

  it('supersedes a stale OPEN record — terminal, system decidedBy, audited — before filing fresh', async () => {
    // #given — a stale pending record for gate1, and audit wired
    const store = new InMemoryApprovalStore();
    const events: ApprovalAuditEvent[] = [];
    const audit = (event: ApprovalAuditEvent) => events.push(event);
    const service = new ApprovalService({
      store,
      audit,
      executionFence: 'none',
    });
    const staleSuspension = suspendedSummary(
      'acme_run-10',
      'gate1',
      ['deploy-conn'],
      8000,
    );
    const [stale] = await queueApprovalForSuspension(
      service,
      'product-launch',
      staleSuspension,
      'starter',
      SYSTEM,
    );
    const reSuspension = suspendedSummary(
      'acme_run-10',
      'gate1',
      ['deploy-conn'],
      9000,
      1,
    );

    // #when — a status() poll reconciles the run at its NEW suspension
    const filed = await reconcileApprovalsForSummary(
      service,
      'product-launch',
      reSuspension,
      SYSTEM,
    );

    // #then — a fresh record was filed, bound to the CURRENT fingerprint...
    expect(filed).toHaveLength(1);
    expect(filed[0]).toMatchObject({ suspendedAt: 9000, resumeCount: 1 });

    // ...and the stale one is terminal, attributed to the system principal —
    // never a human decision, never touching the run
    const supersededRecord = await store.get(stale?.id ?? '');
    expect(supersededRecord).toMatchObject({
      status: 'rejected',
      decidedBy: SYSTEM,
      decision: 'reject',
    });
    expect(supersededRecord?.comment).toMatch(/stale suspension fingerprint/);

    const supersedeEvents = events.filter(
      (event) => event.action === 'approval.supersede',
    );
    expect(supersedeEvents).toHaveLength(1);
    expect(supersedeEvents[0]).toMatchObject({
      decision: 'allowed',
      resource: `approval:${stale?.id}`,
    });
  });

  it.each([
    { label: 'legacy timer', fields: { suspensionTimers: ['gate1'] } },
    {
      label: 'question',
      fields: { suspensionKinds: { gate1: 'question' as const } },
    },
    {
      label: 'children',
      fields: { suspensionKinds: { gate1: 'children' as const } },
    },
  ])('supersedes a stale open approval when the same step changes to $label', async ({
    fields,
  }) => {
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const [stale] = await queueApprovalForSuspension(
      service,
      'wf',
      suspendedSummary('run-1', 'gate1', [], 8000),
      'starter',
      SYSTEM,
    );
    const summary: RunSummary = {
      ...suspendedSummary('run-1', 'gate1', [], 9000, 1),
      ...fields,
    };

    // #when
    const filed = await reconcileApprovalsForSummary(
      service,
      'wf',
      summary,
      SYSTEM,
    );

    // #then
    expect(filed).toEqual([]);
    expect((await store.get(stale?.id ?? ''))?.status).toBe('rejected');
    expect(await store.list({ status: 'pending' })).toEqual([]);
  });

  it.each([
    { label: 'gate', suspensionTimers: undefined, staleResumeCount: undefined },
    { label: 'timer', suspensionTimers: ['gate'], staleResumeCount: undefined },
    {
      label: 'equal resume count',
      suspensionTimers: undefined,
      staleResumeCount: 1,
    },
  ])('leaves the approval of a later suspension alone when the summary predates it ($label)', async ({
    suspensionTimers,
    staleResumeCount,
  }) => {
    // #given the approval filed for the step's second suspension, and a
    // summary read while the step was in its first
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const stale: RunSummary = {
      ...suspendedSummary(
        'acme_run-stale',
        'gate',
        ['c'],
        1000,
        staleResumeCount,
      ),
      ...(suspensionTimers ? { suspensionTimers } : {}),
    };
    const current = suspendedSummary('acme_run-stale', 'gate', ['c'], 2000, 1);
    const [later] = await reconcileApprovalsForSummary(
      service,
      'wf',
      current,
      SYSTEM,
    );

    // #when the stale summary reconciles
    const filed = await reconcileApprovalsForSummary(
      service,
      'wf',
      stale,
      SYSTEM,
    );

    // #then the later approval stays open and is the run's only record
    expect(filed).toEqual([]);
    expect(
      await store.list({ workflowId: 'wf', runId: 'acme_run-stale' }),
    ).toEqual([expect.objectContaining({ id: later?.id, status: 'pending' })]);
  });

  it.each([
    {
      label: 'the run ended',
      current: {
        runId: 'run-stale-filing',
        status: 'success',
      } satisfies RunSummary,
    },
    {
      label: 'the run paused after resuming',
      current: {
        runId: 'run-stale-filing',
        status: 'paused',
        pausedAt: 2000,
      } satisfies RunSummary,
    },
    {
      label: 'the step suspended again',
      current: {
        ...suspendedSummary('run-stale-filing', 'gate', [], 2000, 1),
        suspensionTimers: ['gate'],
      },
    },
    { label: 'the run is absent', current: null },
  ])('supersedes an approval filed after the timeout close ($label)', async ({
    current,
  }) => {
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const runId = 'run-stale-filing';
    const stale = suspendedSummary(runId, 'gate', ['c'], 1000);
    await reconcileApprovalsForSummaryAndEndedSuspension(
      service,
      'wf',
      current ?? { runId, status: 'success' },
      SYSTEM,
      { step: 'gate', suspendedAt: 1000, resumeCount: 0 },
    );

    await expect(
      reconcileApprovalsForSummary(
        service,
        'wf',
        stale,
        SYSTEM,
        undefined,
        undefined,
        { readCurrentSummary: async () => current },
      ),
    ).resolves.toEqual([]);

    expect(await store.list({ workflowId: 'wf', runId })).toEqual([
      expect.objectContaining({
        suspendedAt: 1000,
        status: 'rejected',
        comment: 'superseded: filed from a stale read',
      }),
    ]);
  });

  it('keeps a current approval returned by the open-step index when another filing wins', async () => {
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const stale = suspendedSummary(
      'run-concurrent-filing',
      'gate',
      ['c'],
      1000,
    );
    const current = suspendedSummary(stale.runId, 'gate', ['c'], 2000, 1);
    const list = service.list.bind(service);
    vi.spyOn(service, 'list').mockImplementationOnce(async (...args) => {
      const records = await list(...args);
      await queueApprovalForSuspension(
        service,
        'wf',
        current,
        'starter',
        SYSTEM,
      );
      return records;
    });
    const readCurrentSummary = vi.fn(async () => current);

    await reconcileApprovalsForSummary(
      service,
      'wf',
      stale,
      SYSTEM,
      undefined,
      undefined,
      { readCurrentSummary },
    );

    expect(readCurrentSummary).toHaveBeenCalledExactlyOnceWith(
      'wf',
      stale.runId,
    );
    expect(await store.list({ workflowId: 'wf', runId: stale.runId })).toEqual([
      expect.objectContaining({
        suspendedAt: 2000,
        resumeCount: 1,
        status: 'pending',
      }),
    ]);
  });

  it('keeps the filing and logs when the authoritative read fails', async () => {
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const summary = suspendedSummary('run-unreadable', 'gate', ['c'], 1000);
    const log = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      await reconcileApprovalsForSummary(
        service,
        'wf',
        summary,
        SYSTEM,
        undefined,
        undefined,
        {
          readCurrentSummary: async () => {
            throw new Error('storage unavailable');
          },
        },
      );

      expect(
        await store.list({ workflowId: 'wf', runId: summary.runId }),
      ).toEqual([
        expect.objectContaining({ suspendedAt: 1000, status: 'pending' }),
      ]);
      expect(log).toHaveBeenCalledWith(
        expect.stringContaining('approval-reconcile-reread-failed'),
      );
    } finally {
      log.mockRestore();
    }
  });

  it('leaves a step alone when a decided approval belongs to a later suspension than the summary', async () => {
    // #given decided approvals for the step's first and third suspensions,
    // and a summary read during its second, which has none
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    for (const [suspendedAt, resumeCount, reviewer] of [
      [1000, undefined, REVIEWER],
      [3000, 2, { ...REVIEWER, id: 'rhea' }],
    ] as const) {
      const [seeded] = await reconcileApprovalsForSummary(
        service,
        'wf',
        suspendedSummary(
          'acme_run-decided',
          'gate',
          ['c'],
          suspendedAt,
          resumeCount,
        ),
        SYSTEM,
      );
      await service.decide(seeded?.id ?? '', { decision: 'approve' }, reviewer);
    }

    // #when the summary read during the second suspension reconciles
    const filed = await reconcileApprovalsForSummary(
      service,
      'wf',
      suspendedSummary('acme_run-decided', 'gate', ['c'], 2000, 1),
      SYSTEM,
    );

    // #then nothing is filed, and the two decided approvals stand
    expect(filed).toEqual([]);
    expect(
      (await store.list({ workflowId: 'wf', runId: 'acme_run-decided' })).map(
        (record) => record.status,
      ),
    ).toEqual(['approved', 'approved']);
  });

  it.each([
    {
      label: 'a record of an earlier suspension at the same count',
      staleSuspension: suspendedSummary(
        'acme_run-same',
        'gate',
        ['c'],
        1000,
        1,
      ),
      summary: suspendedSummary('acme_run-same', 'gate', ['c'], 2000, 1),
    },
    {
      label: 'a record with no fingerprint, under a first suspension',
      staleSuspension: {
        ...suspendedSummary('acme_run-same', 'gate', [], 0),
        suspendedAt: undefined,
      },
      summary: suspendedSummary('acme_run-same', 'gate', ['c'], 2000),
    },
  ])('supersedes an open record of the same suspension count and files the current one ($label)', async ({
    staleSuspension,
    summary,
  }) => {
    // #given an open record the summary's suspension has moved past
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const [old] = await queueApprovalForSuspension(
      service,
      'wf',
      staleSuspension,
      'starter',
      SYSTEM,
    );

    // #when the summary reconciles
    const filed = await reconcileApprovalsForSummary(
      service,
      'wf',
      summary,
      SYSTEM,
    );

    // #then the old record is superseded and the current suspension is filed
    expect((await store.get(old?.id ?? ''))?.status).toBe('rejected');
    expect(filed).toMatchObject([{ suspendedAt: 2000, status: 'pending' }]);
  });

  it('backs off when a concurrent decision wins the supersede CAS race (no clobber, no duplicate file)', async () => {
    // #given — a stale open record for gate1, and a store wrapped so the
    // FIRST attempt to CAS it to 'rejected' (supersedeStale's own transition)
    // instead simulates a REAL decision landing first — exactly what a
    // concurrent decide() between reconcile's list() and its supersede call
    // would produce: by the time supersedeStale's CAS runs, the record has
    // already left the OPEN set, so that CAS naturally loses.
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const staleSuspension = suspendedSummary(
      'acme_run-9',
      'gate1',
      ['deploy-conn'],
      6000,
    );
    const [stale] = await queueApprovalForSuspension(
      service,
      'product-launch',
      staleSuspension,
      'starter',
      SYSTEM,
    );
    const originalTransition = store.transition.bind(store);
    (store as { transition: typeof store.transition }).transition = async (
      id,
      from,
      patch,
    ) => {
      if (id === stale?.id && patch.status === 'rejected') {
        await originalTransition(id, ['pending', 'claimed', 'escalated'], {
          status: 'approved',
          decidedBy: REVIEWER.id,
          decision: 'approve',
          decidedAt: new Date().toISOString(),
          updatedAt: new Date().toISOString(),
        });
      }
      return originalTransition(id, from, patch);
    };
    const reSuspension = suspendedSummary(
      'acme_run-9',
      'gate1',
      ['deploy-conn'],
      7000,
      1,
    );

    // #when
    const filed = await reconcileApprovalsForSummary(
      service,
      'product-launch',
      reSuspension,
      SYSTEM,
    );

    // #then — reconcile backs off rather than double-filing over the record
    // a real decision just claimed
    expect(filed).toHaveLength(0);
    const after = await store.get(stale?.id ?? '');
    expect(after?.status).toBe('approved');
    expect(after?.decidedBy).toBe(REVIEWER.id);
  });

  it('heals the clean step in the same pass when a sibling step loses its supersede CAS (partial race, per-step back-off)', async () => {
    // #given — one run suspended at TWO gates, each with a stale open record;
    // gateA's supersede CAS will lose to a concurrent real decision, gateB's
    // will succeed. The back-off must be scoped per step, not per call.
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const [staleA] = await queueApprovalForSuspension(
      service,
      'product-launch',
      suspendedSummary('acme_run-14', 'gateA', ['deploy-conn'], 6000),
      'starter',
      SYSTEM,
    );
    const [staleB] = await queueApprovalForSuspension(
      service,
      'product-launch',
      suspendedSummary('acme_run-14', 'gateB', ['email-conn'], 6100),
      'starter',
      SYSTEM,
    );
    const originalTransition = store.transition.bind(store);
    (store as { transition: typeof store.transition }).transition = async (
      id,
      from,
      patch,
    ) => {
      if (id === staleA?.id && patch.status === 'rejected') {
        await originalTransition(id, ['pending', 'claimed', 'escalated'], {
          status: 'approved',
          decidedBy: REVIEWER.id,
          decision: 'approve',
          decidedAt: new Date().toISOString(),
          updatedAt: new Date().toISOString(),
        });
      }
      return originalTransition(id, from, patch);
    };
    const reSuspension: RunSummary = {
      runId: 'acme_run-14',
      status: 'suspended',
      suspended: [['gateA'], ['gateB']],
      suspendPayload: {
        gateA: { reason: 'gate gateA', connectors: ['deploy-conn'] },
        gateB: { reason: 'gate gateB', connectors: ['email-conn'] },
      },
      suspendedAt: { gateA: 7000, gateB: 7100 },
      resumeCount: { gateA: 1, gateB: 1 },
      requestedBy: 'reviewer-1',
    };

    // #when
    const filed = await reconcileApprovalsForSummary(
      service,
      'product-launch',
      reSuspension,
      SYSTEM,
    );

    // #then — gateB healed (superseded + re-filed at the current
    // fingerprint) in the SAME call in which gateA backed off untouched
    expect(filed).toHaveLength(1);
    expect(filed[0]).toMatchObject({
      stepPath: ['gateB'],
      suspendedAt: 7100,
      resumeCount: 1,
    });
    const afterA = await store.get(staleA?.id ?? '');
    expect(afterA).toMatchObject({
      status: 'approved',
      decidedBy: REVIEWER.id,
    });
    const afterB = await store.get(staleB?.id ?? '');
    expect(afterB).toMatchObject({ status: 'rejected', decidedBy: SYSTEM });
  });

  it('excludes a superseded record from grant derivation even queried at its ORIGINAL fingerprint', async () => {
    // #given — an approval superseded via reconcile...
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const staleSuspension = suspendedSummary(
      'acme_run-12',
      'gate1',
      ['deploy-conn'],
      12000,
    );
    const [stale] = await queueApprovalForSuspension(
      service,
      'product-launch',
      staleSuspension,
      'starter',
      SYSTEM,
    );
    const current = suspendedSummary(
      'acme_run-12',
      'gate1',
      ['deploy-conn'],
      13000,
      1,
    );
    await reconcileApprovalsForSummary(
      service,
      'product-launch',
      current,
      SYSTEM,
    );
    expect((await store.get(stale?.id ?? ''))?.status).toBe('rejected');

    // #when — grant derivation queried against the STALE record's OWN
    // original fingerprint: the most generous possible match — had the
    // record still carried status 'approved', this leg would bind to it
    // exactly (same stepPath, same suspendedAt, same resumeCount)
    const grants = await connectorGrantsForLeg(
      store,
      'product-launch',
      'acme_run-12',
      {
        kind: 'resume',
        step: ['gate1'],
        suspendedAt: 12000,
        resumeCount: undefined,
      },
    );

    // #then — grant derivation reads ONLY status: 'approved' records
    // (grants.ts), so the superseded record is excluded by its STATUS, not
    // merely because its fingerprint went stale
    expect(grants).toEqual([]);
  });
});

describe('reconcileApprovalsForSummaryAndEndedSuspension', () => {
  const ENDED = { step: 'gate', suspendedAt: 1000, resumeCount: 0 };

  /** Two parallel gates suspended together, each with its approval open. */
  async function parallelGatesFiled() {
    const store = new InMemoryApprovalStore();
    const service = new ApprovalService({ store, executionFence: 'none' });
    const runId = 'run-parallel-ended';
    await reconcileApprovalsForSummary(
      service,
      'wf',
      {
        runId,
        status: 'suspended',
        suspended: [['gate'], ['other']],
        suspendedAt: { gate: 1000, other: 1000 },
        requestedBy: 'starter',
      },
      SYSTEM,
    );
    return { store, service, runId };
  }

  async function statusByStep(
    store: InMemoryApprovalStore,
    runId: string,
  ): Promise<Record<string, string>> {
    const records = await store.list({ runId });
    return Object.fromEntries(
      records.map((record) => [record.stepPath?.join('.'), record.status]),
    );
  }

  it('closes the ended suspension although reconciling the summary throws, and throws that failure', async () => {
    // #given an approval open for the ended gate, and a suspended summary
    // with no requester, which cannot be filed
    const { store, service, runId } = await parallelGatesFiled();
    const unfileable: RunSummary = {
      runId,
      status: 'suspended',
      suspended: [['next']],
      suspendedAt: { next: 2000 },
    };

    // #when
    const outcome = reconcileApprovalsForSummaryAndEndedSuspension(
      service,
      'wf',
      unfileable,
      SYSTEM,
      ENDED,
    );

    // #then
    await expect(outcome).rejects.toThrow('no durable requester provenance');
    expect((await statusByStep(store, runId)).gate).toBe('rejected');
  });

  it('throws an error carrying both failures when reconciling and closing both throw', async () => {
    // #given the unfileable summary again, and a store whose reads fail
    const { service, runId } = await parallelGatesFiled();
    vi.spyOn(service, 'list').mockRejectedValue(new Error('store unavailable'));
    const unfileable: RunSummary = {
      runId,
      status: 'suspended',
      suspended: [['next']],
      suspendedAt: { next: 2000 },
    };

    // #when
    const failure = await reconcileApprovalsForSummaryAndEndedSuspension(
      service,
      'wf',
      unfileable,
      SYSTEM,
      ENDED,
    ).catch((error: unknown) => error);

    // #then
    expect(failure).toBeInstanceOf(Error);
    expect((failure as Error).message).toContain(
      'no durable requester provenance',
    );
    expect((failure as Error).message).toContain('store unavailable');
  });

  it('reconciles the summary before it closes the ended suspension', async () => {
    // #given a run that moved on to a next gate, with the ended gate's
    // approval still open
    const { service, runId } = await parallelGatesFiled();
    const filing = vi.spyOn(service, 'createAsPrincipal');
    const closing = vi.spyOn(service, 'supersedeStaleAsPrincipal');

    // #when
    const filed = await reconcileApprovalsForSummaryAndEndedSuspension(
      service,
      'wf',
      {
        runId,
        status: 'suspended',
        suspended: [['next']],
        suspendedAt: { next: 2000 },
        requestedBy: 'starter',
        runRequester: { id: 'human-1', kind: 'human' },
      },
      SYSTEM,
      ENDED,
    );

    expect(filed).toMatchObject([
      { stepPath: ['next'], requestedBy: 'starter', onBehalfOf: 'human-1' },
    ]);
    // #then the next gate was filed before the ended gate was closed
    expect(filing).toHaveBeenCalledOnce();
    expect(closing).toHaveBeenCalledOnce();
    expect(Math.max(...filing.mock.invocationCallOrder)).toBeLessThan(
      Math.min(...closing.mock.invocationCallOrder),
    );
  });

  it('leaves a sibling gate approval open while the run is still suspended at it', async () => {
    // #given
    const { store, service, runId } = await parallelGatesFiled();

    // #when the gate's timeout resume leaves the run suspended at its sibling
    await reconcileApprovalsForSummaryAndEndedSuspension(
      service,
      'wf',
      {
        runId,
        status: 'suspended',
        suspended: [['other']],
        suspendedAt: { other: 1000 },
        requestedBy: 'starter',
      },
      SYSTEM,
      ENDED,
    );

    // #then
    expect(await statusByStep(store, runId)).toEqual({
      gate: 'rejected',
      other: 'pending',
    });
  });

  it.each([
    'success',
    'failed',
  ] as const)('closes every open approval of a run that finished as %s after the timeout resume', async (status) => {
    // #given
    const { store, service, runId } = await parallelGatesFiled();

    // #when the gate's timeout resume ends the run
    await reconcileApprovalsForSummaryAndEndedSuspension(
      service,
      'wf',
      { runId, status },
      SYSTEM,
      ENDED,
    );

    // #then no approval of the finished run can be decided any more
    expect(await statusByStep(store, runId)).toEqual({
      gate: 'rejected',
      other: 'rejected',
    });
  });
});
