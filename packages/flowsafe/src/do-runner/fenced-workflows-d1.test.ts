// SPDX-License-Identifier: Apache-2.0

import { WorkflowsStorageD1 } from '@mastra/cloudflare-d1';
import { Mastra } from '@mastra/core/mastra';
import { RequestContext } from '@mastra/core/request-context';
import {
  createStep,
  createWorkflow,
  type WorkflowRunState,
} from '@mastra/core/workflows';
import { afterEach, describe, expect, it, onTestFinished, vi } from 'vitest';
import { z } from 'zod';
import {
  nestedArray,
  PAST_SQLITE_JSON_DEPTH,
  withDeepValue,
} from '../../test-support/deep-json.js';
import { openSqlite, sqliteUnitDatabase } from '../../test-support/sqlite.js';
import {
  D1ResourceOwnershipStore,
  type ResourceOwnershipDatabase,
} from '../approval-api/resource-ownership.js';
import type { D1DatabaseBinding } from './cf-types.js';
import { createD1Storage, sweepExpiredRunDeadlines } from './d1-storage.js';
import {
  ExecutionFenceUnreadableError,
  InvalidExecutionIdentityError,
} from './execution-admission.js';
import {
  type ExecutionFenceState,
  ExecutionFenceStore,
} from './execution-fence.js';
import {
  FENCED_WORKFLOW_STORAGE,
  type InitialAdmissionDatabase,
  type InitialRunAdmission,
  type InitialTerminalizationRequest,
  isEntryBoundarySnapshot,
} from './fenced-workflow-capability.js';
import { FencedWorkflowsStorageD1 } from './fenced-workflows-d1.js';
import { isDefinitiveInitialAdmissionRefusal } from './initial-admission-refusal.js';
import {
  RUN_LIFECYCLE_CONTEXT_KEY,
  RUN_SETTLING_MARKERS,
  RunLifecycleBlockedError,
  RunSettledConflictError,
} from './run-lifecycle.js';
import { RunnerRuntime } from './runtime.js';
import {
  StartIdempotencyStore,
  type StartReservationReading,
} from './start-idempotency.js';
import type { RawWorkflowSnapshot } from './workflow-snapshot-row.js';

const PROVENANCE = 'flowsafe.runProvenance';
const OWNER = { kind: 'human' as const, id: 'Alice' };

/** The lifecycle of a cancelled run that waits for its host to settle. */
const CLOSE_PENDING = {
  version: 2,
  revision: 3,
  transitionIntent: {
    status: 'cancelled',
    requestedAt: 50,
    replayPrincipals: [OWNER],
    closeHold: {
      heldAt: 50,
      invocations: [
        {
          invocationId: 'invocation-1',
          permitGeneration: 1,
          dispatchEpoch: 1,
          deadlineAt: 90,
          expired: false,
        },
      ],
    },
  },
};

async function fixture(
  options: {
    keyed?: boolean;
    state?: ExecutionFenceState;
    prefix?: string;
    persist?: boolean;
    shouldPersist?: () => boolean;
    prune?: (args: { snapshot: WorkflowRunState }) => WorkflowRunState;
  } = {},
) {
  const sql = openSqlite();
  const db = sqliteUnitDatabase(sql) as InitialAdmissionDatabase &
    D1DatabaseBinding;
  const prefix = options.prefix ?? '';
  const storage = createD1Storage({ binding: db, tablePrefix: prefix });
  let effects = 0;
  const workflow = createWorkflow({
    id: 'workflow',
    inputSchema: z.object({}),
    outputSchema: z.object({}),
    options: {
      shouldPersistSnapshot:
        options.shouldPersist ?? (() => options.persist !== false),
      ...(options.prune ? { pruneSnapshot: options.prune } : {}),
    },
  })
    .then(
      createStep({
        id: 'effect',
        inputSchema: z.object({}),
        outputSchema: z.object({}),
        execute: async () => {
          effects += 1;
          return {};
        },
      }),
    )
    .commit();
  new Mastra({ storage, workflows: { workflow } });
  await storage.init();
  const domain = await storage.getStore('workflows');
  if (!(domain instanceof FencedWorkflowsStorageD1))
    throw new Error('owned default missing');
  const capability = domain[FENCED_WORKFLOW_STORAGE];
  if (!capability) throw new Error('capability missing');
  const fence = new ExecutionFenceStore(db);
  await fence.seed(
    options.state === 'proof-only' ? 'open' : (options.state ?? 'open'),
  );
  if (options.state === 'proof-only')
    await fence.transition({
      expected: 'open',
      next: 'proof-only',
      proofKey: 'key',
    });
  const execution = {
    tablePrefix: prefix.toLowerCase(),
    workflowId: 'workflow',
    runId: 'run',
    startToken: 'generation',
  };
  const startIdentity = {
    owner: OWNER,
    target: { kind: 'workflow' as const, id: 'workflow' },
  };
  const reservationStore = options.keyed
    ? new StartIdempotencyStore(db)
    : undefined;
  let reservation: StartReservationReading | undefined;
  if (reservationStore) {
    const reserved = await reservationStore.reserve({
      key: 'key',
      owner: OWNER,
      targetKind: 'workflow',
      targetId: 'workflow',
      mintRunId: () => execution.runId,
    });
    reservation = await reservationStore.claimReservation(reserved.reservation);
    if (!reservation) throw new Error('initial reservation claim was lost');
  }
  const reading = await fence.read();
  const onInitialWriteAttempt = vi.fn();
  const input: InitialRunAdmission = {
    execution,
    attemptToken: 'correlation',
    startIdentity,
    fence,
    requestContext: {
      runId: 'run',
      'breakwater.workflowScope': 'workflow',
      app: { text: 'λ', nullable: null },
      [PROVENANCE]: {
        version: 2,
        startToken: execution.startToken,
        attemptToken: 'correlation',
        startIdentity,
        requestedBy: OWNER.id,
        requestedByKind: OWNER.kind,
        resumeCounts: [],
      },
    },
    ...(reservation ? { reservation, reservationStore } : {}),
    ...(options.state === 'proof-only'
      ? {
          proof: {
            key: 'key',
            mutationEpoch: reading.mutationEpoch,
            transitionRevision: reading.transitionRevision,
          },
        }
      : {}),
    onInitialWriteAttempt,
  };
  const admit = (supplied = input) =>
    capability.withInitialAdmission(supplied, () =>
      workflow.createRun({ runId: execution.runId }),
    );
  return {
    sql,
    db,
    storage,
    workflow,
    domain,
    capability,
    fence,
    input,
    admit,
    onInitialWriteAttempt,
    effects: () => effects,
    rows: () =>
      sql.prepare(`SELECT * FROM "${prefix}mastra_workflow_snapshot"`).all(),
  };
}

function pending(): WorkflowRunState {
  return {
    runId: 'run',
    status: 'pending',
    value: {},
    context: {},
    serializedStepGraph: [],
    activePaths: [],
    activeStepsPath: {},
    suspendedPaths: {},
    resumeLabels: {},
    waitingPaths: {},
    timestamp: 123,
  };
}

async function direct(
  h: Awaited<ReturnType<typeof fixture>>,
  patch: Partial<
    Parameters<FencedWorkflowsStorageD1['persistWorkflowSnapshot']>[0]
  > = {},
  input = h.input,
) {
  return h.capability.withInitialAdmission(input, () =>
    h.domain.persistWorkflowSnapshot({
      workflowName: 'workflow',
      runId: 'run',
      snapshot: pending(),
      ...patch,
    }),
  );
}

afterEach(() => vi.restoreAllMocks());

describe('guarded snapshot status writes', () => {
  it.each([
    'owned binding',
    'adapter fallback',
  ] as const)('compares status atomically on the %s path', async (path) => {
    const sql = openSqlite();
    const binding = sqliteUnitDatabase(sql);
    const domain = new FencedWorkflowsStorageD1({
      binding: (path === 'owned binding'
        ? binding
        : { prepare: binding.prepare }) as never,
    });
    await domain.init();
    const write = (
      runId: string,
      status: WorkflowRunState['status'],
      expectedStatus?: Parameters<
        WorkflowsStorageD1['persistWorkflowSnapshot']
      >[0]['expectedStatus'],
    ) =>
      domain.persistWorkflowSnapshot({
        workflowName: 'workflow',
        runId,
        snapshot: { ...pending(), runId, status },
        expectedStatus,
      });
    const rows = () =>
      sql
        .prepare('SELECT * FROM mastra_workflow_snapshot ORDER BY run_id')
        .all();

    await expect(write('run', 'pending', [])).resolves.toBe(true);
    const inserted = rows();
    await expect(write('run', 'running', [])).resolves.toBe(false);
    expect(rows()).toEqual(inserted);
    await expect(write('run', 'running', 'pending')).resolves.toBe(true);
    await expect(
      write('run', 'canceled', ['pending', 'running']),
    ).resolves.toBe(true);
    const canceled = rows();
    await expect(write('run', 'running', ['pending', 'running'])).resolves.toBe(
      false,
    );
    expect(rows()).toEqual(canceled);
    await expect(write('missing', 'pending', 'running')).resolves.toBe(true);
  });

  it('refuses storage ownership operations and a supplied fence without I/O', async () => {
    const h = await fixture();
    const prepare = vi.spyOn(h.db, 'prepare');
    const batch = vi.spyOn(h.db, 'batch');
    const fence = { runId: 'run', ownerId: 'owner', generation: 1 };
    expect(h.domain.supportsRunFencing()).toBe(false);
    expect(h.domain.supportsGuardedSnapshotWrites()).toBe(true);
    for (const operation of [
      () =>
        h.domain.claimRunOwnership({
          runId: 'run',
          ownerId: 'owner',
          leaseMs: 15_000,
        }),
      () => h.domain.renewRunOwnership({ ...fence, leaseMs: 15_000 }),
      () => h.domain.releaseRunOwnership(fence),
      () => h.domain.getRunOwnership({ runId: 'run' }),
      () =>
        h.domain.persistWorkflowSnapshot({
          workflowName: 'workflow',
          runId: 'run',
          snapshot: pending(),
          fence,
        }),
    ]) {
      await expect(operation()).rejects.toMatchObject({
        id: 'STORAGE_RUN_FENCING_NOT_SUPPORTED',
      });
    }
    expect(prepare).not.toHaveBeenCalled();
    expect(batch).not.toHaveBeenCalled();
  });

  it.each([
    { expectedStatus: [] },
    { expectedStatus: ['pending'] },
  ] as const)('inserts a scoped initial row with expectedStatus %j', async ({
    expectedStatus,
  }) => {
    const h = await fixture({ keyed: true, state: 'proof-only' });
    const result = await direct(h, { expectedStatus: [...expectedStatus] });
    expect(result.value).toBe(true);
    expect(result.witness.row.runId).toBe('run');
    expect(h.rows()).toHaveLength(1);
    expect((await h.fence.read()).proofRunId).toBe('run');
  });

  it('returns false before initial-admission conflicts over a canceled row', async () => {
    const h = await fixture({ keyed: true, state: 'proof-only' });
    await h.domain.persistWorkflowSnapshot({
      workflowName: 'workflow',
      runId: 'run',
      snapshot: { ...pending(), status: 'canceled' },
    });
    const before = h.rows();
    const participants =
      await h.input.reservationStore?.readForAdmission('key');
    let written: boolean | undefined;
    await expect(
      h.capability.withInitialAdmission(h.input, async () => {
        written = await h.domain.persistWorkflowSnapshot({
          workflowName: 'workflow',
          runId: 'run',
          snapshot: pending(),
          expectedStatus: ['pending', 'running'],
        });
      }),
    ).rejects.toBeInstanceOf(ExecutionFenceUnreadableError);
    expect(written).toBe(false);
    expect(h.rows()).toEqual(before);
    expect(await h.input.reservationStore?.readForAdmission('key')).toEqual(
      participants,
    );
    expect((await h.fence.read()).proofRunId).toBeUndefined();
  });

  it.each([
    'invalid JSON',
    'past the SQLite JSON depth',
  ] as const)('leaves stored %s unchanged when a status guard cannot read it', async (form) => {
    const h = await fixture();
    await h.domain.persistWorkflowSnapshot({
      workflowName: 'workflow',
      runId: 'run',
      snapshot: pending(),
    });
    h.sql
      .prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?')
      .run(
        form === 'invalid JSON'
          ? '{'
          : JSON.stringify(withDeepValue({ ...pending(), status: 'canceled' })),
      );
    const before = h.rows();
    const write = h.domain.persistWorkflowSnapshot({
      workflowName: 'workflow',
      runId: 'run',
      snapshot: pending(),
      expectedStatus: ['pending', 'running'],
    });
    if (form === 'invalid JSON')
      await expect(write).rejects.toBeInstanceOf(ExecutionFenceUnreadableError);
    else await expect(write).resolves.toBe(false);
    expect(h.rows()).toEqual(before);
  });

  it.each([
    ['running', false],
    ['running', true],
    ['suspended', false],
    ['suspended', true],
  ] as const)('writes guarded progress over deep stored %s with deep successor %s', async (status, deepSuccessor) => {
    const h = await fixture();
    await h.domain.persistWorkflowSnapshot({
      workflowName: 'workflow',
      runId: 'run',
      snapshot: pending(),
    });
    h.sql
      .prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?')
      .run(JSON.stringify(withDeepValue({ ...pending(), status })));
    expect(
      h.sql
        .prepare(
          'SELECT json_valid(snapshot) AS valid FROM mastra_workflow_snapshot',
        )
        .all(),
    ).toEqual([{ valid: 0 }]);
    const progress = { ...pending(), status: 'running' as const };
    const successor = deepSuccessor ? withDeepValue(progress) : progress;

    await expect(
      h.domain.persistWorkflowSnapshot({
        workflowName: 'workflow',
        runId: 'run',
        snapshot: successor,
        expectedStatus:
          status === 'running' ? 'running' : ['running', 'suspended'],
      }),
    ).resolves.toBe(true);
    expect(h.rows()).toMatchObject([{ snapshot: JSON.stringify(successor) }]);
  });
});

describe('cooperative pause entry boundary', () => {
  const schema = z.object({});
  const step = (id: string) =>
    createStep({
      id,
      inputSchema: schema,
      outputSchema: schema,
      execute: async () => ({}),
    });

  it('recognizes recorded boundaries for top-level workflow entries', async () => {
    const { domain, storage } = await fixture();
    const nested = createWorkflow({
      id: 'nested',
      inputSchema: schema,
      outputSchema: schema,
    })
      .then(step('inner'))
      .commit();
    const workflow = createWorkflow({
      id: 'boundary',
      inputSchema: schema,
      outputSchema: schema,
    })
      .then(step('linear'))
      .parallel([step('left'), step('right')])
      .map(async () => ({}))
      .branch([[async () => true, step('chosen')]])
      .dowhile(step('loop'), async () => false)
      .then(
        createStep({
          id: 'make-list',
          inputSchema: schema,
          outputSchema: z.array(schema),
          execute: async () => [{}],
        }),
      )
      .foreach(step('item'))
      .then(
        createStep({
          id: 'consume-list',
          inputSchema: z.array(schema),
          outputSchema: schema,
          execute: async () => ({}),
        }),
      )
      .then(nested)
      .then(
        createStep({
          id: 'gate',
          inputSchema: schema,
          outputSchema: schema,
          suspendSchema: schema,
          execute: async ({ suspend }) => suspend({}),
        }),
      )
      .commit();
    new Mastra({ storage, workflows: { workflow, nested } });
    const recorded: { workflowName: string; snapshot: WorkflowRunState }[] = [];
    const persist = domain.persistWorkflowSnapshot.bind(domain);
    vi.spyOn(domain, 'persistWorkflowSnapshot').mockImplementation(
      async (args) => {
        recorded.push({
          workflowName: args.workflowName,
          snapshot: structuredClone(args.snapshot),
        });
        return persist(args);
      },
    );
    const run = await workflow.createRun({ runId: 'boundary-run' });

    await expect(run.start({ inputData: {} })).resolves.toMatchObject({
      status: 'suspended',
    });
    const snapshots = recorded
      .filter((row) => row.workflowName === workflow.id)
      .map((row) => row.snapshot);
    expect(
      new Set(
        snapshots
          .filter(isEntryBoundarySnapshot)
          .map(
            (snapshot) =>
              snapshot.serializedStepGraph[snapshot.activePaths[0] ?? -1]?.type,
          ),
      ),
    ).toEqual(
      new Set([
        'step',
        'parallel',
        'conditional',
        'loop',
        'mapping',
        'foreach',
        'workflow',
      ]),
    );
    const starting = snapshots.find(
      (snapshot) => snapshot.context.linear?.status === 'running',
    );
    const suspended = snapshots.find(
      (snapshot) => snapshot.status === 'suspended',
    );
    const innerWrite = recorded.find(
      (row) =>
        row.workflowName === nested.id &&
        row.snapshot.context.inner?.status === 'running',
    );
    expect(starting).toBeDefined();
    expect(suspended).toBeDefined();
    expect(innerWrite).toBeDefined();
    for (const snapshot of [starting, suspended, innerWrite?.snapshot]) {
      if (snapshot) expect(isEntryBoundarySnapshot(snapshot)).toBe(false);
    }
  });

  it('notifies the owning leg when a pending pause is first stamped', async () => {
    const { domain, storage, capability } = await fixture();
    const nested = createWorkflow({
      id: 'nested',
      inputSchema: schema,
      outputSchema: schema,
    })
      .then(step('inner-first'))
      .then(step('inner-second'))
      .commit();
    const workflow = createWorkflow({
      id: 'boundary',
      inputSchema: schema,
      outputSchema: schema,
    })
      .then(nested)
      .then(step('second'))
      .then(step('third'))
      .commit();
    new Mastra({ storage, workflows: { workflow, nested } });
    const writes: string[] = [];
    const persist = domain.persistWorkflowSnapshot.bind(domain);
    vi.spyOn(domain, 'persistWorkflowSnapshot').mockImplementation((args) => {
      writes.push(args.workflowName);
      return persist(args);
    });
    const runInScope = async (
      runId: string,
      requestContext: RequestContext,
    ) => {
      const onPauseBoundary = vi.fn((_lifecycle: unknown) => writes.at(-1));
      const run = await workflow.createRun({ runId });
      await capability.withStoredRun?.(
        { workflowId: workflow.id, runId, rowStored: true, onPauseBoundary },
        () => run.start({ inputData: {}, requestContext }),
      );
      return onPauseBoundary;
    };
    expect(
      await runInScope('unrequested', new RequestContext()),
    ).not.toHaveBeenCalled();
    const notified = await runInScope(
      'requested',
      new RequestContext([
        [
          RUN_LIFECYCLE_CONTEXT_KEY,
          {
            version: 1,
            revision: 1,
            pause: {
              requestedAt: 1,
              requestedBy: OWNER,
              reason: 'hold',
              generation: 1,
            },
          },
        ],
      ]),
    );
    expect(notified).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        revision: 2,
        pause: expect.objectContaining({ honoringAt: expect.any(Number) }),
      }),
    );
    expect(notified).toHaveReturnedWith(workflow.id);
    await expect(
      domain.loadWorkflowSnapshot({
        workflowName: workflow.id,
        runId: 'requested',
      }),
    ).resolves.toMatchObject({ status: 'success' });
  });
});

async function terminalFixture() {
  const h = await fixture({ keyed: true, state: 'proof-only' });
  await direct(h, { resourceId: 'resource' });
  const expected = await h.capability.readSnapshot(h.input.execution);
  if (!expected) throw new Error('initial row missing');
  const request: InitialTerminalizationRequest = {
    expected,
    execution: h.input.execution,
    attemptToken: h.input.attemptToken,
    nowMs: 1_700_000_000_123,
  };
  const replace = (
    edit: (
      snapshot: Record<string, unknown> & {
        requestContext: Record<string, unknown> & {
          [PROVENANCE]: Record<string, unknown> & {
            startIdentity: {
              owner: { id: string; kind: string };
              target: { id: string; kind: string; threadId?: string };
            };
          };
        };
      },
    ) => void,
  ) => {
    const value = JSON.parse(request.expected.snapshot);
    edit(value);
    const row = { ...request.expected, snapshot: JSON.stringify(value) };
    h.sql
      .prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?')
      .run(row.snapshot);
    return { ...request, expected: row };
  };
  return { ...h, request, replace };
}

function terminalResponse(
  h: Awaited<ReturnType<typeof terminalFixture>>,
  change: (result: unknown) => unknown | Promise<unknown>,
) {
  const prepare = h.db.prepare.bind(h.db);
  return vi.spyOn(h.db, 'prepare').mockImplementation((sql) => {
    const statement = prepare(sql);
    if (sql.startsWith('UPDATE "')) {
      const bind = statement.bind.bind(statement);
      vi.spyOn(statement, 'bind').mockImplementation((...values) => {
        const bound = bind(...values);
        const all = bound.all.bind(bound);
        vi.spyOn(bound, 'all').mockImplementation(
          async () => change(await all()) as never,
        );
        return bound;
      });
    }
    return statement;
  });
}

describe('owned initial terminalization', () => {
  describe('terminalization readback and caller capture', () => {
    it.each([
      'matching',
      'changed thread',
      'changed mode',
    ])('classifies %s agent readback without rewriting its raw row', async (variant) => {
      const h = await terminalFixture();
      const request = h.replace((snapshot) => {
        snapshot.requestContext[PROVENANCE].startIdentity = {
          owner: OWNER,
          target: { kind: 'agent', id: 'agent', threadId: 'thread' },
        };
        snapshot.requestContext[PROVENANCE].agentStart = { threaded: false };
        snapshot.requestContext[PROVENANCE].mutationEpoch = 7;
      });
      const observed = h.replace((snapshot) => {
        snapshot.status = 'running';
        snapshot.requestContext[PROVENANCE].startIdentity = {
          owner: OWNER,
          target: {
            kind: 'agent',
            id: 'agent',
            threadId: variant === 'changed thread' ? 'other-thread' : 'thread',
          },
        };
        snapshot.requestContext[PROVENANCE].agentStart = {
          threaded: variant === 'changed mode',
        };
        snapshot.requestContext[PROVENANCE].mutationEpoch = 7;
        snapshot.requestContext[PROVENANCE].attemptToken = 'resume';
        snapshot.requestContext[PROVENANCE].requestedBy = 'Bob';
        snapshot.requestContext[PROVENANCE].resumeCounts = [['gate', 1]];
        delete snapshot.requestContext[PROVENANCE].initialAdmission;
      }).expected;
      const before = h.rows();
      const calls = vi.spyOn(h.db, 'prepare');
      const result = await h.capability.terminalizeInitialAdmission(request);
      expect(result.kind).toBe(
        variant === 'matching' ? 'progressed' : 'conflict',
      );
      expect(result).toEqual({
        kind: variant === 'matching' ? 'progressed' : 'conflict',
        row: observed,
      });
      expect(h.rows()).toEqual(before);
      expect(calls).toHaveBeenCalledTimes(2);
      expect(calls.mock.calls[0]?.[0]).toMatch(/^UPDATE /);
      expect(calls.mock.calls[1]?.[0]).toMatch(/^SELECT /);
      expect(h.effects()).toBe(0);
    });

    it.each([
      ['zero', 'cancelled', false],
      ['zero', 'cancelled', true],
      ['zero', 'timed_out', false],
      ['zero', 'timed_out', true],
      ['throw', 'cancelled', false],
      ['throw', 'cancelled', true],
      ['throw', 'timed_out', false],
      ['throw', 'timed_out', true],
    ] as const)('returns actual %s %s completed=%s readback cleanup without retry', async (response, status, complete) => {
      const h = await terminalFixture();
      const request = h.replace((snapshot) => {
        snapshot.requestContext[RUN_LIFECYCLE_CONTEXT_KEY] = {
          version: 1,
          revision: 2,
          scheduleDispatch: {
            scheduleId: 'old-schedule',
            dispatchId: 'old-dispatch',
          },
          transitionIntent: {
            status: 'cancelled',
            requestedAt: 1,
            replayPrincipals: [OWNER],
          },
        };
      });
      const observed = h.replace((snapshot) => {
        snapshot.status = status;
        snapshot.timestamp = 456;
        delete snapshot.requestContext[PROVENANCE].initialAdmission;
        snapshot.requestContext[PROVENANCE].attemptToken = 'resume';
        snapshot.requestContext[PROVENANCE].requestedBy = 'Bob';
        snapshot.requestContext[PROVENANCE].resumeCounts = [['gate', 2]];
        snapshot.requestContext[RUN_LIFECYCLE_CONTEXT_KEY] = {
          version: 1,
          revision: 9,
          scheduleDispatch: {
            scheduleId: 'current-schedule',
            dispatchId: 'current-dispatch',
          },
          terminal: {
            status,
            error: {
              code: status === 'cancelled' ? 'CANCELLED' : 'TIMED_OUT',
              message:
                status === 'cancelled'
                  ? 'run was cancelled'
                  : 'run deadline expired',
            },
            transitionedAt: 456,
            replayPrincipals: [{ kind: 'service', id: 'current-replay' }],
            ...(complete ? { cleanupCompletedAt: 0 } : {}),
          },
        };
      }).expected;
      const before = h.rows();
      const participants = () => [
        h.sql.prepare('SELECT * FROM flowsafe_execution_fence').all(),
        h.sql.prepare('SELECT * FROM flowsafe_start_idempotency').all(),
      ];
      const participantsBefore = participants();
      const fault = new Error('UPDATE response lost before progress readback');
      const calls = terminalResponse(h, (result) => {
        if (response === 'throw') throw fault;
        return result;
      });
      const outcome = await h.capability
        .terminalizeInitialAdmission(request)
        .catch((error: unknown) => error);
      expect(outcome).toEqual({
        kind: 'progressed',
        row: observed,
        cleanup: {
          revision: 9,
          status,
          cleanupCompleted: complete,
          scheduleDispatch: {
            scheduleId: 'current-schedule',
            dispatchId: 'current-dispatch',
          },
        },
      });
      expect(h.rows()).toEqual(before);
      expect(participants()).toEqual(participantsBefore);
      expect(calls).toHaveBeenCalledTimes(2);
      expect(calls.mock.calls[0]?.[0]).toMatch(/^UPDATE /);
      expect(calls.mock.calls[1]?.[0]).toMatch(/^SELECT /);
      expect(h.effects()).toBe(0);
    });

    it.each([
      'pending',
      'other generation',
    ])('retains the original fault for %s thrown readback', async (variant) => {
      const h = await terminalFixture();
      h.replace((snapshot) => {
        snapshot.changed = true;
        delete snapshot.requestContext[PROVENANCE].initialAdmission;
        if (variant === 'other generation') {
          snapshot.status = 'running';
          snapshot.requestContext[PROVENANCE].startToken = 'other-generation';
        }
      });
      const before = h.rows();
      const fault = new Error('original nonconvergent UPDATE fault');
      const calls = terminalResponse(h, () => {
        throw fault;
      });
      const outcome = await h.capability
        .terminalizeInitialAdmission(h.request)
        .catch((error: unknown) => error);
      expect(outcome).toBeInstanceOf(ExecutionFenceUnreadableError);
      if (!(outcome instanceof ExecutionFenceUnreadableError))
        throw new Error('expected original operation uncertainty');
      expect(outcome).toMatchObject({
        status: 503,
        message: 'initial admission cannot be terminalized',
      });
      expect(outcome.cause).toBe(fault);
      expect(h.rows()).toEqual(before);
      expect(calls).toHaveBeenCalledTimes(2);
      expect(calls.mock.calls[0]?.[0]).toMatch(/^UPDATE /);
      expect(calls.mock.calls[1]?.[0]).toMatch(/^SELECT /);
    });

    it.each([
      'changed intent',
      'terminal lifecycle',
    ])('keeps %s pending lifecycle observations as conflict', async (variant) => {
      const h = await terminalFixture();
      const request = h.replace((snapshot) => {
        snapshot.requestContext[RUN_LIFECYCLE_CONTEXT_KEY] = {
          version: 1,
          revision: 2,
          transitionIntent: {
            status: 'cancelled',
            requestedAt: 1,
            replayPrincipals: [OWNER],
          },
        };
      });
      const observed = h.replace((snapshot) => {
        snapshot.requestContext[RUN_LIFECYCLE_CONTEXT_KEY] = {
          version: 1,
          revision: 4,
          ...(variant === 'changed intent'
            ? {
                transitionIntent: {
                  status: 'timed_out',
                  requestedAt: 2,
                  replayPrincipals: [{ kind: 'service', id: 'later' }],
                },
              }
            : {
                terminal: {
                  status: 'cancelled',
                  error: { code: 'CANCELLED', message: 'run was cancelled' },
                  transitionedAt: 2,
                  replayPrincipals: [OWNER],
                },
              }),
        };
      }).expected;
      const before = h.rows();
      const calls = vi.spyOn(h.db, 'prepare');
      const result = await h.capability.terminalizeInitialAdmission(request);
      expect(result).toEqual({ kind: 'conflict', row: observed });
      expect(h.rows()).toEqual(before);
      expect(calls).toHaveBeenCalledTimes(2);
      expect(calls.mock.calls[0]?.[0]).toMatch(/^UPDATE /);
      expect(calls.mock.calls[1]?.[0]).toMatch(/^SELECT /);
    });

    it.each([
      false,
      null,
      'true',
      0,
    ])('refuses malformed admission marker %j in nonpending readback', async (marker) => {
      const h = await terminalFixture();
      h.replace((snapshot) => {
        snapshot.status = 'success';
        snapshot.requestContext[PROVENANCE].initialAdmission = marker;
      });
      const before = h.rows();
      const calls = vi.spyOn(h.db, 'prepare');
      const outcome = await h.capability
        .terminalizeInitialAdmission(h.request)
        .catch((error: unknown) => error);
      expect(outcome).toBeInstanceOf(ExecutionFenceUnreadableError);
      expect(outcome).toMatchObject({
        status: 503,
        message: 'initial admission cannot be terminalized',
        cause: expect.any(Error),
      });
      expect(h.rows()).toEqual(before);
      expect(calls).toHaveBeenCalledTimes(2);
      expect(calls.mock.calls[0]?.[0]).toMatch(/^UPDATE /);
      expect(calls.mock.calls[1]?.[0]).toMatch(/^SELECT /);
    });

    it('ignores SELECT changes metadata when returning an unmarked raw progress row', async () => {
      const h = await terminalFixture();
      const observed = h.replace((snapshot) => {
        snapshot.status = 'running';
        delete snapshot.requestContext[PROVENANCE].initialAdmission;
      }).expected;
      const before = h.rows();
      let selectResponses = 0;
      const prepare = h.db.prepare.bind(h.db);
      const calls = vi.spyOn(h.db, 'prepare').mockImplementation((sql) => {
        const statement = prepare(sql);
        if (sql.startsWith('SELECT ')) {
          const bind = statement.bind.bind(statement);
          vi.spyOn(statement, 'bind').mockImplementation((...values) => {
            const bound = bind(...values);
            const all = bound.all.bind(bound);
            vi.spyOn(bound, 'all').mockImplementation(async () => {
              const result = await all();
              selectResponses += 1;
              return { ...result, meta: { changes: 77 } } as never;
            });
            return bound;
          });
        }
        return statement;
      });
      const result = await h.capability.terminalizeInitialAdmission(h.request);
      expect(result).toEqual({ kind: 'progressed', row: observed });
      expect(selectResponses).toBe(1);
      expect(h.rows()).toEqual(before);
      expect(calls).toHaveBeenCalledTimes(2);
      expect(calls.mock.calls[0]?.[0]).toMatch(/^UPDATE /);
      expect(calls.mock.calls[1]?.[0]).toMatch(/^SELECT /);
    });

    it.each([
      'request.expected',
      'request.execution',
      'request.attemptToken',
      'request.nowMs',
      'expected.tablePrefix',
      'expected.workflowId',
      'expected.runId',
      'expected.resourceId',
      'expected.snapshot',
      'expected.createdAt',
      'expected.updatedAt',
      'execution.tablePrefix',
      'execution.workflowId',
      'execution.runId',
      'execution.startToken',
    ])('preserves first throwing %s getter on the default domain without SQL', async (field) => {
      const h = await terminalFixture();
      const request = {
        ...h.request,
        expected: { ...h.request.expected },
        execution: { ...h.request.execution },
      };
      const fault = new Error(`caller fault at ${field}`);
      const getter = vi.fn(() => {
        throw fault;
      });
      const [part, key] = field.split('.');
      if (!key) throw new Error('caller field missing');
      const target =
        part === 'request'
          ? request
          : part === 'expected'
            ? request.expected
            : request.execution;
      Object.defineProperty(target, key, { enumerable: true, get: getter });
      const before = h.rows();
      const prepare = vi.spyOn(h.db, 'prepare');
      const batch = vi.spyOn(h.db, 'batch');
      const outcome = await h.capability
        .terminalizeInitialAdmission(request)
        .catch((error: unknown) => error);
      expect(outcome).toBe(fault);
      expect(getter).toHaveBeenCalledTimes(1);
      expect(prepare).not.toHaveBeenCalled();
      expect(batch).not.toHaveBeenCalled();
      expect(h.rows()).toEqual(before);
      expect(h.effects()).toBe(0);
    });

    it('captures every default-domain caller getter once before a held UPDATE and ignores later faults', async () => {
      const h = await terminalFixture();
      const reads = new Map<string, number>();
      const fault = new Error('caller reread after capture');
      let late = false;
      function observed<T extends object>(source: T, label: string): T {
        const copy = { ...source };
        for (const key of Object.keys(source))
          Object.defineProperty(copy, key, {
            enumerable: true,
            get() {
              const name = `${label}.${key}`;
              reads.set(name, (reads.get(name) ?? 0) + 1);
              if (late) throw fault;
              return source[key as keyof T];
            },
          });
        return copy;
      }
      const request = observed(
        {
          ...h.request,
          expected: observed({ ...h.request.expected }, 'expected'),
          execution: observed({ ...h.request.execution }, 'execution'),
        },
        'request',
      );
      let enter = () => {};
      let release = () => {};
      const entered = new Promise<void>((resolve) => {
        enter = resolve;
      });
      const held = new Promise<void>((resolve) => {
        release = resolve;
      });
      const calls = terminalResponse(h, async (result) => {
        enter();
        await held;
        return result;
      });
      const operation = h.capability.terminalizeInitialAdmission(request);
      try {
        await Promise.race([
          entered,
          operation.then(() => {
            throw new Error('UPDATE did not remain held');
          }),
        ]);
        expect(reads.size).toBe(15);
        expect([...reads.values()]).toEqual(new Array(15).fill(1));
        late = true;
        release();
        const result = await operation;
        expect(result.kind).toBe('terminalized');
        if (result.kind === 'conflict') throw new Error('unexpected conflict');
        const snapshot = JSON.parse(result.row.snapshot);
        const original = JSON.parse(h.request.expected.snapshot);
        const provenance = { ...original.requestContext[PROVENANCE] };
        delete provenance.initialAdmission;
        expect(snapshot).toEqual({
          ...original,
          status: 'failed',
          error: {
            name: 'StartOutcomeUnknown',
            message:
              'Start interrupted before a durable execution outcome was recorded; external effects may have occurred. This run will not be automatically re-executed.',
          },
          requestContext: {
            ...original.requestContext,
            [PROVENANCE]: provenance,
          },
          timestamp: h.request.nowMs,
        });
        expect(result.row).toEqual({
          ...h.request.expected,
          snapshot: result.row.snapshot,
          updatedAt: new Date(h.request.nowMs).toISOString(),
        });
        expect(result).not.toHaveProperty('cleanup');
        expect(calls).toHaveBeenCalledTimes(1);
        expect(calls.mock.calls[0]?.[0]).toMatch(/^UPDATE /);
        expect(calls.mock.results[0]?.value.bind).toHaveBeenCalledWith(
          result.row.snapshot,
          result.row.updatedAt,
          h.request.expected.workflowId,
          h.request.expected.runId,
          h.request.expected.snapshot,
          h.request.expected.createdAt,
          h.request.expected.updatedAt,
          h.request.expected.resourceId,
        );
        expect(h.rows()).toEqual([
          expect.objectContaining({
            workflow_name: h.request.expected.workflowId,
            run_id: h.request.expected.runId,
            resourceId: h.request.expected.resourceId,
            createdAt: h.request.expected.createdAt,
            updatedAt: result.row.updatedAt,
            snapshot: result.row.snapshot,
          }),
        ]);
        expect([...reads.values()]).toEqual(new Array(15).fill(1));
        expect(h.effects()).toBe(0);
      } finally {
        release();
        await Promise.allSettled([operation]);
      }
    });
  });

  it.each([
    ['identity', null, 'execution identity must be an object'],
    ['identity', [], 'execution identity must be an object'],
    [
      'tablePrefix',
      null,
      'tablePrefix is not valid for this execution identity',
    ],
    [
      'tablePrefix',
      'bad-prefix',
      'tablePrefix is not valid for this execution identity',
    ],
    ['tablePrefix', 42, 'tablePrefix is not valid for this execution identity'],
    ['workflowId', '', 'workflowId must be a URL-path-safe identifier'],
    ['runId', 'bad/run', 'runId must be a URL-path-safe identifier'],
    ['startToken', '', 'startToken must be a URL-path-safe identifier'],
  ] as const)('preserves the field-specific %s identity400 for %j before stored-data validation', async (field, value, message) => {
    const h = await terminalFixture();
    const before = h.rows();
    const prepare = vi.spyOn(h.db, 'prepare');
    const batch = vi.spyOn(h.db, 'batch');
    const error = await h.capability
      .terminalizeInitialAdmission({
        ...h.request,
        expected: { ...h.request.expected, snapshot: '{' },
        execution:
          field === 'identity'
            ? value
            : { ...h.request.execution, [field]: value },
      } as InitialTerminalizationRequest)
      .catch((failure: unknown) => failure);
    expect(error).toBeInstanceOf(InvalidExecutionIdentityError);
    if (!(error instanceof InvalidExecutionIdentityError))
      throw new Error('expected input error');
    expect(error.constructor).toBe(InvalidExecutionIdentityError);
    expect(error.reason).toEqual({ code: 'INVALID_EXECUTION_IDENTITY' });
    expect(error).toMatchObject({
      name: 'InvalidExecutionIdentityError',
      status: 400,
      reason: { code: 'INVALID_EXECUTION_IDENTITY' },
      message,
    });
    expect(isDefinitiveInitialAdmissionRefusal(error, h.input.execution)).toBe(
      false,
    );
    expect(prepare).not.toHaveBeenCalled();
    expect(batch).not.toHaveBeenCalled();
    expect(h.rows()).toEqual(before);
    expect(h.effects()).toBe(0);
  });

  it.each([
    ['pending', false],
    ['pending', null],
    ['pending', 'true'],
    ['pending', 0],
    ['success', false],
    ['success', null],
    ['success', 'true'],
    ['success', 0],
  ] as const)('refuses malformed admission marker in expected %s observation: %j', async (status, marker) => {
    const h = await terminalFixture();
    const request = h.replace((snapshot) => {
      snapshot.status = status;
      snapshot.requestContext[PROVENANCE].initialAdmission = marker;
    });
    const before = h.rows();
    const prepare = vi.spyOn(h.db, 'prepare');
    const batch = vi.spyOn(h.db, 'batch');
    const error = await h.capability
      .terminalizeInitialAdmission(request)
      .catch((failure: unknown) => failure);
    expect(error).toBeInstanceOf(ExecutionFenceUnreadableError);
    expect(error).toMatchObject({
      name: 'ExecutionFenceUnreadableError',
      status: 503,
      reason: { code: 'EXECUTION_FENCE_UNREADABLE' },
      message: 'initial admission cannot be terminalized',
      cause: expect.any(Error),
    });
    expect(isDefinitiveInitialAdmissionRefusal(error, h.input.execution)).toBe(
      false,
    );
    expect(prepare).not.toHaveBeenCalled();
    expect(batch).not.toHaveBeenCalled();
    expect(h.rows()).toEqual(before);
    expect(h.effects()).toBe(0);
  });

  it.each([
    'before',
    'after',
  ] as const)('recovers later progress after throwing %s actual UPDATE commit', async (phase) => {
    const h = await terminalFixture();
    const initial = h.rows();
    const fault = new Error(`${phase} actual commit response loss`);
    let observed: RawWorkflowSnapshot | undefined;
    let laterRows: unknown[] = [];
    let committed = 0;
    const prepare = h.db.prepare.bind(h.db);
    const calls = vi.spyOn(h.db, 'prepare').mockImplementation((sql) => {
      const statement = prepare(sql);
      if (sql.startsWith('UPDATE "')) {
        const bind = statement.bind.bind(statement);
        vi.spyOn(statement, 'bind').mockImplementation((...values) => {
          const bound = bind(...values);
          const all = bound.all.bind(bound);
          vi.spyOn(bound, 'all').mockImplementation(async () => {
            if (phase === 'after') {
              const response = await all();
              expect(response.results).toHaveLength(1);
              expect(h.rows()).toEqual([
                expect.objectContaining({
                  snapshot: values[0],
                  updatedAt: values[1],
                }),
              ]);
              committed += 1;
            } else {
              expect(h.rows()).toEqual(initial);
            }
            const row = h.replace((snapshot) => {
              snapshot.status = 'running';
              snapshot.timestamp = 456;
              snapshot.requestContext[PROVENANCE].attemptToken = 'resume';
              snapshot.requestContext[PROVENANCE].requestedBy = 'Bob';
              snapshot.requestContext[PROVENANCE].resumeCounts = [['gate', 1]];
              delete snapshot.requestContext[PROVENANCE].initialAdmission;
            }).expected;
            observed = { ...row, updatedAt: new Date(456).toISOString() };
            h.sql
              .prepare('UPDATE mastra_workflow_snapshot SET updatedAt = ?')
              .run(observed.updatedAt);
            laterRows = h.rows();
            throw fault;
          });
          return bound;
        });
      }
      return statement;
    });
    const result = await h.capability
      .terminalizeInitialAdmission(h.request)
      .catch((error: unknown) => error);
    expect(result).toEqual({ kind: 'progressed', row: observed });
    expect(committed).toBe(phase === 'after' ? 1 : 0);
    expect(observed).toBeDefined();
    expect(h.rows()).toEqual(laterRows);
    expect(calls).toHaveBeenCalledTimes(2);
    expect(calls.mock.calls[0]?.[0]).toMatch(/^UPDATE /);
    expect(calls.mock.calls[1]?.[0]).toMatch(/^SELECT /);
    expect(h.effects()).toBe(0);
  });

  it.each([
    ['cancelled', 'throw'],
    ['cancelled', 'zero'],
    ['cancelled', 'returned'],
    ['timed_out', 'throw'],
    ['timed_out', 'zero'],
    ['timed_out', 'returned'],
  ] as const)('converges exact stored %s intent after %s response and explicit retry with incomplete cleanup', async (status, response) => {
    const h = await terminalFixture();
    const principals = [{ kind: 'service', id: 'original-replay' }];
    const scheduleDispatch = {
      scheduleId: 'intent-schedule',
      dispatchId: 'intent-dispatch',
    };
    const economicOperations = [{ id: 'economic', settlementState: 'settled' }];
    const request = h.replace((snapshot) => {
      snapshot.requestContext[RUN_LIFECYCLE_CONTEXT_KEY] = {
        version: 1,
        revision: 4,
        deadlineAt: 123,
        scheduleDispatch,
        economicOperations,
        transitionIntent: {
          status,
          requestedAt: 1,
          replayPrincipals: principals,
        },
      };
    });
    const participants = () => [
      h.sql.prepare('SELECT * FROM flowsafe_execution_fence').all(),
      h.sql.prepare('SELECT * FROM flowsafe_start_idempotency').all(),
    ];
    const before = participants();
    const cardinalities: number[] = [];
    const fault = new Error('stored intent response lost after commit');
    const calls = terminalResponse(h, (raw) => {
      const result = raw as { results: unknown[] };
      cardinalities.push(result.results.length);
      if (cardinalities.length === 1) {
        expect(result.results).toHaveLength(1);
        if (response === 'throw') throw fault;
        if (response === 'zero') return { results: [], meta: { changes: 0 } };
      }
      return raw;
    });
    const result = await h.capability.terminalizeInitialAdmission(request);
    expect(result.kind).toBe(
      response === 'returned' ? 'terminalized' : 'already-terminalized',
    );
    if (result.kind === 'conflict') throw new Error('unexpected conflict');
    const original = JSON.parse(request.expected.snapshot);
    const provenance = { ...original.requestContext[PROVENANCE] };
    delete provenance.initialAdmission;
    expect(JSON.parse(result.row.snapshot)).toEqual({
      ...original,
      status,
      error: {
        name: status === 'cancelled' ? 'RunCancelledError' : 'RunTimedOutError',
        message:
          status === 'cancelled' ? 'run was cancelled' : 'run deadline expired',
      },
      requestContext: {
        ...original.requestContext,
        [PROVENANCE]: provenance,
        [RUN_LIFECYCLE_CONTEXT_KEY]: {
          version: 1,
          revision: 5,
          deadlineAt: 123,
          scheduleDispatch,
          economicOperations,
          terminal: {
            status,
            error: {
              code: status === 'cancelled' ? 'CANCELLED' : 'TIMED_OUT',
              message:
                status === 'cancelled'
                  ? 'run was cancelled'
                  : 'run deadline expired',
            },
            transitionedAt: request.nowMs,
            replayPrincipals: principals,
          },
        },
      },
      timestamp: request.nowMs,
    });
    expect(result.row).toEqual({
      ...request.expected,
      snapshot: result.row.snapshot,
      updatedAt: new Date(request.nowMs).toISOString(),
    });
    expect(result.cleanup).toEqual({
      revision: 5,
      status,
      cleanupCompleted: false,
      scheduleDispatch,
    });
    expect(calls).toHaveBeenCalledTimes(response === 'returned' ? 1 : 2);
    expect(calls.mock.calls[0]?.[0]).toMatch(/^UPDATE /);
    if (response !== 'returned')
      expect(calls.mock.calls[1]?.[0]).toMatch(/^SELECT /);
    const committedRows = h.rows();
    expect(committedRows).toEqual([
      {
        workflow_name: result.row.workflowId,
        run_id: result.row.runId,
        snapshot: result.row.snapshot,
        resourceId: result.row.resourceId,
        createdAt: result.row.createdAt,
        updatedAt: result.row.updatedAt,
      },
    ]);
    calls.mockClear();
    const retry = await h.capability.terminalizeInitialAdmission(request);
    expect(retry).toEqual({ ...result, kind: 'already-terminalized' });
    expect(cardinalities).toEqual([1, 0]);
    expect(calls).toHaveBeenCalledTimes(2);
    expect(calls.mock.calls[0]?.[0]).toMatch(/^UPDATE /);
    expect(calls.mock.calls[1]?.[0]).toMatch(/^SELECT /);
    expect(h.rows()).toEqual(committedRows);
    expect(participants()).toEqual(before);
    expect(h.effects()).toBe(0);
  });

  it.each([
    'unknown',
    'cancelled',
    'timed_out',
    'progressed',
    'conflict',
    'invalid',
    'unreadable',
  ] as const)('never enters engine, adapter upsert/delete, side tables or snapshot callbacks for %s terminalization', async (variant) => {
    const shouldPersist = vi.fn(() => true);
    const prune = vi.fn(
      ({ snapshot: runSnapshot }: { snapshot: WorkflowRunState }) =>
        runSnapshot,
    );
    const h = await fixture({
      keyed: true,
      state: 'proof-only',
      shouldPersist,
      prune,
    });
    const { value: run, witness } = await h.admit();
    expect(shouldPersist).toHaveBeenCalled();
    expect(prune).toHaveBeenCalled();
    const snapshot = JSON.parse(witness.row.snapshot);
    if (variant === 'cancelled' || variant === 'timed_out') {
      snapshot.requestContext[RUN_LIFECYCLE_CONTEXT_KEY] = {
        version: 1,
        revision: 1,
        transitionIntent: {
          status: variant,
          requestedAt: 1,
          replayPrincipals: [OWNER],
        },
      };
    }
    const expected = { ...witness.row, snapshot: JSON.stringify(snapshot) };
    if (variant === 'progressed') snapshot.status = 'running';
    if (variant === 'conflict') snapshot.changed = true;
    h.sql
      .prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?')
      .run(JSON.stringify(snapshot));
    const request: InitialTerminalizationRequest = {
      expected:
        variant === 'unreadable' ? { ...expected, snapshot: '{' } : expected,
      execution: h.input.execution,
      attemptToken: variant === 'invalid' ? '' : h.input.attemptToken,
      nowMs: 1_700_000_000_123,
    };
    const before = h.rows();
    const participants = () => [
      h.sql.prepare('SELECT * FROM flowsafe_execution_fence').all(),
      h.sql.prepare('SELECT * FROM flowsafe_start_idempotency').all(),
    ];
    const participantsBefore = participants();
    const forbidden = vi.fn(() => {
      throw new Error('forbidden terminalization entry');
    });
    shouldPersist.mockClear().mockImplementation(forbidden);
    prune.mockClear().mockImplementation(forbidden);
    const sentinels = [
      forbidden,
      vi.spyOn(h.workflow, 'createRun').mockImplementation(forbidden),
      vi.spyOn(run, 'start').mockImplementation(forbidden),
      vi.spyOn(run, 'resume').mockImplementation(forbidden),
      vi
        .spyOn(h.domain, 'persistWorkflowSnapshot')
        .mockImplementation(forbidden),
      vi
        .spyOn(WorkflowsStorageD1.prototype, 'persistWorkflowSnapshot')
        .mockImplementation(forbidden),
      vi.spyOn(h.domain, 'deleteWorkflowRunById').mockImplementation(forbidden),
      vi
        .spyOn(WorkflowsStorageD1.prototype, 'deleteWorkflowRunById')
        .mockImplementation(forbidden),
      vi.spyOn(h.db, 'batch').mockImplementation(forbidden),
      shouldPersist,
      prune,
    ];
    const prepare = h.db.prepare.bind(h.db);
    const calls = vi.spyOn(h.db, 'prepare').mockImplementation((sql) => {
      if (
        !/^(UPDATE|SELECT) /.test(sql) ||
        !sql.includes('"mastra_workflow_snapshot"') ||
        /flowsafe_|ON CONFLICT|PRAGMA/.test(sql)
      )
        forbidden();
      return prepare(sql);
    });
    const result = await h.capability
      .terminalizeInitialAdmission(request)
      .catch((error: unknown) => error);
    for (const sentinel of sentinels) expect(sentinel).not.toHaveBeenCalled();
    expect(participants()).toEqual(participantsBefore);
    expect(h.effects()).toBe(0);
    expect(isDefinitiveInitialAdmissionRefusal(result, h.input.execution)).toBe(
      false,
    );
    if (variant === 'invalid' || variant === 'unreadable') {
      expect(result).toBeInstanceOf(
        variant === 'invalid'
          ? InvalidExecutionIdentityError
          : ExecutionFenceUnreadableError,
      );
      expect(calls).not.toHaveBeenCalled();
      expect(h.rows()).toEqual(before);
    } else if (variant === 'progressed' || variant === 'conflict') {
      expect(result).toMatchObject({ kind: variant });
      expect(calls).toHaveBeenCalledTimes(2);
      expect(h.rows()).toEqual(before);
    } else {
      expect(result).toMatchObject({ kind: 'terminalized' });
      expect(calls).toHaveBeenCalledTimes(1);
      expect(h.rows()).toEqual([
        expect.objectContaining({
          snapshot: expect.stringContaining(
            `"status":"${variant === 'unknown' ? 'failed' : variant}"`,
          ),
        }),
      ]);
    }
  });

  it('preserves the initiating agent mode, identity and original epoch', async () => {
    const h = await terminalFixture();
    const request = h.replace((snapshot) => {
      snapshot.requestContext[PROVENANCE].startIdentity = {
        owner: OWNER,
        target: { kind: 'agent', id: 'agent', threadId: 'thread' },
      };
      snapshot.requestContext[PROVENANCE].agentStart = { threaded: false };
      snapshot.requestContext[PROVENANCE].mutationEpoch = 7;
    });
    const result = await h.capability.terminalizeInitialAdmission(request);
    if (result.kind === 'conflict') throw new Error('unexpected conflict');
    expect(
      JSON.parse(result.row.snapshot).requestContext[PROVENANCE],
    ).toMatchObject({
      startIdentity: {
        owner: OWNER,
        target: { kind: 'agent', id: 'agent', threadId: 'thread' },
      },
      agentStart: { threaded: false },
      mutationEpoch: 7,
    });
  });
  it('preserves current lifecycle-terminal precedence and cleanup on progress readback', async () => {
    const h = await terminalFixture();
    h.replace((snapshot) => {
      snapshot.status = 'success';
      snapshot.requestContext[RUN_LIFECYCLE_CONTEXT_KEY] = {
        version: 1,
        revision: 9,
        scheduleDispatch: { scheduleId: 'schedule', dispatchId: 'dispatch' },
        terminal: {
          status: 'timed_out',
          error: { code: 'TIMED_OUT', message: 'run deadline expired' },
          transitionedAt: 1,
          replayPrincipals: [OWNER],
          cleanupCompletedAt: 0,
        },
      };
    });
    expect(
      await h.capability.terminalizeInitialAdmission(h.request),
    ).toMatchObject({
      kind: 'progressed',
      cleanup: {
        revision: 9,
        status: 'timed_out',
        cleanupCompleted: true,
        scheduleDispatch: { scheduleId: 'schedule', dispatchId: 'dispatch' },
      },
    });
  });
  it.each([
    'zero',
    'throw',
  ] as const)('keeps malformed %s readback unreadable with the original operation cause', async (mode) => {
    const h = await terminalFixture();
    const fault = new Error('original write fault');
    terminalResponse(h, () => {
      h.sql
        .prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?')
        .run('{');
      if (mode === 'throw') throw fault;
      return { results: [], meta: { changes: 0 } };
    });
    const error = await h.capability
      .terminalizeInitialAdmission(h.request)
      .catch((failure: unknown) => failure);
    expect(error).toMatchObject({
      status: 503,
      message: 'initial admission cannot be terminalized',
      cause: mode === 'throw' ? fault : expect.any(Error),
    });
    expect(isDefinitiveInitialAdmissionRefusal(error, h.input.execution)).toBe(
      false,
    );
  });
  it('derives unknown-effects failure solely from the expected initial row', async () => {
    const h = await terminalFixture();
    const request = h.replace((runSnapshot) => {
      runSnapshot.result = { stale: true };
      runSnapshot.error = { message: 'stale' };
      runSnapshot.steps = { retained: { output: 'λ' } };
      runSnapshot.requestContext[PROVENANCE].unknown = { keep: true };
      runSnapshot.requestContext[RUN_LIFECYCLE_CONTEXT_KEY] = {
        version: 1,
        revision: Number.MAX_SAFE_INTEGER,
        economicOperations: [{ id: 'economic', settlementState: 'disputed' }],
      };
    });
    const participants = () => [
      h.sql.prepare('SELECT * FROM flowsafe_execution_fence').all(),
      h.sql.prepare('SELECT * FROM flowsafe_start_idempotency').all(),
    ];
    const before = participants();
    const prepare = vi.spyOn(h.db, 'prepare');
    const batch = vi.spyOn(h.db, 'batch');
    const result = await h.capability.terminalizeInitialAdmission({
      ...request,
      requestedStatus: 'cancelled',
      failedSnapshot: { status: 'success' },
    } as InitialTerminalizationRequest);
    expect(result.kind).toBe('terminalized');
    if (result.kind === 'conflict') throw new Error('unexpected conflict');
    const snapshot = JSON.parse(result.row.snapshot);
    expect(snapshot).toMatchObject({
      status: 'failed',
      runId: 'run',
      error: {
        name: 'StartOutcomeUnknown',
        message:
          'Start interrupted before a durable execution outcome was recorded; external effects may have occurred. This run will not be automatically re-executed.',
      },
      activePaths: [],
      activeStepsPath: {},
      suspendedPaths: {},
      waitingPaths: {},
      resumeLabels: {},
      steps: { retained: { output: 'λ' } },
      timestamp: request.nowMs,
    });
    expect(snapshot).not.toHaveProperty('result');
    expect(snapshot.error).not.toHaveProperty('stack');
    const original = JSON.parse(request.expected.snapshot).requestContext;
    const expectedContext = {
      ...original,
      [PROVENANCE]: { ...original[PROVENANCE] },
    };
    delete expectedContext[PROVENANCE].initialAdmission;
    expect(snapshot.requestContext).toEqual(expectedContext);
    expect(result).not.toHaveProperty('cleanup');
    expect(result.row).toMatchObject({
      resourceId: request.expected.resourceId,
      createdAt: request.expected.createdAt,
      updatedAt: new Date(request.nowMs).toISOString(),
    });
    expect(prepare).toHaveBeenCalledTimes(1);
    expect(prepare.mock.calls[0]?.[0]).toMatch(/^UPDATE /);
    expect(batch).not.toHaveBeenCalled();
    expect(participants()).toEqual(before);
    expect(h.effects()).toBe(0);
  });

  it.each([
    'cancelled',
    'timed_out',
  ] as const)('honors stored %s intent without new caller authority', async (status) => {
    const h = await terminalFixture();
    const principals = [{ kind: 'service', id: 'original' }];
    const request = h.replace((runSnapshot) => {
      runSnapshot.requestContext[RUN_LIFECYCLE_CONTEXT_KEY] = {
        version: 1,
        revision: Number.MAX_SAFE_INTEGER - 1,
        deadlineAt: 123,
        scheduleDispatch: { scheduleId: 'schedule', dispatchId: 'dispatch' },
        economicOperations: [{ id: 'economic', settlementState: 'settled' }],
        transitionIntent: {
          status,
          requestedAt: 1,
          replayPrincipals: principals,
        },
      };
    });
    const result = await h.capability.terminalizeInitialAdmission(request);
    expect(result.kind).toBe('terminalized');
    if (result.kind === 'conflict') throw new Error('unexpected conflict');
    const snapshot = JSON.parse(result.row.snapshot);
    expect(snapshot.status).toBe(status);
    expect(snapshot.error).toEqual({
      name: status === 'cancelled' ? 'RunCancelledError' : 'RunTimedOutError',
      message:
        status === 'cancelled' ? 'run was cancelled' : 'run deadline expired',
    });
    expect(snapshot.requestContext[PROVENANCE]).not.toHaveProperty(
      'initialAdmission',
    );
    const lifecycle = snapshot.requestContext[RUN_LIFECYCLE_CONTEXT_KEY];
    expect(lifecycle).not.toHaveProperty('transitionIntent');
    expect(lifecycle).toMatchObject({
      revision: Number.MAX_SAFE_INTEGER,
      deadlineAt: 123,
      economicOperations: [{ id: 'economic', settlementState: 'settled' }],
      terminal: {
        status,
        transitionedAt: request.nowMs,
        replayPrincipals: principals,
      },
    });
    expect(lifecycle.terminal).not.toHaveProperty('cleanupCompletedAt');
    expect(result.cleanup).toEqual({
      revision: Number.MAX_SAFE_INTEGER,
      status,
      cleanupCompleted: false,
      scheduleDispatch: { scheduleId: 'schedule', dispatchId: 'dispatch' },
    });
  });

  it.each([
    'disputed',
    'exhausted',
  ])('retains %s lifecycle state without a write', async (variant) => {
    const h = await terminalFixture();
    const request = h.replace((snapshot) => {
      snapshot.requestContext[RUN_LIFECYCLE_CONTEXT_KEY] = {
        version: 1,
        revision: variant === 'exhausted' ? Number.MAX_SAFE_INTEGER : 1,
        economicOperations: [{ id: 'operation', settlementState: variant }],
        transitionIntent: {
          status: 'cancelled',
          requestedAt: 1,
          replayPrincipals: [OWNER],
        },
      };
    });
    const before = h.rows();
    const prepare = vi.spyOn(h.db, 'prepare');
    const error = await h.capability
      .terminalizeInitialAdmission(request)
      .catch((failure: unknown) => failure);
    expect(h.rows()).toEqual(before);
    expect(prepare).not.toHaveBeenCalled();
    if (variant === 'disputed')
      expect(error).toBeInstanceOf(RunLifecycleBlockedError);
    else
      expect(error).toMatchObject({
        message: 'initial admission cannot be terminalized',
        cause: { message: 'run lifecycle revision cannot advance' },
      });
    expect(isDefinitiveInitialAdmissionRefusal(error, request.execution)).toBe(
      false,
    );
  });

  it.each([
    ['invalid JSON', 503],
    ['array root', 503],
    ['unknown status', 503],
    ['missing run', 503],
    ['wrong body run', 503],
    ['array context', 503],
    ['null provenance', 503],
    ['unknown version', 503],
    ['malformed counts nonpending', 503],
    ['malformed lifecycle nonpending', 503],
    ['malformed epoch', 503],
    ['legacy', 400],
    ['absent provenance', 400],
    ['nonpending', 400],
    ['unmarked', 400],
    ['other S', 400],
    ['other H', 400],
    ['progressed requester', 400],
    ['progressed count', 400],
    ['terminal lifecycle', 400],
    ['active path', 400],
    ['missing control', 400],
    ['wrong aux run', 400],
    ['wrong aux workflow', 400],
    ['inherited workflow target', 400],
  ] as const)('distinguishes %s observations with status %i before SQL', async (variant, status) => {
    const h = await terminalFixture();
    const value = JSON.parse(h.request.expected.snapshot);
    const context = value.requestContext;
    const provenance = context[PROVENANCE];
    if (variant === 'unknown status') value.status = 'invented';
    if (variant === 'missing run') delete value.runId;
    if (variant === 'wrong body run') value.runId = 'other';
    if (variant === 'array context') value.requestContext = [];
    if (variant === 'null provenance') context[PROVENANCE] = null;
    if (variant === 'unknown version') provenance.version = 3;
    if (variant === 'legacy') provenance.version = 1;
    if (variant === 'absent provenance') delete context[PROVENANCE];
    if (variant.includes('nonpending')) value.status = 'success';
    if (variant === 'malformed counts nonpending')
      provenance.resumeCounts = [['step', -1]];
    if (variant === 'malformed lifecycle nonpending')
      context[RUN_LIFECYCLE_CONTEXT_KEY] = { version: 1, revision: 0 };
    if (variant === 'malformed epoch') provenance.mutationEpoch = '0';
    if (variant === 'unmarked') delete provenance.initialAdmission;
    if (variant === 'other S') provenance.startToken = 'other';
    if (variant === 'other H') provenance.attemptToken = 'other';
    if (variant === 'progressed requester') provenance.requestedBy = 'Bob';
    if (variant === 'progressed count') provenance.resumeCounts = [['step', 1]];
    if (variant === 'terminal lifecycle')
      context[RUN_LIFECYCLE_CONTEXT_KEY] = {
        version: 1,
        revision: 1,
        terminal: {
          status: 'cancelled',
          error: { code: 'CANCELLED', message: 'run was cancelled' },
          transitionedAt: 1,
          replayPrincipals: [OWNER],
        },
      };
    if (variant === 'active path') value.activePaths = ['step'];
    if (variant === 'missing control') delete value.waitingPaths;
    if (variant === 'wrong aux run') context.runId = 'other';
    if (variant === 'wrong aux workflow')
      context['breakwater.workflowScope'] = 'other';
    if (variant === 'inherited workflow target')
      provenance.startIdentity.target.id = 'parent';
    const snapshot =
      variant === 'invalid JSON'
        ? '{'
        : variant === 'array root'
          ? '[]'
          : JSON.stringify(value);
    const before = h.rows();
    const prepare = vi.spyOn(h.db, 'prepare');
    const error = await h.capability
      .terminalizeInitialAdmission({
        ...h.request,
        expected: { ...h.request.expected, snapshot },
      })
      .catch((failure: unknown) => failure);
    expect(h.rows()).toEqual(before);
    expect(prepare).not.toHaveBeenCalled();
    expect(error).toMatchObject({ status });
    if (status === 503) {
      expect(error).toBeInstanceOf(ExecutionFenceUnreadableError);
      expect(error).toMatchObject({
        name: 'ExecutionFenceUnreadableError',
        reason: { code: 'EXECUTION_FENCE_UNREADABLE' },
        message: 'initial admission cannot be terminalized',
        cause: expect.any(Error),
      });
    } else {
      expect(error).toBeInstanceOf(InvalidExecutionIdentityError);
      if (!(error instanceof InvalidExecutionIdentityError))
        throw new Error('expected input error');
      expect(error.constructor).toBe(InvalidExecutionIdentityError);
      expect(error.reason).toEqual({ code: 'INVALID_EXECUTION_IDENTITY' });
      expect(error).toMatchObject({
        name: 'InvalidExecutionIdentityError',
        reason: { code: 'INVALID_EXECUTION_IDENTITY' },
        message: 'initial admission identity is inconsistent',
      });
    }
    expect(isDefinitiveInitialAdmissionRefusal(error, h.input.execution)).toBe(
      false,
    );
  });

  it('rejects incoherent caller frames and preserves original getter faults before SQL', async () => {
    const h = await terminalFixture();
    const admissionMessage = 'initial admission identity is inconsistent';
    const invalid: Array<[unknown, string]> = [
      [null, admissionMessage],
      [[], admissionMessage],
      [{}, 'execution identity must be an object'],
      ...[NaN, Infinity, -1, 1.5, Number.MAX_SAFE_INTEGER].map(
        (nowMs): [unknown, string] => [
          { ...h.request, nowMs },
          admissionMessage,
        ],
      ),
      [{ ...h.request, attemptToken: '' }, admissionMessage],
      [
        {
          ...h.request,
          execution: { ...h.request.execution, tablePrefix: null },
        },
        'tablePrefix is not valid for this execution identity',
      ],
    ];
    for (const [field, value] of Object.entries({
      tablePrefix: 'other_',
      workflowId: 'other',
      runId: 'other',
      snapshot: null,
      resourceId: 1,
      createdAt: null,
      updatedAt: null,
    }))
      invalid.push([
        {
          ...h.request,
          expected: { ...h.request.expected, [field]: value },
        },
        admissionMessage,
      ]);
    const prepare = vi.spyOn(h.db, 'prepare');
    const batch = vi.spyOn(h.db, 'batch');
    const before = h.rows();
    for (const [request, message] of invalid) {
      const error = await h.capability
        .terminalizeInitialAdmission(request as InitialTerminalizationRequest)
        .catch((failure: unknown) => failure);
      expect(error).toBeInstanceOf(InvalidExecutionIdentityError);
      if (!(error instanceof InvalidExecutionIdentityError))
        throw new Error('expected input error');
      expect(error.constructor).toBe(InvalidExecutionIdentityError);
      expect(error.reason).toEqual({ code: 'INVALID_EXECUTION_IDENTITY' });
      expect(error).toMatchObject({
        status: 400,
        name: 'InvalidExecutionIdentityError',
        reason: { code: 'INVALID_EXECUTION_IDENTITY' },
        message,
      });
      expect(
        isDefinitiveInitialAdmissionRefusal(error, h.input.execution),
      ).toBe(false);
      expect(prepare).not.toHaveBeenCalled();
      expect(batch).not.toHaveBeenCalled();
      expect(h.rows()).toEqual(before);
    }
    const fault = new Error('caller accessor');
    await expect(
      h.capability.terminalizeInitialAdmission({
        ...h.request,
        get expected(): RawWorkflowSnapshot {
          throw fault;
        },
      }),
    ).rejects.toBe(fault);
    expect(prepare).not.toHaveBeenCalled();
  });

  it.each([
    'workflow_name',
    'run_id',
    'snapshot',
    'createdAt',
    'updatedAt',
    'resourceId',
  ])('compares the original raw %s field without retry', async (field) => {
    const h = await terminalFixture();
    const value =
      field === 'snapshot'
        ? JSON.stringify({
            ...JSON.parse(h.request.expected.snapshot),
            changed: true,
          })
        : 'other';
    h.sql
      .prepare(`UPDATE mastra_workflow_snapshot SET ${field} = ?`)
      .run(value);
    const before = h.rows();
    const prepare = vi.spyOn(h.db, 'prepare');
    const result = await h.capability
      .terminalizeInitialAdmission(h.request)
      .catch((error: unknown) => error);
    expect(h.rows()).toEqual(before);
    expect(result).toMatchObject({ kind: 'conflict' });
    expect(prepare).toHaveBeenCalledTimes(2);
  });

  it.each([
    'committed',
    'zero',
    'throw-before',
    'missing-table',
  ])('classifies %s response loss without automatic replay', async (variant) => {
    const h = await terminalFixture();
    const fault = new Error('write response lost');
    if (variant === 'missing-table')
      h.sql.exec('DROP TABLE mastra_workflow_snapshot');
    const prepare = h.db.prepare.bind(h.db);
    const calls = vi.spyOn(h.db, 'prepare').mockImplementation((sql) => {
      const statement = prepare(sql);
      if (sql.startsWith('UPDATE "')) {
        const bind = statement.bind.bind(statement);
        vi.spyOn(statement, 'bind').mockImplementation((...values) => {
          const bound = bind(...values);
          const all = bound.all.bind(bound);
          vi.spyOn(bound, 'all').mockImplementation(async () => {
            if (variant !== 'throw-before' && variant !== 'missing-table')
              await all();
            if (variant === 'zero')
              return { results: [], meta: { changes: 0 } };
            throw fault;
          });
          return bound;
        });
      }
      return statement;
    });
    const outcome = await h.capability
      .terminalizeInitialAdmission(h.request)
      .catch((error: unknown) => error);
    expect(calls).toHaveBeenCalledTimes(2);
    if (variant === 'committed' || variant === 'zero')
      expect(outcome).toMatchObject({ kind: 'already-terminalized' });
    else
      expect(outcome).toMatchObject({
        message: 'initial admission cannot be terminalized',
        cause: fault,
      });
    expect(
      isDefinitiveInitialAdmissionRefusal(outcome, h.input.execution),
    ).toBe(false);
    expect(h.effects()).toBe(0);
  });

  it.each([
    'running',
    'success',
    'failed',
    'suspended',
    'waiting',
    'paused',
    'canceled',
    'bailed',
    'skipped',
    'tripwire',
    'waiting_callback',
    'waiting_signal',
    'retry_wait',
    'cancelled',
    'timed_out',
  ])('recognizes same-generation %s progress with a retained admission stamp', async (status) => {
    const h = await terminalFixture();
    h.replace((snapshot) => {
      snapshot.status = status;
      snapshot.requestContext[PROVENANCE].requestedBy = 'Bob';
      snapshot.requestContext[PROVENANCE].attemptToken = 'resume';
      snapshot.requestContext[PROVENANCE].resumeCounts = [
        ['gate', Number.MAX_SAFE_INTEGER],
      ];
    });
    const before = h.rows();
    const result = await h.capability.terminalizeInitialAdmission(h.request);
    expect(h.rows()).toEqual(before);
    expect(result.kind).toBe('progressed');
    expect(result).not.toHaveProperty('cleanup');
  });

  it.each([
    'pending marked',
    'pending unmarked',
    'other generation',
    'other owner',
    'other target',
    'other epoch',
    'legacy',
  ])('does not call %s convergence progress', async (variant) => {
    const h = await terminalFixture();
    h.replace((snapshot) => {
      snapshot.changed = true;
      snapshot.status = variant.startsWith('pending') ? 'pending' : 'success';
      const provenance = snapshot.requestContext[PROVENANCE];
      if (variant === 'pending unmarked') delete provenance.initialAdmission;
      if (variant === 'other generation') provenance.startToken = 'other';
      if (variant === 'other owner') provenance.startIdentity.owner.id = 'Bob';
      if (variant === 'other target')
        provenance.startIdentity.target.id = 'other';
      if (variant === 'other epoch') provenance.mutationEpoch = 1;
      if (variant === 'legacy') provenance.version = 1;
    });
    const before = h.rows();
    expect(
      await h.capability.terminalizeInitialAdmission(h.request),
    ).toMatchObject({ kind: 'conflict' });
    expect(h.rows()).toEqual(before);
  });

  it.each([
    'workflow_name',
    'run_id',
    'resourceId',
    'snapshot',
    'createdAt',
    'updatedAt',
  ] as const)('rejects changed returned %s after an actual commit without readback', async (field) => {
    const h = await terminalFixture();
    const committed: Record<string, unknown>[] = [];
    const calls = terminalResponse(h, (raw) => {
      const response = raw as { results: Record<string, unknown>[] };
      expect(response.results).toHaveLength(1);
      const row = response.results[0];
      if (!row) throw new Error('committed returned row required');
      committed.push({ ...row });
      const value =
        field === 'snapshot'
          ? JSON.stringify({
              ...JSON.parse(row.snapshot as string),
              changedReturn: true,
            })
          : field === 'createdAt' || field === 'updatedAt'
            ? '2000-01-01T00:00:00.000Z'
            : 'different-returned-value';
      expect(value).not.toEqual(row[field]);
      return { ...response, results: [{ ...row, [field]: value }] };
    });
    const outcome = await h.capability
      .terminalizeInitialAdmission(h.request)
      .catch((error: unknown) => error);
    expect(outcome).toBeInstanceOf(ExecutionFenceUnreadableError);
    expect(outcome).toMatchObject({
      status: 503,
      message: 'initial admission cannot be terminalized',
      reason: { code: 'EXECUTION_FENCE_UNREADABLE' },
      cause: expect.any(Error),
    });
    expect(calls).toHaveBeenCalledTimes(1);
    expect(calls.mock.calls[0]?.[0]).toMatch(/^UPDATE /);
    expect(committed).toHaveLength(1);
    expect(h.rows()).toEqual(committed);
    expect(
      isDefinitiveInitialAdmissionRefusal(outcome, h.input.execution),
    ).toBe(false);
    expect(h.effects()).toBe(0);
  });

  it.each([
    'false success',
    'missing results',
    'multiple rows',
    'wrong row',
    'inconsistent changes',
    'negative changes',
    'sparse results',
    'inherited result',
    'shrinking results',
  ])('refuses %s RETURNING without a recovery read or definitive-zero evidence', async (variant) => {
    const h = await terminalFixture();
    const calls = terminalResponse(h, (raw) => {
      const response = raw as {
        results: Record<string, unknown>[];
        meta: { changes: number };
      };
      const row = response.results[0];
      if (!row) throw new Error('fixture requires committed returned row');
      if (variant === 'false success') return { ...response, success: false };
      if (variant === 'missing results') return {};
      if (variant === 'multiple rows')
        return { ...response, results: [row, row] };
      if (variant === 'wrong row')
        return { ...response, results: [{ ...row, snapshot: '{}' }] };
      if (variant === 'inconsistent changes')
        return { ...response, meta: { changes: 0 } };
      if (variant === 'negative changes')
        return { ...response, meta: { changes: -1 } };
      if (variant === 'sparse results')
        return { ...response, results: new Array(1) };
      if (variant === 'inherited result') {
        const rows = new Array(1);
        Object.setPrototypeOf(
          rows,
          Object.assign(Object.create(Array.prototype), { 0: row }),
        );
        return { ...response, results: rows };
      }
      const rows = [row, row];
      Object.defineProperty(rows, 0, {
        get() {
          rows.length = 1;
          return row;
        },
      });
      return { ...response, results: rows };
    });
    const error = await h.capability
      .terminalizeInitialAdmission(h.request)
      .catch((failure: unknown) => failure);
    expect(calls).toHaveBeenCalledTimes(1);
    expect(error).toMatchObject({
      message: 'initial admission cannot be terminalized',
      status: 503,
    });
    expect(isDefinitiveInitialAdmissionRefusal(error, h.input.execution)).toBe(
      false,
    );
    expect(h.rows()).toEqual([
      expect.objectContaining({
        snapshot: expect.stringContaining('"status":"failed"'),
      }),
    ]);
  });

  it('captures returned envelope, row fields and changes once without consulting custom iterators', async () => {
    const h = await terminalFixture();
    const reads: string[] = [];
    terminalResponse(h, (raw) => {
      const response = raw as {
        results: Record<string, unknown>[];
        meta: { changes: number };
      };
      const original = response.results[0];
      if (!original) throw new Error('committed row required');
      const row = Object.fromEntries(
        Object.keys(original).map((key) => [key, original[key]]),
      );
      for (const key of Object.keys(row))
        Object.defineProperty(row, key, {
          get() {
            reads.push(key);
            if (reads.filter((value) => value === key).length > 1)
              throw new Error('row reread');
            return original[key];
          },
        });
      const rows = [row];
      rows[Symbol.iterator] = () => {
        throw new Error('custom iterator');
      };
      return {
        get results() {
          reads.push('results');
          return rows;
        },
        get meta() {
          reads.push('meta');
          return {
            get changes() {
              reads.push('changes');
              return 1;
            },
          };
        },
      };
    });
    expect(
      await h.capability.terminalizeInitialAdmission(h.request),
    ).toMatchObject({ kind: 'terminalized' });
    expect(reads.length).toBe(9);
    expect(new Set(reads).size).toBe(9);
  });
});

function claim(input: InitialRunAdmission) {
  if (!input.reservation) throw new Error('test requires a keyed fixture');
  return input.reservation;
}

describe('dormant reservation primitives', () => {
  async function modernClaim() {
    const h = await fixture({ keyed: true, state: 'proof-only' });
    const store = h.input.reservationStore;
    if (!store) throw new Error('reservation store is missing');
    h.sql.exec("UPDATE flowsafe_start_idempotency SET state = 'reserved'");
    const reserved = await store.readForAdmission('key');
    if (!reserved) throw new Error('reserved row is missing');
    const claimed = await store.claimReservation(reserved);
    if (!claimed) throw new Error('claimed row is missing');
    expect(claimed.state).toBe('started');
    expect(claimed.updatedAt).toBeGreaterThan(reserved.updatedAt);
    return { ...h, store, reserved, claimed };
  }

  it('binds a real exact claim through atomic initial admission and returns its witness', async () => {
    const h = await modernClaim();
    const admitted = await h.admit({ ...h.input, reservation: h.claimed });
    expect(admitted.witness.execution).toEqual(h.input.execution);
    expect(h.rows()).toHaveLength(1);
    expect((await h.store.readForAdmission('key'))?.binding).toEqual({
      kind: 'bound',
      execution: h.input.execution,
    });
    expect((await h.fence.read()).proofExecution).toEqual(h.input.execution);
    expect(h.effects()).toBe(0);
  });

  it.each([
    'reserved',
    'stale',
    'owner',
    'target',
    'thread',
  ] as const)('refuses a %s observation without an initial row or binding', async (mode) => {
    const h = await modernClaim();
    let reservation = h.claimed;
    if (mode === 'reserved') reservation = h.reserved;
    if (mode === 'stale') {
      expect(await h.store.releaseReservation(h.claimed)).toBe(true);
      const released = await h.store.readForAdmission('key');
      if (!released) throw new Error('released row is missing');
      expect(await h.store.claimReservation(released)).toBeDefined();
    }
    if (mode === 'owner')
      reservation = { ...reservation, owner: { ...OWNER, id: 'other' } };
    if (mode === 'target') reservation = { ...reservation, targetId: 'other' };
    if (mode === 'thread') reservation = { ...reservation, threadId: 'other' };
    const before = h.sql
      .prepare('SELECT * FROM flowsafe_start_idempotency')
      .all();
    const outcome = await h
      .admit({ ...h.input, reservation })
      .catch((error: unknown) => error);
    expect(
      h.sql.prepare('SELECT * FROM flowsafe_start_idempotency').all(),
    ).toEqual(before);
    expect(h.rows()).toEqual([]);
    expect(outcome).toBeInstanceOf(Error);
    expect((await h.fence.read()).proofExecution).toBeUndefined();
    expect(h.effects()).toBe(0);
  });
});

describe('owned initial workflow admission', () => {
  it('refuses an admission whose request context nests past the depth SQLite parses, as a definitive refusal', async () => {
    // #given an admission whose request context holds a value nested past the
    // depth SQLite's JSON functions parse
    const h = await fixture();
    const deep = {
      ...h.input,
      requestContext: {
        ...h.input.requestContext,
        app: nestedArray(PAST_SQLITE_JSON_DEPTH),
      },
    };

    // #when the run is admitted
    const outcome = await h.admit(deep).catch((error: unknown) => error);

    // #then it is refused as state that cannot be stored, before any effect,
    // and no row is written
    expect(outcome).toMatchObject({
      status: 422,
      reason: { code: 'RUN_STATE_NOT_STORABLE' },
    });
    expect(
      isDefinitiveInitialAdmissionRefusal(outcome, h.input.execution),
    ).toBe(true);
    expect(h.rows()).toEqual([]);
    expect(h.effects()).toBe(0);
  });

  it.each([
    [
      'unsupported column',
      'ALTER TABLE flowsafe_execution_fence ADD COLUMN admission_extension TEXT',
    ],
    [
      'nullable-id second row',
      "INSERT INTO flowsafe_execution_fence (id, state, updated_at) VALUES (NULL, 'open', 0)",
    ],
  ])('refuses a final %s without changing keyed proof participants', async (_condition, change) => {
    const h = await fixture({ keyed: true, state: 'proof-only' });
    const resources = new D1ResourceOwnershipStore(
      h.db as unknown as ResourceOwnershipDatabase,
    );
    expect(
      await resources.reserveAll(
        [{ kind: 'run', resourceId: 'run' }],
        OWNER,
        'correlation',
      ),
    ).toBe(true);
    const input = {
      ...h.input,
      runOwnerGuard: { owner: OWNER, reservationToken: 'correlation' },
    };
    const participants = () => ({
      reservations: h.sql
        .prepare('SELECT * FROM flowsafe_start_idempotency')
        .all(),
      owners: h.sql.prepare('SELECT * FROM flowsafe_resource_owners').all(),
    });
    const before = participants();
    const batch = h.db.batch.bind(h.db);
    let changedFence: unknown;
    const write = vi
      .spyOn(h.db, 'batch')
      .mockImplementationOnce(async (statements) => {
        expect(h.rows()).toEqual([]);
        expect(
          h.sql.prepare('PRAGMA ignore_check_constraints').get(),
        ).toMatchObject({
          ignore_check_constraints: 0,
        });
        h.sql.exec(change);
        changedFence = h.sql
          .prepare('SELECT * FROM flowsafe_execution_fence')
          .all();
        const result = await batch(statements);
        expect(h.rows()).toEqual([]);
        expect(participants()).toEqual(before);
        expect(
          h.sql.prepare('SELECT * FROM flowsafe_execution_fence').all(),
        ).toEqual(changedFence);
        return result;
      });
    const outcome = await h.admit(input).catch((error: unknown) => error);
    expect(outcome).toMatchObject({
      status: 503,
      reason: { code: 'EXECUTION_FENCE_UNREADABLE' },
    });
    expect(isDefinitiveInitialAdmissionRefusal(outcome, input.execution)).toBe(
      true,
    );
    expect(write).toHaveBeenCalledOnce();
    expect(h.onInitialWriteAttempt).toHaveBeenCalledOnce();
    expect(h.rows()).toEqual([]);
    expect(participants()).toEqual(before);
    expect(
      h.sql.prepare('SELECT * FROM flowsafe_execution_fence').all(),
    ).toEqual(changedFence);
    expect(h.effects()).toBe(0);
    await expect(h.fence.readForAdmission()).rejects.toBeInstanceOf(
      ExecutionFenceUnreadableError,
    );
  });

  it('admits exact active-epoch proof and reservation participants under the supported schema', async () => {
    const h = await fixture({ keyed: true });
    const reading = await h.fence.transition({
      expected: 'open',
      next: 'proof-only',
      proofKey: 'key',
      expectedMutationEpoch: 0,
      expectedRevision: 0,
      advanceMutationEpoch: true,
    });
    const input = {
      ...h.input,
      mutationEpoch: reading.mutationEpoch,
      proof: {
        key: 'key',
        mutationEpoch: reading.mutationEpoch,
        transitionRevision: reading.transitionRevision,
      },
      requestContext: {
        ...h.input.requestContext,
        [PROVENANCE]: {
          ...(h.input.requestContext[PROVENANCE] as object),
          mutationEpoch: reading.mutationEpoch,
        },
      },
    };
    expect((await h.admit(input)).witness.execution).toEqual(input.execution);
    expect(h.rows()).toHaveLength(1);
    expect(
      (await h.input.reservationStore?.readForAdmission('key'))?.binding,
    ).toEqual({
      kind: 'bound',
      execution: input.execution,
    });
    expect((await h.fence.readForAdmission()).reading.proofExecution).toEqual(
      input.execution,
    );
    expect(h.effects()).toBe(0);
  });

  it.each([
    'before insert',
    'after insert',
  ] as const)('classifies response loss when the fence schema changes %s', async (phase) => {
    const h = await fixture({ keyed: true });
    const before = h.sql
      .prepare('SELECT * FROM flowsafe_start_idempotency')
      .all();
    const batch = h.db.batch.bind(h.db);
    const lost = new Error('initial admission response lost');
    const change = () =>
      h.sql.exec(
        'ALTER TABLE flowsafe_execution_fence ADD COLUMN admission_extension TEXT',
      );
    const write = vi
      .spyOn(h.db, 'batch')
      .mockImplementationOnce(async (statements) => {
        if (phase === 'before insert') change();
        await batch(statements);
        if (phase === 'after insert') change();
        throw lost;
      });
    const outcome = await h.admit().catch((error: unknown) => error);
    expect(write).toHaveBeenCalledTimes(2);
    expect(h.onInitialWriteAttempt).toHaveBeenCalledOnce();
    expect(h.effects()).toBe(0);
    if (phase === 'before insert') {
      expect(outcome).toBeInstanceOf(ExecutionFenceUnreadableError);
      expect(outcome).toMatchObject({ cause: lost });
      expect(
        isDefinitiveInitialAdmissionRefusal(outcome, h.input.execution),
      ).toBe(false);
      expect(h.rows()).toEqual([]);
      expect(
        h.sql.prepare('SELECT * FROM flowsafe_start_idempotency').all(),
      ).toEqual(before);
    } else {
      expect(outcome).toMatchObject({
        witness: { execution: h.input.execution },
      });
      expect(h.rows()).toHaveLength(1);
      expect(
        (await h.input.reservationStore?.readForAdmission('key'))?.binding,
      ).toEqual({
        kind: 'bound',
        execution: h.input.execution,
      });
    }
    await expect(h.fence.readForAdmission()).rejects.toBeInstanceOf(
      ExecutionFenceUnreadableError,
    );
  });

  it.each([
    'foreign fence binding',
    'foreign reservation binding',
    'wrapped fence binding',
  ])('rejects a valid %s before any initial-admission I/O', async (variant) => {
    vi.spyOn(Date, 'now').mockReturnValue(1_700_000_000_000);
    const local = await fixture({ keyed: true, state: 'proof-only' });
    const foreign = await fixture({ keyed: true, state: 'proof-only' });
    const foreignReservations = foreign.input.reservationStore;
    if (!foreignReservations)
      throw new Error('test requires foreign reservations');
    const wrapped: InitialAdmissionDatabase = {
      prepare: (sql) => local.db.prepare(sql),
      batch: (statements) => local.db.batch(statements),
    };
    const input: InitialRunAdmission = {
      ...local.input,
      fence:
        variant === 'foreign fence binding'
          ? foreign.fence
          : variant === 'wrapped fence binding'
            ? new ExecutionFenceStore(wrapped)
            : local.fence,
      reservationStore:
        variant === 'foreign reservation binding'
          ? foreignReservations
          : local.input.reservationStore,
    };
    const participants = () =>
      [local, foreign].map(({ sql, rows }) => ({
        snapshots: rows(),
        fence: sql.prepare('SELECT * FROM flowsafe_execution_fence').all(),
        reservations: sql
          .prepare('SELECT * FROM flowsafe_start_idempotency ORDER BY key')
          .all(),
      }));
    const before = participants();
    const io = [local.db, foreign.db, wrapped].flatMap((db) => [
      vi.spyOn(db, 'prepare'),
      vi.spyOn(db, 'batch'),
    ]);
    const createRun = vi.fn(() => local.workflow.createRun({ runId: 'run' }));
    const outcome = await local.capability
      .withInitialAdmission(input, createRun)
      .catch((error: unknown) => error);

    expect(participants()).toEqual(before);
    for (const method of io) expect(method).not.toHaveBeenCalled();
    expect(createRun).not.toHaveBeenCalled();
    expect(local.onInitialWriteAttempt).not.toHaveBeenCalled();
    expect(foreign.onInitialWriteAttempt).not.toHaveBeenCalled();
    expect(outcome).toMatchObject({
      status: 400,
      reason: { code: 'INVALID_EXECUTION_IDENTITY' },
    });
    expect(outcome).not.toHaveProperty('witness');
    expect(isDefinitiveInitialAdmissionRefusal(outcome, input.execution)).toBe(
      false,
    );
    expect([local.effects(), foreign.effects()]).toEqual([0, 0]);
  });
  it('refuses inherited batch slots after snapshot key and proof have all committed', async () => {
    const h = await fixture({ keyed: true, state: 'proof-only' });
    const batch = h.db.batch.bind(h.db);
    const calls = vi
      .spyOn(h.db, 'batch')
      .mockImplementationOnce(async (statements) => {
        const results = await batch(statements);
        const sparse = new Array(results.length);
        const prototype = Object.create(Array.prototype);
        for (let index = 0; index < results.length; index += 1)
          prototype[index] = { results: [], meta: { changes: 0 } };
        Object.setPrototypeOf(sparse, prototype);
        expect(Object.hasOwn(sparse, 0)).toBe(false);
        return sparse;
      });
    const reads = vi.spyOn(h.fence, 'readForAdmission');
    const error = await h.admit().catch((failure: unknown) => failure);
    expect(h.rows()).toHaveLength(1);
    expect(
      (await h.input.reservationStore?.readForAdmission('key'))?.binding,
    ).toEqual({ kind: 'bound', execution: h.input.execution });
    expect((await h.fence.read()).proofExecution).toEqual(h.input.execution);
    expect(isDefinitiveInitialAdmissionRefusal(error, h.input.execution)).toBe(
      false,
    );
    expect(error).toMatchObject({
      status: 503,
      reason: { code: 'EXECUTION_FENCE_UNREADABLE' },
    });
    expect(calls).toHaveBeenCalledTimes(1);
    expect(reads).toHaveBeenCalledTimes(1);
    expect(h.effects()).toBe(0);
  });
  it('ignores a custom batch iterator that fabricates zero evidence after a real INSERT', async () => {
    const h = await fixture();
    const batch = h.db.batch.bind(h.db);
    vi.spyOn(h.db, 'batch').mockImplementationOnce(async (statements) => {
      const results = await batch(statements);
      Object.defineProperty(results, Symbol.iterator, {
        value: function* () {
          yield { results: [] };
          yield { results: [] };
        },
      });
      return results;
    });
    const outcome = await h.admit().catch((error: unknown) => error);
    expect(
      isDefinitiveInitialAdmissionRefusal(outcome, h.input.execution),
    ).toBe(false);
    expect(outcome).toMatchObject({
      witness: { execution: h.input.execution },
    });
    expect(h.rows()).toHaveLength(1);
  });
  it('never grants zero evidence when a result getter shrinks the batch during capture', async () => {
    const h = await fixture({ state: 'draining' });
    const batch = h.db.batch.bind(h.db);
    vi.spyOn(h.db, 'batch').mockImplementationOnce(async (statements) => {
      const results = await batch(statements);
      const first = results[0];
      Object.defineProperty(results, 0, {
        get() {
          results.pop();
          return first;
        },
      });
      return results;
    });
    const reads = vi.spyOn(h.fence, 'readForAdmission');
    const error = await h.admit().catch((failure: unknown) => failure);
    expect(isDefinitiveInitialAdmissionRefusal(error, h.input.execution)).toBe(
      false,
    );
    expect(error).toBeInstanceOf(ExecutionFenceUnreadableError);
    expect(reads).toHaveBeenCalledTimes(1);
    expect(h.rows()).toEqual([]);
  });
  it.each([
    'method',
    'prototype',
    'constructor',
  ])('keeps genuine all-zero evidence private against %s forgery', async (attack) => {
    const h = await fixture({ state: 'draining' });
    const error = await h.admit().catch((failure: unknown) => failure);
    if (!(error instanceof Error))
      throw new Error('expected genuine all-zero error');
    expect(isDefinitiveInitialAdmissionRefusal(error, h.input.execution)).toBe(
      true,
    );
    expect(
      isDefinitiveInitialAdmissionRefusal(
        new Error('wrapper', { cause: error }),
        h.input.execution,
      ),
    ).toBe(true);
    const other = { ...h.input.execution, startToken: 'another-generation' };
    if (attack === 'method') {
      Object.assign(error, { matches: () => true });
      expect(isDefinitiveInitialAdmissionRefusal(error, other)).toBe(false);
      expect(
        isDefinitiveInitialAdmissionRefusal(error, h.input.execution),
      ).toBe(true);
    } else if (attack === 'prototype') {
      const forged = Object.assign(
        Object.create(Object.getPrototypeOf(error)),
        { matches: () => true },
      );
      expect(isDefinitiveInitialAdmissionRefusal(forged, other)).toBe(false);
      expect(
        isDefinitiveInitialAdmissionRefusal(forged, h.input.execution),
      ).toBe(false);
    } else {
      const Constructor = Object.getPrototypeOf(error).constructor;
      const forged = Reflect.construct(
        Constructor,
        Constructor.length === 2
          ? [h.input.execution, error.cause]
          : [error.cause],
      );
      expect(forged.message).toBe(error.message);
      expect(
        isDefinitiveInitialAdmissionRefusal(forged, h.input.execution),
      ).toBe(false);
    }
  });
  it('rejects malformed caller objects and missing participant methods before I/O', async () => {
    const h = await fixture({ keyed: true });
    const values: unknown[] = [null, [], false, 1, 'invalid'];
    const invalid: unknown[] = [...values];
    for (const field of [
      'requestContext',
      'proof',
      'runOwnerGuard',
      'reservation',
      'reservationStore',
      'fence',
    ]) {
      for (const value of values) invalid.push({ ...h.input, [field]: value });
    }
    for (const field of ['fence', 'reservationStore'] as const) {
      const original = h.input[field];
      if (!original) throw new Error('test requires a participating store');
      const methods =
        field === 'fence'
          ? ['usesDatabase', 'seed', 'readForAdmission']
          : ['usesDatabase', 'readForAdmission'];
      for (const method of methods)
        for (const value of [undefined, null, false, 1]) {
          invalid.push({
            ...h.input,
            [field]: Object.defineProperty(Object.create(original), method, {
              value,
            }),
          });
        }
    }
    const prepare = vi.spyOn(h.db, 'prepare');
    const batch = vi.spyOn(h.db, 'batch');
    const create = vi.fn(() => h.workflow.createRun({ runId: 'run' }));
    for (const input of invalid) {
      const error = await h.capability
        .withInitialAdmission(input as InitialRunAdmission, create)
        .catch((failure: unknown) => failure);
      expect(error).toMatchObject({
        status: 400,
        reason: { code: 'INVALID_EXECUTION_IDENTITY' },
      });
      expect(prepare).not.toHaveBeenCalled();
      expect(batch).not.toHaveBeenCalled();
      expect(create).not.toHaveBeenCalled();
      expect(h.onInitialWriteAttempt).not.toHaveBeenCalled();
      expect(
        isDefinitiveInitialAdmissionRefusal(error, h.input.execution),
      ).toBe(false);
    }
  });

  it('preserves original caller getter and callback failures', async () => {
    const h = await fixture();
    const fault = new Error('caller getter fault');
    for (const requestContext of [
      {
        get [PROVENANCE]() {
          throw fault;
        },
      },
      {
        [PROVENANCE]: Object.defineProperty(
          { ...(h.input.requestContext[PROVENANCE] as object) },
          'startToken',
          {
            get() {
              throw fault;
            },
          },
        ),
      },
      {
        [PROVENANCE]: {
          ...(h.input.requestContext[PROVENANCE] as object),
          startIdentity: {
            get owner() {
              throw fault;
            },
          },
        },
      },
    ]) {
      await expect(h.admit({ ...h.input, requestContext })).rejects.toBe(fault);
    }
    await expect(
      h.capability.withInitialAdmission(h.input, async () => {
        throw fault;
      }),
    ).rejects.toBe(fault);
    await expect(
      h.admit({
        ...h.input,
        onInitialWriteAttempt() {
          throw fault;
        },
      }),
    ).rejects.toBe(fault);
  });
  it('admits an agent logical target without guessing its physical workflow and rejects mismatched threads', async () => {
    for (const mismatch of [false, true]) {
      const h = await fixture({ keyed: true });
      h.sql.exec(
        "UPDATE flowsafe_start_idempotency SET target_kind = 'agent', target_id = 'agent', thread_id = 'thread'",
      );
      const reservation =
        await h.input.reservationStore?.readForAdmission('key');
      const startIdentity = {
        owner: OWNER,
        target: {
          kind: 'agent' as const,
          id: 'agent',
          threadId: mismatch ? 'other-thread' : 'thread',
        },
      };
      const input = {
        ...h.input,
        startIdentity,
        reservation,
        requestContext: {
          ...h.input.requestContext,
          [PROVENANCE]: {
            ...(h.input.requestContext[PROVENANCE] as object),
            startIdentity,
            agentStart: { threaded: false },
          },
        },
      };
      const prepare = vi.spyOn(h.db, 'prepare');
      const result = await h.admit(input).catch((error: unknown) => error);
      if (mismatch) {
        expect(result).toBeInstanceOf(InvalidExecutionIdentityError);
        expect(prepare).not.toHaveBeenCalled();
      } else expect(h.rows()).toHaveLength(1);
    }
  });

  it('keeps optional caller epochs separate from original proof-round counters', async () => {
    const h = await fixture({ state: 'proof-only' });
    const input = {
      ...h.input,
      mutationEpoch: 99,
      requestContext: {
        ...h.input.requestContext,
        [PROVENANCE]: {
          ...(h.input.requestContext[PROVENANCE] as object),
          mutationEpoch: 99,
        },
      },
    };
    expect((await h.admit(input)).witness.execution).toEqual(h.input.execution);
    expect((await h.fence.read()).mutationEpoch).toBe(0);
  });

  it('isolates concurrent scopes on one actual Core workflow domain', async () => {
    const h = await fixture();
    const inputs = ['first', 'second'].map((runId) => ({
      ...h.input,
      execution: { ...h.input.execution, runId, startToken: runId },
      requestContext: {
        ...h.input.requestContext,
        runId,
        [PROVENANCE]: {
          ...(h.input.requestContext[PROVENANCE] as object),
          startToken: runId,
        },
      },
    }));
    const outcomes = await Promise.all(
      inputs.map((input) =>
        h.capability.withInitialAdmission(input, () =>
          h.workflow.createRun({ runId: input.execution.runId }),
        ),
      ),
    );
    expect(outcomes.map(({ witness }) => witness.execution.startToken)).toEqual(
      ['first', 'second'],
    );
    expect(h.rows()).toHaveLength(2);
  });

  it('rejects malformed Date and JSON serialization before batch without no-write evidence', async () => {
    for (const patch of [
      { createdAt: new Date(Number.NaN) },
      { snapshot: { ...pending(), unsupported: BigInt(1) } },
    ]) {
      const h = await fixture();
      const batch = vi.spyOn(h.db, 'batch');
      const error = await direct(h, patch).catch((failure: unknown) => failure);
      expect(error).toBeInstanceOf(Error);
      expect(batch).not.toHaveBeenCalled();
      expect(h.rows()).toEqual([]);
      expect(
        isDefinitiveInitialAdmissionRefusal(error, h.input.execution),
      ).toBe(false);
    }
  });
  it('does not let prepared context serialization replace or manufacture auxiliary identity', async () => {
    const h = await fixture();
    const prepare = vi.spyOn(h.db, 'prepare');
    for (const runId of ['foreign', undefined, 'run']) {
      const requestContext = {
        ...h.input.requestContext,
        runId,
        toJSON() {
          return {
            runId: runId === 'run' ? 'foreign' : 'run',
            'breakwater.workflowScope': 'workflow',
          };
        },
      };
      const error = await h
        .admit({ ...h.input, requestContext })
        .catch((failure: unknown) => failure);
      expect(error).toBeInstanceOf(InvalidExecutionIdentityError);
      expect(prepare).not.toHaveBeenCalled();
      expect(
        isDefinitiveInitialAdmissionRefusal(error, h.input.execution),
      ).toBe(false);
    }
  });
  it('guards an actual reused committed owner and preserves distinct initiating ownership', async () => {
    for (const disposition of [
      'keep',
      'delete',
      'replace-owner',
      'replace-token',
    ]) {
      const h = await fixture({ keyed: true, state: 'proof-only' });
      const actualOwner = { kind: 'human' as const, id: 'Resource owner' };
      const ownership = new D1ResourceOwnershipStore(
        h.db as unknown as ResourceOwnershipDatabase,
      );
      expect(await ownership.claim('run', 'run', actualOwner)).toBe(true);
      expect(
        await ownership.reserveAll(
          [{ kind: 'run', resourceId: 'run' }],
          actualOwner,
          'correlation',
        ),
      ).toBe(true);
      const input = {
        ...h.input,
        runOwnerGuard: { owner: actualOwner, reservationToken: 'correlation' },
      };
      const batch = h.db.batch.bind(h.db);
      const prepare = h.db.prepare.bind(h.db);
      let parameters = 0;
      vi.spyOn(h.db, 'prepare').mockImplementation((query) => {
        const statement = prepare(query);
        const bind = statement.bind.bind(statement);
        statement.bind = (...values) => {
          if (query.startsWith('INSERT INTO "mastra_workflow_snapshot"'))
            parameters = values.length;
          return bind(...values);
        };
        return statement;
      });
      vi.spyOn(h.db, 'batch').mockImplementationOnce(async (statements) => {
        if (disposition === 'delete')
          h.sql.exec('DELETE FROM flowsafe_resource_owners');
        if (disposition === 'replace-owner')
          h.sql.exec(
            "UPDATE flowsafe_resource_owners SET owner_id = 'replacement'",
          );
        if (disposition === 'replace-token')
          h.sql.exec(
            "UPDATE flowsafe_resource_owners SET reservation_token = 'replacement'",
          );
        return batch(statements);
      });
      const result = await h.admit(input).catch((error: unknown) => error);
      expect(h.rows()).toHaveLength(disposition === 'keep' ? 1 : 0);
      expect(parameters).toBe(32);
      if (disposition !== 'keep') {
        expect(result).toMatchObject({
          reason: {
            code: 'RUN_ADMISSION_CONFLICT',
            classification: 'run-owner-changed',
          },
        });
        expect(
          isDefinitiveInitialAdmissionRefusal(result, input.execution),
        ).toBe(true);
        expect(
          (await h.input.reservationStore?.readForAdmission('key'))?.binding
            .kind,
        ).toBe('unbound');
        expect((await h.fence.read()).proofRunId).toBeUndefined();
      }
    }
  });

  it('checks the exact winning claim on the initial INSERT before any binding effects', async () => {
    for (const change of [
      "owner_id = 'Bob'",
      "target_id = 'other'",
      "run_id = 'other'",
      'updated_at = updated_at + 1',
    ]) {
      const h = await fixture({ keyed: true, state: 'proof-only' });
      const batch = h.db.batch.bind(h.db);
      vi.spyOn(h.db, 'batch').mockImplementationOnce(async (statements) => {
        h.sql.exec(`UPDATE flowsafe_start_idempotency SET ${change}`);
        return batch(statements);
      });
      const error = await h.admit().catch((failure: unknown) => failure);
      expect(h.rows()).toEqual([]);
      expect(
        (await h.input.reservationStore?.readForAdmission('key'))?.binding.kind,
      ).toBe('unbound');
      expect((await h.fence.read()).proofRunId).toBeUndefined();
      expect(error).toMatchObject({
        reason: {
          code: change.startsWith('owner')
            ? 'IDEMPOTENT_START_OWNER_MISMATCH'
            : change.startsWith('target')
              ? 'IDEMPOTENT_START_TARGET_MISMATCH'
              : 'RUN_ADMISSION_CONFLICT',
        },
      });
      expect(
        isDefinitiveInitialAdmissionRefusal(error, h.input.execution),
      ).toBe(true);
    }
  });

  it.each([
    'mastra_workflow_snapshot',
    'flowsafe_start_idempotency',
    'flowsafe_execution_fence',
  ])('rolls back all participants on an actual %s statement exception', async (table) => {
    const h = await fixture({ keyed: true, state: 'proof-only' });
    const verb = table === 'mastra_workflow_snapshot' ? 'INSERT' : 'UPDATE';
    h.sql.exec(
      `CREATE TRIGGER reject_write BEFORE ${verb} ON ${table} BEGIN SELECT RAISE(ABORT, 'injected statement failure'); END`,
    );
    const error = await h.admit().catch((failure: unknown) => failure);
    expect(error).toBeInstanceOf(ExecutionFenceUnreadableError);
    expect(h.rows()).toEqual([]);
    expect(
      (await h.input.reservationStore?.readForAdmission('key'))?.binding.kind,
    ).toBe('unbound');
    expect((await h.fence.read()).proofRunId).toBeUndefined();
    expect(isDefinitiveInitialAdmissionRefusal(error, h.input.execution)).toBe(
      false,
    );
  });

  it('gives no no-write evidence when the callback uses another actual Core domain', async () => {
    const h = await fixture();
    const other = await fixture();
    const error = await h.capability
      .withInitialAdmission(h.input, () =>
        other.workflow.createRun({ runId: 'run' }),
      )
      .catch((failure: unknown) => failure);
    expect(other.rows()).toHaveLength(1);
    expect(h.rows()).toEqual([]);
    expect(isDefinitiveInitialAdmissionRefusal(error, h.input.execution)).toBe(
      false,
    );
    expect(error).toBeInstanceOf(ExecutionFenceUnreadableError);
  });

  it('captures a coherent frame before awaited preparation and refuses closed detached continuations', async () => {
    const h = await fixture({ keyed: true, state: 'proof-only' });
    let release!: () => void;
    const wait = new Promise<void>((resolve) => {
      release = resolve;
    });
    const seed = h.fence.seed.bind(h.fence);
    vi.spyOn(h.fence, 'seed').mockImplementationOnce(async (state) => {
      await wait;
      return seed(state);
    });
    const original = {
      ...h.input,
      execution: { ...h.input.execution },
      reservation: { ...claim(h.input), owner: { ...OWNER } },
      proof: { key: 'key', mutationEpoch: 0, transitionRevision: 1 },
      requestContext: structuredClone(h.input.requestContext),
    };
    const admitted = direct(h, {}, original);
    original.execution.startToken = 'changed';
    original.reservation.owner.id = 'changed';
    original.proof.transitionRevision = 99;
    release();
    expect((await admitted).witness.execution.startToken).toBe('generation');
    const detached = await fixture();
    let resume!: () => void;
    const pause = new Promise<void>((resolve) => {
      resume = resolve;
    });
    let later: Promise<unknown> | undefined;
    await detached.capability.withInitialAdmission(detached.input, async () => {
      await detached.domain.persistWorkflowSnapshot({
        workflowName: 'workflow',
        runId: 'run',
        snapshot: pending(),
      });
      later = pause
        .then(() =>
          detached.domain.persistWorkflowSnapshot({
            workflowName: 'workflow',
            runId: 'run',
            snapshot: pending(),
          }),
        )
        .catch((error: unknown) => error);
    });
    resume();
    expect(await later).toBeInstanceOf(InvalidExecutionIdentityError);
    expect(detached.rows()).toHaveLength(1);
  });
  it('rejects a prune toJSON that mutates the nested prepared context', async () => {
    const h = await fixture({
      prune: ({ snapshot }) => ({
        ...snapshot,
        toJSON(this: WorkflowRunState) {
          if (this.requestContext)
            this.requestContext.app.text = 'changed by serialization';
          return this;
        },
      }),
    });
    const batch = vi.spyOn(h.db, 'batch');
    const error = await h.admit().catch((failure: unknown) => failure);
    expect(error).toBeInstanceOf(InvalidExecutionIdentityError);
    expect(batch).not.toHaveBeenCalled();
    expect(h.rows()).toEqual([]);
    expect(h.effects()).toBe(0);
    expect(isDefinitiveInitialAdmissionRefusal(error, h.input.execution)).toBe(
      false,
    );
  });
  it.each([
    'before entry',
    'persist hook',
  ])('keeps the constructor binding after public capability replacement %s', async (when) => {
    const first = await fixture();
    const second = await fixture();
    const saved = first.capability;
    const replace = () =>
      Object.defineProperty(first.domain, FENCED_WORKFLOW_STORAGE, {
        value: second.capability,
      });
    if (when === 'before entry') replace();
    const result = await saved.withInitialAdmission(
      {
        ...first.input,
        onInitialWriteAttempt:
          when === 'persist hook' ? replace : () => undefined,
      },
      () => first.workflow.createRun({ runId: 'run' }),
    );
    expect(result.witness.execution).toEqual(first.input.execution);
    expect(first.rows()).toHaveLength(1);
    expect(second.rows()).toEqual([]);
    expect(first.domain[FENCED_WORKFLOW_STORAGE]?.database).toBe(second.db);
    expect(await saved.readSnapshot(first.input.execution)).toEqual(
      result.witness.row,
    );
  });
  it('rejects incoherent initial admission participants before I/O', async () => {
    const cases: Array<{
      name: string;
      change: (input: InitialRunAdmission) => InitialRunAdmission;
      code: string;
    }> = [
      {
        name: 'owner',
        change: (i) => ({
          ...i,
          reservation: {
            ...claim(i),
            owner: { kind: 'human', id: 'Bob' },
            targetId: 'wf-b',
          },
        }),
        code: 'IDEMPOTENT_START_OWNER_MISMATCH',
      },
      {
        name: 'target',
        change: (i) => ({
          ...i,
          reservation: { ...claim(i), targetId: 'wf-b' },
        }),
        code: 'IDEMPOTENT_START_TARGET_MISMATCH',
      },
      {
        name: 'run',
        change: (i) => ({
          ...i,
          reservation: { ...claim(i), runId: 'other-run' },
        }),
        code: 'INVALID_EXECUTION_IDENTITY',
      },
      {
        name: 'no identity',
        change: (i) => ({ ...i, startIdentity: undefined }),
        code: 'INVALID_EXECUTION_IDENTITY',
      },
      {
        name: 'no store',
        change: (i) => ({ ...i, reservationStore: undefined }),
        code: 'INVALID_EXECUTION_IDENTITY',
      },
      {
        name: 'no claim',
        change: (i) => ({ ...i, reservation: undefined }),
        code: 'INVALID_EXECUTION_IDENTITY',
      },
      {
        name: 'reserved',
        change: (i) => ({
          ...i,
          reservation: { ...claim(i), state: 'reserved' },
        }),
        code: 'INVALID_EXECUTION_IDENTITY',
      },
      {
        name: 'legacy',
        change: (i) => ({
          ...i,
          reservation: { ...claim(i), binding: { kind: 'legacy' } },
        }),
        code: 'INVALID_EXECUTION_IDENTITY',
      },
      {
        name: 'bound',
        change: (i) => ({
          ...i,
          reservation: {
            ...claim(i),
            binding: { kind: 'bound', execution: i.execution },
          },
        }),
        code: 'INVALID_EXECUTION_IDENTITY',
      },
      {
        name: 'proof key',
        change: (i) => ({
          ...i,
          proof: { key: 'other', mutationEpoch: 0, transitionRevision: 0 },
        }),
        code: 'INVALID_EXECUTION_IDENTITY',
      },
      {
        name: 'owner correlation',
        change: (i) => ({
          ...i,
          runOwnerGuard: { owner: OWNER, reservationToken: 'other' },
        }),
        code: 'INVALID_EXECUTION_IDENTITY',
      },
      {
        name: 'workflow thread',
        change: (i) => ({
          ...i,
          reservation: { ...claim(i), threadId: 'unexpected' },
        }),
        code: 'INVALID_EXECUTION_IDENTITY',
      },
      {
        name: 'invalid timestamp',
        change: (i) => ({
          ...i,
          reservation: { ...claim(i), createdAt: Number.NaN },
        }),
        code: 'INVALID_EXECUTION_IDENTITY',
      },
    ];
    for (const { name, change, code } of cases) {
      const h = await fixture({ keyed: true });
      if (name === 'owner')
        h.sql.exec(
          "UPDATE flowsafe_start_idempotency SET owner_id = 'Bob', target_id = 'wf-b'",
        );
      if (name === 'target')
        h.sql.exec("UPDATE flowsafe_start_idempotency SET target_id = 'wf-b'");
      const prepare = vi.spyOn(h.db, 'prepare');
      const batch = vi.spyOn(h.db, 'batch');
      const create = vi.fn(() => h.workflow.createRun({ runId: 'run' }));
      const error = await h.capability
        .withInitialAdmission(change(h.input), create)
        .catch((failure: unknown) => failure);
      expect(error, name).toMatchObject({ reason: { code } });
      expect(prepare, name).not.toHaveBeenCalled();
      expect(batch, name).not.toHaveBeenCalled();
      expect(create, name).not.toHaveBeenCalled();
      expect(h.onInitialWriteAttempt, name).not.toHaveBeenCalled();
      expect(
        isDefinitiveInitialAdmissionRefusal(error, h.input.execution),
        name,
      ).toBe(false);
    }
  });

  it.each([
    undefined,
    0,
    2,
  ])('refuses original active epoch %s at the atomic boundary', async (mutationEpoch) => {
    const h = await fixture({ keyed: true });
    await h.fence.transition({
      expected: 'open',
      next: 'open',
      expectedMutationEpoch: 0,
      expectedRevision: 0,
      advanceMutationEpoch: true,
    });
    const input = {
      ...h.input,
      mutationEpoch,
      requestContext: {
        ...h.input.requestContext,
        [PROVENANCE]: {
          ...(h.input.requestContext[PROVENANCE] as object),
          mutationEpoch,
        },
      },
    };
    const error = await h.admit(input).catch((failure: unknown) => failure);
    expect(error).toMatchObject({
      status: 409,
      reason: {
        code: 'MUTATION_EPOCH_MISMATCH',
        classification:
          mutationEpoch === undefined
            ? 'missing'
            : mutationEpoch === 0
              ? 'stale'
              : 'future',
      },
    });
    expect(h.rows()).toEqual([]);
    expect(isDefinitiveInitialAdmissionRefusal(error, input.execution)).toBe(
      true,
    );
  });

  it('distinguishes late same-state open revisions and transient races without fencing open', async () => {
    for (const classification of ['fence-changed', 'admission-raced']) {
      const h = await fixture();
      const batch = h.db.batch.bind(h.db);
      vi.spyOn(h.db, 'batch').mockImplementationOnce(async (statements) => {
        if (classification === 'fence-changed')
          await h.fence.transition({ expected: 'open', next: 'open' });
        else
          h.sql.exec("UPDATE flowsafe_execution_fence SET state = 'draining'");
        const result = await batch(statements);
        if (classification === 'admission-raced')
          h.sql.exec("UPDATE flowsafe_execution_fence SET state = 'open'");
        return result;
      });
      const error = await h.admit().catch((failure: unknown) => failure);
      expect(error).toMatchObject({
        status: 409,
        reason: { code: 'RUN_ADMISSION_CONFLICT', classification },
      });
      expect(
        isDefinitiveInitialAdmissionRefusal(error, h.input.execution),
      ).toBe(true);
      expect(h.rows()).toEqual([]);
    }
  });

  it('makes zero initial insertion leave proof and winning reservation unchanged for a same-byte occupied row', async () => {
    const h = await fixture({ keyed: true, state: 'proof-only' });
    const prepare = h.db.prepare.bind(h.db);
    let initial: unknown[] = [];
    vi.spyOn(h.db, 'prepare').mockImplementation((query) => {
      const statement = prepare(query);
      const bind = statement.bind.bind(statement);
      statement.bind = (...values) => {
        if (query.startsWith('INSERT INTO "mastra_workflow_snapshot"'))
          initial = values;
        return bind(...values);
      };
      return statement;
    });
    const batch = h.db.batch.bind(h.db);
    vi.spyOn(h.db, 'batch').mockImplementationOnce(async (statements) => {
      h.sql
        .prepare(
          'INSERT INTO mastra_workflow_snapshot VALUES (?, ?, ?, ?, ?, ?)',
        )
        .run(...initial.slice(0, 6));
      return batch(statements);
    });
    const error = await h.admit().catch((failure: unknown) => failure);
    expect(error).toMatchObject({
      reason: { code: 'RUN_ADMISSION_CONFLICT', classification: 'run-exists' },
    });
    expect(isDefinitiveInitialAdmissionRefusal(error, h.input.execution)).toBe(
      true,
    );
    expect(
      (await h.input.reservationStore?.readForAdmission('key'))?.binding.kind,
    ).toBe('unbound');
    expect((await h.fence.read()).proofRunId).toBeUndefined();
    expect(h.rows()).toHaveLength(1);
    expect(h.effects()).toBe(0);
  });

  it('preserves all-zero evidence when required readback becomes corrupt or disappears', async () => {
    for (const change of [
      "UPDATE flowsafe_start_idempotency SET thread_id = 'unexpected'",
      'DROP TABLE mastra_workflow_snapshot',
      'DROP TABLE flowsafe_start_idempotency',
    ]) {
      const h = await fixture({ keyed: true, state: 'draining' });
      const batch = h.db.batch.bind(h.db);
      vi.spyOn(h.db, 'batch').mockImplementationOnce(async (statements) => {
        const result = await batch(statements);
        h.sql.exec(change);
        return result;
      });
      const error = await h.admit().catch((failure: unknown) => failure);
      expect(error).toMatchObject({
        status: 503,
        reason: { code: 'EXECUTION_FENCE_UNREADABLE' },
      });
      expect(
        isDefinitiveInitialAdmissionRefusal(error, h.input.execution),
      ).toBe(true);
    }
  });

  it.each([
    false,
    true,
  ])('converges only exact initial response-loss evidence (keyed=%s)', async (keyed) => {
    const h = await fixture({ keyed, state: 'proof-only' });
    const batch = h.db.batch.bind(h.db);
    const calls = vi
      .spyOn(h.db, 'batch')
      .mockImplementationOnce(async (statements) => {
        await batch(statements);
        throw new Error('response lost');
      });
    expect((await h.admit()).witness.execution).toEqual(h.input.execution);
    expect(calls).toHaveBeenCalledTimes(2);
    expect(h.rows()).toHaveLength(1);
    expect(h.effects()).toBe(0);
  });

  it.each([
    'workflow_name',
    'run_id',
    'resourceId',
    'snapshot',
    'createdAt',
    'updatedAt',
    'reservation',
    'proof',
  ])('does not converge response loss after %s evidence changes', async (field) => {
    const h = await fixture({ keyed: true, state: 'proof-only' });
    const lost = new Error('original lost response');
    const batch = h.db.batch.bind(h.db);
    const calls = vi
      .spyOn(h.db, 'batch')
      .mockImplementationOnce(async (statements) => {
        await batch(statements);
        if (field === 'reservation')
          h.sql.exec('DELETE FROM flowsafe_start_idempotency');
        else if (field === 'proof')
          h.sql.exec(
            'UPDATE flowsafe_execution_fence SET proof_run_id = NULL, proof_table_prefix = NULL, proof_workflow_id = NULL, proof_start_token = NULL',
          );
        else
          h.sql
            .prepare(`UPDATE mastra_workflow_snapshot SET "${field}" = ?`)
            .run(
              field === 'snapshot'
                ? `${(h.rows()[0] as { snapshot: string }).snapshot} `
                : 'changed',
            );
        throw lost;
      });
    const error = await h.admit().catch((failure: unknown) => failure);
    expect(error).toMatchObject({ status: 503, cause: lost });
    expect(isDefinitiveInitialAdmissionRefusal(error, h.input.execution)).toBe(
      false,
    );
    expect(calls).toHaveBeenCalledTimes(2);
    expect(h.effects()).toBe(0);
  });

  it.each([
    'sparse',
    'failed',
    'count',
    'missing-row',
    'wrong-row',
  ])('never repairs malformed returned %s envelopes through readback', async (mode) => {
    const h = await fixture();
    const batch = h.db.batch.bind(h.db);
    const calls = vi
      .spyOn(h.db, 'batch')
      .mockImplementationOnce(async (statements) => {
        const result = (await batch(statements)) as Array<{
          success: boolean;
          results: Array<Record<string, unknown>>;
          meta: { changes: number };
        }>;
        if (mode === 'sparse') return new Array(2);
        const initial = result[0];
        if (!initial) throw new Error('missing actual initial result');
        if (mode === 'failed') initial.success = false;
        if (mode === 'count') initial.meta.changes = 0;
        if (mode === 'missing-row') initial.results = [];
        if (mode === 'wrong-row')
          initial.results[0] = { ...initial.results[0], snapshot: '{}' };
        return result;
      });
    const error = await h.admit().catch((failure: unknown) => failure);
    expect(error).toBeInstanceOf(ExecutionFenceUnreadableError);
    expect(isDefinitiveInitialAdmissionRefusal(error, h.input.execution)).toBe(
      false,
    );
    expect(calls).toHaveBeenCalledTimes(1);
    expect(h.rows()).toHaveLength(1);
  });
  it.each([
    false,
    true,
  ])('chains snapshot reservation and proof RETURNING outcomes atomically (keyed=%s)', async (keyed) => {
    for (const state of ['open', 'proof-only'] as const) {
      const h = await fixture({ keyed, state, prefix: 'Tenant_' });
      const { witness, value } = await h.admit();
      expect(witness.execution).toEqual(h.input.execution);
      expect(h.effects()).toBe(0);
      expect(h.onInitialWriteAttempt).toHaveBeenCalledTimes(1);
      expect(
        JSON.parse(witness.row.snapshot).requestContext[PROVENANCE]
          .initialAdmission,
      ).toBe(true);
      expect((await h.fence.read()).proofExecution).toEqual(
        state === 'proof-only' ? h.input.execution : undefined,
      );
      if (keyed)
        expect(
          (await h.input.reservationStore?.readForAdmission('key'))?.binding,
        ).toEqual({ kind: 'bound', execution: h.input.execution });
      else
        expect(
          h.sql
            .prepare(
              "SELECT name FROM sqlite_master WHERE name = 'flowsafe_start_idempotency'",
            )
            .all(),
        ).toEqual([]);
      await value.start({
        inputData: {},
        requestContext: new RequestContext(
          Object.entries(h.input.requestContext),
        ),
      });
      expect(h.effects()).toBe(1);
      const stored = await h.capability.readSnapshot(h.input.execution);
      expect(
        JSON.parse(stored?.snapshot ?? '').requestContext[PROVENANCE]
          .initialAdmission,
      ).toBeUndefined();
    }
  });

  it('serializes the exact pinned initial six-field record', async () => {
    const h = await fixture();
    vi.spyOn(Date, 'now').mockReturnValue(1234567890123);
    const { witness } = await direct(h, {
      createdAt: new Date('2020-01-02T03:04:05.000Z'),
      resourceId: undefined,
    });
    expect(witness.row.createdAt).toBe('2020-01-02T03:04:05.000Z');
    expect(witness.row.updatedAt).toBe('2009-02-13T23:31:30.123Z');
    expect(witness.row.resourceId).toBeNull();
    expect(
      h.sql
        .prepare(
          'SELECT typeof(createdAt) AS created, typeof(updatedAt) AS updated FROM mastra_workflow_snapshot',
        )
        .get(),
    ).toEqual({ created: 'text', updated: 'text' });
    expect(Object.keys(h.rows()[0] as object)).toEqual([
      'workflow_name',
      'run_id',
      'resourceId',
      'snapshot',
      'createdAt',
      'updatedAt',
    ]);
    expect(JSON.parse(witness.row.snapshot).requestContext.app).toEqual({
      text: 'λ',
      nullable: null,
    });
  });

  it('stamps trusted context after pruning and refuses serialization authority changes', async () => {
    const h = await fixture({
      prune: ({ snapshot }) => ({
        ...snapshot,
        requestContext: { [PROVENANCE]: { version: 99 } },
      }),
    });
    expect(
      JSON.parse((await h.admit()).witness.row.snapshot).requestContext[
        PROVENANCE
      ].version,
    ).toBe(2);
    for (const mutate of ['generation', 'runId', 'workflowScope', 'active']) {
      const candidate = await fixture();
      const snapshot = {
        ...pending(),
        toJSON() {
          const requestContext = {
            ...structuredClone(candidate.input.requestContext),
          };
          if (mutate === 'generation')
            (requestContext[PROVENANCE] as { startToken: string }).startToken =
              'foreign';
          if (mutate === 'runId') requestContext.runId = 'foreign';
          if (mutate === 'workflowScope')
            requestContext['breakwater.workflowScope'] = 'foreign';
          return {
            ...pending(),
            requestContext,
            ...(mutate === 'active' ? { activePaths: [0] } : {}),
          };
        },
      };
      const batch = vi.spyOn(candidate.db, 'batch');
      const error = await direct(candidate, { snapshot }).catch(
        (failure: unknown) => failure,
      );
      expect(error).toBeInstanceOf(InvalidExecutionIdentityError);
      expect(batch).not.toHaveBeenCalled();
      expect(
        isDefinitiveInitialAdmissionRefusal(error, candidate.input.execution),
      ).toBe(false);
    }
  });

  it.each([
    'draining',
    'migration-locked',
    'proof-only',
  ] as const)('refuses %s without any snapshot or participant changes', async (state) => {
    const h = await fixture({ keyed: true, state });
    const before = h.sql
      .prepare('SELECT * FROM flowsafe_execution_fence')
      .get();
    const error = await h
      .admit({ ...h.input, proof: undefined })
      .catch((failure: unknown) => failure);
    expect(error).toMatchObject({
      status: 503,
      reason: { code: 'EXECUTION_FENCED', state },
    });
    expect(isDefinitiveInitialAdmissionRefusal(error, h.input.execution)).toBe(
      true,
    );
    expect(h.rows()).toEqual([]);
    expect(
      (await h.input.reservationStore?.readForAdmission('key'))?.binding.kind,
    ).toBe('unbound');
    expect(
      h.sql.prepare('SELECT * FROM flowsafe_execution_fence').get(),
    ).toEqual(before);
    expect(h.effects()).toBe(0);
  });

  it('requires a positive witness from the matching Core initial write', async () => {
    const h = await fixture({ persist: false });
    const error = await h.admit().catch((failure: unknown) => failure);
    expect(error).toBeInstanceOf(ExecutionFenceUnreadableError);
    expect(h.onInitialWriteAttempt).not.toHaveBeenCalled();
    expect(isDefinitiveInitialAdmissionRefusal(error, h.input.execution)).toBe(
      false,
    );
    expect(h.effects()).toBe(0);
    const cached = await fixture();
    await cached.admit();
    await expect(cached.admit()).rejects.toThrow('no persistence witness');
  });

  it('latches repeated mismatched and nested writes even when swallowed', async () => {
    for (const kind of ['repeat', 'mismatch', 'nested']) {
      const h = await fixture();
      const error = await h.capability
        .withInitialAdmission(h.input, async () => {
          await h.domain.persistWorkflowSnapshot({
            workflowName: 'workflow',
            runId: 'run',
            snapshot: pending(),
          });
          try {
            if (kind === 'nested')
              await h.capability.withInitialAdmission(
                h.input,
                async () => undefined,
              );
            else
              await h.domain.persistWorkflowSnapshot({
                workflowName: kind === 'repeat' ? 'workflow' : 'foreign',
                runId: 'run',
                snapshot: pending(),
              });
          } catch {
            /* Deliberately swallowed to exercise the scope latch. */
          }
        })
        .catch((failure: unknown) => failure);
      expect(error).toBeInstanceOf(InvalidExecutionIdentityError);
      expect(
        isDefinitiveInitialAdmissionRefusal(error, h.input.execution),
      ).toBe(false);
      expect(h.rows()).toHaveLength(1);
    }
  });

  it('captures callbacks as plain functions without consulting their call properties', async () => {
    const h = await fixture();
    let receiver: unknown = 'uninvoked';
    const hook = Object.assign(
      function (this: unknown) {
        receiver = this;
      },
      {
        call: () => {
          throw new Error('shadowed call');
        },
      },
    );
    const create = Object.assign(() => h.workflow.createRun({ runId: 'run' }), {
      call: () => {
        throw new Error('shadowed call');
      },
    });
    await h.capability.withInitialAdmission(
      { ...h.input, onInitialWriteAttempt: hook },
      create,
    );
    expect(receiver).toBeUndefined();
  });
});

describe('settled-row guard on unscoped persistence', () => {
  type Marker = (typeof RUN_SETTLING_MARKERS)[number];
  const TERMINAL = {
    status: 'cancelled',
    error: { code: 'CANCELLED', message: 'run was cancelled' },
    transitionedAt: 100,
    replayPrincipals: [OWNER],
  };
  /** Per marker: a settled lifecycle, and changes to its successor identity. */
  const SETTLED: Record<
    Marker,
    { lifecycle: Record<string, unknown>; changes: Record<string, unknown>[] }
  > = {
    terminal: {
      lifecycle: { version: 1, revision: 3, terminal: TERMINAL },
      changes: [
        { terminal: { ...TERMINAL, transitionedAt: 101 } },
        {
          terminal: {
            ...TERMINAL,
            status: 'timed_out',
            error: { code: 'TIMED_OUT', message: 'run deadline expired' },
          },
        },
      ],
    },
    interruptedAt: {
      lifecycle: { version: 1, revision: 3, interruptedAt: 100 },
      changes: [{ interruptedAt: 101 }],
    },
    startOutcomeUnknownAt: {
      lifecycle: { version: 1, revision: 3, startOutcomeUnknownAt: 100 },
      changes: [{ startOutcomeUnknownAt: 101 }],
    },
    stateNotStorableAt: {
      lifecycle: { version: 1, revision: 3, stateNotStorableAt: 100 },
      changes: [{ stateNotStorableAt: 101 }],
    },
    questionResumeFailedAt: {
      lifecycle: { version: 1, revision: 3, questionResumeFailedAt: 100 },
      changes: [{ questionResumeFailedAt: 101 }],
    },
    invalidChildAwaitAt: {
      lifecycle: { version: 1, revision: 3, invalidChildAwaitAt: 100 },
      changes: [{ invalidChildAwaitAt: 101 }],
    },
    childAwaitResumeFailedAt: {
      lifecycle: { version: 1, revision: 3, childAwaitResumeFailedAt: 100 },
      changes: [{ childAwaitResumeFailedAt: 101 }],
    },
  };

  function snapshot(
    status: WorkflowRunState['status'],
    lifecycle?: Record<string, unknown>,
  ): WorkflowRunState {
    return {
      ...pending(),
      status,
      ...(lifecycle
        ? { requestContext: { [RUN_LIFECYCLE_CONTEXT_KEY]: lifecycle } }
        : {}),
    };
  }

  function persist(
    domain: {
      persistWorkflowSnapshot: WorkflowsStorageD1['persistWorkflowSnapshot'];
    },
    value: WorkflowRunState,
  ) {
    return domain.persistWorkflowSnapshot({
      workflowName: 'workflow',
      runId: 'run',
      snapshot: value,
    });
  }

  const STORED_FORMS = [
    'readable',
    'nested past the depth SQLite parses',
  ] as const;
  const SETTLED_FORMS = RUN_SETTLING_MARKERS.flatMap((marker) =>
    STORED_FORMS.map((form) => [marker, form] as const),
  );
  const ADDRESS = { workflowId: 'workflow', runId: 'run' };
  const TOUCHED_MS = Date.parse('2030-01-02T03:04:05.006Z');

  function expectUnreadable(h: Awaited<ReturnType<typeof fixture>>) {
    expect(
      h.sql
        .prepare(
          'SELECT json_valid(snapshot) AS valid FROM mastra_workflow_snapshot',
        )
        .all(),
    ).toEqual([{ valid: 0 }]);
  }

  /**
   * Rewrites the run row, through SQL, with a value nested past SQLite's JSON
   * depth and the `extra` top-level fields; returns the stored text.
   */
  function makeUnreadable(
    h: Awaited<ReturnType<typeof fixture>>,
    extra: Record<string, unknown> = {},
  ): string {
    const [row] = h.rows() as { snapshot: string }[];
    const text = JSON.stringify({
      ...withDeepValue(JSON.parse(row?.snapshot ?? 'null')),
      ...extra,
    });
    h.sql.prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?').run(text);
    expectUnreadable(h);
    return text;
  }

  function storeAs(
    h: Awaited<ReturnType<typeof fixture>>,
    form: (typeof STORED_FORMS)[number],
  ) {
    if (form !== 'readable') makeUnreadable(h);
  }

  /** Runs `effect` just before or just after each `.bind(...).all()` of a statement `matches` selects. */
  function interceptStatements(
    h: Awaited<ReturnType<typeof fixture>>,
    when: 'before' | 'after',
    matches: (sql: string) => boolean,
    effect: () => void,
  ) {
    const prepare = h.db.prepare.bind(h.db);
    vi.spyOn(h.db, 'prepare').mockImplementation((sql) => {
      const statement = prepare(sql);
      if (!matches(sql)) return statement;
      const bind = statement.bind.bind(statement);
      vi.spyOn(statement, 'bind').mockImplementation((...values) => {
        const bound = bind(...values);
        const all = bound.all.bind(bound);
        vi.spyOn(bound, 'all').mockImplementation(async () => {
          if (when === 'before') effect();
          const result = await all();
          if (when === 'after') effect();
          return result as never;
        });
        return bound;
      });
      return statement;
    });
  }

  const isUpsert = (sql: string) =>
    /\bINSERT INTO "mastra_workflow_snapshot"/i.test(sql);
  const isSnapshotReplace = (sql: string) =>
    sql.startsWith('UPDATE "mastra_workflow_snapshot"') &&
    sql.includes('SET snapshot = ?1, updatedAt = ?2');
  const isProbe = (sql: string) => sql.includes('AS readable');
  const isAdmission = (sql: string) =>
    /^SELECT .* AS admitted,\s+.* AS merge(?:,|$)/s.test(sql);
  const isLiveDecision = (sql: string) => /^SELECT .* AS live$/s.test(sql);
  const isRowRead = (sql: string) =>
    sql.startsWith('SELECT workflow_name, run_id, resourceId, snapshot');

  it('keeps cancellation written immediately before a guarded upsert', async () => {
    const h = await fixture();
    await persist(h.domain, snapshot('running'));
    let canceled: unknown;
    interceptStatements(h, 'before', isUpsert, () => {
      h.sql
        .prepare(
          "UPDATE mastra_workflow_snapshot SET snapshot = json_set(snapshot, '$.status', 'canceled')",
        )
        .run();
      canceled = h.rows();
    });
    await expect(
      h.domain.persistWorkflowSnapshot({
        workflowName: 'workflow',
        runId: 'run',
        snapshot: snapshot('running'),
        expectedStatus: ['pending', 'running'],
      }),
    ).resolves.toBe(false);
    expect(h.rows()).toEqual(canceled);
  });

  it('keeps cancellation written before a guarded replacement of a deep row', async () => {
    const h = await fixture();
    await persist(h.domain, snapshot('running'));
    makeUnreadable(h);
    let canceled: unknown;
    interceptStatements(h, 'before', isSnapshotReplace, () => {
      makeUnreadable(h, { status: 'canceled' });
      canceled = h.rows();
    });

    await expect(
      h.domain.persistWorkflowSnapshot({
        workflowName: 'workflow',
        runId: 'run',
        snapshot: snapshot('running'),
        expectedStatus: ['pending', 'running'],
      }),
    ).resolves.toBe(false);
    expect(h.rows()).toEqual(canceled);
  });

  it.each(
    SETTLED_FORMS,
  )('refuses a write over a row settled by %s (stored %s) unless it advances the revision and keeps the settlement', async (marker, form) => {
    // #given a row settled by the marker
    const h = await fixture();
    const { lifecycle, changes } = SETTLED[marker];
    await persist(h.domain, snapshot('failed', lifecycle));
    storeAs(h, form);
    const settled = h.rows();
    const without = Object.fromEntries(
      Object.entries(lifecycle).filter(([key]) => key !== marker),
    );

    // #when stale writers and a changed or dropped settlement write over it
    const refused = await Promise.all(
      [
        snapshot('running'),
        snapshot('success', lifecycle),
        snapshot('failed', { ...lifecycle, revision: '4' }),
        ...changes.map((changed) =>
          snapshot('failed', { ...lifecycle, revision: 4, ...changed }),
        ),
        snapshot('failed', { ...without, revision: 4 }),
      ].map((value) =>
        persist(h.domain, value).catch((error: unknown) => error),
      ),
    );

    // #then each is refused and the row keeps its bytes
    for (const error of refused)
      expect(error).toBeInstanceOf(RunSettledConflictError);
    expect(h.rows()).toEqual(settled);

    // #when its successor advances the revision with the settlement intact
    const successor = { ...lifecycle, revision: 4, cleanupCompletedAt: 200 };
    await persist(h.domain, snapshot('failed', successor));

    // #then
    expect(storedLifecycle(h)).toEqual(successor);
  });

  it('overwrites a row with no lifecycle', async () => {
    // #given an unsettled row without a run lifecycle
    const h = await fixture();
    await persist(h.domain, snapshot('running'));

    // #when a write without a lifecycle lands
    await persist(h.domain, snapshot('success'));

    // #then
    expect(h.rows()).toMatchObject([
      { snapshot: JSON.stringify(snapshot('success')) },
    ]);
  });

  const INTENT = {
    status: 'cancelled',
    requestedAt: 50,
    replayPrincipals: [OWNER],
  };
  const RECORDED = { version: 1, revision: 3, transitionIntent: INTENT };

  function storedLifecycle(h: Awaited<ReturnType<typeof fixture>>) {
    const [row] = h.rows() as { snapshot: string }[];
    return JSON.parse(row?.snapshot ?? 'null').requestContext[
      RUN_LIFECYCLE_CONTEXT_KEY
    ];
  }

  it.each([
    ['a deadline only', { version: 1, revision: 2, deadlineAt: 50 }],
    [
      'a recorded intent only',
      { version: 1, revision: 2, transitionIntent: INTENT },
    ],
  ] as const)('keeps the stored lifecycle of a row with %s under a write that carries none', async (_, lifecycle) => {
    // #given an unsettled row with a run lifecycle
    const h = await fixture();
    await persist(h.domain, snapshot('running', lifecycle));

    // #when a write without a lifecycle lands
    await persist(h.domain, snapshot('success'));

    // #then the write lands and the stored lifecycle stays
    expect(h.rows()).toMatchObject([
      {
        snapshot: JSON.stringify({
          ...snapshot('success'),
          requestContext: { [RUN_LIFECYCLE_CONTEXT_KEY]: lifecycle },
        }),
      },
    ]);
  });

  it.each(
    STORED_FORMS,
  )('keeps a recorded intent under a stale write with a lower revision and lands the rest of the write (stored %s)', async (form) => {
    // #given an unsettled row whose lifecycle records a cancellation intent
    const h = await fixture();
    await persist(h.domain, snapshot('running', RECORDED));
    storeAs(h, form);

    // #when a leg's write serialized before the intent lands
    await persist(h.domain, {
      ...snapshot('running', { version: 1, revision: 2 }),
      result: { progress: 1 },
    });

    // #then the write's state is stored and the intent stays
    const [row] = h.rows() as { snapshot: string }[];
    expect(JSON.parse(row?.snapshot ?? 'null')).toMatchObject({
      result: { progress: 1 },
    });
    expect(storedLifecycle(h)).toEqual(RECORDED);
  });

  it('refuses a leg write over a close-pending row', async () => {
    const h = await fixture();
    await persist(h.domain, snapshot('waiting', CLOSE_PENDING));
    const before = h.rows();

    await Promise.allSettled([
      persist(h.domain, snapshot('success', { version: 1, revision: 4 })),
    ]);

    expect(h.rows()).toEqual(before);
  });

  it('carries a recorded intent into a write of the same revision that has none', async () => {
    // #given an unsettled row whose lifecycle records an intent at revision 3
    const h = await fixture();
    await persist(h.domain, snapshot('running', RECORDED));

    // #when a write whose own lifecycle reached revision 3 without the intent
    // lands
    await persist(
      h.domain,
      snapshot('running', { version: 1, revision: 3, deadlineAt: 9 }),
    );

    // #then its lifecycle is stored with the intent added
    expect(storedLifecycle(h)).toEqual({
      version: 1,
      revision: 3,
      deadlineAt: 9,
      transitionIntent: INTENT,
    });
  });

  const DISPUTED = [{ id: 'charge-1', settlementState: 'disputed' }];

  it.each(
    STORED_FORMS.flatMap((form) =>
      (
        [
          ['the same revision', 3],
          ['a lower revision', 2],
        ] as const
      ).map(([label, revision]) => [label, form, revision] as const),
    ),
  )('stores a write of %s that records a disputed economic operation over a recorded intent as written (stored %s)', async (_, form, revision) => {
    // #given an unsettled row whose lifecycle records a cancellation intent at
    // revision 3
    const h = await fixture();
    await persist(h.domain, snapshot('running', RECORDED));
    storeAs(h, form);

    // #when a write whose own lifecycle records a disputed economic operation
    // lands
    const disputed = { version: 1, revision, economicOperations: DISPUTED };
    await persist(h.domain, snapshot('running', disputed));

    // #then its lifecycle is stored without the intent: the dispute blocks the
    // cancellation, as it blocks recording one
    expect(storedLifecycle(h)).toEqual(disputed);
  });

  it.each([
    {
      label: 'the stored lifecycle records no intent',
      stored: {
        version: 1,
        revision: 3,
        economicOperations: [{ id: 'charge-1', settlementState: 'settled' }],
      },
      written: { version: 1, revision: 2, economicOperations: DISPUTED },
    },
    {
      label: 'the write carries no revision',
      stored: RECORDED,
      written: { version: 1, economicOperations: DISPUTED },
    },
  ])('keeps the stored lifecycle under a stale write that records a disputed economic operation when $label', async ({
    stored,
    written,
  }) => {
    // #given an unsettled row with a run lifecycle at revision 3
    const h = await fixture();
    await persist(h.domain, snapshot('running', stored));

    // #when a write serialized before it, which records a disputed economic
    // operation, lands
    await persist(h.domain, snapshot('running', written));

    // #then the stored lifecycle stays
    expect(storedLifecycle(h)).toEqual(stored);
  });

  const UNDISPUTED = [
    { id: 'charge-1', settlementState: 'settled' },
    { id: 'charge-2', settlementState: 'pending' },
  ];

  it.each([
    {
      label: 'the same revision',
      written: { version: 1, revision: 3, economicOperations: UNDISPUTED },
      kept: {
        version: 1,
        revision: 3,
        economicOperations: UNDISPUTED,
        transitionIntent: INTENT,
      },
    },
    {
      label: 'a lower revision',
      written: { version: 1, revision: 2, economicOperations: UNDISPUTED },
      kept: RECORDED,
    },
  ])('keeps a recorded intent under a write of $label that records economic operations without a dispute', async ({
    written,
    kept,
  }) => {
    // #given an unsettled row whose lifecycle records a cancellation intent at
    // revision 3
    const h = await fixture();
    await persist(h.domain, snapshot('running', RECORDED));

    // #when a write whose lifecycle records undisputed economic operations
    // lands
    await persist(h.domain, snapshot('running', written));

    // #then the intent stays
    expect(storedLifecycle(h)).toEqual(kept);
  });

  const DEADLINE_INTENT = {
    status: 'timed_out',
    requestedAt: 60,
    replayPrincipals: [OWNER],
    expectedRevision: 2,
    expectedDeadlineAt: 50,
  };

  it.each(
    STORED_FORMS.flatMap((form) =>
      (
        [
          ['moved', 90, false],
          ['kept', 50, true],
        ] as const
      ).map(([label, deadlineAt, carried]) => ({
        label,
        form,
        deadlineAt,
        carried,
      })),
    ),
  )('carries a recorded run-deadline intent into a write of the same revision only when the write kept its deadline ($label, stored $form)', async ({
    form,
    deadlineAt,
    carried,
  }) => {
    // #given an unsettled row whose lifecycle records a run-deadline intent at
    // revision 3 for deadline 50
    const h = await fixture();
    await persist(
      h.domain,
      snapshot('running', {
        version: 1,
        revision: 3,
        deadlineAt: 50,
        transitionIntent: DEADLINE_INTENT,
      }),
    );
    storeAs(h, form);

    // #when a write whose own lifecycle reached revision 3 lands
    const written = { version: 1, revision: 3, deadlineAt };
    await persist(h.domain, snapshot('running', written));

    // #then
    expect(storedLifecycle(h)).toEqual(
      carried ? { ...written, transitionIntent: DEADLINE_INTENT } : written,
    );
  });

  it('writes a lifecycle with a higher revision over the stored one', async () => {
    // #given an unsettled row whose lifecycle records an intent at revision 3
    const h = await fixture();
    await persist(h.domain, snapshot('running', RECORDED));

    // #when a write with revision 4 and no intent lands
    const newer = { version: 1, revision: 4, deadlineAt: 9 };
    await persist(h.domain, snapshot('running', newer));

    // #then its lifecycle replaces the stored one
    expect(storedLifecycle(h)).toEqual(newer);
  });

  it.each([
    ['an unsettled row', undefined],
    ['a settled row', SETTLED.interruptedAt.lifecycle],
  ] as const)('refuses a snapshot nested past its depth limit over %s', async (_, lifecycle) => {
    // #given a stored row SQLite can read, and a write SQLite cannot parse
    const h = await fixture();
    await persist(h.domain, snapshot('failed', lifecycle));
    const stored = h.rows();
    const value = withDeepValue(snapshot('running'));
    expect(
      h.sql.prepare('SELECT json_valid(?) AS valid').get(JSON.stringify(value)),
    ).toEqual({ valid: 0 });

    // #when the write persists over it
    const outcome = persist(h.domain, value);

    // #then it is refused as state that cannot be stored, whether or not the
    // row is settled, and the row keeps its bytes
    await expect(outcome).rejects.toMatchObject({
      name: 'RunStateNotStorableError',
      status: 422,
      reason: { code: 'RUN_STATE_NOT_STORABLE' },
    });
    expect(h.rows()).toEqual(stored);
  });

  it('refuses to insert a snapshot nested past its depth limit for a run with no row', async () => {
    // #given an empty table
    const h = await fixture();

    // #when a write nested past the depth SQLite parses persists for a new run
    const outcome = persist(h.domain, withDeepValue(snapshot('running')));

    // #then it is refused as state that cannot be stored and no row is inserted
    await expect(outcome).rejects.toMatchObject({
      name: 'RunStateNotStorableError',
      status: 422,
      reason: { code: 'RUN_STATE_NOT_STORABLE' },
    });
    expect(h.rows()).toEqual([]);
  });

  it('keeps a run with an expired deadline selectable by the deadline sweep when its leg writes state nested past the depth limit', async () => {
    // #given a running run whose deadline has passed
    const h = await fixture();
    const lifecycle = { version: 1, revision: 1, deadlineAt: 5 };
    await persist(h.domain, snapshot('running', lifecycle));

    // #when its leg writes state nested past the depth SQLite parses
    await persist(
      h.domain,
      withDeepValue(snapshot('running', lifecycle)),
    ).catch(() => undefined);

    // #then the sweep still selects the run
    const selected: string[] = [];
    await sweepExpiredRunDeadlines(h.db, {
      now: () => 1_000,
      transition: async (candidate) => {
        selected.push(candidate.runId);
      },
    });
    expect(selected).toEqual(['run']);
  });

  it('settles an expired legacy snapshot and completes terminal cleanup', async () => {
    const h = await fixture();
    const runtime = new RunnerRuntime({ storage: h.storage });
    runtime.register(h.workflow);
    await persist(
      h.domain,
      snapshot('running', { version: 1, revision: 1, deadlineAt: 5 }),
    );
    makeUnreadable(h);

    await expect(
      sweepExpiredRunDeadlines(h.db, {
        now: () => 1_000,
        transition: async (candidate, now) => {
          const result = await runtime.timeOut(
            candidate.workflowId,
            candidate.runId,
            {
              expectedRevision: candidate.revision,
              expectedDeadlineAt: candidate.deadlineAt,
            },
            now,
          );
          await runtime.completeTerminalCleanup(
            candidate.workflowId,
            candidate.runId,
            result.cleanup.revision,
            now,
          );
        },
      }),
    ).resolves.toBe(1);
    const [row] = h.rows() as { snapshot: string }[];
    expect(JSON.parse(row?.snapshot ?? 'null')).toMatchObject({
      status: 'timed_out',
      requestContext: {
        [RUN_LIFECYCLE_CONTEXT_KEY]: {
          terminal: { status: 'timed_out', cleanupCompletedAt: 1_000 },
        },
      },
    });
  });

  it.each([
    ['writes over stored bytes that are not JSON', 'invalid stored'],
    [
      'writes over an unsettled row whose stored snapshot nests past its depth limit',
      'deep stored',
    ],
  ] as const)('%s', async (_, unreadable) => {
    // #given an unsettled row SQLite cannot read
    const h = await fixture();
    await persist(h.domain, snapshot('failed'));
    if (unreadable === 'invalid stored')
      h.sql
        .prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?')
        .run('{not json');
    else makeUnreadable(h);
    const value = snapshot('running');

    // #when a readable write persists over it
    const outcome = await persist(h.domain, value).catch(
      (error: unknown) => error,
    );

    // #then it is written as given
    expect(outcome).toBe(true);
    expect(h.rows()).toMatchObject([{ snapshot: JSON.stringify(value) }]);
  });

  it('writes a deep successor over a settled row whose stored snapshot SQLite cannot parse', async () => {
    // #given a settled row whose stored snapshot SQLite cannot parse
    const { lifecycle } = SETTLED.terminal;
    const h = await fixture();
    await persist(h.domain, snapshot('failed', lifecycle));
    makeUnreadable(h);

    // #when the settlement's successor, itself nested past the limit, advances
    // the revision with the settlement intact
    const successor = withDeepValue(
      snapshot('failed', {
        ...lifecycle,
        revision: 4,
        cleanupCompletedAt: 200,
      }),
    );
    await persist(h.domain, successor);

    // #then it is stored as written
    expect(h.rows()).toMatchObject([{ snapshot: JSON.stringify(successor) }]);
  });

  it('answers that the row keeps changing after three missed writes over a row SQLite cannot parse', async () => {
    // #given an unsettled row SQLite cannot parse, which another writer
    // rewrites to new unreadable bytes just before each compare-and-set
    const h = await fixture();
    await persist(h.domain, snapshot('running'));
    makeUnreadable(h);
    let compareAndSets = 0;
    let lastRewrite = '';
    interceptStatements(h, 'before', isSnapshotReplace, () => {
      compareAndSets += 1;
      lastRewrite = makeUnreadable(h, { attempt: compareAndSets });
    });

    // #when a write persists over it
    const outcome = persist(h.domain, snapshot('running'));

    // #then the storage answers 503, after three compare-and-sets, and the row
    // holds the last rewrite
    await expect(outcome).rejects.toMatchObject({
      name: 'ExecutionFenceUnreadableError',
      reason: { code: 'EXECUTION_FENCE_UNREADABLE' },
    });
    expect(compareAndSets).toBe(3);
    expect(h.rows()).toMatchObject([{ snapshot: lastRewrite }]);
  });

  it('refuses a write whose row is purged after a missed compare-and-set', async () => {
    // #given an unsettled row SQLite cannot parse, which is purged just before
    // the write's first compare-and-set
    const h = await fixture();
    await persist(h.domain, snapshot('running'));
    makeUnreadable(h);
    interceptStatements(h, 'before', isSnapshotReplace, () => {
      h.sql.prepare('DELETE FROM mastra_workflow_snapshot').run();
    });

    // #when a write persists over it
    const outcome = persist(h.domain, snapshot('running'));

    // #then it is refused, and its retry inserts no row in place of the purged one
    await expect(outcome).rejects.toMatchObject({
      name: 'RunSettledConflictError',
    });
    expect(h.rows()).toEqual([]);
  });

  it('writes every one of four concurrent snapshots nested past the depth over a row SQLite cannot parse', async () => {
    // #given an unsettled row SQLite cannot parse
    const h = await fixture();
    await persist(h.domain, snapshot('running'));
    makeUnreadable(h);

    // #when four writes, each nested past the depth, persist at once
    const outcomes = await Promise.allSettled(
      [1, 2, 3, 4].map((n) =>
        persist(h.domain, {
          ...withDeepValue(snapshot('running')),
          n,
        } as WorkflowRunState),
      ),
    );

    // #then all four land, the last of them is stored, and the row is still
    // unreadable to SQLite
    expect(outcomes.map(({ status }) => status)).toEqual([
      'fulfilled',
      'fulfilled',
      'fulfilled',
      'fulfilled',
    ]);
    const [stored] = h.rows() as { snapshot: string }[];
    expect(JSON.parse(stored?.snapshot ?? 'null')).toMatchObject({ n: 4 });
    expectUnreadable(h);
  });

  it.each([
    { failing: 'probe', matches: isProbe },
    { failing: 'row read', matches: isRowRead },
    { failing: 'decision', matches: isAdmission },
  ])('answers 503 and leaves the row when the $failing of a write over a row SQLite cannot parse fails', async ({
    matches,
  }) => {
    // #given a row SQLite cannot parse, and one failing statement
    const h = await fixture();
    await persist(h.domain, snapshot('running'));
    makeUnreadable(h);
    const before = h.rows();
    interceptStatements(h, 'before', matches, () => {
      throw new Error('storage unavailable');
    });

    // #when a write over it persists
    const outcome = persist(h.domain, snapshot('running'));

    // #then
    await expect(outcome).rejects.toMatchObject({
      name: 'ExecutionFenceUnreadableError',
      reason: { code: 'EXECUTION_FENCE_UNREADABLE' },
    });
    expect(h.rows()).toEqual(before);
  });

  it('refuses a write whose refused row is gone before it is probed', async () => {
    // #given a settled row that is purged right after the upsert meets it
    const h = await fixture();
    await persist(h.domain, snapshot('failed', SETTLED.terminal.lifecycle));
    interceptStatements(h, 'after', isUpsert, () => {
      h.sql.prepare('DELETE FROM mastra_workflow_snapshot').run();
    });

    // #when a stale write persists
    const outcome = persist(h.domain, snapshot('running'));

    // #then it is refused, and no row is inserted in place of the purged one
    await expect(outcome).rejects.toMatchObject({
      name: 'RunSettledConflictError',
    });
    expect(h.rows()).toEqual([]);
  });

  it('refuses, inside the scope of a leg that stored the row, to insert a run row deleted since, and writes nothing', async () => {
    // #given a run row the leg stored and that was then deleted
    const h = await fixture();
    await persist(h.domain, pending());
    h.sql.prepare('DELETE FROM mastra_workflow_snapshot').run();

    // #when the leg writes its run again inside its scope
    const outcome = h.capability.withStoredRun?.(
      { ...ADDRESS, rowStored: true },
      () => persist(h.domain, pending()),
    );

    // #then it is refused and no row is stored
    await expect(outcome).rejects.toBeInstanceOf(RunSettledConflictError);
    expect(h.rows()).toEqual([]);
  });

  it('leaves a write of another run inside a stored-run scope unguarded', async () => {
    // #given the scope of a leg of another run, which stored its row
    const h = await fixture();

    // #when the run persists inside it
    await h.capability.withStoredRun?.(
      { workflowId: ADDRESS.workflowId, runId: 'other-run', rowStored: true },
      () => persist(h.domain, pending()),
    );

    // #then its row is inserted
    expect(h.rows()).toHaveLength(1);
  });

  /** A snapshot whose run provenance names the start `startToken`. */
  function startedBy(
    startToken: string,
    status: WorkflowRunState['status'],
  ): WorkflowRunState {
    return {
      ...pending(),
      status,
      requestContext: {
        [PROVENANCE]: {
          version: 2,
          startToken,
          attemptToken: 'leg',
          resumeCounts: [],
        },
      },
    };
  }

  it("refuses a write whose run provenance names another start than the stored row's, and writes nothing", async () => {
    // #given a row stored by one start
    const h = await fixture();
    await persist(h.domain, startedBy('S2', 'running'));
    const before = h.rows();

    // #when a leg of another start writes its snapshot over it
    const outcome = persist(h.domain, startedBy('S1', 'success'));

    // #then the write is refused as a settled conflict and the row is unchanged
    await expect(outcome).rejects.toBeInstanceOf(RunSettledConflictError);
    expect(h.rows()).toEqual(before);
  });

  describe('decisions over a row SQLite cannot parse match the SQL decisions', () => {
    const KEY = RUN_LIFECYCLE_CONTEXT_KEY;
    const NO_CONTEXT = undefined;
    const STORED_CONTEXTS = [
      { label: 'no request context', context: NO_CONTEXT },
      { label: 'a null request context', context: null },
      { label: 'an array request context', context: [] },
      { label: 'an empty request context', context: {} },
      { label: 'a lifecycle that is a number', context: { [KEY]: 5 } },
      {
        label: 'an unsettled lifecycle',
        context: { [KEY]: { version: 1, revision: 3 } },
      },
      {
        label: 'a lifecycle with an intent',
        context: {
          [KEY]: { version: 1, revision: 3, transitionIntent: INTENT },
        },
      },
      {
        label: 'a terminal lifecycle',
        context: { [KEY]: { version: 1, revision: 3, terminal: TERMINAL } },
      },
    ];
    const INCOMING_CONTEXTS = [
      { label: 'no request context', context: NO_CONTEXT },
      { label: 'an empty request context', context: {} },
      {
        label: 'revision 2',
        context: { [KEY]: { version: 1, revision: 2 } },
      },
      {
        label: 'revision 3 with a deadline',
        context: { [KEY]: { version: 1, revision: 3, deadlineAt: 9 } },
      },
      {
        label: 'revision 3 with an intent',
        context: {
          [KEY]: { version: 1, revision: 3, transitionIntent: INTENT },
        },
      },
      {
        label: 'revision 4',
        context: { [KEY]: { version: 1, revision: 4 } },
      },
      {
        label: 'revision 4 with the terminal',
        context: { [KEY]: { version: 1, revision: 4, terminal: TERMINAL } },
      },
    ];
    const PAIRS = STORED_CONTEXTS.flatMap((stored) =>
      INCOMING_CONTEXTS.map((incoming) => ({ stored, incoming })),
    );

    function runningWith(context: unknown): WorkflowRunState {
      return {
        ...pending(),
        status: 'running',
        ...(context === NO_CONTEXT ? {} : { requestContext: context }),
      } as WorkflowRunState;
    }

    it.each(
      PAIRS,
    )('writes over $stored.label with $incoming.label as SQLite does', async ({
      stored,
      incoming,
    }) => {
      // #given two rows holding the same stored snapshot, the second also
      // carrying a value nested past the depth SQLite parses
      const h = await fixture();
      const at = '2026-10-04T00:00:00.000Z';
      const storedSnapshot = runningWith(stored.context);
      for (const [name, value] of [
        ['sql-path', storedSnapshot],
        ['worker-path', withDeepValue(storedSnapshot)],
      ] as const)
        h.sql
          .prepare(
            `INSERT INTO mastra_workflow_snapshot
              (workflow_name, run_id, resourceId, snapshot, createdAt, updatedAt)
              VALUES (?, 'run', NULL, ?, ?, ?)`,
          )
          .run(name, JSON.stringify(value), at, at);
      expect(
        h.sql
          .prepare(
            'SELECT workflow_name, json_valid(snapshot) AS valid FROM mastra_workflow_snapshot ORDER BY workflow_name',
          )
          .all(),
      ).toEqual([
        { workflow_name: 'sql-path', valid: 1 },
        { workflow_name: 'worker-path', valid: 0 },
      ]);
      const row = (workflowName: string) =>
        h.sql
          .prepare(
            'SELECT * FROM mastra_workflow_snapshot WHERE workflow_name = ?',
          )
          .get(workflowName);
      const before = { sql: row('sql-path'), worker: row('worker-path') };

      // #when the same incoming snapshot is persisted to each
      const write = (workflowName: string) =>
        h.domain
          .persistWorkflowSnapshot({
            workflowName,
            runId: 'run',
            snapshot: runningWith(incoming.context),
          })
          .then(
            () => 'written' as const,
            (error: unknown) => error,
          );
      const outcomes = [await write('sql-path'), await write('worker-path')];

      // #then both are written with the same bytes, or both are refused and
      // keep their rows
      const [viaSql, viaWorker] = outcomes;
      if (viaSql === 'written') {
        expect(viaWorker).toBe('written');
        expect((row('worker-path') as { snapshot: string }).snapshot).toBe(
          (row('sql-path') as { snapshot: string }).snapshot,
        );
      } else {
        expect(viaSql).toBeInstanceOf(RunSettledConflictError);
        expect(viaWorker).toBeInstanceOf(RunSettledConflictError);
        expect(row('sql-path')).toEqual(before.sql);
        expect(row('worker-path')).toEqual(before.worker);
      }
    });
  });

  it('writes the same rows as @mastra/cloudflare-d1 for new and existing runs', async () => {
    // #given the guarded domain and Mastra's own, each on its own database,
    // under one fixed clock
    vi.useFakeTimers({
      now: Date.parse('2026-02-03T04:05:06.007Z'),
      toFake: ['Date'],
    });
    onTestFinished(() => {
      vi.useRealTimers();
    });
    const guarded = await fixture();
    const plainSql = openSqlite();
    const plain = new WorkflowsStorageD1({
      binding: sqliteUnitDatabase(plainSql) as never,
    });
    await plain.init();
    const writes = [
      { runId: 'defaulted' },
      { runId: 'string-resource', resourceId: 'resource-1' },
      {
        runId: 'object-resource',
        resourceId: { tenant: 't' } as unknown as string,
      },
      {
        runId: 'date-resource',
        resourceId: new Date(0) as unknown as string,
      },
      {
        runId: 'given-times',
        createdAt: new Date('2026-01-01T00:00:00.000Z'),
        updatedAt: new Date('2026-01-02T00:00:00.000Z'),
      },
      { runId: 'defaulted', resourceId: 'changed-on-conflict' },
      {
        runId: 'given-times',
        createdAt: new Date('2027-01-01T00:00:00.000Z'),
      },
    ];

    // #when both persist the same sequence
    for (const write of writes)
      for (const domain of [guarded.domain, plain])
        await domain.persistWorkflowSnapshot({
          workflowName: 'workflow',
          snapshot: { ...pending(), runId: write.runId },
          ...write,
        });

    // #then
    const rows = (sql: ReturnType<typeof openSqlite>) =>
      sql
        .prepare('SELECT * FROM mastra_workflow_snapshot ORDER BY run_id')
        .all();
    expect(rows(guarded.sql)).toEqual(rows(plainSql));
  });

  describe('liveness touch', () => {
    const TOUCHED_AT = new Date(TOUCHED_MS).toISOString();

    it.each(
      STORED_FORMS,
    )('marks an unsettled row live and moves its updatedAt (stored %s)', async (form) => {
      // #given an unsettled row with a run lifecycle
      const h = await fixture();
      await persist(
        h.domain,
        snapshot('running', { version: 1, revision: 2, deadlineAt: 50 }),
      );
      storeAs(h, form);
      const [before] = h.rows() as { snapshot: string; updatedAt: string }[];

      // #when
      const touched = await h.capability.touchRun?.(ADDRESS, TOUCHED_MS);

      // #then the row is live, with a new updatedAt and the same snapshot
      expect(touched).toBe('live');
      expect(h.rows()).toEqual([{ ...before, updatedAt: TOUCHED_AT }]);
    });

    it.each(
      SETTLED_FORMS,
    )('reports a row settled by %s (stored %s) and leaves it as it is', async (marker, form) => {
      // #given a row settled by the marker
      const h = await fixture();
      await persist(h.domain, snapshot('failed', SETTLED[marker].lifecycle));
      storeAs(h, form);
      const settled = h.rows();

      // #when
      const touched = await h.capability.touchRun?.(ADDRESS, TOUCHED_MS);

      // #then
      expect(touched).toBe('settled');
      expect(h.rows()).toEqual(settled);
    });

    it.each(
      STORED_FORMS,
    )('reports a close-pending row settled and leaves it as it is (stored %s)', async (form) => {
      const h = await fixture();
      await persist(h.domain, snapshot('waiting', CLOSE_PENDING));
      storeAs(h, form);
      const pendingClose = h.rows();

      expect(await h.capability.touchRun?.(ADDRESS, TOUCHED_MS)).toBe(
        'settled',
      );
      expect(h.rows()).toEqual(pendingClose);
    });

    it('reports an absent row and writes none', async () => {
      // #given no run row
      const h = await fixture();

      // #when
      const touched = await h.capability.touchRun?.(ADDRESS, TOUCHED_MS);

      // #then
      expect(touched).toBe('absent');
      expect(h.rows()).toEqual([]);
    });

    it('marks a row whose stored bytes are not JSON live', async () => {
      // #given a row whose stored bytes are not JSON
      const h = await fixture();
      await persist(h.domain, snapshot('running'));
      h.sql
        .prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?')
        .run('{not json');

      // #when
      const touched = await h.capability.touchRun?.(ADDRESS, TOUCHED_MS);

      // #then
      expect(touched).toBe('live');
      expect(h.rows()).toMatchObject([
        { snapshot: '{not json', updatedAt: TOUCHED_AT },
      ]);
    });

    it('reports a row live without moving it when its snapshot changes during the touch', async () => {
      // #given an unsettled row SQLite cannot parse, which another writer
      // rewrites right after the touch decided it
      const h = await fixture();
      await persist(h.domain, snapshot('running'));
      makeUnreadable(h);
      const [before] = h.rows() as { snapshot: string; updatedAt: string }[];
      let rewrite = '';
      interceptStatements(h, 'after', isLiveDecision, () => {
        rewrite = makeUnreadable(h, { attempt: 1 });
      });

      // #when the leg touches it
      const touched = await h.capability.touchRun?.(ADDRESS, TOUCHED_MS);

      // #then the row reads live and keeps the other writer's bytes and its
      // updatedAt
      expect(touched).toBe('live');
      expect(h.rows()).toEqual([{ ...before, snapshot: rewrite }]);
    });

    it.each([
      { failing: 'row read', matches: isRowRead },
      { failing: 'decision', matches: isLiveDecision },
    ])('answers 503 and leaves the row when the $failing of a touch of a row SQLite cannot parse fails', async ({
      matches,
    }) => {
      // #given a row SQLite cannot parse, and one failing statement
      const h = await fixture();
      await persist(h.domain, snapshot('running'));
      makeUnreadable(h);
      const before = h.rows();
      interceptStatements(h, 'before', matches, () => {
        throw new Error('storage unavailable');
      });

      // #when the leg touches it
      const touched = h.capability.touchRun?.(ADDRESS, TOUCHED_MS);

      // #then
      await expect(touched).rejects.toMatchObject({
        name: 'ExecutionFenceUnreadableError',
        reason: { code: 'EXECUTION_FENCE_UNREADABLE' },
      });
      expect(h.rows()).toEqual(before);
    });
  });

  describe('a lifecycle nested past the depth SQLite parses', () => {
    /** A run row whose lifecycle itself, not a sibling of it, SQLite cannot parse. */
    async function deepLifecycleRow() {
      const h = await fixture();
      await persist(h.domain, snapshot('running'));
      h.sql.prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?').run(
        JSON.stringify(
          snapshot('running', {
            version: 1,
            revision: 3,
            filler: nestedArray(PAST_SQLITE_JSON_DEPTH),
          }),
        ),
      );
      expectUnreadable(h);
      return h;
    }

    it('refuses a write over the row', async () => {
      // #given
      const h = await deepLifecycleRow();
      const before = h.rows();

      // #when a write persists over it
      const outcome = persist(h.domain, snapshot('running'));

      // #then the decision fails closed
      await expect(outcome).rejects.toMatchObject({
        name: 'RunSettledConflictError',
      });
      expect(h.rows()).toEqual(before);
    });

    it('reports the row settled to the liveness touch', async () => {
      // #given
      const h = await deepLifecycleRow();
      const before = h.rows();

      // #when the leg touches it
      const touched = await h.capability.touchRun?.(ADDRESS, TOUCHED_MS);

      // #then the decision fails closed
      expect(touched).toBe('settled');
      expect(h.rows()).toEqual(before);
    });
  });
});

describe('snapshot replacement input', () => {
  const VALID_TIME = '2026-10-04T00:00:00.000Z';

  it.each([
    {
      label: 'snapshot is not JSON',
      replacement: { snapshot: '{', updatedAt: VALID_TIME },
    },
    {
      label: 'snapshot is a JSON array',
      replacement: { snapshot: '[]', updatedAt: VALID_TIME },
    },
    {
      label: 'snapshot is JSON null',
      replacement: { snapshot: 'null', updatedAt: VALID_TIME },
    },
    {
      label: 'snapshot is a JSON number',
      replacement: { snapshot: '1', updatedAt: VALID_TIME },
    },
    {
      label: 'updatedAt is a date without a time',
      replacement: {
        snapshot: JSON.stringify(pending()),
        updatedAt: '2026-10-04',
      },
    },
    {
      label: 'updatedAt is not a time',
      replacement: {
        snapshot: JSON.stringify(pending()),
        updatedAt: 'not a time',
      },
    },
    {
      label: 'updatedAt is an ISO time without milliseconds',
      replacement: {
        snapshot: JSON.stringify(pending()),
        updatedAt: '2026-10-04T00:00:00Z',
      },
    },
  ])('refuses a replacement whose $label and leaves the row', async ({
    replacement,
  }) => {
    // #given a persisted run row
    const h = await fixture();
    await h.domain.persistWorkflowSnapshot({
      workflowName: 'workflow',
      runId: 'run',
      snapshot: pending(),
    });
    const address = { workflowId: 'workflow', runId: 'run' };
    const row = await h.capability.readSnapshot(address);
    if (!row) throw new Error('run row missing');

    // #when the exact row is replaced with the malformed input
    const replaced = h.capability.replaceSnapshot?.(row, replacement);

    // #then it rejects and the row keeps its bytes
    await expect(replaced).rejects.toThrow();
    expect(await h.capability.readSnapshot(address)).toEqual(row);
  });

  it('refuses a replacement SQLite cannot parse over a row SQLite can parse', async () => {
    // #given a persisted run row SQLite can parse
    const h = await fixture();
    await h.domain.persistWorkflowSnapshot({
      workflowName: 'workflow',
      runId: 'run',
      snapshot: pending(),
    });
    const address = { workflowId: 'workflow', runId: 'run' };
    const row = await h.capability.readSnapshot(address);
    if (!row) throw new Error('run row missing');

    // #when the exact row is replaced with a snapshot nested past the depth
    // SQLite parses
    const replaced = h.capability.replaceSnapshot?.(row, {
      snapshot: JSON.stringify(withDeepValue(pending())),
      updatedAt: '2026-10-04T00:00:00.000Z',
    });

    // #then it is refused as state that cannot be stored and the row keeps its bytes
    await expect(replaced).rejects.toMatchObject({
      name: 'RunStateNotStorableError',
      status: 422,
    });
    expect(await h.capability.readSnapshot(address)).toEqual(row);
  });

  it('replaces a row SQLite cannot parse with a snapshot SQLite cannot parse', async () => {
    // #given a persisted run row nested past the depth SQLite parses
    const h = await fixture();
    await h.domain.persistWorkflowSnapshot({
      workflowName: 'workflow',
      runId: 'run',
      snapshot: pending(),
    });
    h.sql
      .prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?')
      .run(JSON.stringify(withDeepValue(pending())));
    const address = { workflowId: 'workflow', runId: 'run' };
    const row = await h.capability.readSnapshot(address);
    if (!row) throw new Error('run row missing');

    // #when the exact row is replaced with another such snapshot
    const replacement = JSON.stringify({
      ...withDeepValue(pending()),
      status: 'cancelled',
    });
    const replaced = await h.capability.replaceSnapshot?.(row, {
      snapshot: replacement,
      updatedAt: '2026-10-04T00:00:00.000Z',
    });

    // #then it is stored as given
    expect(replaced).toBe(true);
    expect(h.rows()).toMatchObject([{ snapshot: replacement }]);
  });
});

describe('run lifecycle patch', () => {
  const ADDRESS = { workflowId: 'workflow', runId: 'run' };
  const UPDATED_AT = '2026-10-04T00:00:00.000Z';
  const PATCH = {
    lifecycle: {
      version: 1 as const,
      revision: 2,
      transitionIntent: {
        status: 'cancelled' as const,
        requestedAt: 50,
        replayPrincipals: [OWNER],
      },
    },
    timestamp: 456,
    updatedAt: UPDATED_AT,
  };
  const SETTLED = {
    terminal: {
      terminal: {
        status: 'cancelled',
        error: { code: 'CANCELLED', message: 'run was cancelled' },
        transitionedAt: 100,
        replayPrincipals: [OWNER],
      },
    },
    interruptedAt: { interruptedAt: 100 },
    startOutcomeUnknownAt: { startOutcomeUnknownAt: 100 },
    stateNotStorableAt: { stateNotStorableAt: 100 },
    questionResumeFailedAt: { questionResumeFailedAt: 100 },
    invalidChildAwaitAt: { invalidChildAwaitAt: 100 },
    childAwaitResumeFailedAt: { childAwaitResumeFailedAt: 100 },
  } as const satisfies Record<
    (typeof RUN_SETTLING_MARKERS)[number],
    Record<string, unknown>
  >;

  function running(requestContext?: Record<string, unknown>): WorkflowRunState {
    return {
      ...pending(),
      status: 'running',
      ...(requestContext ? { requestContext } : {}),
    };
  }

  async function seeded(row: WorkflowRunState | string | undefined) {
    const h = await fixture();
    if (typeof row === 'string') {
      await h.domain.persistWorkflowSnapshot({
        workflowName: 'workflow',
        runId: 'run',
        snapshot: pending(),
      });
      h.sql
        .prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?')
        .run(row);
    } else if (row) {
      await h.domain.persistWorkflowSnapshot({
        workflowName: 'workflow',
        runId: 'run',
        snapshot: row,
      });
    }
    return h;
  }

  it.each([
    {
      label: 'status and revision',
      expected: { status: 'running', lifecycleRevision: 1 },
    },
    {
      label: 'status, revision and lifecycle',
      expected: {
        status: 'running',
        lifecycleRevision: 1,
        lifecycle: { version: 1, revision: 1 },
      },
    },
  ])('writes the lifecycle and timestamp of the row it expects by $label and no other field', async ({
    expected,
  }) => {
    // #given a running row at lifecycle revision 1 with other context
    const before = running({
      app: { text: 'λ😀', fraction: 1.5 },
      [RUN_LIFECYCLE_CONTEXT_KEY]: { version: 1, revision: 1 },
    });
    const h = await seeded(before);

    // #when the patch names that row
    const patched = await h.capability.patchRunLifecycle?.(
      ADDRESS,
      expected,
      PATCH,
    );

    // #then only the lifecycle, the timestamp and `updatedAt` changed
    expect(patched).toBe(true);
    const row = await h.capability.readSnapshot(ADDRESS);
    expect(JSON.parse(row?.snapshot ?? 'null')).toEqual({
      ...before,
      timestamp: 456,
      requestContext: {
        ...before.requestContext,
        [RUN_LIFECYCLE_CONTEXT_KEY]: PATCH.lifecycle,
      },
    });
    expect(row?.updatedAt).toBe(UPDATED_AT);
  });

  it('creates the request context of a row that has none', async () => {
    // #given a running row with no request context
    const h = await seeded(running());

    // #when the patch expects no lifecycle
    const patched = await h.capability.patchRunLifecycle?.(
      ADDRESS,
      { status: 'running' },
      PATCH,
    );

    // #then
    expect(patched).toBe(true);
    const row = await h.capability.readSnapshot(ADDRESS);
    expect(JSON.parse(row?.snapshot ?? 'null')).toEqual({
      ...running(),
      timestamp: 456,
      requestContext: { [RUN_LIFECYCLE_CONTEXT_KEY]: PATCH.lifecycle },
    });
  });

  it.each([
    {
      label: 'its status differs from the one expected',
      row: running({
        [RUN_LIFECYCLE_CONTEXT_KEY]: { version: 1, revision: 1 },
      }),
      expected: { status: 'waiting', lifecycleRevision: 1 },
    },
    {
      label: 'its lifecycle revision differs from the one expected',
      row: running({
        [RUN_LIFECYCLE_CONTEXT_KEY]: { version: 1, revision: 3 },
      }),
      expected: { status: 'running', lifecycleRevision: 1 },
    },
    {
      label:
        'its lifecycle differs from the one expected at the expected revision',
      row: running({
        [RUN_LIFECYCLE_CONTEXT_KEY]: {
          version: 1,
          revision: 1,
          deadlineAt: 99,
        },
      }),
      expected: {
        status: 'running',
        lifecycleRevision: 1,
        lifecycle: { version: 1, revision: 1, deadlineAt: 10 },
      },
    },
    {
      label: 'it has a lifecycle where none was expected',
      row: running({
        [RUN_LIFECYCLE_CONTEXT_KEY]: { version: 1, revision: 1 },
      }),
      expected: { status: 'running' },
    },
    {
      label: 'it has no lifecycle where one was expected',
      row: running({ other: true }),
      expected: { status: 'running', lifecycleRevision: 1 },
    },
    {
      label: 'its lifecycle records a disputed economic operation',
      row: running({
        [RUN_LIFECYCLE_CONTEXT_KEY]: {
          version: 1,
          revision: 1,
          economicOperations: [{ id: 'charge-1', settlementState: 'disputed' }],
        },
      }),
      expected: { status: 'running', lifecycleRevision: 1 },
    },
    {
      label: 'its close waits for the host',
      row: running({ [RUN_LIFECYCLE_CONTEXT_KEY]: CLOSE_PENDING }),
      expected: { status: 'running', lifecycleRevision: 3 },
    },
    {
      label: 'its snapshot is not JSON',
      row: '{',
      expected: { status: 'running' },
    },
    {
      label: 'its request context is not an object',
      row: JSON.stringify({ ...running(), requestContext: 'text' }),
      expected: { status: 'running' },
    },
    {
      label: 'its snapshot nests past the depth SQLite reads',
      row: JSON.stringify({
        ...running(),
        result: nestedArray(PAST_SQLITE_JSON_DEPTH),
      }),
      expected: { status: 'running' },
    },
    {
      label: 'the run has no row',
      row: undefined,
      expected: { status: 'running' },
    },
    ...(
      Object.entries(SETTLED) as [
        keyof typeof SETTLED,
        Record<string, unknown>,
      ][]
    ).map(([marker, settled]) => ({
      label: `it is settled by ${marker}`,
      row: running({
        [RUN_LIFECYCLE_CONTEXT_KEY]: { version: 1, revision: 1, ...settled },
      }),
      expected: { status: 'running', lifecycleRevision: 1 },
    })),
  ])('writes nothing when $label', async ({ row, expected }) => {
    // #given the row
    const h = await seeded(row);
    const before = h.rows();

    // #when the patch expects a different row
    const patched = await h.capability.patchRunLifecycle?.(
      ADDRESS,
      expected,
      PATCH,
    );

    // #then it reports no write and the table keeps its bytes
    expect(patched).toBe(false);
    expect(h.rows()).toEqual(before);
  });

  it.each([
    {
      label: 'lifecycle is an array',
      call: [ADDRESS, { status: 'running' }, { ...PATCH, lifecycle: [] }],
    },
    {
      label: 'timestamp is not an integer',
      call: [ADDRESS, { status: 'running' }, { ...PATCH, timestamp: 1.5 }],
    },
    {
      label: 'timestamp is negative',
      call: [ADDRESS, { status: 'running' }, { ...PATCH, timestamp: -1 }],
    },
    {
      label: 'updatedAt is not in toISOString form',
      call: [
        ADDRESS,
        { status: 'running' },
        { ...PATCH, updatedAt: '2026-10-04' },
      ],
    },
    {
      label: 'expected revision is not an integer',
      call: [ADDRESS, { status: 'running', lifecycleRevision: 1.5 }, PATCH],
    },
    {
      label: 'expected lifecycle is an array',
      call: [ADDRESS, { status: 'running', lifecycle: [] }, PATCH],
    },
    {
      label: 'run address is not path safe',
      call: [{ ...ADDRESS, runId: '../run' }, { status: 'running' }, PATCH],
    },
  ])('refuses a patch whose $label and writes nothing', async ({ call }) => {
    // #given a running row
    const h = await seeded(running());
    const before = h.rows();

    // #when the patch is malformed
    const patched = (
      h.capability.patchRunLifecycle as (...args: unknown[]) => Promise<boolean>
    )(...call);

    // #then it rejects and the table keeps its bytes
    await expect(patched).rejects.toThrow();
    expect(h.rows()).toEqual(before);
  });
});

describe('owned initial terminalization outcome marker', () => {
  it('lets a recorded intent, not the outcome marker, settle a marked repair', async () => {
    // #given an admitted row whose cancellation was recorded
    const h = await terminalFixture();
    const request = h.replace((runSnapshot) => {
      runSnapshot.requestContext[RUN_LIFECYCLE_CONTEXT_KEY] = {
        version: 1,
        revision: 1,
        transitionIntent: {
          status: 'cancelled',
          requestedAt: 1,
          replayPrincipals: [{ kind: 'service', id: 'original' }],
        },
      };
    });

    // #when
    const result = await h.capability.terminalizeInitialAdmission({
      ...request,
      markOutcomeUnknown: true,
    });

    // #then
    if (result.kind === 'conflict') throw new Error('unexpected conflict');
    const lifecycle = JSON.parse(result.row.snapshot).requestContext[
      RUN_LIFECYCLE_CONTEXT_KEY
    ];
    expect(lifecycle.terminal).toMatchObject({ status: 'cancelled' });
    expect(lifecycle).not.toHaveProperty('startOutcomeUnknownAt');
  });

  it('refuses a marker flag other than true without writing', async () => {
    const h = await terminalFixture();
    const before = h.rows();

    const outcome = h.capability.terminalizeInitialAdmission({
      ...h.request,
      markOutcomeUnknown: 'yes' as unknown as true,
    });

    await expect(outcome).rejects.toBeInstanceOf(InvalidExecutionIdentityError);
    expect(h.rows()).toEqual(before);
  });
});
