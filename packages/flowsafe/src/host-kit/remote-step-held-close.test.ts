// SPDX-License-Identifier: Apache-2.0
import type { DurableObjectState } from '@cloudflare/workers-types';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import {
  deploymentIdentityDatabase,
  deploymentIdentityRequest,
  TEST_DEPLOYMENT_IDENTITY_SECRET,
} from '../../test-support/deployment-identity.js';
import { durableKeyValueStorageFixture } from '../../test-support/durable-key-value-storage.js';
import { createAgentThreadTopology } from '../agent-host/thread-topology.js';
import {
  createWorkflowRemoteStepPreRoute,
  WORKFLOW_REMOTE_STEP_ROUTE,
} from '../agent-host/workflow-remote-step-route.js';
import {
  D1ResourceOwnershipStore,
  type ExecutionPrincipal,
  encodeExecutionPrincipal,
  type ResourceOwnershipDatabase,
} from '../approval-api/index.js';
import { createD1Storage } from '../do-runner/d1-storage.js';
import type { DeploymentIdentityEnv } from '../do-runner/deployment-identity.js';
import { DurableObjectRunner } from '../do-runner/durable-object.js';
import {
  type ExecutionFenceDatabase,
  ExecutionFenceStore,
} from '../do-runner/execution-fence.js';
import { EXECUTION_PRINCIPAL_HEADER } from '../do-runner/execution-principal-header.js';
import { init } from '../do-runner/init.js';
import type { WorkflowRemoteStepHost } from '../do-runner/remote-step-close-notice.js';
import {
  REMOTE_STEP_EPOCH_TABLE,
  REMOTE_STEP_HOLD_TABLE,
  type RemoteStepHoldOutcome,
  type RemoteStepSettlingOutcome,
} from '../do-runner/remote-step-control.js';
import {
  REMOTE_STEP_TABLE,
  RemoteStepJournal,
  WORKFLOW_REMOTE_STEP_MARKER,
} from '../do-runner/remote-step-journal.js';
import { lifecycleFromRequestContext } from '../do-runner/run-lifecycle.js';
import type { RunnerRuntime } from '../do-runner/runtime.js';
import { StartIdempotencyStore } from '../do-runner/start-idempotency.js';
import type { RunnerStubLike } from './do-run-topology.js';
import {
  createFlowsafeWorker,
  type FlowsafeWorkerEnv,
} from './flowsafe-worker.js';
import { staticTokenVerifier } from './verifier.js';

const SECRET = 'private-admin-secret-00000000000001';
const DIGEST = 'a'.repeat(64);
const OTHER_DIGEST = 'b'.repeat(64);
const START = Date.UTC(2030, 0, 1);
const INVOCATION_MS = 60_000;
const OWNER: ExecutionPrincipal = {
  kind: 'human',
  id: 'owner-1',
  role: 'operator',
};
const STRANGER: ExecutionPrincipal = {
  kind: 'human',
  id: 'owner-2',
  role: 'operator',
};

/** The private route, the run object and the journal over one database. */
async function heldCloseHarness(
  hostHeldClose: true | { workflowIds: readonly string[] } = true,
) {
  const db = deploymentIdentityDatabase() as ExecutionFenceDatabase &
    ResourceOwnershipDatabase;
  const storage = createD1Storage({ binding: db });
  const fence = new ExecutionFenceStore(db);
  await fence.seed('open');
  const ownership = new D1ResourceOwnershipStore(db);
  const host = { settlesCloses: true };
  const race: { before?: () => Promise<void>; after?: () => Promise<void> } =
    {};

  const buildRuntime = () => {
    const app = init(
      { storage },
      {
        executionFence: fence,
        startIdempotency: new StartIdempotencyStore(db),
      },
    );
    const schema = z.looseObject({});
    for (const id of ['remote', 'unlisted'])
      app
        .createWorkflow({ id, inputSchema: schema, outputSchema: schema })
        .then(
          app.createStep({
            id: 'execute',
            inputSchema: schema,
            outputSchema: schema,
            execute: async ({ suspend }) =>
              suspend({
                type: 'suspension',
                remoteStep: {
                  marker: WORKFLOW_REMOTE_STEP_MARKER,
                  request: { input: 'trusted' },
                },
              }),
          }),
        )
        .commit();
    return app.runtime;
  };
  const buildJournal = (runtime: RunnerRuntime) =>
    new RemoteStepJournal({
      db,
      fence,
      runtime,
      deploymentId: 'acme',
      tablePrefix: '',
      allowedToolIds: ['unused'],
      verifyCompletion: async () => {
        throw new Error('agent completion unavailable');
      },
      verifyWorkflowCompletion: async () => undefined,
      hostHeldClose,
      now: () => Date.now(),
    });
  const journal = buildJournal(buildRuntime());

  class HeldCloseRunner extends DurableObjectRunner<DeploymentIdentityEnv> {
    protected build() {
      return buildRuntime();
    }
    protected runOwnership() {
      return ownership;
    }
    protected scheduleSource() {
      return undefined;
    }
    protected runLifecycle() {
      return { abandonApprovals: async () => undefined };
    }
    protected async workflowRemoteSteps(
      _env: DeploymentIdentityEnv,
      runtime: RunnerRuntime,
    ) {
      const reader = buildJournal(runtime);
      await reader.initialize();
      const read = reader.readCloseBlockers.bind(reader);
      reader.readCloseBlockers = async (workflowId, runId) => {
        const { before, after } = race;
        race.before = undefined;
        await before?.();
        const blockers = await read(workflowId, runId);
        race.after = undefined;
        await after?.();
        return blockers;
      };
      return reader;
    }
    protected workflowRemoteStepHost(): WorkflowRemoteStepHost {
      return host.settlesCloses
        ? { notifyClosePending: async () => undefined }
        : {};
    }
  }

  const identity = {
    DB: db,
    DEPLOYMENT_TENANT: 'acme',
    DEPLOYMENT_IDENTITY_SECRET: TEST_DEPLOYMENT_IDENTITY_SECRET,
  };
  const runners = new Map<string, HeldCloseRunner>();
  const runner = (name: string) => {
    const existing = runners.get(name);
    if (existing) return existing;
    const created = new HeldCloseRunner(
      {
        id: { name },
        storage: durableKeyValueStorageFixture().storage,
      } as unknown as DurableObjectState,
      identity as unknown as DeploymentIdentityEnv,
    );
    runners.set(name, created);
    return created;
  };
  const env = {
    ...identity,
    MAINTENANCE_ADMIN_SECRET: SECRET,
    RUNNER: {
      idFromName: (name: string) => name,
      get: (name: string): RunnerStubLike => ({
        fetch: (url, requestInit) =>
          runner(name).fetch(new Request(url, requestInit)),
      }),
    },
    MAINTENANCE: {
      idFromName: (name: string) => name,
      get: () => ({ fetch: async () => new Response(null, { status: 204 }) }),
    },
  } as unknown as FlowsafeWorkerEnv;
  const worker = createFlowsafeWorker<FlowsafeWorkerEnv>({
    workflows: [
      { id: 'remote', title: 'Remote', description: 'test', sampleInput: {} },
    ],
    systemPrincipalId: 'test-system',
    buildVerifier: () => staticTokenVerifier(new Map()),
    maintenance: { sweepIntervalMs: 900_000, purgeIntervalMs: 3_600_000 },
    preRoutes: createWorkflowRemoteStepPreRoute(
      journal,
      createAgentThreadTopology(
        {
          idFromName: (name: string) => name,
          get: () => {
            throw new Error('thread object is not used');
          },
        },
        TEST_DEPLOYMENT_IDENTITY_SECRET,
        {
          startIdempotency: 'none',
          executionFence: 'none',
          workflowRemoteStepDispatch: journal,
        },
      ),
    ),
  });

  const answerOf = async (response: Response) => ({
    status: response.status,
    body: (await response.json()) as Record<string, unknown>,
  });
  const runRequest = (
    path: string,
    body: unknown,
    principal: ExecutionPrincipal,
  ) =>
    deploymentIdentityRequest(`http://do${path}`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        [EXECUTION_PRINCIPAL_HEADER]: encodeExecutionPrincipal(principal),
      },
      body: JSON.stringify(body),
    });
  const rows = async (sql: string, ...values: unknown[]) =>
    (
      await db
        .prepare(sql)
        .bind(...values)
        .all<Record<string, unknown>>()
    ).results;

  const start = async (
    runId: string,
    {
      workflowId = 'remote',
      principal = OWNER,
      deadlineMs,
      consume = true,
    }: {
      workflowId?: 'remote' | 'unlisted';
      principal?: ExecutionPrincipal;
      deadlineMs?: number;
      consume?: boolean;
    } = {},
  ) => {
    const started = await runner(`${workflowId}:${runId}`).fetch(
      runRequest(
        '/runs',
        { workflowId, runId, inputData: {}, deadlineMs },
        principal,
      ),
    );
    expect(started.status).toBe(200);
    await journal.initialize();
    const { invocationId } = await journal.registerWorkflow(
      {
        targetKind: 'workflow',
        deploymentId: 'acme',
        tablePrefix: '',
        workflowId,
        runId,
      },
      START + INVOCATION_MS,
      principal,
    );
    const permit = await journal.issuePermit(invocationId, 30_000);
    if (consume)
      expect(await journal.consumePermit(permit)).toMatchObject({
        kind: 'accepted',
      });

    const lifecycle = async () => {
      const [row] = await rows(
        'SELECT snapshot FROM mastra_workflow_snapshot WHERE workflow_name = ? AND run_id = ?',
        workflowId,
        runId,
      );
      return lifecycleFromRequestContext(
        JSON.parse(String(row?.snapshot)).requestContext,
      );
    };
    return {
      runId,
      invocationId,
      permit,
      lifecycle,
      owner: () => ownership.owner('run', runId),
      terminate: async () =>
        answerOf(
          await runner(`${workflowId}:${runId}`).fetch(
            runRequest(`/runs/${workflowId}/${runId}/terminate`, {}, principal),
          ),
        ),
      /** Consumed, unsettled invocations of a run that has ended. */
      stranded: async () =>
        (await lifecycle())?.terminal
          ? (
              await rows(
                `SELECT invocation_id FROM ${REMOTE_STEP_TABLE}
                  WHERE run_id = ? AND permit_consumed_at IS NOT NULL
                    AND status IN ('dispatched', 'result-retained')`,
                runId,
              )
            ).length
          : 0,
    };
  };
  type Run = Awaited<ReturnType<typeof start>>;

  const settlement = (
    run: Run,
    {
      outcome = 'expire-no-effect',
      digest = DIGEST,
      permitGeneration = 1,
      also = [],
    }: {
      outcome?: RemoteStepSettlingOutcome;
      digest?: string;
      permitGeneration?: number;
      also?: Run[];
    } = {},
  ) => ({
    invocationId: run.invocationId,
    digest,
    invocations: [run, ...also].map(({ invocationId }) => ({
      invocationId,
      permitGeneration,
      outcome,
    })),
  });
  const send = async (
    operation: string,
    body: unknown,
    credential: string | undefined = SECRET,
  ) =>
    answerOf(
      await worker.fetch(
        new Request(`http://host${WORKFLOW_REMOTE_STEP_ROUTE}/${operation}`, {
          method: 'POST',
          headers: credential ? { authorization: `Bearer ${credential}` } : {},
          body: JSON.stringify(body),
        }),
        env,
        { waitUntil: () => undefined },
      ),
    );

  return {
    host,
    journal,
    ownership,
    race,
    runner,
    runRequest,
    send,
    settlement,
    start,
    settle: (run: Run, options?: Parameters<typeof settlement>[1]) =>
      send('settle-close', settlement(run, options)),
    /** Everything a settlement or a control operation may write. */
    stored: async () => ({
      runs: await rows(
        'SELECT run_id, snapshot FROM mastra_workflow_snapshot ORDER BY run_id',
      ),
      invocations: await rows(
        `SELECT * FROM ${REMOTE_STEP_TABLE} ORDER BY invocation_id`,
      ),
      holds: await rows(
        `SELECT * FROM ${REMOTE_STEP_HOLD_TABLE} ORDER BY invocation_id, reason`,
      ),
      epochs: await rows(
        `SELECT * FROM ${REMOTE_STEP_EPOCH_TABLE} ORDER BY invocation_id`,
      ),
    }),
  };
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['Date'], now: START });
  vi.spyOn(console, 'error').mockImplementation(() => {});
});

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe('permit consumption racing a terminate', () => {
  it.each([
    'before',
    'after',
  ] as const)('refuses a permit presented just %s the custody read', async (position) => {
    const h = await heldCloseHarness();
    const run = await h.start('run-1', { consume: false });
    const consumed: string[] = [];
    h.race[position] = async () => {
      consumed.push(
        await h.journal.consumePermit(run.permit).then(
          ({ kind }) => kind,
          () => 'refused',
        ),
      );
    };

    expect(await run.terminate()).toMatchObject({
      status: 200,
      body: { status: 'cancelled' },
    });

    expect(consumed).toEqual(['refused']);
    expect((await run.lifecycle())?.terminal?.status).toBe('cancelled');
    expect(await run.stranded()).toBe(0);
  });

  it('holds the close when the permit was consumed first', async () => {
    const h = await heldCloseHarness();
    const run = await h.start('run-1');

    expect(await run.terminate()).toMatchObject({
      status: 202,
      body: {
        closePending: {
          status: 'cancelled',
          requestedAt: START,
          invocations: [
            {
              invocationId: run.invocationId,
              permitGeneration: 1,
              dispatchEpoch: 1,
              deadlineAt: START + INVOCATION_MS,
              expired: false,
            },
          ],
        },
      },
    });

    expect((await run.lifecycle())?.terminal).toBeUndefined();
  });

  it('refuses a permit presented after the close', async () => {
    const h = await heldCloseHarness();
    const run = await h.start('run-1', { consume: false });
    expect((await run.terminate()).status).toBe(200);

    await expect(h.journal.consumePermit(run.permit)).rejects.toThrow();

    expect(await run.stranded()).toBe(0);
  });
});

describe('held close scoped to one workflow', () => {
  const scoped = () => heldCloseHarness({ workflowIds: ['remote'] });

  it('ends a consumed run of an unlisted workflow at once and holds a listed one', async () => {
    const h = await scoped();
    const unlisted = await h.start('run-1', { workflowId: 'unlisted' });
    const listed = await h.start('run-2');

    expect(await unlisted.terminate()).toMatchObject({
      status: 200,
      body: { status: 'cancelled' },
    });
    expect(await h.journal.getWorkflow(unlisted.invocationId)).toMatchObject({
      status: 'failed',
      settlementOutcome: 'terminal-not-success',
    });

    expect((await listed.terminate()).status).toBe(202);
    expect(await h.settle(listed)).toMatchObject({
      status: 200,
      body: { kind: 'committed', status: 'cancelled' },
    });
  });

  it('ends a cancel at the run deadline as timed_out only for a listed workflow', async () => {
    const h = await scoped();
    const unlisted = await h.start('run-1', {
      workflowId: 'unlisted',
      deadlineMs: 10_000,
    });
    const listed = await h.start('run-2', { deadlineMs: 10_000 });
    vi.setSystemTime(START + 10_000);

    expect(await unlisted.terminate()).toMatchObject({
      status: 200,
      body: { status: 'cancelled' },
    });
    expect(await listed.terminate()).toMatchObject({
      status: 202,
      body: { closePending: { status: 'timed_out' } },
    });
  });

  it('ends an unlisted run at once although its invocation is held', async () => {
    const h = await scoped();
    const run = await h.start('run-1', { workflowId: 'unlisted' });
    const generation = { invocationId: run.invocationId, permitGeneration: 1 };
    await h.journal.holdInvocation({ ...generation, holdDigest: DIGEST });

    expect(await run.terminate()).toMatchObject({
      status: 200,
      body: { status: 'cancelled' },
    });
    expect(await h.journal.getWorkflow(run.invocationId)).toMatchObject({
      status: 'dispatched',
    });
    expect(
      await h.journal.resolveHold({
        ...generation,
        outcome: 'expire-no-effect',
        digest: DIGEST,
      }),
    ).toMatchObject({ kind: 'resolved' });
  });

  it('expires an unlisted invocation in the sweep and reports only the listed one', async () => {
    const h = await scoped();
    const unlisted = await h.start('run-1', { workflowId: 'unlisted' });
    const listed = await h.start('run-2');
    vi.setSystemTime(START + INVOCATION_MS);

    expect(
      await h.journal.settleExpiredInvocations({ limit: 5 }),
    ).toMatchObject({
      settled: 1,
      awaitingHost: [{ workflowId: 'remote', runId: listed.runId }],
    });
    expect(await h.journal.getWorkflow(unlisted.invocationId)).toMatchObject({
      status: 'failed',
      settlementOutcome: 'deadline-expired',
    });
  });
});

describe('close settlement', () => {
  const OUTCOMES = [
    'cancel',
    'expire-no-effect',
    'expire-settled-effect',
  ] as const;
  type Close = 'cancelled' | 'cancelled after expiry' | 'timed_out';
  type Hold = 'none' | 'unresolved' | RemoteStepHoldOutcome;
  const EXPIRIES = ['expire-no-effect', 'expire-settled-effect'] as const;

  async function pendingClose(close: Close, hold: Hold) {
    vi.setSystemTime(START);
    const h = await heldCloseHarness();
    const run = await h.start('run-1', {
      deadlineMs: close === 'timed_out' ? 10_000 : undefined,
    });
    const { invocationId } = run;
    const resolve = (outcome: RemoteStepHoldOutcome) =>
      h.journal.resolveHold({
        invocationId,
        permitGeneration: 1,
        outcome,
        digest: OTHER_DIGEST,
      });
    if (hold !== 'none')
      await h.journal.holdInvocation({
        invocationId,
        permitGeneration: 1,
        holdDigest: OTHER_DIGEST,
      });
    // Only an open run can finalize, and any other resolution settles the
    // invocation, so the close would not wait for it.
    if (hold === 'finalize') await resolve(hold);
    vi.setSystemTime(
      START +
        {
          cancelled: 1_000,
          'cancelled after expiry': INVOCATION_MS,
          timed_out: 10_000,
        }[close],
    );
    expect((await run.terminate()).status).toBe(202);
    if (hold !== 'none' && hold !== 'unresolved' && hold !== 'finalize')
      await resolve(hold);
    return { h, run };
  }

  it.each<{
    hold: Hold;
    close: Close;
    legal: readonly RemoteStepSettlingOutcome[];
  }>([
    { hold: 'none', close: 'cancelled', legal: OUTCOMES },
    { hold: 'none', close: 'cancelled after expiry', legal: EXPIRIES },
    { hold: 'none', close: 'timed_out', legal: EXPIRIES },
    { hold: 'unresolved', close: 'cancelled', legal: [] },
    { hold: 'unresolved', close: 'cancelled after expiry', legal: [] },
    { hold: 'unresolved', close: 'timed_out', legal: [] },
    { hold: 'finalize', close: 'cancelled', legal: OUTCOMES },
    { hold: 'finalize', close: 'cancelled after expiry', legal: EXPIRIES },
    { hold: 'finalize', close: 'timed_out', legal: EXPIRIES },
    ...EXPIRIES.flatMap((hold) =>
      (['cancelled', 'cancelled after expiry', 'timed_out'] as const).map(
        (close) => ({ hold, close, legal: [hold] }),
      ),
    ),
    { hold: 'cancel', close: 'cancelled', legal: ['cancel'] },
  ])('settles a run $close with hold $hold only as $legal', async ({
    hold,
    close,
    legal,
  }) => {
    const status = close === 'timed_out' ? 'timed_out' : 'cancelled';
    for (const outcome of OUTCOMES) {
      const { h, run } = await pendingClose(close, hold);
      const before = await h.stored();
      const answer = await h.settle(run, { outcome });

      if (legal.includes(outcome)) {
        expect(answer, outcome).toEqual({
          status: 200,
          body: { kind: 'committed', status, settlementDigest: DIGEST },
        });
        expect((await run.lifecycle())?.terminal, outcome).toMatchObject({
          status,
          settlement: { digest: DIGEST },
        });
        expect(await run.stranded(), outcome).toBe(0);
      } else {
        expect(answer, outcome).toMatchObject({
          status: 409,
          body: {
            reason: {
              code:
                hold === 'unresolved'
                  ? 'REMOTE_STEP_HELD'
                  : 'RUN_CLOSE_SETTLEMENT_MISMATCH',
            },
          },
        });
        expect(await h.stored(), outcome).toEqual(before);
      }
    }
  });

  it('refuses another set of invocations and another generation', async () => {
    const { h, run } = await pendingClose('cancelled', 'none');
    const unlisted = await h.start('run-2');
    const before = await h.stored();

    for (const options of [{ also: [unlisted] }, { permitGeneration: 2 }])
      expect(await h.settle(run, options)).toMatchObject({
        status: 409,
        body: { reason: { code: 'RUN_CLOSE_SETTLEMENT_MISMATCH' } },
      });

    expect(await h.stored()).toEqual(before);
  });

  it('refuses another digest once a settlement is recorded', async () => {
    const { h, run } = await pendingClose('cancelled', 'none');
    const { digest, invocations } = h.settlement(run);
    await h.journal.recordCloseSettlement({ digest, invocations });

    expect(await h.settle(run, { digest: OTHER_DIGEST })).toMatchObject({
      status: 409,
      body: { reason: { code: 'RUN_CLOSE_SETTLEMENT_CONFLICT' } },
    });
    expect((await run.lifecycle())?.terminal).toBeUndefined();
    expect(await h.settle(run)).toMatchObject({
      status: 200,
      body: { kind: 'committed' },
    });
  });

  it('replays only the committed digest once ownership is released', async () => {
    const { h, run } = await pendingClose('cancelled', 'none');
    await h.settle(run);
    expect(await run.owner()).toBeUndefined();
    const before = await h.stored();

    expect(await h.settle(run)).toEqual({
      status: 200,
      body: {
        kind: 'replay',
        status: 'cancelled',
        settlementDigest: DIGEST,
      },
    });
    expect(await h.settle(run, { digest: OTHER_DIGEST })).toMatchObject({
      status: 409,
      body: { reason: { code: 'RUN_CLOSE_SETTLEMENT_CONFLICT' } },
    });
    expect(await h.stored()).toEqual(before);
  });

  it('refuses a settlement of a run that is not closing', async () => {
    const h = await heldCloseHarness();
    const run = await h.start('run-1');
    const before = await h.stored();

    expect(await h.settle(run)).toMatchObject({
      status: 409,
      body: { reason: { code: 'RUN_CLOSE_NOT_PENDING' } },
    });
    expect(await h.stored()).toEqual(before);
  });
});

describe('expiry sweep and a cancel of the same run', () => {
  it('leaves the invocation of an interrupted cancel to its close', async () => {
    const h = await heldCloseHarness();
    const run = await h.start('run-1');
    vi.setSystemTime(START + INVOCATION_MS - 1);
    h.race.before = async () => {
      throw new Error('object stopped');
    };
    expect((await run.terminate()).status).toBe(500);
    const interrupted = (await run.lifecycle())?.transitionIntent;
    expect(interrupted).toMatchObject({ status: 'cancelled' });
    expect(interrupted?.closeHold).toBeUndefined();

    vi.setSystemTime(START + INVOCATION_MS);
    const { awaitingHost } = await h.journal.settleExpiredInvocations({
      limit: 5,
    });
    // The host settles what the sweep reports while the run stores its close.
    for (const { invocationId, permitGeneration } of awaitingHost)
      await h.journal.holdInvocation({
        invocationId,
        permitGeneration,
        holdDigest: OTHER_DIGEST,
      });
    expect(await run.terminate()).toMatchObject({
      status: 202,
      body: { closePending: { invocations: [{ expired: false }] } },
    });
    for (const { invocationId, permitGeneration } of awaitingHost)
      await h.journal.resolveHold({
        invocationId,
        permitGeneration,
        outcome: 'expire-no-effect',
        digest: OTHER_DIGEST,
      });

    expect(await h.settle(run, { outcome: 'cancel' })).toMatchObject({
      status: 200,
      body: { kind: 'committed', status: 'cancelled' },
    });
  });

  it('ends a later cancel at once when the host settled the reported invocation', async () => {
    const h = await heldCloseHarness();
    const run = await h.start('run-1');
    vi.setSystemTime(START + INVOCATION_MS);
    const { awaitingHost } = await h.journal.settleExpiredInvocations({
      limit: 5,
    });
    expect(awaitingHost).toMatchObject([{ invocationId: run.invocationId }]);
    const generation = { invocationId: run.invocationId, permitGeneration: 1 };
    await h.journal.holdInvocation({ ...generation, holdDigest: DIGEST });
    await h.journal.resolveHold({
      ...generation,
      outcome: 'expire-settled-effect',
      digest: DIGEST,
    });

    expect(await run.terminate()).toMatchObject({
      status: 200,
      body: { status: 'cancelled' },
    });
  });
});

describe('close settlement authorization', () => {
  it('changes nothing without the host credential', async () => {
    const h = await heldCloseHarness();
    const run = await h.start('run-1');
    await run.terminate();
    const before = await h.stored();

    for (const credential of ['', 'wrong'])
      expect(
        (await h.send('settle-close', h.settlement(run), credential)).status,
      ).toBe(401);

    expect(await h.stored()).toEqual(before);
  });

  it('changes nothing when the run object is called without the deployment identity', async () => {
    const h = await heldCloseHarness();
    const run = await h.start('run-1');
    await run.terminate();
    const before = await h.stored();

    const response = await h.runner('remote:run-1').fetch(
      new Request('http://do/runs/remote/run-1/remote-step-close', {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          [EXECUTION_PRINCIPAL_HEADER]: encodeExecutionPrincipal(OWNER),
        },
        body: JSON.stringify(h.settlement(run)),
      }),
    );

    expect(response.ok).toBe(false);
    expect(await h.stored()).toEqual(before);
  });

  it.each([
    { label: 'another principal', target: 'run-1', principal: STRANGER },
    { label: 'another run', target: 'run-2', principal: OWNER },
  ])('changes nothing for $label', async ({ target, principal }) => {
    const h = await heldCloseHarness();
    const run = await h.start('run-1');
    const other = await h.start('run-2');
    await run.terminate();
    await other.terminate();
    const settle = () =>
      h
        .runner(`remote:${target}`)
        .fetch(
          h.runRequest(
            `/runs/remote/${target}/remote-step-close`,
            h.settlement(run),
            principal,
          ),
        );
    const before = await h.stored();

    expect((await settle()).status).toBe(404);
    expect(await h.stored()).toEqual(before);

    // The committed digest is not replayed to them either.
    expect((await h.settle(run)).status).toBe(200);
    const settled = await h.stored();
    expect((await settle()).status).toBe(404);
    expect(await h.stored()).toEqual(settled);
  });
});

describe('invocation control after the run released its ownership', () => {
  /** `run-1` ended under a host that did not settle closes. */
  async function endedRun() {
    const h = await heldCloseHarness();
    const run = await h.start('run-1');
    h.host.settlesCloses = false;
    expect((await run.terminate()).status).toBe(200);
    expect(await run.owner()).toBeUndefined();
    expect(await run.stranded()).toBe(1);
    const { invocationId } = run;
    const generation = { invocationId, permitGeneration: 1 };
    const operations: [operation: string, body: object, answer: object][] = [
      [
        'fence',
        { ...generation, dispatchEpoch: 1, fenceDigest: DIGEST },
        { kind: 'fenced' },
      ],
      ['epochs', { invocationId }, { fenced: [{ fenceDigest: DIGEST }] }],
      ['hold', { ...generation, holdDigest: DIGEST }, { kind: 'held' }],
      ['read-hold', generation, { hold: { invocationId, holdDigest: DIGEST } }],
      [
        'resolve-hold',
        { ...generation, outcome: 'cancel', digest: DIGEST },
        { kind: 'resolved' },
      ],
    ];
    return { h, run, operations };
  }

  it('settles the named invocation and leaves every other run alone', async () => {
    const { h, run, operations } = await endedRun();
    const others = [
      await h.start('run-2'),
      await h.start('run-3', { principal: STRANGER }),
    ].map(({ invocationId }) => invocationId);
    const elsewhere = async () => {
      const { runs, invocations, holds, epochs } = await h.stored();
      return {
        runs,
        rows: [...invocations, ...holds, ...epochs].filter((row) =>
          others.includes(String(row.invocation_id)),
        ),
      };
    };
    const before = await elsewhere();

    for (const [operation, body, answer] of operations)
      expect(await h.send(operation, body), operation).toMatchObject({
        status: 200,
        body: answer,
      });

    expect(await run.stranded()).toBe(0);
    expect(await elsewhere()).toEqual(before);
  });

  it('still requires the host credential', async () => {
    const { h, operations } = await endedRun();
    const before = await h.stored();

    for (const [operation, body] of operations)
      expect((await h.send(operation, body, 'wrong')).status, operation).toBe(
        401,
      );

    expect(await h.stored()).toEqual(before);
  });

  it('refuses the invocation once another principal owns the run id', async () => {
    const { h, run, operations } = await endedRun();
    await h.ownership.claim('run', run.runId, {
      kind: STRANGER.kind,
      id: STRANGER.id,
    });
    expect(await run.owner()).toMatchObject({ id: STRANGER.id });
    const before = await h.stored();

    for (const [operation, body] of operations)
      expect((await h.send(operation, body)).status, operation).toBe(404);

    expect(await h.stored()).toEqual(before);
  });
});
