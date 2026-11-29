// SPDX-License-Identifier: Apache-2.0

import type { DurableObjectState } from '@cloudflare/workers-types';
import type { InnerOutput } from '@mastra/core/workflows';
import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import {
  deploymentIdentityDatabase,
  deploymentIdentityRequest,
  TEST_DEPLOYMENT_IDENTITY_SECRET,
} from '../../test-support/deployment-identity.js';
import { durableKeyValueStorageFixture } from '../../test-support/durable-key-value-storage.js';
import {
  ApprovalService,
  D1ResourceOwnershipStore,
  encodeExecutionPrincipal,
} from '../approval-api/index.js';
import { reconcileApprovalsForSummary } from '../host-kit/approval-bridge.js';
import {
  createDoRunTopology,
  type RunnerNamespaceLike,
} from '../host-kit/do-run-topology.js';
import {
  createFlowsafeRunnerLifecycle,
  type FlowsafeWorkerEnv,
} from '../host-kit/flowsafe-worker.js';
import { approvalStoreFactoryFor } from '../host-kit/host-approval-service.js';
import { ChildRunLedger } from './child-run-ledger.js';
import {
  ChildRunRefusedError,
  type ChildRunStartRequest,
  childRuns,
} from './child-runs.js';
import {
  type BeforeStartChild,
  DurableObjectRunner,
  type WorkflowVersion,
} from './durable-object.js';
import { EXECUTION_PRINCIPAL_HEADER } from './execution-principal-header.js';
import { init } from './init.js';
import { RUN_LINEAGE_CONTEXT_KEY } from './run-lineage.js';
import { encodeRunRequester, RUN_REQUESTER_HEADER } from './run-requester.js';
import type {
  ChildRunLimits,
  RequestContextProvider,
  RunSummary,
} from './runtime.js';

const ROOT_RUN_ID = 'root-run';
const OWNER = { kind: 'human', id: 'owner', role: 'operator' } as const;
const OPERATOR = { kind: 'human', id: 'reviewer', role: 'admin' } as const;
const HUMAN_REQUESTER = { kind: 'human', id: 'human-requester' } as const;
const PARENT_ADDRESS = {
  parentWorkflowId: 'parent',
  parentRunId: ROOT_RUN_ID,
};
const START_REQUEST = {
  workflowId: 'child',
  version: 'v1',
  key: 'work',
  inputData: {},
} satisfies ChildRunStartRequest;

type StepBody = (args: {
  resumeData: { approved: boolean } | undefined;
  suspend(): Promise<InnerOutput>;
  requestContext: { get(key: string): unknown };
}) => Promise<Record<string, unknown> | InnerOutput>;

function fixture(options: {
  parent: StepBody;
  child?: StepBody;
  childRuns?: ChildRunLimits;
  beforeStartChild?: BeforeStartChild;
  workflowVersion?: WorkflowVersion;
  requestContextForRun?: RequestContextProvider;
  forwardChildStart?: (request: Request) => Promise<void> | void;
}) {
  const db = deploymentIdentityDatabase();
  const owners = new D1ResourceOwnershipStore(db);
  const ledger = new ChildRunLedger(db);
  const objectStates = new Map<string, DurableObjectState>();
  const objects = new Map<string, Runner>();
  const beforeStartChild = options.beforeStartChild;

  class Runner extends DurableObjectRunner<FlowsafeWorkerEnv> {
    protected runOwnership() {
      return owners;
    }

    protected runLifecycle(runnerEnv: FlowsafeWorkerEnv) {
      return createFlowsafeRunnerLifecycle(
        {
          systemPrincipalId: 'reconciler',
          beforeStartChild: beforeStartChild
            ? () => beforeStartChild
            : undefined,
          workflowVersion: () => options.workflowVersion ?? (() => 'v1'),
        },
        runnerEnv,
      );
    }

    protected build(runnerEnv: FlowsafeWorkerEnv) {
      const { runtime, createStep, createWorkflow } = init(runnerEnv, {
        childRuns: options.childRuns,
        requestContextForRun: options.requestContextForRun,
      });
      const input = z.object({});
      const output = z.record(z.string(), z.unknown());
      for (const [workflowId, body] of [
        ['parent', options.parent],
        ['child', options.child ?? (async () => ({ value: 'child output' }))],
      ] as const) {
        createWorkflow({
          id: workflowId,
          inputSchema: input,
          outputSchema: output,
        })
          .then(
            createStep({
              id: 'work',
              inputSchema: input,
              outputSchema: output,
              suspendSchema: z.object({ reason: z.string() }),
              resumeSchema: z.object({ approved: z.boolean() }),
              execute: ({ suspend, resumeData, requestContext }) =>
                body({
                  suspend: async () => suspend({ reason: 'review' }),
                  resumeData,
                  requestContext,
                }),
            }),
          )
          .commit();
      }
      return runtime;
    }
  }

  const namespace: RunnerNamespaceLike<string> = {
    idFromName: (name) => name,
    get: (name) => ({
      fetch: async (url, initOptions) => {
        const request = new Request(url, initOptions);
        if (new URL(url).pathname.endsWith('/start-child'))
          await options.forwardChildStart?.(request);
        let runner = objects.get(name);
        if (!runner) {
          let state = objectStates.get(name);
          if (!state) {
            state = {
              ...durableKeyValueStorageFixture().state,
              id: { name },
            } as DurableObjectState;
            objectStates.set(name, state);
          }
          runner = new Runner(state, env);
          objects.set(name, runner);
        }
        return runner.fetch(request);
      },
    }),
  };
  const env: FlowsafeWorkerEnv = {
    DB: db,
    DEPLOYMENT_TENANT: 'acme',
    DEPLOYMENT_IDENTITY_SECRET: TEST_DEPLOYMENT_IDENTITY_SECRET,
    RUNNER: namespace,
    MAINTENANCE: {
      idFromName: (name) => name,
      get: () => ({
        fetch: async () => {
          throw new Error('unexpected maintenance call');
        },
      }),
    },
  };
  const topology = createDoRunTopology(
    namespace,
    TEST_DEPLOYMENT_IDENTITY_SECRET,
  );
  return {
    db,
    ledger,
    owners,
    topology,
    approvals: approvalStoreFactoryFor(db).store(),
    evictParent: () => objects.delete(`parent:${ROOT_RUN_ID}`),
    startParent: (
      startOptions: {
        deadlineMs?: number;
        runRequester?: typeof HUMAN_REQUESTER;
      } = {},
    ) =>
      topology.start({
        workflowId: 'parent',
        runId: ROOT_RUN_ID,
        inputData: {},
        principal: OWNER,
        ...startOptions,
      }),
    resumeParent: (extraHeader: string) => {
      const parent = objects.get(`parent:${ROOT_RUN_ID}`);
      if (!parent) throw new Error('missing parent object');
      return parent.fetch(
        deploymentIdentityRequest(
          `http://do/runs/parent/${ROOT_RUN_ID}/resume`,
          {
            method: 'POST',
            headers: {
              [EXECUTION_PRINCIPAL_HEADER]: encodeExecutionPrincipal(OPERATOR),
              [RUN_REQUESTER_HEADER]: extraHeader,
            },
            body: JSON.stringify({ resumeData: { approved: true } }),
          },
        ),
      );
    },
  };
}

async function refusal(operation: Promise<unknown>): Promise<string> {
  try {
    await operation;
  } catch (error) {
    if (error instanceof ChildRunRefusedError) return error.code;
    throw error;
  }
  throw new Error('expected child start to be refused');
}

async function expectRefused(
  h: ReturnType<typeof fixture>,
  childKey: string,
  refusalCode: string,
): Promise<void> {
  const row = await h.ledger.get({ ...PARENT_ADDRESS, childKey });
  expect(row).toMatchObject({ state: 'refused', refusalCode });
  if (!row) throw new Error('missing refusal row');
  await expect(
    h.topology.status('child', row.childRunId),
  ).resolves.toBeUndefined();
}

describe('child workflow starts', () => {
  it('requires an active workflow leg', () => {
    expect(() => childRuns()).toThrow();
  });

  it('starts one child for concurrent uses of an input with the same canonical JSON', async () => {
    const executeChild = vi.fn(async () => ({ value: 'child output' }));
    const h = fixture({
      parent: async () => {
        const [first, second] = await Promise.all([
          childRuns().start({
            ...START_REQUEST,
            inputData: { x: { a: 1, b: 2 } },
          }),
          childRuns().start({
            ...START_REQUEST,
            inputData: { x: { b: 2, a: 1 } },
          }),
        ]);
        return { first, second };
      },
      child: executeChild,
    });
    const summary = await h.startParent();
    expect(summary.status).toBe('success');
    const rows = await h.ledger.list(PARENT_ADDRESS);
    expect(rows).toHaveLength(1);
    const [row] = rows;
    if (!row) throw new Error('missing child run');
    const result = summary.result as {
      first: { runId: string; existing: boolean };
      second: { runId: string; existing: boolean };
    };
    expect([result.first.runId, result.second.runId]).toEqual([
      row.childRunId,
      row.childRunId,
    ]);
    expect([result.first.existing, result.second.existing].sort()).toEqual([
      false,
      true,
    ]);
    expect(executeChild).toHaveBeenCalledTimes(1);
    await expect(
      h.topology.status('child', row.childRunId),
    ).resolves.toMatchObject({
      status: 'success',
      parentWorkflowId: 'parent',
      parentRunId: ROOT_RUN_ID,
      rootWorkflowId: 'parent',
      rootRunId: ROOT_RUN_ID,
      depth: 1,
    });
  });

  it('refuses different input for an existing key', async () => {
    const h = fixture({
      parent: async () => {
        await childRuns().start(START_REQUEST);
        return {
          code: await refusal(
            childRuns().start({
              ...START_REQUEST,
              inputData: { changed: true },
            }),
          ),
        };
      },
    });
    await expect(h.startParent()).resolves.toMatchObject({
      status: 'success',
      result: { code: 'CHILD_KEY_CONFLICT' },
    });
    expect(await h.ledger.list(PARENT_ADDRESS)).toHaveLength(1);
  });

  it('starts distinct children when the step supplies an iteration in each key', async () => {
    const h = fixture({
      parent: async () => {
        for (const iteration of [0, 1])
          await childRuns().start({
            ...START_REQUEST,
            key: `work-${iteration}`,
          });
        return {};
      },
    });
    await expect(h.startParent()).resolves.toMatchObject({ status: 'success' });
    const rows = await h.ledger.list(PARENT_ADDRESS);
    expect(rows.map(({ childKey }) => childKey)).toEqual(['work-0', 'work-1']);
    expect(new Set(rows.map(({ childRunId }) => childRunId)).size).toBe(2);
  });

  it('returns the original child when a fresh parent object re-runs execute on resume', async () => {
    const executeChild = vi.fn<StepBody>(async ({ resumeData, suspend }) =>
      resumeData ? { value: 'child output' } : suspend(),
    );
    const h = fixture({
      parent: async ({ resumeData, suspend }) => {
        const start = await childRuns().start(START_REQUEST);
        if (!resumeData) return suspend();
        return { start };
      },
      child: executeChild,
    });
    await expect(h.startParent()).resolves.toMatchObject({
      status: 'suspended',
    });
    const [row] = await h.ledger.list(PARENT_ADDRESS);
    if (!row) throw new Error('missing child run');
    await expect(
      h.topology.status('child', row.childRunId),
    ).resolves.toMatchObject({
      status: 'suspended',
    });
    h.evictParent();

    await expect(
      h.topology.resume(
        'parent',
        ROOT_RUN_ID,
        {
          resumeData: { approved: true },
        },
        OPERATOR.id,
        OPERATOR.kind,
      ),
    ).resolves.toMatchObject({
      status: 'success',
      result: { start: { key: 'work', runId: row.childRunId, existing: true } },
    });
    expect(executeChild).toHaveBeenCalledTimes(1);
    await expect(h.ledger.list(PARENT_ADDRESS)).resolves.toHaveLength(1);
    await expect(
      h.topology.resume(
        'child',
        row.childRunId,
        {
          resumeData: { approved: true },
        },
        OPERATOR.id,
        OPERATOR.kind,
      ),
    ).resolves.toMatchObject({ status: 'success' });
  });

  it('reads the persisted child result through its parent key', async () => {
    const value = 'x'.repeat(17_000);
    const h = fixture({
      parent: async () => {
        await childRuns().start(START_REQUEST);
        const { status, result } = await childRuns().result('work');
        return { childStatus: status, childResult: result };
      },
      child: async () => ({ value }),
    });
    await expect(h.startParent()).resolves.toMatchObject({
      status: 'success',
      result: { childStatus: 'success', childResult: { value } },
    });
  });

  it('rechecks a version pin on the receiving object before it creates a run', async () => {
    const h = fixture({
      parent: async () => ({
        code: await refusal(childRuns().start(START_REQUEST)),
      }),
      workflowVersion: () => 'v2',
    });
    await expect(h.startParent()).resolves.toMatchObject({
      status: 'success',
      result: { code: 'VERSION_UNAVAILABLE' },
    });
    await expectRefused(h, 'work', 'VERSION_UNAVAILABLE');
  });

  it('refuses a start whose reservation was cancelled in transit', async () => {
    const h = fixture({
      parent: async () => ({
        code: await refusal(childRuns().start(START_REQUEST)),
      }),
      forwardChildStart: async () => {
        await h.db
          .prepare(
            'UPDATE flowsafe_child_runs SET cancel_requested_at = ? WHERE parent_run_id = ?',
          )
          .bind(Date.now(), ROOT_RUN_ID)
          .run();
      },
    });
    await expect(h.startParent()).resolves.toMatchObject({
      status: 'success',
      result: { code: 'HOST_REFUSED' },
    });
    await expectRefused(h, 'work', 'HOST_REFUSED');
  });

  it('applies the depth cap before starting a grandchild', async () => {
    const h = fixture({
      childRuns: { maxDepth: 1 },
      parent: async () => {
        const { runId } = await childRuns().start(START_REQUEST);
        const child = await childRuns().result('work');
        return { runId, childResult: child.result };
      },
      child: async () => ({
        code: await refusal(
          childRuns().start({ ...START_REQUEST, key: 'too-deep' }),
        ),
      }),
    });
    const parent = await h.startParent();
    expect(parent).toMatchObject({
      status: 'success',
      result: { childResult: { code: 'DEPTH_EXCEEDED' } },
    });
    const runId = (parent.result as { runId: string }).runId;
    const row = await h.ledger.get({
      parentWorkflowId: 'child',
      parentRunId: runId,
      childKey: 'too-deep',
    });
    expect(row).toMatchObject({
      state: 'refused',
      refusalCode: 'DEPTH_EXCEEDED',
    });
    if (!row) throw new Error('missing refusal row');
    await expect(
      h.topology.status('child', row.childRunId),
    ).resolves.toBeUndefined();
  });

  it('enforces the per-parent cap when competing keys reserve concurrently', async () => {
    const h = fixture({
      childRuns: { maxChildrenPerRun: 1 },
      parent: async () => {
        const starts = await Promise.allSettled([
          childRuns().start(START_REQUEST),
          childRuns().start({ ...START_REQUEST, key: 'another' }),
        ]);
        return {
          outcomes: starts
            .map((start) => {
              if (start.status === 'fulfilled') return 'started';
              if (start.reason instanceof ChildRunRefusedError)
                return start.reason.code;
              throw start.reason;
            })
            .sort(),
        };
      },
    });
    await expect(h.startParent()).resolves.toMatchObject({
      status: 'success',
      result: { outcomes: ['CHILD_LIMIT_EXCEEDED', 'started'] },
    });
    const denied = (await h.ledger.list(PARENT_ADDRESS)).find(
      (row) => row.state === 'refused',
    );
    if (!denied) throw new Error('missing refusal row');
    await expectRefused(h, denied.childKey, 'CHILD_LIMIT_EXCEEDED');
  });

  it('records a host refusal without creating the child', async () => {
    const beforeStartChild = vi.fn<BeforeStartChild>(() => false);
    const h = fixture({
      beforeStartChild,
      parent: async () => ({
        code: await refusal(childRuns().start(START_REQUEST)),
      }),
    });
    await expect(h.startParent()).resolves.toMatchObject({
      status: 'success',
      result: { code: 'HOST_REFUSED' },
    });
    expect(beforeStartChild).toHaveBeenCalledWith(
      {
        workflowId: 'parent',
        runId: ROOT_RUN_ID,
        rootRunId: ROOT_RUN_ID,
        depth: 0,
        key: 'work',
      },
      expect.objectContaining({ workflowId: 'child', version: 'v1' }),
    );
    await expectRefused(h, 'work', 'HOST_REFUSED');
  });

  it('refuses agent targets before addressing a child object', async () => {
    const executeChild = vi.fn(async () => ({}));
    const h = fixture({
      parent: async () => {
        const request = { ...START_REQUEST, targetKind: 'agent' };
        return { code: await refusal(childRuns().start(request)) };
      },
      child: executeChild,
    });
    await expect(h.startParent()).resolves.toMatchObject({
      status: 'success',
      result: { code: 'HOST_REFUSED' },
    });
    expect(executeChild).not.toHaveBeenCalled();
  });

  it.each([
    RUN_LINEAGE_CONTEXT_KEY,
    'breakwater.principalPermissions',
  ])('rejects the reserved request context key %s', async (key) => {
    const h = fixture({
      parent: async () => {
        await expect(
          childRuns().start({
            ...START_REQUEST,
            requestContext: { [key]: 'forged' },
          }),
        ).rejects.toMatchObject({ key });
        return {};
      },
    });
    await expect(h.startParent()).resolves.toMatchObject({ status: 'success' });
    expect(await h.ledger.list(PARENT_ADDRESS)).toEqual([]);
  });

  it('asks the provider for the child context without copying parent context', async () => {
    const provider = vi.fn<RequestContextProvider>((workflowId) =>
      workflowId === 'parent'
        ? { parentOnly: 'parent' }
        : { childOnly: 'child' },
    );
    const h = fixture({
      requestContextForRun: provider,
      parent: async () => {
        await childRuns().start({
          ...START_REQUEST,
          requestContext: { application: 'from step' },
        });
        const child = await childRuns().result('work');
        return { childResult: child.result };
      },
      child: async ({ requestContext }) => ({
        parentVisible: requestContext.get('parentOnly') !== undefined,
        own: requestContext.get('childOnly'),
        application: requestContext.get('application'),
      }),
    });
    await expect(h.startParent()).resolves.toMatchObject({
      status: 'success',
      result: {
        childResult: {
          parentVisible: false,
          own: 'child',
          application: 'from step',
        },
      },
    });
    expect(provider).toHaveBeenCalledWith('child', expect.any(String), {
      kind: 'start',
      parent: {
        workflowId: 'parent',
        runId: ROOT_RUN_ID,
        rootRunId: ROOT_RUN_ID,
        depth: 0,
        key: 'work',
      },
    });
  });

  it.each([
    { parentDeadline: 9_000, childDeadline: 20_000, expected: 9_000 },
    { parentDeadline: 9_000, childDeadline: 2_000, expected: 3_000 },
    { parentDeadline: 9_000, childDeadline: undefined, expected: 9_000 },
    { parentDeadline: undefined, childDeadline: 2_000, expected: 3_000 },
    {
      parentDeadline: undefined,
      childDeadline: undefined,
      expected: undefined,
    },
  ])('clamps the child deadline to $expected from the parent start', async ({
    parentDeadline,
    childDeadline,
    expected,
  }) => {
    const now = Date.now();
    const clock = vi.spyOn(Date, 'now').mockReturnValue(now);
    const h = fixture({
      parent: async () => {
        clock.mockReturnValue(now + 1_000);
        await childRuns().start({
          ...START_REQUEST,
          deadlineMs: childDeadline,
        });
        return {
          deadlineAt: (await childRuns().result('work')).deadlineAt ?? null,
        };
      },
    });
    try {
      await expect(
        h.startParent({ deadlineMs: parentDeadline }),
      ).resolves.toMatchObject({
        status: 'success',
        result: { deadlineAt: expected === undefined ? null : now + expected },
      });
    } finally {
      clock.mockRestore();
    }
  });

  it('refuses child admission when the parent deadline is already due', async () => {
    const now = Date.now();
    const clock = vi.spyOn(Date, 'now').mockReturnValue(now);
    const h = fixture({
      parent: async () => {
        clock.mockReturnValue(now + 1_000);
        return { code: await refusal(childRuns().start(START_REQUEST)) };
      },
    });
    try {
      await expect(h.startParent({ deadlineMs: 1_000 })).resolves.toMatchObject(
        {
          status: 'success',
          result: { code: 'HOST_REFUSED' },
        },
      );
      await expectRefused(h, 'work', 'HOST_REFUSED');
    } finally {
      clock.mockRestore();
    }
  });

  it('uses the original owner and root requester when a different principal decides the parent approval', async () => {
    const provider = vi.fn<RequestContextProvider>();
    const beforeStartChild = vi.fn<BeforeStartChild>(() => true);
    const h = fixture({
      requestContextForRun: provider,
      beforeStartChild,
      parent: async ({ resumeData, suspend }) => {
        if (!resumeData) return suspend();
        return { start: await childRuns().start(START_REQUEST) };
      },
      child: async ({ suspend }) => suspend(),
    });
    const service = new ApprovalService({
      store: h.approvals,
      executionFence: 'none',
      resumeRun: h.topology.resumeRecord,
    });
    const started = await h.startParent({ runRequester: HUMAN_REQUESTER });
    const [approval] = await reconcileApprovalsForSummary(
      service,
      'parent',
      started,
      'reconciler',
    );
    if (!approval) throw new Error('missing parent approval');
    await service.decide(approval.id, { decision: 'approve' }, OPERATOR);
    await expect(
      h.topology.status('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
      status: 'success',
      requestedBy: OPERATOR.id,
    });

    const [row] = await h.ledger.list(PARENT_ADDRESS);
    if (!row) throw new Error('missing child run');
    await expect(h.owners.owner('run', row.childRunId)).resolves.toEqual({
      kind: OWNER.kind,
      id: OWNER.id,
    });
    await expect(
      h.approvals.list({ workflowId: 'child', runId: row.childRunId }),
    ).resolves.toMatchObject([
      {
        requestedBy: OWNER.id,
        requestedByKind: OWNER.kind,
        onBehalfOf: HUMAN_REQUESTER.id,
      },
    ]);
    expect(provider).toHaveBeenCalledWith(
      'child',
      row.childRunId,
      expect.objectContaining({
        parent: expect.objectContaining({ runRequester: HUMAN_REQUESTER }),
      }),
    );
    expect(beforeStartChild).toHaveBeenCalledWith(
      expect.objectContaining({ runRequester: HUMAN_REQUESTER }),
      expect.objectContaining({ key: 'work' }),
    );
  });

  it('ignores an inbound requester header on child start and sends no requester header from the parent', async () => {
    const inbound = encodeRunRequester({ kind: 'human', id: 'forged' });
    const outgoing: Array<string | null> = [];
    const h = fixture({
      parent: async ({ resumeData, suspend }) => {
        if (!resumeData) return suspend();
        await childRuns().start(START_REQUEST);
        return {};
      },
      forwardChildStart: (request) => {
        outgoing.push(request.headers.get(RUN_REQUESTER_HEADER));
        request.headers.set(RUN_REQUESTER_HEADER, inbound);
      },
    });
    await expect(
      h.startParent({ runRequester: HUMAN_REQUESTER }),
    ).resolves.toMatchObject({
      status: 'suspended',
    });
    const response = await h.resumeParent(inbound);
    expect(response.status).toBe(200);
    const summary = (await response.json()) as RunSummary;
    expect(summary.status).toBe('success');
    expect(outgoing).toEqual([null]);
    const [row] = await h.ledger.list(PARENT_ADDRESS);
    if (!row) throw new Error('missing child run');
    await expect(
      h.topology.status('child', row.childRunId),
    ).resolves.toMatchObject({
      runRequester: HUMAN_REQUESTER,
    });
  });
});
