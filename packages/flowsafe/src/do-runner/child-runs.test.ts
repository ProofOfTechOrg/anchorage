// SPDX-License-Identifier: Apache-2.0

import type { InnerOutput } from '@mastra/core/workflows';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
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
  type ExecutionPrincipal,
  encodeExecutionPrincipal,
} from '../approval-api/index.js';
import { DURABLE_AGENTIC_LOOP_WORKFLOW_ID } from '../durable-agent-workflow-id.js';
import { reconcileApprovalsForSummary } from '../host-kit/approval-bridge.js';
import {
  createDoRunTopology,
  type RunnerNamespaceLike,
} from '../host-kit/do-run-topology.js';
import {
  createFlowsafeRunnerLifecycle,
  type FlowsafeRunnerLifecycleConfig,
  type FlowsafeWorkerEnv,
} from '../host-kit/flowsafe-worker.js';
import { approvalStoreFactoryFor } from '../host-kit/host-approval-service.js';
import { RunRouteError } from '../host-kit/run-route-error.js';
import type { WorkflowMeta } from '../host-kit/workflow-meta.js';
import type { DurableObjectRunnerState } from './cf-types.js';
import { ChildRunLedger } from './child-run-ledger.js';
import {
  ChildRunRefusedError,
  type ChildRunStartRequest,
  type ChildrenResumeData,
  childRuns,
} from './child-runs.js';
import {
  type BeforeStartChild,
  DurableObjectRunner,
  type WorkflowVersion,
} from './durable-object.js';
import { RunStartPendingError } from './execution-admission.js';
import { executionFenceFor } from './execution-fence.js';
import { EXECUTION_PRINCIPAL_HEADER } from './execution-principal-header.js';
import { init } from './init.js';
import { RUN_LIFECYCLE_CONTEXT_KEY } from './run-lifecycle.js';
import { RUN_LINEAGE_CONTEXT_KEY } from './run-lineage.js';
import { encodeRunRequester, RUN_REQUESTER_HEADER } from './run-requester.js';
import type {
  ChildRunLimits,
  RequestContextProvider,
  RunSummary,
} from './runtime.js';
import {
  SUSPENSION_DEADLINE_PAYLOAD_KEY,
  SUSPENSION_TIMEOUT_RESUME_KEY,
} from './suspension-deadline.js';
import {
  CHILDREN_RESUME_KEY,
  SUSPENSION_AWAIT_CHILDREN_PAYLOAD_KEY,
} from './suspension-kinds.js';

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
const CHILD_META: WorkflowMeta = {
  id: 'child',
  title: 'Child',
  description: 'Child workflow fixture',
  sampleInput: {},
};

type StepBody = (args: {
  inputData: Record<string, unknown>;
  resumeData: Record<string, unknown> | undefined;
  suspend(payload?: Record<string, unknown>): Promise<InnerOutput>;
  requestContext: { get(key: string): unknown };
}) => Promise<Record<string, unknown> | InnerOutput>;

function fixture(options: {
  parent: StepBody;
  nestedParent?: boolean;
  parentRequiresApproval?: boolean;
  child?: StepBody;
  childRuns?: ChildRunLimits;
  beforeStartChild?: BeforeStartChild;
  beforeStart?: FlowsafeRunnerLifecycleConfig<FlowsafeWorkerEnv>['beforeStart'];
  workflows?: readonly WorkflowMeta[];
  workflowVersion?: WorkflowVersion;
  requestContextForRun?: RequestContextProvider;
  forwardChildStart?: (request: Request) => Promise<void> | void;
  forwardChildNotice?: () => Response | undefined;
}) {
  const db = deploymentIdentityDatabase();
  const owners = new D1ResourceOwnershipStore(db);
  const ledger = new ChildRunLedger(db);
  const objectStates = new Map<string, DurableObjectRunnerState>();
  const objects = new Map<string, Runner>();
  const queued: Promise<unknown>[] = [];
  const beforeStartChild = options.beforeStartChild;

  class Runner extends DurableObjectRunner<FlowsafeWorkerEnv> {
    protected runOwnership() {
      return owners;
    }

    protected runLifecycle(runnerEnv: FlowsafeWorkerEnv) {
      return createFlowsafeRunnerLifecycle(
        {
          systemPrincipalId: 'reconciler',
          workflows: options.workflows ?? [CHILD_META],
          beforeStart: options.beforeStart,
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
      const input = z.record(z.string(), z.unknown());
      const output = z.record(z.string(), z.unknown());
      for (const [workflowId, body] of [
        ['parent', options.parent],
        ['child', options.child ?? (async () => ({ value: 'child output' }))],
        [DURABLE_AGENTIC_LOOP_WORKFLOW_ID, options.child ?? (async () => ({}))],
      ] as const) {
        const step = createStep({
          id: 'work',
          inputSchema: input,
          outputSchema: output,
          suspendSchema: z.record(z.string(), z.unknown()),
          resumeSchema:
            workflowId === 'parent' && options.parentRequiresApproval
              ? z.object({ approved: z.boolean() })
              : z.record(z.string(), z.unknown()),
          execute: ({ inputData, suspend, resumeData, requestContext }) =>
            body({
              inputData,
              suspend: async (payload = { reason: 'review' }) =>
                suspend(payload),
              resumeData,
              requestContext,
            }),
        });
        const workflow = createWorkflow({
          id: workflowId,
          inputSchema: input,
          outputSchema: output,
        });
        if (workflowId === 'parent' && options.nestedParent) {
          const nested = createWorkflow({
            id: 'nested',
            inputSchema: input,
            outputSchema: output,
          })
            .then(step)
            .commit();
          workflow.then(nested).commit();
        } else {
          workflow.then(step).commit();
        }
      }
      return runtime;
    }
  }

  function runnerFor(name: string): Runner {
    let runner = objects.get(name);
    if (!runner) {
      let state = objectStates.get(name);
      if (!state) {
        state = {
          storage: durableKeyValueStorageFixture().storage,
          id: { name },
          waitUntil: (work) => queued.push(work),
        };
        objectStates.set(name, state);
      }
      runner = new Runner(state, env);
      objects.set(name, runner);
    }
    return runner;
  }

  const namespace: RunnerNamespaceLike<string> = {
    idFromName: (name) => name,
    get: (name) => ({
      fetch: async (url, initOptions) => {
        const request = new Request(url, initOptions);
        const path = new URL(url).pathname;
        if (path.endsWith('/start-child'))
          await options.forwardChildStart?.(request);
        if (path.endsWith('/child-settled')) {
          const reply = options.forwardChildNotice?.();
          if (reply) return reply;
        }
        return runnerFor(name).fetch(request);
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
    alarmAt: (workflowId: string, runId: string) =>
      objectStates.get(`${workflowId}:${runId}`)?.storage.getAlarm?.(),
    wake: (workflowId: string, runId: string) =>
      runnerFor(`${workflowId}:${runId}`).alarm(),
    flushQueued: async () => {
      for (let batches = 0; queued.length > 0; batches++) {
        if (batches === 10) throw new Error('run duties did not converge');
        for (const pending of queued.splice(0)) await pending;
      }
    },
    startParent: (
      startOptions: {
        deadlineMs?: number;
        principal?: ExecutionPrincipal;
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
    resumeApproved: (workflowId: string, runId: string, deadlineMs?: number) =>
      topology.resume(
        workflowId,
        runId,
        { resumeData: { approved: true }, deadlineMs },
        OPERATOR.id,
        OPERATOR.kind,
      ),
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

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((finish) => {
    resolve = finish;
  });
  return { promise, resolve };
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

  it.each([
    { gate: 'catalog', workflows: [], principal: OWNER },
    {
      gate: 'workflow role',
      workflows: [{ ...CHILD_META, allowedRoles: ['admin'] as const }],
      principal: OWNER,
    },
    {
      gate: 'start role',
      workflows: [{ ...CHILD_META, allowedRoles: ['viewer'] as const }],
      principal: { ...OWNER, role: 'viewer' } as const,
    },
  ])('refuses child starts at the public $gate gate', async ({
    workflows,
    principal,
  }) => {
    const forwardChildStart = vi.fn();
    const h = fixture({
      workflows,
      forwardChildStart,
      parent: async () => ({
        code: await refusal(childRuns().start(START_REQUEST)),
      }),
    });
    await expect(h.startParent({ principal })).resolves.toMatchObject({
      status: 'success',
      result: { code: 'HOST_REFUSED' },
    });
    await expectRefused(h, 'work', 'HOST_REFUSED');
    expect(forwardChildStart).not.toHaveBeenCalled();
  });

  it('applies beforeStart to the registered owner when another principal resumes the parent', async () => {
    const beforeStart = vi.fn<
      NonNullable<
        FlowsafeRunnerLifecycleConfig<FlowsafeWorkerEnv>['beforeStart']
      >
    >(async (context) => {
      if (context.actor.role === 'operator')
        throw new RunRouteError(403, 'denied');
    });
    const h = fixture({
      beforeStart,
      parent: async ({ resumeData, suspend }) =>
        resumeData
          ? { code: await refusal(childRuns().start(START_REQUEST)) }
          : suspend(),
    });
    await h.startParent();
    await expect(
      h.resumeApproved('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
      status: 'success',
      result: { code: 'HOST_REFUSED' },
    });
    expect(beforeStart).toHaveBeenCalledWith(
      expect.objectContaining({ principal: OWNER }),
      expect.anything(),
      'child',
      {},
      undefined,
    );
    await expectRefused(h, 'work', 'HOST_REFUSED');
  });

  it('returns the admission while the child is still executing its first leg', async () => {
    const childEntered = deferred<void>();
    const finishChild = deferred<{ value: string }>();
    const h = fixture({
      parent: async () => ({ child: await childRuns().start(START_REQUEST) }),
      child: async () => {
        childEntered.resolve();
        return finishChild.promise;
      },
    });
    try {
      const parent = await h.startParent();
      await childEntered.promise;
      expect(parent).toMatchObject({ status: 'success' });
      const [row] = await h.ledger.list(PARENT_ADDRESS);
      expect(row).toMatchObject({ state: 'started' });
      if (!row) throw new Error('missing child run');
      finishChild.resolve({ value: 'finished' });
      await expect(
        h.topology.dispatchStatus('child', row.childRunId),
      ).resolves.toMatchObject({
        status: 'success',
        result: { value: 'finished' },
      });
      await expect(h.ledger.getByRunId(row.childRunId)).resolves.toMatchObject({
        state: 'terminal',
        terminalStatus: 'success',
      });
    } finally {
      finishChild.resolve({ value: 'finished' });
    }
  });

  it('records absence after an acknowledgement timeout and refuses a late dispatch', async () => {
    vi.useFakeTimers({ toFake: ['Date', 'setTimeout', 'clearTimeout'] });
    const dispatched = deferred<void>();
    const releaseDispatch = deferred<void>();
    const child = vi.fn(async () => ({}));
    const h = fixture({
      child,
      forwardChildStart: async () => {
        dispatched.resolve();
        await releaseDispatch.promise;
      },
      parent: async () => {
        await expect(childRuns().start(START_REQUEST)).rejects.toBeInstanceOf(
          RunStartPendingError,
        );
        return {};
      },
    });
    try {
      const parent = h.startParent();
      await dispatched.promise;
      await vi.advanceTimersByTimeAsync(25_000);
      await expect(parent).resolves.toMatchObject({ status: 'success' });
      const [row] = await h.ledger.list(PARENT_ADDRESS);
      expect(row).toMatchObject({ state: 'starting' });
      await h.wake('parent', ROOT_RUN_ID);
      await expectRefused(h, 'work', 'HOST_REFUSED');
      releaseDispatch.resolve();
      if (!row) throw new Error('missing child reservation');
      await expect(
        h.topology.dispatchStatus('child', row.childRunId),
      ).resolves.toBeUndefined();
      expect(child).not.toHaveBeenCalled();
    } finally {
      releaseDispatch.resolve();
      vi.useRealTimers();
    }
  });

  it('resolves an admitted child recorded as starting when result is requested', async () => {
    const h = fixture({
      parent: async () => {
        const { runId } = await childRuns().start(START_REQUEST);
        await h.topology.dispatchStatus('child', runId);
        await h.db
          .prepare(
            "UPDATE flowsafe_child_runs SET state = 'starting' WHERE child_run_id = ?",
          )
          .bind(runId)
          .run();
        const result = await childRuns().result('work');
        return { childStatus: result.status };
      },
      child: async ({ suspend }) => suspend(),
    });
    await expect(h.startParent()).resolves.toMatchObject({
      status: 'success',
      result: { childStatus: 'suspended' },
    });
    await expect(h.ledger.list(PARENT_ADDRESS)).resolves.toMatchObject([
      { state: 'started' },
    ]);
  });

  it('admits a child with the current epoch after the parent resumes', async () => {
    const h = fixture({
      parent: async ({ resumeData, suspend }) =>
        resumeData
          ? { child: await childRuns().start(START_REQUEST) }
          : suspend(),
    });
    await h.startParent();
    const fence = executionFenceFor(h.db);
    const before = await fence.read();
    await fence.transition({
      expected: 'open',
      next: 'draining',
      expectedMutationEpoch: before.mutationEpoch,
      expectedRevision: before.transitionRevision,
      advanceMutationEpoch: true,
    });
    const draining = await fence.read();
    await fence.transition({
      expected: 'draining',
      next: 'open',
      expectedMutationEpoch: draining.mutationEpoch,
      expectedRevision: draining.transitionRevision,
    });
    await expect(
      h.resumeApproved('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
      status: 'success',
      result: { child: { key: 'work', existing: false } },
    });
  });

  it('caps a child resume deadline at the parent’s current deadline', async () => {
    const now = Date.now();
    const clock = vi.spyOn(Date, 'now').mockReturnValue(now);
    const h = fixture({
      parent: async ({ resumeData, suspend }) => {
        if (!resumeData) await childRuns().start(START_REQUEST);
        return suspend();
      },
      child: async ({ resumeData, suspend }) => (resumeData ? {} : suspend()),
    });
    try {
      await h.startParent({ deadlineMs: 9_000 });
      const [row] = await h.ledger.list(PARENT_ADDRESS);
      if (!row) throw new Error('missing child run');
      await h.topology.dispatchStatus('child', row.childRunId);
      await h.resumeApproved('parent', ROOT_RUN_ID, 5_000);
      await expect(
        h.resumeApproved('child', row.childRunId, 20_000),
      ).resolves.toMatchObject({
        status: 'success',
        deadlineAt: now + 5_000,
      });
    } finally {
      clock.mockRestore();
    }
  });

  it('makes the child start principal available from its first step', async () => {
    const h = fixture({
      parent: async () => ({ child: await childRuns().start(START_REQUEST) }),
      child: async () => {
        const [row] = await h.ledger.list(PARENT_ADDRESS);
        if (!row) throw new Error('missing child run');
        const receipt = await h.topology.startPrincipal(
          'child',
          row.childRunId,
        );
        return { principal: receipt?.principal ?? null };
      },
    });
    await h.startParent();
    const [row] = await h.ledger.list(PARENT_ADDRESS);
    if (!row) throw new Error('missing child run');
    await expect(
      h.topology.dispatchStatus('child', row.childRunId),
    ).resolves.toMatchObject({
      status: 'success',
      result: { principal: OWNER },
    });
  });

  it('refuses the registered agent-loop workflow id even when listed in the workflow catalog', async () => {
    const h = fixture({
      workflows: [{ ...CHILD_META, id: DURABLE_AGENTIC_LOOP_WORKFLOW_ID }],
      parent: async () => ({
        code: await refusal(
          childRuns().start({
            ...START_REQUEST,
            workflowId: DURABLE_AGENTIC_LOOP_WORKFLOW_ID,
          }),
        ),
      }),
    });
    await expect(h.startParent()).resolves.toMatchObject({
      status: 'success',
      result: { code: 'HOST_REFUSED' },
    });
    await expect(h.ledger.list(PARENT_ADDRESS)).resolves.toEqual([]);
  });

  it('bounds child keys by their UTF-8 size', async () => {
    const allowedKey = 'é'.repeat(64);
    const h = fixture({
      parent: async () => ({
        allowed: await childRuns().start({ ...START_REQUEST, key: allowedKey }),
        code: await refusal(
          childRuns().start({ ...START_REQUEST, key: `${allowedKey}x` }),
        ),
      }),
    });
    await expect(h.startParent()).resolves.toMatchObject({
      status: 'success',
      result: { allowed: { key: allowedKey }, code: 'HOST_REFUSED' },
    });
    expect(
      (await h.ledger.list(PARENT_ADDRESS)).map(({ childKey }) => childKey),
    ).toEqual([allowedKey]);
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
    await expect(
      h.topology.dispatchStatus('child', row.childRunId),
    ).resolves.toMatchObject({
      status: 'success',
      parentWorkflowId: 'parent',
      parentRunId: ROOT_RUN_ID,
      rootWorkflowId: 'parent',
      rootRunId: ROOT_RUN_ID,
      depth: 1,
    });
    expect(executeChild).toHaveBeenCalledTimes(1);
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
      h.topology.dispatchStatus('child', row.childRunId),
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
      parent: async ({ resumeData, suspend }) => {
        if (!resumeData) {
          await childRuns().start(START_REQUEST);
          return suspend();
        }
        const { status, result } = await childRuns().result('work');
        return { childStatus: status, childResult: result };
      },
      child: async () => ({ value }),
    });
    await h.startParent();
    const [row] = await h.ledger.list(PARENT_ADDRESS);
    if (!row) throw new Error('missing child run');
    await h.topology.dispatchStatus('child', row.childRunId);
    await expect(
      h.resumeApproved('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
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
        return { runId };
      },
      child: async () => ({
        code: await refusal(
          childRuns().start({ ...START_REQUEST, key: 'too-deep' }),
        ),
      }),
    });
    const parent = await h.startParent();
    expect(parent.status).toBe('success');
    const runId = (parent.result as { runId: string }).runId;
    await expect(
      h.topology.dispatchStatus('child', runId),
    ).resolves.toMatchObject({
      status: 'success',
      result: { code: 'DEPTH_EXCEEDED' },
    });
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
        owner: OWNER,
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
      parent: async ({ resumeData, suspend }) => {
        if (!resumeData) {
          await childRuns().start({
            ...START_REQUEST,
            requestContext: { application: 'from step' },
          });
          return suspend();
        }
        const child = await childRuns().result('work');
        return { childResult: child.result };
      },
      child: async ({ requestContext }) => ({
        parentVisible: requestContext.get('parentOnly') !== undefined,
        own: requestContext.get('childOnly'),
        application: requestContext.get('application'),
      }),
    });
    await h.startParent();
    const [row] = await h.ledger.list(PARENT_ADDRESS);
    if (!row) throw new Error('missing child run');
    await h.topology.dispatchStatus('child', row.childRunId);
    await expect(
      h.resumeApproved('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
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
        const { runId } = await childRuns().start({
          ...START_REQUEST,
          deadlineMs: childDeadline,
        });
        await h.topology.dispatchStatus('child', runId);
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
    await h.topology.dispatchStatus('child', row.childRunId);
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
      expect.objectContaining({ owner: OWNER, runRequester: HUMAN_REQUESTER }),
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
      h.topology.dispatchStatus('child', row.childRunId),
    ).resolves.toMatchObject({
      runRequester: HUMAN_REQUESTER,
    });
  });
});

function joiningParent(
  keys: readonly string[],
  mode: 'all' | 'any',
  {
    timeoutMs = 120_000,
    childDeadlineMs,
    waitForChildLeg,
  }: {
    timeoutMs?: number;
    childDeadlineMs?: number;
    waitForChildLeg?: (runId: string) => Promise<RunSummary | undefined>;
  } = {},
): StepBody {
  return async ({ resumeData, suspend }) => {
    if (resumeData) return resumeData;
    const children = childRuns();
    for (const key of keys) {
      const { runId } = await children.start({
        ...START_REQUEST,
        key,
        inputData: { key },
        deadlineMs: childDeadlineMs,
      });
      await waitForChildLeg?.(runId);
    }
    return suspend(children.awaitChildren(keys, { mode, timeoutMs }));
  };
}

const suspendedChild: StepBody = async ({ inputData, resumeData, suspend }) =>
  resumeData ? { value: inputData.key } : suspend();

async function childId(h: ReturnType<typeof fixture>, childKey: string) {
  const row = await h.ledger.get({ ...PARENT_ADDRESS, childKey });
  if (!row) throw new Error('missing child run');
  return row.childRunId;
}

async function finishChild(h: ReturnType<typeof fixture>, key: string) {
  return h.topology.resume(
    'child',
    await childId(h, key),
    { resumeData: { approved: true } },
    OPERATOR.id,
    OPERATOR.kind,
  );
}

async function timeOutChild(
  h: ReturnType<typeof fixture>,
  runId: string,
  deadlineAt: number,
) {
  const row = await h.db
    .prepare(
      'SELECT json_extract(snapshot, ?) AS revision FROM mastra_workflow_snapshot WHERE workflow_name = ? AND run_id = ?',
    )
    .bind(
      `$.requestContext."${RUN_LIFECYCLE_CONTEXT_KEY}".revision`,
      'child',
      runId,
    )
    .first<{ revision: number }>();
  if (!row) throw new Error('missing child lifecycle');
  vi.setSystemTime(deadlineAt);
  return h.topology.timeOut(
    'child',
    runId,
    { expectedRevision: row.revision, expectedDeadlineAt: deadlineAt },
    { kind: 'system', id: 'deadline-sweep', purpose: 'expire due runs' },
  );
}

async function wakeAtAlarm(
  h: ReturnType<typeof fixture>,
  workflowId: string,
  runId: string,
) {
  const scheduled = await h.alarmAt(workflowId, runId);
  if (scheduled == null) throw new Error('missing alarm');
  vi.setSystemTime(Math.max(Date.now(), scheduled));
  await h.wake(workflowId, runId);
}

function deferred<T>() {
  let resolve: (value: T) => void = () => {};
  const promise = new Promise<T>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

describe('child workflow awaits', () => {
  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['Date'] });
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('backs off fenced child resumes across notices and restarts, then stops at the attempt bound', async () => {
    const timeoutMs = 1_200_000;
    const h = fixture({
      parent: joiningParent(['work'], 'any', { timeoutMs }),
      child: suspendedChild,
    });
    const fence = executionFenceFor(h.db);
    const { signal } = new AbortController();
    const deadlineAt = Date.now() + timeoutMs;
    await h.startParent();
    await h.flushQueued();
    await finishChild(h, 'work');
    await fence.transition({ expected: 'open', next: 'migration-locked' });
    await wakeAtAlarm(h, 'child', await childId(h, 'work'));
    await h.flushQueued();

    for (const delay of [60_000, 120_000, 240_000]) {
      const retryAt = Date.now() + delay;
      expect(await h.alarmAt('parent', ROOT_RUN_ID)).toBe(retryAt);
      h.evictParent();
      await h.topology.notifyChildSettled('parent', ROOT_RUN_ID, signal);
      await h.flushQueued();
      expect(await h.alarmAt('parent', ROOT_RUN_ID)).toBe(retryAt);
      await wakeAtAlarm(h, 'parent', ROOT_RUN_ID);
    }
    expect(await h.alarmAt('parent', ROOT_RUN_ID)).toBe(deadlineAt);
    await wakeAtAlarm(h, 'parent', ROOT_RUN_ID);
    await h.topology.notifyChildSettled('parent', ROOT_RUN_ID, signal);
    await h.flushQueued();
    expect(await h.alarmAt('parent', ROOT_RUN_ID)).toBeNull();
    await expect(
      h.topology.status('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
      status: 'suspended',
    });
  });

  it.each([
    'ready',
    'expired',
  ] as const)('fails the run when its schema rejects a %s child resume', async (when) => {
    const h = fixture({
      parent: joiningParent(['work'], 'any', {
        timeoutMs: 10_000,
        waitForChildLeg:
          when === 'ready'
            ? (runId) => h.topology.dispatchStatus('child', runId)
            : undefined,
      }),
      parentRequiresApproval: true,
      child: when === 'expired' ? suspendedChild : undefined,
    });
    await h.startParent();
    await h.flushQueued();
    if (when === 'expired') await wakeAtAlarm(h, 'parent', ROOT_RUN_ID);
    await expect(
      h.topology.status('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
      status: 'failed',
      errorEnvelope: { code: 'CHILD_AWAIT_RESUME_FAILED' },
    });
    expect(await h.alarmAt('parent', ROOT_RUN_ID)).toBeNull();
  });

  it.each([
    'nested',
    'malformed',
  ] as const)('fails a %s children suspension before returning a waiting run', async (kind) => {
    const h = fixture({
      nestedParent: kind === 'nested',
      parent: async ({ suspend }) =>
        suspend(
          kind === 'nested'
            ? childRuns().awaitChildren(['work'], {
                mode: 'any',
                timeoutMs: 1_000,
              })
            : {
                [SUSPENSION_AWAIT_CHILDREN_PAYLOAD_KEY]: {
                  keys: [],
                  mode: 'any',
                },
                [SUSPENSION_DEADLINE_PAYLOAD_KEY]: 1_000,
              },
        ),
    });
    const failure = {
      status: 'failed',
      errorEnvelope: { code: 'INVALID_CHILD_AWAIT' },
    };
    await expect(h.startParent()).resolves.toMatchObject(failure);
    h.evictParent();
    await expect(
      h.topology.status('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject(failure);
  });

  it('waits for a newly finished child when the same keys are awaited again', async () => {
    const keys = ['work', 'pending'];
    const join = joiningParent(keys, 'any');
    const resumes = vi.fn();
    const resumeSchema = z.object({
      [CHILDREN_RESUME_KEY]: z.object({
        outcomes: z.record(z.string(), z.unknown()),
      }),
    });
    const h = fixture({
      parent: async (args) => {
        if (!args.resumeData) return join(args);
        const { outcomes } = resumeSchema.parse(args.resumeData)[
          CHILDREN_RESUME_KEY
        ];
        resumes(Object.keys(outcomes).sort());
        if (outcomes.pending) return args.resumeData;
        return args.suspend(
          childRuns().awaitChildren(keys, { mode: 'any', timeoutMs: 120_000 }),
        );
      },
      child: suspendedChild,
    });
    await h.startParent();
    await h.flushQueued();
    await finishChild(h, 'work');
    await wakeAtAlarm(h, 'child', await childId(h, 'work'));
    await h.flushQueued();
    expect(resumes.mock.calls).toEqual([[['work']]]);

    h.evictParent();
    await finishChild(h, 'pending');
    await wakeAtAlarm(h, 'child', await childId(h, 'pending'));
    await h.flushQueued();
    expect(resumes.mock.calls).toEqual([[['work']], [['pending', 'work']]]);
    await expect(
      h.topology.status('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({ status: 'success' });
  });

  it('lets an all wait on delivered keys expire without another early resume', async () => {
    const join = joiningParent(['work'], 'all', {
      waitForChildLeg: (runId) => h.topology.dispatchStatus('child', runId),
    });
    const h = fixture({
      parent: async (args) => {
        if (!args.resumeData) return join(args);
        if (args.resumeData[SUSPENSION_TIMEOUT_RESUME_KEY])
          return args.resumeData;
        return args.suspend(
          childRuns().awaitChildren(['work'], {
            mode: 'all',
            timeoutMs: 1_000,
          }),
        );
      },
    });
    await h.startParent();
    await h.flushQueued();
    await expect(
      h.topology.status('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({ status: 'suspended', resumeCount: { work: 1 } });
    await wakeAtAlarm(h, 'parent', ROOT_RUN_ID);
    await expect(
      h.topology.status('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
      status: 'success',
      result: {
        [SUSPENSION_TIMEOUT_RESUME_KEY]: { step: 'work' },
        [CHILDREN_RESUME_KEY]: { outcomes: { work: { status: 'success' } } },
      },
    });
  });

  it.each([
    'start',
    'terminate',
    'deadline',
  ] as const)('keeps the committed child %s response successful when recording its outcome fails', async (action) => {
    const h = fixture({
      parent: joiningParent(['work'], 'all', { childDeadlineMs: 1_000 }),
      child: action === 'start' ? undefined : suspendedChild,
    });
    const state = {
      start: 'success',
      terminate: 'cancelled',
      deadline: 'timed_out',
    }[action];
    const deadlineAt = Date.now() + 1_000;
    const settle = vi
      .spyOn(ChildRunLedger.prototype, 'settle')
      .mockRejectedValue(new Error('ledger unavailable'));
    let runId: string;
    try {
      await expect(h.startParent()).resolves.toMatchObject({
        status: 'suspended',
        suspensionKinds: { work: 'children' },
      });
      await h.flushQueued();
      runId = await childId(h, 'work');
      if (action === 'terminate') {
        await expect(
          h.topology.terminate('child', runId, OPERATOR),
        ).resolves.toMatchObject({ status: state });
      } else if (action === 'deadline') {
        await expect(timeOutChild(h, runId, deadlineAt)).resolves.toMatchObject(
          { status: state },
        );
      }
      await expect(h.topology.status('child', runId)).resolves.toMatchObject({
        status: state,
      });
      expect(settle).toHaveBeenCalled();
    } finally {
      settle.mockRestore();
    }
    await wakeAtAlarm(h, 'child', runId);
    await h.flushQueued();
    await expect(
      h.topology.status('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
      status: 'success',
      result: {
        [CHILDREN_RESUME_KEY]: { outcomes: { work: { status: state } } },
      },
    });
  });

  it('waits for all keys and delivers the failed child alongside the successful one', async () => {
    const h = fixture({
      parent: joiningParent(['work', 'failure'], 'all'),
      child: async (args) => {
        if (args.resumeData && args.inputData.key === 'failure')
          throw new Error('child failed');
        return suspendedChild(args);
      },
    });
    await expect(h.startParent()).resolves.toMatchObject({
      status: 'suspended',
      suspensionKinds: { work: 'children' },
    });
    await h.flushQueued();
    const completedId = await childId(h, 'work');
    await finishChild(h, 'work');
    await wakeAtAlarm(h, 'child', completedId);
    await h.flushQueued();
    await expect(
      h.topology.status('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
      status: 'suspended',
    });

    await expect(finishChild(h, 'failure')).resolves.toMatchObject({
      status: 'failed',
    });
    await wakeAtAlarm(h, 'child', await childId(h, 'failure'));
    await h.flushQueued();
    await expect(
      h.topology.status('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
      status: 'success',
      result: {
        [CHILDREN_RESUME_KEY]: {
          mode: 'all',
          outcomes: {
            work: { status: 'success', result: { value: 'work' } },
            failure: {
              status: 'failed',
              errorEnvelope: { message: 'child failed' },
            },
          },
        },
      },
    });
  });

  it('resumes an any wait on the first terminal child', async () => {
    const h = fixture({
      parent: joiningParent(['work', 'pending'], 'any'),
      child: suspendedChild,
    });
    await h.startParent();
    await h.flushQueued();
    await finishChild(h, 'work');
    await wakeAtAlarm(h, 'child', await childId(h, 'work'));
    await h.flushQueued();
    const parent = await h.topology.status('parent', ROOT_RUN_ID);
    expect(parent?.status).toBe('success');
    expect(parent?.result).toEqual({
      [CHILDREN_RESUME_KEY]: {
        mode: 'any',
        outcomes: { work: { status: 'success', result: { value: 'work' } } },
      },
    });
  });

  it('delivers an already terminal result when the parent suspends', async () => {
    const h = fixture({
      parent: joiningParent(['work'], 'all', {
        waitForChildLeg: (runId) => h.topology.dispatchStatus('child', runId),
      }),
    });
    await h.startParent();
    await h.flushQueued();
    await expect(
      h.topology.status('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
      status: 'success',
      result: {
        [CHILDREN_RESUME_KEY]: {
          mode: 'all',
          outcomes: {
            work: { status: 'success', result: { value: 'child output' } },
          },
        },
      },
    });
    await expect(
      h.ledger.get({ ...PARENT_ADDRESS, childKey: 'work' }),
    ).resolves.toMatchObject({
      state: 'terminal',
      deliveredAt: expect.any(Number),
    });
  });

  it('resumes an expired wait with the timeout envelope and known outcomes', async () => {
    const timeoutMs = 10_000;
    const h = fixture({
      parent: joiningParent(['work', 'pending'], 'all', { timeoutMs }),
      child: async (args) =>
        args.inputData.key === 'work'
          ? { value: 'ready' }
          : suspendedChild(args),
    });
    const startedAt = Date.now();
    await h.startParent();
    await h.flushQueued();
    await wakeAtAlarm(h, 'parent', ROOT_RUN_ID);
    const parent = await h.topology.status('parent', ROOT_RUN_ID);
    expect(parent?.status).toBe('success');
    expect(parent?.result).toEqual({
      [SUSPENSION_TIMEOUT_RESUME_KEY]: {
        step: 'work',
        deadlineAt: startedAt + timeoutMs,
        expiredAt: startedAt + timeoutMs,
      },
      [CHILDREN_RESUME_KEY]: {
        mode: 'all',
        outcomes: { work: { status: 'success', result: { value: 'ready' } } },
      },
    });
  });

  it('delivers a child run deadline as a terminal outcome', async () => {
    const h = fixture({
      parent: joiningParent(['work'], 'all', { childDeadlineMs: 1_000 }),
      child: suspendedChild,
    });
    const deadlineAt = Date.now() + 1_000;
    await h.startParent();
    await h.flushQueued();
    const runId = await childId(h, 'work');
    await expect(timeOutChild(h, runId, deadlineAt)).resolves.toMatchObject({
      status: 'timed_out',
    });
    await wakeAtAlarm(h, 'child', runId);
    await h.flushQueued();
    await expect(
      h.topology.status('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
      status: 'success',
      result: {
        [CHILDREN_RESUME_KEY]: {
          mode: 'all',
          outcomes: {
            work: { status: 'timed_out', errorEnvelope: { code: 'TIMED_OUT' } },
          },
        },
      },
    });
  });

  it('resumes a restarted parent once when the child settles', async () => {
    const join = joiningParent(['work'], 'all');
    const onResume = vi.fn();
    const h = fixture({
      parent: async (args) => {
        if (args.resumeData) onResume();
        return join(args);
      },
      child: suspendedChild,
    });
    await h.startParent();
    await h.flushQueued();
    h.evictParent();
    const runId = await childId(h, 'work');
    await finishChild(h, 'work');
    await wakeAtAlarm(h, 'child', runId);
    await h.flushQueued();
    await h.topology.notifyChildSettled(
      'parent',
      ROOT_RUN_ID,
      new AbortController().signal,
    );
    await h.flushQueued();
    await expect(
      h.topology.status('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
      status: 'success',
      result: {
        [CHILDREN_RESUME_KEY]: {
          mode: 'all',
          outcomes: { work: { status: 'success', result: { value: 'work' } } },
        },
      },
    });
    await expect(h.ledger.list(PARENT_ADDRESS)).resolves.toMatchObject([
      { childRunId: runId, state: 'terminal', deliveredAt: expect.any(Number) },
    ]);
    await expect(h.topology.status('child', runId)).resolves.toMatchObject({
      status: 'success',
    });
    expect(onResume).toHaveBeenCalledTimes(1);
  });

  it('delivers a durable outcome on the parent alarm without a notice', async () => {
    const h = fixture({
      parent: joiningParent(['work'], 'all'),
      child: suspendedChild,
    });
    await h.startParent();
    await h.flushQueued();
    await finishChild(h, 'work');
    await h.wake('parent', ROOT_RUN_ID);
    await expect(
      h.topology.status('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
      status: 'success',
      result: {
        [CHILDREN_RESUME_KEY]: {
          mode: 'all',
          outcomes: { work: { status: 'success', result: { value: 'work' } } },
        },
      },
    });
  });

  it('acknowledges a notice while the parent operation still holds its lock', async () => {
    const childStarted = deferred<string>();
    const finishParent = deferred<void>();
    const h = fixture({
      parent: async () => {
        const child = await childRuns().start(START_REQUEST);
        childStarted.resolve(child.runId);
        await finishParent.promise;
        return {};
      },
    });
    const starting = h.startParent();
    const runId = await childStarted.promise;
    try {
      await h.topology.dispatchStatus('child', runId);
      await wakeAtAlarm(h, 'child', runId);
      expect(await h.alarmAt('child', runId)).toBeNull();
    } finally {
      finishParent.resolve();
      await starting;
      await h.flushQueued();
    }
  });

  it('omits an oversized UTF-8 result from the envelope and reads it by key', async () => {
    const value = 'é'.repeat(8_500);
    const join = joiningParent(['work'], 'all', {
      waitForChildLeg: (runId) => h.topology.dispatchStatus('child', runId),
    });
    const h = fixture({
      parent: async (args) => {
        if (!args.resumeData) return join(args);
        const child = await childRuns().result('work');
        return { ...args.resumeData, fullResult: child.result };
      },
      child: async () => ({ value }),
    });
    await h.startParent();
    await h.flushQueued();
    const parent = await h.topology.status('parent', ROOT_RUN_ID);
    expect(parent?.status).toBe('success');
    expect(parent?.result).toEqual({
      [CHILDREN_RESUME_KEY]: {
        mode: 'all',
        outcomes: {
          work: {
            status: 'success',
            resultOmitted: 'too-large',
            resultBytes: 17_012,
          },
        },
      },
      fullResult: { value },
    });
  });

  it('delivers a stored result that exceeds the caller JSON depth with its envelope', async () => {
    let value: unknown = 'leaf';
    for (let i = 0; i < 255; i++) value = [value];
    const join = joiningParent(['work'], 'all', {
      waitForChildLeg: (runId) => h.topology.dispatchStatus('child', runId),
    });
    const h = fixture({
      parent: async (args) => {
        if (!args.resumeData) return join(args);
        const { outcomes } = (args.resumeData as ChildrenResumeData)[
          CHILDREN_RESUME_KEY
        ];
        const outcome = outcomes.work;
        return {
          value: outcome && 'result' in outcome ? outcome.result : null,
        };
      },
      child: async () => ({ value }),
    });
    await h.startParent();
    await h.flushQueued();
    await expect(
      h.topology.status('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
      status: 'success',
      result: { value: { value } },
    });
  });

  it('omits a result deeper than the caller JSON depth from the child envelope', async () => {
    let value: unknown = 'leaf';
    for (let i = 0; i < 256; i++) value = [value];
    const h = fixture({
      parent: joiningParent(['work'], 'all', {
        waitForChildLeg: (runId) => h.topology.dispatchStatus('child', runId),
      }),
      child: async () => ({ value }),
    });
    await h.startParent();
    await h.flushQueued();
    await expect(
      h.topology.status('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
      status: 'success',
      result: {
        [CHILDREN_RESUME_KEY]: {
          outcomes: {
            work: {
              status: 'success',
              resultOmitted: 'too-deep',
              resultBytes: 528,
            },
          },
        },
      },
    });
  });

  it('truncates an error before a surrogate pair that crosses the cap', async () => {
    const prefix = 'a'.repeat(4_094);
    const h = fixture({
      parent: joiningParent(['work'], 'all', {
        waitForChildLeg: (runId) => h.topology.dispatchStatus('child', runId),
      }),
      child: async () => {
        throw new Error(`${prefix}😀tail`);
      },
    });
    await h.startParent();
    await h.flushQueued();
    await expect(
      h.topology.status('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
      status: 'success',
      result: {
        [CHILDREN_RESUME_KEY]: {
          outcomes: {
            work: {
              status: 'failed',
              errorEnvelope: { message: `${prefix}…` },
            },
          },
        },
      },
    });
  });

  it('refuses caller-supplied child outcomes on resume', async () => {
    const h = fixture({
      parent: joiningParent(['work'], 'all'),
      child: suspendedChild,
    });
    await h.startParent();
    await h.flushQueued();
    await expect(
      h.topology.resume(
        'parent',
        ROOT_RUN_ID,
        {
          resumeData: { [CHILDREN_RESUME_KEY]: { mode: 'all', outcomes: {} } },
        },
        OPERATOR.id,
        OPERATOR.kind,
      ),
    ).rejects.toMatchObject({ status: 400 });
    await expect(
      h.topology.status('parent', ROOT_RUN_ID),
    ).resolves.toMatchObject({
      status: 'suspended',
    });
  });

  it('stops retrying a notice when the purged parent returns 404', async () => {
    const forwardChildNotice = vi
      .fn<() => Response | undefined>()
      .mockReturnValueOnce(new Response(null, { status: 503 }));
    const h = fixture({
      parent: async () => {
        await childRuns().start(START_REQUEST);
        return {};
      },
      forwardChildNotice,
    });
    await h.startParent();
    const runId = await childId(h, 'work');
    await h.topology.dispatchStatus('child', runId);
    await wakeAtAlarm(h, 'child', runId);
    expect(await h.alarmAt('child', runId)).toBeGreaterThan(Date.now());
    await h.db
      .prepare(
        'DELETE FROM mastra_workflow_snapshot WHERE workflow_name = ? AND run_id = ?',
      )
      .bind('parent', ROOT_RUN_ID)
      .run();
    await wakeAtAlarm(h, 'child', runId);
    expect(forwardChildNotice).toHaveBeenCalledTimes(2);
    expect(await h.alarmAt('child', runId)).toBeNull();
    await h.wake('child', runId);
    expect(forwardChildNotice).toHaveBeenCalledTimes(2);
  });

  it('abandons an unacknowledged notice 24 hours after settlement', async () => {
    const forwardChildNotice = vi.fn(() => new Response(null, { status: 503 }));
    const h = fixture({
      parent: async () => {
        await childRuns().start(START_REQUEST);
        return {};
      },
      forwardChildNotice,
    });
    const settledAt = Date.now();
    await h.startParent();
    const runId = await childId(h, 'work');
    await h.topology.dispatchStatus('child', runId);
    const log = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      await wakeAtAlarm(h, 'child', runId);
      vi.setSystemTime(settledAt + 86_400_000);
      await h.wake('child', runId);
      expect(forwardChildNotice).toHaveBeenCalledTimes(1);
      expect(await h.alarmAt('child', runId)).toBeNull();
      expect(log).toHaveBeenCalledWith(
        expect.stringContaining('child-run-retry-abandoned'),
      );
    } finally {
      log.mockRestore();
    }
  });
});
