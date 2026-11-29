// SPDX-License-Identifier: Apache-2.0

import {
  createEmptyWorkflowSnapshot,
  InMemoryStore,
} from '@mastra/core/storage';
import { describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  ApprovalService,
  createActorResolver,
  InMemoryApprovalStoreFactory,
} from '../approval-api/index.js';
import { publicRunSummary } from '../host-kit/do-response.js';
import {
  createRunRouter,
  type RunRouterOptions,
} from '../host-kit/run-router.js';
import { init } from './init.js';
import { RUN_LINEAGE_CONTEXT_KEY } from './run-lineage.js';

const WORKFLOW_ID = 'worker';
const RUN_ID = 'run-1';
const ROOT = { rootWorkflowId: WORKFLOW_ID, rootRunId: RUN_ID, depth: 0 };
const CHILD = {
  parentWorkflowId: 'parent',
  parentRunId: 'parent-1',
  rootWorkflowId: 'root',
  rootRunId: 'root-1',
  depth: 2,
};
const LINEAGE = { version: 1, ...CHILD, childKey: 'work' };

function register(storage: InMemoryStore) {
  const { createWorkflow, createStep, runtime } = init(
    { storage },
    {
      startIdempotency: 'none',
      executionFence: 'none',
      requestContextForRun: () => ({
        [RUN_LINEAGE_CONTEXT_KEY]: { ...LINEAGE, rootRunId: 'provider-root' },
      }),
    },
  );
  const gate = createStep({
    id: 'gate',
    inputSchema: z.object({}),
    outputSchema: z.object({}),
    suspendSchema: z.object({}),
    resumeSchema: z.object({ go: z.boolean() }),
    execute: async ({ resumeData, suspend }) => {
      if (!resumeData) return suspend({});
      return {};
    },
  });
  createWorkflow({
    id: WORKFLOW_ID,
    inputSchema: z.object({}),
    outputSchema: z.object({}),
  })
    .then(gate)
    .commit();
  return runtime;
}

async function router(status: RunRouterOptions['status']) {
  const stores = new InMemoryApprovalStoreFactory();
  await stores.resources().claim('run', RUN_ID, { kind: 'human', id: 'owner' });
  return createRunRouter({
    workflows: [
      {
        id: WORKFLOW_ID,
        title: 'Worker',
        description: 'Runs work',
        sampleInput: {},
      },
    ],
    resolve: createActorResolver({
      authenticate: () => ({ id: 'owner', role: 'operator' }),
      storeFactory: stores,
      buildService: (store) =>
        new ApprovalService({ store, executionFence: 'none' }),
    }),
    startIdempotency: 'none',
    start: async () => {
      throw new Error('unexpected start');
    },
    resume: async () => {
      throw new Error('unexpected resume');
    },
    status,
  });
}

describe('run lineage', () => {
  it('reads a pre-lineage snapshot as its own root', async () => {
    const storage = new InMemoryStore();
    const runtime = register(storage);
    const workflows = await storage.getStore('workflows');
    await workflows?.persistWorkflowSnapshot({
      workflowName: WORKFLOW_ID,
      runId: RUN_ID,
      snapshot: { ...createEmptyWorkflowSnapshot(RUN_ID), status: 'success' },
    });
    const summary = await runtime.status(WORKFLOW_ID, RUN_ID);
    expect(summary).toMatchObject({ status: 'success', ...ROOT });
    expect(summary).not.toHaveProperty('parentRunId');
    expect(summary).not.toHaveProperty('parentWorkflowId');
  });

  it('keeps stored child lineage through suspension and resume on a fresh runtime', async () => {
    const storage = new InMemoryStore();
    const runtime = register(storage);
    const started = await runtime.start(WORKFLOW_ID, {
      runId: RUN_ID,
      inputData: {},
    });
    expect(started).toMatchObject({ status: 'suspended', ...ROOT });

    const workflows = await storage.getStore('workflows');
    const address = { workflowName: WORKFLOW_ID, runId: RUN_ID };
    const snapshot = await workflows?.loadWorkflowSnapshot(address);
    if (!workflows || !snapshot) throw new Error('missing suspended snapshot');
    await workflows.persistWorkflowSnapshot({
      ...address,
      snapshot: {
        ...snapshot,
        requestContext: {
          ...snapshot.requestContext,
          [RUN_LINEAGE_CONTEXT_KEY]: LINEAGE,
        },
      },
    });

    const fresh = register(storage);
    expect(await fresh.authoritativeStatus(WORKFLOW_ID, RUN_ID)).toMatchObject({
      status: 'suspended',
      ...CHILD,
    });
    expect(
      await fresh.resume(WORKFLOW_ID, RUN_ID, {
        step: 'gate',
        resumeData: { go: true },
      }),
    ).toMatchObject({ status: 'success', ...CHILD });
    const stored = await workflows.loadWorkflowSnapshot(address);
    expect(stored?.requestContext?.[RUN_LINEAGE_CONTEXT_KEY]).toEqual(LINEAGE);
  });

  it('keeps child lineage in a public status response and drops private fields', async () => {
    const handle = await router(async () =>
      publicRunSummary(
        { runId: RUN_ID, status: 'success', ...LINEAGE },
        RUN_ID,
      ),
    );

    const response = await handle(
      new Request(`http://test/runs/${WORKFLOW_ID}/${RUN_ID}`),
    );
    expect(response?.status).toBe(200);
    expect(await response?.json()).toEqual({
      runId: RUN_ID,
      status: 'success',
      ...CHILD,
    });
  });

  it('rejects a partial parent address from a run object', () => {
    expect(() =>
      publicRunSummary(
        { runId: RUN_ID, status: 'success', ...CHILD, parentRunId: undefined },
        RUN_ID,
      ),
    ).toThrow(expect.objectContaining({ status: 503 }));
  });
});
