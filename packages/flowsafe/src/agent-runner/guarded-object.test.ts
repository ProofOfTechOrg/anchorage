// SPDX-License-Identifier: Apache-2.0

import type { Agent } from '@mastra/core/agent';
import type { MastraModelConfig } from '@mastra/core/llm';
import { MockMemory } from '@mastra/core/memory';
import { InMemoryStore } from '@mastra/core/storage';
import {
  ACTOR_CONTEXT_KEY,
  AuditLogger,
  type AuditSink,
  createGuardedAgent,
  denyPatterns,
} from '@proofoftech/breakwater';
import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import {
  deploymentIdentityDatabase,
  deploymentIdentityRequest,
  TEST_DEPLOYMENT_IDENTITY_SECRET,
} from '../../test-support/deployment-identity.js';
import { durableKeyValueStorageFixture } from '../../test-support/durable-key-value-storage.js';
import {
  breakwaterActorFor,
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
import type { RunnerRuntime } from '../do-runner/runtime.js';
import { StartIdempotencyStore } from '../do-runner/start-idempotency.js';
import { createGuardedObjectWorkflow } from './index.js';

const workflowId = 'extract-answer';
const runId = 'object-run';
const principal: ExecutionPrincipal = {
  kind: 'human',
  id: 'operator-1',
  role: 'operator',
};
const schema = z.strictObject({ answer: z.string() });
const object = { answer: 'unique-structured-value' };

interface TestEnv extends DeploymentIdentityEnv {
  runtime: RunnerRuntime;
  owners: D1ResourceOwnershipStore;
}

class TestRunner extends DurableObjectRunner<TestEnv> {
  protected build(env: TestEnv): RunnerRuntime {
    return env.runtime;
  }

  protected runOwnership(env: TestEnv): D1ResourceOwnershipStore {
    return env.owners;
  }
}

function deferredSignal() {
  let resolve = () => {};
  const promise = new Promise<void>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

async function waitForCrashBoundary(
  boundary: Promise<void>,
  start: Promise<Response>,
): Promise<void> {
  await Promise.race([
    boundary,
    start.then(async (response) => {
      throw new Error(
        `Run finished before crash boundary: ${await response.text()}`,
      );
    }),
  ]);
}

async function fixture({
  deny = false,
  structured = true,
  beforeModelResult,
}: {
  deny?: boolean;
  structured?: boolean;
  beforeModelResult?: () => Promise<void>;
} = {}) {
  const db = deploymentIdentityDatabase() as ExecutionFenceDatabase &
    ResourceOwnershipDatabase;
  const journal = durableKeyValueStorageFixture();
  const executionFence = new ExecutionFenceStore(db);
  const owners = new D1ResourceOwnershipStore(db);
  const startIdempotency = new StartIdempotencyStore(db);
  const memoryStorage = new InMemoryStore();
  const memory = new MockMemory({ storage: memoryStorage });
  const memoryStore = await memoryStorage.getStore('memory');
  if (!memoryStore) throw new Error('missing memory store');
  const saveMessages = vi.spyOn(memory, 'saveMessages');
  const createThread = vi.spyOn(memory, 'createThread');
  const updateResource = vi.spyOn(memoryStore, 'updateResource');
  const sink = vi.fn<AuditSink>();
  const modelCall = vi.fn(async () => {
    await beforeModelResult?.();
    return {
      content: [{ type: 'text' as const, text: JSON.stringify(object) }],
      finishReason: 'stop' as const,
      usage: { inputTokens: 3, outputTokens: 2, totalTokens: 5 },
      warnings: [],
    };
  });
  const model: MastraModelConfig = {
    specificationVersion: 'v2',
    provider: 'test-provider',
    modelId: 'test-model',
    supportedUrls: {},
    doGenerate: modelCall,
    doStream: async () => {
      throw new Error('unexpected doStream');
    },
  };

  function makeRunner() {
    const storage = createD1Storage({ binding: db });
    const { runtime } = init(
      { storage },
      {
        executionFence,
        startIdempotency,
        requestContextForRun: () => ({
          [ACTOR_CONTEXT_KEY]: breakwaterActorFor(principal),
        }),
      },
    );
    const agent = createGuardedAgent({
      id: 'extractor',
      name: 'Extractor',
      instructions: 'Answer the request.',
      allowedRoles: ['operator'],
      policies: deny
        ? [
            denyPatterns([object.answer], {
              phases: ['output'],
              channels: ['object'],
            }),
          ]
        : [],
      audit: new AuditLogger({ sink }),
      maxSteps: 1,
      toolChoice: 'none',
      ...(structured ? { structuredOutput: {} } : {}),
      memory,
      model,
    });
    runtime.registerAgent(agent as unknown as Agent);
    runtime.register(
      createGuardedObjectWorkflow({ workflowId, agentId: agent.id, schema }),
    );
    const runner = new TestRunner(journal.state, {
      DB: db,
      DEPLOYMENT_TENANT: 'acme',
      DEPLOYMENT_IDENTITY_SECRET: TEST_DEPLOYMENT_IDENTITY_SECRET,
      owners,
      runtime,
    });
    return { runner, storage };
  }

  const live = makeRunner();
  return {
    modelCall,
    sink,
    start: () =>
      live.runner.fetch(
        deploymentIdentityRequest('http://do/runs', {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            [EXECUTION_PRINCIPAL_HEADER]: encodeExecutionPrincipal(principal),
          },
          body: JSON.stringify({
            workflowId,
            runId,
            inputData: { messages: 'Extract the answer.' },
          }),
        }),
      ),
    async snapshot() {
      const { results } = await db
        .prepare(
          'SELECT snapshot FROM mastra_workflow_snapshot WHERE workflow_name = ? AND run_id = ?',
        )
        .bind(workflowId, runId)
        .all<{ snapshot: string }>();
      const row = results[0];
      if (!row) throw new Error('missing workflow snapshot');
      return row.snapshot;
    },
    async wakeAndRead() {
      const { runner } = makeRunner();
      const clock = vi.spyOn(Date, 'now').mockReturnValue(Date.now() + 360_001);
      try {
        await runner.alarm();
      } finally {
        clock.mockRestore();
      }
      return runner.fetch(
        deploymentIdentityRequest(`http://do/runs/${workflowId}/${runId}`),
      );
    },
    async holdSuccessWrite(writeFirst: boolean) {
      const entered = deferredSignal();
      const hold = deferredSignal();
      const workflows = await live.storage.getStore('workflows');
      if (!workflows) throw new Error('missing workflows store');
      const persist = workflows.persistWorkflowSnapshot.bind(workflows);
      vi.spyOn(workflows, 'persistWorkflowSnapshot').mockImplementation(
        async (args) => {
          if (args.snapshot.status !== 'success') return persist(args);
          if (writeFirst) await persist(args);
          entered.resolve();
          await hold.promise;
          if (!writeFirst) throw new Error('simulated eviction before write');
        },
      );
      return { entered: entered.promise, release: hold.resolve };
    },
    expectNoMemoryWrite() {
      expect(saveMessages).not.toHaveBeenCalled();
      expect(createThread).not.toHaveBeenCalled();
      expect(updateResource).not.toHaveBeenCalled();
    },
  };
}

describe('guarded object workflow', () => {
  it('keeps a refused object out of the run result, snapshot, memory and audit', async () => {
    const host = await fixture({ deny: true });
    const response = await host.start();
    expect(response.status).toBe(200);
    const result = await response.json();
    expect(result).toMatchObject({ status: 'failed' });
    expect(JSON.stringify(result)).not.toContain(object.answer);
    expect(await host.snapshot()).not.toContain(object.answer);
    host.expectNoMemoryWrite();
    expect(JSON.stringify(host.sink.mock.calls)).not.toContain(object.answer);
    expect(host.sink).toHaveBeenCalledWith(
      expect.objectContaining({
        action: 'agent.output.object',
        decision: 'denied',
      }),
    );
  });

  it('refuses a version 1 guarded agent before calling the model', async () => {
    const host = await fixture({ structured: false });
    const response = await host.start();
    expect(response.status).toBe(200);
    expect(await response.json()).toMatchObject({
      status: 'failed',
      error: expect.stringContaining('host protocol version 2'),
    });
    expect(host.modelCall).not.toHaveBeenCalled();
  });

  it('settles as interrupted when the model has yet to return', async () => {
    const entered = deferredSignal();
    const hold = deferredSignal();
    const host = await fixture({
      beforeModelResult: async () => {
        entered.resolve();
        await hold.promise;
        throw new Error('simulated eviction during model call');
      },
    });
    const start = host.start();
    try {
      await waitForCrashBoundary(entered.promise, start);
      const response = await host.wakeAndRead();
      expect(response.status).toBe(200);
      expect(await response.json()).toMatchObject({
        status: 'failed',
        errorEnvelope: { code: 'INTERRUPTED' },
      });
      expect(await host.snapshot()).not.toContain(object.answer);
      expect(host.modelCall).toHaveBeenCalledOnce();
    } finally {
      hold.resolve();
      await start;
    }
  });

  it('keeps an approved object out of storage if the leg stops before the success write', async () => {
    const host = await fixture();
    const write = await host.holdSuccessWrite(false);
    const start = host.start();
    try {
      await waitForCrashBoundary(write.entered, start);
      expect(host.sink).toHaveBeenCalledWith(
        expect.objectContaining({
          action: 'agent.output.object',
          decision: 'allowed',
          detail: expect.objectContaining({
            objectDigest: expect.stringMatching(/^[a-f0-9]{64}$/),
          }),
        }),
      );
      expect(JSON.stringify(host.sink.mock.calls)).not.toContain(object.answer);
      expect(await host.snapshot()).not.toContain(object.answer);
      const response = await host.wakeAndRead();
      expect(response.status).toBe(200);
      expect(await response.json()).toMatchObject({
        status: 'failed',
        errorEnvelope: { code: 'INTERRUPTED' },
      });
      expect(await host.snapshot()).not.toContain(object.answer);
      expect(host.modelCall).toHaveBeenCalledOnce();
      host.expectNoMemoryWrite();
    } finally {
      write.release();
      await start;
    }
  });

  it('reads the approved object after a leg stops following the success write', async () => {
    const host = await fixture();
    const write = await host.holdSuccessWrite(true);
    const start = host.start();
    try {
      await waitForCrashBoundary(write.entered, start);
      const response = await host.wakeAndRead();
      expect(response.status).toBe(200);
      expect(await response.json()).toMatchObject({
        status: 'success',
        result: { object },
      });
      expect(host.modelCall).toHaveBeenCalledOnce();
      host.expectNoMemoryWrite();
    } finally {
      write.release();
      await start;
    }
  });
});
