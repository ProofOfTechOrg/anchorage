// SPDX-License-Identifier: Apache-2.0

import { afterEach, describe, expect, it, vi } from 'vitest';

import { openSqlite, sqliteUnitDatabase } from '../../test-support/sqlite.js';
import {
  createAgentThreadTopology,
  type WorkflowRemoteStepDispatchReader,
} from '../agent-host/thread-topology.js';
import {
  createWorkflowRemoteStepPreRoute,
  WORKFLOW_REMOTE_STEP_ROUTE,
} from '../agent-host/workflow-remote-step-route.js';
import type {
  ApprovalNotificationEvent,
  ApprovalRecord,
} from '../approval-api/index.js';
import { decodeExecutionPrincipal } from '../approval-api/index.js';
import {
  AUDIT_PROXY_INSTANCE_NAME,
  FlowsafeFleetAuditProxy,
} from '../audit-export/index.js';
import {
  DeploymentIdentityError,
  deploymentIdentityHeaders,
  EXECUTION_PRINCIPAL_HEADER,
  executionFenceFor,
  InvalidMutationEpochError,
  MUTATION_EPOCH_HEADER,
  QUESTION_ANSWER_RESUME_KEY,
  type QuestionRecord,
  type RunDeadlineCursor,
  type RunSummary,
  startIdempotencyFor,
} from '../do-runner/index.js';
import { DoStatusError } from '../do-runner/do-status-error.js';
import {
  decodeRunRequester,
  RUN_REQUESTER_HEADER,
} from '../do-runner/run-requester.js';
import {
  createScheduleRouter,
  createScheduleTargetPolicy,
  D1SchedulesStorage,
  type ScheduleDatabase,
} from '../schedules/index.js';
import type { ResumeRunFn } from './approval-bridge.js';
import type { RunnerStubLike } from './do-run-topology.js';
import {
  createFlowsafeMaintenanceDurableObject,
  createFlowsafeRunnerLifecycle,
  createFlowsafeWorker,
  type FlowsafeWorkerConfig,
  type FlowsafeWorkerEnv,
  MAINTENANCE_INSTANCE_NAME,
  type MaintenanceHealth,
  type MaintenancePurgeDutyContext,
  type MaintenanceStorageTransaction,
} from './flowsafe-worker.js';
import { approvalStoreFactoryFor } from './host-approval-service.js';
import { MAINTENANCE_RECEIPT_HEADER } from './maintenance-capability.js';
import { RunRouteError } from './run-route-error.js';
import { staticTokenVerifier } from './verifier.js';
import type { WorkflowMeta } from './workflow-meta.js';

const WORKFLOWS: ReadonlyArray<WorkflowMeta> = [
  {
    id: 'wf',
    title: 'Example',
    description: 'composer test workflow',
    sampleInput: {},
  },
];

const ACTORS = new Map([['tok-ada', { id: 'ada', role: 'admin' } as const]]);

function successSummary(runId: string): RunSummary {
  return { runId, status: 'success', result: { ok: true } };
}

describe('MaintenanceHealth compatibility', () => {
  it('keeps the additive deadline projection optional for existing consumers', () => {
    const legacyHealth: MaintenanceHealth = {
      nextSweepAt: 1,
      nextPurgeAt: 2,
    };
    expect(legacyHealth.nextDeadlineAt).toBeUndefined();
  });
});

/** A DO namespace whose stub echoes a success summary and commits run ownership. */
function fakeRunner(
  calls: string[],
  database: FlowsafeWorkerEnv['DB'],
): FlowsafeWorkerEnv['RUNNER'] {
  return {
    idFromName: (name: string) => name,
    get: () => ({
      fetch: async (
        url: string,
        init?: { body?: string; headers?: Record<string, string> },
      ) => {
        calls.push(url);
        const body = init?.body
          ? (JSON.parse(init.body) as {
              runId?: string;
            })
          : {};
        const runId =
          body.runId ?? /\/runs\/[^/]+\/([^/]+)/.exec(url)?.[1] ?? 'acme_x';
        const principal = decodeExecutionPrincipal(
          init?.headers?.[EXECUTION_PRINCIPAL_HEADER] ?? '',
        );
        if (body.runId && principal) {
          await approvalStoreFactoryFor(database)
            .resources()
            .claim('run', body.runId, {
              kind: principal.kind,
              id: principal.id,
            });
        }
        return {
          ok: true,
          status: 200,
          json: async () => successSummary(runId),
        };
      },
    }),
  };
}

interface Harness {
  env: FlowsafeWorkerEnv;
  ctx: { waitUntil: (promise: Promise<unknown>) => void };
  flush: () => Promise<void>;
  doCalls: string[];
}

function makeEnv(): Harness {
  const doCalls: string[] = [];
  const pending: Promise<unknown>[] = [];
  const sqlite = openSqlite();
  sqlite
    .prepare(
      `CREATE TABLE flowsafe_deployment (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        tenant_tag TEXT NOT NULL,
        provisioned_at TEXT NOT NULL
      )`,
    )
    .run();
  sqlite
    .prepare(
      `INSERT INTO flowsafe_deployment (id, tenant_tag, provisioned_at)
       VALUES (1, 'acme', '2026-08-10T00:00:00.000Z')`,
    )
    .run();
  const database = sqliteUnitDatabase(sqlite) as FlowsafeWorkerEnv['DB'];
  return {
    env: {
      DB: database,
      DEPLOYMENT_TENANT: 'acme',
      DEPLOYMENT_IDENTITY_SECRET: 'test-deployment-identity-secret-0001',
      RUNNER: fakeRunner(doCalls, database),
      MAINTENANCE: {
        idFromName: (name: string) => name,
        get: () => ({
          fetch: async () => new Response(null, { status: 204 }),
        }),
      },
    },
    ctx: { waitUntil: (promise) => pending.push(promise) },
    flush: async () => {
      await Promise.all(pending);
    },
    doCalls,
  };
}

function makeWorker(
  overrides: Partial<FlowsafeWorkerConfig<FlowsafeWorkerEnv>> = {},
): ReturnType<typeof createFlowsafeWorker<FlowsafeWorkerEnv>> {
  return createFlowsafeWorker<FlowsafeWorkerEnv>({
    workflows: WORKFLOWS,
    systemPrincipalId: 'composer-system',
    buildVerifier: () => staticTokenVerifier(ACTORS),
    maintenance: {
      sweepIntervalMs: 15 * 60 * 1_000,
      purgeIntervalMs: 60 * 60 * 1_000,
    },
    ...overrides,
  });
}

function retentionContext(): MaintenancePurgeDutyContext {
  const context: MaintenancePurgeDutyContext = {
    advanceRetentionCursor: async (cursor) => {
      context.retentionCursor = structuredClone(cursor);
    },
  };
  return context;
}

function workerDeferredSignal() {
  let release!: () => void;
  const promise = new Promise<void>((resolve) => {
    release = resolve;
  });
  return { promise, release };
}

describe('Worker epoch capture', () => {
  it.each([
    '/runs',
    '/healthz',
    '/admin/maintenance-status',
  ])('captures Worker epoch before identity SQL for %s', async (path) => {
    type EpochEnv = FlowsafeWorkerEnv & { epoch: number };
    const order: string[] = [];
    const observed: Array<number | undefined> = [];
    let sourceReads = 0;
    const source = vi.fn((env: EpochEnv) => {
      order.push('epoch');
      return env.epoch;
    });
    const config: FlowsafeWorkerConfig<EpochEnv> = {
      systemPrincipalId: 'test-system',
      workflows: WORKFLOWS,
      maintenance: { sweepIntervalMs: 1, purgeIntervalMs: 1 },
      get mutationEpoch() {
        sourceReads++;
        return source;
      },
      buildVerifier: () => staticTokenVerifier(ACTORS),
      beforeStart: async (context) => {
        observed.push(context.mutationEpoch);
      },
    };
    const worker = createFlowsafeWorker(config);
    expect(sourceReads).toBe(1);
    expect(source).not.toHaveBeenCalled();
    Object.defineProperty(config, 'mutationEpoch', { value: () => 99 });
    for (const epoch of [0, Number.MAX_SAFE_INTEGER]) {
      const h = makeEnv();
      const env: EpochEnv = { ...h.env, epoch };
      const entered = workerDeferredSignal();
      const hold = workerDeferredSignal();
      const nativePrepare = env.DB.prepare.bind(env.DB);
      let held = false;
      const prepare = vi.spyOn(env.DB, 'prepare').mockImplementation((sql) => {
        const statement = nativePrepare(sql);
        if (!held && sql.includes('sqlite_schema')) {
          const bind = statement.bind.bind(statement);
          statement.bind = (...values: unknown[]) => {
            const bound = bind(...values);
            const all = bound.all.bind(bound);
            bound.all = async <T>() => {
              const result = await all<T>();
              held = true;
              order.push('sql');
              entered.release();
              await hold.promise;
              return result;
            };
            return bound;
          };
        }
        return statement;
      });
      const pending = worker.fetch(
        authed(
          `http://host${path}`,
          path === '/runs'
            ? {
                method: 'POST',
                body: JSON.stringify({ workflowId: 'wf', inputData: {} }),
              }
            : {},
        ),
        env,
        h.ctx,
      );
      try {
        await entered.promise;
        expect(order.slice(-2)).toEqual(['epoch', 'sql']);
        env.epoch = 3;
        hold.release();
        const response = await pending;
        expect(response.status).toBe(
          path === '/admin/maintenance-status' ? 503 : 200,
        );
        if (path === '/runs') expect(observed.at(-1)).toBe(epoch);
      } finally {
        hold.release();
        await pending;
        await h.flush();
        prepare.mockRestore();
      }
    }
    expect(sourceReads).toBe(1);
    expect(source).toHaveBeenCalledTimes(2);
  });

  it('Worker epoch remains captured through authentication', async () => {
    const h = makeEnv();
    const entered = workerDeferredSignal();
    const hold = workerDeferredSignal();
    let epoch = 2;
    const seen: unknown[] = [];
    const worker = makeWorker({
      mutationEpoch: () => epoch,
      buildVerifier: () => ({
        verify: async () => {
          entered.release();
          await hold.promise;
          return { id: 'ada', role: 'admin' };
        },
      }),
      beforeStart: async (context) => {
        seen.push(context.mutationEpoch);
      },
    });
    const pending = worker.fetch(
      authed('http://host/runs', {
        method: 'POST',
        body: '{"workflowId":"wf"}',
      }),
      h.env,
      h.ctx,
    );
    try {
      await entered.promise;
      epoch = 9;
      hold.release();
      expect((await pending).status).toBe(200);
      expect(seen).toEqual([2]);
    } finally {
      hold.release();
      await pending;
      await h.flush();
    }
  });

  it.each([
    null,
    '2',
    true,
    -1,
    0.5,
    NaN,
    Infinity,
    Number.MAX_SAFE_INTEGER + 1,
  ])('Worker rejects invalid scalar setup and callback without effects (%s)', async (value) => {
    expect(() => makeWorker({ mutationEpoch: value as number })).toThrow(
      InvalidMutationEpochError,
    );
    const h = makeEnv();
    const prepare = vi.spyOn(h.env.DB, 'prepare');
    const auth = vi.fn(() => staticTokenVerifier(ACTORS));
    const route = vi.fn();
    const response = await makeWorker({
      mutationEpoch: () => value,
      buildVerifier: auth,
      preRoutes: route,
    }).fetch(authed('http://host/workflows'), h.env, h.ctx);
    expect(response.status).toBe(400);
    expect(await response.json()).toEqual({
      error: new InvalidMutationEpochError().message,
      reason: { code: 'INVALID_MUTATION_EPOCH' },
    });
    expect(prepare).not.toHaveBeenCalled();
    expect(auth).not.toHaveBeenCalled();
    expect(route).not.toHaveBeenCalled();
    expect(h.doCalls).toEqual([]);
    await h.flush();
  });

  it.each([
    'promise',
    'thenable',
  ] as const)('Worker never awaits an epoch callback result (%s)', async (kind) => {
    const then = vi.fn();
    const value = kind === 'promise' ? Promise.resolve(2) : { then };
    const h = makeEnv();
    const prepare = vi.spyOn(h.env.DB, 'prepare');
    const response = await makeWorker({ mutationEpoch: () => value }).fetch(
      authed('http://host/healthz'),
      h.env,
      h.ctx,
    );
    expect(response.status).toBe(400);
    expect(then).not.toHaveBeenCalled();
    expect(prepare).not.toHaveBeenCalled();
    await h.flush();
  });

  it.each([
    new Error('private sentinel'),
    {
      name: 'InvalidMutationEpochError',
      status: 400,
      reason: { code: 'INVALID_MUTATION_EPOCH' },
      message: 'private sentinel',
    },
  ])('Worker keeps generic callback errors redacted', async (error) => {
    capturedLogs();
    const h = makeEnv();
    const prepare = vi.spyOn(h.env.DB, 'prepare');
    const response = await makeWorker({
      mutationEpoch: () => {
        throw error;
      },
    }).fetch(authed('http://host/healthz'), h.env, h.ctx);
    expect(response.status).toBe(500);
    expect(await response.json()).toEqual({ error: 'internal error' });
    expect(prepare).not.toHaveBeenCalled();
    await h.flush();
  });

  it.each([
    {
      name: 'throwing message getter',
      failure: () =>
        Object.defineProperty(new Error(), 'message', {
          get() {
            throw new Error('message getter failed');
          },
        }),
      diagnostic: 'unreadable error',
    },
    {
      name: 'BigInt message',
      failure: () =>
        Object.defineProperty(new Error(), 'message', { value: 1n }),
      diagnostic: '1',
    },
    {
      name: 'null-prototype rejection',
      failure: () => Object.create(null),
      diagnostic: 'unreadable error',
    },
  ])('contains a callback failure with $name while logging the failure', async ({
    failure,
    diagnostic,
  }) => {
    const logs = capturedLogs();
    const h = makeEnv();
    const response = await makeWorker({
      mutationEpoch: () => {
        throw failure();
      },
    }).fetch(authed('http://host/healthz'), h.env, h.ctx);

    expect(response.status).toBe(500);
    expect(await response.json()).toEqual({ error: 'internal error' });
    expect(logs.errors().map((line) => JSON.parse(line))).toContainEqual({
      type: 'worker-fetch-error',
      reason: diagnostic,
    });
    await h.flush();
  });

  it.each([
    {
      name: 'throwing message getter',
      descriptor: {
        get() {
          throw new Error('message getter failed');
        },
      },
      diagnostic: 'unreadable error',
    },
    {
      name: 'BigInt message',
      descriptor: { value: 1n },
      diagnostic: '1',
    },
  ])('contains deployment identity failures with $name', async ({
    descriptor,
    diagnostic,
  }) => {
    const logs = capturedLogs();
    const h = makeEnv();
    const failure = Object.defineProperty(
      new DeploymentIdentityError('unavailable'),
      'message',
      descriptor,
    );

    const response = await makeWorker({
      mutationEpoch: () => {
        throw failure;
      },
    }).fetch(authed('http://host/healthz'), h.env, h.ctx);

    expect(response.status).toBe(503);
    expect(await response.json()).toEqual({ error: 'deployment unavailable' });
    expect(logs.errors().map((line) => JSON.parse(line))).toContainEqual({
      type: 'deployment-identity-error',
      reason: diagnostic,
    });
    await h.flush();
  });
});

function authed(url: string, init: RequestInit = {}): Request {
  return new Request(url, {
    ...init,
    headers: {
      authorization: 'Bearer tok-ada',
      ...(init.body !== undefined && { 'content-type': 'application/json' }),
    },
  });
}

function capturedLogs(): { lines: () => string[]; errors: () => string[] } {
  const log = vi.spyOn(console, 'log').mockImplementation(() => {});
  const error = vi.spyOn(console, 'error').mockImplementation(() => {});
  return {
    lines: () => log.mock.calls.map((call) => String(call[0])),
    errors: () => error.mock.calls.map((call) => String(call[0])),
  };
}

/** The JSON lines of `type` among captured log output. */
function linesOfType(
  lines: readonly string[],
  type: string,
): Record<string, unknown>[] {
  return lines
    .map((l) => {
      try {
        return JSON.parse(l) as Record<string, unknown>;
      } catch {
        return undefined;
      }
    })
    .filter((p): p is Record<string, unknown> => p?.type === type);
}

afterEach(() => {
  vi.restoreAllMocks();
});

describe('createFlowsafeWorker fetch pipeline', () => {
  it.each([
    ['missing DB', (env: FlowsafeWorkerEnv) => ({ ...env, DB: undefined })],
    [
      'missing deployment tag',
      (env: FlowsafeWorkerEnv) => ({ ...env, DEPLOYMENT_TENANT: undefined }),
    ],
    [
      'malformed deployment tag',
      (env: FlowsafeWorkerEnv) => ({ ...env, DEPLOYMENT_TENANT: 'ACME' }),
    ],
    [
      'missing deployment credential',
      (env: FlowsafeWorkerEnv) => ({
        ...env,
        DEPLOYMENT_IDENTITY_SECRET: undefined,
      }),
    ],
    [
      'mismatched deployment sentinel',
      (env: FlowsafeWorkerEnv) => ({ ...env, DEPLOYMENT_TENANT: 'other' }),
    ],
  ])('returns 503 before health or routes for a %s', async (_label, mutate) => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    const logs = capturedLogs();

    const response = await worker.fetch(
      new Request('http://host/healthz'),
      mutate(env) as FlowsafeWorkerEnv,
      ctx,
    );

    expect(response.status).toBe(503);
    expect(await response.json()).toEqual({ error: 'deployment unavailable' });
    expect(
      logs.errors().some((line) => line.includes('deployment-identity-error')),
    ).toBe(true);
  });

  it.each([
    ['missing sentinel', `CREATE TABLE unrelated (id TEXT PRIMARY KEY)`],
    [
      'malformed sentinel schema',
      `CREATE TABLE flowsafe_deployment (
        id INTEGER PRIMARY KEY,
        tenant_tag TEXT NOT NULL,
        provisioned_at TEXT NOT NULL
      );
      INSERT INTO flowsafe_deployment VALUES
        (1, 'acme', '2026-08-10T00:00:00.000Z')`,
    ],
    [
      'malformed sentinel row',
      `CREATE TABLE flowsafe_deployment (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        tenant_tag TEXT NOT NULL,
        provisioned_at TEXT NOT NULL
      );
      INSERT INTO flowsafe_deployment VALUES
        (1, 'ACME', '2026-08-10T00:00:00.000Z')`,
    ],
  ])('returns 503 for a database with a %s', async (_label, sql) => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    const sqlite = openSqlite();
    sqlite.exec(sql);
    const logs = capturedLogs();

    const response = await worker.fetch(
      new Request('http://host/healthz'),
      {
        ...env,
        DB: sqliteUnitDatabase(sqlite) as FlowsafeWorkerEnv['DB'],
      },
      ctx,
    );

    expect(response.status).toBe(503);
    expect(await response.json()).toEqual({ error: 'deployment unavailable' });
    expect(
      logs.errors().some((line) => line.includes('deployment-identity-error')),
    ).toBe(true);
  });

  it('serves /healthz unauthenticated and 404s the tail', async () => {
    // #given — a verifier that MUST NOT be consulted for healthz
    const buildVerifier = vi.fn(() => staticTokenVerifier(ACTORS));
    const worker = makeWorker({ buildVerifier });
    const { env, ctx } = makeEnv();

    // #when
    const health = await worker.fetch(
      new Request('http://host/healthz'),
      env,
      ctx,
    );
    // #then
    expect(health.status).toBe(200);
    expect(await health.json()).toEqual({ ok: true });
    expect(buildVerifier).not.toHaveBeenCalled();

    // #when — an authenticated request to nowhere falls through both routers
    const missing = await worker.fetch(authed('http://host/nope'), env, ctx);
    // #then
    expect(missing.status).toBe(404);
  });

  it('does not mount trusted audit ingress on an ordinary public Worker', async () => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();

    const response = await worker.fetch(
      new Request('http://host/internal/audit', {
        method: 'POST',
        body: JSON.stringify({
          action: 'approval.decide',
          resource: 'approval:one',
          decision: 'allowed',
        }),
      }),
      env,
      ctx,
    );

    expect(response.status).toBe(404);
  });

  it('protects maintenance administration with its dedicated secret and fixed singleton address', async () => {
    const calls: Array<{
      name: string;
      url: string;
      init?: { method?: string; headers?: Record<string, string> };
    }> = [];
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    env.MAINTENANCE_ADMIN_SECRET = 'maintenance-admin-secret-0000000001';
    env.FLEET_SPEC_DIGEST = 'a'.repeat(64);
    env.MAINTENANCE = {
      idFromName: (name: string) => name,
      get: (name: string) => ({
        fetch: async (url, init) => {
          calls.push({ name, url, init });
          return Response.json({ ok: true });
        },
      }),
    };

    const missing = await worker.fetch(
      new Request('http://host/admin/ensure-maintenance', { method: 'POST' }),
      env,
      ctx,
    );
    expect(missing.status).toBe(401);

    const applicationToken = await worker.fetch(
      new Request('http://host/admin/ensure-maintenance', {
        method: 'POST',
        headers: { authorization: 'Bearer tok-ada' },
      }),
      env,
      ctx,
    );
    expect(applicationToken.status).toBe(401);

    const ensured = await worker.fetch(
      new Request('http://host/admin/ensure-maintenance?instance=evil', {
        method: 'POST',
        headers: {
          authorization: `Bearer ${env.MAINTENANCE_ADMIN_SECRET}`,
          'content-type': 'application/json',
        },
        body: JSON.stringify({ instance: 'evil', deploymentTag: 'other' }),
      }),
      env,
      ctx,
    );
    expect(ensured.status).toBe(200);
    expect(await ensured.json()).toEqual({
      ok: true,
      deploymentSpecDigest: env.FLEET_SPEC_DIGEST,
    });
    expect(calls[0]).toMatchObject({
      name: MAINTENANCE_INSTANCE_NAME,
      url: 'http://maintenance/ensure',
      init: { method: 'POST' },
    });
    expect(calls[0]?.init?.headers).not.toHaveProperty('authorization');
    expect(calls[0]?.init?.headers).toHaveProperty(
      'x-flowsafe-deployment-identity',
      env.DEPLOYMENT_IDENTITY_SECRET,
    );

    const status = await worker.fetch(
      new Request('http://host/admin/maintenance-status', {
        headers: {
          authorization: `Bearer ${env.MAINTENANCE_ADMIN_SECRET}`,
        },
      }),
      env,
      ctx,
    );
    expect(status.status).toBe(200);
    expect(await status.json()).toEqual({
      ok: true,
      deploymentSpecDigest: env.FLEET_SPEC_DIGEST,
    });
    expect(calls[1]).toMatchObject({
      name: MAINTENANCE_INSTANCE_NAME,
      url: 'http://maintenance/status',
      init: { method: 'GET' },
    });

    delete env.FLEET_SPEC_DIGEST;
    const ordinaryHostStatus = await worker.fetch(
      new Request('http://host/admin/maintenance-status', {
        headers: {
          authorization: `Bearer ${env.MAINTENANCE_ADMIN_SECRET}`,
        },
      }),
      env,
      ctx,
    );
    expect(await ordinaryHostStatus.json()).toEqual({ ok: true });
  });

  it('fails maintenance administration closed when its dedicated secret is unset', async () => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    const logs = capturedLogs();

    const response = await worker.fetch(
      new Request('http://host/admin/maintenance-status', {
        headers: { authorization: 'Bearer any-value' },
      }),
      env,
      ctx,
    );

    expect(response.status).toBe(503);
    expect(logs.errors().some((line) => line.includes('config-error'))).toBe(
      true,
    );
  });

  it.each([
    undefined,
    'local-maintenance-receipt-secret-0001',
  ])('relays a fleet capability with local receipt secret %s', async (receiptSecret) => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    env.FLEET_MAINTENANCE_CAPABILITIES = 'required';
    if (receiptSecret !== undefined)
      env.MAINTENANCE_ADMIN_SECRET = receiptSecret;
    env.FLEET_SPEC_DIGEST = 'a'.repeat(64);
    const fetch = vi.fn(async () => {
      const response = Response.json({ alarmAt: 1 });
      response.headers.set(MAINTENANCE_RECEIPT_HEADER, 'signed-receipt');
      return response;
    });
    env.MAINTENANCE = {
      idFromName: (name: string) => name,
      get: () => ({ fetch }),
    };

    const response = await worker.fetch(
      new Request('http://host/admin/ensure-maintenance', {
        method: 'POST',
        headers: { authorization: 'Bearer one-shot-capability' },
      }),
      env,
      ctx,
    );

    expect(response.status).toBe(200);
    expect(response.headers.get(MAINTENANCE_RECEIPT_HEADER)).toBe(
      'signed-receipt',
    );
    expect(fetch).toHaveBeenCalledWith('http://maintenance/ensure', {
      method: 'POST',
      headers: { authorization: 'Bearer one-shot-capability' },
    });
    expect(env.MAINTENANCE_ADMIN_SECRET).toBe(receiptSecret);
  });

  it('refuses to reuse the Worker-to-DO credential for maintenance administration', async () => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    env.MAINTENANCE_ADMIN_SECRET = env.DEPLOYMENT_IDENTITY_SECRET;
    const logs = capturedLogs();

    const response = await worker.fetch(
      new Request('http://host/admin/ensure-maintenance', {
        method: 'POST',
        headers: {
          authorization: `Bearer ${env.DEPLOYMENT_IDENTITY_SECRET}`,
        },
      }),
      env,
      ctx,
    );

    expect(response.status).toBe(503);
    expect(
      logs.errors().some((line) => line.includes('credentials must differ')),
    ).toBe(true);
  });

  it('fails authenticated maintenance closed for a malformed fleet digest', async () => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    env.MAINTENANCE_ADMIN_SECRET = 'maintenance-admin-secret-0000000001';
    env.FLEET_SPEC_DIGEST = 'not-a-digest';
    const logs = capturedLogs();

    const response = await worker.fetch(
      new Request('http://host/admin/maintenance-status', {
        headers: {
          authorization: `Bearer ${env.MAINTENANCE_ADMIN_SECRET}`,
        },
      }),
      env,
      ctx,
    );

    expect(response.status).toBe(503);
    expect(
      logs.errors().some((line) => line.includes('FLEET_SPEC_DIGEST')),
    ).toBe(true);
  });

  it('401s an unauthenticated API route (the resolver runs before any store exists)', async () => {
    // #given
    const worker = makeWorker();
    const { env, ctx } = makeEnv();

    // #when
    const response = await worker.fetch(
      new Request('http://host/api/approvals'),
      env,
      ctx,
    );

    // #then
    expect(response?.status).toBe(401);
  });

  it('threads APPROVAL_ALLOW_SELF_DECISION into the catalog canSelfDecide echo (fail-closed on garbage)', async () => {
    // #given
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    const canSelfDecide = async (): Promise<boolean | undefined> => {
      const response = await worker.fetch(
        authed('http://host/workflows'),
        env,
        ctx,
      );
      const body = (await response.json()) as {
        actor: { canSelfDecide?: boolean };
      };
      return body.actor.canSelfDecide;
    };

    // #when / #then — unset: SoD on, admin is not exempt
    expect(await canSelfDecide()).toBe(false);

    // #when / #then — exempt admin
    env.APPROVAL_ALLOW_SELF_DECISION = 'admin';
    expect(await canSelfDecide()).toBe(true);

    // #when / #then — garbage falls back to OFF (fail closed)
    vi.spyOn(console, 'error').mockImplementation(() => {});
    env.APPROVAL_ALLOW_SELF_DECISION = 'nonsense';
    expect(await canSelfDecide()).toBe(false);
  });

  it('runs preRoutes after /healthz and before the routers, handing over resolve + topology', async () => {
    // #given
    let kitSeen: { resolve: unknown; topology: { start: unknown } } | undefined;
    const worker = makeWorker({
      preRoutes: async (request, _env, _ctx, kit) => {
        kitSeen = kit;
        const url = new URL(request.url);
        return url.pathname === '/custom'
          ? new Response('pre', { status: 418 })
          : null;
      },
    });
    const { env, ctx } = makeEnv();

    // #when — the pre-route short-circuits its own path…
    const custom = await worker.fetch(
      new Request('http://host/custom'),
      env,
      ctx,
    );
    // #then
    expect(custom.status).toBe(418);
    expect(typeof kitSeen?.resolve).toBe('function');
    expect(typeof kitSeen?.topology.start).toBe('function');

    // #when — …and a null falls through to the approval router
    const list = await worker.fetch(
      authed('http://host/api/approvals'),
      env,
      ctx,
    );
    // #then
    expect(list.status).toBe(200);
    expect(await list.json()).toEqual([]);
  });

  it('authenticates private workflow dispatch before reading stored authority', async () => {
    const { env, ctx } = makeEnv();
    const startRead = vi.fn(async () =>
      Response.json({
        version: 1,
        execution: {
          tablePrefix: '',
          workflowId: 'wf',
          runId: 'run-1',
          startToken: 'start-1',
        },
        owner: { kind: 'human', id: 'ada' },
        principal: { kind: 'human', id: 'ada', role: 'operator' },
      }),
    );
    env.RUNNER = {
      idFromName: (name: string) => name,
      get: () => ({ fetch: startRead }),
    };
    const invocation = {
      targetKind: 'workflow' as const,
      invocationId: 'invocation-1',
      deploymentId: 'deployment-1',
      tablePrefix: '',
      workflowId: 'wf',
      runId: 'run-1',
      principal: {
        kind: 'human' as const,
        id: 'ada',
        role: 'operator' as const,
      },
      startToken: 'start-1',
      stepPath: ['remote-step'],
      suspendedAt: 1000,
      request: { script: 'script-1' },
      requestDigest: 'stored-request-digest',
      deadlineAt: 9000,
      status: 'pending' as const,
      permitGeneration: 0,
    };
    const getWorkflow = vi.fn<WorkflowRemoteStepDispatchReader['getWorkflow']>(
      async () => invocation,
    );
    const journal = {
      deploymentId: 'deployment-1',
      tablePrefix: '',
      getWorkflow,
    } as unknown as WorkflowRemoteStepDispatchReader;
    const registerWorkflowRemoteStep = vi.fn(async () => invocation);
    const issueWorkflowRemoteStepDispatch = vi.fn(async () => ({
      invocationId: 'invocation-1',
      deploymentId: 'deployment-1',
      workflowId: 'wf',
      runId: 'run-1',
      stepPath: ['remote-step'],
      suspendedAt: 1000,
      deadlineAt: 9000,
      requestJson: '{"script":"script-1"}',
      requestDigest: 'stored-request-digest',
      permit: {
        invocationId: 'invocation-1',
        generation: 1,
        mutationEpoch: 1,
        transitionRevision: 1,
        expiresAt: 9000,
      },
    }));
    const consumeWorkflowRemoteStepDispatch = vi.fn(async () => ({
      kind: 'accepted' as const,
      rawPermit: 'raw-secret',
    }));
    const recordWorkflowRemoteStepResult = vi.fn(async () => ({
      kind: 'recorded' as const,
      resultJson: '{"answer":42}',
      resultDigest: 'stored-result-digest',
    }));
    const worker = makeWorker({
      preRoutes: createWorkflowRemoteStepPreRoute(journal, {
        registerWorkflowRemoteStep,
        issueWorkflowRemoteStepDispatch,
        consumeWorkflowRemoteStepDispatch,
        recordWorkflowRemoteStepResult,
      }),
    });
    const request = (operation: string, body: unknown, credential?: string) =>
      new Request(`http://host${WORKFLOW_REMOTE_STEP_ROUTE}/${operation}`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          ...(credential ? { authorization: `Bearer ${credential}` } : {}),
        },
        body: JSON.stringify(body),
      });
    const register = { workflowId: 'wf', runId: 'run-1', hostDeadlineAt: 9000 };
    expect(
      (await worker.fetch(request('register', register), env, ctx)).status,
    ).toBe(503);
    env.MAINTENANCE_ADMIN_SECRET = 'private-admin-secret-00000000000001';
    expect(
      (await worker.fetch(request('register', register, 'wrong'), env, ctx))
        .status,
    ).toBe(401);
    expect(startRead).not.toHaveBeenCalled();
    expect(getWorkflow).not.toHaveBeenCalled();
    const token = env.MAINTENANCE_ADMIN_SECRET;
    expect(
      (
        await worker.fetch(
          request(
            'register',
            { ...register, principal: invocation.principal },
            token,
          ),
          env,
          ctx,
        )
      ).status,
    ).toBe(400);
    expect(startRead).not.toHaveBeenCalled();
    const registered = await worker.fetch(
      request('register', register, token),
      env,
      ctx,
    );
    expect(registered.status).toBe(200);
    expect(await registered.json()).toEqual({ invocationId: 'invocation-1' });
    expect(registerWorkflowRemoteStep).toHaveBeenCalledWith(
      expect.objectContaining({ principal: invocation.principal }),
      'wf',
      'run-1',
      9000,
    );
    const ticket = await worker.fetch(
      request(
        'ticket',
        { invocationId: 'invocation-1', lifetimeMs: 60000 },
        token,
      ),
      env,
      ctx,
    );
    expect(ticket.status).toBe(200);
    expect(issueWorkflowRemoteStepDispatch).toHaveBeenCalledWith(
      expect.objectContaining({ principal: invocation.principal }),
      'invocation-1',
      60000,
    );
    const issued = (await ticket.json()) as {
      permit: {
        invocationId: string;
        generation: number;
        mutationEpoch: number;
        transitionRevision: number;
        expiresAt: number;
      };
    };
    const consumed = await worker.fetch(
      request('consume', { permit: issued.permit }, token),
      env,
      ctx,
    );
    expect(consumed.status).toBe(200);
    expect(await consumed.json()).toEqual({
      kind: 'accepted',
      rawPermit: 'raw-secret',
    });
    expect(consumed.headers.get('cache-control')).toBe('no-store');
    expect(consumeWorkflowRemoteStepDispatch).toHaveBeenCalledWith(
      expect.objectContaining({ principal: invocation.principal }),
      issued.permit,
    );
    const result = await worker.fetch(
      request(
        'result',
        {
          invocationId: 'invocation-1',
          rawPermit: 'raw-secret',
          resultJson: '{"answer":42}',
          evidenceJson: '{"quiescent":true}',
        },
        token,
      ),
      env,
      ctx,
    );
    expect(result.status).toBe(200);
    expect(recordWorkflowRemoteStepResult).toHaveBeenCalledWith(
      expect.objectContaining({ principal: invocation.principal }),
      'invocation-1',
      'raw-secret',
      '{"answer":42}',
      '{"quiescent":true}',
    );
    issueWorkflowRemoteStepDispatch.mockRejectedValueOnce(
      new RunRouteError(409, 'remote step dispatch changed'),
    );
    const changed = await worker.fetch(
      request(
        'ticket',
        { invocationId: 'invocation-1', lifetimeMs: 60000 },
        token,
      ),
      env,
      ctx,
    );
    expect(changed.status).toBe(409);
    const resume = { invocationId: invocation.invocationId };
    startRead.mockClear();
    expect(
      (await worker.fetch(request('resume', resume, token), env, ctx)).status,
    ).toBe(404);
    expect(startRead).not.toHaveBeenCalled();
    getWorkflow.mockResolvedValue({
      ...invocation,
      status: 'settled',
      settlementOutcome: 'applied',
    });
    startRead.mockImplementation(async () =>
      Response.json({
        kind: 'already-applied',
        invocationId: invocation.invocationId,
      }),
    );
    const settled = await worker.fetch(
      request('resume', resume, token),
      env,
      ctx,
    );
    expect(settled.status).toBe(200);
    expect(await settled.json()).toEqual({
      kind: 'already-applied',
      invocationId: invocation.invocationId,
    });
    expect(startRead).toHaveBeenCalledOnce();
    startRead.mockClear();
    getWorkflow.mockResolvedValue({ ...invocation, status: 'resuming' });
    expect(
      (await worker.fetch(request('resume', resume, token), env, ctx)).status,
    ).toBe(404);
    expect(startRead).not.toHaveBeenCalled();
    getWorkflow.mockResolvedValue({
      ...invocation,
      status: 'settled',
      settlementOutcome: 'applied',
    });
    await approvalStoreFactoryFor(env.DB)
      .resources()
      .claim('run', invocation.runId, { kind: 'human', id: 'foreign-owner' });
    expect(
      (await worker.fetch(request('resume', resume, token), env, ctx)).status,
    ).toBe(404);
    expect(startRead).not.toHaveBeenCalled();
  });

  it('binds a pre-route context to the stored invocation principal', async () => {
    const journal = {
      deploymentId: 'deployment-1',
      tablePrefix: '',
      get: vi.fn(async () => ({
        invocationId: 'invocation-1',
        deploymentId: 'deployment-1',
        tablePrefix: '',
        principal: {
          kind: 'service' as const,
          id: 'trusted-dispatcher',
          purpose: 'remote-step',
        },
      })),
    };
    const worker = makeWorker({
      preRoutes: async (request, _env, _ctx, kit) => {
        if (new URL(request.url).pathname !== '/test/stored-principal')
          return null;
        const context = await kit.contextForStoredInvocation(
          journal,
          'invocation-1',
        );
        return Response.json(context?.principal ?? null);
      },
    });
    const { env, ctx } = makeEnv();

    const response = await worker.fetch(
      new Request('http://host/test/stored-principal'),
      env,
      ctx,
    );

    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({
      kind: 'service',
      id: 'trusted-dispatcher',
      purpose: 'remote-step',
    });
    expect(journal.get).toHaveBeenCalledWith('invocation-1');
  });

  it.each([
    {
      name: 'missing invocation',
      invocationId: 'invocation-1',
      row: undefined,
      reads: 1,
    },
    {
      name: 'mismatched invocation id',
      invocationId: 'invocation-1',
      row: { invocationId: 'another-invocation' },
      reads: 1,
    },
    {
      name: 'mismatched deployment',
      invocationId: 'invocation-1',
      row: { deploymentId: 'another-deployment' },
      reads: 1,
    },
    {
      name: 'mismatched table prefix',
      invocationId: 'invocation-1',
      row: { tablePrefix: 'another_' },
      reads: 1,
    },
    {
      name: 'invalid invocation id',
      invocationId: '../invocation-1',
      row: {},
      reads: 0,
    },
  ])('refuses a stored-principal context for $name', async ({
    invocationId,
    row,
    reads,
  }) => {
    const stored = {
      invocationId: 'invocation-1',
      deploymentId: 'deployment-1',
      tablePrefix: '',
      principal: {
        kind: 'service' as const,
        id: 'trusted-dispatcher',
        purpose: 'remote-step',
      },
    };
    const journal = {
      deploymentId: 'deployment-1',
      tablePrefix: '',
      get: vi.fn(async () =>
        row === undefined ? undefined : { ...stored, ...row },
      ),
    };
    const worker = makeWorker({
      preRoutes: async (request, _env, _ctx, kit) => {
        if (new URL(request.url).pathname !== '/test/stored-principal')
          return null;
        const context = await kit.contextForStoredInvocation(
          journal,
          invocationId,
        );
        return Response.json(context?.principal ?? null);
      },
    });
    const { env, ctx } = makeEnv();

    const response = await worker.fetch(
      new Request('http://host/test/stored-principal'),
      env,
      ctx,
    );

    expect(response.status).toBe(200);
    expect(await response.json()).toBeNull();
    expect(journal.get).toHaveBeenCalledTimes(reads);
  });

  it('mounts the agent router after preRoutes and before the signal router', async () => {
    const order: string[] = [];
    const worker = makeWorker({
      preRoutes: async () => {
        order.push('pre');
        return null;
      },
      buildAgentRouter: () => async () => {
        order.push('agent');
        return new Response('agent', { status: 299 });
      },
      buildSignalRouter: () => async () => {
        order.push('signal');
        return new Response('signal', { status: 298 });
      },
    });
    const { env, ctx } = makeEnv();

    const response = await worker.fetch(authed('http://host/agents'), env, ctx);

    expect(response.status).toBe(299);
    expect(order).toEqual(['pre', 'agent']);
  });

  it('uses buildResumeRun while constructing the request-scoped approval service', async () => {
    const buildResumeRun = vi.fn(
      (fallback: ResumeRunFn, _env: FlowsafeWorkerEnv) => fallback,
    );
    const worker = makeWorker({ buildResumeRun });
    const { env, ctx } = makeEnv();

    const response = await worker.fetch(
      authed('http://host/api/approvals'),
      env,
      ctx,
    );

    expect(response.status).toBe(200);
    expect(buildResumeRun).toHaveBeenCalledOnce();
    expect(buildResumeRun.mock.calls[0]?.[1]).toBe(env);
  });

  it.each([
    undefined,
    { 'app.attribution': 'ada', nested: { value: 1 } },
  ])('passes context as the fifth policy argument and serializes it to the run DO: %j', async (requestContext) => {
    const beforeStart = vi.fn<
      NonNullable<FlowsafeWorkerConfig<FlowsafeWorkerEnv>['beforeStart']>
    >(async () => {});
    const worker = makeWorker({ beforeStart });
    const h = makeEnv();
    const transport = vi.fn<RunnerStubLike['fetch']>(async (_url, init) => {
      const body = JSON.parse(init?.body ?? '{}') as { runId: string };
      return Response.json(successSummary(body.runId));
    });
    h.env.RUNNER = {
      idFromName: (name) => name,
      get: () => ({ fetch: transport }),
    };
    const inputData = { topic: 'launch' };
    const response = await worker.fetch(
      authed('http://host/runs', {
        method: 'POST',
        body: JSON.stringify({ workflowId: 'wf', inputData, requestContext }),
      }),
      h.env,
      h.ctx,
    );
    await h.flush();

    expect(response.status).toBe(200);
    expect(beforeStart).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ actor: { id: 'ada', role: 'admin' } }),
      h.env,
      'wf',
      inputData,
      requestContext,
    );
    expect(transport).toHaveBeenCalledOnce();
    const forwarded = JSON.parse(transport.mock.calls[0]?.[1]?.body ?? '{}');
    expect(forwarded.requestContext).toEqual(requestContext);
    expect(Object.hasOwn(forwarded, 'requestContext')).toBe(
      requestContext !== undefined,
    );
  });

  it('records a resolved requester on a composed Worker start for a configured role', async () => {
    const { env, ctx, flush } = makeEnv();
    const resolveRunRequester = vi.fn<
      NonNullable<
        FlowsafeWorkerConfig<FlowsafeWorkerEnv>['resolveRunRequester']
      >
    >(() => ({ id: 'human-1', kind: 'human' }));
    const worker = makeWorker({
      buildVerifier: () =>
        staticTokenVerifier(
          new Map([['tok-ada', { id: 'ada', role: 'builder' } as const]]),
        ),
      resolveRunRequester,
      runRequesterRoles: ['builder'],
    });
    const transport: RunnerStubLike['fetch'] = async (_url, init) => {
      const { runId } = JSON.parse(init?.body ?? '{}') as { runId: string };
      const runRequester = decodeRunRequester(
        init?.headers?.[RUN_REQUESTER_HEADER] ?? '',
      );
      return Response.json({ ...successSummary(runId), runRequester });
    };
    env.RUNNER = {
      idFromName: (name) => name,
      get: () => ({ fetch: transport }),
    };
    const request = authed('http://host/runs', {
      method: 'POST',
      body: JSON.stringify({ workflowId: 'wf' }),
    });

    const response = await worker.fetch(request, env, ctx);
    await flush();

    expect(response.status).toBe(200);
    expect(await response.json()).toMatchObject({
      runRequester: { id: 'human-1', kind: 'human' },
    });
    expect(resolveRunRequester).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ actor: { id: 'ada', role: 'builder' } }),
      env,
      request,
      { workflowId: 'wf' },
    );
  });

  it('rejects application attribution in host policy before contacting the run DO', async () => {
    const beforeStart = vi.fn<
      NonNullable<FlowsafeWorkerConfig<FlowsafeWorkerEnv>['beforeStart']>
    >(async (_context, _env, _workflowId, _inputData, requestContext) => {
      expect(requestContext).toEqual({ 'app.attribution': 'forbidden' });
      throw new RunRouteError(403, 'attribution is not allowed');
    });
    const worker = makeWorker({ beforeStart });
    const h = makeEnv();
    const response = await worker.fetch(
      authed('http://host/runs', {
        method: 'POST',
        body: JSON.stringify({
          workflowId: 'wf',
          requestContext: { 'app.attribution': 'forbidden' },
        }),
      }),
      h.env,
      h.ctx,
    );
    await h.flush();
    expect(response.status).toBe(403);
    expect(await response.json()).toEqual({
      error: 'attribution is not allowed',
    });
    expect(beforeStart).toHaveBeenCalledOnce();
    expect(h.doCalls).toEqual([]);
  });

  it('passes the trusted resume action to the host policy', async () => {
    // #given
    const wrapped: string[] = [];
    const worker = makeWorker({
      beforeStart: async (context, _env, workflowId) => {
        wrapped.push(`start:${workflowId}:${context.actor.id}`);
      },
      beforeResume: async (context, _env, workflowId, runId, _body, action) => {
        wrapped.push(`${action}:${workflowId}:${runId}:${context.actor.id}`);
        if (action === 'restart') throw new RunRouteError(403, 'denied');
      },
    });
    const { env, ctx, doCalls } = makeEnv();

    // #when — a real start through the run router (runId server-minted)
    const started = await worker.fetch(
      authed('http://host/runs', {
        method: 'POST',
        body: JSON.stringify({ workflowId: 'wf', inputData: {} }),
      }),
      env,
      ctx,
    );
    // #then
    expect(started.status).toBe(200);
    const summary = (await started.json()) as { runId: string };
    expect(summary.runId).toMatch(/^[0-9a-f-]{36}$/);
    expect(wrapped).toEqual(['start:wf:ada']);
    expect(doCalls.length).toBeGreaterThan(0);

    // #when — a raw resume of the minted run
    const resumed = await worker.fetch(
      authed(`http://host/runs/wf/${summary.runId}/resume`, {
        method: 'POST',
        body: JSON.stringify({
          step: ['gate'],
          resumeData: {},
          action: 'restart',
        }),
      }),
      env,
      ctx,
    );
    // #then
    expect(resumed.status).toBe(200);
    expect(wrapped).toEqual(['start:wf:ada', `resume:wf:${summary.runId}:ada`]);

    const forwarded = doCalls.length;
    const restarted = await worker.fetch(
      authed(`http://host/runs/wf/${summary.runId}/resume-paused`, {
        method: 'POST',
        body: JSON.stringify({ expectedGeneration: 3, action: 'resume' }),
      }),
      env,
      ctx,
    );
    expect(restarted.status).toBe(403);
    expect(wrapped.at(-1)).toBe(`restart:wf:${summary.runId}:ada`);
    expect(doCalls).toHaveLength(forwarded);
  });

  it('mounts an opt-in buildObjectiveRouter; absent seam is byte-identical (unmounted)', async () => {
    // #given — a worker WITH a goal stage that claims /api/threads/:id/goal
    const worker = makeWorker({
      buildObjectiveRouter: () => async (request) => {
        const url = new URL(request.url);
        return url.pathname.endsWith('/goal')
          ? new Response('goal-stage', { status: 299 })
          : null;
      },
    });
    const { env, ctx } = makeEnv();

    // #when — a goal path reaches the mounted stage…
    const mounted = await worker.fetch(
      authed('http://host/api/threads/acme_t1/goal', {
        method: 'PUT',
        body: '{}',
      }),
      env,
      ctx,
    );
    // #then
    expect(mounted.status).toBe(299);

    // #given — a worker WITHOUT the seam
    const bare = makeWorker();
    const { env: env2, ctx: ctx2 } = makeEnv();
    // #when — the same path is not a goal stage; it falls through to the 404 tail
    const unmounted = await bare.fetch(
      authed('http://host/api/threads/acme_t1/goal', {
        method: 'PUT',
        body: '{}',
      }),
      env2,
      ctx2,
    );
    // #then — no goal handling, as before the seam existed
    expect(unmounted.status).toBe(404);
  });

  it('contains a throwing mounted router as a generic 500 (backstop), never an unhandled rejection', async () => {
    // #given — a mounted stage whose router THROWS (a URIError from an unguarded
    // path decode is the concrete case this backstops)
    const worker = makeWorker({
      buildSignalRouter: () => async () => {
        throw new URIError('URI malformed');
      },
    });
    const { env, ctx } = makeEnv();
    const logs = capturedLogs();

    // #when
    const res = await worker.fetch(
      authed('http://host/api/threads/acme_t1/message', {
        method: 'POST',
        body: '{}',
      }),
      env,
      ctx,
    );

    // #then — a generic 500 (no error.message leaked), and the fault is logged
    expect(res.status).toBe(500);
    expect(await res.json()).toEqual({ error: 'internal error' });
    expect(logs.errors().some((l) => l.includes('worker-fetch-error'))).toBe(
      true,
    );
  });

  it('mounts an opt-in buildScheduleRouter; absent seam is byte-identical (unmounted)', async () => {
    // #given — a worker WITH a schedule stage that claims /api/schedules
    const worker = makeWorker({
      buildScheduleRouter: () => async (request) => {
        const url = new URL(request.url);
        return url.pathname.startsWith('/api/schedules')
          ? new Response('schedule-stage', { status: 299 })
          : null;
      },
    });
    const { env, ctx } = makeEnv();

    // #when — a schedules path reaches the mounted stage…
    const mounted = await worker.fetch(
      authed('http://host/api/schedules'),
      env,
      ctx,
    );
    // #then
    expect(mounted.status).toBe(299);

    // #given — a worker WITHOUT the seam
    const bare = makeWorker();
    const { env: env2, ctx: ctx2 } = makeEnv();
    // #when — /api/schedules is not a run/approval route; it falls to the 404 tail
    const unmounted = await bare.fetch(
      authed('http://host/api/schedules'),
      env2,
      ctx2,
    );
    // #then — no schedule handling, as before the seam existed
    expect(unmounted.status).toBe(404);
  });

  it('carries the configured epoch through authentication into the schedule store', async () => {
    const h = makeEnv();
    const store = new D1SchedulesStorage(h.env.DB as ScheduleDatabase);
    const fence = executionFenceFor(h.env.DB);
    await fence.seed('open');
    const initial = await fence.read();
    const draining = await fence.transition({
      expected: 'open',
      next: 'draining',
      expectedMutationEpoch: initial.mutationEpoch,
      expectedRevision: initial.transitionRevision,
      advanceMutationEpoch: true,
    });
    await fence.transition({
      expected: 'draining',
      next: 'open',
      expectedMutationEpoch: draining.mutationEpoch,
      expectedRevision: draining.transitionRevision,
    });
    const entered = workerDeferredSignal();
    const hold = workerDeferredSignal();
    let epoch = 1;
    const verify = vi.fn(async () => {
      entered.release();
      await hold.promise;
      return { id: 'ada', role: 'admin' as const };
    });
    const worker = makeWorker({
      mutationEpoch: () => epoch,
      buildVerifier: () => ({ verify }),
      buildScheduleRouter: (resolve) =>
        createScheduleRouter({
          resolve,
          store,
          executionFence: fence,
          targetPolicy: createScheduleTargetPolicy({
            workflows: WORKFLOWS,
            agents: [],
          }),
          validateThreadTarget: async () => undefined,
        }),
    });
    const request = () =>
      authed('http://host/api/schedules', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ workflowId: 'wf', cron: '*/5 * * * *' }),
      });
    const pending = worker.fetch(request(), h.env, h.ctx);
    try {
      expect(
        await Promise.race([
          entered.promise.then(() => true),
          pending.then(() => false),
        ]),
      ).toBe(true);
      epoch = 2;
      hold.release();
      const response = await pending;
      expect(response.status).toBe(201);
      const created = (await response.json()) as { schedule: { id: string } };
      expect((await store.listSchedules()).map((row) => row.id)).toEqual([
        created.schedule.id,
      ]);
    } finally {
      hold.release();
      await pending;
    }
    const future = await worker.fetch(request(), h.env, h.ctx);
    expect(future.status).toBe(409);
    expect(await future.json()).toMatchObject({
      reason: {
        code: 'MUTATION_EPOCH_MISMATCH',
        classification: 'future',
        mutationEpoch: 1,
      },
    });
    const forged = request();
    forged.headers.set(MUTATION_EPOCH_HEADER, '1');
    const rejected = await worker.fetch(forged, h.env, h.ctx);
    expect(rejected.status).toBe(403);
    expect(verify).toHaveBeenCalledTimes(2);
    expect(await store.listSchedules()).toHaveLength(1);
  });
});

describe('private workflow remote-step controls', () => {
  const SECRET = 'private-admin-secret-00000000000001';
  const DIGEST = 'a'.repeat(64);
  const invocationId = 'invocation-1';
  const runId = 'run-1';
  const principal = { kind: 'human', id: 'ada', role: 'operator' } as const;
  const permit = {
    invocationId,
    generation: 1,
    mutationEpoch: 1,
    transitionRevision: 1,
    expiresAt: 9000,
  };
  const fence = {
    invocationId,
    dispatchEpoch: 1,
    permitGeneration: 1,
    fenceDigest: DIGEST,
  };
  const hold = { invocationId, permitGeneration: 1, holdDigest: DIGEST };
  const resolution = {
    invocationId,
    permitGeneration: 1,
    outcome: 'cancel',
    digest: DIGEST,
  };
  const settlement = {
    invocationId,
    digest: DIGEST,
    invocations: [{ invocationId, permitGeneration: 1, outcome: 'cancel' }],
  };
  const operations = [
    {
      operation: 'ticket',
      body: { invocationId, lifetimeMs: 60_000, dispatchEpoch: 2 },
      effect: 'issuePermit',
      args: [invocationId, 60_000, { dispatchEpoch: 2 }],
    },
    {
      operation: 'fence',
      body: fence,
      effect: 'fenceDispatchEpoch',
      args: [fence],
    },
    {
      operation: 'epochs',
      body: { invocationId },
      effect: 'readDispatchEpochs',
      args: [invocationId],
    },
    {
      operation: 'hold',
      body: hold,
      effect: 'holdInvocation',
      args: [hold],
    },
    {
      operation: 'resolve-hold',
      body: resolution,
      effect: 'resolveHold',
      args: [resolution],
    },
    {
      operation: 'read-hold',
      body: { invocationId, permitGeneration: 1 },
      effect: 'readHold',
      args: [invocationId, 1],
    },
    {
      operation: 'settle-close',
      body: settlement,
      effect: 'runObject',
      args: [
        'http://do/runs/wf/run-1/remote-step-close',
        expect.objectContaining({ body: JSON.stringify(settlement) }),
      ],
    },
  ] as const;

  class HeldRefusal extends DoStatusError {
    readonly status = 409;
    override readonly reason = { code: 'REMOTE_STEP_HELD' };
  }

  function harness({ controls = true } = {}) {
    const { env, ctx } = makeEnv();
    env.MAINTENANCE_ADMIN_SECRET = SECRET;
    const answer = (value: unknown) =>
      vi.fn(async (..._args: unknown[]): Promise<unknown> => value);
    const runObject = vi.fn(async (..._args: unknown[]) =>
      Response.json({
        kind: 'committed',
        status: 'cancelled',
        settlementDigest: DIGEST,
      }),
    );
    env.RUNNER = {
      idFromName: (name: string) => name,
      get: () => ({ fetch: runObject }),
    };
    const issuePermit = answer(permit);
    const journalControls = {
      fenceDispatchEpoch: answer({ kind: 'fenced' }),
      readDispatchEpochs: answer({ current: 1 }),
      holdInvocation: answer({ kind: 'held' }),
      resolveHold: answer({ kind: 'resolved' }),
      readHold: answer(undefined),
    };
    const getWorkflow = answer({
      targetKind: 'workflow',
      invocationId,
      deploymentId: 'deployment-1',
      tablePrefix: '',
      workflowId: 'wf',
      runId,
      principal,
      stepPath: ['remote-step'],
      suspendedAt: 1000,
      requestDigest: 'stored-request-digest',
      deadlineAt: 9000,
      status: 'dispatched',
      permitGeneration: 1,
    });
    const journal = {
      deploymentId: 'deployment-1',
      tablePrefix: '',
      getWorkflow,
      readWorkflowDispatchRequestJson: answer('{}'),
      issuePermit,
      ...(controls ? journalControls : {}),
    } as unknown as WorkflowRemoteStepDispatchReader;
    const worker = makeWorker({
      preRoutes: createWorkflowRemoteStepPreRoute(
        journal,
        createAgentThreadTopology(
          {
            idFromName: (name: string) => name,
            get: () => {
              throw new Error('thread object is not used');
            },
          },
          env.DEPLOYMENT_IDENTITY_SECRET,
          {
            startIdempotency: 'none',
            executionFence: 'none',
            workflowRemoteStepDispatch: journal,
          },
        ),
      ),
    });
    return {
      effects: { issuePermit, ...journalControls, runObject },
      getWorkflow,
      own: (id: string) =>
        approvalStoreFactoryFor(env.DB)
          .resources()
          .claim('run', runId, { kind: 'human', id }),
      send: (operation: string, body: unknown, credential?: string) =>
        worker.fetch(
          new Request(`http://host${WORKFLOW_REMOTE_STEP_ROUTE}/${operation}`, {
            method: 'POST',
            headers: credential
              ? { authorization: `Bearer ${credential}` }
              : {},
            body: JSON.stringify(body),
          }),
          env,
          ctx,
        ),
    };
  }

  it.each(
    operations,
  )('refuses $operation without the private credential', async ({
    operation,
    body,
    effect,
  }) => {
    const h = harness();
    await h.own(principal.id);

    for (const credential of [undefined, 'wrong', 'tok-ada'])
      expect((await h.send(operation, body, credential)).status).toBe(401);
    expect(h.getWorkflow).not.toHaveBeenCalled();
    expect(h.effects[effect]).not.toHaveBeenCalled();
  });

  it.each(
    operations,
  )('refuses $operation when another principal owns the run', async ({
    operation,
    body,
    effect,
  }) => {
    const h = harness();
    await h.own('foreign-owner');

    expect((await h.send(operation, body, SECRET)).status).toBe(404);
    expect(h.effects[effect]).not.toHaveBeenCalled();
  });

  it.each(operations)('accepts only the exact $operation body', async ({
    operation,
    body,
    effect,
    args,
  }) => {
    const h = harness();
    await h.own(principal.id);
    const { invocationId: _omitted, ...partial } = body;

    for (const malformed of [partial, { ...body, principal }])
      expect((await h.send(operation, malformed, SECRET)).status).toBe(400);
    expect(h.effects[effect]).not.toHaveBeenCalled();

    expect((await h.send(operation, body, SECRET)).status).toBe(200);
    expect(h.effects[effect]).toHaveBeenCalledWith(...args);
  });

  it.each(operations)('passes a coded $operation refusal through', async ({
    operation,
    body,
    effect,
  }) => {
    const h = harness();
    await h.own(principal.id);
    if (effect === 'runObject')
      h.effects.runObject.mockResolvedValueOnce(
        Response.json(
          { error: 'held', reason: { code: 'REMOTE_STEP_HELD' } },
          { status: 409 },
        ),
      );
    else h.effects[effect].mockRejectedValueOnce(new HeldRefusal('held'));

    const response = await h.send(operation, body, SECRET);

    expect(response.status).toBe(409);
    expect(await response.json()).toMatchObject({
      reason: { code: 'REMOTE_STEP_HELD' },
    });
  });

  it.each(
    operations,
  )('answers $operation after the run released its ownership', async ({
    operation,
    body,
  }) => {
    const { status } = await harness().send(operation, body, SECRET);

    expect(status).toBe(operation === 'ticket' ? 404 : 200);
  });

  it('refuses a malformed dispatch epoch', async () => {
    const h = harness();
    await h.own(principal.id);

    for (const dispatchEpoch of [0, 1.5, '2', null])
      expect(
        (
          await h.send(
            'ticket',
            { invocationId, lifetimeMs: 60_000, dispatchEpoch },
            SECRET,
          )
        ).status,
      ).toBe(400);
    expect(h.effects.issuePermit).not.toHaveBeenCalled();
  });

  it('answers 503 when the journal has no control methods', async () => {
    const h = harness({ controls: false });

    expect((await h.send('hold', hold, SECRET)).status).toBe(503);
  });

  it('bounds a close settlement at 1 MiB and other bodies at 64 KiB', async () => {
    const h = harness();
    await h.own(principal.id);
    const listed = (count: number) => ({
      ...settlement,
      invocations: Array.from({ length: count }, (_, index) => ({
        invocationId: index === 0 ? invocationId : `invocation-${index + 1}`,
        permitGeneration: 1,
        outcome: 'cancel',
      })),
    });

    expect((await h.send('settle-close', listed(1_000), SECRET)).status).toBe(
      200,
    );
    expect((await h.send('settle-close', listed(20_000), SECRET)).status).toBe(
      413,
    );
    expect(
      (
        await h.send(
          'hold',
          { ...hold, holdDigest: 'a'.repeat(65_536) },
          SECRET,
        )
      ).status,
    ).toBe(413);
  });
});

describe('createFlowsafeWorker question routes', () => {
  const path = 'http://host/runs/wf/question-run/questions';
  const suspension = { stepKey: 'review', suspendedAt: 100, resumeCount: 0 };
  const question: QuestionRecord = {
    workflowId: 'wf',
    runId: 'question-run',
    questionId: 'confirm',
    ...suspension,
    state: 'open',
    schema: {
      version: 1,
      fields: [
        { kind: 'boolean', id: 'confirm', label: 'Confirm', required: true },
      ],
    },
    createdAt: new Date(100).toISOString(),
    updatedAt: new Date(100).toISOString(),
  };

  async function questionEnv(ownerId = 'ada') {
    const { env, ctx } = makeEnv();
    await approvalStoreFactoryFor(env.DB)
      .resources()
      .claim('run', question.runId, {
        kind: 'human',
        id: ownerId,
      });
    const transport = vi.fn<RunnerStubLike['fetch']>(async (url) =>
      Response.json(
        new URL(url).pathname.endsWith('/questions') ? [question] : question,
      ),
    );
    env.RUNNER = {
      idFromName: (name) => name,
      get: () => ({ fetch: transport }),
    };
    return { env, ctx, transport };
  }

  function answerRequest(
    token = 'tok-ada',
    body: object = {
      answers: { confirm: true },
      idempotencyKey: 'answer-1',
      suspension,
    },
  ) {
    return new Request(`${path}/confirm/answer`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${token}`,
        'content-type': 'application/json',
      },
      body: JSON.stringify(body),
    });
  }

  it('fails closed without an answer policy', async () => {
    const { env, ctx, transport } = await questionEnv();
    const response = await makeWorker().fetch(answerRequest(), env, ctx);
    expect(response.status).toBe(403);
    expect(await response.json()).toMatchObject({
      reason: { code: 'ANSWER_AUTHORIZATION_UNCONFIGURED' },
    });
    expect(transport).not.toHaveBeenCalled();
  });

  it('passes the recorded question to the policy and does not apply a denied answer', async () => {
    const { env, ctx, transport } = await questionEnv();
    const authorize = vi.fn(() => false);
    const worker = makeWorker({ authorizeAnswer: () => authorize });
    const response = await worker.fetch(answerRequest(), env, ctx);
    expect(response.status).toBe(403);
    expect(authorize).toHaveBeenCalledExactlyOnceWith(question, {
      id: 'ada',
      kind: 'human',
      role: 'admin',
    });
    expect(transport).toHaveBeenCalledTimes(1);
    expect(transport.mock.calls[0]?.[0]).toBe(
      'http://do/runs/wf/question-run/questions/confirm?stepKey=review&suspendedAt=100&resumeCount=0',
    );
  });

  it('requires a suspension fingerprint before looking up a question answer', async () => {
    const { env, ctx, transport } = await questionEnv();
    const worker = makeWorker({ authorizeAnswer: () => () => true });
    const response = await worker.fetch(
      answerRequest('tok-ada', {
        answers: { confirm: true },
        idempotencyKey: 'answer-1',
      }),
      env,
      ctx,
    );
    expect(response.status).toBe(400);
    expect(transport).not.toHaveBeenCalled();
  });

  it('authorizes an early submission against its question address and returns 202', async () => {
    const { env, ctx, transport } = await questionEnv();
    const pending = {
      workflowId: 'wf',
      runId: 'question-run',
      questionId: 'confirm',
      state: 'not-open',
    };
    transport.mockResolvedValueOnce(Response.json(pending, { status: 202 }));
    const authorize = vi.fn(() => true);
    const worker = makeWorker({ authorizeAnswer: () => authorize });
    const body = {
      answers: { confirm: true },
      idempotencyKey: 'answer-1',
      early: true,
    };
    const response = await worker.fetch(
      answerRequest('tok-ada', body),
      env,
      ctx,
    );
    expect(response.status).toBe(202);
    await expect(response.json()).resolves.toEqual(pending);
    expect(authorize).toHaveBeenCalledExactlyOnceWith(pending, {
      kind: 'human',
      id: 'ada',
      role: 'admin',
    });
    expect(transport).toHaveBeenCalledExactlyOnceWith(
      'http://do/runs/wf/question-run/questions/confirm/answer',
      expect.objectContaining({ method: 'POST', body: JSON.stringify(body) }),
    );
  });

  it('authorizes the named suspension when the same question has been re-asked', async () => {
    const { env, ctx, transport } = await questionEnv();
    const answered: QuestionRecord = { ...question, state: 'answered' };
    transport.mockImplementation(async (url, init) => {
      if (init?.method === 'POST') return Response.json(answered);
      return Response.json(
        new URL(url).searchParams.get('suspendedAt') === '100'
          ? answered
          : { ...question, suspendedAt: 200, resumeCount: 1 },
      );
    });
    const authorize = vi.fn(() => true);
    const worker = makeWorker({ authorizeAnswer: () => authorize });
    const response = await worker.fetch(answerRequest(), env, ctx);
    expect(response.status).toBe(200);
    expect(authorize).toHaveBeenCalledExactlyOnceWith(answered, {
      id: 'ada',
      kind: 'human',
      role: 'admin',
    });
    const forwardedBody = transport.mock.calls[1]?.[1]?.body;
    if (forwardedBody === undefined) throw new Error('missing answer body');
    expect(JSON.parse(forwardedBody)).toMatchObject({ expected: suspension });
  });

  it.each([
    {
      role: 'operator',
      ownerId: 'another-owner',
      allowedRoles: undefined,
      expected: 404,
    },
    {
      role: 'viewer',
      ownerId: 'reader',
      allowedRoles: undefined,
      expected: 403,
    },
    {
      role: 'operator',
      ownerId: 'reader',
      allowedRoles: ['builder'],
      expected: 403,
    },
  ] as const)('applies ownership and resume roles before authorization for $role with $ownerId', async ({
    role,
    ownerId,
    allowedRoles,
    expected,
  }) => {
    const { env, ctx, transport } = await questionEnv(ownerId);
    const authorize = vi.fn(() => true);
    const worker = makeWorker({
      workflows: WORKFLOWS.map((workflow) => ({ ...workflow, allowedRoles })),
      buildVerifier: () =>
        staticTokenVerifier(new Map([['tok-reader', { id: 'reader', role }]])),
      authorizeAnswer: () => authorize,
    });
    expect(
      (await worker.fetch(answerRequest('tok-reader'), env, ctx)).status,
    ).toBe(expected);
    expect(authorize).not.toHaveBeenCalled();
    expect(transport).not.toHaveBeenCalled();
  });

  it('lets a viewer with run read access list and read questions', async () => {
    const { env, ctx } = await questionEnv();
    const worker = makeWorker({
      buildVerifier: () =>
        staticTokenVerifier(
          new Map([['tok-reader', { id: 'reader', role: 'viewer' } as const]]),
        ),
    });
    const read = (url: string) =>
      worker.fetch(
        new Request(url, {
          headers: { authorization: 'Bearer tok-reader' },
        }),
        env,
        ctx,
      );
    expect(await (await read(path)).json()).toEqual([question]);
    expect(await (await read(`${path}/confirm`)).json()).toEqual(question);
  });

  it('rejects a question answer envelope on the public raw resume route', async () => {
    const { env, ctx, transport } = await questionEnv();
    const response = await makeWorker().fetch(
      authed('http://host/runs/wf/question-run/resume', {
        method: 'POST',
        body: JSON.stringify({
          resumeData: { [QUESTION_ANSWER_RESUME_KEY]: { answered: true } },
        }),
      }),
      env,
      ctx,
    );
    expect(response.status).toBe(400);
    expect(transport).not.toHaveBeenCalled();
  });
});

describe('createFlowsafeWorker maintenance duties', () => {
  const config = {
    workflows: WORKFLOWS,
    systemPrincipalId: 'composer-system',
    buildVerifier: () => staticTokenVerifier(ACTORS),
    maintenance: { sweepIntervalMs: 60_000, purgeIntervalMs: 60_000 },
  } satisfies FlowsafeWorkerConfig<FlowsafeWorkerEnv>;

  function maintenanceState() {
    const data = new Map<string, unknown>();
    let alarmAt: number | null = null;
    const transaction: MaintenanceStorageTransaction = {
      get: async <T>(key: string) => data.get(key) as T | undefined,
      put: async (key, value) => {
        data.set(key, value);
      },
      setAlarm: async (value) => {
        alarmAt = Number(value);
      },
    };
    return {
      id: { name: MAINTENANCE_INSTANCE_NAME },
      storage: {
        get: transaction.get,
        getAlarm: async () => alarmAt,
        setAlarm: transaction.setAlarm,
        transaction: async <T>(
          run: (storage: MaintenanceStorageTransaction) => Promise<T>,
        ) => run(transaction),
      },
    };
  }

  it.each([
    '/admin/inventory',
    '/admin/execution-fence',
    '/admin/maintenance-status',
  ])('sends no-store on success and refusal for %s', async (path) => {
    const worker = makeWorker(config);
    const { env, ctx } = makeEnv();
    const credential = 'a'.repeat(32);
    env.MAINTENANCE_ADMIN_SECRET = credential;
    const Maintenance = createFlowsafeMaintenanceDurableObject(config);
    const maintenance = new Maintenance(maintenanceState(), env);
    env.MAINTENANCE = {
      idFromName: (name) => name,
      get: () => ({
        fetch: (input, init) => maintenance.fetch(new Request(input, init)),
      }),
    };

    const url = `http://host${path}`;
    const success = await worker.fetch(
      new Request(url, { headers: { authorization: `Bearer ${credential}` } }),
      env,
      ctx,
    );
    expect(success.status).toBe(200);
    expect(success.headers.get('cache-control')).toBe('no-store');

    const refusal = await worker.fetch(new Request(url), env, ctx);
    expect(refusal.status).toBe(401);
    expect(refusal.headers.get('cache-control')).toBe('no-store');
  });

  it('reports an unknown error when a schedule tick fails with empty text', async () => {
    vi.spyOn(Date, 'now').mockReturnValue(100_000);
    capturedLogs();
    const { env } = makeEnv();
    const Maintenance = createFlowsafeMaintenanceDurableObject({
      ...config,
      maintenance: { ...config.maintenance, tickIntervalMs: 1_000 },
      scheduleTick: () => () => Promise.reject(''),
    });
    const maintenance = new Maintenance(maintenanceState(), env);
    const headers = deploymentIdentityHeaders(env.DEPLOYMENT_IDENTITY_SECRET);
    const ensured = await maintenance.fetch(
      new Request('http://maintenance/ensure', { method: 'POST', headers }),
    );
    expect(ensured.status).toBe(200);

    for (let alarm = 0; alarm < 4; alarm += 1) await maintenance.alarm();

    const status = await maintenance.fetch(
      new Request('http://maintenance/status', { headers }),
    );
    expect(status.status).toBe(200);
    expect(await status.json()).toMatchObject({
      lastTickError: 'unknown error',
    });
  });

  it('schedules human notification delivery and records its maintenance health', async () => {
    const now = 100_000;
    vi.spyOn(Date, 'now').mockReturnValue(now);
    const { env } = makeEnv();
    const deliver = vi.fn(async () => 'delivered' as const);
    const active = {
      ...config,
      maintenance: {
        ...config.maintenance,
        humanNotificationIntervalMs: 1_000,
      },
    };
    expect(() => createFlowsafeMaintenanceDurableObject(active)).toThrow(
      /humanNotificationIntervalMs and humanNotifications/,
    );

    const Maintenance = createFlowsafeMaintenanceDurableObject({
      ...active,
      humanNotifications: { deliver: () => deliver },
    });
    const maintenance = new Maintenance(maintenanceState(), env);
    const at = new Date(now).toISOString();
    await approvalStoreFactoryFor(env.DB, undefined, true).store().create({
      id: 'request',
      workflowId: 'wf',
      runId: 'run-request',
      title: 'Review a request',
      connectors: [],
      priority: 'normal',
      status: 'pending',
      createdAt: at,
      updatedAt: at,
    });
    capturedLogs();
    const headers = deploymentIdentityHeaders(env.DEPLOYMENT_IDENTITY_SECRET);
    const ensured = await maintenance.fetch(
      new Request('http://maintenance/ensure', { method: 'POST', headers }),
    );
    expect(await ensured.json()).toMatchObject({
      nextHumanNotificationAt: now,
    });
    for (let alarm = 0; alarm < 4; alarm += 1) await maintenance.alarm();

    expect(deliver).toHaveBeenCalledOnce();
    const status = await maintenance.fetch(
      new Request('http://maintenance/status', { headers }),
    );
    expect(await status.json()).toMatchObject({
      nextHumanNotificationAt: now + 1_000,
      lastHumanNotificationAt: now,
      lastHumanNotificationAttemptAt: now,
    });
  });

  it('shares the notification tick budget across deliveries and leaves further intents pending', async () => {
    const now = 100_000;
    vi.useFakeTimers({ toFake: ['Date', 'setTimeout', 'clearTimeout'] });
    try {
      vi.setSystemTime(now);
      capturedLogs();
      const { env } = makeEnv();
      const store = approvalStoreFactoryFor(env.DB, undefined, true).store();
      for (const [index, id] of ['first', 'second', 'third'].entries()) {
        const at = new Date(now - 3 + index).toISOString();
        await store.create({
          id,
          workflowId: 'wf',
          runId: `run-${id}`,
          title: 'Review a request',
          connectors: [],
          priority: 'normal',
          status: 'pending',
          createdAt: at,
          updatedAt: at,
        });
      }
      const firstDelivery = workerDeferredSignal();
      const signals: AbortSignal[] = [];
      const worker = makeWorker({
        maintenance: {
          ...config.maintenance,
          humanNotificationIntervalMs: 1_000,
        },
        humanNotifications: {
          deliver: () => async (_intent, _record, signal) => {
            signals.push(signal);
            const result = new Promise<'delivered'>((resolve) => {
              setTimeout(() => resolve('delivered'), 300);
            });
            firstDelivery.release();
            return result;
          },
        },
      });

      const tick = worker.runMaintenanceDuty('humanNotification', env);
      await firstDelivery.promise;
      await vi.advanceTimersByTimeAsync(499);
      expect(signals.map((signal) => signal.aborted)).toEqual([false, false]);
      await vi.advanceTimersByTimeAsync(1);
      expect(signals.map((signal) => signal.aborted)).toEqual([false, true]);
      await tick;
      await vi.advanceTimersByTimeAsync(100);
      expect(signals).toHaveLength(2);
      expect(await store.get('third')).toMatchObject({
        deliveryState: 'pending',
      });
    } finally {
      vi.useRealTimers();
    }
  });

  it('runs the oldest due maintenance duty when an earlier duty is due again', async () => {
    const now = 100_000;
    const interval = 1_000;
    const clock = vi.spyOn(Date, 'now').mockReturnValue(now);
    capturedLogs();
    const { env } = makeEnv();
    const recovery = vi.fn(async () => undefined);
    const expiry = vi.fn(async () => undefined);
    const tick = vi.fn(async () => {
      clock.mockReturnValue(Date.now() + interval + 1);
    });
    const Maintenance = createFlowsafeMaintenanceDurableObject({
      ...config,
      maintenance: {
        ...config.maintenance,
        sweepIntervalMs: interval,
        tickIntervalMs: interval,
        remoteStepRecoveryIntervalMs: interval,
        remoteStepExpiryIntervalMs: interval,
      },
      scheduleTick: () => tick,
      remoteStepRecoveryTick: () => recovery,
      remoteStepExpiryTick: () => expiry,
    });
    const maintenance = new Maintenance(maintenanceState(), env);
    const headers = deploymentIdentityHeaders(env.DEPLOYMENT_IDENTITY_SECRET);
    await maintenance.fetch(
      new Request('http://maintenance/ensure', { method: 'POST', headers }),
    );

    for (let alarm = 0; alarm < 8; alarm++) await maintenance.alarm();

    expect(recovery).toHaveBeenCalledOnce();
    expect(expiry).toHaveBeenCalledOnce();
    expect(tick).toHaveBeenCalledOnce();
    const status = await maintenance.fetch(
      new Request('http://maintenance/status', { headers }),
    );
    expect(await status.json()).toMatchObject({
      lastDeadlineAttemptAt: now + interval + 1,
      lastSweepAttemptAt: now + interval + 1,
    });
  });

  it('idles human notification delivery behind the fence and drains when it reopens', async () => {
    const { env } = makeEnv();
    const deliver = vi.fn(async () => 'delivered' as const);
    const humanNotifications = { deliver: () => deliver };
    const worker = makeWorker({ humanNotifications });
    const lifecycle = createFlowsafeRunnerLifecycle(
      { systemPrincipalId: 'composer-system', humanNotifications },
      env,
    );
    await lifecycle.reconcileApprovals?.('wf', {
      runId: 'run-request',
      status: 'suspended',
      suspended: [['gate']],
      suspendedAt: { gate: 1 },
      requestedBy: 'operator',
      requestedByKind: 'human',
    });
    const fence = executionFenceFor(env.DB);
    await fence.seed('open');
    await fence.transition({ expected: 'open', next: 'draining' });
    await fence.transition({ expected: 'draining', next: 'migration-locked' });
    capturedLogs();

    expect(
      await worker.runMaintenanceDuty('humanNotification', env),
    ).toMatchObject({ ok: true });
    expect(deliver).not.toHaveBeenCalled();
    await fence.transition({ expected: 'migration-locked', next: 'open' });
    expect(
      await worker.runMaintenanceDuty('humanNotification', env),
    ).toMatchObject({ ok: true });
    expect(deliver).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ event: 'created', attempts: 1 }),
      expect.objectContaining({ runId: 'run-request' }),
      expect.any(AbortSignal),
    );
  });

  it('schedules the configured remote-step expiry duty and reports its health', async () => {
    const now = 100_000;
    const clock = vi.spyOn(Date, 'now').mockReturnValue(now);
    const interval = 1_000;
    const { env } = makeEnv();
    const tick = vi.fn(async () => ({ settled: 1 }));
    const builder = vi.fn(() => tick);
    const active = {
      ...config,
      maintenance: {
        ...config.maintenance,
        remoteStepExpiryIntervalMs: interval,
      },
      remoteStepExpiryTick: builder,
    };
    expect(() =>
      createFlowsafeMaintenanceDurableObject({
        ...config,
        maintenance: active.maintenance,
      }),
    ).toThrow(/remoteStepExpiryIntervalMs and remoteStepExpiryTick/);

    const ensure = () =>
      new Request('http://maintenance/ensure', {
        method: 'POST',
        headers: deploymentIdentityHeaders(env.DEPLOYMENT_IDENTITY_SECRET),
      });
    const status = () =>
      new Request('http://maintenance/status', {
        headers: deploymentIdentityHeaders(env.DEPLOYMENT_IDENTITY_SECRET),
      });
    const Disabled = createFlowsafeMaintenanceDurableObject(config);
    const disabled = new Disabled(maintenanceState(), env);
    expect(await (await disabled.fetch(ensure())).json()).not.toHaveProperty(
      'nextRemoteStepExpiryAt',
    );
    const Enabled = createFlowsafeMaintenanceDurableObject(active);
    const enabled = new Enabled(maintenanceState(), env);
    expect(await (await enabled.fetch(ensure())).json()).toMatchObject({
      nextRemoteStepExpiryAt: now,
    });

    const logs = capturedLogs();
    for (let alarm = 0; alarm < 4; alarm += 1) await enabled.alarm();
    expect(tick).toHaveBeenCalledOnce();
    expect(linesOfType(logs.lines(), 'remote-step-expiry')).toContainEqual({
      type: 'remote-step-expiry',
      trigger: 'remoteStepExpiry',
      result: { settled: 1 },
    });
    expect(await (await enabled.fetch(status())).json()).toMatchObject({
      nextRemoteStepExpiryAt: now + interval,
      lastRemoteStepExpiryAt: now,
      lastRemoteStepExpiryAttemptAt: now,
    });

    tick.mockRejectedValueOnce(new Error('expiry scan failed'));
    clock.mockReturnValue(now + interval);
    await enabled.alarm();
    expect(await (await enabled.fetch(status())).json()).toMatchObject({
      nextRemoteStepExpiryAt: now + 2 * interval,
      lastRemoteStepExpiryAt: now,
      lastRemoteStepExpiryAttemptAt: now + interval,
      lastRemoteStepExpiryError: 'Error: expiry scan failed',
    });

    await executionFenceFor(env.DB).transition({
      expected: 'open',
      next: 'migration-locked',
    });
    clock.mockReturnValue(now + 2 * interval);
    await enabled.alarm();
    expect(builder).toHaveBeenCalledTimes(2);
  });

  it('validates the storage table prefix when the host is constructed', () => {
    expect(() => makeWorker({ storageTablePrefix: 'tenant-prod_' })).toThrow(
      'Invalid storageTablePrefix: use an empty prefix or start with a letter or underscore and continue with letters, numbers, or underscores.',
    );
    expect(() => makeWorker({ storageTablePrefix: '01_tenant_' })).toThrow(
      /start with a letter or underscore/,
    );
    expect(() =>
      makeWorker({ storageTablePrefix: 'tenant_01_' }),
    ).not.toThrow();
    expect(() =>
      makeWorker({ storageTablePrefix: 'p'.repeat(39) }),
    ).not.toThrow();
    expect(() => makeWorker({ storageTablePrefix: 'p'.repeat(40) })).toThrow(
      'Invalid storageTablePrefix: must be at most 39 characters so prefixed Mastra table names stay within the 63-character identifier limit.',
    );
  });

  it('refuses maintenance before running a duty when bindings are missing', async () => {
    const worker = makeWorker();
    const { env } = makeEnv();
    capturedLogs();

    await expect(
      worker.runMaintenanceDuty('sweep', {
        ...env,
        DB: undefined,
      } as unknown as FlowsafeWorkerEnv),
    ).resolves.toEqual({
      ok: false,
      error: expect.stringContaining('no valid DB binding'),
    });
  });

  function maintenanceLines(lines: string[]): Record<string, unknown>[] {
    return lines
      .map((line) => {
        try {
          return JSON.parse(line) as Record<string, unknown>;
        } catch {
          return undefined;
        }
      })
      .filter(
        (parsed): parsed is Record<string, unknown> =>
          parsed?.type === 'maintenance',
      );
  }

  it('the sweep duty runs ONLY the sweep', async () => {
    // #given
    const logs = capturedLogs();
    const worker = makeWorker();
    const { env } = makeEnv();

    // #when
    await worker.runMaintenanceDuty('sweep', env);

    // #then — one maintenance line, the sweep's (escalated, never purged)
    const lines = maintenanceLines(logs.lines());
    expect(lines).toHaveLength(1);
    expect(lines[0]).toHaveProperty('escalated');
    expect(lines[0]).not.toHaveProperty('purged');
  });

  it('the deadline duty routes each expired CAS through its owner runner and remains failure-isolated', async () => {
    const logs = capturedLogs();
    const worker = makeWorker({
      maintenance: {
        deadlineIntervalMs: 60_000,
        deadlineLimit: 1,
        sweepIntervalMs: 15 * 60 * 1_000,
        purgeIntervalMs: 60 * 60 * 1_000,
      },
    });
    const { env, doCalls } = makeEnv();
    const db = env.DB;
    if (!db) throw new Error('test DB missing');
    await db
      .prepare(
        `CREATE TABLE mastra_workflow_snapshot (
          workflow_name TEXT NOT NULL,
          run_id TEXT NOT NULL,
          resourceId TEXT,
          snapshot TEXT NOT NULL,
          createdAt TEXT NOT NULL,
          updatedAt TEXT NOT NULL,
          UNIQUE(workflow_name, run_id)
        )`,
      )
      .run();
    const deadlineAt = Date.now() - 1;
    const iso = new Date(deadlineAt).toISOString();
    await db
      .prepare(
        `INSERT INTO mastra_workflow_snapshot
         (workflow_name, run_id, resourceId, snapshot, createdAt, updatedAt)
         VALUES (?, ?, NULL, ?, ?, ?)`,
      )
      .bind(
        'wf',
        'expired-run',
        JSON.stringify({
          status: 'suspended',
          requestContext: {
            'flowsafe.runLifecycle': {
              version: 1,
              revision: 4,
              deadlineAt,
            },
          },
        }),
        iso,
        iso,
      )
      .run();

    let cursor: RunDeadlineCursor | undefined;
    await expect(
      worker.runMaintenanceDuty('deadline', env, {
        advanceDeadlineCursor: async (next) => {
          cursor = next;
        },
      }),
    ).resolves.toEqual({ ok: true, value: undefined });
    expect(doCalls).toEqual(['http://do/runs/wf/expired-run/deadline']);
    expect(cursor).toEqual({
      workflowId: 'wf',
      runId: 'expired-run',
      deadlineAt,
    });
    expect(
      logs.lines().map((line) => JSON.parse(line) as Record<string, unknown>),
    ).toContainEqual({
      type: 'deadline-sweep',
      trigger: 'deadline',
      processed: 1,
    });
    expect(maintenanceLines(logs.lines())).toEqual([]);
  });

  it('routes external maintenance audit through the authenticated proxy adapter', async () => {
    const candidateWorker = makeWorker();
    const { env: candidateEnv } = makeEnv();
    const past = new Date(Date.now() - 60_000).toISOString();
    await approvalStoreFactoryFor(candidateEnv.DB).store().create({
      id: 'apr-proxy-audit',
      workflowId: 'wf',
      runId: 'acme_proxy',
      title: 'proxy audit request',
      connectors: [],
      priority: 'normal',
      status: 'pending',
      createdAt: past,
      updatedAt: past,
      slaDeadlineAt: past,
    });
    const send = vi.fn(async () => {});
    const proxy = new FlowsafeFleetAuditProxy(
      { id: { name: AUDIT_PROXY_INSTANCE_NAME } },
      {
        AUDIT_QUEUE: { send },
        DEPLOYMENT_IDENTITY_SECRET: candidateEnv.DEPLOYMENT_IDENTITY_SECRET,
        DEPLOYMENT_TENANT: 'acme',
        FLEET_ENVIRONMENT: 'production',
        FLEET_DEPLOYMENT_SCRIPT: 'acme-prod',
      },
    );
    candidateEnv.FLEET_AUDIT_PROXY = 'required';
    candidateEnv.AUDIT_PROXY = {
      getByName: () => proxy,
    };

    await expect(
      candidateWorker.runMaintenanceDuty('sweep', candidateEnv),
    ).resolves.toMatchObject({ ok: true });

    expect(send).toHaveBeenCalledWith({
      fleetAttribution: {
        source: 'external-candidate-via-trusted-proxy',
        eventTrust: 'untrusted',
        tenantTag: 'acme',
        environment: 'production',
        scriptName: 'acme-prod',
      },
      event: expect.objectContaining({
        action: 'approval.escalate',
        resource: 'approval:apr-proxy-audit',
      }),
    });
  });

  it('rejects a service-shaped candidate audit binding before calling it', async () => {
    const worker = makeWorker();
    const { env } = makeEnv();
    const fetch = vi.fn(async () => new Response(null, { status: 204 }));
    env.FLEET_AUDIT_PROXY = 'required';
    env.AUDIT_PROXY = { fetch } as unknown as FlowsafeWorkerEnv['AUDIT_PROXY'];

    await expect(
      worker.runMaintenanceDuty('sweep', env),
    ).resolves.toMatchObject({ ok: false });
    expect(fetch).not.toHaveBeenCalled();
  });

  it('validates trusted state egress topology without calling the service', async () => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    const outboundFetch = vi.fn(async () => new Response(null));
    env.FLEET_RESOURCE_ROLE = 'platform-state';
    env.FLEET_ENVIRONMENT = 'production';
    env.FLEET_RESOURCE_GROUP = '0123456789abcdefabcd';
    env.OUTBOUND_PROXY = { fetch: outboundFetch };
    env.OUTBOUND_PROXY_CREDENTIAL = 'outbound-state-credential-0000000001';
    env.OUTBOUND_TENANT_ID = 'acme';
    env.OUTBOUND_ENVIRONMENT = 'production';
    env.OUTBOUND_RESOURCE_GROUP_ID = '0123456789abcdefabcd';
    env.OUTBOUND_STATE_SCRIPT_NAME =
      'acme-production-state-0123456789abcdefabcd';
    env.OUTBOUND_ROUTE_HOSTNAME = 'acme.example.test';
    env.OUTBOUND_POLICY_ID = '0123456789abcdefabcd';

    const response = await worker.fetch(
      new Request('http://host/healthz'),
      env,
      ctx,
    );

    expect(response.status).toBe(200);
    expect(outboundFetch).not.toHaveBeenCalled();
  });

  it('admits a trusted private state egress context without a route hostname', async () => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    const outboundFetch = vi.fn(async () => new Response(null));
    env.FLEET_RESOURCE_ROLE = 'platform-state';
    env.FLEET_ENVIRONMENT = 'production';
    env.FLEET_RESOURCE_GROUP = '0123456789abcdefabcd';
    env.OUTBOUND_PROXY = { fetch: outboundFetch };
    env.OUTBOUND_PROXY_CREDENTIAL = 'outbound-state-credential-0000000001';
    env.OUTBOUND_TENANT_ID = 'acme';
    env.OUTBOUND_ENVIRONMENT = 'production';
    env.OUTBOUND_RESOURCE_GROUP_ID = '0123456789abcdefabcd';
    env.OUTBOUND_STATE_SCRIPT_NAME =
      'acme-production-state-0123456789abcdefabcd';
    env.OUTBOUND_ACTIVATION_VERSION = '2';
    env.OUTBOUND_ACTIVATION_KIND = 'internal-dispatch';
    env.OUTBOUND_DISPATCH_KEY = 'acme:production';
    env.OUTBOUND_POLICY_ID = '0123456789abcdefabcd';

    const response = await worker.fetch(
      new Request('http://host/healthz'),
      env,
      ctx,
    );

    expect(response.status).toBe(200);
    expect(outboundFetch).not.toHaveBeenCalled();
  });

  it('rejects candidate access to trusted state egress before service use', async () => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    const outboundFetch = vi.fn(async () => new Response(null));
    env.OUTBOUND_PROXY = { fetch: outboundFetch };

    const response = await worker.fetch(
      new Request('http://host/healthz'),
      env,
      ctx,
    );

    expect(response.status).toBe(500);
    expect(outboundFetch).not.toHaveBeenCalled();
  });

  it('rejects a private dispatch key on a candidate Worker', async () => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    env.OUTBOUND_DISPATCH_KEY = 'acme:production';

    const response = await worker.fetch(
      new Request('http://host/healthz'),
      env,
      ctx,
    );

    expect(response.status).toBe(500);
  });

  it('the purge duty runs ONLY the purge duties', async () => {
    // #given
    const logs = capturedLogs();
    const worker = makeWorker();
    const { env } = makeEnv();

    // #when
    await worker.runMaintenanceDuty('purge', env, retentionContext());

    // #then
    const lines = maintenanceLines(logs.lines());
    expect(lines).toHaveLength(1);
    expect(lines[0]).toMatchObject({ purged: 0, approvalsPurged: 0 });
    expect(lines[0]).not.toHaveProperty('escalated');
  });

  it('requires the retention cursor seam in the purge duty signature', async () => {
    capturedLogs();
    const worker = makeWorker();
    const { env } = makeEnv();

    // @ts-expect-error the purge context requires advanceRetentionCursor
    const outcome = await worker.runMaintenanceDuty('purge', env, {});

    expect(outcome).toEqual({
      ok: false,
      error: 'retention purge requires advanceRetentionCursor',
    });
  });

  it('refuses the purge duty invoked with no context', async () => {
    capturedLogs();
    const worker = makeWorker();
    const { env } = makeEnv();

    // @ts-expect-error the purge duty takes a context carrying the seam
    const outcome = await worker.runMaintenanceDuty('purge', env);

    expect(outcome).toEqual({
      ok: false,
      error: 'retention purge requires advanceRetentionCursor',
    });
  });

  it.each([
    undefined,
    null,
    false,
  ])('refuses a missing or non-callable retention callback before any purge surface: %j', async (advanceRetentionCursor) => {
    const logs = capturedLogs();
    const artifactStore = vi.fn(() => ({ deleteRun: async () => 0 }));
    const extraPurgeDuties = vi.fn(async () => ({ extraDuty: 'ran' }));
    const worker = makeWorker({ artifactStore, extraPurgeDuties });
    const { env } = makeEnv();
    await seedIdleThread(env);

    const outcome = await worker.runMaintenanceDuty(
      'purge',
      {
        ...env,
        THREAD_RETENTION_DAYS: '30',
      },
      // MaintenancePurgeDutyContext requires the seam, so this branch belongs
      // to hosts the types do not reach; the cast is what one looks like.
      { advanceRetentionCursor } as unknown as MaintenancePurgeDutyContext,
    );

    // #then — a wiring fault, not a purge that failed: the invocation is
    // refused under its own config-error and no surface runs, so the idle
    // thread survives and no combined maintenance line lands.
    expect(outcome).toEqual({
      ok: false,
      error: 'retention purge requires advanceRetentionCursor',
    });
    expect(
      logs
        .errors()
        .filter((line) => line.includes('config-error'))
        .map((line) => JSON.parse(line) as Record<string, unknown>),
    ).toEqual([
      {
        type: 'config-error',
        var: 'maintenance.purge.advanceRetentionCursor',
        trigger: 'purge',
        reason: 'retention purge requires advanceRetentionCursor',
      },
    ]);
    expect(artifactStore).not.toHaveBeenCalled();
    expect(extraPurgeDuties).not.toHaveBeenCalled();
    expect(await threadIds(env)).toEqual(['acme_idle']);
    expect(maintenanceLines(logs.lines())).toEqual([]);
    expect(
      await env.DB.prepare(
        "SELECT name FROM sqlite_schema WHERE name = 'flowsafe_resource_owners'",
      ).all(),
    ).toMatchObject({ results: [] });
  });

  it.each([
    undefined,
    null,
    false,
    {},
  ])('requires a callable batch for retention without changing the optional environment contract: %j', async (batch) => {
    const logs = capturedLogs();
    const artifactStore = vi.fn(() => ({ deleteRun: async () => 0 }));
    const extraPurgeDuties = vi.fn(async () => ({ extraDuty: 'ran' }));
    const worker = makeWorker({ artifactStore, extraPurgeDuties });
    const { env } = makeEnv();
    const dbWithoutBatch: FlowsafeWorkerEnv['DB'] = {
      prepare: env.DB.prepare.bind(env.DB),
    };
    env.DB =
      batch === undefined
        ? dbWithoutBatch
        : ({ ...dbWithoutBatch, batch } as FlowsafeWorkerEnv['DB']);
    const context = retentionContext();

    const outcome = await worker.runMaintenanceDuty('purge', env, context);

    expect(outcome).toEqual({
      ok: false,
      error: expect.stringContaining('database.prepare() and batch()'),
    });
    expect(context.retentionCursor).toBeUndefined();
    expect(artifactStore).not.toHaveBeenCalled();
    expect(extraPurgeDuties).toHaveBeenCalledOnce();
    expect(maintenanceLines(logs.lines())[0]).toMatchObject({
      approvalsPurged: 0,
      extraDuty: 'ran',
    });
    expect(
      await env.DB.prepare(
        "SELECT name FROM sqlite_schema WHERE name = 'flowsafe_resource_owners'",
      ).all(),
    ).toMatchObject({ results: [] });
    expect(await worker.runMaintenanceDuty('sweep', env)).toMatchObject({
      ok: true,
    });
  });

  it('uses captured DB receivers and cursor values when the artifact factory changes their source', async () => {
    capturedLogs();
    const { env } = makeEnv();
    const realDb = env.DB;
    await realDb
      .prepare(`CREATE TABLE mastra_workflow_snapshot (
      workflow_name TEXT NOT NULL, run_id TEXT NOT NULL, resourceId TEXT,
      snapshot TEXT NOT NULL, createdAt TEXT NOT NULL, updatedAt TEXT NOT NULL,
      UNIQUE(workflow_name, run_id)
    )`)
      .run();
    const old = new Date(Date.now() - 90 * 86_400_000).toISOString();
    for (const runId of ['already-scanned', 'eligible']) {
      await realDb
        .prepare(`INSERT INTO mastra_workflow_snapshot
        VALUES ('wf', ?, NULL, ?, ?, ?)`)
        .bind(
          runId,
          JSON.stringify({
            status: 'success',
            requestContext: {
              'flowsafe.runProvenance': {
                version: 2,
                startToken: `start-${runId}`,
              },
            },
          }),
          old,
          old,
        )
        .run();
    }
    const context = retentionContext();
    const input = {
      version: 1 as const,
      tablePrefix: '',
      startIdempotencyTable: 'flowsafe_start_idempotency',
      snapshots: { afterRowId: 1, highWaterRowId: 2 },
    };
    context.retentionCursor = input;
    let batchCalls = 0;
    const batch = realDb.batch?.bind(realDb);
    if (!batch) throw new Error('SQLite fixture requires batch');
    const receiverDb: FlowsafeWorkerEnv['DB'] = {
      prepare(query) {
        expect(this).toBe(receiverDb);
        return realDb.prepare(query);
      },
      async batch(statements) {
        expect(this).toBe(receiverDb);
        batchCalls += 1;
        return batch(statements);
      },
    };
    env.DB = receiverDb;
    const artifactCalls: string[] = [];
    const worker = makeWorker({
      artifactStore: () => {
        receiverDb.prepare = (query) => {
          if (
            query.includes('mastra_workflow_snapshot') ||
            query.includes('flowsafe_resource_owners')
          ) {
            throw new Error('replacement prepare');
          }
          return realDb.prepare(query);
        };
        receiverDb.batch = async () => {
          throw new Error('replacement batch');
        };
        input.snapshots.afterRowId = 0;
        context.advanceRetentionCursor = async () => {
          throw new Error('replacement callback');
        };
        return {
          deleteRun: async (_workflowId, runId) => {
            artifactCalls.push(runId);
            return 0;
          },
        };
      },
    });

    const outcome = await worker.runMaintenanceDuty('purge', env, context);

    expect(outcome).toMatchObject({ ok: true });
    expect(batchCalls).toBeGreaterThan(0);
    expect(artifactCalls).toEqual(['eligible']);
    expect(
      await realDb.prepare('SELECT run_id FROM mastra_workflow_snapshot').all(),
    ).toMatchObject({
      results: [{ run_id: 'already-scanned' }],
    });
    expect(context.retentionCursor).toEqual({
      version: 1,
      tablePrefix: '',
      startIdempotencyTable: 'flowsafe_start_idempotency',
    });
  });

  it('contains an unprintable persistence rejection without starving sibling purges', async () => {
    const logs = capturedLogs();
    const extraPurgeDuties = vi.fn(async () => ({ extraDuty: 'ran' }));
    const worker = makeWorker({ extraPurgeDuties });
    const { env } = makeEnv();
    await seedIdleThread(env);

    const outcome = await worker.runMaintenanceDuty(
      'purge',
      {
        ...env,
        THREAD_RETENTION_DAYS: '30',
      },
      {
        advanceRetentionCursor: async () => {
          throw Object.create(null);
        },
      },
    );

    expect(outcome).toEqual({
      ok: false,
      error: expect.stringContaining('retention-purge'),
    });
    expect(extraPurgeDuties).toHaveBeenCalledOnce();
    expect(await threadIds(env)).toEqual([]);
    expect(maintenanceLines(logs.lines())[0]).toMatchObject({
      approvalsPurged: 0,
      threadsPurged: 1,
      extraDuty: 'ran',
    });
  });

  it('contains an unprintable approval rejection without starving sibling purges', async () => {
    const logs = capturedLogs();
    const extraPurgeDuties = vi.fn(async () => ({ extraDuty: 'ran' }));
    const worker = makeWorker({ extraPurgeDuties });
    const { env } = makeEnv();
    await seedIdleThread(env);
    vi.spyOn(
      approvalStoreFactoryFor(env.DB).store(),
      'purgeExpired',
    ).mockRejectedValue(Object.create(null));

    const outcome = await worker.runMaintenanceDuty(
      'purge',
      {
        ...env,
        THREAD_RETENTION_DAYS: '30',
      },
      retentionContext(),
    );

    expect(outcome).toEqual({
      ok: false,
      error: expect.stringContaining(
        'approval-retention-purge: unreadable error',
      ),
    });
    expect(extraPurgeDuties).toHaveBeenCalledOnce();
    expect(await threadIds(env)).toEqual([]);
    expect(maintenanceLines(logs.lines())[0]).toMatchObject({
      threadsPurged: 1,
      extraDuty: 'ran',
    });
  });

  it('isolates purge-duty failures: a broken snapshot purge stops neither the approval purge nor extra duties', async () => {
    // #given — DB whose snapshot-table statements THROW (not merely missing)
    const logs = capturedLogs();
    const { env } = makeEnv();
    const realDb = env.DB;
    const throwingDb = {
      batch: realDb.batch?.bind(realDb),
      prepare: (query: string) => {
        if (query.includes('mastra_workflow_snapshot')) {
          throw new Error('snapshot table wedged');
        }
        return realDb.prepare(query);
      },
    } as FlowsafeWorkerEnv['DB'];
    const worker = makeWorker({
      extraPurgeDuties: async () => ({ extraDuty: 'ran' }),
    });

    // #when
    await worker.runMaintenanceDuty(
      'purge',
      { ...env, DB: throwingDb },
      retentionContext(),
    );

    // #then — the failure is on record and the OTHER duties still folded
    // into the one combined maintenance line. The line must name the cause
    // this case injects, not only the surface: a fixture-shaped failure
    // reaches the same surface, and a bare surface check passes while the
    // isolation under test was never exercised.
    expect(
      logs
        .errors()
        .some(
          (line) =>
            line.includes('maintenance-error') &&
            line.includes('retention-purge') &&
            line.includes('snapshot table wedged'),
        ),
    ).toBe(true);
    const lines = maintenanceLines(logs.lines());
    expect(lines).toHaveLength(1);
    expect(lines[0]).toMatchObject({ approvalsPurged: 0, extraDuty: 'ran' });
    expect(lines[0]?.purged).toBeUndefined();
  });

  async function seedIdleThread(env: FlowsafeWorkerEnv): Promise<void> {
    await env.DB.prepare(
      'CREATE TABLE mastra_threads (id TEXT PRIMARY KEY, updatedAt TEXT NOT NULL)',
    ).run();
    await env.DB.prepare(
      'CREATE TABLE mastra_messages (id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, createdAt TEXT NOT NULL)',
    ).run();
    const idleSince = new Date(Date.now() - 90 * 86_400_000).toISOString();
    await env.DB.prepare(
      'INSERT INTO mastra_threads (id, updatedAt) VALUES (?, ?)',
    )
      .bind('acme_idle', idleSince)
      .run();
    await env.DB.prepare(
      'INSERT INTO mastra_messages (id, thread_id, createdAt) VALUES (?, ?, ?)',
    )
      .bind('m1', 'acme_idle', idleSince)
      .run();
  }

  async function threadIds(env: FlowsafeWorkerEnv): Promise<string[]> {
    const { results } = await env.DB.prepare(
      'SELECT id FROM mastra_threads ORDER BY id',
    ).all<{ id: string }>();
    return results.map((row) => row.id);
  }

  it('leaves the thread TTL UNWIRED by default: no THREAD_RETENTION_DAYS, no duty', async () => {
    // #given — the opt-in posture. A hidden default would start deleting agent
    // memory the day a host enabled agents, so its absence must be inert.
    const logs = capturedLogs();
    const worker = makeWorker();
    const { env } = makeEnv();
    await seedIdleThread(env);

    // #when
    await worker.runMaintenanceDuty('purge', env, retentionContext());

    // #then — the duty never ran: nothing in the log, nothing deleted
    const lines = maintenanceLines(logs.lines());
    expect(lines[0]).not.toHaveProperty('threadsPurged');
    expect(logs.errors()).toEqual([]);
  });

  it('THREAD_RETENTION_DAYS wires the thread purge into the purge alarm, folded into the ONE maintenance line', async () => {
    // #given — an agent-memory thread idle for 90 days under a 30-day TTL
    const logs = capturedLogs();
    const worker = makeWorker();
    const { env } = makeEnv();
    await seedIdleThread(env);

    // #when
    await worker.runMaintenanceDuty(
      'purge',
      {
        ...env,
        THREAD_RETENTION_DAYS: '30',
      },
      retentionContext(),
    );

    // #then — reaped WITH its messages, reported in the combined line
    const lines = maintenanceLines(logs.lines());
    expect(lines).toHaveLength(1);
    expect(lines[0]).toMatchObject({
      threadsPurged: 1,
      threadMessagesPurged: 1,
      approvalsPurged: 0,
    });
  });

  async function seedOldCompletedTask(env: FlowsafeWorkerEnv): Promise<void> {
    await env.DB.prepare(
      `CREATE TABLE mastra_background_tasks (
        id TEXT PRIMARY KEY, run_id TEXT NOT NULL, status TEXT NOT NULL,
        completedAt TEXT, createdAt TEXT NOT NULL)`,
    ).run();
    const old = new Date(Date.now() - 2 * 3_600_000).toISOString();
    await env.DB.prepare(
      'INSERT INTO mastra_background_tasks (id, run_id, status, completedAt, createdAt) VALUES (?, ?, ?, ?, ?)',
    )
      .bind('bg1', 'acme_r1', 'completed', old, old)
      .run();
  }

  it('leaves the background-task TTL UNWIRED by default: no config.backgroundTasks, no duty', async () => {
    // #given — the opt-in posture; background tasks are unconfigured
    const logs = capturedLogs();
    const worker = makeWorker();
    const { env } = makeEnv();
    await seedOldCompletedTask(env);

    // #when
    await worker.runMaintenanceDuty('purge', env, retentionContext());

    // #then — the duty never ran when the feature was absent
    const lines = maintenanceLines(logs.lines());
    expect(lines[0]).not.toHaveProperty('backgroundTasksCompletedPurged');
    expect(logs.errors()).toEqual([]);
  });

  it('config.backgroundTasks wires the background-task TTL cleanup into the purge alarm, folded into the ONE line', async () => {
    // #given — a completed task 2h old under the default 1h completed TTL
    const logs = capturedLogs();
    const worker = makeWorker({ backgroundTasks: {} });
    const { env } = makeEnv();
    await seedOldCompletedTask(env);

    // #when
    await worker.runMaintenanceDuty('purge', env, retentionContext());

    // #then — reaped, reported in the combined maintenance line
    const lines = maintenanceLines(logs.lines());
    expect(lines).toHaveLength(1);
    expect(lines[0]).toMatchObject({
      backgroundTasksCompletedPurged: 1,
      backgroundTasksFailedPurged: 0,
      approvalsPurged: 0,
    });
  });

  it('the SWEEP duty never runs the background-task purge', async () => {
    // #given
    const logs = capturedLogs();
    const worker = makeWorker({ backgroundTasks: {} });
    const { env } = makeEnv();
    await seedOldCompletedTask(env);

    // #when
    await worker.runMaintenanceDuty('sweep', env);

    // #then — a CPU-limit kill is uncatchable, so the sweep carries no purge work
    const lines = maintenanceLines(logs.lines());
    expect(lines[0]).not.toHaveProperty('backgroundTasksCompletedPurged');
    expect(
      await env.DB.prepare('SELECT id FROM mastra_background_tasks').all(),
    ).toBeDefined();
  });

  it('the SWEEP duty never runs the thread purge', async () => {
    // #given
    const logs = capturedLogs();
    const worker = makeWorker();
    const { env } = makeEnv();
    await seedIdleThread(env);

    // #when
    await worker.runMaintenanceDuty('sweep', {
      ...env,
      THREAD_RETENTION_DAYS: '30',
    });

    // #then — a CPU-limit kill is uncatchable, so the sweep must not carry
    // purge work; the idle thread waits for the purge alarm
    const lines = maintenanceLines(logs.lines());
    expect(lines).toHaveLength(1);
    expect(lines[0]).not.toHaveProperty('threadsPurged');
  });

  it('isolates a THROWING thread purge: neither the snapshot purge, the approval purge, nor extra duties are starved', async () => {
    const logs = capturedLogs();
    const { env } = makeEnv();
    const realDb = env.DB;
    const throwingDb = {
      batch: realDb.batch?.bind(realDb),
      prepare: (query: string) => {
        if (query.includes('mastra_threads')) {
          throw new Error('threads table wedged');
        }
        return realDb.prepare(query);
      },
    } as FlowsafeWorkerEnv['DB'];
    const worker = makeWorker({
      extraPurgeDuties: async () => ({ extraDuty: 'ran' }),
    });

    // #when
    await worker.runMaintenanceDuty(
      'purge',
      {
        ...env,
        DB: throwingDb,
        THREAD_RETENTION_DAYS: '30',
      },
      retentionContext(),
    );

    // #then — its own error surface, and every sibling duty still folded into
    // the one combined line
    expect(
      logs
        .errors()
        .some(
          (line) =>
            line.includes('maintenance-error') &&
            line.includes('thread-retention-purge') &&
            line.includes('threads table wedged'),
        ),
    ).toBe(true);
    const lines = maintenanceLines(logs.lines());
    expect(lines).toHaveLength(1);
    expect(lines[0]).toMatchObject({
      purged: 0,
      approvalsPurged: 0,
      extraDuty: 'ran',
    });
    expect(lines[0]?.threadsPurged).toBeUndefined();
  });

  it('a wedged SNAPSHOT purge does not starve the thread purge (the sibling direction)', async () => {
    // #given
    const logs = capturedLogs();
    const { env } = makeEnv();
    await seedIdleThread(env);
    const realDb = env.DB;
    const throwingDb = {
      batch: realDb.batch?.bind(realDb),
      prepare: (query: string) => {
        if (query.includes('mastra_workflow_snapshot')) {
          throw new Error('snapshot table wedged');
        }
        return realDb.prepare(query);
      },
    } as FlowsafeWorkerEnv['DB'];
    const worker = makeWorker();

    // #when
    await worker.runMaintenanceDuty(
      'purge',
      {
        ...env,
        DB: throwingDb,
        THREAD_RETENTION_DAYS: '30',
      },
      retentionContext(),
    );

    // #then — the thread TTL ran anyway
    const lines = maintenanceLines(logs.lines());
    expect(lines[0]).toMatchObject({ threadsPurged: 1 });
  });

  it('SKIPS the duty on an EMPTY THREAD_RETENTION_DAYS rather than inventing a default', async () => {
    // #given — `''` is what an unset CI/CD variable interpolates to and what a
    // blank wrangler vars entry produces, and numberVar reads it as unset. A
    // `!== undefined` gate would admit it, silently resolve the fallback, and
    // start irreversibly deleting conversations nobody asked to expire.
    const logs = capturedLogs();
    const worker = makeWorker();
    const { env } = makeEnv();
    await seedIdleThread(env);

    // #when
    await worker.runMaintenanceDuty(
      'purge',
      {
        ...env,
        THREAD_RETENTION_DAYS: '',
      },
      retentionContext(),
    );

    // #then — inert, exactly as if unset
    expect(maintenanceLines(logs.lines())[0]).not.toHaveProperty(
      'threadsPurged',
    );
    expect(await threadIds(env)).toEqual(['acme_idle']);
  });

  it('SKIPS the duty on a typo’d THREAD_RETENTION_DAYS, logging the tripwire', async () => {
    // #given — the polarity that separates this var from RUN_RETENTION_DAYS:
    // there, falling back keeps a duty running that runs regardless; here it
    // would INVENT an irreversible delete at a threshold the operator never
    // named. Never expiring is recoverable; deleting an organization's conversations
    // because a var was mistyped is not.
    const logs = capturedLogs();
    const worker = makeWorker();
    const { env } = makeEnv();
    await seedIdleThread(env);

    // #when
    await worker.runMaintenanceDuty(
      'purge',
      {
        ...env,
        THREAD_RETENTION_DAYS: '-5',
      },
      retentionContext(),
    );

    // #then — the operator's tripwire fires and NOTHING was deleted
    expect(
      logs
        .errors()
        .some(
          (line) =>
            line.includes('config-error') &&
            line.includes('THREAD_RETENTION_DAYS'),
        ),
    ).toBe(true);
    expect(maintenanceLines(logs.lines())[0]).not.toHaveProperty(
      'threadsPurged',
    );
    expect(await threadIds(env)).toEqual(['acme_idle']);
  });

  it('isolates a THROWING extraPurgeDuties behind its own maintenance-error', async () => {
    // #given
    const logs = capturedLogs();
    const worker = makeWorker({
      extraPurgeDuties: async () => {
        throw new Error('reaper wedged');
      },
    });
    const { env } = makeEnv();

    // #when
    const outcome = await worker.runMaintenanceDuty(
      'purge',
      env,
      retentionContext(),
    );

    // #then — belt containment: the combined line still lands
    expect(
      logs
        .errors()
        .some(
          (line) =>
            line.includes('maintenance-error') &&
            line.includes('extra-purge-duties') &&
            line.includes('reaper wedged'),
        ),
    ).toBe(true);
    expect(maintenanceLines(logs.lines())).toHaveLength(1);
    expect(outcome).toEqual({
      ok: false,
      error: expect.stringContaining('reaper wedged'),
    });
  });

  it('threads config.notify into the sweep (escalations reach the transport)', async () => {
    // #given — an overdue open approval seeded straight into the store
    const logs = capturedLogs();
    const { env } = makeEnv();
    const store = approvalStoreFactoryFor(env.DB).store();
    const past = new Date(Date.now() - 60_000).toISOString();
    const record: ApprovalRecord = {
      id: 'apr-overdue',
      workflowId: 'wf',
      runId: 'acme_r1',
      title: 'overdue request',
      connectors: [],
      priority: 'normal',
      status: 'pending',
      createdAt: past,
      updatedAt: past,
      slaDeadlineAt: past,
    };
    await store.create(record);
    const notified: ApprovalNotificationEvent[] = [];
    const worker = makeWorker({
      notify: () => (event) => void notified.push(event),
    });

    // #when
    await worker.runMaintenanceDuty('sweep', env);

    // #then
    expect(notified).toEqual([
      {
        type: 'escalated',
        record: expect.objectContaining({
          id: 'apr-overdue',
          status: 'escalated',
        }),
      },
    ]);
    expect(logs.lines().length).toBeGreaterThan(0);
  });
});

describe('createFlowsafeWorker storage table prefix', () => {
  const PREFIX = 'tenant_';
  const OLD_ISO = new Date(Date.now() - 90 * 86_400_000).toISOString();

  async function seedMaintenanceDomains(
    env: FlowsafeWorkerEnv,
    prefix: string,
    suffix: string,
  ): Promise<void> {
    await env.DB.prepare(
      `CREATE TABLE ${prefix}mastra_workflow_snapshot (
        workflow_name TEXT NOT NULL,
        run_id TEXT NOT NULL,
        resourceId TEXT,
        snapshot TEXT NOT NULL,
        createdAt TEXT NOT NULL,
        updatedAt TEXT NOT NULL,
        UNIQUE(workflow_name, run_id)
      )`,
    ).run();
    await env.DB.prepare(
      `INSERT INTO ${prefix}mastra_workflow_snapshot
       (workflow_name, run_id, resourceId, snapshot, createdAt, updatedAt)
       VALUES (?, ?, NULL, ?, ?, ?)`,
    )
      .bind(
        'wf',
        `run-${suffix}`,
        JSON.stringify({ status: 'success' }),
        OLD_ISO,
        OLD_ISO,
      )
      .run();
    await env.DB.prepare(
      `CREATE TABLE ${prefix}mastra_threads (
        id TEXT PRIMARY KEY,
        updatedAt TEXT NOT NULL
      )`,
    ).run();
    await env.DB.prepare(
      `CREATE TABLE ${prefix}mastra_messages (
        id TEXT PRIMARY KEY,
        thread_id TEXT NOT NULL,
        createdAt TEXT NOT NULL
      )`,
    ).run();
    await env.DB.prepare(
      `INSERT INTO ${prefix}mastra_threads (id, updatedAt) VALUES (?, ?)`,
    )
      .bind(`thread-${suffix}`, OLD_ISO)
      .run();
    await env.DB.prepare(
      `INSERT INTO ${prefix}mastra_messages (id, thread_id, createdAt)
       VALUES (?, ?, ?)`,
    )
      .bind(`message-${suffix}`, `thread-${suffix}`, OLD_ISO)
      .run();
    await env.DB.prepare(
      `CREATE TABLE ${prefix}mastra_background_tasks (
        id TEXT PRIMARY KEY,
        run_id TEXT NOT NULL,
        status TEXT NOT NULL,
        completedAt TEXT,
        createdAt TEXT NOT NULL
      )`,
    ).run();
    await env.DB.prepare(
      `INSERT INTO ${prefix}mastra_background_tasks
       (id, run_id, status, completedAt, createdAt)
       VALUES (?, ?, 'completed', ?, ?)`,
    )
      .bind(`task-${suffix}`, `task-run-${suffix}`, OLD_ISO, OLD_ISO)
      .run();
    await env.DB.prepare(
      `CREATE TABLE ${prefix}mastra_notifications (
        id TEXT PRIMARY KEY,
        status TEXT NOT NULL,
        updatedAt TEXT NOT NULL
      )`,
    ).run();
    await env.DB.prepare(
      `INSERT INTO ${prefix}mastra_notifications (id, status, updatedAt)
       VALUES (?, 'delivered', ?)`,
    )
      .bind(`notification-${suffix}`, OLD_ISO)
      .run();
    await env.DB.prepare(
      `CREATE TABLE ${prefix}mastra_thread_state (
        id TEXT PRIMARY KEY,
        updatedAt TEXT NOT NULL
      )`,
    ).run();
    await env.DB.prepare(
      `INSERT INTO ${prefix}mastra_thread_state (id, updatedAt) VALUES (?, ?)`,
    )
      .bind(`state-${suffix}`, OLD_ISO)
      .run();
    await env.DB.prepare(
      `CREATE TABLE ${prefix}mastra_schedule_triggers (
        id TEXT PRIMARY KEY,
        actualFireAt INTEGER NOT NULL,
        outcome TEXT NOT NULL
      )`,
    ).run();
    await env.DB.prepare(
      `INSERT INTO ${prefix}mastra_schedule_triggers
       (id, actualFireAt, outcome) VALUES (?, ?, 'success')`,
    )
      .bind(`trigger-${suffix}`, Date.now() - 90 * 86_400_000)
      .run();
  }

  async function ids(
    env: FlowsafeWorkerEnv,
    table: string,
    idColumn = 'id',
  ): Promise<string[]> {
    const { results } = await env.DB.prepare(
      `SELECT ${idColumn} AS id FROM ${table} ORDER BY ${idColumn}`,
    ).all<{ id: string }>();
    return results.map((row) => row.id);
  }

  async function runEveryPurge(
    env: FlowsafeWorkerEnv,
    storageTablePrefix?: string,
  ): Promise<void> {
    const worker = makeWorker({
      storageTablePrefix,
      backgroundTasks: {},
    });
    await worker.runMaintenanceDuty(
      'purge',
      {
        ...env,
        THREAD_RETENTION_DAYS: '30',
        NOTIFICATION_RETENTION_DAYS: '30',
        THREAD_STATE_RETENTION_DAYS: '30',
        SCHEDULE_TRIGGER_RETENTION_DAYS: '30',
      },
      retentionContext(),
    );
  }

  async function expectDomains(
    env: FlowsafeWorkerEnv,
    prefix: string,
    suffix: string,
  ): Promise<void> {
    expect(
      await ids(env, `${prefix}mastra_workflow_snapshot`, 'run_id'),
    ).toEqual([`run-${suffix}`]);
    expect(await ids(env, `${prefix}mastra_threads`)).toEqual([
      `thread-${suffix}`,
    ]);
    expect(await ids(env, `${prefix}mastra_messages`)).toEqual([
      `message-${suffix}`,
    ]);
    expect(await ids(env, `${prefix}mastra_background_tasks`)).toEqual([
      `task-${suffix}`,
    ]);
    expect(await ids(env, `${prefix}mastra_notifications`)).toEqual([
      `notification-${suffix}`,
    ]);
    expect(await ids(env, `${prefix}mastra_thread_state`)).toEqual([
      `state-${suffix}`,
    ]);
    expect(await ids(env, `${prefix}mastra_schedule_triggers`)).toEqual([
      `trigger-${suffix}`,
    ]);
  }

  async function expectDomainsEmpty(
    env: FlowsafeWorkerEnv,
    prefix: string,
  ): Promise<void> {
    expect(
      await ids(env, `${prefix}mastra_workflow_snapshot`, 'run_id'),
    ).toEqual([]);
    expect(await ids(env, `${prefix}mastra_threads`)).toEqual([]);
    expect(await ids(env, `${prefix}mastra_messages`)).toEqual([]);
    expect(await ids(env, `${prefix}mastra_background_tasks`)).toEqual([]);
    expect(await ids(env, `${prefix}mastra_notifications`)).toEqual([]);
    expect(await ids(env, `${prefix}mastra_thread_state`)).toEqual([]);
    expect(await ids(env, `${prefix}mastra_schedule_triggers`)).toEqual([]);
  }

  it('targets all six prefix-aware maintenance domains and leaves unprefixed twins untouched', async () => {
    capturedLogs();
    const { env } = makeEnv();
    await seedMaintenanceDomains(env, '', 'plain');
    await seedMaintenanceDomains(env, PREFIX, 'prefixed');

    await runEveryPurge(env, PREFIX);

    await expectDomains(env, '', 'plain');
    await expectDomainsEmpty(env, PREFIX);
  });

  it('keeps the existing unprefixed behavior by default', async () => {
    capturedLogs();
    const { env } = makeEnv();
    await seedMaintenanceDomains(env, '', 'plain');
    await seedMaintenanceDomains(env, PREFIX, 'prefixed');

    await runEveryPurge(env);

    await expectDomainsEmpty(env, '');
    await expectDomains(env, PREFIX, 'prefixed');
  });
});

describe('createFlowsafeWorker injected tick duties', () => {
  it('the tick duty runs only the schedule tick', async () => {
    // #given a worker with a tick interval + a scheduleTick builder
    const logs = capturedLogs();
    const tickFn = vi.fn(async () => ({
      due: 1,
      fired: 1,
      skipped: 0,
      failed: 0,
      lost: 0,
    }));
    const worker = makeWorker({
      maintenance: {
        sweepIntervalMs: 15 * 60 * 1_000,
        purgeIntervalMs: 60 * 60 * 1_000,
        tickIntervalMs: 2 * 60 * 1_000,
      },
      scheduleTick: () => tickFn,
    });
    const { env } = makeEnv();

    const outcome = await worker.runMaintenanceDuty('tick', env);

    // #then the tick ran once, logged its own line, and NO maintenance ran
    expect(tickFn).toHaveBeenCalledTimes(1);
    const tickLines = linesOfType(logs.lines(), 'schedule-tick');
    expect(tickLines).toHaveLength(1);
    expect(tickLines[0]?.result).toMatchObject({ fired: 1 });
    expect(logs.lines().some((l) => l.includes('"type":"maintenance"'))).toBe(
      false,
    );
    expect(outcome).toEqual({ ok: true, value: undefined });
  });

  it('a tick duty with NO scheduleTick builder logs a config-error, runs nothing else', async () => {
    const logs = capturedLogs();
    const worker = makeWorker();
    const { env } = makeEnv();

    const outcome = await worker.runMaintenanceDuty('tick', env);

    // #then a config-error naming the tick duty; no other maintenance runs
    expect(logs.errors().some((l) => l.includes('config-error'))).toBe(true);
    expect(logs.lines().some((l) => l.includes('"type":"maintenance"'))).toBe(
      false,
    );
    expect(outcome).toEqual({
      ok: false,
      error: expect.stringContaining('no scheduleTick builder'),
    });
  });

  it('a throwing tick is CONTAINED (schedule-tick-error), never an unhandled rejection', async () => {
    // #given a tick that throws
    const logs = capturedLogs();
    const worker = makeWorker({
      maintenance: {
        sweepIntervalMs: 15 * 60 * 1_000,
        purgeIntervalMs: 60 * 60 * 1_000,
        tickIntervalMs: 2 * 60 * 1_000,
      },
      scheduleTick: () => async () => {
        throw new Error('D1 down');
      },
    });
    const { env } = makeEnv();

    // #when
    const outcome = await worker.runMaintenanceDuty('tick', env);

    // #then the error was contained + logged
    expect(
      logs
        .errors()
        .some(
          (l) => l.includes('schedule-tick-error') && l.includes('D1 down'),
        ),
    ).toBe(true);
    expect(outcome).toEqual({
      ok: false,
      error: expect.stringContaining('D1 down'),
    });
  });

  it('the purge duty never invokes a configured schedule tick', async () => {
    const logs = capturedLogs();
    const tickFn = vi.fn();
    const worker = makeWorker({
      maintenance: {
        sweepIntervalMs: 15 * 60 * 1_000,
        purgeIntervalMs: 60 * 60 * 1_000,
        tickIntervalMs: 2 * 60 * 1_000,
      },
      scheduleTick: () => tickFn,
    });
    const { env } = makeEnv();

    // #when the purge duty runs while the tick builder is present
    await worker.runMaintenanceDuty('purge', env, retentionContext());

    // #then the tick was never invoked; the purge ran as before
    expect(tickFn).not.toHaveBeenCalled();
    expect(logs.lines().some((l) => l.includes('"type":"maintenance"'))).toBe(
      true,
    );
  });

  it.each([
    [
      'succeeds',
      async () => ({ due: 1, delivered: 1, failed: 0 }),
      { ok: true, value: undefined },
      'lines',
      'notification-dispatch',
    ],
    [
      'throws',
      async () => {
        throw new Error('inbox down');
      },
      { ok: false, error: expect.stringContaining('inbox down') },
      'errors',
      'notification-dispatch-error',
    ],
  ] as const)('the notification duty runs only the notification tick and logs its own line when it %s', async (_when, notificationFn, outcome, channel, logType) => {
    // #given a worker with both a schedule tick and a notification tick
    const logs = capturedLogs();
    const scheduleFn = vi.fn();
    const worker = makeWorker({
      maintenance: {
        sweepIntervalMs: 15 * 60 * 1_000,
        purgeIntervalMs: 60 * 60 * 1_000,
        tickIntervalMs: 2 * 60 * 1_000,
        notificationIntervalMs: 60 * 1_000,
      },
      scheduleTick: () => scheduleFn,
      notificationTick: () => notificationFn,
    });
    const { env } = makeEnv();

    // #when the notification duty runs
    const result = await worker.runMaintenanceDuty('notification', env);

    // #then only the notification tick ran, under its own log type
    expect(result).toEqual(outcome);
    expect(scheduleFn).not.toHaveBeenCalled();
    expect(linesOfType(logs[channel](), logType)).toHaveLength(1);
  });
});

describe('createFlowsafeWorker approval decisions under the execution fence', () => {
  // The store's create() takes a complete record. Requested by someone OTHER
  // than the decider, so separation of duties is never what refuses a decide
  // in these tests. `stepPath` makes it suspension-bound, i.e. a record whose
  // decision genuinely drives a resume.
  function pendingRecord(runId: string): ApprovalRecord {
    const now = new Date('2026-08-01T00:00:00.000Z').toISOString();
    return {
      id: `approval-${runId}`,
      workflowId: 'demo-approval',
      runId,
      stepPath: ['approval'],
      title: 'publish launch post',
      connectors: [],
      priority: 'normal',
      status: 'pending',
      requestedBy: 'opal',
      requestedByKind: 'human',
      createdAt: now,
      updatedAt: now,
    };
  }

  it('refuses a decide with 503 and commits NOTHING while migration-locked', async () => {
    // #given — a worker composed exactly as a published host composes it, and a
    // pending approval requested by someone OTHER than the decider (so
    // separation of duties is not what refuses this).
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    const store = approvalStoreFactoryFor(env.DB).store();
    const { record } = await store.create(pendingRecord('acme_run-fenced'));

    // #and — the control plane locks the deployment through its own route,
    // rather than by reaching for a store this test built. What that pins is
    // AGREEMENT over the one D1 binding: the route's write and the read
    // decide() makes land on the same database, so a worker that fenced its
    // approval path against some other fence would fail here. It does not pin
    // store IDENTITY — two stores over one binding would agree too — and the
    // WeakMap that makes them one instance is pinned separately below.
    env.MAINTENANCE_ADMIN_SECRET = 'maintenance-admin-secret-0000000001';
    const locked = await worker.fetch(
      new Request('http://host/admin/execution-fence', {
        method: 'POST',
        headers: {
          authorization: `Bearer ${env.MAINTENANCE_ADMIN_SECRET}`,
          'content-type': 'application/json',
        },
        body: JSON.stringify({ expected: 'open', next: 'migration-locked' }),
      }),
      env,
      ctx,
    );
    expect(locked.status).toBe(200);

    // #when
    const response = await worker.fetch(
      authed(`http://host/api/approvals/${record.id}/decide`, {
        method: 'POST',
        body: JSON.stringify({ decision: 'approve' }),
      }),
      env,
      ctx,
    );

    // #then — the taxonomy's retryable refusal, not a 500 and not a silent
    // success. This is the case that made #assertDecidable dead code: the
    // composer built the service without a fence, so every published host
    // decided straight through a migration lock.
    expect(response.status).toBe(503);
    expect(await response.json()).toMatchObject({
      reason: { code: 'EXECUTION_FENCED', state: 'migration-locked' },
    });

    // #then — and NOTHING committed. decide() writes the decision and only
    // then resumes, so a gate any later than the pre-commit check would leave
    // this record durably 'approved' with a resume that 503s behind it, and
    // the deployment taking over would inherit a decision with nothing behind
    // it.
    const stored = await store.get(record.id);
    expect(stored).toMatchObject({ status: 'pending' });
    expect(stored).not.toHaveProperty('decidedBy');
    expect(stored).not.toHaveProperty('decision');
    expect(stored).not.toHaveProperty('decidedAt');
    // The whole row is byte-identical to the one that was seeded: not even
    // updatedAt moved, so no audit trail and no reviewer notification fired
    // either — decide() never reached its transition.
    expect(stored).toEqual(record);
  });

  it('lets the approval lifecycle observe the NEXT read after each admin move', async () => {
    // #given — the store-sharing invariant, in the only form that is observable
    // from outside: the admin route and the approval service must consult one
    // fence, per request, in both directions. A service that cached its reading
    // at composition time, or that was handed a different store, passes the
    // lock-then-refuse case above and fails here — it would keep refusing after
    // the operator reopened, stranding every decision on the deployment the
    // migration just finished with.
    const worker = makeWorker({
      buildResumeRun: () => async () => successSummary('acme_run-reopened'),
    });
    const { env, ctx } = makeEnv();
    const store = approvalStoreFactoryFor(env.DB).store();
    const { record } = await store.create(pendingRecord('acme_run-reopened'));
    env.MAINTENANCE_ADMIN_SECRET = 'maintenance-admin-secret-0000000001';
    const move = (body: unknown) =>
      worker.fetch(
        new Request('http://host/admin/execution-fence', {
          method: 'POST',
          headers: {
            authorization: `Bearer ${env.MAINTENANCE_ADMIN_SECRET}`,
            'content-type': 'application/json',
          },
          body: JSON.stringify(body),
        }),
        env,
        ctx,
      );
    const decide = () =>
      worker.fetch(
        authed(`http://host/api/approvals/${record.id}/decide`, {
          method: 'POST',
          body: JSON.stringify({ decision: 'approve' }),
        }),
        env,
        ctx,
      );

    // #when / #then — locked, and the very next decide sees it.
    expect(
      (await move({ expected: 'open', next: 'migration-locked' })).status,
    ).toBe(200);
    expect((await decide()).status).toBe(503);

    // #when / #then — reopened, and the very next decide sees THAT.
    expect(
      (await move({ expected: 'migration-locked', next: 'open' })).status,
    ).toBe(200);
    expect((await decide()).status).toBe(200);
    await expect(store.get(record.id)).resolves.toMatchObject({
      status: 'approved',
    });
  });

  it('still decides while draining', async () => {
    // #given — a drain finishes outstanding work, and a suspended run is
    // waiting for exactly this decision.
    const worker = makeWorker({
      buildResumeRun: () => async () => successSummary('acme_run-draining'),
    });
    const { env, ctx } = makeEnv();
    const store = approvalStoreFactoryFor(env.DB).store();
    const { record } = await store.create(pendingRecord('acme_run-draining'));
    env.MAINTENANCE_ADMIN_SECRET = 'maintenance-admin-secret-0000000001';
    await worker.fetch(
      new Request('http://host/admin/execution-fence', {
        method: 'POST',
        headers: {
          authorization: `Bearer ${env.MAINTENANCE_ADMIN_SECRET}`,
          'content-type': 'application/json',
        },
        body: JSON.stringify({ expected: 'open', next: 'draining' }),
      }),
      env,
      ctx,
    );

    // #when / #then
    const response = await worker.fetch(
      authed(`http://host/api/approvals/${record.id}/decide`, {
        method: 'POST',
        body: JSON.stringify({ decision: 'approve' }),
      }),
      env,
      ctx,
    );
    expect(response.status).toBe(200);
    await expect(store.get(record.id)).resolves.toMatchObject({
      status: 'approved',
    });
  });
});

describe('createFlowsafeWorker execution-fence administration', () => {
  const ADMIN_SECRET = 'maintenance-admin-secret-0000000001';

  function fenceRequest(init: {
    method: 'GET' | 'POST';
    body?: unknown;
    token?: string | null;
  }): Request {
    const token = init.token === undefined ? ADMIN_SECRET : init.token;
    return new Request('http://host/admin/execution-fence', {
      method: init.method,
      headers: {
        ...(token === null ? {} : { authorization: `Bearer ${token}` }),
        ...(init.body === undefined
          ? {}
          : { 'content-type': 'application/json' }),
      },
      ...(init.body === undefined ? {} : { body: JSON.stringify(init.body) }),
    });
  }

  it('keeps complete proof identity out of admin success and conflict payloads', async () => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    env.MAINTENANCE_ADMIN_SECRET = ADMIN_SECRET;
    const command = {
      expected: 'open',
      next: 'proof-only',
      proofKey: 'key',
      expectedMutationEpoch: 0,
      expectedRevision: 0,
    };
    expect(
      (
        await worker.fetch(
          fenceRequest({ method: 'POST', body: command }),
          env,
          ctx,
        )
      ).status,
    ).toBe(200);
    await env.DB.prepare(
      "UPDATE flowsafe_execution_fence SET proof_run_id = 'run', proof_table_prefix = 'tenant_', proof_workflow_id = 'workflow', proof_start_token = 'private-generation'",
    ).run();
    const before = (
      await env.DB.prepare('SELECT * FROM flowsafe_execution_fence').all()
    ).results;
    const expected = {
      state: 'proof-only',
      mutationEpoch: 0,
      requireMutationEpoch: false,
      transitionRevision: 1,
      proofKey: 'key',
      proofRunId: 'run',
    };
    for (const request of [
      fenceRequest({ method: 'GET' }),
      fenceRequest({ method: 'POST', body: command }),
    ]) {
      const response = await worker.fetch(request, env, ctx);
      expect(response.status).toBe(200);
      expect(await response.json()).toEqual(expected);
    }
    expect(
      (await env.DB.prepare('SELECT * FROM flowsafe_execution_fence').all())
        .results,
    ).toEqual(before);
    const conflict = await worker.fetch(
      fenceRequest({
        method: 'POST',
        body: { ...command, expectedRevision: 2 },
      }),
      env,
      ctx,
    );
    expect(conflict.status).toBe(409);
    expect(await conflict.json()).toEqual({
      error: 'execution fence transition conflicts with the current reading',
      reason: {
        code: 'FENCE_CAS_CONFLICT',
        ...expected,
        conflict: 'expectation-mismatch',
      },
    });
    const reset = await worker.fetch(
      fenceRequest({
        method: 'POST',
        body: {
          expected: 'proof-only',
          next: 'proof-only',
          proofKey: 'key',
          expectedMutationEpoch: 0,
          expectedRevision: 1,
          proofExecution: { startToken: 'forged' },
        },
      }),
      env,
      ctx,
    );
    expect(reset.status).toBe(200);
    expect(await reset.json()).toEqual({
      state: 'proof-only',
      mutationEpoch: 0,
      requireMutationEpoch: false,
      transitionRevision: 2,
      proofKey: 'key',
    });
    expect(
      (
        await env.DB.prepare(
          'SELECT proof_run_id, proof_table_prefix, proof_workflow_id, proof_start_token FROM flowsafe_execution_fence',
        ).all()
      ).results,
    ).toEqual([
      {
        proof_run_id: null,
        proof_table_prefix: null,
        proof_workflow_id: null,
        proof_start_token: null,
      },
    ]);
  });

  it('returns versioned readings for both admin methods', async () => {
    // #given
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    env.MAINTENANCE_ADMIN_SECRET = ADMIN_SECRET;

    // #then — a 0.19-era database reads as open with no row at all.
    const initial = await worker.fetch(
      fenceRequest({ method: 'GET' }),
      env,
      ctx,
    );
    expect(initial.status).toBe(200);
    expect(await initial.json()).toEqual({
      state: 'open',
      mutationEpoch: 0,
      requireMutationEpoch: false,
      transitionRevision: 0,
    });

    // #when — the control plane drains, then locks.
    const drained = await worker.fetch(
      fenceRequest({
        method: 'POST',
        body: { expected: 'open', next: 'draining' },
      }),
      env,
      ctx,
    );
    expect(drained.status).toBe(200);
    expect(await drained.json()).toEqual({
      state: 'draining',
      mutationEpoch: 0,
      requireMutationEpoch: false,
      transitionRevision: 1,
    });

    // #then — a STALE expectation is a 409 carrying the current state, so the
    // loser of a control-plane race can re-plan without a second round trip.
    const stale = await worker.fetch(
      fenceRequest({
        method: 'POST',
        body: { expected: 'open', next: 'migration-locked' },
      }),
      env,
      ctx,
    );
    expect(stale.status).toBe(409);
    expect(await stale.json()).toMatchObject({
      reason: { code: 'FENCE_CAS_CONFLICT', state: 'draining' },
    });

    // #then — entering proof-only names its key, and the read reports it.
    await worker.fetch(
      fenceRequest({
        method: 'POST',
        body: { expected: 'draining', next: 'migration-locked' },
      }),
      env,
      ctx,
    );
    const proof = await worker.fetch(
      fenceRequest({
        method: 'POST',
        body: {
          expected: 'migration-locked',
          next: 'proof-only',
          proofKey: 'proof-1',
        },
      }),
      env,
      ctx,
    );
    expect(proof.status).toBe(200);
    const observed = await worker.fetch(
      fenceRequest({ method: 'GET' }),
      env,
      ctx,
    );
    expect(await observed.json()).toEqual({
      state: 'proof-only',
      proofKey: 'proof-1',
      mutationEpoch: 0,
      requireMutationEpoch: false,
      transitionRevision: 3,
    });
  });

  it('requires versioned expectations after activation', async () => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    env.MAINTENANCE_ADMIN_SECRET = ADMIN_SECRET;
    const command = {
      expected: 'open',
      next: 'draining',
      expectedMutationEpoch: 0,
      expectedRevision: 0,
      advanceMutationEpoch: true,
    };
    const active = {
      state: 'draining',
      mutationEpoch: 1,
      requireMutationEpoch: true,
      transitionRevision: 1,
    };
    const activated = await worker.fetch(
      fenceRequest({ method: 'POST', body: command }),
      env,
      ctx,
    );
    expect(activated.status).toBe(200);
    expect(await activated.json()).toEqual(active);
    for (const [body, conflict] of [
      [
        { expected: 'draining', next: 'open' },
        'versioned-expectation-required',
      ],
      [{ ...command, next: 'open' }, 'expectation-mismatch'],
    ]) {
      const response = await worker.fetch(
        fenceRequest({ method: 'POST', body }),
        env,
        ctx,
      );
      expect(response.status).toBe(409);
      expect(await response.json()).toEqual({
        error: 'execution fence transition conflicts with the current reading',
        reason: { code: 'FENCE_CAS_CONFLICT', ...active, conflict },
      });
    }
  });

  it('keeps exact CAS response-loss retry identity through admin JSON', async () => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    env.MAINTENANCE_ADMIN_SECRET = ADMIN_SECRET;
    const db = env.DB;
    const prepare = db.prepare.bind(db);
    vi.spyOn(db, 'prepare').mockImplementation((sql) => {
      const original = prepare(sql);
      if (!sql.startsWith('UPDATE flowsafe_execution_fence')) return original;
      const bind = original.bind.bind(original);
      original.bind = (...values) => {
        const bound = bind(...values);
        const all = bound.all.bind(bound);
        bound.all = async () => {
          await all();
          throw new Error('UPDATE response lost');
        };
        return bound;
      };
      return original;
    });
    const command = {
      expected: 'open',
      next: 'proof-only',
      proofKey: 'proof-a',
      expectedMutationEpoch: 0,
      expectedRevision: 0,
      advanceMutationEpoch: true,
    };
    for (let attempt = 0; attempt < 2; attempt += 1) {
      const response = await worker.fetch(
        fenceRequest({ method: 'POST', body: command }),
        env,
        ctx,
      );
      expect(response.status).toBe(200);
      expect(await response.json()).toEqual({
        state: 'proof-only',
        proofKey: 'proof-a',
        mutationEpoch: 1,
        requireMutationEpoch: true,
        transitionRevision: 1,
      });
    }
    const changed = await worker.fetch(
      fenceRequest({
        method: 'POST',
        body: { ...command, proofKey: 'proof-b' },
      }),
      env,
      ctx,
    );
    expect(changed.status).toBe(503);
    expect(await changed.json()).toEqual({
      error: 'execution fence transition could not be recorded',
      reason: { code: 'EXECUTION_FENCE_UNREADABLE' },
    });
  });

  it('does not expose receipts or accept malformed epoch fields', async () => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    env.MAINTENANCE_ADMIN_SECRET = ADMIN_SECRET;
    const command = {
      expected: 'open',
      next: 'open',
      expectedMutationEpoch: 0,
      expectedRevision: 0,
    };
    for (const invalid of [
      { expectedMutationEpoch: '0' },
      { expectedMutationEpoch: null },
      { expectedRevision: '0' },
      { expectedRevision: -1 },
      { expectedRevision: 0.5 },
      { advanceMutationEpoch: 'true' },
      { advanceMutationEpoch: null },
    ]) {
      const response = await worker.fetch(
        fenceRequest({ method: 'POST', body: { ...command, ...invalid } }),
        env,
        ctx,
      );
      expect(response.status).toBe(400);
      expect(await response.json()).toMatchObject({
        reason: { code: 'INVALID_EXECUTION_FENCE_REQUEST' },
      });
    }
    const response = await worker.fetch(
      fenceRequest({ method: 'POST', body: command }),
      env,
      ctx,
    );
    expect(await response.json()).toEqual({
      state: 'open',
      mutationEpoch: 0,
      requireMutationEpoch: false,
      transitionRevision: 1,
    });
  });

  it('rejects an unknown state name as a client error', async () => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    env.MAINTENANCE_ADMIN_SECRET = ADMIN_SECRET;

    const response = await worker.fetch(
      fenceRequest({
        method: 'POST',
        body: { expected: 'open', next: 'quiesced' },
      }),
      env,
      ctx,
    );

    expect(response.status).toBe(400);
  });

  it("refuses 'proof-only' with no proof key", async () => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    env.MAINTENANCE_ADMIN_SECRET = ADMIN_SECRET;

    const response = await worker.fetch(
      fenceRequest({
        method: 'POST',
        body: { expected: 'open', next: 'proof-only' },
      }),
      env,
      ctx,
    );

    expect(response.status).toBe(400);
  });

  it('401s a missing or wrong credential, and never leaks the state', async () => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    env.MAINTENANCE_ADMIN_SECRET = ADMIN_SECRET;

    for (const token of [null, 'tok-ada']) {
      const response = await worker.fetch(
        fenceRequest({ method: 'GET', token }),
        env,
        ctx,
      );
      expect(response.status).toBe(401);
      expect(await response.json()).toEqual({
        error: 'authentication required',
      });
    }
  });

  it('503s when the control-plane credential is unconfigured', async () => {
    // #given — the fence is the control that stops a deployment executing, so
    // an unauthenticated caller must never be able to move it.
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    expect(env.MAINTENANCE_ADMIN_SECRET).toBeUndefined();

    // #then
    const response = await worker.fetch(
      fenceRequest({ method: 'GET', token: null }),
      env,
      ctx,
    );
    expect(response.status).toBe(503);
    expect(await response.json()).toEqual({
      error: 'execution fence administration unavailable',
    });
  });

  it('503s when the control-plane credential equals the deployment identity secret', async () => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    env.MAINTENANCE_ADMIN_SECRET = env.DEPLOYMENT_IDENTITY_SECRET;

    const response = await worker.fetch(
      fenceRequest({ method: 'GET' }),
      env,
      ctx,
    );
    expect(response.status).toBe(503);
  });

  it('405s a method the fence surface does not serve', async () => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    env.MAINTENANCE_ADMIN_SECRET = ADMIN_SECRET;

    const response = await worker.fetch(
      new Request('http://host/admin/execution-fence', { method: 'DELETE' }),
      env,
      ctx,
    );
    expect(response.status).toBe(405);
  });
});

describe('createFlowsafeWorker drain inventory', () => {
  const ADMIN_SECRET = 'maintenance-admin-secret-0000000002';

  function inventoryRequest(
    query = '',
    init: { method?: string; token?: string | null } = {},
  ): Request {
    const token = init.token === undefined ? ADMIN_SECRET : init.token;
    return new Request(`http://host/admin/inventory${query}`, {
      method: init.method ?? 'GET',
      headers: token === null ? {} : { authorization: `Bearer ${token}` },
    });
  }

  it('serves the index, then one category, behind the shared admin gate', async () => {
    // #given — a deployment with nothing in it yet: every inventory table is
    // created lazily by the first feature that writes it, so this is the state
    // a freshly provisioned Worker is really in.
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    env.MAINTENANCE_ADMIN_SECRET = ADMIN_SECRET;

    // #when — no category names the index.
    const index = await worker.fetch(inventoryRequest(), env, ctx);

    // #then — the categories, split by class, plus the rule an empty answer
    // means something under. The contract travels with the answer because an
    // operator who reads a count without it will lock too early.
    expect(index.status).toBe(200);
    const body = (await index.json()) as {
      categories: Array<{ category: string; class: string }>;
      unenumerable: Array<{ name: string }>;
      drainProof: { reading: string; reachableFrom: string[] };
    };
    expect(body.categories).toContainEqual(
      expect.objectContaining({ category: 'remote-steps', class: 'work' }),
    );
    expect(body.categories).toContainEqual(
      expect.objectContaining({
        category: 'open-questions',
        class: 'standing',
      }),
    );
    expect(body.unenumerable.map((entry) => entry.name)).toContain(
      'run-owner-recovery-journal',
    );
    expect(body.drainProof.reachableFrom).toEqual(['draining']);
    expect(body.drainProof.reading).toContain('point-in-time observation');

    // #then — a category over a database with no tables answers EMPTY rather
    // than faulting, and creates nothing to answer with.
    const runs = await worker.fetch(
      inventoryRequest('?category=runs'),
      env,
      ctx,
    );
    expect(runs.status).toBe(200);
    expect(await runs.json()).toEqual({
      category: 'runs',
      class: 'work',
      table: 'mastra_workflow_snapshot',
      entries: [],
    });
  });

  it('refuses an unauthenticated read, and 503s when the credential is unconfigured', async () => {
    // #given — this read enumerates every outstanding run, approval, and
    // reservation on the deployment. There is no capability relay behind it,
    // so an absent secret closes the surface rather than opening it.
    const worker = makeWorker();
    const { env, ctx } = makeEnv();

    // #then — unconfigured is 503, not 200.
    expect((await worker.fetch(inventoryRequest(), env, ctx)).status).toBe(503);

    // #then — configured but unpresented is 401, and a wrong token is too:
    // neither learns anything about the deployment's state.
    env.MAINTENANCE_ADMIN_SECRET = ADMIN_SECRET;
    expect(
      (await worker.fetch(inventoryRequest('', { token: null }), env, ctx))
        .status,
    ).toBe(401);
    expect(
      (
        await worker.fetch(
          inventoryRequest('', { token: 'wrong-secret-0000000000000000000' }),
          env,
          ctx,
        )
      ).status,
    ).toBe(401);
  });

  it('rejects an unknown category, a malformed limit, and a malformed cursor', async () => {
    // #given — a sweep is only a proof if it really reaches the end. A request
    // the route quietly "fixed" would restart the scan, and an operator
    // watching for two consecutive empty sweeps would wait forever.
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    env.MAINTENANCE_ADMIN_SECRET = ADMIN_SECRET;

    for (const query of [
      '?category=not-a-category',
      '?category=runs&limit=abc',
      '?category=runs&limit=0',
      '?category=runs&cursor=not-json',
      '?category=runs&cursor=%5B%22one-part-only%22%5D',
    ]) {
      const response = await worker.fetch(inventoryRequest(query), env, ctx);
      expect(response.status, query).toBe(400);
    }
  });

  it('405s a method the inventory does not serve', async () => {
    const worker = makeWorker();
    const { env, ctx } = makeEnv();
    env.MAINTENANCE_ADMIN_SECRET = ADMIN_SECRET;

    const response = await worker.fetch(
      inventoryRequest('', { method: 'POST' }),
      env,
      ctx,
    );
    expect(response.status).toBe(405);
  });
});

describe('unprogressable settlement', () => {
  const ADMIN_SECRET = 'maintenance-admin-secret-0000000002';
  const NOW = 1_800_000_000_000;

  function request(body?: object, authorized = true): Request {
    return new Request('http://host/admin/settle-unprogressable', {
      method: 'POST',
      headers: authorized ? { authorization: `Bearer ${ADMIN_SECRET}` } : {},
      body: body === undefined ? null : JSON.stringify(body),
    });
  }

  async function settlementFixture() {
    const { env, ctx } = makeEnv();
    env.MAINTENANCE_ADMIN_SECRET = ADMIN_SECRET;
    const fence = executionFenceFor(env.DB);
    await fence.seed('open');
    const clock = vi.spyOn(Date, 'now').mockReturnValue(NOW - 901_000);
    const store = startIdempotencyFor(env.DB);
    for (const key of ['abandoned', 'other', 'bound']) {
      const { reservation } = await store.reserve({
        key,
        owner: { kind: 'human', id: 'operator' },
        targetKind: 'workflow',
        targetId: 'wf',
        mintRunId: () => key,
      });
      const claim = await store.claimReservation(reservation);
      if (!claim) throw new Error('missing fixture claim');
      if (key === 'bound')
        await store.bindPreparedStart(claim, {
          tablePrefix: '',
          workflowId: 'wf',
          runId: key,
          startToken: 'generation',
          owner: claim.owner,
          target: { kind: 'workflow', id: 'wf' },
        });
    }
    await env.DB.prepare(`CREATE TABLE mastra_workflow_snapshot (
      workflow_name TEXT, run_id TEXT, resourceId TEXT, snapshot TEXT, createdAt TEXT, updatedAt TEXT
    )`).run();
    clock.mockReturnValue(NOW);
    return { env, ctx, store, fence, clock };
  }

  it('authenticates before settling reservations and running a remote expiry pass', async () => {
    const { env, ctx, store, fence } = await settlementFixture();
    const tick = vi.fn(async () => ({ settled: 2 }));
    const worker = makeWorker({ remoteStepExpiryTick: () => tick });
    const unauthenticated = await worker.fetch(
      request(undefined, false),
      env,
      ctx,
    );
    expect(unauthenticated.status).toBe(401);
    expect(await unauthenticated.json()).toEqual({
      error: 'authentication required',
    });
    expect(await store.read('abandoned')).toMatchObject({ state: 'started' });
    expect(tick).not.toHaveBeenCalled();

    await fence.transition({ expected: 'open', next: 'draining' });
    const response = await worker.fetch(
      request({ key: 'abandoned', olderThanMs: 300_000 }),
      env,
      ctx,
    );
    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({
      abandoned: 1,
      settledBound: 1,
      remoteSteps: { settled: 2 },
    });
    expect(await store.read('abandoned')).toMatchObject({
      state: 'terminal',
      abandoned: true,
    });
    expect(await store.read('bound')).toMatchObject({
      state: 'terminal',
      abandoned: false,
    });
    expect(await store.read('other')).toMatchObject({ state: 'started' });
    expect(tick).toHaveBeenCalledOnce();

    await fence.transition({ expected: 'draining', next: 'migration-locked' });
    const locked = await worker.fetch(request(), env, ctx);
    expect(locked.status).toBe(503);
    expect(await locked.json()).toMatchObject({
      reason: { code: 'EXECUTION_FENCED', state: 'migration-locked' },
    });
    expect(await store.read('other')).toMatchObject({ state: 'started' });
    expect(tick).toHaveBeenCalledOnce();
  });

  it('reports committed abandonment when the bound settlement is fenced', async () => {
    const { env, ctx, store, fence } = await settlementFixture();
    await fence.transition({ expected: 'open', next: 'draining' });
    const abandon = store.abandonUnboundReservations.bind(store);
    vi.spyOn(store, 'abandonUnboundReservations').mockImplementationOnce(
      async (options) => {
        const count = await abandon(options);
        await fence.transition({
          expected: 'draining',
          next: 'migration-locked',
        });
        return count;
      },
    );
    const response = await makeWorker().fetch(
      request({ key: 'abandoned' }),
      env,
      ctx,
    );
    expect(response.status).toBe(200);
    expect(await response.json()).toMatchObject({
      abandoned: 1,
      settledBound: 0,
      reason: { code: 'EXECUTION_FENCED', state: 'migration-locked' },
    });
    expect(await store.read('abandoned')).toMatchObject({ abandoned: true });
    expect(await store.read('bound')).toMatchObject({ state: 'started' });
  });

  it('settles in the purge duty and retains abandoned keys for the configured horizon', async () => {
    const { env, store, fence, clock } = await settlementFixture();
    env.RUN_RETENTION_DAYS = '0';
    env.START_IDEMPOTENCY_RETENTION_DAYS = '1';
    const worker = makeWorker();
    const context = retentionContext();

    await fence.transition({ expected: 'open', next: 'draining' });
    await fence.transition({ expected: 'draining', next: 'migration-locked' });
    await expect(
      worker.runMaintenanceDuty('purge', env, context),
    ).resolves.toMatchObject({ ok: true });
    expect(await store.read('abandoned')).toMatchObject({ state: 'started' });

    await fence.transition({ expected: 'migration-locked', next: 'open' });
    await expect(
      worker.runMaintenanceDuty('purge', env, context),
    ).resolves.toMatchObject({ ok: true });
    expect(await store.read('abandoned')).toMatchObject({
      state: 'terminal',
      abandoned: true,
      updatedAt: NOW,
    });
    expect(await store.read('bound')).toMatchObject({
      state: 'terminal',
      abandoned: false,
    });
    clock.mockReturnValue(NOW + 86_400_001);
    await expect(
      worker.runMaintenanceDuty('purge', env, context),
    ).resolves.toMatchObject({ ok: true });
    expect(await store.read('abandoned')).toBeUndefined();
  });
});

describe('proof activation Worker composition', () => {
  it.each([
    '',
    'PROOF_',
  ])('passes its captured trusted namespace %s into actual approval decisions', async (configuredPrefix) => {
    const h = makeEnv();
    const prefix = configuredPrefix.toLowerCase();
    const runId = 'acme_run-proof';
    const fence = executionFenceFor(h.env.DB);
    await fence.seed('migration-locked');
    await fence.transition({
      expected: 'migration-locked',
      next: 'proof-only',
      proofKey: 'key',
    });
    await h.env.DB.prepare(
      'UPDATE flowsafe_execution_fence SET proof_run_id = ?, proof_table_prefix = ?, proof_workflow_id = ?, proof_start_token = ?',
    )
      .bind(runId, prefix, 'wf', 'generation')
      .run();
    await h.env.DB.prepare(
      `CREATE TABLE ${prefix}mastra_workflow_snapshot (workflow_name TEXT, run_id TEXT, resourceId TEXT, snapshot TEXT, createdAt TEXT, updatedAt TEXT)`,
    ).run();
    await h.env.DB.prepare(
      `INSERT INTO ${prefix}mastra_workflow_snapshot VALUES (?,?,?,?,?,?)`,
    )
      .bind(
        'wf',
        runId,
        null,
        JSON.stringify({
          runId,
          status: 'suspended',
          requestContext: {
            'flowsafe.runProvenance': {
              version: 2,
              startToken: 'generation',
              attemptToken: 'attempt',
              resumeCounts: [],
            },
          },
        }),
        'created',
        'updated',
      )
      .run();
    const store = approvalStoreFactoryFor(h.env.DB, prefix).store();
    const now = new Date().toISOString();
    const { record } = await store.create({
      id: 'approval-proof',
      workflowId: 'wf',
      runId,
      title: 'proof',
      connectors: [],
      priority: 'normal',
      status: 'pending',
      requestedBy: 'other',
      requestedByKind: 'human',
      createdAt: now,
      updatedAt: now,
    });
    const overrides: Partial<FlowsafeWorkerConfig<FlowsafeWorkerEnv>> = {
      storageTablePrefix: configuredPrefix,
      buildResumeRun: () => async () => successSummary(runId),
    };
    const worker = makeWorker(overrides);
    overrides.storageTablePrefix = 'changed_';
    const response = await worker.fetch(
      authed(`http://host/api/approvals/${record.id}/decide`, {
        method: 'POST',
        body: JSON.stringify({ decision: 'approve' }),
      }),
      h.env,
      h.ctx,
    );
    expect((await store.get(record.id))?.status).toBe('approved');
    expect(response.status).toBe(200);
    await h.flush();
  });

  it.each([
    'initial',
    'result',
  ] as const)('uses the private persistedStart %s callback through the actual Worker router', async (kind) => {
    const h = makeEnv();
    const store = startIdempotencyFor(h.env.DB);
    await store.reserve({
      key: 'key',
      owner: { kind: 'human', id: 'ada' },
      targetKind: 'workflow',
      targetId: 'wf',
      mintRunId: () => 'acme_run-proof',
    });
    const requests: string[] = [];
    const summary = successSummary('acme_run-proof');
    h.env.RUNNER = {
      idFromName: (name) => name,
      get: () => ({
        fetch: async (url: string) => {
          requests.push(url);
          if (url.includes('?replay=1'))
            return new Response(
              JSON.stringify({
                kind,
                execution: {
                  tablePrefix: '',
                  workflowId: 'wf',
                  runId: 'acme_run-proof',
                  startToken: 'generation',
                  owner: { kind: 'human', id: 'ada' },
                  target: { kind: 'workflow', id: 'wf' },
                },
                ...(kind === 'result' ? { value: summary } : {}),
              }),
            );
          if (url.includes('start-liveness'))
            return new Response(JSON.stringify({ live: true }));
          throw new Error('public status or start was unexpectedly used');
        },
      }),
    };
    const response = await makeWorker().fetch(
      authed('http://host/runs', {
        method: 'POST',
        body: JSON.stringify({ workflowId: 'wf', idempotencyKey: 'key' }),
      }),
      h.env,
      h.ctx,
    );
    const reservation = await store.read('key');
    expect(reservation?.binding.kind).toBe(
      kind === 'result' ? 'bound' : 'unbound',
    );
    expect(requests[0]).toContain('?replay=1');
    expect(response.status).toBe(kind === 'result' ? 200 : 503);
    if (kind === 'result') expect(await response.json()).toMatchObject(summary);
    else
      expect(await response.json()).toMatchObject({
        reason: { code: 'IDEMPOTENT_START_PENDING' },
      });
    await h.flush();
  });
});

describe('createFlowsafeRunnerLifecycle', () => {
  it("files a suspended run's approval against its requester from the run object", async () => {
    // #given the hooks a Runner DO gets for this Worker's environment
    const { env } = makeEnv();
    const lifecycle = createFlowsafeRunnerLifecycle(
      { systemPrincipalId: 'flowsafe-system' },
      env,
    );

    // #when the run object reconciles a run suspended at a gate
    await lifecycle.reconcileApprovals?.('wf', {
      runId: 'run-object-filed',
      status: 'suspended',
      suspended: [['gate']],
      suspendedAt: { gate: 1 },
      requestedBy: 'alice',
      requestedByKind: 'human',
    });

    // #then the Worker's approval store holds it, for a workflow resume
    const records = await approvalStoreFactoryFor(env.DB)
      .store()
      .list({ workflowId: 'wf', runId: 'run-object-filed' });
    expect(records).toMatchObject([
      {
        stepPath: ['gate'],
        status: 'pending',
        requestedBy: 'alice',
        requestedByKind: 'human',
        suspendedAt: 1,
      },
    ]);
    expect(records[0]).not.toHaveProperty('resumeTarget');
  });

  it('closes the approval of the suspension a timeout resume ended and files the gate the run reached', async () => {
    // #given the hooks, and the approval filed for a gate's first suspension,
    // which carries no resumeCount
    const { env } = makeEnv();
    const lifecycle = createFlowsafeRunnerLifecycle(
      { systemPrincipalId: 'flowsafe-system' },
      env,
    );
    const runId = 'run-timeout-ended';
    const runRequester = { id: 'human-1', kind: 'human' } as const;
    await lifecycle.reconcileApprovals?.('wf', {
      runId,
      status: 'suspended',
      suspended: [['gate']],
      suspendedAt: { gate: 1 },
      requestedBy: 'alice',
      requestedByKind: 'human',
      runRequester,
    });

    // #when the gate's timeout resume leaves the run suspended at the next gate
    await lifecycle.reconcileApprovals?.(
      'wf',
      {
        runId,
        status: 'suspended',
        suspended: [['next']],
        suspendedAt: { next: 2 },
        requestedBy: 'alice',
        requestedByKind: 'human',
        runRequester,
      },
      { step: 'gate', suspendedAt: 1, resumeCount: 0 },
    );

    // #then the ended gate's approval is closed by the reconciler, and the
    // next gate's is open
    const records = await approvalStoreFactoryFor(env.DB)
      .store()
      .list({ workflowId: 'wf', runId });
    expect(
      Object.fromEntries(
        records.map((record) => [
          record.stepPath?.join('.'),
          [record.status, record.decidedBy, record.onBehalfOf],
        ]),
      ),
    ).toEqual({
      gate: ['rejected', 'flowsafe-system', 'human-1'],
      next: ['pending', undefined, 'human-1'],
    });
  });
});
