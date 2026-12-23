// SPDX-License-Identifier: Apache-2.0
// Showcase modules depend on host-kit, so these fixtures remain independent.

import { InMemoryStore } from '@mastra/core/storage';
import {
  type ConnectorConfig,
  createConnector,
  invokeConnector,
} from '@proofoftech/breakwater';
import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import { nestedArray } from '../../test-support/deep-json.js';
import { TEST_DEPLOYMENT_IDENTITY_SECRET } from '../../test-support/deployment-identity.js';
import { openSqlite, sqliteUnitDatabase } from '../../test-support/sqlite.js';
import {
  type ActorContext,
  type ApprovalActor,
  ApprovalService,
  type ApprovalStore,
  createActorResolver,
  createApprovalRouter,
  humanPrincipal,
  InMemoryApprovalStoreFactory,
  type SelfDecisionPolicy,
} from '../approval-api/index.js';
import { RESERVED_EXECUTION_CONTEXT_KEYS } from '../do-runner/execution-context.js';
import {
  DeploymentIdentityError,
  doErrorResponse,
  ExecutionFencedError,
  type ExecutionFenceWiring,
  InvalidMutationEpochError,
  InvalidRunRequestError,
  init,
  MutationEpochMismatchError,
  RunLifecycleBlockedError,
  RunNotSuspendedError,
  type RunRequester,
  RunSettledConflictError,
  RunStateUnreadableError,
  type RunSummary,
  RunTerminalConflictError,
  type StartIdempotencyDatabase,
  StartIdempotencyStore,
  UnknownRunError,
} from '../do-runner/index.js';
import { internalErrorResponse } from '../internal-error-response.js';
import { reconcileApprovalsOnStatus } from './approval-bridge.js';
import { publicRunSummary } from './do-response.js';
import { createDoRunTopology } from './do-run-topology.js';
import { RunRouteError } from './run-route-error.js';
import { createRunRouter, type RunRouterOptions } from './run-router.js';
import type { WorkflowMeta } from './workflow-meta.js';

const SYSTEM: ApprovalActor = { id: 'sys', role: 'operator' };

/** Header-transported test identities. */
interface ReqActor {
  id: string;
  role: string;
}

const ADMIN: ReqActor = { id: 'ada', role: 'admin' };
const BUILDER: ReqActor = { id: 'bo', role: 'builder' };
const OPERATOR: ReqActor = { id: 'opal', role: 'operator' };
const REVIEWER: ReqActor = { id: 'ray', role: 'reviewer' };
const VIEWER: ReqActor = { id: 'vic', role: 'viewer' };
const RUN_REQUESTER = { id: 'human-1', kind: 'human' } as const;

// The two shapes that matter: open-to-any-starter, and role-restricted.
const OPEN_FLOW: WorkflowMeta = {
  id: 'open-flow',
  title: 'Open flow',
  description: 'startable by any start-capable role',
  sampleInput: { topic: 'x' },
};

const RESTRICTED_FLOW: WorkflowMeta = {
  id: 'restricted-flow',
  title: 'Restricted flow',
  description: 'admin/builder only, like the showcase access-request',
  sampleInput: { subject: 'y' },
  allowedRoles: ['admin', 'builder'],
};

const WORKFLOWS = [OPEN_FLOW, RESTRICTED_FLOW];

function suspendedSummary(runId: string): RunSummary {
  return {
    runId,
    status: 'suspended',
    suspended: [['gate']],
    suspendPayload: {
      gate: { reason: 'approve me', connectors: ['deployer'] },
    },
    suspendedAt: { gate: 1717 },
  };
}

interface HarnessOptions {
  transformContext?: (context: ActorContext) => ActorContext;
  beforeStart?: RunRouterOptions['beforeStart'];
  beforeResume?: RunRouterOptions['beforeResume'];
  resolveRunRequester?: RunRouterOptions['resolveRunRequester'];
  runRequesterRoles?: RunRouterOptions['runRequesterRoles'];
  start?: RunRouterOptions['start'];
  status?: (
    workflowId: string,
    runId: string,
  ) => Promise<RunSummary | undefined>;
  resume?: RunRouterOptions['resume'];
  pause?: RunRouterOptions['pause'];
  resumePaused?: RunRouterOptions['resumePaused'];
  terminate?: NonNullable<RunRouterOptions['terminate']>;
  reconcileApprovals?: RunRouterOptions['reconcileApprovals'];
  // Feed the resolver's allowSelfDecision now (the run-router no longer
  // owns a selfDecision knob), driving the catalog's canSelfDecide echo.
  selfDecision?: SelfDecisionPolicy;
  resourceOwner?: ReqActor;
  approvalCreateFailures?: number;
  /**
   * How this harness honours `idempotencyKey`. Defaults to the typed opt-out,
   * which is what every earlier unkeyed-start case in this file wants: unkeyed
   * starts are unaffected; keyed starts on an unwired host refuse.
   */
  startIdempotency?:
    | 'none'
    | (Omit<
        Exclude<RunRouterOptions['startIdempotency'], 'none'>,
        'persistedStart'
      > &
        Partial<
          Pick<
            Exclude<RunRouterOptions['startIdempotency'], 'none'>,
            'persistedStart'
          >
        >);
}

function makeHarness(options: HarnessOptions = {}) {
  const backend = new InMemoryApprovalStoreFactory();
  const resourceOwner = options.resourceOwner ?? OPERATOR;
  for (const runId of ['r1', 'acme_r1']) {
    void backend.resources().claim('run', runId, {
      kind: 'human',
      id: resourceOwner.id,
    });
  }
  const store = backend.store();
  let approvalCreateFailures = options.approvalCreateFailures ?? 0;
  const requestStore = new Proxy(store, {
    get(target, property, receiver) {
      if (property === 'create') {
        return async (...args: Parameters<ApprovalStore['create']>) => {
          if (approvalCreateFailures > 0) {
            approvalCreateFailures -= 1;
            throw new Error('injected approval create failure');
          }
          return target.create(...args);
        };
      }
      const value = Reflect.get(target, property, receiver) as unknown;
      return typeof value === 'function' ? value.bind(target) : value;
    },
  }) as ApprovalStore;
  // The bridge queues records through the request-scoped deployment service.
  // In-memory store, no database to fence against: the opt-out is written down
  // rather than defaulted — see ExecutionFenceWiring.
  const service = new ApprovalService({ store, executionFence: 'none' });
  const started: Array<{
    workflowId: string;
    runId: string;
    inputData: unknown;
  }> = [];
  const resumed: Array<{ workflowId: string; runId: string; body: unknown }> =
    [];
  const resolve = createActorResolver({
    authenticate: (request) => {
      const id = request.headers.get('x-actor-id');
      const role = request.headers.get('x-actor-role');
      return id && role
        ? { id, role: role as ApprovalActor['role'] }
        : undefined;
    },
    storeFactory: backend,
    buildService: () =>
      new ApprovalService({ store: requestStore, executionFence: 'none' }),
    newRunId: () => 'generated-run-id',
    // The SoD exemption policy now feeds the resolver, so the catalog echo
    // reads context.canSelfDecide (the run-router no longer takes its own knob).
    allowSelfDecision: options.selfDecision,
  });
  const handle = createRunRouter({
    workflows: WORKFLOWS,
    resolve: async (request) => {
      const context = await resolve(request);
      return context && options.transformContext
        ? options.transformContext(context)
        : context;
    },
    beforeStart: options.beforeStart,
    resolveRunRequester: options.resolveRunRequester,
    runRequesterRoles: options.runRequesterRoles,
    systemPrincipalId: SYSTEM.id,
    startIdempotency:
      options.startIdempotency === undefined ||
      options.startIdempotency === 'none'
        ? 'none'
        : {
            ...options.startIdempotency,
            persistedStart:
              options.startIdempotency.persistedStart ??
              (async (workflowId, runId) => {
                const value = await options.status?.(workflowId, runId);
                return value === undefined
                  ? undefined
                  : {
                      kind: 'result',
                      value,
                      execution: {
                        tablePrefix: '',
                        workflowId,
                        runId,
                        startToken: 'test-generation',
                        owner: { kind: 'human', id: OPERATOR.id },
                        target: { kind: 'workflow', id: workflowId },
                      },
                    };
              }),
          },
    start: async (input) => {
      await backend.resources().claim('run', input.runId, {
        kind: input.principal.kind,
        id: input.principal.id,
      });
      if (options.start) return options.start(input);
      const { workflowId, runId, inputData } = input;
      started.push({ workflowId, runId, inputData });
      return { runId, status: 'success', result: { ok: true } };
    },
    status:
      options.status ??
      (async (_workflowId, runId) => ({ runId, status: 'running' })),
    resume:
      options.resume ??
      (async (workflowId, runId, body) => {
        resumed.push({ workflowId, runId, body });
        return { runId, status: 'success' };
      }),
    ...(options.terminate ? { terminate: options.terminate } : {}),
    pause: options.pause,
    resumePaused: options.resumePaused,
    beforeResume: options.beforeResume,
    reconcileApprovals: options.reconcileApprovals,
  });
  return {
    store,
    service,
    resources: backend.resources(),
    handle,
    approvals: createApprovalRouter({ resolve }),
    started,
    resumed,
  };
}

interface ReqOptions {
  method?: string;
  body?: unknown;
  actor?: ReqActor | null;
}

function req(path: string, options: ReqOptions = {}): Request {
  const headers = new Headers();
  const actor = options.actor === undefined ? OPERATOR : options.actor;
  if (actor) {
    headers.set('x-actor-id', actor.id);
    headers.set('x-actor-role', actor.role);
  }
  let body: string | undefined;
  if (options.body !== undefined) {
    headers.set('content-type', 'application/json');
    body =
      typeof options.body === 'string'
        ? options.body
        : JSON.stringify(options.body);
  }
  return new Request(`http://host.test${path}`, {
    method: options.method ?? (options.body === undefined ? 'GET' : 'POST'),
    headers,
    body,
  });
}

function deferredSignal() {
  let resolve = () => {};
  const promise = new Promise<void>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

function startIdempotencyStoreFixture() {
  return new StartIdempotencyStore(
    sqliteUnitDatabase(openSqlite()) as StartIdempotencyDatabase,
  );
}

function heldRequestBody(body: unknown) {
  const entered = deferredSignal();
  const release = deferredSignal();
  const bytes = new TextEncoder().encode(JSON.stringify(body));
  const stream = new ReadableStream<Uint8Array>(
    {
      async pull(controller) {
        entered.resolve();
        await release.promise;
        controller.enqueue(bytes);
        controller.close();
      },
    },
    { highWaterMark: 0 },
  );
  const request = new Request('http://host.test/runs', {
    method: 'POST',
    headers: {
      'x-actor-id': OPERATOR.id,
      'x-actor-role': OPERATOR.role,
      'content-type': 'application/json',
    },
    body: stream,
    duplex: 'half',
  } as RequestInit & { duplex: 'half' });
  return { request, entered, release };
}

describe('workflow router capture', () => {
  it('keyed replay keeps the captured policy view through persisted lookup and reconciliation', async () => {
    const store = startIdempotencyStoreFixture();
    await store.reserve({
      key: 'original-key',
      owner: { kind: 'human', id: OPERATOR.id },
      targetKind: 'workflow',
      targetId: OPEN_FLOW.id,
      mintRunId: () => 'r1',
    });
    const actor: ApprovalActor = { id: OPERATOR.id, role: 'operator' };
    let source: ActorContext | undefined;
    const entered = deferredSignal();
    const release = deferredSignal();
    const policy = vi.fn<NonNullable<RunRouterOptions['beforeStart']>>(
      async () => {},
    );
    const reconcile = vi.fn<
      NonNullable<RunRouterOptions['reconcileApprovals']>
    >(async () => {});
    const start = vi.fn<RunRouterOptions['start']>(async (input) =>
      suspendedSummary(input.runId),
    );
    const fixture = makeHarness({
      transformContext: (context) => {
        source = { ...context, actor, mutationEpoch: 2 };
        return source;
      },
      startIdempotency: {
        store,
        executionFence: 'none',
        live: async () => false,
      },
      beforeStart: policy,
      reconcileApprovals: reconcile,
      start,
      status: async (_workflowId, runId) => {
        entered.resolve();
        await release.promise;
        return suspendedSummary(runId);
      },
    });
    const pending = fixture.handle(
      req('/runs', {
        body: { workflowId: OPEN_FLOW.id, idempotencyKey: 'original-key' },
      }),
    );
    const outcome = pending.then(
      () => false,
      () => false,
    );
    try {
      expect(
        await Promise.race([entered.promise.then(() => true), outcome]),
      ).toBe(true);
      Object.assign(actor, { id: 'replacement', role: 'viewer' });
      Object.assign(source ?? {}, {
        principal: humanPrincipal({ id: 'replacement', role: 'viewer' }),
        mutationEpoch: 3,
      });
    } finally {
      release.resolve();
      await outcome;
    }
    expect((await pending)?.status).toBe(200);
    expect(start).not.toHaveBeenCalled();
    expect(reconcile).toHaveBeenCalledOnce();
    const captured = reconcile.mock.calls[0]?.[0];
    expect(captured).toBe(policy.mock.calls[0]?.[0]);
    expect(captured).toMatchObject({
      actor: { id: OPERATOR.id, role: 'operator' },
      principal: { id: OPERATOR.id },
      mutationEpoch: 2,
    });
    expect(reconcile.mock.calls[0]?.[1]).toBe(OPEN_FLOW.id);
    expect(reconcile.mock.calls[0]?.[2]).toMatchObject({
      runId: 'r1',
      status: 'suspended',
    });
  });

  it.each([
    'mutationEpoch',
    'startIdentity',
    'startReservation',
    'agentStart',
    'execution',
    'tablePrefix',
    'startToken',
    'attemptToken',
    'runOwnerGuard',
    'onPreparedStartIdentity',
  ])('workflow route refuses public authority field %s', async (field) => {
    const start = vi.fn<RunRouterOptions['start']>(async (input) => ({
      runId: input.runId,
      status: 'success',
    }));
    const fixture = makeHarness({ start });
    const response = await fixture.handle(
      req('/runs', { body: { workflowId: OPEN_FLOW.id, [field]: 2 } }),
    );
    expect(response?.status).toBe(400);
    expect(await response?.json()).toEqual({
      error: `field '${field}' is not allowed`,
    });
    expect(start).not.toHaveBeenCalled();
  });

  it('workflow route retains direct invalid-epoch error data', async () => {
    const start = vi.fn<RunRouterOptions['start']>(async (input) => ({
      runId: input.runId,
      status: 'success',
    }));
    const fixture = makeHarness({
      transformContext: (context) => ({ ...context, mutationEpoch: -1 }),
      start,
    });
    const response = await fixture.handle(
      req('/runs', { body: { workflowId: OPEN_FLOW.id } }),
    );
    expect(response?.status).toBe(400);
    expect(await response?.json()).toEqual({
      error: 'mutationEpoch must be a nonnegative safe integer or undefined',
      reason: { code: 'INVALID_MUTATION_EPOCH' },
    });
    expect(start).not.toHaveBeenCalled();
  });

  it.each([
    'missing',
    'stale',
    'future',
    'invalid',
  ] as const)('workflow route retains complete encoded epoch refusals: %s', async (classification) => {
    const error =
      classification === 'invalid'
        ? new InvalidMutationEpochError()
        : new MutationEpochMismatchError(classification, 2);
    const fetch = vi.fn(async () => doErrorResponse(error));
    const topology = createDoRunTopology(
      { idFromName: (name) => name, get: () => ({ fetch }) },
      TEST_DEPLOYMENT_IDENTITY_SECRET,
    );
    const fixture = makeHarness({ start: topology.start });
    const response = await fixture.handle(
      req('/runs', { body: { workflowId: OPEN_FLOW.id } }),
    );
    expect(response?.status).toBe(classification === 'invalid' ? 400 : 409);
    expect(await response?.json()).toEqual(
      classification === 'invalid'
        ? {
            error:
              'mutationEpoch must be a nonnegative safe integer or undefined',
            reason: { code: 'INVALID_MUTATION_EPOCH' },
          }
        : {
            error: 'mutation epoch does not match the active deployment',
            reason: {
              code: 'MUTATION_EPOCH_MISMATCH',
              classification,
              mutationEpoch: 2,
            },
          },
    );
    expect(fetch).toHaveBeenCalledOnce();
  });

  it.each([
    [false, 'operator', 'admin', 403],
    [true, 'operator', 'admin', 403],
    [false, 'admin', 'operator', 200],
    [true, 'admin', 'operator', 200],
  ] as const)('workflow start keeps the original actor role across body reads: keyed=%s %s to %s', async (keyed, initialRole, laterRole, status) => {
    const values = {
      id: 'original-actor',
      role: initialRole as ApprovalActor['role'],
    };
    const id = vi.fn(() => values.id);
    const role = vi.fn(() => values.role);
    const actor: ApprovalActor = {
      get id() {
        return id();
      },
      get role() {
        return role();
      },
    };
    let source: ActorContext | undefined;
    const store = startIdempotencyStoreFixture();
    const reserve = vi.spyOn(store, 'reserve');
    const policy = vi.fn<NonNullable<RunRouterOptions['beforeStart']>>(
      async () => {},
    );
    const start = vi.fn<RunRouterOptions['start']>(async (input) => ({
      runId: input.runId,
      status: 'success',
    }));
    const fixture = makeHarness({
      transformContext: (context) => {
        source = { ...context, actor, mutationEpoch: 2 };
        return source;
      },
      beforeStart: policy,
      start,
      status: async () => undefined,
      startIdempotency: keyed
        ? { store, live: async () => false, executionFence: 'none' }
        : 'none',
    });
    const body = heldRequestBody({
      workflowId: RESTRICTED_FLOW.id,
      requestContext: { 'app.attribution': 'original' },
      ...(keyed ? { idempotencyKey: 'original-key' } : {}),
    });
    const pending = fixture.handle(body.request);
    void pending.catch(() => undefined);
    try {
      await body.entered.promise;
      expect(id).toHaveBeenCalledTimes(1);
      expect(role).toHaveBeenCalledTimes(1);
      expect(policy).not.toHaveBeenCalled();
      expect(reserve).not.toHaveBeenCalled();
      values.id = 'replacement-actor';
      values.role = laterRole;
      Object.assign(source ?? {}, {
        principal: humanPrincipal({
          id: 'replacement-principal',
          role: 'admin',
        }),
        mutationEpoch: 3,
      });
    } finally {
      body.release.resolve();
      await pending;
    }
    const response = await pending;
    expect(response?.status).toBe(status);
    if (status === 403) {
      expect(await response?.json()).toEqual({
        error: "role 'operator' may not start 'restricted-flow'",
      });
      expect(policy).not.toHaveBeenCalled();
      expect(reserve).not.toHaveBeenCalled();
      expect(start).not.toHaveBeenCalled();
    } else {
      expect(policy.mock.calls[0]?.[0]).toMatchObject({
        actor: { id: 'original-actor', role: initialRole },
        principal: { id: OPERATOR.id },
        mutationEpoch: 2,
      });
      expect(start.mock.calls[0]?.[0]).toMatchObject({
        workflowId: RESTRICTED_FLOW.id,
        requestContext: { 'app.attribution': 'original' },
        principal: { id: OPERATOR.id },
        mutationEpoch: 2,
      });
      expect(start).toHaveBeenCalledOnce();
      expect(reserve).toHaveBeenCalledTimes(keyed ? 1 : 0);
    }
    expect(id).toHaveBeenCalledTimes(1);
    expect(role).toHaveBeenCalledTimes(1);
    expect(Object.isFrozen(actor)).toBe(false);
    expect(Object.isFrozen(source)).toBe(false);
  });

  it.each([
    'unkeyed',
    'reserve',
    'claim',
  ] as const)('suspended start keeps original approval requester and workflow: %s', async (boundary) => {
    const keyed = boundary !== 'unkeyed';
    const actor: ApprovalActor = { id: OPERATOR.id, role: 'operator' };
    let source: ActorContext | undefined;
    const policyEntered = deferredSignal();
    const policyRelease = deferredSignal();
    const reservationEntered = deferredSignal();
    const reservationRelease = deferredSignal();
    const startEntered = deferredSignal();
    const startRelease = deferredSignal();
    const store = startIdempotencyStoreFixture();
    const reserve = store.reserve.bind(store);
    const claim = store.claimReservation.bind(store);
    const reserveSpy = vi
      .spyOn(store, 'reserve')
      .mockImplementation(async (...args) => {
        if (boundary === 'reserve') {
          reservationEntered.resolve();
          await reservationRelease.promise;
        }
        return reserve(...args);
      });
    vi.spyOn(store, 'claimReservation').mockImplementation(async (...args) => {
      if (boundary === 'claim') {
        reservationEntered.resolve();
        await reservationRelease.promise;
      }
      return claim(...args);
    });
    const policy = vi.fn<NonNullable<RunRouterOptions['beforeStart']>>(
      async () => {
        policyEntered.resolve();
        await policyRelease.promise;
      },
    );
    const start = vi.fn<RunRouterOptions['start']>(async (input) => {
      startEntered.resolve();
      await startRelease.promise;
      return {
        ...suspendedSummary(input.runId),
        requestedBy: OPERATOR.id,
        requestedByKind: 'human',
      };
    });
    const fixture = makeHarness({
      transformContext: (context) => {
        source = { ...context, actor, mutationEpoch: 2 };
        return source;
      },
      beforeStart: policy,
      start,
      status: async () => undefined,
      startIdempotency: keyed
        ? { store, live: async () => false, executionFence: 'none' }
        : 'none',
    });
    let applicationContext = { 'app.attribution': 'original' };
    const contextRead = vi.fn(() => applicationContext);
    const body = {
      workflowId: OPEN_FLOW.id,
      inputData: { original: true },
      get requestContext() {
        return contextRead();
      },
      set requestContext(value) {
        applicationContext = value;
      },
      deadlineMs: 60,
      idempotencyKey: keyed ? 'original-key' : undefined,
    };
    const originalInput = body.inputData;
    const originalContext = applicationContext;
    const raw = JSON.stringify(body);
    contextRead.mockClear();
    const parse = JSON.parse;
    const parser = vi
      .spyOn(JSON, 'parse')
      .mockImplementation((text, reviver) =>
        text === raw ? body : parse(text, reviver),
      );
    const pending = fixture.handle(req('/runs', { body: raw }));
    const outcome = pending.then(
      () => false,
      () => false,
    );
    try {
      expect(
        await Promise.race([policyEntered.promise.then(() => true), outcome]),
      ).toBe(true);
      Object.assign(actor, { id: 'replacement', role: 'admin' });
      Object.assign(source ?? {}, {
        principal: humanPrincipal({ id: 'replacement', role: 'admin' }),
        mutationEpoch: 3,
      });
      Object.assign(body, {
        workflowId: RESTRICTED_FLOW.id,
        idempotencyKey: 'replacement',
        deadlineMs: 999,
        inputData: { replaced: true },
        requestContext: { 'app.attribution': 'replacement' },
      });
      policyRelease.resolve();
      if (keyed) {
        expect(
          await Promise.race([
            reservationEntered.promise.then(() => true),
            startEntered.promise.then(() => false),
            outcome,
          ]),
        ).toBe(true);
        Object.assign(actor, { id: 'after-reservation', role: 'viewer' });
        Object.assign(source ?? {}, { mutationEpoch: 4 });
        reservationRelease.resolve();
      }
      expect(
        await Promise.race([startEntered.promise.then(() => true), outcome]),
      ).toBe(true);
      Object.assign(actor, { id: 'after-execution', role: 'viewer' });
      body.workflowId = 'after-execution';
    } finally {
      policyRelease.resolve();
      reservationRelease.resolve();
      startRelease.resolve();
      await outcome;
      parser.mockRestore();
    }
    const response = await pending;
    expect(response?.status).toBe(200);
    expect(await response?.json()).toMatchObject({
      approval: { requestedBy: OPERATOR.id, workflowId: OPEN_FLOW.id },
    });
    expect(policy.mock.calls[0]?.[0]).toMatchObject({
      actor: { id: OPERATOR.id, role: 'operator' },
      principal: { id: OPERATOR.id },
      mutationEpoch: 2,
    });
    expect(policy.mock.calls[0]?.slice(1)).toEqual([
      OPEN_FLOW.id,
      originalInput,
      originalContext,
    ]);
    expect(start.mock.calls[0]?.[0]).toMatchObject({
      workflowId: OPEN_FLOW.id,
      inputData: originalInput,
      requestContext: originalContext,
      deadlineMs: 60,
      principal: { id: OPERATOR.id },
      mutationEpoch: 2,
    });
    if (keyed) {
      expect(start.mock.calls[0]?.[0].idempotencyKey).toBe('original-key');
      expect(reserveSpy.mock.calls[0]?.[0]).toMatchObject({
        key: 'original-key',
        targetId: OPEN_FLOW.id,
        owner: { kind: 'human', id: OPERATOR.id },
      });
    }
    expect(start).toHaveBeenCalledOnce();
    expect(contextRead).toHaveBeenCalledOnce();
  });
});

describe('createRunRouter — composition and auth', () => {
  it('returns null for paths it does not own', async () => {
    // #given
    const { handle } = makeHarness();

    // #when / #then — the host composes the approval router ahead of this one
    expect(await handle(req('/api/approvals'))).toBeNull();
    expect(await handle(req('/healthz'))).toBeNull();
    expect(await handle(req('/runsandmore'))).toBeNull();
  });

  it('rejects unauthenticated requests with 401 on every owned route', async () => {
    // #given
    const { handle } = makeHarness();

    // #when / #then
    expect((await handle(req('/workflows', { actor: null })))?.status).toBe(
      401,
    );
    expect(
      (
        await handle(
          req('/runs', { body: { workflowId: 'open-flow' }, actor: null }),
        )
      )?.status,
    ).toBe(401);
    expect(
      (await handle(req('/runs/open-flow/r1', { actor: null })))?.status,
    ).toBe(401);
  });

  it('sets no-store on responses (an authenticated API under the SPA asset origin)', async () => {
    // #given
    const { handle } = makeHarness();

    // #when
    const response = await handle(req('/workflows', { actor: VIEWER }));

    // #then
    expect(response?.headers.get('cache-control')).toBe('no-store');
  });
});

describe('createRunRouter — GET /workflows', () => {
  it('serves the catalog to any authenticated actor, including read-only roles', async () => {
    // #given
    const { handle } = makeHarness();

    // #when
    const response = await handle(req('/workflows', { actor: VIEWER }));

    // #then — the response carries the SERVER-derived identity; the SPA must
    // never guess its own role from a local token table (fail-open). With no
    // exemption policy, canSelfDecide is false (SoD on).
    expect(response?.status).toBe(200);
    expect(await response?.json()).toEqual({
      workflows: [OPEN_FLOW, RESTRICTED_FLOW],
      actor: {
        id: 'vic',
        role: 'viewer',
        canSelfDecide: false,
      },
    });
  });

  it('echoes exactly the authenticated actor, per identity', async () => {
    // #given
    const { handle } = makeHarness();

    // #when
    const asAdmin = await handle(req('/workflows', { actor: ADMIN }));
    const asReviewer = await handle(req('/workflows', { actor: REVIEWER }));

    // #then
    expect(await asAdmin?.json()).toMatchObject({
      actor: { id: 'ada', role: 'admin' },
    });
    expect(await asReviewer?.json()).toMatchObject({
      actor: { id: 'ray', role: 'reviewer' },
    });
  });

  it('echoes canSelfDecide from the deployment SoD exemption policy', async () => {
    // #given — admin is exempt (the single-operator config)
    const { handle } = makeHarness({ selfDecision: { roles: ['admin'] } });

    // #when
    const asAdmin = await handle(req('/workflows', { actor: ADMIN }));
    const asReviewer = await handle(req('/workflows', { actor: REVIEWER }));
    const asViewer = await handle(req('/workflows', { actor: VIEWER }));

    // #then — only the exempt role echoes true; the SPA suppresses its
    // "server will refuse" hint accordingly
    expect(await asAdmin?.json()).toMatchObject({
      actor: { role: 'admin', canSelfDecide: true },
    });
    expect(await asReviewer?.json()).toMatchObject({
      actor: { role: 'reviewer', canSelfDecide: false },
    });
    expect(await asViewer?.json()).toMatchObject({
      actor: { role: 'viewer', canSelfDecide: false },
    });
  });

  it('never echoes canSelfDecide:true for a non-decider role, even if the policy names it', async () => {
    // #given — a nonsensical policy exempting a role that cannot decide at all
    const asBuilder = (
      await makeHarness({ selfDecision: { roles: ['builder'] } }).handle(
        req('/workflows', { actor: BUILDER }),
      )
    )?.json();
    // #given — global `true` still cannot make a viewer a self-decider
    const asViewer = (
      await makeHarness({ selfDecision: true }).handle(
        req('/workflows', { actor: VIEWER }),
      )
    )?.json();

    // #then — the hint intersects DECIDER_ROLES, so it never affirms a role
    // the decide() gate would reject regardless
    expect(await asBuilder).toMatchObject({
      actor: { role: 'builder', canSelfDecide: false },
    });
    expect(await asViewer).toMatchObject({
      actor: { role: 'viewer', canSelfDecide: false },
    });
  });
});

describe('createRunRouter — the coarse start-role gate', () => {
  it('413s a run start body before JSON parsing', async () => {
    const { handle, started } = makeHarness();

    const response = await handle(
      req('/runs', { body: 'x'.repeat(1_048_577) }),
    );

    expect(response?.status).toBe(413);
    expect(started).toEqual([]);
  });

  it.each([
    ['viewer', VIEWER],
    ['reviewer', REVIEWER],
  ])('403s a %s POSTing a run start', async (_label, actor) => {
    // #given — reviewer/viewer may inspect runs, never advance them
    const { handle, started } = makeHarness();

    // #when
    const response = await handle(
      req('/runs', { body: { workflowId: 'open-flow' }, actor }),
    );

    // #then — denied before the workflow is even resolved
    expect(response?.status).toBe(403);
    expect(started).toEqual([]);
  });

  it('404s a review-only role before the resume role gate', async () => {
    // #given — write ownership is resolved before role authorization
    const { handle, resumed } = makeHarness();

    // #when
    const response = await handle(
      req('/runs/open-flow/r1/resume', {
        body: { resumeData: { approved: true } },
        actor: REVIEWER,
      }),
    );

    // #then
    expect(response?.status).toBe(404);
    expect(resumed).toEqual([]);
  });

  it('lets a reviewer GET a run status', async () => {
    // #given
    const { handle } = makeHarness();

    // #when / #then
    expect(
      (await handle(req('/runs/open-flow/acme_r1', { actor: REVIEWER })))
        ?.status,
    ).toBe(200);
  });
});

describe('createRunRouter — per-workflow allowedRoles', () => {
  it('403s an operator starting a workflow whose meta restricts it to admin/builder', async () => {
    // #given — the operator passes the coarse gate and is stopped by the module
    const { handle, started } = makeHarness();

    // #when
    const response = await handle(
      req('/runs', {
        body: { workflowId: 'restricted-flow' },
        actor: OPERATOR,
      }),
    );

    // #then
    expect(response?.status).toBe(403);
    expect(await response?.json()).toMatchObject({
      error: "role 'operator' may not start 'restricted-flow'",
    });
    expect(started).toEqual([]);
  });

  it.each([
    ['admin', ADMIN],
    ['builder', BUILDER],
  ])('lets a %s start it', async (_label, actor) => {
    // #given
    const { handle, started } = makeHarness();

    // #when
    const response = await handle(
      req('/runs', { body: { workflowId: 'restricted-flow' }, actor }),
    );

    // #then
    expect(response?.status).toBe(200);
    expect(started).toEqual([
      {
        workflowId: 'restricted-flow',
        runId: 'generated-run-id',
        inputData: undefined,
      },
    ]);
  });

  it('403s an operator RESUMING a restricted workflow — allowedRoles binds every mutating route, not just start', async () => {
    // #given — an operator who was 403'd from starting restricted-flow must
    // not be able to drive an admin-started run to completion via resume
    const { handle, resumed } = makeHarness();

    // #when
    const response = await handle(
      req('/runs/restricted-flow/acme_r1/resume', {
        body: { resumeData: { approved: false } },
        actor: OPERATOR,
      }),
    );

    // #then — denied before the host thunk is consulted
    expect(response?.status).toBe(403);
    expect(await response?.json()).toMatchObject({
      error: "role 'operator' may not advance 'restricted-flow'",
    });
    expect(resumed).toEqual([]);
  });

  it('lets an allowed role resume the restricted workflow', async () => {
    // #given
    const { handle, resumed } = makeHarness({ resourceOwner: BUILDER });

    // #when
    const response = await handle(
      req('/runs/restricted-flow/acme_r1/resume', {
        body: { resumeData: { approved: true } },
        actor: BUILDER,
      }),
    );

    // #then
    expect(response?.status).toBe(200);
    expect(resumed).toHaveLength(1);
  });

  it('keeps restricted-workflow status reads open to reviewers', async () => {
    // #given — reviewers inspect runs they may not drive
    const { handle } = makeHarness();

    // #when / #then
    expect(
      (await handle(req('/runs/restricted-flow/acme_r1', { actor: REVIEWER })))
        ?.status,
    ).toBe(200);
  });

  it('404s another operator before narrowed workflow roles', async () => {
    // #given — the id exists but belongs to a different operator
    const { handle } = makeHarness();

    // #when
    const response = await handle(
      req('/runs/restricted-flow/acme_r1/resume', {
        body: {},
        actor: { id: 'eve', role: 'operator' },
      }),
    );

    // #then
    expect(response?.status).toBe(404);
  });
});

describe('createRunRouter — run-start application context', () => {
  it.each([
    undefined,
    {},
    { 'app.attribution': 'operator', nested: { tags: [1, true, null] } },
  ])('forwards an accepted context to policy and both start branches: %j', async (requestContext) => {
    for (const keyed of [false, true]) {
      const beforeStart = vi.fn<NonNullable<RunRouterOptions['beforeStart']>>(
        async () => {},
      );
      const start = vi.fn<RunRouterOptions['start']>(async ({ runId }) => ({
        runId,
        status: 'success',
      }));
      const { handle } = keyed
        ? keyedHarness({ beforeStart, start })
        : makeHarness({ beforeStart, start });
      const inputData = { topic: 'launch' };
      const response = await handle(
        req('/runs', {
          body: {
            workflowId: OPEN_FLOW.id,
            inputData,
            requestContext,
            ...(keyed ? { idempotencyKey: 'context-key' } : {}),
          },
        }),
      );

      expect(response?.status).toBe(200);
      expect(beforeStart).toHaveBeenCalledExactlyOnceWith(
        expect.objectContaining({
          principal: expect.objectContaining({ id: OPERATOR.id }),
        }),
        OPEN_FLOW.id,
        inputData,
        requestContext,
      );
      expect(start).toHaveBeenCalledOnce();
      expect(start.mock.calls[0]?.[0].requestContext).toEqual(requestContext);
      expect(
        Object.hasOwn(start.mock.calls[0]?.[0] ?? {}, 'requestContext'),
      ).toBe(requestContext !== undefined);
    }
  });

  it.each([
    null,
    [],
    ['value'],
    true,
    false,
    0,
    1,
    '',
    'value',
  ])('refuses a non-record context before policy: %j', async (requestContext) => {
    const beforeStart = vi.fn<NonNullable<RunRouterOptions['beforeStart']>>(
      async () => {},
    );
    const { handle, started } = makeHarness({ beforeStart });
    const response = await handle(
      req('/runs', {
        body: { workflowId: OPEN_FLOW.id, requestContext },
      }),
    );
    expect(response?.status).toBe(400);
    expect(await response?.json()).toEqual({
      error: 'requestContext must be an object',
      reason: 'reserved-context-key',
    });
    expect(beforeStart).not.toHaveBeenCalled();
    expect(started).toEqual([]);
  });

  it.each([
    ...RESERVED_EXECUTION_CONTEXT_KEYS,
    'breakwater.futureCapability',
  ])('refuses reserved application-context key %s before policy', async (key) => {
    const beforeStart = vi.fn<NonNullable<RunRouterOptions['beforeStart']>>(
      async () => {},
    );
    const { handle, started } = makeHarness({ beforeStart });
    const response = await handle(
      req('/runs', {
        body: {
          workflowId: OPEN_FLOW.id,
          requestContext: Object.fromEntries([[key, 'forged']]),
        },
      }),
    );
    expect(response?.status).toBe(400);
    expect(await response?.json()).toEqual({
      error: `requestContext may not carry the reserved key '${key}'`,
      reason: 'reserved-context-key',
    });
    expect(beforeStart).not.toHaveBeenCalled();
    expect(started).toEqual([]);
  });

  it.each([
    { actor: null, workflowId: OPEN_FLOW.id, status: 401 },
    { actor: REVIEWER, workflowId: OPEN_FLOW.id, status: 403 },
    { actor: VIEWER, workflowId: OPEN_FLOW.id, status: 403 },
    { actor: OPERATOR, workflowId: RESTRICTED_FLOW.id, status: 403 },
  ])('authenticates and authorizes before context validation: $actor $workflowId', async ({
    actor,
    workflowId,
    status,
  }) => {
    const beforeStart = vi.fn<NonNullable<RunRouterOptions['beforeStart']>>(
      async () => {},
    );
    const { handle, started } = makeHarness({ beforeStart });
    for (const requestContext of [null, { runId: 'forged' }]) {
      const response = await handle(
        req('/runs', {
          actor,
          body: { workflowId, requestContext },
        }),
      );
      expect(response?.status).toBe(status);
      expect(await response?.json()).not.toHaveProperty('reason');
    }
    expect(beforeStart).not.toHaveBeenCalled();
    expect(started).toEqual([]);
  });

  it.each([
    undefined,
    { 'app.attribution': 'accepted' },
  ])('delivers application context to an actual connector without input-data attribution: %j', async (requestContext) => {
    const execute = vi.fn<
      ConnectorConfig<
        Record<string, unknown>,
        { attribution: unknown }
      >['execute']
    >(async (_input, context) => ({
      attribution: context.requestContext?.get('app.attribution') ?? null,
    }));
    const connector = createConnector({
      id: 'inspect-attribution',
      description: 'Reads run attribution',
      inputSchema: z.record(z.string(), z.unknown()),
      outputSchema: z.object({ attribution: z.unknown() }),
      permissions: { sideEffect: 'read' },
      execute,
    });
    const host = init(
      { storage: new InMemoryStore() },
      { executionFence: 'none', startIdempotency: 'none' },
    );
    const inputSchema = z.record(z.string(), z.unknown());
    host
      .createWorkflow({
        id: OPEN_FLOW.id,
        inputSchema,
        outputSchema: z.object({ attribution: z.unknown() }),
      })
      .then(
        host.createStep({
          id: 'inspect',
          inputSchema,
          outputSchema: z.object({ attribution: z.unknown() }),
          execute: async ({ inputData, requestContext: stepContext }) =>
            invokeConnector(connector, inputData, {
              requestContext: stepContext,
            }),
        }),
      )
      .commit();
    const { handle } = makeHarness({
      start: ({
        workflowId,
        runId,
        inputData,
        requestContext: context,
        principal,
      }) =>
        host.runtime.start(workflowId, {
          runId,
          inputData,
          storedRequestContext: context,
          requestedBy: principal.id,
          requestedByKind: principal.kind,
        }),
    });
    const response = await handle(
      req('/runs', {
        body: {
          workflowId: OPEN_FLOW.id,
          requestContext,
          inputData: {
            'app.attribution': 'forged-top-level',
            requestContext: { 'app.attribution': 'forged-nested' },
          },
        },
      }),
    );
    expect(response?.status).toBe(200);
    expect(await response?.json()).toMatchObject({
      status: 'success',
      result: { attribution: requestContext?.['app.attribution'] ?? null },
    });
    expect(execute).toHaveBeenCalledOnce();
  });
});

describe('createRunRouter — POST /runs', () => {
  it('400s a malformed body and 400s a body without workflowId', async () => {
    // #given
    const { handle } = makeHarness();

    // #when / #then
    expect(
      (await handle(req('/runs', { method: 'POST', body: '{not json' })))
        ?.status,
    ).toBe(400);
    expect(
      (await handle(req('/runs', { body: { inputData: {} } })))?.status,
    ).toBe(400);
  });

  it('404s an unknown workflow', async () => {
    // #given
    const { handle } = makeHarness();

    // #when / #then
    expect(
      (await handle(req('/runs', { body: { workflowId: 'ghost' } })))?.status,
    ).toBe(404);
  });

  it('400s a client-pinned runId and mints an opaque id itself', async () => {
    // #given — a client may never choose the addressing id
    const { handle, started } = makeHarness();

    // #when — a pinned runId is rejected, not silently overridden
    const pinned = await handle(
      req('/runs', { body: { workflowId: 'open-flow', runId: 'mine' } }),
    );

    // #then
    expect(pinned?.status).toBe(400);
    expect(await pinned?.json()).toEqual({ error: 'runId is server-assigned' });
    expect(started).toEqual([]);

    // #when — a normal start uses the context's opaque server minter
    await handle(req('/runs', { body: { workflowId: 'open-flow' } }));

    // #then
    expect(started.map((entry) => entry.runId)).toEqual(['generated-run-id']);
  });

  it('lets another authorized deployment actor inspect and resume a run', async () => {
    let statusCalls = 0;
    let resumeCalls = 0;
    let resumeRequester: { id: string; kind: string } | undefined;
    const { handle } = makeHarness({
      status: async (_workflowId, runId) => {
        statusCalls += 1;
        return { runId, status: 'running' };
      },
      resume: async (
        _workflowId,
        runId,
        _body,
        requestedBy,
        requestedByKind,
      ) => {
        resumeCalls += 1;
        resumeRequester = { id: requestedBy, kind: requestedByKind };
        return { runId, status: 'success' };
      },
    });
    const beta = { id: 'eve', role: 'admin' };

    // #when / #then
    const status = await handle(
      req('/runs/open-flow/acme_r1', { actor: beta }),
    );
    expect(status?.status).toBe(200);
    const resume = await handle(
      req('/runs/open-flow/acme_r1/resume', { body: {}, actor: beta }),
    );
    expect(resume?.status).toBe(200);
    expect(statusCalls).toBe(1);
    expect(resumeCalls).toBe(1);
    expect(resumeRequester).toEqual({ id: beta.id, kind: 'human' });
  });

  it('403s an invalid authenticated role before minting a run id', async () => {
    const { handle, started } = makeHarness();

    // #when / #then
    const response = await handle(
      req('/runs', {
        body: { workflowId: 'open-flow' },
        actor: { id: 'eve', role: 'owner' },
      }),
    );
    expect(response?.status).toBe(403);
    expect(started).toEqual([]);
  });

  it('returns the bare summary when the run does not suspend', async () => {
    // #given
    const { handle, store } = makeHarness();

    // #when
    const response = await handle(
      req('/runs', { body: { workflowId: 'open-flow' } }),
    );

    // #then — nothing queued
    expect(await response?.json()).toEqual({
      runId: 'generated-run-id',
      status: 'success',
      result: { ok: true },
    });
    expect(await store.list()).toEqual([]);
  });

  it.each([
    ['no resolver', undefined],
    ['a resolver returning undefined', () => undefined],
  ] as const)('attributes a suspension approval to the starter with %s', async (_label, resolveRunRequester) => {
    // #given — the bridge's SoD contract: whoever advanced the run is the
    // requester, so they cannot also decide it
    const { handle, store } = makeHarness({
      resolveRunRequester,
      start: async ({ runId, principal }) => ({
        ...suspendedSummary(runId),
        requestedBy: principal.id,
        requestedByKind: principal.kind,
      }),
    });

    // #when
    const response = await handle(
      req('/runs', { body: { workflowId: 'open-flow' }, actor: OPERATOR }),
    );

    // #then
    expect(response?.status).toBe(200);
    expect(await response?.json()).toMatchObject({
      status: 'suspended',
      approval: {
        workflowId: 'open-flow',
        stepPath: ['gate'],
        suspendedAt: 1717,
        connectors: ['deployer'],
        requestedBy: OPERATOR.id,
        requestedByKind: 'human',
      },
    });
    const records = await store.list({ status: 'pending' });
    expect(records).toHaveLength(1);
    expect(records[0]).not.toHaveProperty('onBehalfOf');
  });

  it('the starting actor cannot decide the approval their own start queued', async () => {
    // #given — an admin (holding both CAN_CREATE and CAN_REVIEW) starts a run
    // that suspends
    const { handle, service, store } = makeHarness({
      start: async ({ runId }) => suspendedSummary(runId),
    });
    await handle(
      req('/runs', { body: { workflowId: 'open-flow' }, actor: ADMIN }),
    );
    const [queued] = await store.list({ status: 'pending' });

    // #when / #then — separation of duties fires on the forced attribution
    await expect(
      service.decide(
        queued?.id ?? '',
        { decision: 'approve' },
        { id: ADMIN.id, role: 'admin' },
      ),
    ).rejects.toThrow(/cannot decide their own approval/);
  });

  it('files an operator-started approval on behalf of the human and blocks their decision', async () => {
    const { handle, approvals, resources, store } = makeHarness({
      resolveRunRequester: () => RUN_REQUESTER,
      start: async ({ principal, runId, runRequester }) => ({
        ...suspendedSummary(runId),
        requestedBy: principal.id,
        requestedByKind: principal.kind,
        runRequester,
      }),
    });
    const response = await handle(
      req('/runs', { body: { workflowId: OPEN_FLOW.id } }),
    );
    expect(response?.status).toBe(200);
    const [approval] = await store.list({ status: 'pending' });
    if (!approval) throw new Error('approval missing');
    expect(approval).toMatchObject({
      requestedBy: OPERATOR.id,
      requestedByKind: 'human',
      onBehalfOf: 'human-1',
    });
    expect(await resources.owner('run', approval.runId)).toEqual({
      kind: 'human',
      id: OPERATOR.id,
    });
    const status = await handle(
      req(`/runs/${OPEN_FLOW.id}/${approval.runId}`, {
        actor: { id: RUN_REQUESTER.id, role: 'operator' },
      }),
    );
    expect(status?.status).toBe(404);

    const decide = (actor: ReqActor) =>
      approvals(
        req(`/api/approvals/${approval.id}/decide`, {
          actor,
          body: { decision: 'approve' },
        }),
      );
    const denied = await decide({ id: RUN_REQUESTER.id, role: 'reviewer' });
    expect(denied?.status).toBe(403);
    expect(await denied?.json()).toMatchObject({
      error: expect.stringContaining('separation of duties'),
    });
    const approved = await decide({ id: 'reviewer-2', role: 'reviewer' });
    expect(approved?.status).toBe(200);
    expect(await approved?.json()).toMatchObject({
      record: { status: 'approved', decidedBy: 'reviewer-2' },
    });
  });

  it('still blocks an admin starter from deciding an on-behalf approval', async () => {
    const { handle, approvals, store } = makeHarness({
      resolveRunRequester: () => RUN_REQUESTER,
      start: async ({ runId, runRequester }) => ({
        ...suspendedSummary(runId),
        runRequester,
      }),
    });
    const response = await handle(
      req('/runs', { actor: ADMIN, body: { workflowId: OPEN_FLOW.id } }),
    );
    expect(response?.status).toBe(200);
    const [approval] = await store.list({ status: 'pending' });
    if (!approval) throw new Error('approval missing');
    expect(approval).toMatchObject({
      requestedBy: ADMIN.id,
      onBehalfOf: 'human-1',
    });

    const denied = await approvals(
      req(`/api/approvals/${approval.id}/decide`, {
        actor: ADMIN,
        body: { decision: 'approve' },
      }),
    );
    expect(denied?.status).toBe(403);
    expect(await denied?.json()).toMatchObject({
      error: expect.stringContaining('separation of duties'),
    });
  });

  it.each([
    'runRequester',
    'requestedBy',
    'requestedByKind',
  ])('refuses the caller-supplied %s field before starting', async (field) => {
    const { handle, started } = makeHarness();
    const response = await handle(
      req('/runs', { body: { workflowId: OPEN_FLOW.id, [field]: null } }),
    );
    expect(response?.status).toBe(400);
    expect(started).toEqual([]);
  });

  it('refuses a resolved requester for a builder by default', async () => {
    const { handle, started } = makeHarness({
      resolveRunRequester: () => RUN_REQUESTER,
    });
    const response = await handle(
      req('/runs', { actor: BUILDER, body: { workflowId: OPEN_FLOW.id } }),
    );
    expect(response?.status).toBe(403);
    expect(await response?.json()).toMatchObject({
      reason: 'run-requester-not-permitted',
    });
    expect(started).toEqual([]);
  });

  it.each([
    null,
    undefined,
  ])('starts without a requester when a builder resolves %s', async (requester) => {
    const start = vi.fn<RunRouterOptions['start']>(async ({ runId }) => ({
      runId,
      status: 'success',
    }));
    const { handle } = makeHarness({
      resolveRunRequester: () => requester,
      start,
    });

    const response = await handle(
      req('/runs', { actor: BUILDER, body: { workflowId: OPEN_FLOW.id } }),
    );

    expect(response?.status).toBe(200);
    expect(start).toHaveBeenCalledOnce();
    expect(start.mock.calls[0]?.[0]).not.toHaveProperty('runRequester');
  });

  it('allows a configured builder to resolve a requester after body parsing and before start policy', async () => {
    const resolveRunRequester = vi.fn<
      NonNullable<RunRouterOptions['resolveRunRequester']>
    >(async (context, request, target) => {
      expect(context.actor).toEqual(BUILDER);
      expect(request.bodyUsed).toBe(true);
      expect(target).toEqual({ workflowId: OPEN_FLOW.id });
      return RUN_REQUESTER;
    });
    const { handle, store } = makeHarness({
      resolveRunRequester,
      runRequesterRoles: ['builder'],
      beforeStart: async () => {
        expect(resolveRunRequester).toHaveBeenCalledOnce();
      },
      start: async ({ runId, runRequester }) => ({
        ...suspendedSummary(runId),
        runRequester,
      }),
    });
    const response = await handle(
      req('/runs', { actor: BUILDER, body: { workflowId: OPEN_FLOW.id } }),
    );
    expect(response?.status).toBe(200);
    expect(await store.list({ status: 'pending' })).toMatchObject([
      { requestedBy: BUILDER.id, onBehalfOf: 'human-1' },
    ]);
  });

  it.each([
    { kind: 'service', id: 'human-1' },
    { kind: 'agent', id: 'human-1' },
    { kind: 'system', id: 'human-1' },
    { kind: 'human', id: 'x'.repeat(201) },
  ])('returns 500 for an invalid $kind resolver result without starting', async (requester) => {
    const logged = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      const { handle, started } = makeHarness({
        resolveRunRequester: () => requester as RunRequester,
      });
      const response = await handle(
        req('/runs', { body: { workflowId: OPEN_FLOW.id } }),
      );
      expect(response?.status).toBe(500);
      expect(await response?.json()).toMatchObject({
        reason: 'run-requester-invalid',
      });
      expect(started).toEqual([]);
      expect(logged).toHaveBeenCalledWith(
        expect.stringContaining('run-requester-invalid'),
        expect.any(Error),
      );
    } finally {
      logged.mockRestore();
    }
  });

  it('returns a fixed 500 and skips initial filing when start drops the requester', async () => {
    const logged = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      const { handle, store } = makeHarness({
        resolveRunRequester: () => RUN_REQUESTER,
        start: async ({ runId }) => suspendedSummary(runId),
      });

      const response = await handle(
        req('/runs', { body: { workflowId: OPEN_FLOW.id } }),
      );

      expect(response?.status).toBe(500);
      expect(await response?.json()).toEqual({
        error: 'internal error',
        reason: 'run-requester-not-recorded',
      });
      expect(await store.list({ status: 'pending' })).toEqual([]);
      expect(logged).toHaveBeenCalledExactlyOnceWith(expect.any(String));
      expect(JSON.parse(String(logged.mock.calls[0]?.[0]))).toEqual({
        type: 'run-requester-not-recorded',
        workflowId: 'open-flow',
        runId: 'generated-run-id',
      });
    } finally {
      logged.mockRestore();
    }
  });

  it('returns 503 when the resolver throws and starts nothing', async () => {
    const { handle, started } = makeHarness({
      resolveRunRequester: () => {
        throw new RunRouteError(409, 'identity lookup failed');
      },
    });
    const response = await handle(
      req('/runs', { body: { workflowId: OPEN_FLOW.id } }),
    );
    expect(response?.status).toBe(503);
    expect(await response?.json()).toEqual({ error: 'internal error' });
    expect(started).toEqual([]);
  });

  it('returns a committed suspended run when initial filing fails and heals with its durable requester', async () => {
    let persisted: RunSummary | undefined;
    const { handle, service, store } = makeHarness({
      resourceOwner: ADMIN,
      approvalCreateFailures: 1,
      resolveRunRequester: () => RUN_REQUESTER,
      start: async ({ runId, principal, runRequester }) => {
        persisted = {
          ...suspendedSummary(runId),
          requestedBy: principal.id,
          requestedByKind: principal.kind,
          runRequester,
        };
        return persisted;
      },
      status: async () => persisted,
      reconcileApprovals: reconcileApprovalsOnStatus(SYSTEM.id),
    });

    const started = await handle(
      req('/runs', { body: { workflowId: 'open-flow' }, actor: ADMIN }),
    );

    expect(started?.status).toBe(200);
    expect(await started?.json()).toMatchObject({
      runId: 'generated-run-id',
      status: 'suspended',
      requestedBy: ADMIN.id,
    });
    expect(await store.list({ status: 'pending' })).toEqual([]);

    const status = await handle(
      req('/runs/open-flow/generated-run-id', { actor: REVIEWER }),
    );
    expect(status?.status).toBe(200);
    const [healed] = await store.list({ status: 'pending' });
    expect(healed).toMatchObject({
      requestedBy: ADMIN.id,
      onBehalfOf: 'human-1',
    });
    await expect(
      service.decide(
        healed?.id ?? '',
        { decision: 'approve' },
        { id: ADMIN.id, role: 'admin' },
      ),
    ).rejects.toThrow(/cannot decide their own approval/);
  });
});

describe('createRunRouter — run input nested past 256 levels', () => {
  const LEVELS = 100_000;
  /** Nesting far past the depth the JSON serializer handles. */
  const deep = `${'['.repeat(LEVELS)}${']'.repeat(LEVELS)}`;
  /** A host `start` that serializes the run input, as the run object topology does. */
  const serializing: RunRouterOptions['start'] = async ({
    runId,
    inputData,
    requestContext,
    deadlineMs,
  }) => {
    JSON.stringify({ inputData, requestContext, deadlineMs });
    return { runId, status: 'success' };
  };

  it.each([
    ['inputData', `{"workflowId":"open-flow","inputData":${deep}}`],
    [
      'a requestContext value',
      `{"workflowId":"open-flow","requestContext":{"app":${deep}}}`,
    ],
    ['deadlineMs', `{"workflowId":"open-flow","deadlineMs":${deep}}`],
  ])('answers 400 for %s nested that deep and starts nothing', async (_, body) => {
    // #given a host whose start serializes its input
    const start = vi.fn(serializing);
    const { handle } = makeHarness({ start });

    // #when a start arrives whose body nests far past the serializer's depth
    const response = await handle(req('/runs', { body }));

    // #then it is refused as a bad request before the host start
    expect(response?.status).toBe(400);
    expect(start).not.toHaveBeenCalled();
  });

  it.each([
    ['inputData', '257 levels', JSON.stringify(nestedArray(257))],
    ['inputData', 'far past the serializer depth', deep],
    ['deadlineMs', 'far past the serializer depth', deep],
  ])('claims no reservation for a keyed start whose %s nests %s', async (field, _, value) => {
    // #given a keyed host whose start serializes its input
    const start = vi.fn(serializing);
    const { handle, store } = keyedHarness({ start });

    // #when a keyed start arrives whose field nests past 256 levels
    const response = await handle(
      req('/runs', {
        body: `{"workflowId":"open-flow","idempotencyKey":"deep-key","${field}":${value}}`,
      }),
    );

    // #then it is refused as a bad request, and the key stays unreserved
    expect(response?.status).toBe(400);
    expect(start).not.toHaveBeenCalled();
    await expect(store.read('deep-key')).resolves.toBeUndefined();
  });

  it('starts a run whose input nests exactly 256 levels deep', async () => {
    // #given a host
    const { handle, started } = makeHarness();

    // #when a start arrives whose input nests 256 levels
    const response = await handle(
      req('/runs', {
        body: `{"workflowId":"open-flow","inputData":${JSON.stringify(nestedArray(256))}}`,
      }),
    );

    // #then it starts
    expect(response?.status).toBe(200);
    expect(started).toHaveLength(1);
  });

  it.each([
    ['resumeData', `{"step":"gate","resumeData":${deep}}`],
    ['step', `{"step":${deep}}`],
    ['deadlineMs', `{"step":"gate","deadlineMs":${deep}}`],
    ['expectedSuspension', `{"step":"gate","expectedSuspension":${deep}}`],
    ['a field the router does not read', `{"step":"gate","note":${deep}}`],
  ])('answers 400 for a resume whose %s nests that deep and resumes nothing', async (_, body) => {
    // #given a host and a run its caller owns
    const { handle, resumed } = makeHarness();

    // #when a resume arrives whose body field nests far past the
    // serializer's depth
    const response = await handle(req('/runs/open-flow/r1/resume', { body }));

    // #then it is refused as a bad request before the host resume
    expect(response?.status).toBe(400);
    expect(resumed).toEqual([]);
  });
});

describe('createRunRouter — POST resume-paused', () => {
  const body = { expectedGeneration: 3 };

  it.each([
    ['write ownership', 'open-flow', REVIEWER, OPERATOR, 404],
    ['start role', 'open-flow', REVIEWER, REVIEWER, 403],
    ['workflow roles', 'restricted-flow', OPERATOR, OPERATOR, 403],
  ] as const)('enforces %s before forwarding a restart', async (_gate, workflow, actor, resourceOwner, status) => {
    const resumePaused = vi.fn<NonNullable<RunRouterOptions['resumePaused']>>();
    const { handle } = makeHarness({ resumePaused, resourceOwner });
    expect(
      (await handle(req(`/runs/${workflow}/r1/resume-paused`, { body, actor })))
        ?.status,
    ).toBe(status);
    expect(resumePaused).not.toHaveBeenCalled();
  });

  it.each([
    {},
    { expectedGeneration: 0 },
    { expectedGeneration: 1.5 },
    { expectedGeneration: Number.MAX_SAFE_INTEGER + 1 },
    { expectedGeneration: '3' },
    '{',
  ])('rejects an invalid restart body before forwarding it', async (invalid) => {
    const resumePaused = vi.fn<NonNullable<RunRouterOptions['resumePaused']>>();
    const { handle } = makeHarness({ resumePaused });
    expect(
      (await handle(req('/runs/open-flow/r1/resume-paused', { body: invalid })))
        ?.status,
    ).toBe(400);
    expect(resumePaused).not.toHaveBeenCalled();
  });

  it('forwards a validated generation with the authenticated principal', async () => {
    const resumePaused = vi.fn<NonNullable<RunRouterOptions['resumePaused']>>(
      async () => ({
        runId: 'r1',
        status: 'success',
      }),
    );
    const { handle } = makeHarness({ resumePaused });
    const response = await handle(
      req('/runs/open-flow/r1/resume-paused', {
        body: { ...body, requestedBy: 'different-principal' },
      }),
    );

    expect(response?.status).toBe(200);
    expect(resumePaused).toHaveBeenCalledWith(
      'open-flow',
      'r1',
      humanPrincipal({ id: OPERATOR.id, role: 'operator' }),
      body,
    );
    await expect(response?.json()).resolves.toMatchObject({
      status: 'success',
    });
  });

  it('applies the host resume policy before forwarding a restart', async () => {
    const resumePaused = vi.fn<NonNullable<RunRouterOptions['resumePaused']>>();
    const { handle } = makeHarness({
      resumePaused,
      beforeResume: async () => {
        throw new RunRouteError(403, 'denied');
      },
    });
    const response = await handle(
      req('/runs/open-flow/r1/resume-paused', { body }),
    );
    expect(response?.status).toBe(403);
    expect(resumePaused).not.toHaveBeenCalled();
  });
});

describe('createRunRouter — POST pause', () => {
  const body = { reason: 'operator requested a hold', holdsSchedule: true };

  it.each([
    ['write ownership', 'open-flow', REVIEWER, OPERATOR, 404],
    ['start role', 'open-flow', REVIEWER, REVIEWER, 403],
    ['workflow roles', 'restricted-flow', OPERATOR, OPERATOR, 403],
  ] as const)('enforces %s before forwarding a pause', async (_gate, workflow, actor, resourceOwner, status) => {
    const pause = vi.fn<NonNullable<RunRouterOptions['pause']>>();
    const { handle } = makeHarness({ pause, resourceOwner });
    expect(
      (await handle(req(`/runs/${workflow}/r1/pause`, { body, actor })))
        ?.status,
    ).toBe(status);
    expect(pause).not.toHaveBeenCalled();
  });

  it.each([
    {},
    { reason: '' },
    { reason: 'r'.repeat(501) },
    { reason: 'valid', holdsSchedule: 'true' },
    '{',
  ])('rejects an invalid pause body before forwarding it', async (invalid) => {
    const pause = vi.fn<NonNullable<RunRouterOptions['pause']>>();
    const { handle } = makeHarness({ pause });
    expect(
      (await handle(req('/runs/open-flow/r1/pause', { body: invalid })))
        ?.status,
    ).toBe(400);
    expect(pause).not.toHaveBeenCalled();
  });

  it('forwards a valid pause with the authenticated principal', async () => {
    const pause = vi.fn<NonNullable<RunRouterOptions['pause']>>(async () => ({
      runId: 'r1',
      status: 'running',
      pauseGeneration: 1,
    }));
    const { handle } = makeHarness({ pause });
    const response = await handle(
      req('/runs/open-flow/r1/pause', {
        body: { ...body, requestedBy: 'different-principal' },
      }),
    );

    expect(response?.status).toBe(200);
    expect(pause).toHaveBeenCalledWith(
      'open-flow',
      'r1',
      humanPrincipal({ id: OPERATOR.id, role: 'operator' }),
      body,
    );
    await expect(response?.json()).resolves.toMatchObject({
      pauseGeneration: 1,
    });
  });

  it('preserves the committed pause generation and projects the principal on a public read', async () => {
    const { handle } = makeHarness({
      status: async () =>
        publicRunSummary(
          {
            runId: 'r1',
            status: 'paused',
            pauseRequestedAt: 111,
            pausedAt: 222,
            pausedBy: { kind: 'human', id: OPERATOR.id, role: OPERATOR.role },
            pauseReason: body.reason,
            pauseGeneration: 3,
          },
          'r1',
        ),
    });
    const response = await handle(req('/runs/open-flow/r1'));

    expect(response?.status).toBe(200);
    await expect(response?.json()).resolves.toEqual({
      runId: 'r1',
      status: 'paused',
      pauseRequestedAt: 111,
      pausedAt: 222,
      pausedBy: { kind: 'human', id: OPERATOR.id },
      pauseReason: body.reason,
      pauseGeneration: 3,
    });
  });
});

describe('createRunRouter — POST terminate', () => {
  it('maps a direct lifecycle dispute to a structured 409 response', async () => {
    const { handle } = makeHarness({
      terminate: async () => {
        throw new RunLifecycleBlockedError({
          code: 'DISPUTED_SETTLEMENT',
          message:
            'run termination is blocked while an economic operation is disputed',
        });
      },
    });

    const response = await handle(
      req('/runs/open-flow/acme_r1/terminate', { method: 'POST' }),
    );

    expect(response?.status).toBe(409);
    await expect(response?.json()).resolves.toEqual({
      error:
        'run termination is blocked while an economic operation is disputed',
      reason: {
        code: 'DISPUTED_SETTLEMENT',
        message:
          'run termination is blocked while an economic operation is disputed',
      },
    });
  });

  it('maps a direct terminal conflict to 409', async () => {
    const { handle } = makeHarness({
      terminate: async () => {
        throw new RunTerminalConflictError('open-flow', 'acme_r1', 'success');
      },
    });

    const response = await handle(
      req('/runs/open-flow/acme_r1/terminate', { method: 'POST' }),
    );

    expect(response?.status).toBe(409);
    await expect(response?.json()).resolves.toEqual({
      error:
        "run 'acme_r1' of workflow 'open-flow' is already terminal with status 'success'",
      reason: {
        code: 'RUN_TERMINAL_CONFLICT',
        conflict: 'terminal',
        runStatus: 'success',
      },
    });
  });

  it('answers 202 while the host has to settle the close', async () => {
    const summary = {
      runId: 'acme_r1',
      status: 'suspended' as const,
      closePending: {
        status: 'cancelled' as const,
        requestedAt: 1_000,
        invocations: [
          {
            invocationId: 'invocation-1',
            permitGeneration: 1,
            dispatchEpoch: 1,
            deadlineAt: 9_000,
            expired: false,
          },
        ],
      },
    };
    const { handle } = makeHarness({ terminate: async () => summary });

    const response = await handle(
      req('/runs/open-flow/acme_r1/terminate', { method: 'POST' }),
    );

    expect(response?.status).toBe(202);
    expect(await response?.json()).toEqual(summary);
  });

  it('dispatches live terminate for the reserved owner', async () => {
    const runId = 'reserved-run';
    const terminate = vi.fn(async () => ({
      runId,
      status: 'cancelled' as const,
    }));
    const { handle, resources } = makeHarness({ terminate });
    await resources.reserveAll(
      [{ kind: 'run', resourceId: runId }],
      { kind: 'human', id: OPERATOR.id },
      'start-token',
    );

    const response = await handle(
      req(`/runs/open-flow/${runId}/terminate`, { method: 'POST' }),
    );

    expect(response?.status).toBe(200);
    expect(terminate).toHaveBeenCalledWith(
      'open-flow',
      runId,
      expect.objectContaining({ kind: 'human', id: OPERATOR.id }),
      false,
    );
    expect((await handle(req(`/runs/open-flow/${runId}`)))?.status).toBe(404);
  });

  it('dispatches live terminate when the owner commits between ownership reads', async () => {
    const runId = 'committing-run';
    const terminate = vi.fn(async () => ({
      runId,
      status: 'cancelled' as const,
    }));
    const { handle, resources } = makeHarness({ terminate });
    await resources.reserveAll(
      [{ kind: 'run', resourceId: runId }],
      { kind: 'human', id: OPERATOR.id },
      'start-token',
    );
    resources.reservedOwner = async () => {
      await resources.settleReservation('start-token', []);
      return undefined;
    };

    const response = await handle(
      req(`/runs/open-flow/${runId}/terminate`, { method: 'POST' }),
    );

    expect(response?.status).toBe(200);
    expect(terminate).toHaveBeenCalledWith(
      'open-flow',
      runId,
      expect.objectContaining({ kind: 'human', id: OPERATOR.id }),
      false,
    );
  });

  it('uses owner-DO replay authorization only after ownership is gone and keeps unrelated callers opaque', async () => {
    const terminate = vi.fn(
      async (
        _workflowId: string,
        runId: string,
        principal: { id: string },
        _replayOnly: boolean,
      ): Promise<RunSummary> => {
        if (principal.id !== OPERATOR.id || runId !== 'acme_r1') {
          throw new UnknownRunError('open-flow', runId);
        }
        return {
          runId,
          status: 'cancelled',
          errorEnvelope: { code: 'CANCELLED', message: 'run was cancelled' },
        };
      },
    );
    const { handle, resources } = makeHarness({ terminate });

    const owned = await handle(
      req('/runs/open-flow/acme_r1/terminate', { method: 'POST' }),
    );
    expect(owned?.status).toBe(200);
    expect(terminate).toHaveBeenLastCalledWith(
      'open-flow',
      'acme_r1',
      expect.objectContaining({ kind: 'human', id: OPERATOR.id }),
      false,
    );

    await expect(
      resources.release('run', 'acme_r1', {
        kind: 'human',
        id: OPERATOR.id,
      }),
    ).resolves.toBe(true);
    const replay = await handle(
      req('/runs/open-flow/acme_r1/terminate', { method: 'POST' }),
    );
    expect(replay?.status).toBe(200);
    expect(await replay?.json()).toEqual({
      runId: 'acme_r1',
      status: 'cancelled',
      errorEnvelope: { code: 'CANCELLED', message: 'run was cancelled' },
    });
    expect(terminate).toHaveBeenLastCalledWith(
      'open-flow',
      'acme_r1',
      expect.objectContaining({ kind: 'human', id: OPERATOR.id }),
      true,
    );

    const unrelated = await handle(
      req('/runs/open-flow/acme_r1/terminate', {
        method: 'POST',
        actor: { id: 'eve', role: 'operator' },
      }),
    );
    expect(unrelated?.status).toBe(404);
    expect(await unrelated?.json()).toEqual({
      error: "no run 'acme_r1' found for workflow 'open-flow'",
    });
    expect(terminate).toHaveBeenLastCalledWith(
      'open-flow',
      'acme_r1',
      expect.objectContaining({ kind: 'human', id: 'eve' }),
      true,
    );

    const missing = await handle(
      req('/runs/open-flow/missing-run/terminate', { method: 'POST' }),
    );
    expect(missing?.status).toBe(404);
    expect(terminate).toHaveBeenLastCalledWith(
      'open-flow',
      'missing-run',
      expect.objectContaining({ kind: 'human', id: OPERATOR.id }),
      true,
    );
  });
});

describe('createRunRouter — GET status and POST resume', () => {
  it('404s a status read for a workflow this host never registered', async () => {
    // #given — the start route checked the catalog; the passthrough routes
    // must too, or they answer for ids the host does not host
    const { handle } = makeHarness();

    // #when
    const response = await handle(req('/runs/ghost/r1'));

    // #then
    expect(response?.status).toBe(404);
    expect(await response?.json()).toMatchObject({
      error: "unknown workflow 'ghost'",
    });
  });

  it('404s an unknown run', async () => {
    // #given
    const { handle } = makeHarness({ status: async () => undefined });

    // #when / #then
    expect((await handle(req('/runs/open-flow/acme_r1')))?.status).toBe(404);
  });

  it('passes the resume body straight through, carrying no grants', async () => {
    // #given
    const { handle, resumed } = makeHarness();

    // #when
    const response = await handle(
      req('/runs/open-flow/acme_r1/resume', {
        body: { step: ['gate'], resumeData: { approved: true } },
      }),
    );

    // #then — the route is a transport; capability comes only from the
    // server-derived grant the runtime mints per leg
    expect(response?.status).toBe(200);
    expect(resumed).toEqual([
      {
        workflowId: 'open-flow',
        runId: 'acme_r1',
        body: { step: ['gate'], resumeData: { approved: true } },
      },
    ]);
  });

  it('treats a malformed resume body as an empty one', async () => {
    // #given — matches the DO's own readJson behavior
    const { handle, resumed } = makeHarness();

    // #when
    await handle(
      req('/runs/open-flow/acme_r1/resume', {
        method: 'POST',
        body: '{not json',
      }),
    );

    // #then
    expect(resumed[0]?.body).toEqual({});
  });

  it('404s an unknown subroute and a wrong method', async () => {
    // #given
    const { handle } = makeHarness();

    // #when / #then
    expect(
      (await handle(req('/runs/open-flow/acme_r1/bogus', { method: 'POST' })))
        ?.status,
    ).toBe(404);
    expect((await handle(req('/runs/open-flow/acme_r1/resume')))?.status).toBe(
      404,
    );
  });
});

describe('createRunRouter — reconcileApprovals self-healing hook', () => {
  it('invokes reconcileApprovals when a status read reports the run suspended', async () => {
    // #given
    const calls: Array<{ workflowId: string; runId: string }> = [];
    const { handle } = makeHarness({
      status: async (_workflowId, runId) => suspendedSummary(runId),
      reconcileApprovals: async (_context, workflowId, summary) => {
        calls.push({ workflowId, runId: summary.runId });
      },
    });

    // #when
    const response = await handle(req('/runs/open-flow/acme_r1'));

    // #then — the status projection itself is unaffected...
    expect(response?.status).toBe(200);
    expect(await response?.json()).toMatchObject({ status: 'suspended' });
    // ...and the hook ran, told which run to check
    expect(calls).toEqual([{ workflowId: 'open-flow', runId: 'acme_r1' }]);
  });

  it('does not invoke reconcileApprovals for a non-suspended status', async () => {
    // #given — the default status thunk reports 'running'
    const calls: unknown[] = [];
    const { handle } = makeHarness({
      reconcileApprovals: async () => {
        calls.push(1);
      },
    });

    // #when
    await handle(req('/runs/open-flow/acme_r1'));

    // #then
    expect(calls).toEqual([]);
  });

  it('leaves status() behavior unchanged when reconcileApprovals is absent (the default)', async () => {
    // #given — no reconcileApprovals option at all, matching every other
    // status test in this file
    const { handle } = makeHarness({
      status: async (_workflowId, runId) => suspendedSummary(runId),
    });

    // #when
    const response = await handle(req('/runs/open-flow/acme_r1'));

    // #then
    expect(response?.status).toBe(200);
    expect(await response?.json()).toMatchObject({ status: 'suspended' });
  });

  it('a throwing reconcileApprovals is logged, not surfaced — a broken reconcile must not break status reads', async () => {
    // #given
    const { handle } = makeHarness({
      status: async (_workflowId, runId) => suspendedSummary(runId),
      reconcileApprovals: async () => {
        throw new Error('reconcile boom');
      },
    });
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});

    // #when
    const response = await handle(req('/runs/open-flow/acme_r1'));

    // #then — the read still succeeds...
    expect(response?.status).toBe(200);
    expect(await response?.json()).toMatchObject({ status: 'suspended' });
    // ...and the failure was logged for an operator, not swallowed silently
    expect(
      errorSpy.mock.calls.some(([line]) => {
        const text = String(line);
        return (
          text.includes('reconcile-error') && text.includes('reconcile boom')
        );
      }),
    ).toBe(true);
    errorSpy.mockRestore();
  });
});

describe('createRunRouter — error mapping', () => {
  it('surfaces a host RunRouteError with its own status', async () => {
    // #given — a DO stub answered non-ok; the DO already chose the status
    const { handle } = makeHarness({
      start: async () => {
        throw new RunRouteError(409, 'run already exists');
      },
    });

    // #when
    const response = await handle(
      req('/runs', { body: { workflowId: 'open-flow' } }),
    );

    // #then
    expect(response?.status).toBe(409);
    expect(await response?.json()).toEqual({ error: 'run already exists' });
  });

  it.each([
    [
      'UnknownRunError -> 404',
      new UnknownRunError('open-flow', 'r1'),
      404,
      undefined,
    ],
    [
      'RunNotSuspendedError -> 409',
      new RunNotSuspendedError('open-flow', 'r1', 'success'),
      409,
      { code: 'RUN_NOT_SUSPENDED' },
    ],
    [
      'InvalidRunRequestError -> 400',
      new InvalidRunRequestError('bad step'),
      400,
      undefined,
    ],
    [
      'RunStateUnreadableError -> 503',
      new RunStateUnreadableError('open-flow', 'r1'),
      503,
      { code: 'RUN_STATE_UNREADABLE' },
    ],
    [
      'RunSettledConflictError -> 409',
      new RunSettledConflictError('open-flow', 'r1'),
      409,
      undefined,
    ],
  ])('maps %s', async (_label, error, status, reason) => {
    // #given — an in-process host throws the do-runner's typed errors
    const { handle } = makeHarness({
      resume: async () => {
        throw error;
      },
    });

    // #when
    const response = await handle(
      req('/runs/open-flow/acme_r1/resume', { body: {} }),
    );

    // #then
    expect(response?.status).toBe(status);
    const body = (await response?.json()) as { reason?: unknown } | undefined;
    expect(body?.reason).toEqual(reason);
  });

  it.each([
    new Error('private storage detail'),
    'private callback detail',
    { backend: 'private storage detail' },
  ])('redacts an unexpected handler failure (%j)', async (error) => {
    const { handle } = makeHarness({
      status: async () => {
        throw error;
      },
    });
    const logged = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      const response = await handle(req('/runs/open-flow/acme_r1'));
      expect(response?.status).toBe(500);
      expect(response?.headers.get('content-type')).toBe('application/json');
      expect(response?.headers.get('cache-control')).toBe('no-store');
      expect(await response?.json()).toEqual({ error: 'internal error' });
      expect(logged).toHaveBeenCalledWith(
        JSON.stringify({
          type: 'route-internal-error',
          route: 'runs',
          error: error instanceof Error ? error.message : String(error),
        }),
        error,
      );
    } finally {
      logged.mockRestore();
    }
  });

  it('returns the generic handler response when logging throws', async () => {
    const { handle } = makeHarness({
      status: async () => {
        throw new Error('private storage detail');
      },
    });
    const logged = vi.spyOn(console, 'error').mockImplementation(() => {
      throw new Error('diagnostic sink unavailable');
    });
    try {
      const response = await handle(req('/runs/open-flow/acme_r1'));
      expect(response?.status).toBe(500);
      expect(await response?.json()).toEqual({ error: 'internal error' });
    } finally {
      logged.mockRestore();
    }
  });

  it.each([
    [503, new RunRouteError(503, 'retry later', { code: 'HOST_BUSY' })],
    [503, new ExecutionFencedError('draining')],
    [
      409,
      new RunLifecycleBlockedError({
        code: 'DISPUTED_SETTLEMENT',
        message:
          'run termination is blocked while an economic operation is disputed',
      }),
    ],
  ] as const)('preserves a typed status %s and its reason', async (status, error) => {
    const { handle } = makeHarness({
      status: async () => {
        throw error;
      },
    });
    const response = await handle(req('/runs/open-flow/acme_r1'));
    expect(response?.status).toBe(status);
    expect(await response?.json()).toEqual({
      error: error.message,
      reason: error.reason,
    });
  });

  describe('a run object answering a failure', () => {
    const STORAGE_FAULT =
      'D1_ERROR: connect ECONNREFUSED 10.0.7.4:5432 db=acme-prod';
    const conflict = new RunTerminalConflictError(
      'open-flow',
      'acme_r1',
      'success',
    );

    function statusThrough(answer: () => Response) {
      const fetch = vi.fn(async () => answer());
      const topology = createDoRunTopology(
        { idFromName: (name: string) => name, get: () => ({ fetch }) },
        TEST_DEPLOYMENT_IDENTITY_SECRET,
      );
      return makeHarness({ status: topology.status });
    }

    it.each<[string, () => Response, number, unknown]>([
      [
        'an unclassified failure',
        () => doErrorResponse(new Error(STORAGE_FAULT)),
        500,
        { error: 'internal error' },
      ],
      [
        'a deployment identity failure',
        () => doErrorResponse(new DeploymentIdentityError(STORAGE_FAULT)),
        503,
        { error: 'internal error' },
      ],
      [
        'a terminal conflict',
        () => doErrorResponse(conflict),
        409,
        {
          error: conflict.message,
          reason: {
            code: 'RUN_TERMINAL_CONFLICT',
            conflict: 'terminal',
            runStatus: 'success',
          },
        },
      ],
    ])('answers %s read through a run object stub with its status and no fault detail', async (_label, answer, status, body) => {
      // #given
      const { handle } = statusThrough(answer);
      const logged = vi.spyOn(console, 'error').mockImplementation(() => {});
      try {
        // #when
        const response = await handle(req('/runs/open-flow/acme_r1'));

        // #then
        expect(response?.status).toBe(status);
        const text = (await response?.text()) ?? '';
        expect(JSON.parse(text)).toEqual(body);
        expect(text).not.toContain(STORAGE_FAULT);
      } finally {
        logged.mockRestore();
      }
    });

    it.each<[string, number, unknown]>([
      ['5xx', 503, { error: 'internal error' }],
      ['4xx', 409, { error: 'run request failed with status 409' }],
    ])('keeps the status of a non-JSON %s answer', async (_label, status, body) => {
      // #given
      const { handle } = statusThrough(
        () => new Response('error code: 1102', { status }),
      );
      const logged = vi.spyOn(console, 'error').mockImplementation(() => {});
      try {
        // #when
        const response = await handle(req('/runs/open-flow/acme_r1'));

        // #then
        expect(response?.status).toBe(status);
        expect(await response?.json()).toEqual(body);
      } finally {
        logged.mockRestore();
      }
    });
  });

  it('answers a deployment identity failure thrown in process with 503 and a generic message', async () => {
    // #given
    const fault = 'deployment tag acme-prod does not match binding DB';
    const { handle } = makeHarness({
      status: async () => {
        throw new DeploymentIdentityError(fault);
      },
    });
    const logged = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      // #when
      const response = await handle(req('/runs/open-flow/acme_r1'));

      // #then
      expect(response?.status).toBe(503);
      expect(response?.headers.get('cache-control')).toBe('no-store');
      expect(await response?.json()).toEqual({ error: 'internal error' });
      expect(String(logged.mock.calls[0]?.[0])).toContain(fault);
    } finally {
      logged.mockRestore();
    }
  });

  it.each([
    200, 600,
  ])('answers a host RunRouteError whose status is %s with a generic 500', async (status) => {
    // #given
    const { handle } = makeHarness({
      status: async () => {
        throw new RunRouteError(status, 'not a refusal');
      },
    });
    const logged = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      // #when
      const response = await handle(req('/runs/open-flow/acme_r1'));

      // #then
      expect(response?.status).toBe(500);
      expect(await response?.json()).toEqual({ error: 'internal error' });
    } finally {
      logged.mockRestore();
    }
  });
});

describe('internal HTTP error diagnostics', () => {
  it.each([
    500, 502,
  ] as const)('retains status %s and the original unreadable error', async (status) => {
    const unreadableMessage = new Error();
    Object.defineProperty(unreadableMessage, 'message', {
      get() {
        throw new Error('message is unreadable');
      },
    });
    const unreadableValue = {
      toString() {
        throw new Error('value is unreadable');
      },
    };
    const logged = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      for (const error of [unreadableMessage, unreadableValue]) {
        const response = internalErrorResponse('test', error, status);
        expect(response.status).toBe(status);
        expect(response.headers.get('content-type')).toBe('application/json');
        expect(response.headers.get('cache-control')).toBe('no-store');
        expect(await response.json()).toEqual({ error: 'internal error' });
        expect(logged.mock.lastCall?.[1]).toBe(error);
        expect(JSON.parse(String(logged.mock.lastCall?.[0]))).toEqual({
          type: 'route-internal-error',
          route: 'test',
          error: 'unreadable error',
        });
      }
    } finally {
      logged.mockRestore();
    }
  });
});

// ---------------------------------------------------------------------------
// Owner-bound idempotent start, on the workflow surface.
//
// Every case below is about a PAID first step: the assertions count
// EXECUTIONS, not responses, because a router that answers correctly while
// starting a second run has failed at exactly the thing the key was bought for.
// ---------------------------------------------------------------------------

/** A run router whose reservations live in a real table over node:sqlite. */
function keyedHarness(
  options: HarnessOptions & {
    live?: (workflowId: string, runId: string) => Promise<boolean>;
    executionFence?: ExecutionFenceWiring;
    now?: () => number;
  } = {},
) {
  const sqlite = openSqlite();
  const store = new StartIdempotencyStore(
    sqliteUnitDatabase(sqlite) as StartIdempotencyDatabase,
    options.now ? { now: options.now } : {},
  );
  const persisted = new Map<string, RunSummary>();
  const executions: string[] = [];
  // The stand-in for a run object's in-flight set: what a liveness probe
  // actually answers from. Populated for the whole of a start, so a sibling
  // request that arrives mid-execution sees the truth a DO would report.
  const inFlight = new Set<string>();
  let runSeq = 0;
  const harness = makeHarness({
    ...options,
    startIdempotency: {
      store,
      live: options.live ?? (async (_workflowId, runId) => inFlight.has(runId)),
      executionFence: options.executionFence ?? 'none',
    },
    start:
      options.start ??
      (async ({ runId, workflowId }) => {
        inFlight.add(runId);
        try {
          // The stand-in for the paid first step. The awaited tick is what lets
          // a parallel sibling actually interleave here.
          await Promise.resolve();
          executions.push(runId);
          const summary: RunSummary = {
            runId,
            status: 'success',
            result: { ok: true, workflowId },
          };
          persisted.set(runId, summary);
          return summary;
        } finally {
          inFlight.delete(runId);
        }
      }),
    status:
      options.status ?? (async (_workflowId, runId) => persisted.get(runId)),
  });
  return {
    ...harness,
    store,
    persisted,
    executions,
    /** Distinct ids per mint, so a converged retry is visible as convergence. */
    nextRunId: () => {
      runSeq += 1;
      return `mint_${runSeq}`;
    },
  };
}

describe('createRunRouter — idempotent start', () => {
  it('replays the original requester when repairing a failed approval filing', async () => {
    let persisted: RunSummary | undefined;
    const fetch = async () => {
      if (!persisted) return new Response(null, { status: 404 });
      return Response.json({
        kind: 'result',
        value: persisted,
        execution: {
          tablePrefix: '',
          workflowId: OPEN_FLOW.id,
          runId: persisted.runId,
          startToken: 'test-generation',
          owner: { kind: 'human', id: OPERATOR.id },
          target: { kind: 'workflow', id: OPEN_FLOW.id },
        },
      });
    };
    const topology = createDoRunTopology(
      { idFromName: (name: string) => name, get: () => ({ fetch }) },
      TEST_DEPLOYMENT_IDENTITY_SECRET,
    );
    const resolveRunRequester = vi
      .fn<NonNullable<RunRouterOptions['resolveRunRequester']>>()
      .mockReturnValueOnce(RUN_REQUESTER)
      .mockReturnValueOnce({ id: 'human-2', kind: 'human' });
    const start = vi.fn<RunRouterOptions['start']>(
      async ({ runId, principal, runRequester }) => {
        persisted = {
          ...suspendedSummary(runId),
          requestedBy: principal.id,
          requestedByKind: principal.kind,
          runRequester,
        };
        return persisted;
      },
    );
    const { handle, store } = makeHarness({
      resolveRunRequester,
      start,
      startIdempotency: {
        store: startIdempotencyStoreFixture(),
        executionFence: 'none',
        live: async () => false,
        persistedStart: topology.persistedStart,
      },
      approvalCreateFailures: 1,
      reconcileApprovals: reconcileApprovalsOnStatus(SYSTEM.id),
    });
    const request = () =>
      req('/runs', {
        body: { workflowId: OPEN_FLOW.id, idempotencyKey: 'requester-key' },
      });
    const first = await handle(request());
    expect(first?.status).toBe(200);
    expect(await first?.json()).toMatchObject({
      runId: 'generated-run-id',
      runRequester: { id: 'human-1', kind: 'human' },
    });
    expect(await store.list({ status: 'pending' })).toEqual([]);

    const retry = await handle(request());
    expect(retry?.status).toBe(200);
    expect(await retry?.json()).toMatchObject({
      runId: 'generated-run-id',
      runRequester: { id: 'human-1', kind: 'human' },
    });
    expect(start).toHaveBeenCalledOnce();
    expect(resolveRunRequester).toHaveBeenCalledTimes(2);
    expect(await store.list({ status: 'pending' })).toMatchObject([
      { requestedBy: OPERATOR.id, onBehalfOf: 'human-1' },
    ]);
  });

  it('revalidates context and host policy on replay while retaining the first accepted context', async () => {
    let persisted: RunSummary | undefined;
    const beforeStart = vi.fn<NonNullable<RunRouterOptions['beforeStart']>>(
      async (_context, _workflowId, _inputData, requestContext) => {
        if (requestContext?.['app.attribution'] === 'denied') {
          throw new RunRouteError(403, 'attribution is not allowed');
        }
      },
    );
    const start = vi.fn<RunRouterOptions['start']>(
      async ({ runId, requestContext }) => {
        persisted = {
          runId,
          status: 'success',
          result: { attribution: requestContext?.['app.attribution'] },
        };
        return persisted;
      },
    );
    const { handle } = keyedHarness({
      beforeStart,
      start,
      status: async () => persisted,
    });
    const request = (requestContext: unknown) =>
      req('/runs', {
        body: {
          workflowId: OPEN_FLOW.id,
          idempotencyKey: 'context-key',
          requestContext,
        },
      });
    const first = await handle(request({ 'app.attribution': 'winner' }));
    const winningBody = await first?.json();
    expect(first?.status).toBe(200);
    expect(winningBody).toMatchObject({ result: { attribution: 'winner' } });

    const divergent = await handle(request({ 'app.attribution': 'retry' }));
    expect(divergent?.status).toBe(200);
    expect(await divergent?.json()).toEqual(winningBody);
    expect(beforeStart).toHaveBeenCalledTimes(2);
    expect(beforeStart.mock.calls[1]?.[3]).toEqual({
      'app.attribution': 'retry',
    });

    for (const invalid of [null, { runId: 'forged' }]) {
      const response = await handle(request(invalid));
      expect(response?.status).toBe(400);
      expect(await response?.json()).toMatchObject({
        reason: 'reserved-context-key',
      });
    }
    expect(beforeStart).toHaveBeenCalledTimes(2);

    const denied = await handle(request({ 'app.attribution': 'denied' }));
    expect(denied?.status).toBe(403);
    expect(await denied?.json()).toEqual({
      error: 'attribution is not allowed',
    });
    expect(beforeStart).toHaveBeenCalledTimes(3);
    expect(start).toHaveBeenCalledOnce();
    expect(start.mock.calls[0]?.[0].requestContext).toEqual({
      'app.attribution': 'winner',
    });
    expect(persisted).toEqual(winningBody);
  });

  it('refuses an aborted keyed request before reserving or starting its run', async () => {
    const { handle, store, executions } = keyedHarness();
    const controller = new AbortController();
    const request = new Request(
      req('/runs', {
        body: { workflowId: 'open-flow', idempotencyKey: 'key-1' },
      }),
      { signal: controller.signal },
    );
    controller.abort();

    const response = await handle(request);
    expect(response?.status).toBe(503);
    expect(await response?.json()).toMatchObject({
      reason: { code: 'IDEMPOTENT_START_ABORTED' },
    });
    expect(await store.read('key-1')).toBeUndefined();
    expect(executions).toEqual([]);
  });

  it('refuses a key on a host that wired no reservation store', async () => {
    // #given the typed opt-out — the default in this file
    const { handle } = makeHarness();

    // #when
    const response = await handle(
      req('/runs', {
        body: { workflowId: 'open-flow', idempotencyKey: 'key-1' },
      }),
    );

    // #then 503 with a code, never a silent unkeyed start: ignoring the key
    // would answer an exactly-once request with at-least-once behaviour.
    expect(response?.status).toBe(503);
    expect(await response?.json()).toMatchObject({
      reason: { code: 'IDEMPOTENT_START_UNSUPPORTED' },
    });
  });

  it('keeps refusing a caller-supplied runId even alongside a key', async () => {
    // #given — the key is the one identifier a client may choose; the runId
    // names a slot in every store this deployment has and stays server-minted.
    const { handle } = keyedHarness();

    // #when
    const response = await handle(
      req('/runs', {
        body: {
          workflowId: 'open-flow',
          runId: 'chosen',
          idempotencyKey: 'key-1',
        },
      }),
    );

    // #then the pinned 400 is untouched by owner-bound idempotent start
    expect(response?.status).toBe(400);
    expect(await response?.json()).toEqual({
      error: 'runId is server-assigned',
    });
  });

  it('starts once and replays the SAME run for a retry, with no second execution', async () => {
    // #given a host whose first step is expensive
    const { handle, executions } = keyedHarness();

    // #when the response to the first call is lost and the client retries
    const first = await handle(
      req('/runs', {
        body: { workflowId: 'open-flow', idempotencyKey: 'key-1' },
      }),
    );
    const retry = await handle(
      req('/runs', {
        body: { workflowId: 'open-flow', idempotencyKey: 'key-1' },
      }),
    );

    // #then one execution, and both answers describe that one run
    expect(executions).toHaveLength(1);
    const firstBody = (await first?.json()) as RunSummary;
    const retryBody = (await retry?.json()) as RunSummary;
    expect(retry?.status).toBe(200);
    expect(retryBody.runId).toBe(firstBody.runId);
    expect(retryBody).toEqual(firstBody);
  });

  it('starts ONE run for two same-key requests issued in parallel', async () => {
    // #given the cross-isolate race a kill-and-retry harness cannot fake: two
    // in-flight first calls against one database, neither having seen the other
    const { handle, executions } = keyedHarness();

    // #when
    const [a, b] = await Promise.all([
      handle(
        req('/runs', {
          body: { workflowId: 'open-flow', idempotencyKey: 'key-1' },
        }),
      ),
      handle(
        req('/runs', {
          body: { workflowId: 'open-flow', idempotencyKey: 'key-1' },
        }),
      ),
    ]);

    // #then exactly one execution. That is the invariant; the loser's exact
    // answer is not, and all three of its possible answers are honest:
    //   200 the winner already persisted, so the loser replays it
    //   503 the winner is executing, so the loser is told PENDING
    //   409 the loser probed inside the CLAIM-TO-DISPATCH WINDOW — the moment
    //       between the winning CAS landing and the winner's start request
    //       reaching the object that would report it live. Nothing is running
    //       yet from any observer's point of view, so UNRESOLVABLE is what the
    //       probe can honestly say. It is a false alarm, not a lost run: the
    //       claim still stands, the winner still executes, and the caller's
    //       next retry replays the persisted summary.
    // What must never appear is a second entry in `executions`.
    expect(executions).toHaveLength(1);
    for (const response of [a, b]) {
      expect([200, 409, 503]).toContain(response?.status);
    }
  });

  it('refuses the same key pointed at a different workflow', async () => {
    // #given a key already spent on open-flow by an actor who may start both
    const { handle, executions } = keyedHarness();
    await handle(
      req('/runs', {
        body: { workflowId: 'open-flow', idempotencyKey: 'key-1' },
        actor: ADMIN,
      }),
    );

    // #when the SAME principal reuses it for another workflow — the same
    // principal, so this is a target mismatch and not an ownership one
    const response = await handle(
      req('/runs', {
        body: { workflowId: 'restricted-flow', idempotencyKey: 'key-1' },
        actor: ADMIN,
      }),
    );

    // #then 409 naming what the key holds, and no second execution
    expect(response?.status).toBe(409);
    expect(await response?.json()).toMatchObject({
      reason: {
        code: 'IDEMPOTENT_START_TARGET_MISMATCH',
        targetId: 'open-flow',
      },
    });
    expect(executions).toHaveLength(1);
  });

  it('refuses a key another principal reserved, with 403 and nothing else', async () => {
    // #given
    const { handle } = keyedHarness();
    await handle(
      req('/runs', {
        body: { workflowId: 'open-flow', idempotencyKey: 'key-1' },
      }),
    );

    // #when a different principal sends the same key
    const response = await handle(
      req('/runs', {
        body: { workflowId: 'open-flow', idempotencyKey: 'key-1' },
        actor: ADMIN,
      }),
    );

    // #then
    expect(response?.status).toBe(403);
    expect(await response?.json()).toMatchObject({
      reason: { code: 'IDEMPOTENT_START_OWNER_MISMATCH' },
    });
  });

  it('answers 503 PENDING while the reserved run is still executing', async () => {
    // #given a claimed reservation whose run has persisted nothing and whose
    // host reports it live
    const { handle, store } = keyedHarness({ live: async () => true });
    await store.reserve({
      key: 'key-1',
      owner: { kind: 'human', id: OPERATOR.id },
      targetKind: 'workflow',
      targetId: 'open-flow',
      mintRunId: () => 'inflight_run',
    });
    const unclaimedReservation = await store.readForAdmission('key-1');
    if (!unclaimedReservation) throw new Error('missing reservation');
    await store.claimReservation(unclaimedReservation);

    // #when
    const response = await handle(
      req('/runs', {
        body: { workflowId: 'open-flow', idempotencyKey: 'key-1' },
      }),
    );

    // #then retryable, and it names the run and when the claim was taken
    expect(response?.status).toBe(503);
    expect(await response?.json()).toMatchObject({
      reason: { code: 'IDEMPOTENT_START_PENDING', runId: 'inflight_run' },
    });
  });

  it('answers 409 UNRESOLVABLE when the claim is held but nothing is running', async () => {
    // #given the crash window: claim taken, nothing persisted, host gone
    const { handle, store, executions } = keyedHarness({
      live: async () => false,
    });
    await store.reserve({
      key: 'key-1',
      owner: { kind: 'human', id: OPERATOR.id },
      targetKind: 'workflow',
      targetId: 'open-flow',
      mintRunId: () => 'orphan_run',
    });
    const unclaimedReservation = await store.readForAdmission('key-1');
    if (!unclaimedReservation) throw new Error('missing reservation');
    await store.claimReservation(unclaimedReservation);

    // #when
    const response = await handle(
      req('/runs', {
        body: { workflowId: 'open-flow', idempotencyKey: 'key-1' },
      }),
    );

    // #then refused, never re-executed: whether the first step already took
    // effect is unknowable, so a human decides.
    expect(response?.status).toBe(409);
    expect(await response?.json()).toMatchObject({
      reason: { code: 'IDEMPOTENT_START_UNRESOLVABLE', runId: 'orphan_run' },
    });
    expect(executions).toEqual([]);
  });

  it('answers 409 ALREADY_SETTLED for a key whose run completed and aged out', async () => {
    // #given a settled reservation with no surviving snapshot
    const { handle, store, executions } = keyedHarness();
    await store.reserve({
      key: 'key-1',
      owner: { kind: 'human', id: OPERATOR.id },
      targetKind: 'workflow',
      targetId: 'open-flow',
      mintRunId: () => 'settled_run',
    });
    const unclaimedReservation = await store.readForAdmission('key-1');
    if (!unclaimedReservation) throw new Error('missing reservation');
    await store.claimReservation(unclaimedReservation);
    const terminalExecution = {
      tablePrefix: '',
      workflowId: 'open-flow',
      runId: 'settled_run',
      startToken: 'settled-generation',
      owner: { kind: 'human' as const, id: OPERATOR.id },
      target: { kind: 'workflow' as const, id: 'open-flow' },
    };
    const startedReservation = await store.readForAdmission('key-1');
    if (!startedReservation) throw new Error('missing started reservation');
    await store.bindPreparedStart(startedReservation, terminalExecution);
    await store.settleExecution(terminalExecution);

    // #when
    const response = await handle(
      req('/runs', {
        body: { workflowId: 'open-flow', idempotencyKey: 'key-1' },
      }),
    );

    // #then the work is done even though its outcome is gone
    expect(response?.status).toBe(409);
    expect(await response?.json()).toMatchObject({
      reason: { code: 'IDEMPOTENT_START_ALREADY_SETTLED' },
    });
    expect(executions).toEqual([]);
  });

  it('re-claims a reservation whose first caller died before claiming, keeping its run id', async () => {
    // #given a bare reservation — nothing has executed under it
    const { handle, store, executions } = keyedHarness();
    await store.reserve({
      key: 'key-1',
      owner: { kind: 'human', id: OPERATOR.id },
      targetKind: 'workflow',
      targetId: 'open-flow',
      mintRunId: () => 'reserved_run',
    });

    // #when
    const response = await handle(
      req('/runs', {
        body: { workflowId: 'open-flow', idempotencyKey: 'key-1' },
      }),
    );

    // #then it proceeds under the RESERVED id rather than minting a new one
    expect(response?.status).toBe(200);
    expect(executions).toEqual(['reserved_run']);
    expect((await response?.json()) as RunSummary).toMatchObject({
      runId: 'reserved_run',
    });
  });

  it('retains the claim after an outer fence error and refuses another engine entry', async () => {
    // #given a deployment whose fence closes between the claim and the start
    let fenced = true;
    const executions: string[] = [];
    const { handle, store } = keyedHarness({
      start: async ({ runId }) => {
        if (fenced) {
          throw new ExecutionFencedError('migration-locked', 'run start');
        }
        executions.push(runId);
        return { runId, status: 'success' };
      },
    });

    // #when the fenced start is refused, the operator reopens, and the client
    // retries with the same key
    const refused = await handle(
      req('/runs', {
        body: { workflowId: 'open-flow', idempotencyKey: 'key-1' },
      }),
    );
    const reservedRunId = (await store.read('key-1'))?.runId;
    expect((await store.read('key-1'))?.state).toBe('started');
    fenced = false;
    const retry = await handle(
      req('/runs', {
        body: { workflowId: 'open-flow', idempotencyKey: 'key-1' },
      }),
    );

    // The outer error proves no absence of effects, so the exact claim remains spent.
    expect(refused?.status).toBe(503);
    expect(await refused?.json()).toMatchObject({
      reason: { code: 'EXECUTION_FENCED' },
    });
    expect(retry?.status).toBe(409);
    expect((await store.read('key-1'))?.state).toBe('started');
    expect((await store.read('key-1'))?.runId).toBe(reservedRunId);
    expect(executions).toEqual([]);
  });

  it('keeps the claim when a start fails for any other reason', async () => {
    // #given a start that failed somewhere it may already have executed
    const { handle, store } = keyedHarness({
      start: async () => {
        throw new Error('step exploded');
      },
    });

    // #when
    await handle(
      req('/runs', {
        body: { workflowId: 'open-flow', idempotencyKey: 'key-1' },
      }),
    );

    // #then the claim is held, so the next retry is refused rather than handed
    // a fresh run
    expect((await store.read('key-1'))?.state).toBe('started');
  });

  it('files an approval once, and reconciles rather than re-files on the replay', async () => {
    // #given a run that suspends on its first (and only) start
    const reconciled: string[] = [];
    const persistedSuspensions = new Set<string>();
    const { handle, store, service } = keyedHarness({
      start: async ({ runId }) => {
        persistedSuspensions.add(runId);
        return suspendedSummary(runId);
      },
      status: async (_workflowId, runId) =>
        persistedSuspensions.has(runId) ? suspendedSummary(runId) : undefined,
      reconcileApprovals: async (_context, _workflowId, summary) => {
        reconciled.push(summary.runId);
      },
    });

    // #when the first start files an approval and the retry replays
    const first = await handle(
      req('/runs', {
        body: { workflowId: 'open-flow', idempotencyKey: 'key-1' },
      }),
    );
    const retry = await handle(
      req('/runs', {
        body: { workflowId: 'open-flow', idempotencyKey: 'key-1' },
      }),
    );
    const reservedRunId = (await store.read('key-1'))?.runId as string;

    // #then exactly ONE approval record exists. Re-running the start's
    // unconditional filing on the replay would create a second record for the
    // same gate on every retry — the exact duplication the key was bought to
    // prevent — so the replay takes the deduplicating reconcile instead.
    expect((await first?.json()) as { approvals?: unknown[] }).toMatchObject({
      approvals: [expect.objectContaining({ runId: reservedRunId })],
    });
    expect(retry?.status).toBe(200);
    expect(reconciled).toEqual([reservedRunId]);
    const listed = await service.list(
      { workflowId: 'open-flow', runId: reservedRunId },
      SYSTEM,
    );
    expect(listed).toHaveLength(1);
  });
});
