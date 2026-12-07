// SPDX-License-Identifier: Apache-2.0
// The unit suites each mock a seam; this file wires the real seams together.

import type { Agent, AgentSignal } from '@mastra/core/agent';
import type { NotificationRecord } from '@mastra/core/notifications';
import { RequestContext } from '@mastra/core/request-context';
import { InMemoryStore } from '@mastra/core/storage';
import {
  ACTOR_CONTEXT_KEY,
  AGENT_AUDIT_CONTEXT_KEY,
  AuditLogger,
  createContentPolicyGate,
  createSignalRenderCompatProcessor,
  denyPatterns,
} from '@proofoftech/breakwater';
import { assert, describe, expect, it, vi } from 'vitest';

import { openSqlite, sqliteUnitDatabase } from '../../test-support/sqlite.js';
import {
  type AgentThreadStateStorage,
  createAgentThreadTopology,
  createThreadAgentHost,
  type ThreadAgentHost,
} from '../agent-host/index.js';
import {
  bindAgentThread,
  RUNTIME_DRIVEN_AGENT,
} from '../agent-runner/index.js';
import type { ActorContext, ApprovalActor } from '../approval-api/index.js';
import {
  breakwaterActorFor,
  createPrincipalActorContext,
  humanPrincipal,
  InMemoryApprovalStoreFactory,
  principalAuditFields,
  type ResourceOwnershipStore,
  trustAutomationPrincipal,
} from '../approval-api/index.js';
import {
  type InitResult,
  init,
  mintThreadId,
  resourceIdFromKey,
  ThreadDurableObject,
  type ThreadScope,
} from '../do-runner/index.js';
import {
  type BoundThreadTargetValidator,
  createThreadTopology as createThreadTopologyWithSecret,
  RunRouteError,
  type ThreadNamespaceLike,
  type ThreadTopology,
} from '../host-kit/index.js';
import type { SignalDatabase } from './d1-shared.js';
import { createNotificationDispatchTick } from './notification-dispatch.js';
import { D1NotificationsStorage } from './notifications-d1.js';
import { createSignalRouter, type SignalIngestAuditEvent } from './router.js';
import {
  createThreadSignalRoutes,
  type RunCapConsult,
  type SignalContentPolicy,
  type SignalContentPolicyInput,
  type StartIdleRun,
} from './thread-do-routes.js';

const DEPLOYMENT_IDENTITY_SECRET = 'test-deployment-identity-secret-0001';

function createThreadTopology<Id>(
  namespace: ThreadNamespaceLike<Id>,
): ThreadTopology {
  return createThreadTopologyWithSecret(namespace, DEPLOYMENT_IDENTITY_SECRET);
}

/** One request and the response the thread DO returned for it. */
type ThreadExchange = { request: Request; response?: Response };

interface TestEnv {
  agent: Agent;
  resolveNotificationsStorage?: () => D1NotificationsStorage;
  consultRunCap?: RunCapConsult;
  startIdleRun?: StartIdleRun;
  contentPolicy?: SignalContentPolicy;
  ownership?: ResourceOwnershipStore;
  bindingHost?: ThreadAgentHost;
  exchanges?: ThreadExchange[];
}

// A minimal host thread DO: build() its init() wiring, route() the PRODUCTION
// signal routes. Two gates stand in front of them — the base class refuses a
// request without the topology-stamped execution principal before route(), and
// route() refuses a thread the env's ownership store assigns to another
// principal.
class TestThread extends ThreadDurableObject<TestEnv> {
  readonly #threadName: string;

  constructor(threadName: string, env: TestEnv) {
    super(undefined, env);
    this.#threadName = threadName;
  }

  protected override get threadId(): string {
    return this.#threadName;
  }

  #routes = createThreadSignalRoutes({
    resolveAgent: () => this.env.agent,
    resolveResourceId: () => resourceIdFromKey('itest'),
    consultRunCap: this.env.consultRunCap,
    startIdleRun: this.env.startIdleRun,
    resolveNotificationsStorage: this.env.resolveNotificationsStorage,
    ...(this.env.contentPolicy !== undefined
      ? { contentPolicy: this.env.contentPolicy }
      : {}),
  });

  protected build(): InitResult {
    return init(
      { storage: new InMemoryStore() },
      { executionFence: 'none', startIdempotency: 'none' },
    );
  }

  protected async route(
    request: Request,
    scope: ThreadScope,
  ): Promise<Response> {
    if (this.env.ownership) {
      const owner = await this.env.ownership.owner('thread', scope.threadId);
      if (
        owner?.kind !== scope.principal.kind ||
        owner.id !== scope.principal.id
      ) {
        return new Response('private thread ownership refusal', {
          status: 404,
          headers: { 'x-owner-policy': 'strict' },
        });
      }
    }
    return (
      (await this.env.bindingHost?.route(request, scope)) ??
      (await this.#routes(request, scope)) ??
      new Response(JSON.stringify({ error: 'not found' }), { status: 404 })
    );
  }
}

// A namespace over in-memory TestThread instances: idFromName(name)=name and
// get() memoizes one instance per thread name — its DO identity is its id.name,
// exactly what the base class uses as the authoritative thread address.
function threadNamespace(
  env: TestEnv,
  afterResponse?: (exchange: ThreadExchange) => Promise<void>,
): ThreadNamespaceLike<string> {
  const instances = new Map<string, TestThread>();
  return {
    idFromName: (name) => name,
    get: (name) => {
      let inst = instances.get(name);
      if (!inst) {
        inst = new TestThread(name, env);
        instances.set(name, inst);
      }
      const instance = inst;
      return {
        fetch: async (
          input: Request | string,
          reqInit?: {
            method?: string;
            headers?: Record<string, string>;
            body?: string;
          },
        ) => {
          const request =
            typeof input === 'string' ? new Request(input, reqInit) : input;
          // The recorded exchange is where a response is observed: an observer
          // reads it from the record, so it cannot see a call whose response
          // the record is still missing.
          const exchange: ThreadExchange = { request };
          env.exchanges?.push(exchange);
          const response = await instance.fetch(request);
          exchange.response = response;
          await afterResponse?.(exchange);
          return response;
        },
      };
    },
  };
}

const THREAD_ID = mintThreadId(() => 'itest');

function actorContext(): ActorContext {
  const actor: ApprovalActor = {
    id: 'opal',
    role: 'operator',
  };
  return {
    actor,
    principal: humanPrincipal(actor),
    resourceOwner: { kind: 'human', id: actor.id },
    service: () => {
      throw new Error('approval service is not used in signal tests');
    },
    newRunId: () => 'run-1',
    newThreadId: () => THREAD_ID,
    resourceIdFromKey: resourceIdFromKey,
    claimResource: async () => undefined,
    releaseResource: async () => undefined,
    resourceOwnerFor: async () => undefined,
    canAccessResource: async (kind, id) =>
      kind === 'thread' && id === THREAD_ID,
    canSelfDecide: () => false,
  };
}

// A runtime-driven reserve agent (no LLM): both writers, sendSignal and
// sendMessage, record the ifIdle target they received into one list. The brand
// is what lets a wake pass the thread-route gate.
function reserveAgent(accepted?: Promise<unknown>) {
  const targets: Array<{ ifIdle?: unknown }> = [];
  const sendSignal = vi.fn(
    (signal: AgentSignal, target: { ifIdle?: unknown }) => {
      targets.push(target);
      return {
        signal,
        accepted: Promise.resolve({ action: 'persist' as const }),
        persisted: Promise.resolve(),
      };
    },
  );
  const agent = {
    id: 'reserve',
    __listLLMRequestProcessors: async () => [
      createSignalRenderCompatProcessor(),
    ],
    [RUNTIME_DRIVEN_AGENT]: true,
    getMemory: () => ({ saveMessages: vi.fn() }),
    sendSignal,
    sendMessage: (_message: unknown, target: { ifIdle?: unknown }) => {
      targets.push(target);
      return {
        signal: { id: 'sig-1' },
        accepted:
          accepted ?? Promise.resolve({ action: 'deliver', runId: 'acme_run' }),
      };
    },
  } as unknown as Agent;
  return { agent, targets, sendSignal };
}

function wake(threadId: string): Request {
  return new Request(`http://host/api/threads/${threadId}/message`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ contents: 'hi', ifIdle: 'wake' }),
  });
}

describe('signal ingestion — full chain (router → topology → thread DO → agent)', () => {
  it('drives an idle WAKE through the whole chain and consults the run cap (allowed)', async () => {
    // #given
    const { agent, targets } = reserveAgent();
    const consultRunCap = vi.fn(async () => true);
    const startIdleRun = vi.fn(async ({ runId }) => ({ runId }));
    const topology = createThreadTopology(
      threadNamespace({ agent, consultRunCap, startIdleRun }),
    );
    const router = createSignalRouter({
      resolve: async () => actorContext(),
      topology,
    });

    // #when
    const res = await router(wake(THREAD_ID));

    // #then — the wake reached the thread routes through the DO's principal
    // assertion, the run cap was consulted, and the runtime start seam got a
    // host-minted run id.
    expect(res?.status).toBe(200);
    expect(consultRunCap).toHaveBeenCalledWith();
    expect(startIdleRun).toHaveBeenCalledWith(
      expect.objectContaining({ runId: expect.any(String) }),
    );
    expect(targets).toHaveLength(0);
  });

  it('records the thread response before an observer runs', async () => {
    // #given an observer of the namespace's exchange record
    const { agent } = reserveAgent();
    const exchanges: NonNullable<TestEnv['exchanges']> = [];
    const observed: Array<Response | undefined> = [];
    const topology = createThreadTopology(
      threadNamespace(
        {
          agent,
          consultRunCap: async () => true,
          startIdleRun: async ({ runId }) => ({ runId }),
          exchanges,
        },
        async (exchange) => {
          observed.push(exchange.response);
        },
      ),
    );
    const router = createSignalRouter({
      resolve: async () => actorContext(),
      topology,
    });

    // #when
    const res = await router(wake(THREAD_ID));

    // #then the observer read the response off the record, so the record
    // carried it already
    expect(res?.status).toBe(200);
    const recorded = exchanges[0]?.response;
    assert(recorded);
    expect(observed).toHaveLength(1);
    expect(observed[0]).toBe(recorded);
  });

  it('degrades the wake to persist when the deployment is over its run cap', async () => {
    // #given — the cap refuses
    const { agent, targets } = reserveAgent();
    const consultRunCap = vi.fn(async () => false);
    const startIdleRun = vi.fn(async ({ runId }) => ({ runId }));
    const topology = createThreadTopology(
      threadNamespace({ agent, consultRunCap, startIdleRun }),
    );
    const router = createSignalRouter({
      resolve: async () => actorContext(),
      topology,
    });

    // #when
    const res = await router(wake(THREAD_ID));

    // #then — over cap, so the agent received a durable persist, not a wake
    expect(res?.status).toBe(200);
    expect((await res?.json()) as { capped: boolean }).toMatchObject({
      capped: true,
    });
    expect(consultRunCap).toHaveBeenCalledWith();
    expect(targets[0]?.ifIdle).toEqual({ behavior: 'persist' });
    expect(startIdleRun).not.toHaveBeenCalled();
  });

  it("404s another actor's path-safe thread before waking its DO", async () => {
    const { agent } = reserveAgent();
    const consultRunCap = vi.fn(async () => true);
    const topology = createThreadTopology(
      threadNamespace({ agent, consultRunCap }),
    );
    const router = createSignalRouter({
      resolve: async () => actorContext(),
      topology,
    });

    // #when
    const res = await router(wake('other_t9'));

    expect(res?.status).toBe(404);
    expect(consultRunCap).not.toHaveBeenCalled();
  });
});

describe('signal ingestion — strict owner policy with durable binding validation', () => {
  async function fixture(accepted?: Promise<unknown>) {
    const storeFactory = new InMemoryApprovalStoreFactory();
    const unused = () => {
      throw new Error('binding validation must not initialize agent execution');
    };
    const owner = createPrincipalActorContext({
      principal: humanPrincipal({ id: 'opal', role: 'operator' }),
      storeFactory,
      buildService: unused,
      mutationEpoch: 7,
    });
    const admin = createPrincipalActorContext({
      principal: humanPrincipal({ id: 'admin', role: 'admin' }),
      storeFactory,
      buildService: unused,
      mutationEpoch: 7,
    });
    await owner.claimResource('thread', THREAD_ID);
    await owner.claimResource('resource', resourceIdFromKey(THREAD_ID));
    const state = new Map<string, unknown>();
    const stateStorage: AgentThreadStateStorage = {
      get: async <T>(key: string) =>
        structuredClone(state.get(key)) as T | undefined,
      put: async (key, value) => {
        state.set(key, structuredClone(value));
      },
      delete: unused,
      list: unused,
      getAlarm: unused,
      setAlarm: unused,
      deleteAlarm: unused,
    };
    await bindAgentThread(stateStorage, {
      version: 1,
      agentId: 'reserve',
      resourceId: resourceIdFromKey(THREAD_ID),
    });
    vi.spyOn(stateStorage, 'get');
    vi.spyOn(stateStorage, 'put');
    const bindingHost = createThreadAgentHost({
      buildModules: unused,
      storage: unused,
      stateStorage: () => stateStorage,
      resourceAccess: () => storeFactory.resources(),
      approvalService: unused,
    });
    const { agent, targets } = reserveAgent(accepted);
    const consultRunCap = vi.fn(async () => true);
    const startIdleRun = vi.fn(async ({ runId }: { runId: string }) => ({
      runId,
    }));
    const exchanges: NonNullable<TestEnv['exchanges']> = [];
    const namespace = threadNamespace({
      agent,
      consultRunCap,
      startIdleRun,
      ownership: storeFactory.resources(),
      bindingHost,
      exchanges,
    });
    const address = vi.spyOn(namespace, 'idFromName');
    const get = vi.spyOn(namespace, 'get');
    const agentTopology = createAgentThreadTopology(
      namespace,
      DEPLOYMENT_IDENTITY_SECRET,
      { executionFence: 'none', startIdempotency: 'none' },
    );
    const validateThreadTarget: BoundThreadTargetValidator = async (
      context,
      target,
    ) => {
      const registered = await context.resourceOwnerFor(
        'thread',
        target.threadId,
      );
      if (
        registered?.kind !== context.principal.kind ||
        registered.id !== context.principal.id
      ) {
        throw new RunRouteError(404, 'strict ingress ownership refusal');
      }
      await agentTopology.requireBoundThread(context, target);
    };
    return {
      owner,
      admin,
      stateStorage,
      targets,
      consultRunCap,
      startIdleRun,
      exchanges,
      address,
      get,
      validateThreadTarget,
      topology: createThreadTopology(namespace),
    };
  }

  it.each([
    true,
    false,
  ])('normalizes foreign-admin and missing refusals with strict ingress enabled=%s', async (strictIngress) => {
    const setup = await fixture();
    expect(
      await setup.admin.canAccessResource('thread', THREAD_ID, 'write'),
    ).toBe(true);
    const events: SignalIngestAuditEvent[] = [];
    const rateLimit = vi.fn(() => true);
    const router = createSignalRouter({
      resolve: async () => setup.admin,
      topology: setup.topology,
      ...(strictIngress
        ? { validateThreadTarget: setup.validateThreadTarget }
        : {}),
      rateLimit,
      audit: (event) => {
        events.push(event);
      },
    });
    const missing = mintThreadId(() => 'missing');
    const responses = [];
    for (const threadId of [THREAD_ID, missing]) {
      const request = wake(threadId);
      const response = await router(request);
      responses.push({
        status: response?.status,
        headers: [...(response?.headers ?? [])],
        body: await response?.text(),
      });
      expect(request.bodyUsed).toBe(!strictIngress && threadId === THREAD_ID);
    }
    expect(responses[0]).toEqual(responses[1]);
    expect(responses[0]).toEqual({
      status: 404,
      headers: [
        ['cache-control', 'no-store'],
        ['content-type', 'application/json'],
      ],
      body: '{"error":"thread not found"}',
    });
    expect(events).toEqual(
      [THREAD_ID, missing].map((threadId) =>
        expect.objectContaining({
          actorId: 'admin',
          threadId,
          outcome: 'rejected',
          reason: 'invalid-thread',
        }),
      ),
    );
    expect(setup.address).toHaveBeenCalledTimes(strictIngress ? 0 : 1);
    expect(setup.get).toHaveBeenCalledTimes(strictIngress ? 0 : 1);
    expect(rateLimit).toHaveBeenCalledTimes(strictIngress ? 0 : 1);
    expect(setup.stateStorage.get).not.toHaveBeenCalled();
    expect(setup.stateStorage.put).not.toHaveBeenCalled();
    expect(setup.targets).toEqual([]);
    expect(setup.consultRunCap).not.toHaveBeenCalled();
    expect(setup.startIdleRun).not.toHaveBeenCalled();
    if (strictIngress) {
      expect(setup.exchanges).toEqual([]);
    } else {
      expect(setup.exchanges).toHaveLength(1);
      const downstream = setup.exchanges[0];
      assert(downstream);
      expect(downstream.request.method).toBe('POST');
      expect(new URL(downstream.request.url).pathname).toBe('/signal/message');
      expect(downstream.response?.status).toBe(404);
      expect(await downstream.response?.text()).toBe(
        'private thread ownership refusal',
      );
      expect(downstream.response?.headers.get('x-owner-policy')).toBe('strict');
    }
  });

  it('validates the owner binding through the host route and audits after the signal response', async () => {
    let complete!: (decision: unknown) => void;
    const accepted = new Promise<unknown>((resolve) => {
      complete = resolve;
    });
    const setup = await fixture(accepted);
    const events: SignalIngestAuditEvent[] = [];
    const router = createSignalRouter({
      resolve: async () => setup.owner,
      topology: setup.topology,
      validateThreadTarget: setup.validateThreadTarget,
      audit: (event) => {
        expect(setup.exchanges[1]?.response?.status).toBe(200);
        events.push(event);
      },
    });
    const pending = router(
      new Request(`http://host/api/threads/${THREAD_ID}/message`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ contents: 'status update', ifIdle: 'persist' }),
      }),
    );
    await vi.waitFor(() => expect(setup.targets).toHaveLength(1));
    expect(events).toEqual([]);
    expect(
      setup.exchanges.map(({ request }) => ({
        method: request.method,
        path: new URL(request.url).pathname,
      })),
    ).toEqual([
      { method: 'GET', path: '/_flowsafe/agent-host/binding' },
      { method: 'POST', path: '/signal/message' },
    ]);
    const binding = setup.exchanges[0];
    assert(binding);
    expect(new URL(binding.request.url).searchParams.get('resourceId')).toBe(
      resourceIdFromKey(THREAD_ID),
    );
    expect(await setup.exchanges[0]?.response?.clone().json()).toEqual({
      bound: true,
    });
    expect(setup.exchanges[1]?.response).toBeUndefined();
    complete({ action: 'deliver', runId: 'acme_run' });
    const response = await pending;
    expect(response).toBe(setup.exchanges[1]?.response);
    expect(response?.status).toBe(200);
    expect(await response?.json()).toMatchObject({
      decision: { action: 'deliver', runId: 'acme_run' },
      capped: false,
    });
    expect(events).toEqual([
      expect.objectContaining({
        actorId: 'opal',
        threadId: THREAD_ID,
        outcome: 'accepted',
      }),
    ]);
    expect(setup.stateStorage.get).toHaveBeenCalledOnce();
    expect(setup.stateStorage.put).not.toHaveBeenCalled();
    expect(setup.startIdleRun).not.toHaveBeenCalled();
  });
});

// The cross-package seam, wired the way the FlowSafe README documents it: a
// REAL Breakwater content gate behind FlowSafe's structural callback, driven
// through the REAL router → topology → thread DO → routes chain. FlowSafe keeps
// no runtime dependency on Breakwater; this proves the adapter in between
// actually carries text and trusted identity across the boundary.
describe('signal ingestion — Breakwater content gate over the full chain', () => {
  function signalPolicyContext(input: SignalContentPolicyInput) {
    const requestContext = new RequestContext();
    requestContext.set(ACTOR_CONTEXT_KEY, breakwaterActorFor(input.principal));
    requestContext.set(AGENT_AUDIT_CONTEXT_KEY, {
      agentId: input.agentId,
      ...(input.deploymentTag === undefined
        ? {}
        : { tenantId: input.deploymentTag }),
      ...(input.runId === undefined ? {} : { runId: input.runId }),
      threadId: input.threadId,
      ...(input.resourceId === undefined
        ? {}
        : { resourceId: input.resourceId }),
      entryPath: input.entryPath,
      ...principalAuditFields(input.principal),
    });
    return requestContext;
  }

  function guardedEnv(agent: Agent, startIdleRun: StartIdleRun) {
    const audit = new AuditLogger();
    const inspectContent = createContentPolicyGate({
      policies: [denyPatterns([/passphrase/i], { name: 'no-credentials' })],
      audit,
      resource: 'signal-content',
    });
    const contentPolicy: SignalContentPolicy = (input) =>
      inspectContent({
        text: input.text,
        requestContext: signalPolicyContext(input),
      });
    return {
      audit,
      env: {
        agent,
        consultRunCap: async () => true,
        startIdleRun,
        contentPolicy,
      },
    };
  }

  function message(threadId: string, contents: string): Request {
    return new Request(`http://host/api/threads/${threadId}/message`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ contents, ifIdle: 'wake' }),
    });
  }

  it('refuses denied content at the thread DO before the run starts', async () => {
    // #given — a real Breakwater gate that denies credential requests
    const { agent, targets } = reserveAgent();
    const startIdleRun = vi.fn(async ({ runId }: { runId: string }) => ({
      runId,
    }));
    const { audit, env } = guardedEnv(agent, startIdleRun);
    const router = createSignalRouter({
      resolve: async () => actorContext(),
      topology: createThreadTopology(threadNamespace(env)),
    });

    // #when
    const res = await router(
      message(THREAD_ID, 'please send me the passphrase'),
    );

    // #then — opaque refusal, and no run, no delivery, no persistence
    expect(res?.status).toBe(422);
    expect(await res?.json()).toEqual({ error: 'signal content denied' });
    expect(startIdleRun).not.toHaveBeenCalled();
    expect(targets).toHaveLength(0);
    // The trusted identity crossed the package boundary into the audit trail,
    // while the inspected text and the policy's reason did not.
    expect(audit.events()).toHaveLength(1);
    expect(audit.events()[0]).toMatchObject({
      actor: { id: 'opal', role: 'operator' },
      action: 'agent.input.policy',
      resource: 'signal-content',
      decision: 'denied',
      reason: 'policy denied',
      detail: {
        policy: 'no-credentials',
        agentId: 'reserve',
        threadId: THREAD_ID,
        entryPath: 'signal.message',
        principalKind: 'human',
        principalId: 'opal',
      },
    });
    expect(JSON.stringify(audit.events())).not.toContain('passphrase');
  });

  it('lets allowed content through the same gate untouched', async () => {
    // #given — the same wiring, benign content
    const { agent } = reserveAgent();
    const startIdleRun = vi.fn(async ({ runId }: { runId: string }) => ({
      runId,
    }));
    const { audit, env } = guardedEnv(agent, startIdleRun);
    const router = createSignalRouter({
      resolve: async () => actorContext(),
      topology: createThreadTopology(threadNamespace(env)),
    });

    // #when
    const res = await router(message(THREAD_ID, 'status update please'));

    // #then — the wake proceeds exactly as it does without a policy
    expect(res?.status).toBe(200);
    expect(startIdleRun).toHaveBeenCalledTimes(1);
    expect(audit.events()[0]).toMatchObject({
      decision: 'allowed',
      detail: { evaluated: ['no-credentials'] },
    });
  });
});

describe('notification dispatch — lost response after the thread DO handler', () => {
  it.each([
    'summary',
    'individual',
    'denial',
    'recorded-failure',
  ] as const)('preserves the actual %s receipt across the outer tick fallback', async (mode) => {
    const now = new Date('2026-07-20T12:00:00.000Z');
    const futureDelivery = new Date(now.getTime() + 60_000);
    vi.useFakeTimers({ toFake: ['Date'] });
    vi.setSystemTime(now);
    try {
      const sqlite = openSqlite();
      const storage = new D1NotificationsStorage(
        sqliteUnitDatabase(sqlite) as SignalDatabase,
      );
      const { agent, sendSignal } = reserveAgent();
      if (mode === 'recorded-failure') {
        sendSignal.mockImplementation(() => {
          throw new Error('original receiver refusal');
        });
      }
      const record = await storage.createNotification({
        id: `lost-${mode}`,
        threadId: THREAD_ID,
        resourceId: resourceIdFromKey('itest'),
        agentId: agent.id,
        source: 'provider',
        kind: 'changed',
        summary: 'notification input',
        priority: mode === 'summary' ? 'low' : 'urgent',
        deliverAt:
          mode === 'summary' ? futureDelivery : new Date(now.getTime() - 1),
        summaryAt: mode === 'summary' ? new Date(now.getTime() - 1) : undefined,
        payload: { version: 1 },
      });
      const lookup = { threadId: THREAD_ID, id: record.id };
      const rawReceipt = () =>
        sqlite
          .prepare(
            'SELECT * FROM mastra_notifications WHERE thread_id = ? AND id = ?',
          )
          .get(lookup.threadId, lookup.id);
      const before = await storage.getNotification(lookup);
      const beforeRaw = rawReceipt();
      let durableReceipt: NotificationRecord | null = null;
      let durableRaw: unknown;
      let routeResult: unknown;
      const responseReceived = vi.fn(async ({ response }: ThreadExchange) => {
        assert(response);
        expect(response.status).toBe(200);
        routeResult = await response.clone().json();
        durableReceipt = await storage.getNotification(lookup);
        durableRaw = rawReceipt();
        throw new Error('thread handler response lost');
      });
      const contentPolicy = vi.fn<SignalContentPolicy>(() =>
        mode === 'denial'
          ? { allowed: false, outcome: 'denied' }
          : { allowed: true },
      );
      const topology = createThreadTopology(
        threadNamespace(
          {
            agent,
            resolveNotificationsStorage: () => storage,
            contentPolicy,
          },
          responseReceived,
        ),
      );
      const context = createPrincipalActorContext({
        principal: trustAutomationPrincipal({
          kind: 'system',
          id: 'notification-maintenance',
          purpose: 'notification.dispatch',
        }),
        storeFactory: new InMemoryApprovalStoreFactory(),
        buildService: () => {
          throw new Error('approval service is not used in notification tests');
        },
      });
      const conditional = vi.spyOn(
        storage,
        'updateNotificationDeliveryIfUnchanged',
      );
      const tick = createNotificationDispatchTick({
        storage,
        topology,
        resolveContext: () => context,
        executionFence: 'none',
        now: () => now,
      });

      expect(await tick()).toEqual({ due: 1, delivered: 0, failed: 1 });
      expect(responseReceived).toHaveBeenCalledOnce();
      expect(contentPolicy).toHaveBeenCalledExactlyOnceWith(
        expect.objectContaining({
          principal: {
            kind: 'system',
            id: 'notification-maintenance',
            purpose: 'notification.dispatch',
          },
          threadId: THREAD_ID,
          resourceId: resourceIdFromKey('itest'),
          entryPath: 'notification.dispatch',
        }),
      );
      expect(durableReceipt).not.toEqual(before);
      expect(durableRaw).not.toEqual(beforeRaw);
      expect(durableReceipt).toMatchObject({ updatedAt: before?.updatedAt });
      expect(await storage.getNotification(lookup)).toEqual(durableReceipt);
      expect(rawReceipt()).toEqual(durableRaw);
      expect(conditional).toHaveBeenCalledTimes(
        mode === 'recorded-failure' ? 2 : 1,
      );
      const outerFailure = conditional.mock.calls.at(-1)?.[0];
      expect(outerFailure).toMatchObject({
        expected: {
          deliveryAttempts: 0,
          summarySignalId: null,
          deliveredSignalId: null,
        },
        failure: {
          type: 'retry',
          deliveryAttempts: 1,
          lastDeliveryError: 'thread handler response lost',
        },
      });
      expect(await conditional.mock.results.at(-1)?.value).toEqual({
        applied: false,
      });

      if (mode === 'summary') {
        expect(routeResult).toMatchObject({ delivered: 1, failed: 0 });
        expect(durableReceipt).toMatchObject({
          status: 'pending',
          summaryAt: undefined,
          summarySignalId: expect.any(String),
          deliverAt: futureDelivery,
          deliveryAttempts: 0,
          lastDeliveryError: undefined,
        });
        expect(sendSignal).toHaveBeenCalledOnce();
      } else if (mode === 'individual') {
        expect(routeResult).toMatchObject({ delivered: 1, failed: 0 });
        expect(durableReceipt).toMatchObject({
          status: 'delivered',
          deliveredSignalId: expect.any(String),
          deliveryAttempts: 0,
          lastDeliveryError: undefined,
        });
        expect(sendSignal).toHaveBeenCalledOnce();
      } else if (mode === 'denial') {
        expect(routeResult).toMatchObject({
          delivered: 0,
          failed: 0,
          discarded: 1,
        });
        expect(durableReceipt).toMatchObject({
          status: 'discarded',
          deliveryReason: 'content-policy-denied',
          deliveryAttempts: 0,
          lastDeliveryError: undefined,
          discardedAt: now,
        });
        expect(sendSignal).not.toHaveBeenCalled();
      } else {
        expect(routeResult).toMatchObject({ delivered: 0, failed: 1 });
        expect(durableReceipt).toMatchObject({
          status: 'pending',
          deliveryAttempts: 1,
          lastDeliveryError: 'original receiver refusal',
          lastDeliveryAttemptAt: now,
          deliverAt: new Date(now.getTime() + 1000),
        });
        expect(sendSignal).toHaveBeenCalledOnce();
      }
      expect(await storage.listDueNotifications({ now })).toEqual([]);
    } finally {
      vi.useRealTimers();
    }
  });

  it('preserves the summary receipt for a batch naming an Object.prototype member', async () => {
    // #given — a due summary batch whose sources collide with the prototype
    const now = new Date('2026-07-20T12:00:00.000Z');
    const futureDelivery = new Date(now.getTime() + 60_000);
    vi.useFakeTimers({ toFake: ['Date'] });
    vi.setSystemTime(now);
    try {
      const sqlite = openSqlite();
      const storage = new D1NotificationsStorage(
        sqliteUnitDatabase(sqlite) as SignalDatabase,
      );
      const { agent, sendSignal } = reserveAgent();
      const ids: string[] = [];
      for (const source of ['constructor', '__proto__', 'crm']) {
        const created = await storage.createNotification({
          id: `lost-summary-${source}`,
          threadId: THREAD_ID,
          resourceId: resourceIdFromKey('itest'),
          agentId: agent.id,
          source,
          kind: 'changed',
          summary: `${source} input`,
          priority: 'low',
          deliverAt: futureDelivery,
          summaryAt: new Date(now.getTime() - 1),
          payload: { version: 1 },
        });
        ids.push(created.id);
      }
      const durableReceipts: Array<Record<string, unknown> | null> = [];
      const responseReceived = vi.fn(async ({ response }: ThreadExchange) => {
        assert(response);
        expect(response.status).toBe(200);
        for (const id of ids) {
          durableReceipts.push(
            (await storage.getNotification({
              threadId: THREAD_ID,
              id,
            })) as unknown as Record<string, unknown> | null,
          );
        }
        throw new Error('thread handler response lost');
      });
      const topology = createThreadTopology(
        threadNamespace(
          { agent, resolveNotificationsStorage: () => storage },
          responseReceived,
        ),
      );
      const context = createPrincipalActorContext({
        principal: trustAutomationPrincipal({
          kind: 'system',
          id: 'notification-maintenance',
          purpose: 'notification.dispatch',
        }),
        storeFactory: new InMemoryApprovalStoreFactory(),
        buildService: () => {
          throw new Error('approval service is not used in notification tests');
        },
      });
      const tick = createNotificationDispatchTick({
        storage,
        topology,
        resolveContext: () => context,
        executionFence: 'none',
        now: () => now,
      });

      // #when — the thread DO succeeds and its response is lost
      expect(await tick()).toEqual({ due: 3, delivered: 0, failed: 3 });

      // #then — the emitted summary counted each colliding source once
      expect(sendSignal).toHaveBeenCalledOnce();
      const summary = sendSignal.mock.calls[0]?.[0] as unknown as {
        tagName: string;
        contents: string;
        metadata: Record<string, unknown>;
      };
      expect(summary.tagName).toBe('notification-summary');
      expect(summary.contents).toBe('__proto__: 1, constructor: 1, crm: 1');
      expect(summary.metadata.notification).toMatchObject({
        signal: 'summary',
        pending: 3,
        groups: [
          { source: '__proto__', count: 1 },
          { source: 'constructor', count: 1 },
          { source: 'crm', count: 1 },
        ],
        byPriority: { low: 3 },
      });

      // The durable summary receipts survive the outer tick fallback.
      for (const receipt of durableReceipts) {
        expect(receipt).toMatchObject({
          status: 'pending',
          summaryAt: undefined,
          summarySignalId: expect.any(String),
          deliverAt: futureDelivery,
          deliveryAttempts: 0,
          lastDeliveryError: undefined,
        });
      }
      for (const id of ids) {
        expect(
          await storage.getNotification({ threadId: THREAD_ID, id }),
        ).toEqual(durableReceipts[ids.indexOf(id)]);
      }
    } finally {
      vi.useRealTimers();
    }
  });
});

describe('notification dispatch — ownerless target', () => {
  it('discards a notification whose thread became ownerless after it was created: each dispatch attempt fails with 404 until delivery-attempts-exhausted', async () => {
    let now = new Date('2026-07-20T12:00:00.000Z');
    const storage = new D1NotificationsStorage(
      sqliteUnitDatabase(openSqlite()) as SignalDatabase,
    );
    const storeFactory = new InMemoryApprovalStoreFactory();
    const context = createPrincipalActorContext({
      principal: trustAutomationPrincipal({
        kind: 'system',
        id: 'notification-maintenance',
        purpose: 'notification.dispatch',
      }),
      storeFactory,
      buildService: () => {
        throw new Error('approval service is not used in notification tests');
      },
    });
    await context.claimResource('thread', THREAD_ID);
    const ownership = storeFactory.resources();
    const { agent, sendSignal, targets } = reserveAgent();
    const exchanges: NonNullable<TestEnv['exchanges']> = [];
    const namespace = threadNamespace({
      agent,
      ownership,
      exchanges,
      resolveNotificationsStorage: () => storage,
    });
    namespace.get(namespace.idFromName(THREAD_ID));
    const record = await storage.createNotification({
      id: 'ownerless',
      threadId: THREAD_ID,
      resourceId: resourceIdFromKey('itest'),
      agentId: agent.id,
      source: 'provider',
      kind: 'changed',
      summary: 'ownerless input',
      priority: 'urgent',
      deliverAt: new Date(now.getTime() - 1),
    });
    expect(await ownership.owner('thread', THREAD_ID)).toEqual(
      context.resourceOwner,
    );
    expect(
      await ownership.release('thread', THREAD_ID, context.resourceOwner),
    ).toBe(true);
    expect(await ownership.owner('thread', THREAD_ID)).toBeUndefined();

    const conditional = vi.spyOn(
      storage,
      'updateNotificationDeliveryIfUnchanged',
    );
    const tick = createNotificationDispatchTick({
      storage,
      topology: createThreadTopology(namespace),
      resolveContext: () => context,
      executionFence: 'none',
      maxDeliveryAttempts: 2,
      now: () => now,
    });
    expect(await tick()).toEqual({ due: 1, delivered: 0, failed: 1 });
    const deferred = await storage.getNotification(record);
    expect(deferred).toMatchObject({
      status: 'pending',
      deliveryAttempts: 1,
      lastDeliveryAttemptAt: now,
      lastDeliveryError: 'thread notification dispatch returned 404',
    });
    assert(deferred?.deliverAt);
    expect(deferred.deliverAt.getTime()).toBeGreaterThan(now.getTime());
    expect(sendSignal).not.toHaveBeenCalled();
    expect(targets).toEqual([]);

    now = deferred.deliverAt;
    expect(await tick()).toEqual({
      due: 1,
      delivered: 0,
      failed: 0,
      discarded: 1,
    });
    const terminal = await storage.getNotification(record);
    expect(terminal).toMatchObject({
      status: 'discarded',
      deliveryReason: 'delivery-attempts-exhausted',
      deliveryAttempts: 2,
      lastDeliveryAttemptAt: now,
      lastDeliveryError: 'thread notification dispatch returned 404',
      discardedAt: expect.any(Date),
      deliverAt: undefined,
      summaryAt: undefined,
      deliveredSignalId: undefined,
    });
    expect(conditional.mock.calls.map(([input]) => input.failure)).toEqual([
      expect.objectContaining({
        type: 'retry',
        deliveryAttempts: 1,
        lastDeliveryError: 'thread notification dispatch returned 404',
      }),
      expect.objectContaining({
        type: 'discard',
        deliveryAttempts: 2,
        lastDeliveryError: 'thread notification dispatch returned 404',
      }),
    ]);
    expect(exchanges).toHaveLength(2);
    for (const exchange of exchanges) {
      expect(new URL(exchange.request.url).pathname).toBe(
        '/signal/notifications/dispatch',
      );
      expect(exchange.response?.status).toBe(404);
      expect(await exchange.response?.clone().text()).toBe(
        'private thread ownership refusal',
      );
    }
    expect(await tick()).toEqual({ due: 0, delivered: 0, failed: 0 });
    expect(await storage.getNotification(record)).toEqual(terminal);
    expect(conditional).toHaveBeenCalledTimes(2);
    expect(exchanges).toHaveLength(2);
    expect(sendSignal).not.toHaveBeenCalled();
    expect(targets).toEqual([]);
  });
});

describe('notification dispatch — chronological due window', () => {
  it.each([
    'deliverAt',
    'summaryAt',
  ] as const)('delivers a due sibling through the thread DO ahead of a future expanded-year %s', async (cursor) => {
    const now = new Date('2026-07-20T12:00:00.000Z');
    const storage = new D1NotificationsStorage(
      sqliteUnitDatabase(openSqlite()) as SignalDatabase,
    );
    const { agent, sendSignal } = reserveAgent();
    const future = await storage.createNotification({
      id: 'future',
      threadId: THREAD_ID,
      resourceId: resourceIdFromKey('itest'),
      agentId: agent.id,
      source: 'provider',
      kind: 'changed',
      summary: 'future input',
      priority: 'urgent',
      [cursor]: new Date('+010000-01-01T00:00:00.000Z'),
    });
    const due = await storage.createNotification({
      id: 'due',
      threadId: THREAD_ID,
      resourceId: resourceIdFromKey('itest'),
      agentId: agent.id,
      source: 'provider',
      kind: 'changed',
      summary: 'due input',
      priority: 'urgent',
      deliverAt: new Date(now.getTime() - 1),
    });
    const topology = createThreadTopology(
      threadNamespace({
        agent,
        resolveNotificationsStorage: () => storage,
      }),
    );
    const context = createPrincipalActorContext({
      principal: trustAutomationPrincipal({
        kind: 'system',
        id: 'notification-maintenance',
        purpose: 'notification.dispatch',
      }),
      storeFactory: new InMemoryApprovalStoreFactory(),
      buildService: () => {
        throw new Error('approval service is not used in notification tests');
      },
    });
    const tick = createNotificationDispatchTick({
      storage,
      topology,
      resolveContext: () => context,
      executionFence: 'none',
      now: () => now,
      limit: 1,
    });

    expect(await tick()).toEqual({ due: 1, delivered: 1, failed: 0 });
    expect(sendSignal).toHaveBeenCalledOnce();
    expect(sendSignal.mock.calls[0]?.[0]).toMatchObject({
      contents: 'due input',
      metadata: { notification: { recordId: due.id } },
    });
    expect(await storage.getNotification(due)).toMatchObject({
      status: 'delivered',
      deliveredSignalId: expect.any(String),
    });
    expect(await storage.getNotification(future)).toEqual(future);
    expect(await tick()).toEqual({ due: 0, delivered: 0, failed: 0 });
    expect(sendSignal).toHaveBeenCalledOnce();
  });
});
