// SPDX-License-Identifier: Apache-2.0
// createScheduleTick: mint posture, run-cap seam, optional agent start,
// fail-closed fallback, in-process single-claim CAS, lost-claim classification,
// and the stored-context barrier.

import type {
  Schedule,
  ScheduleStatus,
  ScheduleTrigger,
} from '@mastra/core/storage';
import { describe, expect, it, vi } from 'vitest';
import {
  nestedArray,
  PAST_SQLITE_JSON_DEPTH,
} from '../../test-support/deep-json.js';
import { openSqlite, sqliteUnitDatabase } from '../../test-support/sqlite.js';
import type { AgentRunEnvelope } from '../agent-host/types.js';
import {
  type ExecutionFenceDatabase,
  ExecutionFenceStore,
  InvalidRunRequestError,
  purgeExpiredScheduleTriggers,
  RESERVED_EXECUTION_CONTEXT_KEYS,
  UnknownWorkflowError,
} from '../do-runner/index.js';
import {
  MAX_RUN_INPUT_DEPTH,
  runInputDepthMessage,
} from '../do-runner/run-input-depth.js';
import { RunRouteError } from '../host-kit/run-route-error.js';
import type { ScheduleTickRunCap } from './index.js';
import type {
  FlowsafeSchedule,
  ScheduleOrigin,
  ScheduleOverlapPolicy,
} from './schedule-extensions.js';
import {
  createScheduleAgentDispatchReceipt,
  D1SchedulesStorage,
  type ScheduleDatabase,
  type ScheduleFireClaim,
} from './schedules-d1.js';
import {
  createScheduleTargetPolicy,
  scheduleWithCreatorRole,
} from './target-policy.js';
import {
  buildScheduledLegContext,
  canPersistScheduledAgentSignal,
  createScheduleStartSource,
  createScheduleTick as createScheduleTickImpl,
  isReservedScheduleContextKey,
  RESERVED_SCHEDULE_CONTEXT_KEYS,
  type ScheduleAdmissionHook,
  type ScheduleTickAuditEvent,
  type ScheduleTickOptions,
  type ScheduleTickSignalAgentInput,
  type ScheduleTickStatus,
  type ScheduleTickStore,
  stripReservedScheduleContext,
} from './tick.js';

const NOW = Date.parse('2026-07-17T12:00:00.000Z');
const TARGET_POLICY = createScheduleTargetPolicy({
  workflows: [{ id: 'wf' }],
  agents: [
    {
      id: 'a1',
      allowedAutomation: [{ kind: 'system', entryPaths: ['schedule.fire'] }],
    },
  ],
});

/**
 * The tick under test with the shared options defaulted.
 * `executionFence: 'none'` is the honest wiring for the in-memory FakeStore —
 * there is no database to fence — and the fence cases at the bottom of this
 * file pass a real store, so nothing here weakens their gate.
 */
function createScheduleTick(
  options: Omit<
    ScheduleTickOptions,
    'targetPolicy' | 'status' | 'executionFence'
  > & {
    status?: ScheduleTickOptions['status'];
    executionFence?: ScheduleTickOptions['executionFence'];
  },
) {
  return createScheduleTickImpl({
    status: async () => undefined,
    ...options,
    executionFence: options.executionFence ?? 'none',
    targetPolicy: TARGET_POLICY,
  });
}

/** An in-memory ScheduleTickStore with a real CAS on nextFireAt. */
class FakeStore implements ScheduleTickStore {
  readonly schedules = new Map<string, FlowsafeSchedule>();
  readonly triggers: ScheduleTrigger[] = [];

  seed(schedule: FlowsafeSchedule): void {
    this.schedules.set(schedule.id, {
      creatorRole: 'operator',
      ...schedule,
    } as FlowsafeSchedule);
  }

  async listDueSchedules(now: number, limit?: number): Promise<Schedule[]> {
    const due = [...this.schedules.values()].filter(
      (s) => s.status === 'active' && s.nextFireAt <= now,
    );
    return limit !== undefined ? due.slice(0, limit) : due;
  }

  async getSchedule(id: string): Promise<Schedule | null> {
    return this.schedules.get(id) ?? null;
  }

  async updateScheduleNextFire(
    id: string,
    expected: number,
    next: number,
    lastFireAt: number,
    lastRunId: string,
    _newStatus?: ScheduleStatus,
  ): Promise<boolean> {
    // Atomic check+set (no await between) — mirrors the D1 CAS, INCLUDING its
    // `status === 'active'` guard (a paused schedule cannot be claimed).
    const s = this.schedules.get(id);
    if (!s || s.nextFireAt !== expected || s.status !== 'active') return false;
    this.schedules.set(id, { ...s, nextFireAt: next, lastFireAt, lastRunId });
    return true;
  }

  async claimScheduleFire(claim: ScheduleFireClaim): Promise<boolean> {
    const schedule = this.schedules.get(claim.scheduleId);
    if (
      !schedule ||
      schedule.nextFireAt !== claim.expectedNextFireAt ||
      schedule.status !== 'active'
    ) {
      return false;
    }
    this.schedules.set(claim.scheduleId, {
      ...schedule,
      nextFireAt: claim.newNextFireAt,
      ...(claim.complete
        ? { status: 'paused', completedAt: claim.actualFireAt }
        : {}),
      lastFireAt: claim.actualFireAt,
      lastRunId: claim.runId,
    });
    await this.recordTrigger(claim.trigger);
    return true;
  }

  async recordTrigger(trigger: ScheduleTrigger): Promise<void> {
    const index = trigger.id
      ? this.triggers.findIndex((stored) => stored.id === trigger.id)
      : -1;
    if (index === -1) this.triggers.push(trigger);
    else this.triggers[index] = trigger;
  }

  async touchDeferredTrigger(
    id: string,
    scheduleId: string,
    error: string | undefined,
    metadata: Record<string, unknown>,
  ): Promise<void> {
    const index = this.triggers.findIndex(
      (candidateTrigger) =>
        candidateTrigger.id === id &&
        candidateTrigger.scheduleId === scheduleId &&
        candidateTrigger.outcome === 'deferred',
    );
    if (index === -1) return;
    const trigger = this.triggers[index];
    if (!trigger) return;
    this.triggers[index] = {
      ...trigger,
      error,
      metadata: { ...trigger.metadata, ...metadata },
    };
  }

  async failDeferredTrigger(
    id: string,
    scheduleId: string,
    error: string,
    metadata: Record<string, unknown>,
  ): Promise<boolean> {
    const index = this.triggers.findIndex(
      (candidateTrigger) =>
        candidateTrigger.id === id &&
        candidateTrigger.scheduleId === scheduleId &&
        candidateTrigger.outcome === 'deferred' &&
        candidateTrigger.metadata?.dispatchState !== 'settled',
    );
    const trigger = this.triggers[index];
    if (!trigger) return false;
    this.triggers[index] = {
      ...trigger,
      outcome: 'failed',
      error,
      metadata: { ...trigger.metadata, ...metadata },
    };
    return true;
  }

  async listDeferredTriggers(limit?: number): Promise<ScheduleTrigger[]> {
    const deferred = this.triggers.filter(
      (trigger) => trigger.outcome === 'deferred',
    );
    deferred.sort((left, right) => {
      const leftAfter = left.metadata?.reconcileAfter;
      const rightAfter = right.metadata?.reconcileAfter;
      const leftOrder =
        typeof leftAfter === 'number' ? leftAfter : left.actualFireAt;
      const rightOrder =
        typeof rightAfter === 'number' ? rightAfter : right.actualFireAt;
      return leftOrder - rightOrder || left.actualFireAt - right.actualFireAt;
    });
    return limit === undefined ? deferred : deferred.slice(0, limit);
  }
}

function forwardingStore(
  store: FakeStore,
  overrides: Partial<ScheduleTickStore>,
): ScheduleTickStore {
  return {
    listDueSchedules: (now, limit) => store.listDueSchedules(now, limit),
    getSchedule: (id) => store.getSchedule(id),
    claimScheduleFire: (claim) => store.claimScheduleFire(claim),
    recordTrigger: (trigger) => store.recordTrigger(trigger),
    touchDeferredTrigger: (...args) => store.touchDeferredTrigger(...args),
    failDeferredTrigger: (...args) => store.failDeferredTrigger(...args),
    listDeferredTriggers: (limit) => store.listDeferredTriggers(limit),
    ...overrides,
  };
}

function workflowSchedule(
  overrides: Partial<FlowsafeSchedule> = {},
): FlowsafeSchedule {
  return {
    id: 'schedule_a',
    target: { type: 'workflow', workflowId: 'wf', inputData: { topic: 'x' } },
    cron: '* * * * *',
    status: 'active',
    nextFireAt: NOW - 1000,
    createdAt: NOW,
    updatedAt: NOW,
    metadata: {},
    ...overrides,
  };
}

function threadedSchedule(overrides: Partial<Schedule> = {}): Schedule {
  return workflowSchedule({
    target: {
      type: 'agent',
      agentId: 'a1',
      prompt: 'go',
      threadId: 'acme_thread',
      resourceId: 'acme_resource',
    },
    ...overrides,
  });
}

function threadlessSchedule(overrides: Partial<Schedule> = {}): Schedule {
  return workflowSchedule({
    target: { type: 'agent', agentId: 'a1', prompt: 'go' },
    ownerType: 'agent',
    ownerId: 'a1',
    ...overrides,
  });
}

const pendingTargetReceipt = async (): Promise<never> => {
  throw new Error('target receipt pending');
};

/** The lookup of a host that holds no such run, as the run-ownership check answers it. */
const absentRunLookup = async (): Promise<never> => {
  throw Object.assign(new Error('run not found'), { status: 404 });
};

type ReconcileSeams = Partial<
  Pick<ScheduleTickOptions, 'status' | 'signalAgent'>
>;

const IDLE_TALLY = {
  due: 0,
  fired: 0,
  skipped: 0,
  failed: 0,
  deferred: 0,
  reconciled: 0,
  lost: 0,
};

/** The `type` of each JSON line a `console.error` spy captured. */
function loggedTypes(calls: unknown[][]): string[] {
  return calls.map(
    ([line]) => (JSON.parse(String(line)) as { type: string }).type,
  );
}

/** A deferred fire whose stored dispatch target nests `depth` levels deep in a provider option. */
function deferredDeepAgentFire(
  depth: number,
  mode: 'start' | 'signal' = 'start',
): ScheduleTrigger {
  return {
    id: 'dispatch-deep',
    scheduleId: 'agent_deep',
    runId: 'run-deep',
    scheduledFireAt: NOW,
    actualFireAt: NOW,
    outcome: 'deferred',
    metadata: {
      dispatchState: 'prepared',
      dispatchRef: {
        scheduleId: 'agent_deep',
        dispatchId: 'dispatch-deep',
        runId: 'run-deep',
        target: 'agent',
        mode,
        agentId: 'a1',
        threadId: mode === 'start' ? 'topology-thread' : 'acme_thread',
        agentTarget: {
          type: 'agent',
          agentId: 'a1',
          prompt: 'go',
          ...(mode === 'signal'
            ? { threadId: 'acme_thread', resourceId: 'acme_resource' }
            : {}),
          providerOptions: { vendor: nestedArray(depth) },
        },
      },
    },
  };
}

/** A fire's claim with no dispatch record, as the tick stores it before dispatch. */
function claimedWithoutDispatch(scheduleId: string): ScheduleTrigger {
  return {
    id: 'dispatch-claimed',
    scheduleId,
    runId: 'run-claimed',
    scheduledFireAt: NOW - 1000,
    actualFireAt: NOW - 1000,
    outcome: 'deferred',
    error: 'dispatch has not reached an authoritative target state',
    metadata: {
      reason: 'dispatch-preparing',
      reconcileAttempts: 0,
      reconcileAfter: NOW - 1000,
    },
  };
}

describe('canPersistScheduledAgentSignal', () => {
  it('requires the registered schedule, thread, and resource to share one owner', async () => {
    const source = {
      resolveScheduleTarget: vi.fn(async () => ({
        type: 'agent' as const,
        agentId: 'a1',
        prompt: 'later',
        threadId: 'thread_1',
        resourceId: 'resource_1',
      })),
    };
    const owner = { kind: 'human' as const, id: 'alice' };
    const resources = {
      owner: vi.fn(async (_kind: string, _id: string) => owner),
    };
    const input = {
      scheduleId: 'schedule_agent',
      dispatchId: 'dispatch_1',
      runId: 'run_1',
      agentId: 'a1',
      threadId: 'thread_1',
      resourceId: 'resource_1',
    };

    await expect(
      canPersistScheduledAgentSignal(source, resources, input),
    ).resolves.toBe(true);
    resources.owner.mockImplementation(async (kind) =>
      kind === 'resource' ? { kind: 'human', id: 'bob' } : owner,
    );
    await expect(
      canPersistScheduledAgentSignal(source, resources, input),
    ).resolves.toBe(false);
    await expect(
      canPersistScheduledAgentSignal(source, resources, {
        ...input,
        threadId: 'other_thread',
      }),
    ).resolves.toBe(false);
  });
});

describe('createScheduleStartSource', () => {
  it('returns the canonical target snapshot only for its prepared fire tuple', async () => {
    const trigger: ScheduleTrigger = {
      id: 'dispatch-1',
      scheduleId: 'schedule_a',
      runId: 'run-1',
      scheduledFireAt: NOW,
      actualFireAt: NOW,
      outcome: 'deferred',
      metadata: {
        dispatchState: 'prepared',
        dispatchRef: {
          scheduleId: 'schedule_a',
          dispatchId: 'dispatch-1',
          runId: 'run-1',
          target: 'workflow',
          workflowId: 'wf',
          workflowTarget: {
            type: 'workflow',
            workflowId: 'wf',
            inputData: { source: 'stored' },
            initialState: { cursor: 7 },
            requestContext: {
              safe: 'kept',
              'breakwater.workflowScope': 'forged',
            },
          },
        },
      },
    };
    const getClaimedScheduleDispatch = vi.fn(
      async (scheduleId: string, dispatchId: string, runId: string) =>
        scheduleId === trigger.scheduleId &&
        dispatchId === trigger.id &&
        runId === trigger.runId
          ? trigger
          : null,
    );
    const source = createScheduleStartSource({
      getClaimedScheduleDispatch,
    });

    await expect(
      source.resolveScheduleTarget('schedule_a', 'dispatch-1', 'run-1'),
    ).resolves.toEqual({
      type: 'workflow',
      workflowId: 'wf',
      inputData: { source: 'stored' },
      initialState: { cursor: 7 },
      requestContext: { safe: 'kept' },
    });
    await expect(
      source.resolveScheduleTarget('schedule_a', 'dispatch-1', 'other-run'),
    ).resolves.toBeUndefined();
    await expect(
      source.resolveScheduleTarget('schedule_a', 'other-dispatch', 'run-1'),
    ).resolves.toBeUndefined();
  });

  it('rebuilds server-owned provider correlation from the stored agent target', async () => {
    const trigger: ScheduleTrigger = {
      id: 'dispatch-agent',
      scheduleId: 'schedule_agent',
      runId: 'run-agent',
      scheduledFireAt: NOW,
      actualFireAt: NOW,
      outcome: 'deferred',
      metadata: {
        dispatchState: 'prepared',
        dispatchRef: {
          scheduleId: 'schedule_agent',
          dispatchId: 'dispatch-agent',
          runId: 'run-agent',
          target: 'agent',
          mode: 'start',
          agentId: 'a1',
          threadId: 'topology-thread',
          agentTarget: {
            type: 'agent',
            agentId: 'a1',
            prompt: 'stored prompt',
            providerOptions: {
              vendor: { mode: 'safe' },
              mastra: { schedule: { scheduleId: 'forged' } },
            },
          },
        },
      },
    };
    const source = createScheduleStartSource({
      getClaimedScheduleDispatch: async () => trigger,
    });

    await expect(
      source.resolveScheduleTarget(
        'schedule_agent',
        'dispatch-agent',
        'run-agent',
      ),
    ).resolves.toMatchObject({
      type: 'agent',
      prompt: 'stored prompt',
      providerOptions: {
        vendor: { mode: 'safe' },
        mastra: { schedule: { scheduleId: 'schedule_agent' } },
      },
    });
  });

  it('refuses a prepared dispatch whose stored target nests past the run-input bound', async () => {
    // #given a prepared dispatch whose stored agent target carries a provider
    // option one level past the run-input bound
    const source = createScheduleStartSource({
      getClaimedScheduleDispatch: async () =>
        deferredDeepAgentFire(MAX_RUN_INPUT_DEPTH + 1),
    });

    // #when the target side resolves its tuple
    const resolved = await source.resolveScheduleTarget(
      'agent_deep',
      'dispatch-deep',
      'run-deep',
    );

    // #then it refuses the start
    expect(resolved).toBeUndefined();
  });
});

describe('createScheduleTick', () => {
  it('fires an overdue one-off once and retains its published trigger', async () => {
    const store = new D1SchedulesStorage(
      sqliteUnitDatabase(openSqlite()) as unknown as ScheduleDatabase,
    );
    const at = NOW - 60_000;
    const schedule = workflowSchedule({ cron: '', at, nextFireAt: at });
    await store.createSchedule(scheduleWithCreatorRole(schedule, 'operator'));
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const tick = createScheduleTick({ store, start, now: () => NOW });

    expect(await tick()).toMatchObject({ due: 1, fired: 1 });
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      status: 'paused',
      at,
      nextFireAt: at,
      completedAt: NOW,
    });
    expect(await tick()).toMatchObject({ due: 0, fired: 0 });
    expect(start).toHaveBeenCalledOnce();
    expect(await store.listTriggers(schedule.id)).toMatchObject([
      {
        outcome: 'published',
        scheduledFireAt: at,
        actualFireAt: NOW,
      },
    ]);
  });

  it('claims a one-off once when two ticks receive the same due row', async () => {
    const store = new FakeStore();
    const schedule = workflowSchedule({ cron: '', at: NOW, nextFireAt: NOW });
    store.seed(schedule);
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const options = { store, start, now: () => NOW };
    const results = await Promise.all([
      createScheduleTick(options)(),
      createScheduleTick(options)(),
    ]);
    expect(results).toMatchObject([{ due: 1 }, { due: 1 }]);
    expect(results.map(({ lost }) => lost).sort()).toEqual([0, 1]);
    expect(start).toHaveBeenCalledOnce();
    expect(store.triggers).toMatchObject([{ outcome: 'published' }]);
  });

  it('reconciles an indeterminate one-off start without claiming again', async () => {
    const store = new D1SchedulesStorage(
      sqliteUnitDatabase(openSqlite()) as unknown as ScheduleDatabase,
    );
    const schedule = workflowSchedule({ cron: '', at: NOW, nextFireAt: NOW });
    await store.createSchedule(scheduleWithCreatorRole(schedule, 'operator'));
    const start = vi.fn(async () => {
      throw new Error('start response lost');
    });
    const status = vi
      .fn<ScheduleTickOptions['status']>()
      .mockRejectedValueOnce(new Error('run status unavailable'))
      .mockImplementation(async ({ runId }) => ({ runId }));
    const tick = createScheduleTick({ store, start, status, now: () => NOW });

    expect(await tick()).toMatchObject({ due: 1, fired: 0, deferred: 1 });
    const [pending] = await store.listTriggers(schedule.id);
    expect(pending?.outcome).toBe('deferred');
    expect(await tick()).toMatchObject({ due: 0, fired: 1, reconciled: 1 });
    expect(start).toHaveBeenCalledOnce();
    expect(await store.listTriggers(schedule.id)).toMatchObject([
      { id: pending?.id, outcome: 'published' },
    ]);
  });

  it('delivers the claimed origin to a workflow start and retains it on the run trigger', async () => {
    const store = new D1SchedulesStorage(
      sqliteUnitDatabase(openSqlite()) as unknown as ScheduleDatabase,
    );
    const schedule = workflowSchedule({ metadata: { tag: 'original' } });
    await store.createSchedule(scheduleWithCreatorRole(schedule, 'operator'));
    const owner = vi.fn(async () => ({
      kind: 'human' as const,
      id: 'human-1',
    }));
    const source = createScheduleStartSource(store);
    const expected: ScheduleOrigin = {
      id: 'schedule_a',
      owner: { kind: 'human', id: 'human-1' },
      creatorRole: 'operator',
      metadata: { tag: 'original' },
      scheduledFireAt: NOW - 1_000,
      timing: 'cron',
    };
    const start = vi.fn<ScheduleTickOptions['start']>(async (startInput) => {
      const { scheduleId, dispatchId, runId } = startInput;
      expect(startInput.schedule).toEqual(expected);
      await expect(
        source.resolveScheduleOrigin(scheduleId, dispatchId, runId),
      ).resolves.toEqual(expected);
      await expect(
        source.resolveScheduleOrigin(scheduleId, dispatchId, 'other-run'),
      ).resolves.toBeUndefined();
      return { runId };
    });

    const tick = createScheduleTick({
      store,
      start,
      ownership: { owner },
      now: () => NOW,
    });
    expect((await tick()).fired).toBe(1);
    expect(owner).toHaveBeenCalledWith('schedule', 'schedule_a');
    const input = start.mock.calls[0]?.[0];
    if (!input) throw new Error('workflow did not start');
    expect(
      await store.getTrigger(input.scheduleId, input.dispatchId),
    ).toMatchObject({
      runId: input.runId,
      outcome: 'published',
      metadata: {
        scheduleOrigin: expected,
        dispatchRef: {
          target: 'workflow',
          workflowId: 'wf',
          runId: input.runId,
        },
      },
    });
    await expect(
      source.resolveScheduleOrigin(
        input.scheduleId,
        input.dispatchId,
        input.runId,
      ),
    ).resolves.toBeUndefined();
  });

  it('fires a due workflow target through the start seam with a fresh host-owned runId', async () => {
    // #given a due workflow schedule
    const store = new FakeStore();
    store.seed(
      workflowSchedule({
        target: {
          type: 'workflow',
          workflowId: 'wf',
          inputData: { topic: 'x' },
          initialState: { cursor: 7 },
        },
      }),
    );
    const start = vi.fn(async ({ runId }) => ({ runId }));

    // #when the tick runs
    const result = await createScheduleTick({ store, start, now: () => NOW })();

    // #then start was called once with the workflowId + inputData + an opaque
    // server-minted runId.
    expect(result.fired).toBe(1);
    expect(start).toHaveBeenCalledTimes(1);
    const dispatched = start.mock.calls[0]?.[0];
    expect(dispatched).toMatchObject({
      workflowId: 'wf',
      inputData: { topic: 'x' },
      initialState: { cursor: 7 },
      scheduleId: 'schedule_a',
      requestContext: {},
    });
    expect(dispatched?.dispatchId).toMatch(/^[0-9a-f-]{36}$/);
    expect(dispatched?.runId).toMatch(/^[0-9a-f-]{36}$/);
    // a deployment-wide published trigger
    expect(store.triggers).toHaveLength(1);
    expect(store.triggers[0]).toMatchObject({
      outcome: 'published',
      runId: dispatched?.runId,
    });
    // the schedule advanced (nextFireAt moved off the original due time)
    expect(store.schedules.get('schedule_a')?.nextFireAt).toBeGreaterThan(NOW);
  });

  it('revalidates catalog policy at fire time before dispatch', async () => {
    const store = new FakeStore();
    store.seed(workflowSchedule());
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const targetPolicy = createScheduleTargetPolicy({
      workflows: [{ id: 'wf', allowedRoles: ['admin'] }],
      agents: [],
    });

    const result = await createScheduleTickImpl({
      store,
      start,
      status: async () => undefined,
      targetPolicy,
      executionFence: 'none',
      now: () => NOW,
    })();

    expect(result).toMatchObject({ fired: 0, failed: 1 });
    expect(start).not.toHaveBeenCalled();
    expect(store.triggers).toContainEqual(
      expect.objectContaining({
        outcome: 'failed',
        metadata: expect.objectContaining({ reason: 'target-role-forbidden' }),
      }),
    );
  });

  it('refuses an unknown stored target kind even when the host policy allows it', async () => {
    const store = new FakeStore();
    store.seed(
      workflowSchedule({
        target: { type: 'webhook', workflowId: 'wf' } as never,
      }),
    );
    const start = vi.fn(async () => ({ runId: 'run_a' }));
    const startAgent = vi.fn();
    const signalAgent = vi.fn();
    const audit = vi.fn();

    const result = await createScheduleTickImpl({
      store,
      start,
      startAgent,
      signalAgent,
      audit,
      status: async () => undefined,
      targetPolicy: { authorize: () => ({ allowed: true }) },
      executionFence: 'none',
      now: () => NOW,
    })();

    expect(start).not.toHaveBeenCalled();
    expect(startAgent).not.toHaveBeenCalled();
    expect(signalAgent).not.toHaveBeenCalled();
    expect(result).toEqual({ ...IDLE_TALLY, due: 1, failed: 1 });
    expect(store.triggers).toEqual([
      expect.objectContaining({
        outcome: 'failed',
        runId: null,
        error: 'unknown-target-kind',
        metadata: expect.objectContaining({ reason: 'unknown-target-kind' }),
      }),
    ]);
    expect(audit).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        target: 'workflow',
        outcome: 'failed',
        reason: 'unknown-target-kind',
      }),
    );
  });

  it('fails closed on a legacy schedule without creator-role provenance', async () => {
    const store = new FakeStore();
    store.schedules.set('schedule_a', workflowSchedule());
    const start = vi.fn(async ({ runId }) => ({ runId }));

    const result = await createScheduleTick({
      store,
      start,
      now: () => NOW,
    })();

    expect(result).toMatchObject({ fired: 0, failed: 1 });
    expect(start).not.toHaveBeenCalled();
    expect(store.triggers).toContainEqual(
      expect.objectContaining({
        outcome: 'failed',
        metadata: expect.objectContaining({ reason: 'invalid-creator-role' }),
      }),
    );
  });

  it('strips reserved requestContext keys before handing the leg context to start', async () => {
    // #given a due schedule whose STORED requestContext carries a reserved key
    // (a compromised/tampered row) plus a benign one
    const store = new FakeStore();
    store.seed(
      workflowSchedule({
        target: {
          type: 'workflow',
          workflowId: 'wf',
          requestContext: {
            'breakwater.connectorGrants': [
              {
                scope: 'run',
                connectorId: 'forged',
                workflowId: 'wf',
                runId: 'acme_stale-run',
                isolationScope: 'acme',
              },
            ],
            'mastra:goal': 'injected objective',
            'my.custom': 'kept',
          },
        },
      }),
    );
    const start = vi.fn(async ({ runId }) => ({ runId }));

    // #when
    await createScheduleTick({ store, start, now: () => NOW })();

    // #then start received the NON-reserved key only — the breakwater.* and the
    // goal key were stripped, so a stored capability/objective never rides in
    const passedContext = start.mock.calls[0]?.[0].requestContext;
    expect(passedContext).toEqual({ 'my.custom': 'kept' });
  });

  it('SKIPS a capped deployment but leaves the schedule healthy after the CAS advances it', async () => {
    // #given a due workflow schedule and a run cap that DENIES
    const store = new FakeStore();
    store.seed(workflowSchedule());
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const events: ScheduleTickAuditEvent[] = [];

    // #when the tick runs with runCap -> false
    const result = await createScheduleTick({
      store,
      start,
      runCap: () => false,
      audit: (e) => {
        events.push(e);
      },
      now: () => NOW,
    })();

    // #then no run started, an audited skip, and the schedule stayed HEALTHY
    // (nextFireAt advanced — a capped fire is consumed, never retried hot)
    expect(result).toMatchObject({ fired: 0, skipped: 1 });
    expect(start).not.toHaveBeenCalled();
    expect(store.schedules.get('schedule_a')?.nextFireAt).toBeGreaterThan(NOW);
    expect(store.triggers[0]).toMatchObject({
      outcome: 'skipped',
      metadata: { reason: 'run-capped' },
    });
    expect(events).toContainEqual(
      expect.objectContaining({ outcome: 'skipped', reason: 'run-capped' }),
    );
  });

  it('retains the audited agent fallback when no startAgent seam is configured', async () => {
    // #given a due AGENT schedule
    const store = new FakeStore();
    store.seed(
      workflowSchedule({
        id: 'agent_a',
        target: { type: 'agent', agentId: 'a1', prompt: 'go' },
        ownerType: 'agent',
        ownerId: 'a1',
      }),
    );
    const start = vi.fn(async ({ runId }) => ({ runId }));

    // #when
    const result = await createScheduleTick({ store, start, now: () => NOW })();

    // #then the tick records a guarded skip and advances the schedule
    expect(result.skipped).toBe(1);
    expect(start).not.toHaveBeenCalled();
    expect(store.triggers[0]).toMatchObject({
      outcome: 'skipped',
      metadata: { reason: 'agent-target-unsupported' },
    });
    expect(store.schedules.get('agent_a')?.nextFireAt).toBeGreaterThan(NOW);
  });

  it('fires an agent target through the runtime seam with sanitized contexts', async () => {
    const store = new FakeStore();
    store.seed(
      workflowSchedule({
        id: 'agent_a',
        target: {
          type: 'agent',
          agentId: 'a1',
          prompt: 'go',
          threadId: 'acme_thread',
          resourceId: 'acme_resource',
          requestContext: {
            keep: 1,
            'breakwater.connectorGrants': ['forged'],
          },
          ifIdle: {
            behavior: 'wake',
            streamOptions: {
              requestContext: { nested: true, 'mastra:goal': 'forged' },
              unsupported: 'drop',
            },
            unsupported: 'drop',
          },
          unsupported: 'drop',
        } as never,
        ownerType: 'agent',
        ownerId: 'a1',
      }),
    );
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const signalAgent = vi.fn(async (_input: ScheduleTickSignalAgentInput) => ({
      action: 'wake' as const,
      outcome: 'succeeded' as const,
      runId: 'acme_joined-run',
      signalId: 'acme_signal',
    }));

    const result = await createScheduleTick({
      store,
      start,
      signalAgent,
      now: () => NOW,
    })();

    expect(result).toMatchObject({ fired: 1, failed: 0, skipped: 0 });
    expect(signalAgent).toHaveBeenCalledWith(
      expect.objectContaining({
        scheduleId: 'agent_a',
        schedule: {
          id: 'agent_a',
          creatorRole: 'operator',
          ownerType: 'agent',
          ownerId: 'a1',
          metadata: {},
          scheduledFireAt: NOW - 1_000,
          timing: 'cron',
        },
        runId: expect.stringMatching(/^[0-9a-f-]{36}$/),
        threaded: true,
        requestContext: { keep: 1 },
        streamRequestContext: { nested: true },
      }),
    );
    const dispatched = signalAgent.mock.calls[0]?.[0]?.target;
    expect(dispatched).not.toBe(store.schedules.get('agent_a')?.target);
    expect(JSON.stringify(dispatched)).not.toContain('unsupported');
    expect(
      (
        store.schedules.get('agent_a')?.target as unknown as {
          unsupported: string;
        }
      ).unsupported,
    ).toBe('drop');
    expect(store.triggers[0]).toMatchObject({
      outcome: 'succeeded',
      runId: 'acme_joined-run',
    });
  });

  it('mints an ephemeral topology for a threadless agent target', async () => {
    const store = new FakeStore();
    store.seed(
      workflowSchedule({
        id: 'agent_threadless',
        target: { type: 'agent', agentId: 'a1', prompt: 'go' },
        ownerType: 'agent',
        ownerId: 'a1',
      }),
    );
    const startAgent = vi.fn(async ({ runId }) => ({ runId }));

    const result = await createScheduleTick({
      store,
      start: vi.fn(),
      startAgent,
      now: () => NOW,
    })();

    expect(result.fired).toBe(1);
    expect(startAgent).toHaveBeenCalledWith(
      expect.objectContaining({
        threaded: false,
        schedule: {
          id: 'agent_threadless',
          creatorRole: 'operator',
          ownerType: 'agent',
          ownerId: 'a1',
          metadata: {},
          scheduledFireAt: NOW - 1_000,
          timing: 'cron',
        },
        topologyThreadId: expect.stringMatching(/^[0-9a-f-]{36}$/),
      }),
    );
    expect(store.triggers[0]?.metadata?.dispatchRef).toMatchObject({
      target: 'agent',
      mode: 'start',
      agentId: 'a1',
    });
  });

  it('records a confirmed agent start refusal as failed and advances the schedule', async () => {
    const store = new FakeStore();
    store.seed(
      workflowSchedule({
        id: 'agent_refused',
        target: { type: 'agent', agentId: 'a1', prompt: 'go' },
        ownerType: 'agent',
        ownerId: 'a1',
      }),
    );
    const startAgent = vi.fn(async () => {
      throw Object.assign(new Error('guarded start refused'), { status: 400 });
    });
    const status = vi.fn(async () => undefined);

    const result = await createScheduleTick({
      store,
      start: vi.fn(),
      startAgent,
      status,
      now: () => NOW,
    })();

    expect(result).toMatchObject({ fired: 0, failed: 1, deferred: 0 });
    expect(startAgent).toHaveBeenCalledOnce();
    expect(status).toHaveBeenCalledOnce();
    expect(store.triggers).toHaveLength(1);
    expect(store.triggers[0]).toMatchObject({
      outcome: 'failed',
      metadata: { reason: 'start-error-confirmed' },
    });
    expect(store.schedules.get('agent_refused')?.nextFireAt).toBeGreaterThan(
      NOW,
    );
  });

  it.each<[string, Error]>([
    ['status 400', Object.assign(new Error('refused'), { status: 400 })],
    ['status 403', Object.assign(new Error('refused'), { status: 403 })],
    ['status 404', Object.assign(new Error('refused'), { status: 404 })],
    ['status 422', Object.assign(new Error('refused'), { status: 422 })],
    [
      'a runtime InvalidRunRequestError',
      new InvalidRunRequestError('agentStart is malformed'),
    ],
    ['a runtime UnknownWorkflowError', new UnknownWorkflowError('a1')],
  ])('settles an unthreaded agent start refused with %s as failed when its run was never reserved', async (_label, refusal) => {
    // #given an unthreaded agent schedule whose start seam throws a refusal
    // carrying its status before a run is reserved, so the host answers 404
    // for the run's status
    const store = new FakeStore();
    store.seed(
      workflowSchedule({
        id: 'agent_refused',
        target: { type: 'agent', agentId: 'a1', prompt: 'go' },
        ownerType: 'agent',
        ownerId: 'a1',
      }),
    );
    const startAgent = vi.fn(async () => {
      throw refusal;
    });
    const events: ScheduleTickAuditEvent[] = [];

    // #when the schedule fires
    const result = await createScheduleTick({
      store,
      start: vi.fn(),
      startAgent,
      status: absentRunLookup,
      now: () => NOW,
      audit: (event) => {
        events.push(event);
      },
    })();

    // #then the fire is recorded as failed, the schedule advances, and no
    // deferred trigger is left to reconcile
    expect(result).toMatchObject({ fired: 0, failed: 1, deferred: 0 });
    expect(store.triggers[0]).toMatchObject({
      outcome: 'failed',
      error: refusal.message,
      metadata: { reason: 'dispatch-refused' },
    });
    expect(store.schedules.get('agent_refused')?.nextFireAt).toBeGreaterThan(
      NOW,
    );
    expect(events).toEqual([
      expect.objectContaining({
        outcome: 'failed',
        reason: 'dispatch-refused',
      }),
    ]);
  });

  it.each([
    ['fails without a status', pendingTargetReceipt],
    [
      'answers 503',
      async (): Promise<never> => {
        throw Object.assign(new Error('pending'), { status: 503 });
      },
    ],
  ] as const)('keeps an unthreaded agent start refusal deferred across reconcile passes when the run status lookup %s', async (_, lookup) => {
    // #given an unthreaded agent schedule whose start the host refused with a
    // status that can follow a stored run, and a lookup that cannot say the run
    // is absent
    const store = new FakeStore();
    store.seed(
      workflowSchedule({
        id: 'agent_unproven',
        target: { type: 'agent', agentId: 'a1', prompt: 'go' },
        ownerType: 'agent',
        ownerId: 'a1',
      }),
    );
    const tick = createScheduleTick({
      store,
      start: vi.fn(),
      startAgent: async () => {
        throw Object.assign(new Error('refused'), { status: 422 });
      },
      status: lookup,
      now: () => NOW,
    });

    // #when the schedule fires and a later tick reconciles the deferred fire
    const fired = await tick();
    const later = await tick();

    // #then the fire stays deferred, so the run's own outcome decides it
    expect(fired).toMatchObject({ deferred: 1, failed: 0 });
    expect(later).toMatchObject({ deferred: 1, failed: 0 });
    expect(store.triggers[0]).toMatchObject({ outcome: 'deferred' });
  });

  it('settles a deferred unthreaded agent start refusal as failed once a later lookup states the run does not exist', async () => {
    // #given an unthreaded agent schedule whose start the host refused with
    // 422 before it reserved a run, while the fire-time status lookup failed
    const store = new FakeStore();
    store.seed(
      workflowSchedule({
        id: 'agent_refused_later',
        target: { type: 'agent', agentId: 'a1', prompt: 'go' },
        ownerType: 'agent',
        ownerId: 'a1',
      }),
    );
    const status = vi
      .fn()
      .mockRejectedValueOnce(new Error('target unavailable'))
      .mockImplementation(absentRunLookup);
    const tick = createScheduleTick({
      store,
      start: vi.fn(),
      startAgent: async () => {
        throw Object.assign(new Error('refused'), { status: 422 });
      },
      status,
      now: () => NOW,
    });
    expect(await tick()).toMatchObject({ deferred: 1, failed: 0 });

    // #when a later tick reconciles the deferred fire
    const later = await tick();

    // #then the fire is recorded as refused, and nothing is left deferred
    expect(later).toMatchObject({ deferred: 0 });
    expect(store.triggers).toHaveLength(1);
    expect(store.triggers[0]).toMatchObject({
      outcome: 'failed',
      error: 'refused',
      metadata: { reason: 'dispatch-refused' },
    });
  });

  it.each([
    409, 502, 503,
  ])('keeps an unthreaded agent start refusal with status %s deferred across reconcile passes within an hour of its fire', async (statusCode) => {
    // #given an unthreaded agent schedule whose start fails in a way a retry can
    // clear, and a host that answers 404 for the run's status
    const store = new FakeStore();
    store.seed(
      workflowSchedule({
        id: 'agent_retryable',
        target: { type: 'agent', agentId: 'a1', prompt: 'go' },
        ownerType: 'agent',
        ownerId: 'a1',
      }),
    );
    const tick = createScheduleTick({
      store,
      start: vi.fn(),
      startAgent: async () => {
        throw Object.assign(new Error('retryable refusal'), {
          status: statusCode,
        });
      },
      status: absentRunLookup,
      now: () => NOW,
    });

    // #when the schedule fires and a later tick reconciles the deferred fire
    const fired = await tick();
    const later = await tick();

    // #then the trigger stays deferred
    expect(fired).toMatchObject({ deferred: 1, failed: 0 });
    expect(later).toMatchObject({ deferred: 1, failed: 0 });
    expect(store.triggers[0]).toMatchObject({ outcome: 'deferred' });
  });

  async function fireAgentStartWithLostResponse(
    status: ScheduleTickOptions['status'],
  ) {
    const store = new FakeStore();
    store.seed(
      threadlessSchedule({ id: 'agent_unresolved', cron: '0 0 1 1 *' }),
    );
    const events: ScheduleTickAuditEvent[] = [];
    let clock = NOW;
    const tick = createScheduleTick({
      store,
      start: vi.fn(),
      startAgent: async () => {
        throw new Error('start response lost');
      },
      status,
      now: () => clock,
      audit: (event) => {
        events.push(event);
      },
    });
    expect(await tick()).toMatchObject({ deferred: 1, failed: 0 });
    return {
      store,
      events,
      tickAfter: (elapsedMs: number) => {
        clock = NOW + elapsedMs;
        return tick();
      },
    };
  }

  it('records a threadless agent start whose outcome stays unknown as failed once its fire is an hour old', async () => {
    // #given a threadless agent start whose response was lost and whose fire
    // the host holds no run for
    const { store, events, tickAfter } =
      await fireAgentStartWithLostResponse(absentRunLookup);

    // #when a tick runs an hour after the fire
    const later = await tickAfter(60 * 60_000);

    // #then the fire is recorded as unresolved and nothing is left deferred
    expect(later).toMatchObject({
      due: 0,
      failed: 1,
      reconciled: 1,
      deferred: 0,
    });
    expect(store.triggers).toEqual([
      expect.objectContaining({
        outcome: 'failed',
        error: 'start response lost',
        metadata: expect.objectContaining({ reason: 'dispatch-unresolved' }),
      }),
    ]);
    expect(events).toEqual([
      expect.objectContaining({
        outcome: 'deferred',
        reason: 'dispatch-indeterminate',
      }),
      expect.objectContaining({
        outcome: 'failed',
        reason: 'dispatch-unresolved',
      }),
    ]);
  });

  it.each([
    [
      'a millisecond short of an hour after its fire',
      60 * 60_000 - 1,
      absentRunLookup,
    ],
    [
      'an hour after its fire while the lookup fails without a status',
      60 * 60_000,
      pendingTargetReceipt,
    ],
    [
      'an hour after its fire while the lookup answers 403',
      60 * 60_000,
      async (): Promise<never> => {
        throw Object.assign(new Error('forbidden'), { status: 403 });
      },
    ],
  ] as const)('keeps a threadless agent start whose outcome is unknown deferred %s', async (_, elapsedMs, lookup) => {
    // #given a threadless agent start whose response was lost
    const { store, events, tickAfter } =
      await fireAgentStartWithLostResponse(lookup);

    // #when a tick runs without both an hour-old fire and a 404 lookup
    const later = await tickAfter(elapsedMs);

    // #then the fire stays deferred
    expect(later).toMatchObject({ deferred: 1, failed: 0 });
    expect(store.triggers[0]).toMatchObject({ outcome: 'deferred' });
    expect(events.filter((event) => event.outcome === 'failed')).toEqual([]);
  });

  it.each([
    400, 403, 404, 422,
  ])('settles a threaded signal refusal with status %s as failed and advances the schedule', async (statusCode) => {
    const store = new FakeStore();
    store.seed(threadedSchedule());
    const signalAgent = vi.fn(async () => {
      throw Object.assign(new Error('refused'), { status: statusCode });
    });
    const status = vi.fn(pendingTargetReceipt);
    const events: ScheduleTickAuditEvent[] = [];
    const result = await createScheduleTick({
      store,
      start: vi.fn(),
      signalAgent,
      status,
      now: () => NOW,
      audit: (event) => {
        events.push(event);
      },
    })();

    expect(result).toMatchObject({ fired: 0, failed: 1, deferred: 0 });
    expect(store.triggers[0]).toMatchObject({
      outcome: 'failed',
      error: 'refused',
      metadata: { reason: 'dispatch-refused' },
    });
    expect(store.schedules.get('schedule_a')?.nextFireAt).toBeGreaterThan(NOW);
    expect(signalAgent).toHaveBeenCalledOnce();
    expect(status).toHaveBeenCalledOnce();
    expect(events).toEqual([
      expect.objectContaining({
        outcome: 'failed',
        reason: 'dispatch-refused',
      }),
    ]);
  });

  it.each([
    409, 502, 503,
  ])('keeps a threaded signal refusal with status %s deferred', async (statusCode) => {
    const store = new FakeStore();
    store.seed(threadedSchedule());
    const result = await createScheduleTick({
      store,
      start: vi.fn(),
      now: () => NOW,
      signalAgent: async () => {
        throw Object.assign(new Error('retryable refusal'), {
          status: statusCode,
        });
      },
      status: pendingTargetReceipt,
    })();

    expect(result).toMatchObject({ deferred: 1, failed: 0 });
    expect(store.triggers[0]).toMatchObject({ outcome: 'deferred' });
  });

  it('keeps a workflow start refusal with status 404 deferred when status is unavailable', async () => {
    const store = new FakeStore();
    store.seed(workflowSchedule());
    const result = await createScheduleTick({
      store,
      now: () => NOW,
      start: async () => {
        throw Object.assign(new Error('refused'), { status: 404 });
      },
      status: pendingTargetReceipt,
    })();

    expect(result).toMatchObject({ fired: 0, failed: 0, deferred: 1 });
    expect(store.triggers[0]).toMatchObject({
      outcome: 'deferred',
      error: 'refused',
      metadata: { reason: 'dispatch-indeterminate' },
    });
  });

  it('dispatches arbitrary path-safe stored memory ids within the deployment', async () => {
    const store = new FakeStore();
    store.seed(
      workflowSchedule({
        target: {
          type: 'agent',
          agentId: 'a1',
          prompt: 'go',
          threadId: 'globex_thread',
          resourceId: 'globex_resource',
        },
      }),
    );
    const signalAgent = vi.fn(async ({ runId }) => ({
      action: 'wake' as const,
      outcome: 'succeeded' as const,
      runId,
    }));

    const result = await createScheduleTick({
      store,
      start: vi.fn(),
      signalAgent,
      now: () => NOW,
    })();

    expect(result).toMatchObject({ fired: 1, failed: 0 });
    expect(signalAgent).toHaveBeenCalledWith(
      expect.objectContaining({
        threaded: true,
      }),
    );
    expect(store.triggers[0]).toMatchObject({
      outcome: 'succeeded',
    });
  });

  it('consumes and audits a malformed stored agent target without dispatching it', async () => {
    const store = new FakeStore();
    store.seed(
      workflowSchedule({
        id: 'agent_malformed',
        target: {
          type: 'agent',
          agentId: 'a1',
          prompt: '',
        },
      }),
    );
    const startAgent = vi.fn();

    const result = await createScheduleTick({
      store,
      start: vi.fn(),
      startAgent,
      now: () => NOW,
    })();

    expect(result).toMatchObject({ failed: 1, fired: 0 });
    expect(startAgent).not.toHaveBeenCalled();
    expect(store.triggers[0]).toMatchObject({
      outcome: 'failed',
      metadata: { reason: 'invalid-agent-target' },
    });
    expect(store.schedules.get('agent_malformed')?.nextFireAt).toBeGreaterThan(
      NOW,
    );
  });

  it.each([
    {
      label: 'a threaded agent fire with no signalAgent seam',
      schedule: threadedSchedule(),
      withAgentSeams: false,
      capped: false,
      outcome: 'skipped',
      reason: 'agent-target-unsupported',
      target: 'agent',
    },
    {
      label: 'a run-capped threadless agent fire',
      schedule: threadlessSchedule(),
      withAgentSeams: true,
      capped: true,
      outcome: 'skipped',
      reason: 'run-capped',
      target: 'agent',
    },
    {
      label: 'a run-capped workflow fire',
      schedule: workflowSchedule(),
      withAgentSeams: false,
      capped: true,
      outcome: 'skipped',
      reason: 'run-capped',
      target: 'workflow',
    },
    {
      label: 'a workflow fire whose stored request context is not an object',
      schedule: workflowSchedule({
        target: {
          type: 'workflow',
          workflowId: 'wf',
          requestContext: 'x',
        } as never,
      }),
      withAgentSeams: false,
      capped: false,
      outcome: 'failed',
      reason: 'invalid-workflow-target',
      target: 'workflow',
    },
    {
      label: 'an agent fire whose stored thread has no resource',
      schedule: workflowSchedule({
        target: {
          type: 'agent',
          agentId: 'a1',
          prompt: 'go',
          threadId: 'acme_thread',
        },
      }),
      withAgentSeams: true,
      capped: false,
      outcome: 'failed',
      reason: 'invalid-agent-target',
      target: 'agent',
    },
    {
      label: 'an agent fire whose stored thread id is not path-safe',
      schedule: workflowSchedule({
        target: {
          type: 'agent',
          agentId: 'a1',
          prompt: 'go',
          threadId: 'a/b',
          resourceId: 'acme_resource',
        },
      }),
      withAgentSeams: true,
      capped: false,
      outcome: 'failed',
      reason: 'invalid-agent-target',
      target: 'agent',
    },
    {
      label: 'a threadless agent fire that stores a signal type',
      schedule: workflowSchedule({
        target: {
          type: 'agent',
          agentId: 'a1',
          prompt: 'go',
          signalType: 'reactive',
        },
      }),
      withAgentSeams: true,
      capped: false,
      outcome: 'failed',
      reason: 'invalid-agent-target',
      target: 'agent',
    },
  ])('records and audits $label as $outcome without dispatching it', async ({
    schedule,
    withAgentSeams,
    capped,
    outcome,
    reason,
    target,
  }) => {
    // #given a due schedule the tick skips or refuses before any dispatch
    const store = new FakeStore();
    store.seed(schedule);
    const start = vi.fn();
    const startAgent = vi.fn();
    const signalAgent = vi.fn();
    const events: ScheduleTickAuditEvent[] = [];

    // #when the tick fires it
    const result = await createScheduleTick({
      store,
      start,
      ...(withAgentSeams ? { startAgent, signalAgent } : {}),
      ...(capped ? { runCap: () => false } : {}),
      audit: (event) => {
        events.push(event);
      },
      now: () => NOW,
    })();

    // #then the fire is counted, recorded and audited once, and nothing is sent
    expect(result).toEqual({
      ...IDLE_TALLY,
      due: 1,
      skipped: outcome === 'skipped' ? 1 : 0,
      failed: outcome === 'failed' ? 1 : 0,
    });
    expect(store.triggers).toEqual([
      expect.objectContaining({
        outcome,
        runId: null,
        metadata: expect.objectContaining({ reason }),
      }),
    ]);
    expect(store.triggers[0]?.error).toEqual(
      outcome === 'failed' ? expect.any(String) : undefined,
    );
    expect(events).toEqual([
      expect.objectContaining({ target, outcome, reason }),
    ]);
    expect(start).not.toHaveBeenCalled();
    expect(startAgent).not.toHaveBeenCalled();
    expect(signalAgent).not.toHaveBeenCalled();
  });

  it.each([
    {
      label: 'a corrupt cron on a schedule of an unknown kind',
      schedule: workflowSchedule({
        cron: '0 0 30 2 *',
        target: { type: 'webhook' } as never,
      }),
      loseClaim: false,
      target: 'workflow',
      outcome: 'failed',
      reason: 'invalid-cron',
    },
    {
      label: 'a lost claim on a schedule of an unknown kind',
      schedule: workflowSchedule({ target: { type: 'webhook' } as never }),
      loseClaim: true,
      target: 'workflow',
      outcome: 'lost',
      reason: 'lost: concurrent-claim',
    },
    {
      label: 'a target of an unknown kind nested past the depth bound',
      schedule: workflowSchedule({
        target: {
          type: 'webhook',
          agentId: 'a1',
          inputData: { topic: nestedArray(MAX_RUN_INPUT_DEPTH) },
        } as never,
      }),
      loseClaim: false,
      target: 'workflow',
      outcome: 'failed',
      reason: 'unknown-target-kind',
    },
    {
      label: 'a target of an unknown kind the policy refuses by kind',
      schedule: workflowSchedule({
        target: { type: 'webhook', agentId: 'a1' } as never,
      }),
      loseClaim: false,
      target: 'workflow',
      outcome: 'failed',
      reason: 'unknown-target-kind',
    },
    {
      label: 'a corrupt cron on an agent schedule',
      schedule: workflowSchedule({
        cron: '0 0 30 2 *',
        target: { type: 'agent', agentId: 'a1', prompt: 'go' },
        ownerType: 'agent',
        ownerId: 'a1',
      }),
      loseClaim: false,
      target: 'agent',
      outcome: 'failed',
      reason: 'invalid-cron',
    },
    {
      label: 'a lost claim on an agent schedule',
      schedule: workflowSchedule({
        target: { type: 'agent', agentId: 'a1', prompt: 'go' },
        ownerType: 'agent',
        ownerId: 'a1',
      }),
      loseClaim: true,
      target: 'agent',
      outcome: 'lost',
      reason: 'lost: concurrent-claim',
    },
  ])('audits $label with target $target', async ({
    schedule,
    loseClaim,
    target,
    outcome,
    reason,
  }) => {
    // #given a due schedule, of an agent target or of a stored kind that is
    // neither workflow nor agent
    const store = new FakeStore();
    store.seed(schedule);
    const start = vi.fn();
    const events: ScheduleTickAuditEvent[] = [];

    // #when the tick fires it
    await createScheduleTick({
      store: loseClaim
        ? forwardingStore(store, { claimScheduleFire: async () => false })
        : store,
      start,
      audit: (event) => {
        events.push(event);
      },
      now: () => NOW,
    })();

    expect(events).toEqual([
      expect.objectContaining({ target, outcome, reason }),
    ]);
    expect(start).not.toHaveBeenCalled();
  });

  it.each([
    {
      label: 'a workflow inputData',
      field: 'inputData',
      schedule: workflowSchedule({
        target: {
          type: 'workflow',
          workflowId: 'wf',
          inputData: { topic: nestedArray(MAX_RUN_INPUT_DEPTH) },
        },
      }),
    },
    {
      label: 'a threaded agent stream request-context value',
      field: 'an ifIdle.streamOptions.requestContext value',
      schedule: threadedSchedule({
        target: {
          type: 'agent',
          agentId: 'a1',
          prompt: 'go',
          threadId: 'acme_thread',
          resourceId: 'acme_resource',
          ifIdle: {
            streamOptions: {
              requestContext: { app: nestedArray(MAX_RUN_INPUT_DEPTH + 1) },
            },
          },
        },
      }),
    },
    {
      label: 'a workflow target field the bound does not name',
      field: 'the schedule target',
      schedule: workflowSchedule({
        target: {
          type: 'workflow',
          workflowId: 'wf',
          extra: nestedArray(MAX_RUN_INPUT_DEPTH + 4),
        } as Schedule['target'],
      }),
    },
  ])('fails a fire whose stored $label nests past the run-input bound without dispatching it', async ({
    field,
    schedule,
  }) => {
    // #given a due schedule whose stored target nests past the bound
    const store = new FakeStore();
    store.seed(schedule);
    const start = vi.fn();
    const signalAgent = vi.fn();
    const audit = vi.fn();

    // #when the tick fires it
    const result = await createScheduleTick({
      store,
      start,
      signalAgent,
      status: pendingTargetReceipt,
      audit,
      now: () => NOW,
    })();

    // #then the fire is recorded and audited as failed with no dispatch
    // record, and the schedule advances
    expect(result).toMatchObject({ failed: 1, fired: 0, deferred: 0 });
    expect(audit).toHaveBeenCalledWith(
      expect.objectContaining({ outcome: 'failed', reason: 'input-too-deep' }),
    );
    expect(start).not.toHaveBeenCalled();
    expect(signalAgent).not.toHaveBeenCalled();
    expect(store.triggers).toHaveLength(1);
    expect(store.triggers[0]).toMatchObject({
      outcome: 'failed',
      error: runInputDepthMessage(field),
      metadata: { reason: 'input-too-deep' },
    });
    expect(store.triggers[0]?.metadata?.dispatchRef).toBeUndefined();
    expect(store.schedules.get(schedule.id)?.nextFireAt).toBeGreaterThan(NOW);
  });

  it.each([
    'start',
    'signal',
  ] as const)('settles and audits a deferred %s fire whose stored dispatch target nests past the bound as malformed when its lookup throws, without dispatching it', async (mode) => {
    // #given a deferred fire whose stored dispatch record carries a provider
    // option nested past the depth SQLite parses, and a lookup that throws
    const store = new FakeStore();
    store.triggers.push(deferredDeepAgentFire(PAST_SQLITE_JSON_DEPTH, mode));
    const status = vi.fn(pendingTargetReceipt);
    const startAgent = vi.fn();
    const signalAgent = vi.fn();
    const events: ScheduleTickAuditEvent[] = [];

    // #when the tick reconciles it
    const result = await createScheduleTick({
      store,
      start: vi.fn(),
      startAgent,
      signalAgent,
      status,
      audit: (event) => {
        events.push(event);
      },
      now: () => NOW,
    })();

    // #then the lookup ran once, the fire is settled as malformed with the
    // lookup's error and the dispatch's identifiers, nothing is left deferred,
    // no dispatch was sent again, and the settlement is audited with the
    // stored dispatch's target
    expect(status).toHaveBeenCalledOnce();
    expect(startAgent).not.toHaveBeenCalled();
    expect(signalAgent).not.toHaveBeenCalled();
    expect(result).toEqual({ ...IDLE_TALLY, failed: 1, reconciled: 1 });
    expect(store.triggers[0]).toMatchObject({
      outcome: 'failed',
      metadata: {
        reason: 'invalid-deferred-dispatch',
        statusError: expect.any(String),
        dispatchRef: { dispatchId: 'dispatch-deep', mode },
      },
    });
    expect(store.triggers[0]?.metadata?.dispatchRef).not.toHaveProperty(
      'agentTarget',
    );
    expect(events).toEqual([
      {
        type: 'schedule.fire',
        scheduleId: 'agent_deep',
        target: 'agent',
        outcome: 'failed',
        reason: 'invalid-deferred-dispatch',
        runId: 'run-deep',
        timestamp: expect.any(String),
      },
    ]);
  });

  it("settles and audits a deferred fire claimed without a dispatch record as failed with its schedule's target", async () => {
    // #given a deferred fire whose claim was stored before any dispatch
    // record, and the stored workflow schedule it belongs to
    const store = new FakeStore();
    store.seed(
      workflowSchedule({ id: 'schedule_claimed', nextFireAt: NOW + 60_000 }),
    );
    store.triggers.push(claimedWithoutDispatch('schedule_claimed'));
    const events: ScheduleTickAuditEvent[] = [];

    // #when the tick reconciles it
    const result = await createScheduleTick({
      store,
      start: vi.fn(),
      audit: (event) => {
        events.push(event);
      },
      now: () => NOW,
    })();

    // #then the fire is settled as failed, and the settlement is audited with
    // the schedule's target
    expect(result).toEqual({ ...IDLE_TALLY, failed: 1, reconciled: 1 });
    expect(store.triggers).toEqual([
      expect.objectContaining({
        outcome: 'failed',
        metadata: expect.objectContaining({
          reason: 'invalid-deferred-dispatch',
        }),
      }),
    ]);
    expect(events).toEqual([
      {
        type: 'schedule.fire',
        scheduleId: 'schedule_claimed',
        target: 'workflow',
        outcome: 'failed',
        reason: 'invalid-deferred-dispatch',
        runId: 'run-claimed',
        timestamp: expect.any(String),
      },
    ]);
  });

  it.each<[string, Partial<ScheduleTickStore>]>([
    ['is no longer stored', {}],
    [
      'cannot be read',
      {
        getSchedule: async () => {
          throw new Error('D1 read failed');
        },
      },
    ],
  ])('settles a deferred fire claimed without a dispatch record whose schedule %s, and logs it in place of an audit event', async (_label, overrides) => {
    // #given a deferred fire claimed without a dispatch record, and a store
    // that returns no schedule for it or fails to read it
    const store = new FakeStore();
    store.triggers.push(claimedWithoutDispatch('schedule_gone'));
    const events: ScheduleTickAuditEvent[] = [];
    const log = vi.spyOn(console, 'error').mockImplementation(() => undefined);

    // #when the tick reconciles it
    try {
      const result = await createScheduleTick({
        store: forwardingStore(store, overrides),
        start: vi.fn(),
        audit: (event) => {
          events.push(event);
        },
        now: () => NOW,
      })();

      // #then the fire is still settled as failed, no event goes out, and the
      // tick logs the fire it did not audit
      expect(result).toEqual({ ...IDLE_TALLY, failed: 1, reconciled: 1 });
      expect(store.triggers[0]).toMatchObject({ outcome: 'failed' });
      expect(events).toEqual([]);
      expect(loggedTypes(log.mock.calls)).toEqual([
        'schedule-tick-bookkeeping-error',
      ]);
    } finally {
      log.mockRestore();
    }
  });

  it('settles and audits as a workflow a deferred fire claimed without a dispatch record whose schedule stores a target kind other than workflow or agent', async () => {
    // #given a deferred fire claimed without a dispatch record, and a store
    // that returns its schedule with an unknown target kind
    const store = new FakeStore();
    store.triggers.push(claimedWithoutDispatch('schedule_foreign'));
    const events: ScheduleTickAuditEvent[] = [];
    const log = vi.spyOn(console, 'error').mockImplementation(() => undefined);

    // #when the tick reconciles it
    try {
      const result = await createScheduleTick({
        store: forwardingStore(store, {
          getSchedule: async () =>
            workflowSchedule({
              id: 'schedule_foreign',
              target: { type: 'webhook' } as never,
            }),
        }),
        start: vi.fn(),
        audit: (event) => {
          events.push(event);
        },
        now: () => NOW,
      })();

      expect(result).toEqual({ ...IDLE_TALLY, failed: 1, reconciled: 1 });
      expect(store.triggers[0]).toMatchObject({ outcome: 'failed' });
      expect(events).toEqual([
        {
          type: 'schedule.fire',
          scheduleId: 'schedule_foreign',
          target: 'workflow',
          outcome: 'failed',
          reason: 'invalid-deferred-dispatch',
          runId: 'run-claimed',
          timestamp: expect.any(String),
        },
      ]);
      expect(log).not.toHaveBeenCalled();
    } finally {
      log.mockRestore();
    }
  });

  it('resolves a deferred fire whose stored dispatch target nests past the bound from its lookup without dispatching it again', async () => {
    // #given a deferred threadless agent start whose stored dispatch record
    // carries a provider option past the run-input bound, and a lookup that
    // finds its run
    const store = new FakeStore();
    store.triggers.push(deferredDeepAgentFire(MAX_RUN_INPUT_DEPTH + 1));
    const status = vi.fn(async (ref) => ({
      runId: ref.runId,
      status: 'running',
    }));
    const startAgent = vi.fn();

    // #when the tick reconciles it
    const result = await createScheduleTick({
      store,
      start: vi.fn(),
      startAgent,
      status,
      now: () => NOW,
    })();

    // #then the fire is recorded from the lookup with the dispatch's
    // identifiers and without its target, and nothing is sent again
    expect(status).toHaveBeenCalledOnce();
    expect(status).toHaveBeenCalledWith(
      expect.objectContaining({
        dispatchId: 'dispatch-deep',
        runId: 'run-deep',
        mode: 'start',
      }),
    );
    expect(startAgent).not.toHaveBeenCalled();
    expect(result).toEqual({ ...IDLE_TALLY, fired: 1, reconciled: 1 });
    expect(store.triggers[0]).toMatchObject({
      outcome: 'published',
      runId: 'run-deep',
      metadata: { reason: 'dispatch-reconciled' },
    });
    expect(store.triggers[0]?.metadata?.dispatchRef).toEqual({
      scheduleId: 'agent_deep',
      dispatchId: 'dispatch-deep',
      runId: 'run-deep',
      target: 'agent',
      mode: 'start',
      agentId: 'a1',
      threadId: 'topology-thread',
    });
  });

  it('settles a deferred fire SQLite cannot parse on D1 storage and keeps firing due schedules', async () => {
    // #given D1 storage holding a due workflow schedule, and a deferred fire of
    // another schedule whose dispatch record nests past the depth SQLite parses
    const store = new D1SchedulesStorage(
      sqliteUnitDatabase(openSqlite()) as unknown as ScheduleDatabase,
    );
    await store.createSchedule(
      scheduleWithCreatorRole(workflowSchedule(), 'operator'),
    );
    await store.createSchedule(
      scheduleWithCreatorRole(
        workflowSchedule({ id: 'schedule_deep', nextFireAt: NOW + 60_000 }),
        'operator',
      ),
    );
    await store.recordTrigger({
      id: 'dispatch-deep',
      scheduleId: 'schedule_deep',
      runId: 'run-deep',
      scheduledFireAt: NOW - 5000,
      actualFireAt: NOW - 5000,
      outcome: 'deferred',
      metadata: {
        dispatchState: 'prepared',
        dispatchRef: {
          scheduleId: 'schedule_deep',
          dispatchId: 'dispatch-deep',
          runId: 'run-deep',
          target: 'workflow',
          workflowId: 'wf',
          workflowTarget: {
            type: 'workflow',
            workflowId: 'wf',
            inputData: { topic: nestedArray(PAST_SQLITE_JSON_DEPTH) },
          },
        },
      },
    });
    const start = vi.fn(async () => ({ runId: 'run-1', status: 'running' }));

    // #when the tick runs
    const result = await createScheduleTick({ store, start, now: () => NOW })();

    // #then the due schedule fires, and the deep fire is settled from its
    // lookup, with shallow metadata, and not listed as deferred
    expect(result).toMatchObject({ fired: 1 });
    expect(start).toHaveBeenCalledOnce();
    expect(await store.listDeferredTriggers()).toEqual([]);
    expect(await store.listTriggers('schedule_deep')).toEqual([
      expect.objectContaining({
        outcome: 'failed',
        metadata: expect.objectContaining({
          reason: 'start-error-confirmed',
          dispatchRef: {
            scheduleId: 'schedule_deep',
            dispatchId: 'dispatch-deep',
            runId: 'run-deep',
            target: 'workflow',
            workflowId: 'wf',
          },
        }),
      }),
    ]);
  });

  it('fires due schedules and then fails the pass when listing the deferred fires fails', async () => {
    // #given a due workflow schedule and a store whose deferred listing throws
    const store = new FakeStore();
    store.seed(workflowSchedule());
    const start = vi.fn(async () => ({ runId: 'run-1', status: 'running' }));

    // #when the tick runs
    const pass = createScheduleTick({
      store: forwardingStore(store, {
        listDeferredTriggers: async () => {
          throw new Error('malformed JSON');
        },
      }),
      start,
      now: () => NOW,
    })();

    // #then the due schedule still fires, and the pass fails with the
    // listing's error
    await expect(pass).rejects.toThrow('malformed JSON');
    expect(start).toHaveBeenCalledOnce();
  });

  it('reconciles the deferred fires after one whose malformed settlement cannot be written', async () => {
    // #given a malformed deferred fire whose settlement write fails and whose
    // schedule is stored, listed ahead of a deferred workflow fire whose run
    // the target holds
    const store = new FakeStore();
    const events: ScheduleTickAuditEvent[] = [];
    store.seed(
      workflowSchedule({ id: 'schedule_bad', nextFireAt: NOW + 60_000 }),
    );
    store.triggers.push(
      {
        id: 'dispatch-bad',
        scheduleId: 'schedule_bad',
        runId: 'run-bad',
        scheduledFireAt: NOW - 2000,
        actualFireAt: NOW - 2000,
        outcome: 'deferred',
        metadata: { dispatchRef: { scheduleId: 'schedule_bad' } },
      },
      {
        id: 'dispatch-good',
        scheduleId: 'schedule_good',
        runId: 'run-good',
        scheduledFireAt: NOW - 1000,
        actualFireAt: NOW - 1000,
        outcome: 'deferred',
        metadata: {
          dispatchRef: {
            scheduleId: 'schedule_good',
            dispatchId: 'dispatch-good',
            runId: 'run-good',
            target: 'workflow',
            workflowId: 'wf',
            workflowTarget: {
              type: 'workflow',
              workflowId: 'wf',
              inputData: { topic: 'x' },
            },
          },
        },
      },
    );
    const log = vi.spyOn(console, 'error').mockImplementation(() => {});

    // #when the tick reconciles them
    let result: Awaited<ReturnType<ReturnType<typeof createScheduleTick>>>;
    try {
      result = await createScheduleTick({
        store: forwardingStore(store, {
          recordTrigger: async (trigger) => {
            if (trigger.id === 'dispatch-bad')
              throw new Error('settlement write failed');
            await store.recordTrigger(trigger);
          },
        }),
        start: vi.fn(),
        status: async () => ({ runId: 'run-good', status: 'running' }),
        audit: (event) => {
          events.push(event);
        },
        now: () => NOW,
      })();
    } finally {
      log.mockRestore();
    }

    // #then the fire after the failed write is still reconciled, the
    // unwritten one is counted as still deferred, and only the reconciled fire
    // is audited
    expect(
      store.triggers.find((trigger) => trigger.id === 'dispatch-good'),
    ).toMatchObject({ outcome: 'published' });
    expect(events).toEqual([
      expect.objectContaining({
        scheduleId: 'schedule_good',
        outcome: 'published',
      }),
    ]);
    expect(result).toMatchObject({
      failed: 0,
      reconciled: 1,
      fired: 1,
      deferred: 1,
    });
  });

  const SIGNAL_DISPATCH_REF = {
    scheduleId: 'schedule_a',
    dispatchId: 'dispatch-signal',
    runId: 'run-signal',
    target: 'agent',
    mode: 'signal',
    agentId: 'a1',
    threadId: 'acme_thread',
    agentTarget: {
      type: 'agent',
      agentId: 'a1',
      prompt: 'go',
      threadId: 'acme_thread',
      resourceId: 'acme_resource',
    },
  };

  it.each([
    {
      label: 'by a lookup that answers its run',
      trigger: {
        id: 'dispatch-run',
        scheduleId: 'schedule_run',
        runId: 'run-1',
        scheduledFireAt: NOW - 1000,
        actualFireAt: NOW - 1000,
        outcome: 'deferred',
        metadata: {
          dispatchState: 'prepared',
          dispatchRef: {
            scheduleId: 'schedule_run',
            dispatchId: 'dispatch-run',
            runId: 'run-1',
            target: 'workflow',
            workflowId: 'wf',
            workflowTarget: { type: 'workflow', workflowId: 'wf' },
          },
        },
      } satisfies ScheduleTrigger,
      seams: {
        status: async (ref) => ({ runId: ref.runId, status: 'success' }),
      } satisfies ReconcileSeams,
    },
    {
      label: 'by a redelivered signal that returns a receipt',
      trigger: {
        id: 'dispatch-signal',
        scheduleId: 'schedule_a',
        runId: 'run-signal',
        scheduledFireAt: NOW - 1000,
        actualFireAt: NOW - 1000,
        outcome: 'deferred',
        metadata: {
          dispatchState: 'prepared',
          dispatchRef: SIGNAL_DISPATCH_REF,
        },
      } satisfies ScheduleTrigger,
      seams: {
        status: pendingTargetReceipt,
        signalAgent: async () =>
          createScheduleAgentDispatchReceipt('deliver', {
            runId: 'active_run',
            signalId: 'dispatch-signal',
          }),
      } satisfies ReconcileSeams,
    },
    {
      label: 'from the stored receipt of a refused redelivery',
      trigger: {
        id: 'dispatch-signal',
        scheduleId: 'schedule_a',
        runId: 'run-signal',
        scheduledFireAt: NOW - 1000,
        actualFireAt: NOW - 1000,
        outcome: 'deferred',
        metadata: {
          dispatchState: 'settled',
          dispatchReceipt: createScheduleAgentDispatchReceipt('deliver', {
            runId: 'active_run',
            signalId: 'dispatch-signal',
          }),
          dispatchRef: SIGNAL_DISPATCH_REF,
        },
      } satisfies ScheduleTrigger,
      seams: {
        status: pendingTargetReceipt,
        signalAgent: async () => {
          throw Object.assign(new Error('gone'), { status: 404 });
        },
      } satisfies ReconcileSeams,
    },
    {
      label:
        'by a lookup that answers the run of a dispatch whose target nests past the bound',
      trigger: deferredDeepAgentFire(MAX_RUN_INPUT_DEPTH + 1),
      seams: {
        status: async (ref) => ({ runId: ref.runId, status: 'success' }),
      } satisfies ReconcileSeams,
    },
  ])('counts a deferred fire resolved $label whose settlement cannot be written as still deferred', async ({
    trigger,
    seams,
  }) => {
    // #given a deferred fire the target can resolve, and a store whose write
    // of that fire's settlement fails
    const store = new FakeStore();
    store.triggers.push(trigger);
    const status = vi.fn(seams.status);
    const log = vi.spyOn(console, 'error').mockImplementation(() => undefined);

    // #when the tick reconciles it
    try {
      const result = await createScheduleTick({
        store: forwardingStore(store, {
          recordTrigger: async (written) => {
            if (written.id === trigger.id) {
              throw new Error('settlement write failed');
            }
            await store.recordTrigger(written);
          },
        }),
        start: vi.fn(),
        now: () => NOW,
        ...seams,
        status,
      })();

      // #then the target was asked, and the fire counts as deferred only and
      // stays deferred
      expect(status).toHaveBeenCalledOnce();
      expect(result).toEqual({ ...IDLE_TALLY, deferred: 1 });
      expect(store.triggers[0]).toMatchObject({ outcome: 'deferred' });
      expect(loggedTypes(log.mock.calls)).toEqual([
        'schedule-tick-bookkeeping-error',
      ]);
    } finally {
      log.mockRestore();
    }
  });

  it('audits an unadvanceable cron, writes no trigger, and leaves the row due', async () => {
    // #given a stored row whose cron is syntactically legal — so a facade that
    // validates at create can have accepted it — but has no future occurrence,
    // which is what computeNextFireAt throws on
    const store = new FakeStore();
    store.seed(
      workflowSchedule({ id: 'schedule_corrupt', cron: '0 0 30 2 *' }),
    );
    const start = vi.fn();
    const events: ScheduleTickAuditEvent[] = [];
    const tick = createScheduleTick({
      store,
      start,
      audit: (event) => {
        events.push(event);
      },
      now: () => NOW,
    });

    // #when
    const first = await tick();

    // #then the pass audits the failure and dispatches nothing; nextFireAt is
    // untouched, so no trigger identifies a claim
    expect(first).toMatchObject({ due: 1, failed: 1, fired: 0, lost: 0 });
    expect(start).not.toHaveBeenCalled();
    expect(store.triggers).toEqual([]);
    expect(store.schedules.get('schedule_corrupt')?.nextFireAt).toBe(
      NOW - 1000,
    );
    expect(events).toEqual([
      expect.objectContaining({ outcome: 'failed', reason: 'invalid-cron' }),
    ]);

    // #and the row is still due: it is selected again and holds a slot of the
    // bounded page until an operator repairs or removes it
    expect(await tick()).toMatchObject({ due: 1, failed: 1 });
    expect(store.triggers).toEqual([]);
    expect(events).toHaveLength(2);
  });

  it.each([
    ['the run cap throws', 'run-cap-error'],
    ['the capped skip write throws', 'post-claim-error'],
  ])('settles the claim once when %s', async (_scenario, reason) => {
    const store = new FakeStore();
    const schedule = workflowSchedule();
    store.seed(schedule);
    const start = vi.fn();
    const audit = vi.fn<NonNullable<ScheduleTickOptions['audit']>>();
    const tick = createScheduleTick({
      store: forwardingStore(store, {
        recordTrigger: async (trigger) => {
          if (trigger.outcome === 'skipped')
            throw new Error('skip write failed');
          await store.recordTrigger(trigger);
        },
      }),
      start,
      audit,
      runCap: async () => {
        if (reason === 'run-cap-error') throw new Error('run cap unavailable');
        return false;
      },
      now: () => NOW,
    });

    expect(await tick()).toEqual({ ...IDLE_TALLY, due: 1, failed: 1 });
    expect(await tick()).toEqual(IDLE_TALLY);
    expect(store.triggers).toMatchObject([
      { outcome: 'failed', metadata: { reason } },
    ]);
    expect(audit).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        type: 'schedule.fire',
        scheduleId: schedule.id,
        outcome: 'failed',
        reason,
      }),
    );
    expect(start).not.toHaveBeenCalled();
  });

  it.each([
    {
      label: 'a run-capped fire whose audit fails',
      schedule: workflowSchedule(),
      capped: true,
      auditFails: true,
      overrides: (): Partial<ScheduleTickStore> => ({}),
      tally: { skipped: 1 },
      triggers: [expect.objectContaining({ outcome: 'skipped' })],
    },
    {
      label: 'an unadvanceable cron whose audit fails',
      schedule: workflowSchedule({
        id: 'schedule_corrupt',
        cron: '0 0 30 2 *',
      }),
      capped: false,
      auditFails: true,
      overrides: (): Partial<ScheduleTickStore> => ({}),
      tally: { failed: 1 },
      triggers: [],
    },
    {
      label: 'a lost claim whose audit fails',
      schedule: workflowSchedule(),
      capped: false,
      auditFails: true,
      overrides: (): Partial<ScheduleTickStore> => ({
        claimScheduleFire: async () => false,
      }),
      tally: { lost: 1 },
      triggers: [],
    },
  ])('counts $label once', async ({
    schedule,
    capped,
    auditFails,
    overrides,
    tally,
    triggers,
  }) => {
    // #given a due schedule whose fire dispatches nothing, and a bookkeeping
    // write or audit that throws
    const store = new FakeStore();
    store.seed(schedule);
    const log = vi.spyOn(console, 'error').mockImplementation(() => undefined);

    // #when the tick runs
    try {
      const result = await createScheduleTick({
        store: forwardingStore(store, overrides()),
        start: vi.fn(),
        ...(capped ? { runCap: () => false } : {}),
        ...(auditFails
          ? {
              audit: () => {
                throw new Error('audit sink unavailable');
              },
            }
          : {}),
        now: () => NOW,
      })();

      // #then the fire is counted once, the failure is logged as bookkeeping,
      // and the loop's per-schedule error path is not taken
      expect(result).toEqual({ ...IDLE_TALLY, due: 1, ...tally });
      expect(store.triggers).toEqual(triggers);
      expect(loggedTypes(log.mock.calls)).toEqual([
        'schedule-tick-bookkeeping-error',
      ]);
    } finally {
      log.mockRestore();
    }
  });

  it('rejects invalid limits synchronously and treats zero as a no-op', async () => {
    const store = new FakeStore();
    store.seed(workflowSchedule());
    for (const limit of [
      -1,
      1.5,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      Number.MAX_SAFE_INTEGER + 1,
    ]) {
      expect(() =>
        createScheduleTick({ store, start: vi.fn(), limit }),
      ).toThrow(RangeError);
    }
    const start = vi.fn();
    await expect(
      createScheduleTick({ store, start, limit: 0 })(),
    ).resolves.toEqual({
      due: 0,
      fired: 0,
      skipped: 0,
      failed: 0,
      deferred: 0,
      reconciled: 0,
      lost: 0,
    });
    expect(start).not.toHaveBeenCalled();
  });

  it('uses the infrastructure deployment tag instead of schedule metadata', async () => {
    // #given a due workflow schedule carrying a forged legacy metadata tag
    const store = new FakeStore();
    store.seed(workflowSchedule({ metadata: { tenantId: 'forged' } }));
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const events: ScheduleTickAuditEvent[] = [];

    // #when
    const result = await createScheduleTick({
      store,
      start,
      deploymentTag: 'acme',
      audit: (event) => {
        events.push(event);
      },
      now: () => NOW,
    })();

    // #then the legacy value has no authority; infrastructure attribution wins
    expect(result).toMatchObject({ fired: 1, failed: 0 });
    expect(start).toHaveBeenCalledOnce();
    expect(store.triggers[0]).toMatchObject({
      outcome: 'published',
      metadata: { deploymentTag: 'acme' },
    });
    expect(events).toEqual([
      expect.objectContaining({
        deploymentTag: 'acme',
        outcome: 'published',
      }),
    ]);
  });

  it('records a failed trigger when the start seam throws (schedule already advanced)', async () => {
    // #given a due schedule and a start that throws
    const store = new FakeStore();
    store.seed(workflowSchedule());
    const start = vi.fn(async () => {
      throw new Error('DO unavailable');
    });

    // #when
    const result = await createScheduleTick({ store, start, now: () => NOW })();

    // #then a failed trigger carrying the error; the schedule stayed advanced
    expect(result.failed).toBe(1);
    expect(store.triggers[0]).toMatchObject({
      outcome: 'failed',
      error: 'DO unavailable',
    });
    expect(store.schedules.get('schedule_a')?.nextFireAt).toBeGreaterThan(NOW);
  });

  it('records a committed run as published when the start response is lost', async () => {
    const store = new FakeStore();
    store.seed(workflowSchedule());
    const start = vi.fn(async () => {
      throw new Error('response lost');
    });
    const status = vi.fn(async (ref) => ({
      runId: ref.runId,
      status: 'suspended',
    }));

    const result = await createScheduleTick({
      store,
      start,
      status,
      now: () => NOW,
    })();

    expect(result).toMatchObject({ fired: 1, failed: 0, deferred: 0 });
    expect(status).toHaveBeenCalledTimes(1);
    expect(store.triggers).toHaveLength(1);
    expect(store.triggers[0]).toMatchObject({
      outcome: 'published',
      runId: status.mock.calls[0]?.[0].runId,
      metadata: {
        reason: 'dispatch-reconciled',
        dispatchRef: expect.objectContaining({ target: 'workflow' }),
      },
    });
    expect(store.triggers[0]?.error).toBeUndefined();
  });

  it('persists an indeterminate dispatch and reconciles it on a later tick', async () => {
    const store = new FakeStore();
    store.seed(workflowSchedule());
    const start = vi.fn(async () => {
      throw new Error('response lost');
    });
    const status = vi
      .fn()
      .mockRejectedValueOnce(new Error('target unavailable'))
      .mockImplementation(async (ref) => ({
        runId: ref.runId,
        status: 'success',
      }));
    const tick = createScheduleTick({ store, start, status, now: () => NOW });

    const first = await tick();
    expect(first).toMatchObject({ fired: 0, failed: 0, deferred: 1 });
    expect(store.triggers).toHaveLength(1);
    expect(store.triggers[0]).toMatchObject({
      outcome: 'deferred',
      metadata: {
        reason: 'dispatch-indeterminate',
        dispatchRef: expect.objectContaining({ target: 'workflow' }),
      },
    });

    const second = await tick();
    expect(second).toMatchObject({
      due: 0,
      fired: 1,
      failed: 0,
      deferred: 0,
      reconciled: 1,
    });
    expect(start).toHaveBeenCalledTimes(1);
    expect(store.triggers).toHaveLength(1);
    expect(store.triggers[0]).toMatchObject({
      outcome: 'published',
      metadata: { reason: 'dispatch-reconciled' },
    });
  });

  it('redispatches an indeterminate threaded signal with its canonical stable envelope', async () => {
    const store = new FakeStore();
    store.seed(
      workflowSchedule({
        id: 'agent_schedule',
        target: {
          type: 'agent',
          agentId: 'a1',
          prompt: 'go',
          threadId: 'acme_thread',
          resourceId: 'acme_resource',
          signalType: 'reactive',
          tagName: 'scheduled',
          attributes: { source: 'test' },
        },
      }),
    );
    const signalAgent = vi
      .fn(async (_input: ScheduleTickSignalAgentInput) => ({
        action: 'deliver' as const,
        outcome: 'delivered' as const,
        runId: 'active_run',
        signalId: 'unused',
      }))
      .mockRejectedValueOnce(new Error('response lost'));
    const status = vi.fn(async () => {
      throw new Error('target receipt pending');
    });
    const tick = createScheduleTick({
      store,
      start: vi.fn(),
      signalAgent,
      status,
      now: () => NOW,
    });

    expect(await tick()).toMatchObject({ deferred: 1, fired: 0 });
    const firstInput = signalAgent.mock.calls[0]?.[0];
    expect(firstInput).toBeDefined();
    expect(store.triggers[0]).toMatchObject({
      outcome: 'deferred',
      metadata: {
        dispatchState: 'prepared',
        dispatchRef: {
          mode: 'signal',
          agentTarget: expect.objectContaining({
            signalType: 'reactive',
            tagName: 'scheduled',
          }),
        },
      },
    });

    expect(await tick()).toMatchObject({
      due: 0,
      fired: 1,
      reconciled: 1,
      deferred: 0,
    });
    expect(signalAgent).toHaveBeenCalledTimes(2);
    expect(signalAgent.mock.calls[1]?.[0]).toEqual(firstInput);
    expect(store.triggers[0]).toMatchObject({
      outcome: 'delivered',
      runId: 'active_run',
    });
  });

  it('settles a deferred threaded signal retry refusal with its own error message', async () => {
    const store = new FakeStore();
    store.seed(threadedSchedule());
    const signalAgent = vi
      .fn(async () => {
        throw Object.assign(new Error('gone'), { status: 404 });
      })
      .mockRejectedValueOnce(new Error('first'));
    const tick = createScheduleTick({
      store,
      start: vi.fn(),
      signalAgent,
      now: () => NOW,
      status: pendingTargetReceipt,
    });
    expect(await tick()).toMatchObject({ deferred: 1 });
    expect(store.triggers[0]).toMatchObject({ error: 'first' });

    const result = await tick();

    expect(result).toMatchObject({ failed: 1, reconciled: 1, deferred: 0 });
    expect(store.triggers[0]).toMatchObject({
      outcome: 'failed',
      error: 'gone',
      metadata: { reason: 'dispatch-refused' },
    });
  });

  it('preserves a delivered threaded fire when a stale reconcile receives a refusal', async () => {
    const store = new FakeStore();
    store.seed(threadedSchedule());
    const signalAgent = vi
      .fn(async (_input: ScheduleTickSignalAgentInput) => ({
        action: 'deliver' as const,
        outcome: 'delivered' as const,
        runId: 'active_run',
        signalId: 'signal_1',
      }))
      .mockRejectedValueOnce(new Error('first'));
    const status = vi.fn(pendingTargetReceipt);
    const tick = createScheduleTick({
      store,
      start: vi.fn(),
      signalAgent,
      status,
      now: () => NOW,
    });
    expect(await tick()).toMatchObject({ deferred: 1 });
    const stale = structuredClone(store.triggers[0]);
    if (!stale) throw new Error('expected a prepared trigger');
    expect(await tick()).toMatchObject({ fired: 1, reconciled: 1 });
    expect(store.triggers[0]).toMatchObject({ outcome: 'delivered' });
    const staleStore = forwardingStore(store, {
      listDeferredTriggers: async () => [stale],
    });
    const events: ScheduleTickAuditEvent[] = [];

    const result = await createScheduleTick({
      store: staleStore,
      start: vi.fn(),
      status,
      now: () => NOW,
      signalAgent: async () => {
        throw Object.assign(new Error('gone'), { status: 404 });
      },
      audit: (event) => {
        events.push(event);
      },
    })();

    expect(store.triggers[0]).toMatchObject({ outcome: 'delivered' });
    expect(result).toMatchObject({
      failed: 0,
      reconciled: 0,
      deferred: 0,
      fired: 0,
    });
    expect(events.filter((event) => event.outcome === 'failed')).toEqual([]);
  });

  it('records a deferred threaded fire from the receipt its target stored when a redelivery is refused', async () => {
    // #given a threaded fire whose first signal response was lost, and whose
    // target then stored a receipt for it
    const store = new FakeStore();
    store.seed(threadedSchedule());
    const signalAgent = vi
      .fn(async () => {
        throw Object.assign(new Error('gone'), { status: 404 });
      })
      .mockRejectedValueOnce(new Error('response lost'));
    const events: ScheduleTickAuditEvent[] = [];
    const tick = createScheduleTick({
      store,
      start: vi.fn(),
      signalAgent,
      status: pendingTargetReceipt,
      now: () => NOW,
      audit: (event) => {
        events.push(event);
      },
    });
    expect(await tick()).toMatchObject({ deferred: 1 });
    const deferred = store.triggers[0];
    if (!deferred?.id) throw new Error('expected a deferred trigger');
    store.triggers[0] = {
      ...deferred,
      metadata: {
        ...deferred.metadata,
        dispatchState: 'settled',
        dispatchReceipt: createScheduleAgentDispatchReceipt('deliver', {
          runId: 'active_run',
          signalId: deferred.id,
        }),
      },
    };

    // #when a later pass sends the signal again and the target refuses it
    const result = await tick();

    // #then the fire is recorded from the stored receipt
    expect(result).toMatchObject({
      fired: 1,
      reconciled: 1,
      failed: 0,
      deferred: 0,
    });
    expect(store.triggers[0]).toMatchObject({
      outcome: 'delivered',
      runId: 'active_run',
    });
    expect(signalAgent).toHaveBeenCalledTimes(2);
    expect(events).toEqual([
      expect.objectContaining({ outcome: 'deferred' }),
      expect.objectContaining({ outcome: 'delivered', runId: 'active_run' }),
    ]);
  });

  it('keeps a refused threaded fire deferred when failure bookkeeping rejects', async () => {
    const store = new FakeStore();
    store.seed(threadedSchedule());
    const throwingStore = forwardingStore(store, {
      failDeferredTrigger: async () => {
        throw new Error('D1 failure write unavailable');
      },
    });
    const events: ScheduleTickAuditEvent[] = [];
    const log = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    try {
      const result = await createScheduleTick({
        store: throwingStore,
        start: vi.fn(),
        now: () => NOW,
        signalAgent: async () => {
          throw Object.assign(new Error('refused'), { status: 404 });
        },
        status: pendingTargetReceipt,
        audit: (event) => {
          events.push(event);
        },
      })();

      expect(result).toMatchObject({ deferred: 1, failed: 0 });
      expect(store.triggers[0]).toMatchObject({ outcome: 'deferred' });
      expect(log).toHaveBeenCalledOnce();
      expect(JSON.parse(log.mock.calls[0]?.[0] as string)).toMatchObject({
        type: 'schedule-tick-bookkeeping-error',
      });
      expect(events.filter((event) => event.outcome === 'failed')).toEqual([]);
    } finally {
      log.mockRestore();
    }
  });

  it('settles a refused threaded fire when its failure audit throws', async () => {
    const store = new FakeStore();
    store.seed(threadedSchedule());
    const log = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    try {
      const result = await createScheduleTick({
        store,
        start: vi.fn(),
        now: () => NOW,
        signalAgent: async () => {
          throw Object.assign(new Error('refused'), { status: 404 });
        },
        status: pendingTargetReceipt,
        audit: () => {
          throw new Error('audit sink unavailable');
        },
      })();

      expect(result).toMatchObject({ failed: 1 });
      expect(store.triggers[0]).toMatchObject({ outcome: 'failed' });
      expect(log).toHaveBeenCalledOnce();
      expect(JSON.parse(log.mock.calls[0]?.[0] as string)).toMatchObject({
        type: 'schedule-tick-bookkeeping-error',
      });
    } finally {
      log.mockRestore();
    }
  });

  it('rotates permanently unavailable deferred rows so newer dispatches reconcile', async () => {
    const store = new FakeStore();
    for (const [index, runId] of [
      'run_bad_1',
      'run_bad_2',
      'run_good',
    ].entries()) {
      store.triggers.push({
        id: `trigger_${index}`,
        scheduleId: `schedule_${index}`,
        runId,
        scheduledFireAt: index + 1,
        actualFireAt: index + 1,
        outcome: 'deferred',
        metadata: {
          dispatchRef: {
            scheduleId: `schedule_${index}`,
            dispatchId: `trigger_${index}`,
            target: 'workflow',
            workflowId: 'wf',
            runId,
            workflowTarget: { type: 'workflow', workflowId: 'wf' },
          },
          reconcileAttempts: 0,
          reconcileAfter: index + 1,
        },
      });
    }
    const status = vi.fn(async (ref) => {
      if (ref.runId.startsWith('run_bad')) {
        throw new Error('target unavailable');
      }
      return { runId: ref.runId, status: 'success' };
    });
    const tick = createScheduleTick({
      store,
      start: async ({ runId }) => ({ runId }),
      status,
      limit: 2,
      now: () => NOW,
    });

    expect(await tick()).toMatchObject({ deferred: 2, reconciled: 0 });
    expect(await tick()).toMatchObject({ fired: 1, reconciled: 1 });
    expect(
      store.triggers.find((trigger) => trigger.runId === 'run_good'),
    ).toMatchObject({ outcome: 'published' });
  });

  it('allows one claim across two concurrent ticks (in-process CAS)', async () => {
    // #given one due schedule and two ticks sharing the store
    const store = new FakeStore();
    store.seed(workflowSchedule());
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const tick = createScheduleTick({ store, start, now: () => NOW });

    // #when both ticks run concurrently
    const [a, b] = await Promise.all([tick(), tick()]);

    // #then exactly one fired and one lost the CAS
    expect(a.fired + b.fired).toBe(1);
    expect(a.lost + b.lost).toBe(1);
    expect(start).toHaveBeenCalledTimes(1);
    expect(
      store.triggers.filter((t) => t.outcome === 'published'),
    ).toHaveLength(1);
  });

  it.each([
    'concurrent-claim',
    'paused',
    'disappeared',
  ] as const)('reloads and records a lost CAS as %s', async (reason) => {
    const store = new FakeStore();
    store.seed(workflowSchedule());
    const events: ScheduleTickAuditEvent[] = [];
    const losingStore = forwardingStore(store, {
      claimScheduleFire: async ({ scheduleId: id }) => {
        const current = store.schedules.get(id);
        if (reason === 'disappeared') store.schedules.delete(id);
        else if (current) {
          store.schedules.set(id, {
            ...current,
            ...(reason === 'paused'
              ? { status: 'paused' as const }
              : { nextFireAt: NOW + 60_000 }),
          });
        }
        return false;
      },
    });

    const result = await createScheduleTick({
      store: losingStore,
      start: vi.fn(),
      audit: (event) => {
        events.push(event);
      },
      now: () => NOW,
    })();

    expect(result).toMatchObject({ lost: 1, fired: 0, failed: 0 });
    expect(store.triggers).toHaveLength(0);
    expect(events[0]).toMatchObject({
      outcome: 'lost',
      reason: `lost: ${reason}`,
    });
  });

  it('a post-dispatch bookkeeping failure is NOT reclassified as a start failure (M1)', async () => {
    // #given a due schedule whose `published` recordTrigger throws AFTER start
    // succeeded (a transient D1 write error post-dispatch)
    const store = new FakeStore();
    store.seed(workflowSchedule());
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const events: ScheduleTickAuditEvent[] = [];
    const throwingStore = forwardingStore(store, {
      recordTrigger: async (trigger) => {
        if (trigger.outcome === 'published') {
          throw new Error('D1 write failed post-dispatch');
        }
        await store.recordTrigger(trigger);
      },
    });

    // #when
    const result = await createScheduleTick({
      store: throwingStore,
      start,
      audit: (e) => {
        events.push(e);
      },
      now: () => NOW,
    })();

    // #then the run DID dispatch; its unwritten record leaves the fire
    // deferred for a later pass, and it is NEVER audited as a start-error or a
    // failed outcome (which would slander a run that actually ran)
    expect(start).toHaveBeenCalledTimes(1);
    expect(result).toMatchObject({ fired: 0, deferred: 1, failed: 0 });
    expect(store.triggers).toMatchObject([
      { outcome: 'deferred', metadata: { dispatchState: 'prepared' } },
    ]);
    expect(events).toEqual([]);
  });

  it('counts a threaded fire whose receipt cannot be recorded as still deferred', async () => {
    // #given a threaded fire that delivers its signal, and a store whose write
    // of the delivered receipt fails
    const store = new FakeStore();
    store.seed(threadedSchedule());
    const signalAgent = vi.fn(async () =>
      createScheduleAgentDispatchReceipt('deliver', {
        runId: 'active_run',
        signalId: 'signal_1',
      }),
    );
    const events: ScheduleTickAuditEvent[] = [];
    const log = vi.spyOn(console, 'error').mockImplementation(() => undefined);

    // #when the tick fires it
    try {
      const result = await createScheduleTick({
        store: forwardingStore(store, {
          recordTrigger: async (trigger) => {
            if (trigger.outcome === 'delivered') {
              throw new Error('D1 write failed post-dispatch');
            }
            await store.recordTrigger(trigger);
          },
        }),
        start: vi.fn(),
        signalAgent,
        audit: (event) => {
          events.push(event);
        },
        now: () => NOW,
      })();

      // #then the signal was sent, and the fire counts as deferred, not fired,
      // with its prepared row left for a later pass
      expect(signalAgent).toHaveBeenCalledOnce();
      expect(result).toEqual({ ...IDLE_TALLY, due: 1, deferred: 1 });
      expect(store.triggers[0]).toMatchObject({
        outcome: 'deferred',
        metadata: { dispatchState: 'prepared' },
      });
      expect(events).toEqual([]);
    } finally {
      log.mockRestore();
    }
  });

  it('settles the claim once when the claim write commits and then throws', async () => {
    const schedule = workflowSchedule();
    const store = await seededStore(schedule);
    const claimScheduleFire = store.claimScheduleFire.bind(store);
    vi.spyOn(store, 'claimScheduleFire').mockImplementation(async (claim) => {
      await claimScheduleFire(claim);
      throw new Error('claim response lost');
    });
    const start = vi.fn();
    const audit = vi.fn<NonNullable<ScheduleTickOptions['audit']>>();
    const tick = createScheduleTick({ store, start, audit, now: () => NOW });

    expect(await tick()).toEqual({ ...IDLE_TALLY, due: 1, failed: 1 });
    expect(await tick()).toEqual(IDLE_TALLY);
    expect(await store.listTriggers(schedule.id)).toMatchObject([
      { outcome: 'failed', metadata: { reason: 'post-claim-error' } },
    ]);
    expect(audit).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        type: 'schedule.fire',
        scheduleId: schedule.id,
        outcome: 'failed',
        reason: 'post-claim-error',
      }),
    );
    expect(start).not.toHaveBeenCalled();
  });

  it('an unexpected fireOne throw is contained per-schedule (the pass still finishes)', async () => {
    // #given two due schedules; the CAS claim throws for the FIRST fire only (a
    // throw OUTSIDE fireOne's inner start-error catch, so it hits the loop's
    // per-schedule isolation)
    const store = new FakeStore();
    store.seed(workflowSchedule({ id: 'schedule_1', nextFireAt: NOW - 2000 }));
    store.seed(workflowSchedule({ id: 'schedule_2', nextFireAt: NOW - 1000 }));
    let claims = 0;
    const throwingStore = forwardingStore(store, {
      claimScheduleFire: (claim) => {
        claims += 1;
        if (claims === 1) throw new Error('transient store failure');
        return store.claimScheduleFire(claim);
      },
    });
    const start = vi.fn(async ({ runId }) => ({ runId }));

    // #when
    const result = await createScheduleTick({
      store: throwingStore,
      start,
      now: () => NOW,
    })();

    // #then both due schedules were CONSIDERED; the first threw at claim time and
    // was contained; the second still fired + recorded a trigger (isolation)
    expect(result).toEqual({ ...IDLE_TALLY, due: 2, failed: 1, fired: 1 });
    expect(start).toHaveBeenCalledTimes(1);
    expect(store.triggers).toHaveLength(1);
    expect(store.triggers[0]?.outcome).toBe('published');
  });
});

async function seededStore(...schedules: FlowsafeSchedule[]) {
  const store = new D1SchedulesStorage(
    sqliteUnitDatabase(openSqlite()) as unknown as ScheduleDatabase,
  );
  for (const schedule of schedules) {
    await store.createSchedule(scheduleWithCreatorRole(schedule, 'operator'));
  }
  return store;
}

describe('schedule catch-up and jitter', () => {
  const quarterHour = 15 * 60_000;
  const windowMs = 12 * quarterHour;
  const firstMissed = NOW - 11 * quarterHour;
  const overdue = workflowSchedule({
    cron: '*/15 * * * *',
    timezone: 'UTC',
    nextFireAt: firstMissed,
  });

  it('groups the eleven older occurrences into one skip before firing the latest', async () => {
    const schedule = { ...overdue, catchUp: { maxMissed: 0, windowMs } };
    const store = await seededStore(schedule);
    const audit = vi.fn<NonNullable<ScheduleTickOptions['audit']>>();
    const tick = createScheduleTick({
      store,
      audit,
      start: async ({ runId }) => ({ runId }),
      now: () => NOW,
    });

    expect(await tick()).toEqual({
      ...IDLE_TALLY,
      due: 1,
      skipped: 1,
      fired: 1,
    });
    const triggers = await store.listTriggers(schedule.id);
    expect(triggers).toHaveLength(2);
    expect(triggers).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          outcome: 'skipped',
          runId: null,
          scheduledFireAt: firstMissed,
          metadata: expect.objectContaining({
            reason: 'catch-up-exceeded',
            skippedCount: 11,
            firstScheduledFireAt: firstMissed,
            lastScheduledFireAt: NOW - quarterHour,
          }),
        }),
        expect.objectContaining({ outcome: 'published', scheduledFireAt: NOW }),
      ]),
    );
    expect(
      audit.mock.calls.map(([event]) => [event.outcome, event.reason]),
    ).toEqual([
      ['skipped', 'catch-up-exceeded'],
      ['published', undefined],
    ]);
  });

  it('replays three retained occurrences one per pass with distinct trigger and run IDs', async () => {
    const schedule = {
      ...overdue,
      catchUp: { maxMissed: 2, windowMs },
      jitterMs: 30_000,
    };
    const store = await seededStore(schedule);
    let at = NOW;
    const tick = createScheduleTick({
      store,
      start: async ({ runId }) => ({ runId }),
      now: () => at,
    });

    for (const skipped of [1, 0, 0]) {
      expect(await tick()).toEqual({
        ...IDLE_TALLY,
        due: 1,
        fired: 1,
        skipped,
      });
      at += 1_000;
    }
    const published = (await store.listTriggers(schedule.id)).filter(
      ({ outcome }) => outcome === 'published',
    );
    expect(published.map(({ scheduledFireAt }) => scheduledFireAt)).toEqual([
      NOW,
      NOW - quarterHour,
      NOW - 2 * quarterHour,
    ]);
    expect(new Set(published.map(({ id }) => id)).size).toBe(3);
    expect(new Set(published.map(({ runId }) => runId)).size).toBe(3);
    expect(await tick()).toEqual(IDLE_TALLY);
  });

  it('fires the stored occurrence once without a catch-up policy', async () => {
    const store = await seededStore(overdue);
    const tick = createScheduleTick({
      store,
      start: async ({ runId }) => ({ runId }),
      now: () => NOW,
    });

    expect(await tick()).toEqual({ ...IDLE_TALLY, due: 1, fired: 1 });
    expect(await store.listTriggers(overdue.id)).toMatchObject([
      { outcome: 'published', scheduledFireAt: firstMissed },
    ]);
    expect(await store.getSchedule(overdue.id)).toMatchObject({
      nextFireAt: NOW + quarterHour,
    });
  });

  it('records one catch-up skip and one retained fire across concurrent passes', async () => {
    const schedule = { ...overdue, catchUp: { maxMissed: 0, windowMs } };
    const store = await seededStore(schedule);
    const skip = store.skipScheduleFire.bind(store);
    let release!: () => void;
    const bothAtSkip = new Promise<void>((resolve) => {
      release = resolve;
    });
    const attempts = vi.spyOn(store, 'skipScheduleFire');
    attempts.mockImplementation(async (input) => {
      if (attempts.mock.calls.length === 2) release();
      await bothAtSkip;
      return skip(input);
    });
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const tick = createScheduleTick({ store, start, now: () => NOW });

    expect(await Promise.all([tick(), tick()])).toEqual(
      expect.arrayContaining([
        { ...IDLE_TALLY, due: 1, skipped: 1, fired: 1 },
        { ...IDLE_TALLY, due: 1, lost: 1 },
      ]),
    );
    expect(start).toHaveBeenCalledOnce();
    expect(await store.listTriggers(schedule.id)).toHaveLength(2);
  });

  it('leaves the backlog due when the store cannot atomically record its skip', async () => {
    const schedule = { ...overdue, catchUp: { maxMissed: 0, windowMs } };
    const store = new FakeStore();
    store.seed(schedule);
    const audit = vi.fn();
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const tick = createScheduleTick({ store, audit, start, now: () => NOW });

    expect(await tick()).toEqual({ ...IDLE_TALLY, due: 1, skipped: 1 });
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      nextFireAt: firstMissed,
    });
    expect(store.triggers).toHaveLength(0);
    expect(start).not.toHaveBeenCalled();
    expect(audit).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        outcome: 'skipped',
        reason: 'catch-up-unsupported',
      }),
    );
  });

  it('arms the jittered future occurrence when the entire catch-up window expired', async () => {
    const schedule = {
      ...overdue,
      id: 'schedule-expired',
      catchUp: { maxMissed: 2, windowMs: 60_000 },
      jitterMs: 30_000,
      nextFireAt: NOW - quarterHour,
    };
    const store = await seededStore(schedule);
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const tick = createScheduleTick({ store, start, now: () => NOW - 60_000 });

    expect(await tick()).toEqual({ ...IDLE_TALLY, due: 1, skipped: 1 });
    expect(start).not.toHaveBeenCalled();
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      nominalFireAt: NOW,
      nextFireAt: NOW + 3_639,
    });
    expect(await store.listTriggers(schedule.id)).toMatchObject([
      {
        outcome: 'skipped',
        metadata: { reason: 'catch-up-exceeded', skippedCount: 1 },
      },
    ]);
  });

  it('logs a capped catch-up search and advances past the pass time', async () => {
    const schedule = workflowSchedule({
      cron: '* * * * * *',
      timezone: 'UTC',
      catchUp: { maxMissed: 2, windowMs },
      nextFireAt: NOW - 1_500_000,
    });
    const store = await seededStore(schedule);
    const tick = createScheduleTick({
      store,
      start: async ({ runId }) => ({ runId }),
      now: () => NOW,
    });
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    try {
      expect(await tick()).toEqual({ ...IDLE_TALLY, due: 1, fired: 1 });
      expect(warn).toHaveBeenCalledExactlyOnceWith(
        JSON.stringify({
          type: 'schedule-catch-up-enumeration-capped',
          scheduleId: schedule.id,
        }),
      );
      expect(await store.getSchedule(schedule.id)).toMatchObject({
        nextFireAt: NOW + 1_000,
      });
    } finally {
      warn.mockRestore();
    }
  });

  it('waits for the stored jittered due time and records the nominal time and offset', async () => {
    const schedule = workflowSchedule({
      id: 'schedule-jitter',
      timezone: 'UTC',
      jitterMs: 30_000,
      nextFireAt: NOW,
    });
    const store = await seededStore(schedule);
    let at = NOW;
    const tick = createScheduleTick({
      store,
      start: async ({ runId }) => ({ runId }),
      now: () => at,
    });

    expect(await tick()).toMatchObject({ fired: 1 });
    const nominalFireAt = NOW + 60_000;
    const dueAt = nominalFireAt + 17_208;
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      nominalFireAt,
      nextFireAt: dueAt,
    });
    at = dueAt - 1;
    expect(await tick()).toEqual(IDLE_TALLY);
    at = dueAt;
    expect(await tick()).toMatchObject({ fired: 1 });
    const [latest] = await store.listTriggers(schedule.id);
    expect(latest).toMatchObject({
      outcome: 'published',
      scheduledFireAt: nominalFireAt,
      actualFireAt: dueAt,
      metadata: {
        jitterOffsetMs: 17_208,
        scheduleOrigin: { scheduledFireAt: nominalFireAt },
      },
    });
  });
});

describe('schedule admission', () => {
  it('skips a refused cron occurrence and lets the next occurrence start', async () => {
    const schedule = workflowSchedule({ metadata: { tag: 'batch' } });
    const store = await seededStore(schedule);
    const claim = vi.spyOn(store, 'claimScheduleFire');
    const admit = vi
      .fn<ScheduleAdmissionHook>()
      .mockReturnValueOnce({
        admit: false,
        reason: 'policy:blocked',
        retryAt: NOW + 60_000,
      })
      .mockReturnValue({ admit: true });
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const audit = vi.fn();
    const runCap = vi.fn(() => true);
    let at = NOW;
    const tick = createScheduleTick({
      store,
      admit,
      start,
      audit,
      runCap,
      now: () => at,
      deploymentTag: 'deployment-a',
    });

    expect(await tick()).toMatchObject({ due: 1, skipped: 1, fired: 0 });
    expect(claim).not.toHaveBeenCalled();
    expect(start).not.toHaveBeenCalled();
    expect(runCap).not.toHaveBeenCalled();
    expect(await store.listTriggers(schedule.id)).toMatchObject([
      {
        runId: null,
        outcome: 'skipped',
        metadata: {
          reason: 'admission-refused',
          admissionReason: 'policy:blocked',
          refusedAt: NOW,
          scheduleOrigin: { id: schedule.id, metadata: { tag: 'batch' } },
        },
      },
    ]);
    expect(audit).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        type: 'schedule.fire',
        outcome: 'skipped',
        reason: 'admission-refused:policy:blocked',
      }),
    );
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      status: 'active',
      nextFireAt: NOW + 60_000,
    });

    at += 60_000;
    expect(await tick()).toMatchObject({ due: 1, fired: 1 });
    const input = admit.mock.calls[1]?.[0];
    expect(input).toMatchObject({
      schedule: {
        id: schedule.id,
        metadata: { tag: 'batch' },
        scheduledFireAt: NOW + 60_000,
        timing: 'cron',
      },
      target: { kind: 'workflow', workflowId: 'wf' },
      deploymentTag: 'deployment-a',
    });
    expect(start).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        dispatchId: input?.dispatchId,
        schedule: input?.schedule,
      }),
    );
  });

  it('advances to the jittered successor when a requested retry reaches its nominal time', async () => {
    const schedule = workflowSchedule({
      id: 'schedule-jitter',
      timezone: 'UTC',
      jitterMs: 30_000,
    });
    const store = await seededStore(schedule);
    const tick = createScheduleTick({
      store,
      start: async ({ runId }) => ({ runId }),
      now: () => NOW,
      admit: () => ({
        admit: false,
        reason: 'retry',
        retryAt: NOW + 60_000,
      }),
    });

    expect(await tick()).toEqual({ ...IDLE_TALLY, due: 1, skipped: 1 });
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      nominalFireAt: NOW + 60_000,
      nextFireAt: NOW + 77_208,
    });
  });

  it.each([
    'cron',
    'at',
  ] as const)('pauses a %s schedule on request', async (timing) => {
    const schedule = workflowSchedule(
      timing === 'cron' ? {} : { cron: '', at: NOW, nextFireAt: NOW },
    );
    const store = await seededStore(schedule);
    let at = NOW;
    const admit = vi.fn<ScheduleAdmissionHook>(() => ({
      admit: false,
      reason: 'paused',
      pause: true,
      retryAt: NOW + 1_000,
    }));
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const tick = createScheduleTick({ store, start, admit, now: () => at });

    expect(await tick()).toMatchObject({ skipped: 1 });
    const paused = await store.getSchedule(schedule.id);
    expect(paused?.status).toBe('paused');
    expect(paused?.completedAt).toBeUndefined();
    expect(await store.listTriggers(schedule.id)).toMatchObject([
      {
        outcome: 'skipped',
        metadata: { paused: true },
      },
    ]);
    at += 60_000;
    expect(await tick()).toEqual(IDLE_TALLY);
    expect(admit).toHaveBeenCalledOnce();
    expect(start).not.toHaveBeenCalled();
  });

  it.each([
    'cron',
    'at',
  ] as const)('pauses a %s schedule after ten hook-chosen retries', async (timing) => {
    const schedule = workflowSchedule(
      timing === 'cron' ? {} : { cron: '', at: NOW, nextFireAt: NOW },
    );
    const store = await seededStore(schedule);
    const start = vi.fn(async ({ runId }) => ({ runId }));
    let at = NOW;
    const tick = createScheduleTick({
      store,
      start,
      now: () => at,
      admit: () => ({ admit: false, reason: 'retry', retryAt: at + 1_000 }),
    });

    for (let attempt = 1; attempt <= 10; attempt += 1) {
      expect(await tick()).toMatchObject({ skipped: 1, fired: 0 });
      at += 1_000;
      expect(await store.getSchedule(schedule.id)).toMatchObject({
        status: 'active',
        nextFireAt: at,
        admissionRefusals: attempt,
      });
    }
    expect(await tick()).toMatchObject({ skipped: 1, fired: 0 });
    const paused = await store.getSchedule(schedule.id);
    expect(paused?.status).toBe('paused');
    expect(paused?.completedAt).toBeUndefined();
    const [last] = await store.listTriggers(schedule.id);
    expect(last).toMatchObject({
      scheduledFireAt: schedule.nextFireAt,
      metadata: { retryExhausted: true, paused: true },
    });
    expect(last?.metadata?.retryAt).toBeUndefined();
    expect(start).not.toHaveBeenCalled();
  });

  it('resets the retry count when the delayed occurrence is claimed', async () => {
    const schedule = workflowSchedule();
    const store = await seededStore(schedule);
    const admit = vi
      .fn<ScheduleAdmissionHook>()
      .mockReturnValueOnce({
        admit: false,
        reason: 'retry',
        retryAt: NOW + 1_000,
      })
      .mockReturnValue({ admit: true });
    const start = vi.fn(async ({ runId }) => ({ runId }));
    let at = NOW;
    const tick = createScheduleTick({ store, admit, start, now: () => at });

    expect(await tick()).toMatchObject({ skipped: 1 });
    at += 1_000;
    expect(await tick()).toMatchObject({ fired: 1 });
    expect(
      (await store.getSchedule(schedule.id))?.admissionRefusals,
    ).toBeUndefined();
    expect(admit.mock.calls[1]?.[0].schedule.scheduledFireAt).toBe(NOW - 1_000);
  });

  it('retires a one-off on a deliberate refusal without a valid retry', async () => {
    const schedule = workflowSchedule({ cron: '', at: NOW, nextFireAt: NOW });
    const store = await seededStore(schedule);
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const tick = createScheduleTick({
      store,
      start,
      now: () => NOW,
      admit: () => ({
        admit: false,
        reason: 'Outside range\n',
        retryAt: NOW + 86_400_001,
      }),
    });

    expect(await tick()).toMatchObject({ skipped: 1, fired: 0 });
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      status: 'paused',
      nextFireAt: NOW,
      completedAt: NOW,
    });
    const [trigger] = await store.listTriggers(schedule.id);
    expect(trigger?.metadata?.admissionReason).toBe('admission-invalid-reason');
    expect(trigger?.metadata?.retryAt).toBeUndefined();
    expect(start).not.toHaveBeenCalled();
  });

  it.each<[string, ScheduleAdmissionHook]>([
    [
      'throws',
      () => {
        throw new Error('unavailable');
      },
    ],
    [
      'returns a malformed decision',
      () => ({ admit: 'yes' }) as unknown as ReturnType<ScheduleAdmissionHook>,
    ],
    [
      'returns undefined',
      () => undefined as unknown as ReturnType<ScheduleAdmissionHook>,
    ],
  ])('refuses only the affected fire when admission %s', async (_, failAdmission) => {
    const schedule = workflowSchedule({ admissionRefusals: 3 });
    const next = workflowSchedule({ id: 'schedule_next', nextFireAt: NOW });
    const store = await seededStore(schedule, next);
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const audit = vi.fn();
    const admit = vi.fn<ScheduleAdmissionHook>((input) =>
      input.schedule.id === schedule.id
        ? failAdmission(input)
        : { admit: true },
    );
    const tick = createScheduleTick({
      store,
      start,
      admit,
      audit,
      now: () => NOW,
    });

    expect(await tick()).toMatchObject({ skipped: 1, fired: 1 });
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      status: 'active',
      nextFireAt: NOW + 60_000,
      admissionRefusals: 3,
    });
    expect(await store.listTriggers(schedule.id)).toMatchObject([
      {
        outcome: 'skipped',
        metadata: { reason: 'admission-unavailable' },
      },
    ]);
    expect(audit).toHaveBeenNthCalledWith(
      1,
      expect.objectContaining({
        scheduleId: schedule.id,
        outcome: 'skipped',
        reason: 'admission-unavailable',
      }),
    );
    expect(admit.mock.calls.map(([input]) => input.schedule.id)).toEqual([
      schedule.id,
      next.id,
    ]);
    expect(start).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ scheduleId: next.id }),
    );
  });

  it.each([
    NaN,
    Infinity,
    -Infinity,
  ])('treats retryAt %s as malformed', async (retryAt) => {
    const schedule = workflowSchedule({ cron: '', at: NOW, nextFireAt: NOW });
    const store = await seededStore(schedule);
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const tick = createScheduleTick({
      store,
      start,
      now: () => NOW,
      admit: () => ({ admit: false, reason: 'retry', retryAt }),
    });

    expect(await tick()).toMatchObject({ skipped: 1, fired: 0 });
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      status: 'active',
      nextFireAt: NOW + 60_000,
    });
    expect(await store.listTriggers(schedule.id)).toMatchObject([
      { metadata: { reason: 'admission-unavailable', retryAt: NOW + 60_000 } },
    ]);
  });

  it('rounds a fractional retry time before storing it', async () => {
    const schedule = workflowSchedule();
    const store = await seededStore(schedule);
    const tick = createScheduleTick({
      store,
      start: async ({ runId }) => ({ runId }),
      now: () => NOW,
      admit: () => ({ admit: false, reason: 'retry', retryAt: NOW + 1_000.75 }),
    });

    expect(await tick()).toMatchObject({ skipped: 1, fired: 0 });
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      nextFireAt: NOW + 1_001,
    });
    expect(await store.listTriggers(schedule.id)).toMatchObject([
      { metadata: { reason: 'admission-refused', retryAt: NOW + 1_001 } },
    ]);
  });

  it('retries an unavailable one-off without a limit and updates the same trigger', async () => {
    const nominal = NOW - 1_000;
    const schedule = workflowSchedule({
      cron: '',
      at: nominal,
      nextFireAt: nominal,
    });
    const store = await seededStore(schedule);
    const admit = vi
      .fn<ScheduleAdmissionHook>()
      .mockRejectedValue(new Error('unavailable'));
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const audit = vi.fn();
    let at = NOW;
    const tick = createScheduleTick({
      store,
      start,
      admit,
      audit,
      now: () => at,
    });

    for (let attempt = 1; attempt <= 20; attempt += 1) {
      expect(await tick()).toMatchObject({ skipped: 1, fired: 0 });
      at += 60_000;
      const pending = await store.getSchedule(schedule.id);
      expect(pending).toMatchObject({ status: 'active', nextFireAt: at });
      expect(pending?.admissionRefusals).toBeUndefined();
      if (attempt === 1)
        await store.updateSchedule(schedule.id, {
          metadata: { changed: true },
        });
    }
    expect(start).not.toHaveBeenCalled();
    expect(audit).toHaveBeenCalledTimes(20);
    expect(await store.listTriggers(schedule.id)).toMatchObject([
      {
        outcome: 'skipped',
        scheduledFireAt: nominal,
        actualFireAt: NOW + 19 * 60_000,
        metadata: {
          refusedAt: NOW + 19 * 60_000,
          retryAt: NOW + 20 * 60_000,
          unavailableAttempts: 20,
          scheduleOrigin: { metadata: {} },
        },
      },
    ]);

    admit.mockReset().mockReturnValue({ admit: true });
    expect(await tick()).toMatchObject({ fired: 1 });
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      status: 'paused',
      completedAt: at,
      nextFireAt: nominal,
    });
    expect(await tick()).toEqual(IDLE_TALLY);
    expect(start).toHaveBeenCalledOnce();
  });

  it('stops calling the hook for the rest of a pass after its deadline', async () => {
    const first = workflowSchedule({
      id: 'schedule_first',
      nextFireAt: NOW - 2_000,
    });
    const next = workflowSchedule({ id: 'schedule_next' });
    const store = await seededStore(first, next);
    const admit = vi.fn<ScheduleAdmissionHook>(
      () => new Promise<never>(() => undefined),
    );
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const audit = vi.fn();
    const tick = createScheduleTick({
      store,
      admit,
      start,
      audit,
      now: () => NOW,
    });
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
    try {
      const result = tick();
      await vi.advanceTimersByTimeAsync(0);
      expect(admit).toHaveBeenCalledOnce();
      await vi.advanceTimersByTimeAsync(4_999);
      expect(audit).not.toHaveBeenCalled();
      await vi.advanceTimersByTimeAsync(1);
      expect(await result).toMatchObject({ due: 2, skipped: 2, fired: 0 });
      expect(admit).toHaveBeenCalledOnce();
      expect(start).not.toHaveBeenCalled();
      expect(
        audit.mock.calls.map(([event]) => [event.scheduleId, event.reason]),
      ).toEqual([
        [first.id, 'admission-unavailable'],
        [next.id, 'admission-unavailable'],
      ]);
    } finally {
      vi.useRealTimers();
    }
  });

  it.each([
    'during admission',
    'before admission',
  ] as const)('leaves all unprocessed fires due when the budget expires %s', async (expiry) => {
    const first = workflowSchedule({
      id: 'schedule_first',
      nextFireAt: NOW - 2_000,
    });
    const next = workflowSchedule({ id: 'schedule_next' });
    const store = await seededStore(first, next);
    const claim = vi.spyOn(store, 'claimScheduleFire');
    const admit = vi.fn<ScheduleAdmissionHook>(() => ({ admit: true }));
    const audit = vi.fn();
    const owner = vi.fn(async () => undefined);
    const callsBeforeBudgetExpiry = expiry === 'during admission' ? 1 : 0;
    if (expiry === 'during admission') {
      admit.mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            setTimeout(() => resolve({ admit: true }), 2_500);
          }),
      );
    } else {
      owner.mockImplementationOnce(async () => {
        await new Promise<void>((resolve) => setTimeout(resolve, 2_000));
        return undefined;
      });
    }
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const tick = createScheduleTick({
      store,
      admit,
      start,
      audit,
      ownership: { owner },
      now: () => NOW,
      passBudgetMs: 2_000,
    });
    const log = vi.spyOn(console, 'warn').mockImplementation(() => undefined);
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
    try {
      const result = tick();
      await vi.advanceTimersByTimeAsync(0);
      expect(admit).toHaveBeenCalledTimes(callsBeforeBudgetExpiry);
      await vi.advanceTimersByTimeAsync(2_000);

      expect(await result).toEqual({ ...IDLE_TALLY, due: 2 });
      await vi.advanceTimersByTimeAsync(500);
      expect(claim).not.toHaveBeenCalled();
      expect(start).not.toHaveBeenCalled();
      expect(audit).not.toHaveBeenCalled();
      expect(admit).toHaveBeenCalledTimes(callsBeforeBudgetExpiry);
      expect(await store.listDueSchedules(NOW)).toMatchObject([
        { id: first.id, nextFireAt: NOW - 2_000 },
        { id: next.id, nextFireAt: NOW - 1_000 },
      ]);
      expect(await store.listTriggers(first.id)).toEqual([]);
      expect(await store.listTriggers(next.id)).toEqual([]);
      expect(log).toHaveBeenCalledExactlyOnceWith(
        JSON.stringify({
          type: 'schedule-tick-pass-budget-spent',
          remaining: 2,
        }),
      );
      expect(await tick()).toMatchObject({ due: 2, fired: 2 });
    } finally {
      vi.useRealTimers();
      log.mockRestore();
    }
  });

  it.each([
    true,
    false,
  ])('fires due schedules after slow reconciliation (admission enabled: %s)', async (withAdmission) => {
    const store = new FakeStore();
    store.seed(workflowSchedule());
    const start = vi.fn(async ({ runId }) => ({ runId }));
    start.mockRejectedValueOnce(new Error('response lost'));
    const status = vi.fn<ScheduleTickOptions['status']>(async ({ runId }) => {
      await new Promise<void>((resolve) => setTimeout(resolve, 30_001));
      return { runId, status: 'success' };
    });
    status.mockRejectedValueOnce(new Error('lookup unavailable'));
    const admit: ScheduleAdmissionHook = () => ({ admit: true });
    const tick = createScheduleTick({
      store,
      start,
      status,
      now: () => NOW,
      ...(withAdmission ? { admit } : {}),
    });
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
    try {
      expect(await tick()).toMatchObject({ deferred: 1 });
      store.seed(workflowSchedule({ id: 'schedule_next' }));

      const result = tick();
      await vi.advanceTimersByTimeAsync(30_001);

      expect(await result).toMatchObject({ due: 1, fired: 2, reconciled: 1 });
      expect(start).toHaveBeenLastCalledWith(
        expect.objectContaining({ scheduleId: 'schedule_next' }),
      );
    } finally {
      vi.useRealTimers();
    }
  });

  it('processes the full due page without an admission hook', async () => {
    const store = new FakeStore();
    store.seed(workflowSchedule());
    store.seed(workflowSchedule({ id: 'schedule_next' }));
    const start = vi.fn(async ({ runId }) => ({ runId }));
    start.mockImplementationOnce(async ({ runId }) => {
      await new Promise<void>((resolve) => setTimeout(resolve, 30_001));
      return { runId };
    });
    const tick = createScheduleTick({ store, start, now: () => NOW });
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
    try {
      const result = tick();
      await vi.advanceTimersByTimeAsync(30_001);

      expect(await result).toMatchObject({ due: 2, fired: 2 });
      expect(start).toHaveBeenLastCalledWith(
        expect.objectContaining({ scheduleId: 'schedule_next' }),
      );
    } finally {
      vi.useRealTimers();
    }
  });

  it('keeps a target-policy failure after the claim without calling admission', async () => {
    const schedule = workflowSchedule({
      target: { type: 'workflow', workflowId: 'unknown' },
    });
    const store = await seededStore(schedule);
    const admit = vi.fn<ScheduleAdmissionHook>(() => ({ admit: true }));
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const tick = createScheduleTick({ store, admit, start, now: () => NOW });

    expect(await tick()).toMatchObject({ failed: 1, fired: 0 });
    expect(admit).not.toHaveBeenCalled();
    expect(start).not.toHaveBeenCalled();
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      nextFireAt: NOW + 60_000,
    });
    expect(await store.listTriggers(schedule.id)).toMatchObject([
      {
        outcome: 'failed',
        metadata: { reason: 'unknown-target' },
      },
    ]);
  });

  it.each([
    {
      schedule: workflowSchedule(),
      target: { kind: 'workflow', workflowId: 'wf' },
    },
    {
      schedule: threadlessSchedule(),
      target: { kind: 'agent', agentId: 'a1' },
    },
  ])('passes the $target.kind fire to the run cap after admission', async ({
    schedule,
    target,
  }) => {
    const store = await seededStore(schedule);
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const startAgent = vi.fn(async ({ runId }) => ({ runId }));
    const runCap = vi.fn<ScheduleTickRunCap>(async ({ dispatchId }) => {
      expect(await store.getTrigger(schedule.id, dispatchId)).toMatchObject({
        outcome: 'deferred',
      });
      return false;
    });
    const tick = createScheduleTick({
      store,
      start,
      startAgent,
      runCap,
      now: () => NOW,
      admit: () => ({ admit: true }),
    });

    expect(await tick()).toMatchObject({ skipped: 1, fired: 0 });
    expect(start).not.toHaveBeenCalled();
    expect(startAgent).not.toHaveBeenCalled();
    const triggers = await store.listTriggers(schedule.id);
    expect(triggers).toMatchObject([
      {
        outcome: 'skipped',
        metadata: { reason: 'run-capped' },
      },
    ]);
    const [trigger] = triggers;
    expect(trigger?.id).toEqual(expect.any(String));
    expect(runCap).toHaveBeenCalledExactlyOnceWith({
      schedule: expect.objectContaining({
        id: schedule.id,
        scheduledFireAt: schedule.nextFireAt,
        timing: 'cron',
      }),
      target,
      dispatchId: trigger?.id,
    });
  });

  it('fails closed on a refusal when the store has no atomic skip method', async () => {
    const schedule = workflowSchedule();
    const store = new FakeStore();
    store.seed(schedule);
    const claim = vi.spyOn(store, 'claimScheduleFire');
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const audit = vi.fn();
    const tick = createScheduleTick({
      store,
      start,
      audit,
      now: () => NOW,
      admit: () => ({ admit: false, reason: 'blocked' }),
    });

    expect(await tick()).toMatchObject({ skipped: 1, fired: 0 });
    expect(claim).not.toHaveBeenCalled();
    expect(start).not.toHaveBeenCalled();
    expect(store.triggers).toEqual([]);
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      nextFireAt: NOW - 1_000,
    });
    expect(audit).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        outcome: 'skipped',
        reason: 'admission-unsupported',
      }),
    );
  });

  it('records one refusal when two passes see the same due occurrence', async () => {
    const schedule = workflowSchedule();
    const store = await seededStore(schedule);
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const audit = vi.fn();
    let release!: () => void;
    const bothAtHook = new Promise<void>((resolve) => {
      release = resolve;
    });
    const admit = vi.fn<ScheduleAdmissionHook>(async () => {
      if (admit.mock.calls.length === 2) release();
      await bothAtHook;
      return { admit: false, reason: 'blocked' };
    });
    const tick = createScheduleTick({
      store,
      start,
      audit,
      admit,
      now: () => NOW,
    });

    const results = await Promise.all([tick(), tick()]);
    expect(results.map(({ skipped }) => skipped).sort()).toEqual([0, 1]);
    expect(results.map(({ lost }) => lost).sort()).toEqual([0, 1]);
    expect(await store.listTriggers(schedule.id)).toMatchObject([
      { outcome: 'skipped' },
    ]);
    expect(audit.mock.calls.map(([event]) => event.reason).sort()).toEqual([
      'admission-refused:blocked',
      'lost: concurrent-claim',
    ]);
    expect(start).not.toHaveBeenCalled();
  });
});

describe('schedule overlap policy', () => {
  const scheduledFireAt = NOW - 1_000;
  const successor = NOW + 60_000;
  const heldAt = NOW - 60_000;

  const previousDispatch = (scheduleId: string): ScheduleTrigger => ({
    id: `${scheduleId}-dispatch`,
    scheduleId,
    runId: `${scheduleId}-run`,
    scheduledFireAt: heldAt - 60_000,
    actualFireAt: heldAt - 60_000,
    outcome: 'published',
    metadata: {
      dispatchRef: {
        scheduleId,
        dispatchId: `${scheduleId}-dispatch`,
        runId: `${scheduleId}-run`,
        target: 'workflow',
        workflowId: 'wf',
        workflowTarget: { type: 'workflow', workflowId: 'wf' },
      },
    },
  });

  it('rejects an unknown default overlap policy at construction', () => {
    expect(() =>
      Reflect.apply(createScheduleTick, undefined, [
        {
          store: new FakeStore(),
          start: vi.fn(),
          defaultOverlapPolicy: 'queue-one',
        },
      ]),
    ).toThrow(RangeError);
  });

  it.each<{
    label: string;
    summary: Awaited<ReturnType<ScheduleTickStatus>>;
    active: boolean;
  }>([
    { label: 'running', summary: { status: 'running' }, active: true },
    {
      label: 'waiting_callback',
      summary: { status: 'waiting_callback' },
      active: true,
    },
    {
      label: 'waiting_signal',
      summary: { status: 'waiting_signal' },
      active: true,
    },
    { label: 'retry_wait', summary: { status: 'retry_wait' }, active: true },
    {
      label: 'unknown status',
      summary: { status: 'new-status' },
      active: true,
    },
    { label: 'missing status', summary: {}, active: true },
    { label: 'success', summary: { status: 'success' }, active: false },
    { label: 'failed', summary: { status: 'failed' }, active: false },
    { label: 'missing run', summary: undefined, active: false },
  ])('applies skip given previous-run status $label', async ({
    summary,
    active,
  }) => {
    const schedule = workflowSchedule({ overlapPolicy: 'skip' });
    const store = await seededStore(schedule);
    const previous = previousDispatch(schedule.id);
    await store.recordTrigger(previous);
    const status = vi.fn<ScheduleTickStatus>().mockResolvedValue(summary);
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const admit = vi
      .fn<ScheduleAdmissionHook>()
      .mockReturnValue({ admit: true });
    const audit = vi.fn();
    const tick = createScheduleTick({
      store,
      status,
      start,
      admit,
      audit,
      now: () => NOW,
    });

    expect(await tick()).toMatchObject(
      active ? { fired: 0, skipped: 1 } : { fired: 1, skipped: 0 },
    );
    expect(status).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        runId: previous.runId,
        dispatchId: previous.id,
      }),
    );
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      nextFireAt: successor,
    });
    if (active) {
      expect(start).not.toHaveBeenCalled();
      expect(admit).not.toHaveBeenCalled();
      expect(audit).toHaveBeenCalledWith(
        expect.objectContaining({ outcome: 'skipped', reason: 'overlap' }),
      );
      expect(await store.listTriggers(schedule.id)).toContainEqual(
        expect.objectContaining({
          outcome: 'skipped',
          runId: null,
          scheduledFireAt,
          metadata: expect.objectContaining({ reason: 'overlap' }),
        }),
      );
    } else {
      expect(start).toHaveBeenCalledOnce();
    }
  });

  it('counts an unresolved deferred dispatch as active', async () => {
    const schedule = workflowSchedule({ overlapPolicy: 'skip' });
    const store = await seededStore(schedule);
    await store.recordTrigger({
      ...previousDispatch(schedule.id),
      outcome: 'deferred',
    });
    vi.spyOn(store, 'listDeferredTriggers').mockResolvedValue([]);
    const status = vi.fn<ScheduleTickStatus>();
    const start = vi.fn(async ({ runId }) => ({ runId }));

    expect(
      await createScheduleTick({ store, status, start, now: () => NOW })(),
    ).toMatchObject({ skipped: 1 });
    expect(status).not.toHaveBeenCalled();
    expect(start).not.toHaveBeenCalled();
  });

  it('starts when a legacy publish has no stored dispatch reference', async () => {
    const schedule = workflowSchedule({ overlapPolicy: 'skip' });
    const store = await seededStore(schedule);
    await store.recordTrigger({
      ...previousDispatch(schedule.id),
      metadata: {},
    });
    const status = vi
      .fn<ScheduleTickStatus>()
      .mockResolvedValue({ status: 'running' });
    const start = vi.fn(async ({ runId }) => ({ runId }));

    expect(
      await createScheduleTick({ store, status, start, now: () => NOW })(),
    ).toMatchObject({ fired: 1 });
    expect(status).not.toHaveBeenCalled();
    expect(start).toHaveBeenCalledOnce();
  });

  it('releases a stored hold after a downgraded tick publishes without a dispatch reference', async () => {
    const schedule = workflowSchedule({
      overlapPolicy: 'queue_one',
      heldFireAt: heldAt,
      nextFireAt: successor,
    });
    const store = await seededStore(schedule);
    await store.recordTrigger(previousDispatch(schedule.id));
    await store.recordTrigger({
      id: 'legacy-publish',
      scheduleId: schedule.id,
      runId: 'legacy-run',
      scheduledFireAt: NOW,
      actualFireAt: NOW,
      outcome: 'published',
    });
    const status = vi
      .fn<ScheduleTickStatus>()
      .mockResolvedValue({ status: 'running' });
    const start = vi.fn<ScheduleTickOptions['start']>(async ({ runId }) => ({
      runId,
    }));

    expect(
      await createScheduleTick({
        store,
        status,
        start,
        now: () => successor,
      })(),
    ).toMatchObject({ fired: 1 });
    expect(status).not.toHaveBeenCalled();
    expect(
      start.mock.calls.map(([input]) => input.schedule.scheduledFireAt),
    ).toEqual([heldAt]);
  });

  it('counts a failed status lookup as active', async () => {
    const schedule = workflowSchedule({ overlapPolicy: 'skip' });
    const store = await seededStore(schedule);
    await store.recordTrigger(previousDispatch(schedule.id));
    const status = vi
      .fn<ScheduleTickStatus>()
      .mockRejectedValue(new Error('unavailable'));
    const start = vi.fn(async ({ runId }) => ({ runId }));

    expect(
      await createScheduleTick({ store, status, start, now: () => NOW })(),
    ).toMatchObject({ skipped: 1 });
    expect(start).not.toHaveBeenCalled();
  });

  it.each([
    5_000, 750,
  ])('counts a hanging status lookup as active after %i ms', async (statusTimeoutMs) => {
    const schedule = workflowSchedule({ overlapPolicy: 'skip' });
    const store = await seededStore(schedule);
    await store.recordTrigger(previousDispatch(schedule.id));
    const status = vi.fn<ScheduleTickStatus>(
      () => new Promise<never>(() => undefined),
    );
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const audit = vi.fn();
    const tick = createScheduleTick({
      store,
      status,
      start,
      audit,
      now: () => NOW,
      ...(statusTimeoutMs === 5_000 ? {} : { statusTimeoutMs }),
    });

    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
    try {
      const pending = tick();
      await vi.advanceTimersByTimeAsync(0);
      expect(status).toHaveBeenCalledOnce();
      await vi.advanceTimersByTimeAsync(statusTimeoutMs - 1);
      expect(audit).not.toHaveBeenCalled();
      await vi.advanceTimersByTimeAsync(1);
      expect(await pending).toMatchObject({ skipped: 1, fired: 0 });
      expect(start).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it('leaves an occurrence due when the pass budget cuts short its status lookup', async () => {
    const schedule = workflowSchedule({ overlapPolicy: 'skip' });
    const store = await seededStore(schedule);
    await store.recordTrigger(previousDispatch(schedule.id));
    const status = vi.fn<ScheduleTickStatus>(
      () => new Promise<never>(() => undefined),
    );
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const admit = vi
      .fn<ScheduleAdmissionHook>()
      .mockReturnValue({ admit: true });
    const audit = vi.fn();
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => undefined);
    const tick = createScheduleTick({
      store,
      status,
      start,
      audit,
      admit,
      passBudgetMs: 250,
      now: () => NOW,
    });

    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
    try {
      const pending = tick();
      await vi.advanceTimersByTimeAsync(0);
      expect(status).toHaveBeenCalledOnce();
      await vi.advanceTimersByTimeAsync(250);
      expect(await pending).toEqual({ ...IDLE_TALLY, due: 1 });
      expect(loggedTypes(warn.mock.calls)).toContain(
        'schedule-tick-pass-budget-spent',
      );
      expect(await store.getSchedule(schedule.id)).toMatchObject({
        nextFireAt: scheduledFireAt,
      });
      expect(await store.listTriggers(schedule.id)).toHaveLength(1);
      expect(audit).not.toHaveBeenCalled();
      expect(admit).not.toHaveBeenCalled();
      expect(start).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
      warn.mockRestore();
    }
  });

  it('holds one occurrence, skips further overlaps, and fires the held time once', async () => {
    const schedule = workflowSchedule({ overlapPolicy: 'queue_one' });
    const store = await seededStore(schedule);
    await store.recordTrigger(previousDispatch(schedule.id));
    const status = vi
      .fn<ScheduleTickStatus>()
      .mockResolvedValue({ status: 'running' });
    const start = vi.fn(async ({ runId }) => ({ runId }));
    let at = NOW;
    const tick = createScheduleTick({ store, status, start, now: () => at });

    expect(await tick()).toEqual({ ...IDLE_TALLY, due: 1 });
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      heldFireAt: scheduledFireAt,
      nextFireAt: successor,
    });
    expect(await store.listTriggers(schedule.id)).toHaveLength(1);

    at = successor;
    expect(await tick()).toMatchObject({ skipped: 1, fired: 0 });
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      heldFireAt: scheduledFireAt,
      nextFireAt: NOW + 120_000,
    });
    expect(await store.listTriggers(schedule.id)).toContainEqual(
      expect.objectContaining({
        scheduledFireAt: successor,
        outcome: 'skipped',
        metadata: expect.objectContaining({ reason: 'overlap' }),
      }),
    );

    at += 1;
    expect(await tick()).toEqual({ ...IDLE_TALLY, due: 1 });
    expect(start).not.toHaveBeenCalled();

    status.mockResolvedValue({ status: 'success' });
    const results = await Promise.all([tick(), tick()]);
    expect(results.map(({ fired }) => fired).sort()).toEqual([0, 1]);
    expect(start).toHaveBeenCalledOnce();
    expect(await store.getSchedule(schedule.id)).not.toHaveProperty(
      'heldFireAt',
    );
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      nextFireAt: NOW + 120_000,
    });
    expect(await store.listTriggers(schedule.id)).toContainEqual(
      expect.objectContaining({
        scheduledFireAt,
        outcome: 'published',
        metadata: expect.objectContaining({ heldFrom: scheduledFireAt }),
      }),
    );
  });

  it('fires the hold before the due minute and queues that minute on the next pass', async () => {
    const schedule = workflowSchedule({
      overlapPolicy: 'queue_one',
      heldFireAt: heldAt,
      nextFireAt: NOW,
    });
    const store = await seededStore(schedule);
    await store.recordTrigger(previousDispatch(schedule.id));
    const status = vi
      .fn<ScheduleTickStatus>()
      .mockResolvedValueOnce({ status: 'success' })
      .mockResolvedValue({ status: 'running' });
    const start = vi.fn<ScheduleTickOptions['start']>(async ({ runId }) => ({
      runId,
    }));
    let at = NOW;
    const tick = createScheduleTick({ store, status, start, now: () => at });

    expect(await tick()).toMatchObject({ fired: 1 });
    expect(
      start.mock.calls.map(([input]) => input.schedule.scheduledFireAt),
    ).toEqual([heldAt]);
    const stored = await store.getSchedule(schedule.id);
    expect(stored).not.toHaveProperty('heldFireAt');
    expect(stored).toMatchObject({ nextFireAt: NOW });

    at = successor;
    expect(await tick()).toEqual({ ...IDLE_TALLY, due: 1 });
    expect(start).toHaveBeenCalledOnce();
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      heldFireAt: NOW,
      nextFireAt: NOW + 120_000,
    });
  });

  it.each([
    'allow',
    'skip',
    'queue_one',
  ] satisfies ScheduleOverlapPolicy[])('claims the same due occurrence once under %s', async (overlapPolicy) => {
    const schedule = workflowSchedule({ overlapPolicy });
    const store = await seededStore(schedule);
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const tick = createScheduleTick({ store, start, now: () => NOW });

    const results = await Promise.all([tick(), tick()]);
    expect(results.map(({ fired }) => fired).sort()).toEqual([0, 1]);
    expect(start).toHaveBeenCalledOnce();
    expect(await store.listTriggers(schedule.id)).toMatchObject([
      { scheduledFireAt, outcome: 'published' },
    ]);
  });

  it('claims the held occurrence once when it also appears on a concurrent due page', async () => {
    const schedule = workflowSchedule({
      overlapPolicy: 'queue_one',
      heldFireAt: heldAt,
      nextFireAt: NOW,
    });
    const store = await seededStore(schedule);
    const start = vi.fn(async ({ runId }) => ({ runId }));
    let heldAtHook!: () => void;
    let releaseHeld!: () => void;
    const heldEntered = new Promise<void>((resolve) => {
      heldAtHook = resolve;
    });
    const holdAdmission = new Promise<void>((resolve) => {
      releaseHeld = resolve;
    });
    const admit: ScheduleAdmissionHook = async () => {
      heldAtHook();
      await holdAdmission;
      return { admit: true };
    };
    const dueTick = createScheduleTick({ store, start, now: () => NOW });
    const heldTick = createScheduleTick({
      store,
      start,
      admit,
      now: () => NOW - 1,
    });

    const pendingHeld = heldTick();
    await heldEntered;
    try {
      expect(await dueTick()).toMatchObject({ fired: 1 });
    } finally {
      releaseHeld();
    }
    expect(await pendingHeld).toMatchObject({ fired: 0, lost: 1 });
    expect(start).toHaveBeenCalledOnce();
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      nextFireAt: NOW,
    });
    expect(await store.listTriggers(schedule.id)).toMatchObject([
      { scheduledFireAt: heldAt, outcome: 'published' },
    ]);
  });

  it.each([
    'refused',
    'paused',
    'unavailable',
  ] as const)('clears an admission-%s held occurrence and leaves its successor armed', async (mode) => {
    const schedule = workflowSchedule({
      overlapPolicy: 'queue_one',
      heldFireAt: heldAt,
      nextFireAt: successor,
    });
    const store = await seededStore(schedule);
    await store.recordTrigger(previousDispatch(schedule.id));
    const status = vi
      .fn<ScheduleTickStatus>()
      .mockResolvedValue({ status: 'success' });
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const runCap = vi.fn(() => true);
    const admit = vi.fn<ScheduleAdmissionHook>(() => {
      if (mode === 'unavailable') throw new Error('unavailable');
      return {
        admit: false,
        reason: 'policy:blocked',
        pause: mode === 'paused',
        retryAt: NOW + 30_000,
      };
    });
    const tick = createScheduleTick({
      store,
      status,
      start,
      admit,
      runCap,
      now: () => NOW,
    });

    expect(await tick()).toMatchObject({ skipped: 1, fired: 0 });
    expect(admit).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        schedule: expect.objectContaining({ scheduledFireAt: heldAt }),
      }),
    );
    expect(start).not.toHaveBeenCalled();
    expect(runCap).not.toHaveBeenCalled();
    const stored = await store.getSchedule(schedule.id);
    expect(stored).not.toHaveProperty('heldFireAt');
    expect(stored).toMatchObject({
      nextFireAt: successor,
      status: mode === 'paused' ? 'paused' : 'active',
    });
    const triggers = await store.listTriggers(schedule.id);
    expect(triggers[0]).toMatchObject({
      scheduledFireAt: heldAt,
      outcome: 'skipped',
      metadata: {
        heldFrom: heldAt,
        reason:
          mode === 'unavailable'
            ? 'admission-unavailable'
            : 'admission-refused',
      },
    });
    expect(triggers[0]?.metadata).not.toHaveProperty('retryAt');
  });

  it('claims and fails a held occurrence refused by target preflight', async () => {
    const schedule = workflowSchedule({
      overlapPolicy: 'queue_one',
      heldFireAt: heldAt,
      nextFireAt: successor,
      target: { type: 'workflow', workflowId: 'unknown' },
    });
    const store = await seededStore(schedule);
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const admit = vi
      .fn<ScheduleAdmissionHook>()
      .mockReturnValue({ admit: true });

    expect(
      await createScheduleTick({ store, start, admit, now: () => NOW })(),
    ).toMatchObject({ failed: 1, fired: 0 });
    expect(await store.getSchedule(schedule.id)).not.toHaveProperty(
      'heldFireAt',
    );
    expect(await store.listTriggers(schedule.id)).toMatchObject([
      {
        scheduledFireAt: heldAt,
        outcome: 'failed',
        metadata: { heldFrom: heldAt, reason: 'unknown-target' },
      },
    ]);
    expect(admit).not.toHaveBeenCalled();
    expect(start).not.toHaveBeenCalled();
  });

  it('processes a due occurrence ahead of 50 held schedules', async () => {
    const due = workflowSchedule({ id: 'due' });
    const held = Array.from({ length: 50 }, (_, index) =>
      workflowSchedule({
        id: `held_${index}`,
        overlapPolicy: 'queue_one',
        heldFireAt: heldAt,
        nextFireAt: successor,
      }),
    );
    const store = await seededStore(...held, due);
    for (const schedule of held)
      await store.recordTrigger(previousDispatch(schedule.id));
    const status = vi
      .fn<ScheduleTickStatus>()
      .mockResolvedValue({ status: 'running' });
    const start = vi.fn(async ({ runId }) => ({ runId }));

    expect(
      await createScheduleTick({
        store,
        status,
        start,
        limit: 51,
        now: () => NOW,
      })(),
    ).toEqual({ ...IDLE_TALLY, due: 51, fired: 1 });
    expect(start).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ scheduleId: due.id }),
    );
    expect(status).toHaveBeenCalledTimes(50);
    expect(start.mock.invocationCallOrder[0]).toBeLessThan(
      status.mock.invocationCallOrder[0] ?? 0,
    );
  });

  it.each([
    {
      label: 'inherits skip',
      row: workflowSchedule(),
      useDefault: true,
      fired: false,
    },
    {
      label: 'stored allow overrides skip',
      row: workflowSchedule({ overlapPolicy: 'allow' }),
      useDefault: true,
      fired: true,
    },
    {
      label: 'no default allows overlap',
      row: workflowSchedule(),
      useDefault: false,
      fired: true,
    },
    {
      label: 'one-off ignores skip',
      row: workflowSchedule({ at: scheduledFireAt, cron: '' }),
      useDefault: true,
      fired: true,
    },
    {
      label: 'threaded target ignores skip',
      row: threadedSchedule(),
      useDefault: true,
      fired: true,
    },
  ])('$label', async ({ row, useDefault, fired }) => {
    const store = await seededStore(row);
    await store.recordTrigger(previousDispatch(row.id));
    const status = vi
      .fn<ScheduleTickStatus>()
      .mockResolvedValue({ status: 'running' });
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const signalAgent = vi.fn(async () =>
      createScheduleAgentDispatchReceipt('wake'),
    );
    const tick = createScheduleTick({
      store,
      status,
      start,
      signalAgent,
      now: () => NOW,
      ...(useDefault ? { defaultOverlapPolicy: 'skip' } : {}),
    });

    expect(await tick()).toMatchObject(
      fired ? { fired: 1, skipped: 0 } : { fired: 0, skipped: 1 },
    );
    expect(status).toHaveBeenCalledTimes(fired ? 0 : 1);
    expect(
      row.target.type === 'agent' ? signalAgent : start,
    ).toHaveBeenCalledTimes(fired ? 1 : 0);
  });

  it('reads the threadless agent status envelope after its published trigger expires', async () => {
    const database = sqliteUnitDatabase(openSqlite());
    const store = new D1SchedulesStorage(database);
    const schedule = {
      ...threadlessSchedule(),
      overlapPolicy: 'skip',
    } as const;
    await store.createSchedule(scheduleWithCreatorRole(schedule, 'operator'));
    let runStatus: AgentRunEnvelope['summary']['status'] = 'running';
    const status = vi.fn<ScheduleTickStatus>(async (ref) => {
      if (ref.target !== 'agent') throw new Error('expected an agent run');
      return {
        agentId: ref.agentId,
        threadId: ref.threadId,
        resourceId: 'resource',
        runId: ref.runId,
        summary: { runId: ref.runId, status: runStatus },
      } satisfies AgentRunEnvelope;
    });
    const startAgent = vi.fn<NonNullable<ScheduleTickOptions['startAgent']>>(
      async ({ runId }) => ({ runId }),
    );
    let at = NOW;
    const tick = createScheduleTick({
      store,
      status,
      startAgent,
      start: vi.fn(),
      now: () => at,
    });
    expect(await tick()).toMatchObject({ fired: 1 });
    const first = startAgent.mock.calls[0]?.[0];
    expect(await store.listTriggers(schedule.id)).toMatchObject([
      {
        outcome: 'published',
        metadata: {
          dispatchRef: { target: 'agent', mode: 'start', runId: first?.runId },
        },
      },
    ]);

    at = successor;
    expect(
      await purgeExpiredScheduleTriggers(database, {
        ttlMs: 30_000,
        now: () => at,
      }),
    ).toBe(1);
    expect(await store.listTriggers(schedule.id)).toEqual([]);
    expect(await tick()).toMatchObject({ skipped: 1, fired: 0 });
    expect(status).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        target: 'agent',
        mode: 'start',
        runId: first?.runId,
        threadId: first?.topologyThreadId,
      }),
    );
    expect(startAgent).toHaveBeenCalledOnce();

    at += 60_000;
    runStatus = 'success';
    expect(await tick()).toMatchObject({ fired: 1 });
    expect(startAgent).toHaveBeenCalledTimes(2);
  });

  it.each([
    { code: 404, fired: 1, skipped: 0 },
    { code: 503, fired: 0, skipped: 1 },
  ])('handles status lookup $code for a published threadless agent run', async ({
    code,
    fired,
    skipped,
  }) => {
    const schedule = {
      ...threadlessSchedule(),
      overlapPolicy: 'skip',
    } as const;
    const store = await seededStore(schedule);
    const status = vi
      .fn<ScheduleTickStatus>()
      .mockRejectedValue(new RunRouteError(code, 'status lookup failed'));
    const startAgent = vi.fn<NonNullable<ScheduleTickOptions['startAgent']>>(
      async ({ runId }) => ({ runId }),
    );
    let at = NOW;
    const tick = createScheduleTick({
      store,
      status,
      startAgent,
      start: vi.fn(),
      now: () => at,
    });

    expect(await tick()).toMatchObject({ fired: 1 });
    at = successor;
    expect(await tick()).toMatchObject({ fired, skipped });
    expect(startAgent).toHaveBeenCalledTimes(1 + fired);
  });

  it('audits an unsupported overlap store and leaves the fire due', async () => {
    const store = new FakeStore();
    const schedule = workflowSchedule({ overlapPolicy: 'skip' });
    store.seed(schedule);
    const start = vi.fn(async ({ runId }) => ({ runId }));
    const audit = vi.fn();

    expect(
      await createScheduleTick({ store, start, audit, now: () => NOW })(),
    ).toMatchObject({ skipped: 1 });
    expect(audit).toHaveBeenCalledWith(
      expect.objectContaining({
        outcome: 'skipped',
        reason: 'overlap-unsupported',
      }),
    );
    expect(await store.getSchedule(schedule.id)).toMatchObject({
      nextFireAt: scheduledFireAt,
    });
    expect(start).not.toHaveBeenCalled();
  });
});

describe('reserved-key barrier helpers', () => {
  it('isReservedScheduleContextKey covers the whole breakwater namespace + the goal key', () => {
    expect(isReservedScheduleContextKey('breakwater.connectorGrants')).toBe(
      true,
    );
    expect(isReservedScheduleContextKey('breakwater.actor')).toBe(true);
    expect(isReservedScheduleContextKey('breakwater.workflowScope')).toBe(true);
    expect(isReservedScheduleContextKey('breakwater.isolationScope')).toBe(
      true,
    );
    // a hypothetical future breakwater key is covered by the prefix
    expect(isReservedScheduleContextKey('breakwater.somethingNew')).toBe(true);
    expect(isReservedScheduleContextKey('mastra:goal')).toBe(true);
    // a benign key is not reserved
    expect(isReservedScheduleContextKey('my.custom')).toBe(false);
  });

  it('shares the execution-context inventory and delegates its predicate', () => {
    expect(RESERVED_SCHEDULE_CONTEXT_KEYS).toBe(
      RESERVED_EXECUTION_CONTEXT_KEYS,
    );
    for (const key of RESERVED_SCHEDULE_CONTEXT_KEYS) {
      expect(isReservedScheduleContextKey(key)).toBe(true);
    }
  });

  it('stripReservedScheduleContext drops reserved keys and keeps the rest', () => {
    expect(
      stripReservedScheduleContext({
        'breakwater.actor': { id: 'x' },
        'mastra:goal': 'obj',
        'my.custom': 1,
      }),
    ).toEqual({ 'my.custom': 1 });
    expect(stripReservedScheduleContext(undefined)).toEqual({});
  });

  it('drops object meta-keys parsed from JSON without changing the result prototype', () => {
    const stored = JSON.parse(
      '{"__proto__":{"breakwater.connectorGrants":["forged"]},"constructor":"bad","prototype":"bad","safe":1}',
    ) as Record<string, unknown>;
    const safe = stripReservedScheduleContext(stored);

    expect(safe).toEqual({ safe: 1 });
    expect(Object.getPrototypeOf(safe)).toBe(Object.prototype);
    expect(Object.hasOwn(safe, '__proto__')).toBe(false);
    expect(
      (safe as { breakwater?: { connectorGrants?: unknown[] } }).breakwater,
    ).toBeUndefined();
  });

  it('buildScheduledLegContext merges stored UNDER the runtime-derived context (runtime wins)', () => {
    // A reserved key in the stored context is absent; a benign key survives; and
    // on a (defense-in-depth) collision the runtime value wins (spread last).
    const merged = buildScheduledLegContext(
      {
        'breakwater.workflowScope': 'stored-forged',
        'my.custom': 'kept',
        collide: 'stored',
      },
      { 'breakwater.workflowScope': 'runtime', collide: 'runtime' },
    );
    expect(merged).toEqual({
      'my.custom': 'kept',
      'breakwater.workflowScope': 'runtime',
      collide: 'runtime',
    });
  });
});

describe('createScheduleTick and the deployment execution fence', () => {
  function fence(): ExecutionFenceStore {
    return new ExecutionFenceStore(
      sqliteUnitDatabase(openSqlite()) as ExecutionFenceDatabase,
    );
  }

  it.each([
    'draining',
    'migration-locked',
  ] as const)('leaves a due schedule ROW untouched on a %s pass, then fires it exactly once after reopen', async (state) => {
    // #given — a due schedule on a deployment the operator has just fenced.
    const store = new FakeStore();
    store.seed(workflowSchedule());
    const before = { ...(store.schedules.get('schedule_a') as Schedule) };
    const claim = vi.spyOn(store, 'claimScheduleFire');
    const admit = vi.fn<ScheduleAdmissionHook>(() => ({ admit: true }));
    const start = vi.fn(async ({ runId }: { runId: string }) => ({ runId }));
    const executionFence = fence();
    await executionFence.seed(state);
    const tick = createScheduleTick({
      store,
      start,
      admit,
      executionFence,
      now: () => NOW,
    });

    // #when
    const fenced = await tick();

    // #then — the pass did nothing at all. Claiming a fire it will not run
    // would CONSUME it (the claim advances nextFireAt) and the fenced runtime
    // would then refuse the start, so the fire would be LOST rather than
    // deferred. An idle-looking RESULT is not evidence of that: the tally
    // below is what the pass reported, and the row is what it did.
    expect(fenced).toEqual({
      due: 0,
      fired: 0,
      skipped: 0,
      failed: 0,
      deferred: 0,
      reconciled: 0,
      lost: 0,
    });
    expect(start).not.toHaveBeenCalled();
    expect(admit).not.toHaveBeenCalled();
    expect(claim).not.toHaveBeenCalled();
    expect(store.triggers).toEqual([]);
    // The whole row, not just nextFireAt: status, lastFireAt, and lastRunId
    // are the other fields a claim writes, and a claim that advanced any of
    // them has consumed the fire whatever the tally said.
    expect(store.schedules.get('schedule_a')).toEqual(before);

    // #when — the migration finishes and the operator reopens the fence.
    await executionFence.transition({ expected: state, next: 'open' });
    const reopened = await tick();

    // #then — the SAME fire runs, exactly once: neither lost nor duplicated.
    expect(reopened.due).toBe(1);
    expect(reopened.fired).toBe(1);
    expect(start).toHaveBeenCalledTimes(1);
    // #and — only NOW is the fire consumed: the row advanced past this due
    // time, so a third pass would not run it again.
    expect(store.schedules.get('schedule_a')?.nextFireAt).toBeGreaterThan(NOW);
  });

  it('skips the pass rather than claiming when the fence cannot be read', async () => {
    // #given — a fence whose storage is down. This runs on a maintenance
    // alarm, so degrading closed means doing NOTHING, not throwing: a throw
    // would fail the duty, and proceeding would claim fires on a deployment
    // whose state is unknown.
    const store = new FakeStore();
    store.seed(workflowSchedule());
    const start = vi.fn(async ({ runId }: { runId: string }) => ({ runId }));
    const unreadable = new ExecutionFenceStore({
      prepare: () => ({
        bind: () => ({
          bind: () => {
            throw new Error('unreachable');
          },
          run: () => Promise.reject(new Error('D1_ERROR: network')),
          all: () => Promise.reject(new Error('D1_ERROR: network')),
        }),
        run: () => Promise.reject(new Error('D1_ERROR: network')),
        all: () => Promise.reject(new Error('D1_ERROR: network')),
      }),
    } as unknown as ExecutionFenceDatabase);
    const log = vi.spyOn(console, 'error').mockImplementation(() => undefined);

    // #when
    let result: Awaited<ReturnType<ReturnType<typeof createScheduleTick>>>;
    try {
      result = await createScheduleTick({
        store,
        start,
        executionFence: unreadable,
        now: () => NOW,
      })();
    } finally {
      log.mockRestore();
    }

    // #then
    expect(result.due).toBe(0);
    expect(start).not.toHaveBeenCalled();
    expect(store.schedules.get('schedule_a')?.nextFireAt).toBe(NOW - 1000);
  });
});

describe('host activation pending schedule status', () => {
  it('retains a deferred signal without resending or publishing finality while initial admission is pending', async () => {
    const store = new FakeStore();
    store.seed(
      workflowSchedule({
        id: 'agent_schedule',
        target: {
          type: 'agent',
          agentId: 'a1',
          prompt: 'go',
          threadId: 'acme_thread',
          resourceId: 'acme_resource',
          signalType: 'reactive',
          tagName: 'scheduled',
        },
      }),
    );
    const signalAgent = vi.fn(async (_input: ScheduleTickSignalAgentInput) => {
      throw new Error('response lost');
    });
    const pending = Object.assign(
      new Error('run start has no durable execution outcome'),
      { status: 503, reason: { code: 'RUN_START_PENDING' } },
    );
    const tick = createScheduleTick({
      store,
      start: vi.fn(),
      signalAgent,
      status: async () => {
        throw pending;
      },
      now: () => NOW,
    });
    await tick();
    const first = structuredClone(store.triggers[0]);
    expect(first).toMatchObject({ outcome: 'deferred' });
    const result = await tick();
    expect(store.triggers[0]).toMatchObject({
      id: first?.id,
      runId: first?.runId,
      outcome: 'deferred',
      metadata: { dispatchRef: first?.metadata?.dispatchRef },
    });
    expect(signalAgent).toHaveBeenCalledOnce();
    expect(result).toMatchObject({ deferred: 1, fired: 0, failed: 0 });
  });
});

it('preserves the producer epoch across the due-list await and start callback', async () => {
  const store = new FakeStore();
  store.seed(workflowSchedule());
  let epoch = 1;
  const due = store.listDueSchedules.bind(store);
  store.listDueSchedules = async (...args) => {
    epoch = 2;
    return due(...args);
  };
  const claim = vi.spyOn(store, 'claimScheduleFire');
  const start = vi.fn(async ({ runId }) => ({ runId }));
  await createScheduleTick({
    store,
    mutationEpoch: () => epoch,
    start,
    now: () => NOW,
  })();
  expect(claim).toHaveBeenCalledWith(
    expect.objectContaining({ mutationEpoch: 1 }),
  );
  expect(start).toHaveBeenCalledWith(
    expect.objectContaining({ mutationEpoch: 1 }),
  );
});

it('retries a deferred signal with its original producer epoch after a later tick captures another epoch', async () => {
  const store = new FakeStore();
  store.seed(threadedSchedule());
  let epoch = 1;
  const observed: (number | undefined)[] = [];
  const tick = createScheduleTick({
    store,
    mutationEpoch: () => epoch,
    start: vi.fn(),
    now: () => NOW,
    status: pendingTargetReceipt,
    signalAgent: async (input) => {
      observed.push(input.mutationEpoch);
      throw new Error('target receipt unavailable');
    },
  });
  await tick();
  epoch = 2;
  await tick();
  expect(observed).toEqual([1, 1]);
});
