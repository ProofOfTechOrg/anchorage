// SPDX-License-Identifier: Apache-2.0

import { afterEach, describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import { openSqlite, sqliteUnitDatabase } from '../../test-support/sqlite.js';
import {
  createAgentThreadTopology,
  createRemoteStepNotificationRecoveryTick,
} from '../agent-host/thread-topology.js';
import { decodeExecutionPrincipal } from '../approval-api/principal.js';
import type { FlowsafeWorkerEnv } from '../host-kit/flowsafe-worker.js';
import { createFlowsafeWorker } from '../host-kit/flowsafe-worker.js';
import { approvalStoreFactoryFor } from '../host-kit/host-approval-service.js';
import type {
  ThreadNamespaceLike,
  ThreadRequestInit,
} from '../host-kit/thread-topology.js';
import { staticTokenVerifier } from '../host-kit/verifier.js';
import {
  D1NotificationsStorage,
  type NotificationOperationInput,
  projectNotificationOperation,
} from '../signals/notifications-d1.js';
import { createD1Storage } from './d1-storage.js';
import {
  credentialsMatch,
  DEPLOYMENT_IDENTITY_HEADER,
} from './deployment-identity.js';
import { RUN_PROVENANCE_CONTEXT_KEY } from './execution-context.js';
import { ExecutionFenceStore } from './execution-fence.js';
import { EXECUTION_PRINCIPAL_HEADER } from './execution-principal-header.js';
import { init } from './init.js';
import { DeploymentInventory } from './inventory.js';
import {
  REMOTE_STEP_CLOSE_NOTICE_WINDOW_MS,
  type RemoteStepCloseNotifier,
} from './remote-step-close-notice.js';
import {
  REMOTE_STEP_CUSTODY_TRIGGER,
  REMOTE_STEP_EPOCH_TABLE,
  REMOTE_STEP_HELD_TRIGGER,
  REMOTE_STEP_HELD_WORKFLOW_TABLE,
  REMOTE_STEP_HOLD_TABLE,
  type RemoteStepHoldOutcome,
} from './remote-step-control.js';
import { createRemoteStepExpirySweep } from './remote-step-expiry.js';
import {
  REMOTE_STEP_MARKER,
  REMOTE_STEP_NOTIFICATION_CURSOR_TABLE,
  REMOTE_STEP_TABLE,
  RemoteStepJournal,
  RemoteStepSettlementFencedError,
  WORKFLOW_REMOTE_STEP_MARKER,
  WORKFLOW_REMOTE_STEP_RESULT_KEY,
} from './remote-step-journal.js';
import {
  type RunnerRuntime,
  type RunSummary,
  UnknownWorkflowError,
} from './runtime.js';
import {
  START_IDEMPOTENCY_TABLE,
  StartIdempotencyStore,
} from './start-idempotency.js';
import { SUSPENSION_TIMEOUT_RESUME_KEY } from './suspension-deadline.js';

const ADDRESS = {
  deploymentId: 'tenant-1',
  tablePrefix: '',
  workflowId: 'durable-agentic-loop',
  agentId: 'writer',
  threadId: 'thread-1',
  resourceId: 'thread-1',
  runId: 'run-1',
};
const PRINCIPAL = {
  kind: 'human',
  id: 'operator-1',
  role: 'operator',
} as const;

describe('remote step journal dispatch admission', () => {
  const databases: Array<{ close(): void }> = [];

  afterEach(() => {
    for (const database of databases.splice(0)) database.close();
  });

  async function fixture() {
    const sqlite = openSqlite() as ReturnType<typeof openSqlite> & {
      close(): void;
    };
    databases.push(sqlite);
    const db = sqliteUnitDatabase(sqlite);
    sqlite.exec(`CREATE TABLE mastra_workflow_snapshot (
      workflow_name TEXT NOT NULL, run_id TEXT NOT NULL,
      snapshot TEXT NOT NULL, PRIMARY KEY (workflow_name, run_id))`);
    sqlite
      .prepare(`INSERT INTO mastra_workflow_snapshot VALUES (?, ?, ?)`)
      .run(ADDRESS.workflowId, ADDRESS.runId, '{"status":"suspended"}');
    const fence = new ExecutionFenceStore(db);
    await fence.seed('open');
    let now = 1_000;
    let summary: RunSummary = {
      runId: ADDRESS.runId,
      status: 'suspended',
      suspended: [['durable-agentic-execution']],
      suspendedAt: { 'durable-agentic-execution': 500 },
      suspendPayload: {
        'durable-agentic-execution': {
          type: 'suspension',
          toolCallId: 'call-1',
          toolName: 'remote_lookup',
          toolCallSuspended: {
            remoteStep: REMOTE_STEP_MARKER,
            request: { account: 'acme' },
          },
        },
      },
    };
    const runtime = {
      authoritativeStatus: async () => summary,
      authoritativeStartState: async (workflowId: string, runId: string) => ({
        storage: 'd1',
        snapshot: JSON.parse(
          (
            sqlite
              .prepare(
                'SELECT snapshot FROM mastra_workflow_snapshot WHERE workflow_name = ? AND run_id = ?',
              )
              .get(workflowId, runId) as { snapshot: string }
          ).snapshot,
        ),
        execution: {
          tablePrefix: '',
          workflowId,
          runId,
          startToken: 'start-token',
        },
        provenance: {
          startIdentity: {
            owner: { kind: PRINCIPAL.kind, id: PRINCIPAL.id },
            target: {
              kind: 'agent',
              id: ADDRESS.agentId,
              threadId: ADDRESS.threadId,
              resourceId: ADDRESS.resourceId,
            },
          },
        },
      }),
    } as unknown as Pick<
      RunnerRuntime,
      'authoritativeStatus' | 'authoritativeStartState'
    >;
    const verifyCompletion = vi.fn(async () => undefined);
    const journal = new RemoteStepJournal({
      db,
      fence,
      runtime,
      deploymentId: ADDRESS.deploymentId,
      tablePrefix: ADDRESS.tablePrefix,
      allowedToolIds: ['remote_lookup'],
      verifyCompletion,
      now: () => now,
    });
    await journal.initialize();
    return {
      db,
      fence,
      journal,
      verifyCompletion,
      runtime,
      reopen: () =>
        new RemoteStepJournal({
          db,
          fence,
          runtime,
          deploymentId: ADDRESS.deploymentId,
          tablePrefix: ADDRESS.tablePrefix,
          allowedToolIds: ['remote_lookup'],
          verifyCompletion,
          now: () => now,
        }),
      sqlite,
      setNow: (value: number) => {
        now = value;
      },
      setSummary: (value: RunSummary) => {
        summary = value;
      },
      retainResult: async () => {
        const invocation = await journal.register(ADDRESS, 10_000, PRINCIPAL);
        const permit = await journal.issuePermit(
          invocation.invocationId,
          1_000,
        );
        const consumed = await journal.consumePermit(permit);
        if (consumed.kind !== 'accepted') throw new Error('permit was not won');
        await journal.recordResult(
          invocation.invocationId,
          consumed.rawPermit,
          '{"value":"done"}',
          '{"receipt":"verified"}',
        );
        return { invocation, rawPermit: consumed.rawPermit };
      },
      setRequest: (account: string) => {
        summary = {
          ...summary,
          suspendPayload: {
            'durable-agentic-execution': {
              type: 'suspension',
              toolCallId: 'call-1',
              toolName: 'remote_lookup',
              toolCallSuspended: {
                remoteStep: REMOTE_STEP_MARKER,
                request: { account },
              },
            },
          },
        };
        sqlite
          .prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?')
          .run(JSON.stringify({ status: 'suspended', request: { account } }));
      },
    };
  }

  function restoreV3Schema(h: Awaited<ReturnType<typeof fixture>>) {
    const columns = (
      h.sqlite
        .prepare(`PRAGMA table_xinfo(${REMOTE_STEP_TABLE})`)
        .all() as Array<{ name: string }>
    )
      .slice(
        0,
        (
          h.sqlite
            .prepare(`PRAGMA table_xinfo(${REMOTE_STEP_TABLE})`)
            .all() as Array<{ name: string }>
        ).findIndex(({ name }) => name === 'target_kind'),
      )
      .map(({ name }) => name)
      .join(', ');
    h.sqlite.exec(`CREATE TABLE ${REMOTE_STEP_TABLE}_v3 (
      invocation_id TEXT PRIMARY KEY, principal_json TEXT NOT NULL,
      start_token TEXT NOT NULL, deployment_id TEXT NOT NULL,
      table_prefix TEXT NOT NULL, workflow_id TEXT NOT NULL,
      agent_id TEXT NOT NULL, thread_id TEXT NOT NULL,
      resource_id TEXT NOT NULL, run_id TEXT NOT NULL,
      step_path TEXT NOT NULL, suspended_at INTEGER NOT NULL,
      resume_count INTEGER NOT NULL, request_json TEXT NOT NULL,
      deadline_at INTEGER NOT NULL, status TEXT NOT NULL,
      permit_generation INTEGER NOT NULL DEFAULT 0, permit_epoch INTEGER,
      permit_revision INTEGER, permit_expires_at INTEGER,
      permit_consumed_at INTEGER, permit_digest TEXT, result_json TEXT,
      result_digest TEXT, quiescence_digest TEXT, executor_quiescent_at INTEGER,
      resume_lease_owner TEXT, resume_lease_expires_at INTEGER,
      settled_at INTEGER, settlement_outcome TEXT,
      UNIQUE (deployment_id, table_prefix, workflow_id, agent_id,
        thread_id, resource_id, run_id, step_path, suspended_at, resume_count)
    )`);
    h.sqlite.exec(
      `INSERT INTO ${REMOTE_STEP_TABLE}_v3 (${columns}) SELECT ${columns} FROM ${REMOTE_STEP_TABLE}`,
    );
    h.sqlite.exec(`DROP TABLE ${REMOTE_STEP_TABLE}`);
    h.sqlite.exec(
      `ALTER TABLE ${REMOTE_STEP_TABLE}_v3 RENAME TO ${REMOTE_STEP_TABLE}`,
    );
    h.sqlite.exec(
      `CREATE INDEX flowsafe_remote_step_recovery ON ${REMOTE_STEP_TABLE} (invocation_id) WHERE status IN ('result-retained', 'resuming')`,
    );
    h.sqlite.exec('UPDATE flowsafe_remote_step_schema SET version = 3');
  }

  async function workflowFixture() {
    const h = await fixture();
    const original = h.runtime.authoritativeStartState.bind(h.runtime);
    h.runtime.authoritativeStartState = (async (
      workflowId: string,
      runId: string,
    ) => {
      const state = await original(workflowId, runId);
      if (!state) return state;
      return {
        ...state,
        kind: 'result',
        summary: await h.runtime.authoritativeStatus(workflowId, runId),
        provenance: {
          startIdentity: {
            owner: { kind: PRINCIPAL.kind, id: PRINCIPAL.id },
            target: { kind: 'workflow', id: ADDRESS.workflowId },
          },
        },
      } as typeof state;
    }) as typeof h.runtime.authoritativeStartState;
    const request = { version: 2, input: { query: 'x' } };
    const summary = (value: unknown): RunSummary => ({
      runId: ADDRESS.runId,
      status: 'suspended',
      suspended: [['execute']],
      suspendedAt: { execute: 500 },
      suspendPayload: {
        execute: {
          type: 'suspension',
          remoteStep: {
            marker: WORKFLOW_REMOTE_STEP_MARKER,
            request: value,
          },
        },
      },
    });
    h.setSummary(summary(request));
    let now = 1_000;
    const verifyWorkflowCompletion = vi.fn(async () => undefined);
    const journal = (
      options: {
        maxDispatchEpochs?: 1 | 2 | 3;
        hostHeldClose?: boolean | { workflowIds: readonly string[] };
      } = {},
    ) =>
      new RemoteStepJournal({
        ...options,
        db: h.db,
        fence: h.fence,
        runtime: h.runtime,
        deploymentId: ADDRESS.deploymentId,
        tablePrefix: ADDRESS.tablePrefix,
        allowedToolIds: ['remote_lookup'],
        verifyCompletion: h.verifyCompletion,
        verifyWorkflowCompletion,
        now: () => now,
      });
    const address = {
      targetKind: 'workflow',
      deploymentId: ADDRESS.deploymentId,
      tablePrefix: ADDRESS.tablePrefix,
      workflowId: ADDRESS.workflowId,
      runId: ADDRESS.runId,
    } as const;
    return {
      ...h,
      address,
      journal,
      summary,
      verifyWorkflowCompletion,
      setWorkflowNow: (value: number) => {
        now = value;
      },
      retainWorkflowResult: async (deadlineAt = 10_000) => {
        const writer = journal();
        const invocation = await writer.registerWorkflow(
          address,
          deadlineAt,
          PRINCIPAL,
        );
        const permit = await writer.issuePermit(invocation.invocationId, 1_000);
        const consumed = await writer.consumePermit(permit);
        if (consumed.kind !== 'accepted') throw new Error('permit was not won');
        await writer.recordResult(
          invocation.invocationId,
          consumed.rawPermit,
          '{"answer":42}',
          '{"receipt":"verified"}',
        );
        return invocation;
      },
    };
  }

  it('settles pending, dispatched, and result-retained invocations of a closed workflow', async () => {
    const h = await workflowFixture();
    const journal = h.journal();
    const { workflowId, runId } = h.address;
    const retained = await h.retainWorkflowResult(1_500);
    h.setSummary({
      ...h.summary({ query: 'pending' }),
      suspendedAt: { execute: 600 },
    });
    const pending = await journal.registerWorkflow(h.address, 3_000, PRINCIPAL);
    h.setSummary({
      ...h.summary({ query: 'dispatched' }),
      suspendedAt: { execute: 700 },
    });
    const dispatched = await journal.registerWorkflow(
      h.address,
      2_000,
      PRINCIPAL,
    );
    const permit = await journal.issuePermit(dispatched.invocationId, 500);
    await journal.consumePermit(permit);
    const other = { ...h.address, runId: 'other-run' };
    h.sqlite
      .prepare('INSERT INTO mastra_workflow_snapshot VALUES (?, ?, ?)')
      .run(other.workflowId, other.runId, '{"status":"suspended"}');
    h.setSummary({ ...h.summary({ query: 'other' }), runId: other.runId });
    const otherInvocation = await journal.registerWorkflow(
      other,
      3_000,
      PRINCIPAL,
    );
    h.sqlite
      .prepare(
        'UPDATE mastra_workflow_snapshot SET snapshot = ? WHERE run_id = ?',
      )
      .run('{"status":"success"}', runId);
    await h.fence.transition({ expected: 'open', next: 'draining' });
    h.setWorkflowNow(2_000);
    expect(await journal.settleClosedRunInvocations(workflowId, runId)).toEqual(
      { settled: 3 },
    );
    expect(await journal.getWorkflow(pending.invocationId)).toMatchObject({
      status: 'failed',
      settlementOutcome: 'terminal-not-success',
    });
    expect(await journal.getWorkflow(dispatched.invocationId)).toMatchObject({
      status: 'failed',
      settlementOutcome: 'deadline-expired',
      permitGeneration: 1,
      permitConsumedAt: 1_000,
    });
    expect(await journal.getWorkflow(retained.invocationId)).toMatchObject({
      status: 'failed',
      settlementOutcome: 'terminal-not-success',
    });
    expect(await journal.getWorkflow(otherInvocation.invocationId)).toEqual(
      otherInvocation,
    );
    expect(await journal.settleClosedRunInvocations(workflowId, runId)).toEqual(
      { settled: 0 },
    );
  });

  it.each([
    'terminal',
    'absent',
    'live',
  ] as const)('sweeps a retained workflow result according to its %s run snapshot', async (snapshot) => {
    const h = await workflowFixture();
    const journal = h.journal();
    const { invocationId } = await h.retainWorkflowResult(2_000);
    const retained = await journal.readRetainedResult(invocationId);
    if (snapshot === 'live') {
      h.setWorkflowNow(2_000);
    } else {
      h.sqlite.exec(
        snapshot === 'terminal'
          ? `UPDATE mastra_workflow_snapshot SET snapshot = '{"status":"success"}'`
          : 'DELETE FROM mastra_workflow_snapshot',
      );
    }

    const sweep = createRemoteStepExpirySweep({ journal, limit: 1 });
    const result = await sweep();
    if (snapshot === 'live') {
      expect(result.settled).toBe(0);
      expect(await journal.getWorkflow(invocationId)).toMatchObject({
        status: 'result-retained',
      });
      expect(await journal.readRetainedResult(invocationId)).toEqual(retained);
    } else {
      expect(result.settled).toBe(1);
      expect(await journal.getWorkflow(invocationId)).toMatchObject({
        status: 'failed',
        settlementOutcome: 'terminal-not-success',
      });
      expect(
        h.sqlite
          .prepare(
            `SELECT result_json, result_digest FROM ${REMOTE_STEP_TABLE} WHERE invocation_id = ?`,
          )
          .get(invocationId),
      ).toMatchObject({
        result_json: '{"answer":42}',
        result_digest: retained?.resultDigest,
      });
    }
  });

  it('redelivers a swept notice for a run that ended through its own leg', async () => {
    const h = await workflowFixture();
    const journal = h.journal();
    const { invocationId } = await h.retainWorkflowResult();
    h.sqlite.exec(
      `UPDATE mastra_workflow_snapshot SET snapshot = '{"status":"success"}'`,
    );
    h.setSummary({ runId: ADDRESS.runId, status: 'success' });
    const notifyClosed = vi
      .fn<RemoteStepCloseNotifier>()
      .mockRejectedValueOnce(new Error('host unavailable'))
      .mockResolvedValue(undefined);
    const log = vi.spyOn(console, 'error').mockImplementation(() => {});
    const sweep = createRemoteStepExpirySweep({
      journal,
      host: { notifyClosed },
    });
    try {
      expect(await sweep()).toMatchObject({
        settled: 1,
        closeNotices: { delivered: 0, failed: 1 },
      });
    } finally {
      log.mockRestore();
    }
    expect(await sweep()).toMatchObject({
      settled: 0,
      closeNotices: { delivered: 1, failed: 0 },
    });
    expect(await sweep()).toMatchObject({
      closeNotices: { delivered: 0, failed: 0 },
    });
    const [first, second] = notifyClosed.mock.calls.map(([notice]) => notice);
    expect(second).toEqual(first);
    expect(first).toMatchObject({
      phase: 'closed',
      runStatus: 'success',
      invocations: [
        {
          invocationId,
          priorStatus: 'result-retained',
          permitConsumed: true,
          settlementOutcome: 'terminal-not-success',
        },
      ],
    });
  });

  it('notifies for an expired invocation in an open run when the settlement response is lost', async () => {
    const h = await workflowFixture();
    const journal = h.journal();
    const { invocationId } = await journal.registerWorkflow(
      h.address,
      2_000,
      PRINCIPAL,
    );
    h.setWorkflowNow(2_000);
    const batch = h.db.batch.bind(h.db);
    vi.spyOn(h.db, 'batch').mockImplementationOnce(async (statements) => {
      await batch(statements);
      throw new Error('response lost');
    });
    const notifyClosed = vi.fn<RemoteStepCloseNotifier>(async () => undefined);
    await expect(
      createRemoteStepExpirySweep({ journal, host: { notifyClosed } })(),
    ).rejects.toThrow('response lost');

    expect(notifyClosed.mock.calls.map(([notice]) => notice)).toEqual([
      {
        phase: 'closed',
        workflowId: h.address.workflowId,
        runId: h.address.runId,
        runStatus: 'suspended',
        invocations: [
          {
            invocationId,
            writeGeneration: 3,
            targetKind: 'workflow',
            priorStatus: 'pending',
            permitGeneration: 0,
            permitConsumed: false,
            settlementOutcome: 'deadline-expired',
            settledAt: 2_000,
          },
        ],
      },
    ]);
  });

  async function twoPendingNoticeRuns() {
    const h = await workflowFixture();
    const journal = h.journal();
    const other = { ...h.address, runId: 'other-run' };
    await journal.registerWorkflow(h.address, 2_000, PRINCIPAL);
    h.sqlite
      .prepare('INSERT INTO mastra_workflow_snapshot VALUES (?, ?, ?)')
      .run(other.workflowId, other.runId, '{"status":"suspended"}');
    h.setSummary({ ...h.summary({ query: 'other' }), runId: other.runId });
    await journal.registerWorkflow(other, 2_000, PRINCIPAL);
    h.sqlite.exec('DELETE FROM mastra_workflow_snapshot');
    h.setWorkflowNow(2_000);
    await journal.settleExpiredInvocations({ limit: 2, closeNotices: true });
    return { journal, runIds: [other.runId, h.address.runId] };
  }

  it('moves past a run whose close notice keeps failing', async () => {
    const { journal, runIds } = await twoPendingNoticeRuns();
    const notifyClosed = vi
      .fn<RemoteStepCloseNotifier>()
      .mockRejectedValue(new Error('host unavailable'));
    const log = vi.spyOn(console, 'error').mockImplementation(() => {});
    const sweep = createRemoteStepExpirySweep({
      journal,
      limit: 1,
      host: { notifyClosed },
    });
    try {
      await sweep();
      await sweep();
    } finally {
      log.mockRestore();
    }
    expect(
      notifyClosed.mock.calls.map(([notice]) => notice.runId).sort(),
    ).toEqual(runIds.sort());
    expect(notifyClosed.mock.calls[0]?.[0]).not.toHaveProperty('runStatus');
  });

  it.each([
    ['gives each call its own time limit', 20_000, 2, 0],
    ['starts no further call after one hangs', undefined, 0, 1],
  ] as const)('%s during a sweep', async (_name, callMs, delivered, failed) => {
    const { journal } = await twoPendingNoticeRuns();
    const log = vi.spyOn(console, 'error').mockImplementation(() => {});
    vi.useFakeTimers({ toFake: ['Date', 'setTimeout', 'clearTimeout'] });
    const timeout = vi
      .spyOn(AbortSignal, 'timeout')
      .mockImplementation((ms) => {
        const controller = new AbortController();
        setTimeout(() => controller.abort(new Error('call timed out')), ms);
        return controller.signal;
      });
    const notifyClosed = vi.fn<RemoteStepCloseNotifier>(
      () =>
        new Promise((resolve) => {
          if (callMs !== undefined) setTimeout(resolve, callMs);
        }),
    );
    try {
      const pass = createRemoteStepExpirySweep({
        journal,
        limit: 2,
        host: { notifyClosed },
      })();
      await vi.advanceTimersByTimeAsync(60_000);
      expect(await pass).toMatchObject({ closeNotices: { delivered, failed } });
      expect(notifyClosed).toHaveBeenCalledTimes(delivered + failed);
    } finally {
      timeout.mockRestore();
      vi.useRealTimers();
      log.mockRestore();
    }
  });

  it('leaves a settlement past the retry window out of a later notice for its run', async () => {
    const h = await workflowFixture();
    const journal = h.journal();
    await journal.registerWorkflow(h.address, 2_000, PRINCIPAL);
    h.setWorkflowNow(2_000);
    await journal.settleExpiredInvocations({ limit: 1, closeNotices: true });
    const later = 2_000 + REMOTE_STEP_CLOSE_NOTICE_WINDOW_MS;
    h.setSummary({
      ...h.summary({ query: 'x' }),
      suspendedAt: { execute: 900 },
    });
    const { invocationId } = await journal.registerWorkflow(
      h.address,
      later,
      PRINCIPAL,
    );
    h.setWorkflowNow(later);
    const notifyClosed = vi.fn<RemoteStepCloseNotifier>(async () => undefined);

    await createRemoteStepExpirySweep({ journal, host: { notifyClosed } })();

    expect(
      notifyClosed.mock.calls.map(([notice]) =>
        notice.invocations.map((invocation) => invocation.invocationId),
      ),
    ).toEqual([[invocationId]]);
  });

  it.each([
    'run close',
    'expiry',
  ] as const)('settles through %s when the terminal run has an unregistered workflow', async (path) => {
    const h = await workflowFixture();
    const journal = h.journal();
    const { workflowId, runId } = h.address;
    const { invocationId } = await journal.registerWorkflow(
      h.address,
      2_000,
      PRINCIPAL,
    );
    h.sqlite.exec(
      `UPDATE mastra_workflow_snapshot SET snapshot = '{"status":"success"}'`,
    );
    vi.spyOn(h.runtime, 'authoritativeStatus').mockRejectedValue(
      new UnknownWorkflowError(workflowId),
    );
    h.setWorkflowNow(2_000);

    expect(
      path === 'run close'
        ? await journal.settleClosedRunInvocations(workflowId, runId, {
            closeNotices: true,
          })
        : await journal.settleExpiredInvocations({
            limit: 1,
            closeNotices: true,
          }),
    ).toMatchObject({ settled: 1 });
    expect(await journal.readCloseNotice(workflowId, runId)).toMatchObject({
      runStatus: 'success',
      invocations: [{ invocationId }],
    });
  });

  it('refuses a run-close settlement when the fence moves before it commits', async () => {
    const h = await workflowFixture();
    const journal = h.journal();
    const { workflowId, runId } = h.address;
    await journal.registerWorkflow(h.address, 2_000, PRINCIPAL);
    h.sqlite.exec(
      `UPDATE mastra_workflow_snapshot SET snapshot = '{"status":"success"}'`,
    );
    h.setSummary({ runId, status: 'success' });
    const batch = h.db.batch.bind(h.db);
    vi.spyOn(h.db, 'batch').mockImplementationOnce(async (statements) => {
      await h.fence.transition({ expected: 'open', next: 'draining' });
      return batch(statements);
    });
    const settle = () =>
      journal.settleClosedRunInvocations(workflowId, runId, {
        closeNotices: true,
      });

    await expect(settle()).rejects.toBeInstanceOf(
      RemoteStepSettlementFencedError,
    );
    expect(await settle()).toEqual({ settled: 1 });
  });

  it.each([
    'pending',
    'unconsumed',
    'consumed',
  ] as const)('settles an expired %s invocation and preserves its permit audit on replay', async (dispatch) => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 2_000, PRINCIPAL);
    const id = invocation.invocationId;
    const permit =
      dispatch === 'pending' ? undefined : await h.journal.issuePermit(id, 500);
    if (dispatch === 'consumed' && permit)
      await h.journal.consumePermit(permit);
    const permitAudit = () =>
      h.sqlite
        .prepare(
          `SELECT permit_generation, permit_epoch, permit_digest, permit_consumed_at FROM ${REMOTE_STEP_TABLE}`,
        )
        .get();
    const before = permitAudit();
    h.sqlite.exec(
      `UPDATE mastra_workflow_snapshot SET snapshot = '{"status":"success"}'`,
    );
    h.setNow(2_000);

    const settled = await h.journal.settleExpiredInvocation(id);
    expect(settled).toMatchObject({
      kind: 'settled',
      invocation: { status: 'failed', settlementOutcome: 'deadline-expired' },
    });
    expect(await h.reopen().get(id)).toEqual(settled.invocation);
    expect(permitAudit()).toEqual(before);
    const settlement = () =>
      h.sqlite
        .prepare(`SELECT settled_at, write_revision FROM ${REMOTE_STEP_TABLE}`)
        .get();
    const after = settlement();
    expect(after).toMatchObject({ settled_at: 2_000 });
    expect(await h.reopen().settleExpiredInvocation(id)).toEqual({
      kind: 'replay',
      invocation: settled.invocation,
    });
    expect(settlement()).toEqual(after);
    await expect(h.journal.issuePermit(id, 500)).rejects.toMatchObject({
      status: 409,
    });
    if (permit) {
      await expect(h.journal.consumePermit(permit)).rejects.toMatchObject({
        status: 409,
        message: 'remote step invocation is settled',
      });
    }
  });

  it('refuses settlement before the invocation deadline', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 2_000, PRINCIPAL);
    h.sqlite.exec(
      `UPDATE mastra_workflow_snapshot SET snapshot = '{"status":"success"}'`,
    );
    h.setNow(1_999);
    await expect(
      h.journal.settleExpiredInvocation(invocation.invocationId),
    ).rejects.toMatchObject({
      status: 409,
      message: 'remote step deadline has not elapsed',
    });
    expect(await h.journal.get(invocation.invocationId)).toMatchObject({
      status: 'pending',
    });
  });

  it('refuses settlement after a result is retained, claimed, and applied', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 2_000, PRINCIPAL);
    const id = invocation.invocationId;
    const permit = await h.journal.issuePermit(id, 500);
    const consumed = await h.journal.consumePermit(permit);
    if (consumed.kind !== 'accepted') throw new Error('permit was not won');
    await h.journal.recordResult(
      id,
      consumed.rawPermit,
      '{"value":"done"}',
      '{"receipt":"verified"}',
    );
    h.setNow(2_000);
    const expectRetainedRefusal = () =>
      expect(h.journal.settleExpiredInvocation(id)).rejects.toMatchObject({
        status: 409,
        message: 'remote step result is retained',
      });
    await expectRetainedRefusal();
    expect(await h.journal.consumePermit(permit)).toEqual({
      kind: 'already-consumed',
    });
    const owner = await h.journal.claimResume(id, 100);
    await expectRetainedRefusal();
    const witnessed: RunSummary = { runId: ADDRESS.runId, status: 'success' };
    h.setSummary(witnessed);
    expect(await h.journal.settleAfterResume(id, owner, witnessed)).toBe(
      'applied',
    );
    await expectRetainedRefusal();
  });

  it('refuses a late result after settlement without invoking the completion verifier', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 2_000, PRINCIPAL);
    const permit = await h.journal.issuePermit(invocation.invocationId, 500);
    const consumed = await h.journal.consumePermit(permit);
    if (consumed.kind !== 'accepted') throw new Error('permit was not won');
    h.sqlite.exec(
      `UPDATE mastra_workflow_snapshot SET snapshot = '{"status":"success"}'`,
    );
    h.setNow(2_000);
    await h.journal.settleExpiredInvocation(invocation.invocationId);
    await expect(
      h.journal.recordResult(
        invocation.invocationId,
        consumed.rawPermit,
        '{"value":"done"}',
        '{"receipt":"verified"}',
      ),
    ).rejects.toMatchObject({
      status: 409,
      message: 'remote step invocation is settled',
    });
    expect(h.verifyCompletion).not.toHaveBeenCalled();
  });

  it('reports settlement when it wins while result verification is in progress', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 2_000, PRINCIPAL);
    const id = invocation.invocationId;
    const permit = await h.journal.issuePermit(id, 500);
    const consumed = await h.journal.consumePermit(permit);
    if (consumed.kind !== 'accepted') throw new Error('permit was not won');
    let markVerifying!: () => void;
    let finishVerification!: () => void;
    const verifying = new Promise<void>((resolve) => {
      markVerifying = resolve;
    });
    const verification = new Promise<void>((resolve) => {
      finishVerification = resolve;
    });
    h.verifyCompletion.mockImplementationOnce(() => {
      markVerifying();
      return verification.then(() => undefined);
    });
    const result = h.journal.recordResult(id, consumed.rawPermit, '{}', '{}');
    const refused = expect(result).rejects.toMatchObject({
      status: 409,
      message: 'remote step invocation is settled',
    });
    try {
      await Promise.race([verifying, result]);
      h.sqlite.exec(
        `UPDATE mastra_workflow_snapshot SET snapshot = '{"status":"success"}'`,
      );
      h.setNow(2_000);
      expect(await h.journal.settleExpiredInvocation(id)).toMatchObject({
        kind: 'settled',
      });
    } finally {
      finishVerification();
      await refused;
    }
    expect(await h.journal.readRetainedResult(id)).toBeUndefined();
  });

  it('refuses expiry writes with a migration lock or a proof-only fence', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 2_000, PRINCIPAL);
    h.sqlite.exec(
      `UPDATE mastra_workflow_snapshot SET snapshot = '{"status":"success"}'`,
    );
    h.setNow(2_000);
    await h.fence.transition({ expected: 'open', next: 'migration-locked' });
    const expectFenced = async () => {
      await expect(
        h.journal.settleExpiredInvocation(invocation.invocationId),
      ).rejects.toMatchObject({
        status: 503,
        message: 'remote step execution is fenced',
      });
      expect(await h.journal.get(invocation.invocationId)).toEqual(invocation);
    };
    await expectFenced();
    await h.fence.transition({
      expected: 'migration-locked',
      next: 'proof-only',
      proofKey: 'proof-1',
    });
    await expectFenced();
  });

  it('settles an expired invocation after retention removes its run', async () => {
    const h = await fixture();
    await new StartIdempotencyStore(h.db, { now: () => 1_000 }).reserve({
      key: 'remote-start',
      owner: { kind: PRINCIPAL.kind, id: PRINCIPAL.id },
      targetKind: 'agent',
      targetId: ADDRESS.agentId,
      threadId: ADDRESS.threadId,
      mintRunId: () => ADDRESS.runId,
    });
    const invocation = await h.journal.register(ADDRESS, 2_000, PRINCIPAL);
    h.sqlite.exec('DELETE FROM mastra_workflow_snapshot');
    h.sqlite
      .prepare(`DELETE FROM ${START_IDEMPOTENCY_TABLE} WHERE run_id = ?`)
      .run(ADDRESS.runId);
    const readStart = vi.spyOn(h.runtime, 'authoritativeStartState');
    h.setNow(2_000);
    expect(
      await h.journal.settleExpiredInvocation(invocation.invocationId),
    ).toMatchObject({ kind: 'settled' });
    expect(readStart).not.toHaveBeenCalled();
  });

  it('refuses to claim a retained workflow result at the invocation deadline', async () => {
    const h = await workflowFixture();
    const journal = h.journal();
    h.setSummary({ ...h.summary({ query: 'first' }), deadlineAt: 3_000 });
    const invocation = await h.retainWorkflowResult(2_000);
    h.setWorkflowNow(2_000);
    await expect(
      journal.claimWorkflowResume(invocation.invocationId, 100),
    ).rejects.toMatchObject({ status: 409 });
    expect(await journal.getWorkflow(invocation.invocationId)).toMatchObject({
      status: 'result-retained',
    });
  });

  it.each([
    'before verification',
    'during verification',
  ] as const)('refuses a new workflow result when its invocation expires %s and settles the row', async (expiry) => {
    const h = await workflowFixture();
    const journal = h.journal();
    h.setSummary({ ...h.summary({ query: 'first' }), deadlineAt: 3_000 });
    const invocation = await journal.registerWorkflow(
      h.address,
      2_000,
      PRINCIPAL,
    );
    const permit = await journal.issuePermit(invocation.invocationId, 500);
    const consumed = await journal.consumePermit(permit);
    if (consumed.kind !== 'accepted') throw new Error('permit was not won');
    if (expiry === 'before verification') {
      h.setWorkflowNow(2_000);
    } else {
      h.verifyWorkflowCompletion.mockImplementationOnce(async () => {
        h.setWorkflowNow(2_000);
      });
    }
    await expect(
      journal.recordResult(
        invocation.invocationId,
        consumed.rawPermit,
        '{"answer":42}',
        '{"receipt":"verified"}',
      ),
    ).rejects.toMatchObject({ status: 409 });
    expect(h.verifyWorkflowCompletion).toHaveBeenCalledTimes(
      expiry === 'before verification' ? 0 : 1,
    );
    expect(await journal.settleExpiredInvocations({ limit: 1 })).toMatchObject({
      settled: 1,
      skippedLiveRun: 0,
      suspendedRuns: 0,
    });
    expect(await journal.getWorkflow(invocation.invocationId)).toMatchObject({
      status: 'failed',
      settlementOutcome: 'deadline-expired',
    });
  });

  it.each([
    undefined,
    3_000,
  ])('settles an expired invocation behind eleven live agent rows with run deadline %s', async (deadlineAt) => {
    const h = await fixture();
    const summary = await h.runtime.authoritativeStatus(
      ADDRESS.workflowId,
      ADDRESS.runId,
    );
    if (!summary) throw new Error('expected a suspended run');
    if (deadlineAt !== undefined) {
      h.sqlite.prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?').run(
        JSON.stringify({
          status: 'suspended',
          requestContext: {
            'flowsafe.runLifecycle': { version: 1, revision: 1, deadlineAt },
          },
        }),
      );
    }
    const live = [];
    for (let index = 0; index < 11; index += 1) {
      h.setSummary({
        ...summary,
        ...(deadlineAt === undefined ? {} : { deadlineAt }),
        suspendedAt: { 'durable-agentic-execution': 500 + index },
      });
      live.push(await h.journal.register(ADDRESS, 2_000, PRINCIPAL));
    }
    const address = { ...ADDRESS, runId: 'due-run' };
    const dueSummary = { ...summary, runId: address.runId, deadlineAt: 2_200 };
    h.sqlite
      .prepare('INSERT INTO mastra_workflow_snapshot VALUES (?, ?, ?)')
      .run(
        address.workflowId,
        address.runId,
        JSON.stringify({
          status: 'suspended',
          requestContext: {
            'flowsafe.runLifecycle': {
              version: 1,
              revision: 1,
              deadlineAt: 2_200,
            },
          },
        }),
      );
    h.setSummary(dueSummary);
    const due = await h.journal.register(address, 2_100, PRINCIPAL);
    vi.spyOn(h.runtime, 'authoritativeStatus').mockImplementation(
      async (_workflowId, runId) =>
        runId === address.runId
          ? dueSummary
          : { ...summary, ...(deadlineAt === undefined ? {} : { deadlineAt }) },
    );
    h.setNow(2_200);
    expect(
      await h.journal.settleExpiredInvocations({ limit: 1 }),
    ).toMatchObject({ settled: 1, skippedLiveRun: 0 });
    expect(
      await Promise.all(
        live.map(({ invocationId }) => h.journal.get(invocationId)),
      ),
    ).toEqual(live);
    expect(await h.journal.get(due.invocationId)).toMatchObject({
      status: 'failed',
    });
  });

  it('fails the sweep when an expired invocation has unreadable run status', async () => {
    const h = await workflowFixture();
    const journal = h.journal();
    await journal.registerWorkflow(h.address, 2_000, PRINCIPAL);
    vi.spyOn(h.runtime, 'authoritativeStatus').mockResolvedValue(null);
    h.setWorkflowNow(2_000);
    await expect(
      journal.settleExpiredInvocations({ limit: 1 }),
    ).rejects.toMatchObject({
      status: 503,
    });
  });

  it('refuses to settle against a snapshot whose run deadline changes during the check', async () => {
    const h = await workflowFixture();
    const journal = h.journal();
    const expired = { ...h.summary({ query: 'first' }), deadlineAt: 2_500 };
    h.setSummary(expired);
    const invocation = await journal.registerWorkflow(
      h.address,
      2_000,
      PRINCIPAL,
    );
    h.setWorkflowNow(2_500);
    vi.spyOn(h.runtime, 'authoritativeStatus').mockImplementationOnce(
      async () => {
        h.sqlite.exec(
          `UPDATE mastra_workflow_snapshot SET snapshot = '{"status":"suspended","requestContext":{"flowsafe.runLifecycle":{"version":1,"revision":2,"deadlineAt":4000}}}'`,
        );
        h.setSummary({ ...expired, deadlineAt: 4_000 });
        return expired;
      },
    );
    await expect(
      journal.settleExpiredInvocation(invocation.invocationId),
    ).rejects.toMatchObject({
      status: 409,
      message: 'remote step settlement changed',
    });
    expect(await journal.getWorkflow(invocation.invocationId)).toEqual(
      invocation,
    );
  });

  it('reports a still-suspended workflow whose only deadline has elapsed', async () => {
    const h = await workflowFixture();
    const journal = h.journal();
    const invocation = await journal.registerWorkflow(
      h.address,
      2_000,
      PRINCIPAL,
    );
    const log = vi.spyOn(console, 'log').mockImplementation(() => undefined);
    try {
      h.setWorkflowNow(2_000);
      const sweep = createRemoteStepExpirySweep({ journal, limit: 1 });
      expect(await sweep()).toEqual({
        settled: 1,
        replayed: 0,
        skippedLiveRun: 0,
        suspendedRuns: 1,
        refused: 0,
        awaitingHost: [],
      });
      expect(log.mock.calls.map(([line]) => JSON.parse(line))).toContainEqual({
        type: 'remote-step-expired-run-suspended',
        workflowId: h.address.workflowId,
        runId: h.address.runId,
        invocationId: invocation.invocationId,
      });
    } finally {
      log.mockRestore();
    }
  });

  it('admits a workflow continuation once and settles only its witnessed result', async () => {
    const h = await workflowFixture();
    const invocation = await h.retainWorkflowResult();
    const journal = h.journal();
    const owner = await journal.claimWorkflowResume(
      invocation.invocationId,
      100,
    );
    await expect(
      h.journal().claimWorkflowResume(invocation.invocationId, 100),
    ).rejects.toMatchObject({ status: 409 });
    const next: RunSummary = {
      runId: ADDRESS.runId,
      status: 'success',
      result: { answer: 42 },
    };
    expect(
      await journal.settleWorkflowAfterResume(
        invocation.invocationId,
        owner,
        next,
      ),
    ).toBe('unresolved');
    h.setWorkflowNow(2_000);
    await expect(
      h.journal().claimWorkflowResume(invocation.invocationId, 100),
    ).rejects.toMatchObject({ status: 409 });
    expect(
      (await new DeploymentInventory(h.db).read('remote-steps')).count,
    ).toBe(1);
    h.setSummary(next);
    expect(
      await journal.settleWorkflowAfterResume(invocation.invocationId, owner, {
        runId: ADDRESS.runId,
        status: 'success',
        result: { answer: 7 },
      }),
    ).toBe('unresolved');
    expect(
      await h.journal().getWorkflow(invocation.invocationId),
    ).toMatchObject({ status: 'resuming' });
    expect(
      (await new DeploymentInventory(h.db).read('remote-steps')).count,
    ).toBe(1);
    await expect(
      journal.settleWorkflowAfterResume(
        invocation.invocationId,
        'foreign-lease',
        next,
      ),
    ).rejects.toMatchObject({ status: 409 });
    expect(
      await journal.settleWorkflowAfterResume(
        invocation.invocationId,
        owner,
        next,
      ),
    ).toBe('applied');
    expect(
      await h.journal().getWorkflow(invocation.invocationId),
    ).toMatchObject({ status: 'settled', settlementOutcome: 'applied' });
    expect(
      (await new DeploymentInventory(h.db).read('remote-steps')).count,
    ).toBe(0);
    await expect(
      journal.claimResume(invocation.invocationId, 100),
    ).rejects.toMatchObject({ status: 404 });
  });

  function endedSnapshot(
    status: string,
    startToken: string,
    resumes: number,
    execute: Record<string, unknown>,
  ): string {
    return JSON.stringify({
      status,
      context: { execute },
      requestContext: {
        [RUN_PROVENANCE_CONTEXT_KEY]: {
          startToken,
          resumeCounts: [['execute', resumes]],
        },
      },
    });
  }

  it.each([
    { run: 'success', step: 'resumed', outcome: 'applied' },
    { run: 'failed', step: 'resumed', outcome: 'applied' },
    { run: 'failed', step: 'waiting', outcome: 'terminal-not-success' },
    { run: 'success', step: 'timedOut', outcome: 'terminal-not-success' },
    { run: 'success', step: 'timedOutLater', outcome: undefined },
    { run: 'success', step: 'reshaped', outcome: undefined },
    { run: 'canceled', step: 'notExecuted', outcome: undefined },
    { run: 'success', step: 'otherStart', outcome: undefined },
    { run: 'suspended', step: 'resumed', outcome: undefined },
    { run: 'absent', step: 'resumed', outcome: undefined },
  ] as const)('sweeps a claim left behind by a lost object as $outcome when its run is $run and its step is $step', async ({
    run,
    step,
    outcome,
  }) => {
    const h = await workflowFixture();
    const { workflowId, runId } = h.address;
    const { invocationId, startToken } = await h.retainWorkflowResult();
    await h.journal().claimWorkflowResume(invocationId, 100);
    h.setSummary({
      ...h.summary({ query: 'neighbor' }),
      suspendedAt: { execute: 600 },
    });
    const neighbor = await h
      .journal()
      .registerWorkflow(h.address, 9_000, PRINCIPAL);
    const result = { [WORKFLOW_REMOTE_STEP_RESULT_KEY]: { invocationId } };
    const timeout = { [SUSPENSION_TIMEOUT_RESUME_KEY]: { step: 'execute' } };
    const steps = {
      resumed: { status: 'success', resumePayload: result },
      waiting: { status: 'suspended', suspendedAt: 500 },
      timedOut: { status: 'success', resumePayload: timeout },
      timedOutLater: { status: 'success', resumePayload: timeout },
      reshaped: { status: 'success', resumePayload: { answer: 42 } },
      notExecuted: { status: 'canceled', resumePayload: result },
      otherStart: { status: 'success', resumePayload: timeout },
    };
    const resumes = step === 'waiting' ? 0 : step === 'timedOutLater' ? 2 : 1;
    const snapshot = endedSnapshot(
      run,
      step === 'otherStart' ? 'other-start' : startToken,
      resumes,
      steps[step],
    );
    if (run === 'absent') h.sqlite.exec('DELETE FROM mastra_workflow_snapshot');
    else
      h.sqlite
        .prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?')
        .run(snapshot);
    const journal = h.journal();
    const sweep = () =>
      journal.settleExpiredInvocations({ limit: 5, closeNotices: true });

    h.setWorkflowNow(1_099);
    expect(await sweep()).toMatchObject({ settled: 0 });
    h.setWorkflowNow(1_100);
    expect(await sweep()).toMatchObject({ settled: outcome ? 1 : 0 });

    const settled = await journal.getWorkflow(invocationId);
    expect(settled?.status).toBe(
      outcome === undefined
        ? 'resuming'
        : outcome === 'applied'
          ? 'settled'
          : 'failed',
    );
    expect(settled?.settlementOutcome).toBe(outcome);
    expect(await journal.getWorkflow(neighbor.invocationId)).toEqual(neighbor);
    const { entries } = await new DeploymentInventory(h.db).read(
      'remote-steps',
    );
    expect(entries.some(({ key }) => key[0] === invocationId)).toBe(!outcome);
    const notice = await journal.readCloseNotice(workflowId, runId);
    if (outcome === 'terminal-not-success')
      expect(notice).toMatchObject({
        runStatus: run,
        invocations: [{ invocationId, priorStatus: 'resuming' }],
      });
    else expect(notice).toBeUndefined();
  });

  it('reports the recorded outcome to a claimant that outlived its lease', async () => {
    const h = await workflowFixture();
    const journal = h.journal();
    const { invocationId, startToken } = await h.retainWorkflowResult();
    const owner = await journal.claimWorkflowResume(invocationId, 100);
    const ended: RunSummary = { runId: ADDRESS.runId, status: 'success' };
    const snapshot = endedSnapshot('success', startToken, 1, {
      status: 'success',
      resumePayload: {
        [WORKFLOW_REMOTE_STEP_RESULT_KEY]: { invocationId },
      },
    });
    h.sqlite
      .prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?')
      .run(snapshot);
    h.setSummary(ended);
    h.setWorkflowNow(1_100);
    expect(
      await journal.settleClosedRunInvocations(
        h.address.workflowId,
        h.address.runId,
      ),
    ).toEqual({ settled: 1 });

    expect(
      await journal.settleWorkflowAfterResume(invocationId, owner, ended),
    ).toBe('applied');
  });

  it('refuses displaced or nested workflow suspensions and expired result admission', async () => {
    const h = await workflowFixture();
    const invocation = await h.retainWorkflowResult();
    const journal = h.journal();
    h.setSummary(h.summary({ version: 2, input: { query: 'displaced' } }));
    await expect(
      journal.claimWorkflowResume(invocation.invocationId, 100),
    ).rejects.toMatchObject({ status: 409 });
    const nested = h.summary(invocation.request);
    nested.suspendPayload = {
      execute: {
        type: 'suspension',
        __workflow_meta: { path: ['child'] },
        remoteStep: {
          marker: WORKFLOW_REMOTE_STEP_MARKER,
          request: invocation.request,
        },
      },
    };
    h.setSummary(nested);
    await expect(
      journal.claimWorkflowResume(invocation.invocationId, 100),
    ).rejects.toMatchObject({ status: 409 });
    h.setSummary(h.summary(invocation.request));
    h.setWorkflowNow(10_000);
    await expect(
      journal.claimWorkflowResume(invocation.invocationId, 100),
    ).rejects.toMatchObject({ status: 409 });
    expect(await journal.getWorkflow(invocation.invocationId)).toMatchObject({
      status: 'result-retained',
    });
  });

  it('binds workflow admission to the current fence epoch and start generation', async () => {
    const h = await workflowFixture();
    const invocation = await h.retainWorkflowResult();
    const before = await h.fence.read();
    await h.fence.transition({
      expected: 'open',
      next: 'migration-locked',
      expectedMutationEpoch: before.mutationEpoch,
      expectedRevision: before.transitionRevision,
      advanceMutationEpoch: true,
    });
    await expect(
      h.journal().claimWorkflowResume(invocation.invocationId, 100),
    ).rejects.toMatchObject({ status: 503 });
    const locked = await h.fence.read();
    await h.fence.transition({
      expected: 'migration-locked',
      next: 'open',
      expectedMutationEpoch: locked.mutationEpoch,
      expectedRevision: locked.transitionRevision,
      advanceMutationEpoch: true,
    });
    await expect(
      h
        .journal()
        .claimWorkflowResume(
          invocation.invocationId,
          100,
          before.mutationEpoch,
        ),
    ).rejects.toMatchObject({ name: 'MutationEpochMismatchError' });
    h.sqlite
      .prepare(
        `UPDATE ${REMOTE_STEP_TABLE} SET start_token = 'displaced-start', write_revision = write_revision + 1, write_generation = write_generation + 1 WHERE invocation_id = ?`,
      )
      .run(invocation.invocationId);
    await expect(
      h.journal().claimWorkflowResume(invocation.invocationId, 100),
    ).rejects.toMatchObject({ status: 409 });
    expect(
      await h.journal().getWorkflow(invocation.invocationId),
    ).toMatchObject({ status: 'result-retained' });
  });

  it.each([
    ['parent.child'],
    ['parent', 'child'],
  ])('retains unsupported workflow path %j without continuation', async (...path) => {
    const h = await workflowFixture();
    const key = path.join('.');
    const request = { input: 'nested' };
    h.setSummary({
      runId: ADDRESS.runId,
      status: 'suspended',
      suspended: [path],
      suspendedAt: { [key]: 500 },
      suspendPayload: {
        [key]: {
          type: 'suspension',
          remoteStep: { marker: WORKFLOW_REMOTE_STEP_MARKER, request },
        },
      },
    });
    const invocation = await h.retainWorkflowResult();
    await expect(
      h.journal().claimWorkflowResume(invocation.invocationId, 100),
    ).rejects.toMatchObject({ status: 409 });
    expect(
      await h.journal().readRetainedResult(invocation.invocationId),
    ).toMatchObject({ resultJson: '{"answer":42}' });
  });

  it('converges repeated observation on one invocation without a permit', async () => {
    const h = await fixture();
    const [first, replay] = await Promise.all([
      h.journal.register(ADDRESS, 10_000, PRINCIPAL),
      h.journal.register(ADDRESS, 10_000, PRINCIPAL),
    ]);
    expect(replay.invocationId).toBe(first.invocationId);
    expect(await h.journal.readDispatchRequestJson(first.invocationId)).toBe(
      '{"account":"acme"}',
    );
    expect(first).toMatchObject({
      status: 'pending',
      permitGeneration: 0,
      request: { account: 'acme' },
      stepPath: ['durable-agentic-execution'],
      suspendedAt: 500,
    });
    expect(
      h.sqlite
        .prepare(`SELECT count(*) AS count FROM ${REMOTE_STEP_TABLE}`)
        .get(),
    ).toMatchObject({ count: 1 });
    expect(
      (await new DeploymentInventory(h.db).read('remote-steps')).entries,
    ).toEqual([
      {
        key: [first.invocationId],
        detail: expect.objectContaining({
          status: 'pending',
          run_id: ADDRESS.runId,
        }),
      },
    ]);
  });

  it('refuses unauthorized dispatch and replay before the trusted effect', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const owner = { kind: PRINCIPAL.kind, id: PRINCIPAL.id };
    const resources = approvalStoreFactoryFor(h.db).resources();
    for (const kind of ['thread', 'resource', 'run'] as const) {
      const id = kind === 'run' ? ADDRESS.runId : ADDRESS.threadId;
      expect(await resources.claim(kind, id, owner)).toBe(true);
    }
    const topology = createAgentThreadTopology(
      {
        idFromName: (name) => name,
        get: () => ({
          fetch: async () => {
            throw new Error('dispatch admission must not address a thread');
          },
        }),
      },
      'test-deployment-identity-secret-0001',
      {
        startIdempotency: 'none',
        executionFence: 'none',
        remoteStepDispatch: h.journal,
      },
    );
    type Env = FlowsafeWorkerEnv & { DISPATCH_FIXTURE_SECRET: string };
    const effect = vi.fn(async (_rawPermit: string) => undefined);
    const worker = createFlowsafeWorker<Env>({
      workflows: [],
      systemPrincipalId: 'test-system',
      buildVerifier: () => staticTokenVerifier(new Map()),
      maintenance: { sweepIntervalMs: 60_000, purgeIntervalMs: 60_000 },
      preRoutes: async (request, env, _ctx, kit) => {
        if (new URL(request.url).pathname !== '/__fixture/remote-dispatch')
          return null;
        const credential = request.headers.get('x-dispatch-fixture-secret');
        if (
          !credential ||
          !(await credentialsMatch(credential, env.DISPATCH_FIXTURE_SECRET))
        )
          return new Response(null, { status: 401 });
        const input = (await request.json()) as Record<string, unknown>;
        const keys = Object.keys(input).sort().join(',');
        const invocationId =
          input.action === 'issue' && keys === 'action,invocationId'
            ? input.invocationId
            : input.action === 'consume' && keys === 'action,permit'
              ? (input.permit as { invocationId?: unknown } | null)
                  ?.invocationId
              : undefined;
        if (typeof invocationId !== 'string')
          return new Response(null, { status: 400 });
        const context = await kit.contextForStoredInvocation(
          h.journal,
          invocationId,
        );
        if (!context) return new Response(null, { status: 404 });
        if (input.action === 'issue') {
          const ticket = await topology.issueRemoteStepDispatch(
            context,
            invocationId,
            1_000,
          );
          return Response.json(ticket);
        }
        const result = await topology.consumeRemoteStepDispatch(
          context,
          input.permit as Parameters<
            typeof topology.consumeRemoteStepDispatch
          >[1],
        );
        if (result.kind === 'already-consumed')
          return new Response(null, { status: 409 });
        await effect(result.rawPermit);
        return Response.json({ kind: 'accepted' });
      },
    });
    h.sqlite.exec(`CREATE TABLE flowsafe_deployment (
      id INTEGER PRIMARY KEY CHECK (id = 1),
      tenant_tag TEXT NOT NULL,
      provisioned_at TEXT NOT NULL
    )`);
    h.sqlite
      .prepare(
        `INSERT INTO flowsafe_deployment VALUES (1, 'acme', '2026-08-10T00:00:00.000Z')`,
      )
      .run();
    const fixtureEnv: Env = {
      DB: h.db,
      DEPLOYMENT_TENANT: 'acme',
      DEPLOYMENT_IDENTITY_SECRET: 'test-deployment-identity-secret-0001',
      DISPATCH_FIXTURE_SECRET: 'separate-test-dispatch-secret-0001',
      RUNNER: {
        idFromName: (name) => name,
        get: () => ({ fetch: async () => new Response(null, { status: 503 }) }),
      },
      MAINTENANCE: {
        idFromName: (name) => name,
        get: () => ({ fetch: async () => new Response(null, { status: 503 }) }),
      },
    };
    const ctx = { waitUntil: () => undefined };
    const send = (body: unknown, secret?: string) =>
      worker.fetch(
        new Request('https://host/__fixture/remote-dispatch', {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            ...(secret ? { 'x-dispatch-fixture-secret': secret } : {}),
          },
          body: JSON.stringify(body),
        }),
        fixtureEnv,
        ctx,
      );

    expect(
      (await send({ action: 'issue', invocationId: invocation.invocationId }))
        .status,
    ).toBe(401);
    expect(
      (
        await send(
          { action: 'issue', invocationId: invocation.invocationId },
          'wrong-secret',
        )
      ).status,
    ).toBe(401);
    expect((await h.journal.get(invocation.invocationId))?.status).toBe(
      'pending',
    );
    expect(effect).not.toHaveBeenCalled();
    expect(
      (
        await send(
          {
            action: 'issue',
            invocationId: invocation.invocationId,
            lifetimeMs: 60_000,
          },
          fixtureEnv.DISPATCH_FIXTURE_SECRET,
        )
      ).status,
    ).toBe(400);
    expect(
      (
        await send(
          {
            action: 'issue',
            invocationId: invocation.invocationId,
            principal: PRINCIPAL,
          },
          fixtureEnv.DISPATCH_FIXTURE_SECRET,
        )
      ).status,
    ).toBe(400);
    expect((await h.journal.get(invocation.invocationId))?.status).toBe(
      'pending',
    );

    const issued = await send(
      { action: 'issue', invocationId: invocation.invocationId },
      fixtureEnv.DISPATCH_FIXTURE_SECRET,
    );
    expect(issued.status).toBe(200);
    const ticket = (await issued.json()) as {
      permit: Parameters<typeof topology.consumeRemoteStepDispatch>[1];
    };
    expect(ticket).not.toHaveProperty('rawPermit');
    const consume = { action: 'consume', permit: ticket.permit };
    expect((await send(consume)).status).toBe(401);
    expect((await send(consume, 'wrong-secret')).status).toBe(401);
    expect(effect).not.toHaveBeenCalled();
    const accepted = await send(consume, fixtureEnv.DISPATCH_FIXTURE_SECRET);
    expect(accepted.status).toBe(200);
    expect(await accepted.json()).toEqual({ kind: 'accepted' });
    expect(effect).toHaveBeenCalledTimes(1);
    expect(effect).toHaveBeenCalledWith(expect.stringMatching(/^[\w-]{43}$/));
    expect(
      (await send(consume, fixtureEnv.DISPATCH_FIXTURE_SECRET)).status,
    ).toBe(409);
    expect(effect).toHaveBeenCalledTimes(1);
  });

  it('registers the resource recorded in start provenance independently of the thread id', async () => {
    const h = await fixture();
    const original = h.runtime.authoritativeStartState.bind(h.runtime);
    h.runtime.authoritativeStartState = (async (
      workflowId: string,
      runId: string,
    ) => {
      const state = await original(workflowId, runId);
      if (!state) return state;
      return {
        ...state,
        provenance: {
          ...state.provenance,
          startIdentity: {
            ...state.provenance.startIdentity,
            target: {
              kind: 'agent',
              id: ADDRESS.agentId,
              threadId: ADDRESS.threadId,
              resourceId: 'account-7',
            },
          },
        },
      } as typeof state;
    }) as typeof h.runtime.authoritativeStartState;

    const invocation = await h.journal.register(
      { ...ADDRESS, resourceId: 'account-7' },
      10_000,
      PRINCIPAL,
    );
    expect(invocation.resourceId).toBe('account-7');
  });

  it('refuses remote dispatch when legacy start provenance lacks a resource', async () => {
    const h = await fixture();
    const original = h.runtime.authoritativeStartState.bind(h.runtime);
    h.runtime.authoritativeStartState = (async (
      workflowId: string,
      runId: string,
    ) => {
      const state = await original(workflowId, runId);
      if (!state) return state;
      return {
        ...state,
        provenance: {
          ...state.provenance,
          startIdentity: {
            ...state.provenance.startIdentity,
            target: {
              kind: 'agent',
              id: ADDRESS.agentId,
              threadId: ADDRESS.threadId,
            },
          },
        },
      } as typeof state;
    }) as typeof h.runtime.authoritativeStartState;

    await expect(
      h.journal.register(ADDRESS, 10_000, PRINCIPAL),
    ).rejects.toMatchObject({
      status: 503,
    });
    expect(
      h.sqlite
        .prepare(`SELECT count(*) AS count FROM ${REMOTE_STEP_TABLE}`)
        .get(),
    ).toEqual({ count: 0 });
  });

  it('upgrades a prior journal while preserving an existing invocation', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    restoreV3Schema(h);
    h.sqlite.exec('DROP INDEX flowsafe_remote_step_recovery');
    for (const column of [
      'settlement_outcome',
      'settled_at',
      'resume_lease_expires_at',
      'resume_lease_owner',
      'executor_quiescent_at',
      'quiescence_digest',
      'result_digest',
      'result_json',
    ])
      h.sqlite.exec(`ALTER TABLE ${REMOTE_STEP_TABLE} DROP COLUMN ${column}`);
    h.sqlite.exec('DROP TABLE flowsafe_remote_step_schema');

    await h.reopen().initialize();

    expect(await h.reopen().get(invocation.invocationId)).toMatchObject({
      invocationId: invocation.invocationId,
      status: 'pending',
    });
    const columns = h.sqlite
      .prepare(`PRAGMA table_xinfo(${REMOTE_STEP_TABLE})`)
      .all() as Array<{ name: string }>;
    expect(columns.map((column) => column.name)).toContain(
      'executor_quiescent_at',
    );
  });

  it('upgrades a live v2 result without losing its retained bytes', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const permit = await h.journal.issuePermit(invocation.invocationId, 1_000);
    const consumed = await h.journal.consumePermit(permit);
    if (consumed.kind !== 'accepted') throw new Error('permit was not won');
    await h.journal.recordResult(
      invocation.invocationId,
      consumed.rawPermit,
      '{"value":"kept"}',
      '{"receipt":"verified"}',
    );
    restoreV3Schema(h);
    h.sqlite.exec('DROP INDEX flowsafe_remote_step_recovery');
    for (const column of [
      'settlement_outcome',
      'settled_at',
      'resume_lease_expires_at',
      'resume_lease_owner',
    ])
      h.sqlite.exec(`ALTER TABLE ${REMOTE_STEP_TABLE} DROP COLUMN ${column}`);
    h.sqlite.exec('UPDATE flowsafe_remote_step_schema SET version = 2');

    await h.reopen().initialize();

    expect(
      await h.reopen().readRetainedResult(invocation.invocationId),
    ).toMatchObject({
      resultJson: '{"value":"kept"}',
    });
    expect(
      h.sqlite.prepare('SELECT version FROM flowsafe_remote_step_schema').get(),
    ).toEqual({ version: 5 });
    expect(await h.reopen().recoverableResults(1)).toEqual({
      invocationIds: [invocation.invocationId],
      nextCursor: invocation.invocationId,
    });
  });

  it('preserves a live v3 resume lease while upgrading the journal', async () => {
    const h = await fixture();
    const { invocation } = await h.retainResult();
    const owner = await h.journal.claimResume(invocation.invocationId, 1_000);
    restoreV3Schema(h);
    const reopened = h.reopen();
    await reopened.initialize();
    expect(await reopened.get(invocation.invocationId)).toMatchObject({
      status: 'resuming',
      resumeLeaseExpiresAt: 2_000,
    });
    expect(
      await reopened.readRetainedResult(invocation.invocationId),
    ).toMatchObject({
      resultJson: '{"value":"done"}',
    });
    expect(
      await reopened.settleAfterResume(invocation.invocationId, owner),
    ).toBe('retry');
  });

  it('refuses an unknown journal schema version before dispatch', async () => {
    const h = await fixture();
    h.sqlite.exec('UPDATE flowsafe_remote_step_schema SET version = 99');

    await expect(h.reopen().initialize()).rejects.toMatchObject({
      status: 503,
    });
  });

  it('refuses a partial journal schema without changing its rows', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    h.sqlite.exec('DROP TABLE flowsafe_remote_step_schema');
    h.sqlite.exec(`ALTER TABLE ${REMOTE_STEP_TABLE} DROP COLUMN result_digest`);

    await expect(h.reopen().initialize()).rejects.toMatchObject({
      status: 503,
    });
    expect(
      h.sqlite.prepare(`SELECT invocation_id FROM ${REMOTE_STEP_TABLE}`).get(),
    ).toMatchObject({ invocation_id: invocation.invocationId });
  });

  it('refuses an unversioned journal without its suspension uniqueness constraint', async () => {
    const h = await fixture();
    restoreV3Schema(h);
    const ddl = (
      h.sqlite
        .prepare(
          `SELECT sql FROM sqlite_schema WHERE name = '${REMOTE_STEP_TABLE}'`,
        )
        .get() as { sql: string }
    ).sql;
    h.sqlite.exec(`DROP TABLE ${REMOTE_STEP_TABLE}`);
    h.sqlite.exec('DROP TABLE flowsafe_remote_step_schema');
    h.sqlite.exec(ddl.replace(/,\s*UNIQUE \(deployment_id,[^)]*\)/, ''));

    await expect(h.reopen().initialize()).rejects.toMatchObject({
      status: 503,
    });
  });

  it('refuses an unversioned journal without the permit-generation default', async () => {
    const h = await fixture();
    const ddl = (
      h.sqlite
        .prepare(
          `SELECT sql FROM sqlite_schema WHERE name = '${REMOTE_STEP_TABLE}'`,
        )
        .get() as { sql: string }
    ).sql;
    h.sqlite.exec(`DROP TABLE ${REMOTE_STEP_TABLE}`);
    h.sqlite.exec('DROP TABLE flowsafe_remote_step_schema');
    h.sqlite.exec(
      ddl.replace(
        'permit_generation INTEGER NOT NULL DEFAULT 0',
        'permit_generation INTEGER NOT NULL',
      ),
    );

    await expect(h.reopen().initialize()).rejects.toMatchObject({
      status: 503,
    });
  });

  it('refuses an unversioned workflow journal with a changed target constraint', async () => {
    const h = await fixture();
    const ddl = (
      h.sqlite
        .prepare(
          `SELECT sql FROM sqlite_schema WHERE name = '${REMOTE_STEP_TABLE}'`,
        )
        .get() as { sql: string }
    ).sql;
    h.sqlite.exec(`DROP TABLE ${REMOTE_STEP_TABLE}`);
    h.sqlite.exec('DROP TABLE flowsafe_remote_step_schema');
    h.sqlite.exec(
      ddl.replace(
        "CHECK ((target_kind = 'agent' AND agent_id IS NOT NULL",
        "CHECK ((target_kind = 'agent' AND agent_id IS NULL",
      ),
    );
    await expect(h.reopen().initialize()).rejects.toMatchObject({
      status: 503,
    });
  });

  it('converges when another initializer wins the same journal upgrade', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    restoreV3Schema(h);
    h.sqlite.exec('DROP INDEX flowsafe_remote_step_recovery');
    for (const column of [
      'settlement_outcome',
      'settled_at',
      'resume_lease_expires_at',
      'resume_lease_owner',
      'executor_quiescent_at',
      'quiescence_digest',
      'result_digest',
      'result_json',
    ])
      h.sqlite.exec(`ALTER TABLE ${REMOTE_STEP_TABLE} DROP COLUMN ${column}`);
    h.sqlite.exec('DROP TABLE flowsafe_remote_step_schema');
    const originalBatch = h.db.batch.bind(h.db);
    h.db.batch = async (statements) => {
      h.db.batch = originalBatch;
      await h.reopen().initialize();
      return originalBatch(statements);
    };

    await h.reopen().initialize();

    expect(await h.reopen().get(invocation.invocationId)).toMatchObject({
      invocationId: invocation.invocationId,
      status: 'pending',
    });
  });

  it('binds registration to the original execution principal', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    expect(invocation.principal).toEqual(PRINCIPAL);
    await expect(
      h.journal.register(ADDRESS, 10_000, {
        kind: 'human',
        id: 'other',
        role: 'admin',
      }),
    ).rejects.toMatchObject({ status: 409 });
  });

  it('returns raw effect authority only to the winning consume call', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const permit = await h.journal.issuePermit(invocation.invocationId, 1_000);
    expect(permit).toMatchObject({ generation: 1, expiresAt: 2_000 });
    const winner = await h.journal.consumePermit(permit);
    expect(winner).toMatchObject({
      kind: 'accepted',
      rawPermit: expect.stringMatching(/^[A-Za-z0-9_-]{43}$/),
    });
    expect(await h.journal.consumePermit(permit)).toEqual({
      kind: 'already-consumed',
    });
    const stored = h.sqlite
      .prepare(`SELECT permit_digest FROM ${REMOTE_STEP_TABLE}`)
      .get() as { permit_digest: string };
    expect(stored.permit_digest).toMatch(/^[a-f0-9]{64}$/);
    expect(JSON.stringify(stored)).not.toContain(
      (winner as { rawPermit: string }).rawPermit,
    );
    await expect(
      h.journal.issuePermit(invocation.invocationId, 1_000),
    ).rejects.toMatchObject({ status: 409 });
    expect(
      (await h.journal.get(invocation.invocationId))?.permitConsumedAt,
    ).toBeDefined();
  });

  it('grants raw authority to one concurrent D1 consume winner', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const permit = await h.journal.issuePermit(invocation.invocationId, 1_000);
    const outcomes = await Promise.all([
      h.journal.consumePermit(permit),
      h.reopen().consumePermit(permit),
    ]);
    expect(outcomes.filter((item) => item.kind === 'accepted')).toHaveLength(1);
    expect(outcomes.filter((item) => item.kind === 'already-consumed')).toEqual(
      [{ kind: 'already-consumed' }],
    );
    const winner = outcomes.find((item) => item.kind === 'accepted');
    expect(winner).toMatchObject({ rawPermit: expect.any(String) });
  });

  it('recovers one permit after a journal instance is replaced', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const permit = await h.journal.issuePermit(invocation.invocationId, 1_000);
    const recovered = h.reopen();
    expect(await recovered.issuePermit(invocation.invocationId, 1_000)).toEqual(
      permit,
    );
    expect(await recovered.consumePermit(permit)).toMatchObject({
      kind: 'accepted',
      rawPermit: expect.any(String),
    });
    expect(await h.reopen().consumePermit(permit)).toEqual({
      kind: 'already-consumed',
    });
  });

  it('stores one verified JSON result and replays only the same bytes', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const permit = await h.journal.issuePermit(invocation.invocationId, 1_000);
    const consumed = await h.journal.consumePermit(permit);
    if (consumed.kind !== 'accepted') throw new Error('permit was not won');
    const bytes = '{ "value": "done" }';
    const evidence = '{"receipt":"verified-completion"}';
    expect(
      await h.journal.recordResult(
        invocation.invocationId,
        consumed.rawPermit,
        bytes,
        evidence,
      ),
    ).toMatchObject({ kind: 'recorded', resultJson: bytes });
    expect(h.verifyCompletion).toHaveBeenCalledOnce();
    expect(h.verifyCompletion).toHaveBeenCalledWith(
      expect.objectContaining({
        invocation: expect.objectContaining({
          invocationId: invocation.invocationId,
        }),
        rawPermit: consumed.rawPermit,
        resultJson: bytes,
        evidenceJson: evidence,
      }),
    );
    expect(
      await h
        .reopen()
        .recordResult(
          invocation.invocationId,
          consumed.rawPermit,
          bytes,
          evidence,
        ),
    ).toMatchObject({ kind: 'replay', resultJson: bytes });
    expect(h.verifyCompletion).toHaveBeenCalledOnce();
    await expect(
      h.journal.recordResult(
        invocation.invocationId,
        consumed.rawPermit,
        '{"value":"done"}',
        evidence,
      ),
    ).rejects.toMatchObject({ status: 409 });
    await expect(
      h.journal.recordResult(
        invocation.invocationId,
        consumed.rawPermit,
        bytes,
        '{"receipt":"different"}',
      ),
    ).rejects.toMatchObject({ status: 409 });
    const stored = h.sqlite
      .prepare(
        `SELECT result_json, result_digest, executor_quiescent_at
         FROM ${REMOTE_STEP_TABLE}`,
      )
      .get() as Record<string, unknown>;
    expect(stored).toMatchObject({
      result_json: bytes,
      result_digest: expect.stringMatching(/^[a-f0-9]{64}$/),
      executor_quiescent_at: expect.any(Number),
    });
    expect(
      await h.journal.readRetainedResult(invocation.invocationId),
    ).toMatchObject({
      resultJson: bytes,
      resultDigest: stored.result_digest,
    });
  });

  it('retains drain work after an unproven run advancement', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const permit = await h.journal.issuePermit(invocation.invocationId, 1_000);
    const consumed = await h.journal.consumePermit(permit);
    if (consumed.kind !== 'accepted') throw new Error('permit was not won');
    await h.journal.recordResult(
      invocation.invocationId,
      consumed.rawPermit,
      '{"value":"done"}',
      '{"receipt":"verified"}',
    );
    expect((await h.journal.get(invocation.invocationId))?.status).toBe(
      'result-retained',
    );
    h.setSummary({ runId: ADDRESS.runId, status: 'success' });
    h.sqlite
      .prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?')
      .run('{"status":"success"}');
    expect((await h.reopen().get(invocation.invocationId))?.status).toBe(
      'result-retained',
    );
    expect(
      (await new DeploymentInventory(h.db).read('remote-steps')).count,
    ).toBe(1);
  });

  it('settles a witnessed new suspension and keeps callback replay idempotent', async () => {
    const h = await fixture();
    const { invocation, rawPermit } = await h.retainResult();
    const owner = await h.journal.claimResume(invocation.invocationId, 1_000);
    await expect(
      h.reopen().claimResume(invocation.invocationId, 1_000),
    ).rejects.toMatchObject({ status: 409 });
    const next: RunSummary = {
      runId: ADDRESS.runId,
      status: 'suspended',
      suspended: [['next']],
      suspendedAt: { next: 1_100 },
      suspendPayload: { next: { type: 'suspension' } },
    };
    expect(
      await h.reopen().settleAfterResume(invocation.invocationId, owner, next),
    ).toBe('retry');
    const nextOwner = await h.journal.claimResume(
      invocation.invocationId,
      1_000,
    );
    h.setSummary(next);
    expect(
      await h
        .reopen()
        .settleAfterResume(invocation.invocationId, nextOwner, next),
    ).toBe('applied');
    expect(await h.journal.get(invocation.invocationId)).toMatchObject({
      status: 'settled',
      settlementOutcome: 'applied',
    });
    expect(
      (await new DeploymentInventory(h.db).read('remote-steps')).count,
    ).toBe(0);
    expect(await h.journal.recoverableResults(1)).toEqual({
      invocationIds: [],
    });
    expect(
      await h.journal.recoverableResults(1, invocation.invocationId),
    ).toEqual({ invocationIds: [] });
    expect(
      await h.journal.recordResult(
        invocation.invocationId,
        rawPermit,
        '{"value":"done"}',
        '{"receipt":"verified"}',
      ),
    ).toMatchObject({ kind: 'replay' });
    expect(
      await h.journal.readRetainedResult(invocation.invocationId),
    ).toBeUndefined();
    h.sqlite
      .prepare(
        `UPDATE ${REMOTE_STEP_TABLE} SET result_digest = NULL, write_revision = write_revision + 1, write_generation = write_generation + 1`,
      )
      .run();
    expect(
      (await new DeploymentInventory(h.db).read('remote-steps')).count,
    ).toBe(1);
  });

  it('retains an expired claim across another journal instance until its owner settles', async () => {
    const h = await fixture();
    const { invocation } = await h.retainResult();
    const owner = await h.journal.claimResume(invocation.invocationId, 100);
    expect(await h.reopen().recoverableResults(10)).toEqual({
      invocationIds: [],
    });
    h.setNow(1_101);
    expect(await h.reopen().recoverableResults(10)).toEqual({
      invocationIds: [invocation.invocationId],
    });
    await expect(
      h.journal.claimResume(invocation.invocationId, 1_000),
    ).rejects.toMatchObject({ status: 409 });
    expect(await h.reopen().reconcileResult(invocation.invocationId)).toBe(
      'pending-quiescence',
    );
    expect(await h.journal.get(invocation.invocationId)).toMatchObject({
      status: 'resuming',
    });
    expect(
      h.sqlite
        .prepare(`SELECT resume_lease_owner FROM ${REMOTE_STEP_TABLE}`)
        .get(),
    ).toEqual({ resume_lease_owner: owner });
    expect(
      (await new DeploymentInventory(h.db).read('remote-steps')).count,
    ).toBe(1);
    h.setSummary({ runId: ADDRESS.runId, status: 'success' });
    expect(
      await h.journal.settleAfterResume(invocation.invocationId, owner, {
        runId: ADDRESS.runId,
        status: 'success',
      }),
    ).toBe('applied');
    expect(await h.journal.get(invocation.invocationId)).toMatchObject({
      status: 'settled',
      settlementOutcome: 'applied',
    });
    expect(
      (await new DeploymentInventory(h.db).read('remote-steps')).count,
    ).toBe(0);
  });

  it('retains uncertain advancement when no resume lease was claimed', async () => {
    const h = await fixture();
    const { invocation } = await h.retainResult();
    h.setSummary({ runId: ADDRESS.runId, status: 'success' });
    expect(await h.reopen().reconcileResult(invocation.invocationId)).toBe(
      'advanced-without-proof',
    );
    expect(await h.journal.get(invocation.invocationId)).toMatchObject({
      status: 'failed',
      settlementOutcome: 'advanced-without-proof',
    });
    expect(
      (await new DeploymentInventory(h.db).read('remote-steps')).count,
    ).toBe(1);
    await expect(
      h.journal.claimResume(invocation.invocationId, 1_000),
    ).rejects.toMatchObject({ status: 409 });
  });

  it('records cancellation separately from a successful result application', async () => {
    const h = await fixture();
    const { invocation } = await h.retainResult();
    const owner = await h.journal.claimResume(invocation.invocationId, 1_000);
    h.setSummary({ runId: ADDRESS.runId, status: 'cancelled' });
    expect(
      await h.journal.settleAfterResume(invocation.invocationId, owner),
    ).toBe('terminal-not-success');
    expect(await h.journal.get(invocation.invocationId)).toMatchObject({
      status: 'failed',
      settlementOutcome: 'terminal-not-success',
    });
    expect(
      (await new DeploymentInventory(h.db).read('remote-steps')).count,
    ).toBe(0);
  });

  it('records verified completion from a prior epoch without resuming a locked run', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const permit = await h.journal.issuePermit(invocation.invocationId, 1_000);
    const consumed = await h.journal.consumePermit(permit);
    if (consumed.kind !== 'accepted') throw new Error('permit was not won');
    const before = await h.fence.read();
    await h.fence.transition({
      expected: 'open',
      next: 'migration-locked',
      expectedMutationEpoch: before.mutationEpoch,
      expectedRevision: before.transitionRevision,
      advanceMutationEpoch: true,
    });
    expect(
      await h.journal.recordResult(
        invocation.invocationId,
        consumed.rawPermit,
        '{"value":"done"}',
        '{"receipt":"verified"}',
      ),
    ).toMatchObject({ kind: 'recorded' });
    expect((await h.journal.get(invocation.invocationId))?.status).toBe(
      'result-retained',
    );
    expect(
      (await new DeploymentInventory(h.db).read('remote-steps')).count,
    ).toBe(1);
  });

  it('retains a verified late result as drain work after cancellation', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const permit = await h.journal.issuePermit(invocation.invocationId, 1_000);
    const consumed = await h.journal.consumePermit(permit);
    if (consumed.kind !== 'accepted') throw new Error('permit was not won');
    h.setSummary({ runId: ADDRESS.runId, status: 'cancelled' });
    h.sqlite
      .prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?')
      .run('{"status":"cancelled"}');
    await h.journal.recordResult(
      invocation.invocationId,
      consumed.rawPermit,
      '{"value":"done"}',
      '{"receipt":"verified"}',
    );
    expect((await h.journal.get(invocation.invocationId))?.status).toBe(
      'result-retained',
    );
    expect(
      (await new DeploymentInventory(h.db).read('remote-steps')).count,
    ).toBe(1);
  });

  it('keeps a consumed claim active if completion verification fails', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const permit = await h.journal.issuePermit(invocation.invocationId, 1_000);
    const consumed = await h.journal.consumePermit(permit);
    if (consumed.kind !== 'accepted') throw new Error('permit was not won');
    h.verifyCompletion.mockRejectedValueOnce(new Error('unverified executor'));
    await expect(
      h.journal.recordResult(
        invocation.invocationId,
        consumed.rawPermit,
        '{"value":"done"}',
        '{"receipt":"unverified"}',
      ),
    ).rejects.toThrow('unverified executor');
    expect((await h.journal.get(invocation.invocationId))?.status).toBe(
      'dispatched',
    );
    expect(
      (await new DeploymentInventory(h.db).read('remote-steps')).count,
    ).toBe(1);
  });

  it('refuses a wrong raw permit before calling the completion verifier', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const permit = await h.journal.issuePermit(invocation.invocationId, 1_000);
    const consumed = await h.journal.consumePermit(permit);
    if (consumed.kind !== 'accepted') throw new Error('permit was not won');
    const wrong =
      consumed.rawPermit === 'A'.repeat(43) ? 'B'.repeat(43) : 'A'.repeat(43);
    await expect(
      h.journal.recordResult(
        invocation.invocationId,
        wrong,
        '{"value":"done"}',
        '{"receipt":"verified"}',
      ),
    ).rejects.toMatchObject({ status: 403 });
    expect(h.verifyCompletion).not.toHaveBeenCalled();
    expect((await h.journal.get(invocation.invocationId))?.status).toBe(
      'dispatched',
    );
  });

  it.each([
    'issue',
    'consume',
  ] as const)('refuses %s when the stored suspension request changes', async (operation) => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const permit =
      operation === 'consume'
        ? await h.journal.issuePermit(invocation.invocationId, 1_000)
        : undefined;
    h.setRequest('other');
    await expect(
      permit
        ? h.journal.consumePermit(permit)
        : h.journal.issuePermit(invocation.invocationId, 1_000),
    ).rejects.toMatchObject({ status: 409 });
  });

  it('tightens a repeated registration to the earlier host deadline', async () => {
    const h = await fixture();
    const first = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const repeated = await h.journal.register(ADDRESS, 1_500, PRINCIPAL);
    expect(repeated.invocationId).toBe(first.invocationId);
    expect(repeated.deadlineAt).toBe(1_500);
    h.setNow(1_501);
    await expect(
      h.journal.issuePermit(first.invocationId, 1_000),
    ).rejects.toMatchObject({ status: 409 });
  });

  it('caps a permit when the host deadline tightens after preflight', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const prepare = h.db.prepare.bind(h.db);
    h.db.prepare = (sql) => {
      const statement = prepare(sql);
      if (!sql.includes("status = 'dispatched', permit_generation"))
        return statement;
      return {
        ...statement,
        bind: (...values) => {
          const bound = statement.bind(...values);
          return {
            ...bound,
            all: async <T = unknown>() => {
              await h.journal.register(ADDRESS, 1_500, PRINCIPAL);
              return bound.all<T>();
            },
          };
        },
      };
    };
    const permit = await h.journal.issuePermit(invocation.invocationId, 1_000);
    expect(permit.expiresAt).toBe(1_500);
    h.setNow(1_501);
    await expect(h.journal.consumePermit(permit)).rejects.toMatchObject({
      status: 409,
    });
  });

  it.each([
    'issue',
    'consume',
  ] as const)('refuses %s while a cancellation intent is persisted', async (operation) => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const permit =
      operation === 'consume'
        ? await h.journal.issuePermit(invocation.invocationId, 1_000)
        : undefined;
    h.sqlite.prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?').run(
      JSON.stringify({
        status: 'suspended',
        requestContext: {
          'flowsafe.runLifecycle': {
            version: 1,
            revision: 2,
            transitionIntent: {
              status: 'cancelled',
              requestedAt: 1_000,
              replayPrincipals: [{ kind: 'human', id: 'operator-1' }],
            },
          },
        },
      }),
    );
    await expect(
      permit
        ? h.journal.consumePermit(permit)
        : h.journal.issuePermit(invocation.invocationId, 1_000),
    ).rejects.toMatchObject({ status: 409 });
  });

  it('rejects a remote request larger than its stored payload limit', async () => {
    const h = await fixture();
    h.setSummary({
      runId: ADDRESS.runId,
      status: 'suspended',
      suspended: [['durable-agentic-execution']],
      suspendedAt: { 'durable-agentic-execution': 500 },
      suspendPayload: {
        'durable-agentic-execution': {
          type: 'suspension',
          toolCallId: 'call-1',
          toolName: 'remote_lookup',
          toolCallSuspended: {
            remoteStep: REMOTE_STEP_MARKER,
            request: 'x'.repeat(16_384),
          },
        },
      },
    });
    await expect(
      h.journal.register(ADDRESS, 10_000, PRINCIPAL),
    ).rejects.toMatchObject({
      status: 400,
    });
  });

  it('refuses a marker from a tool the host did not designate', async () => {
    const h = await fixture();
    const restricted = new RemoteStepJournal({
      db: h.db,
      fence: h.fence,
      runtime: h.runtime,
      deploymentId: ADDRESS.deploymentId,
      tablePrefix: ADDRESS.tablePrefix,
      allowedToolIds: ['other_tool'],
      verifyCompletion: h.verifyCompletion,
    });
    await expect(
      restricted.register(ADDRESS, 10_000, PRINCIPAL),
    ).rejects.toMatchObject({
      status: 503,
    });
  });

  it('refuses a corrupted persisted table identity before building a query', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    h.sqlite
      .prepare(
        `UPDATE ${REMOTE_STEP_TABLE} SET table_prefix = ?, write_revision = write_revision + 1, write_generation = write_generation + 1`,
      )
      .run('bad"_prefix');
    await expect(
      h.journal.issuePermit(invocation.invocationId, 1_000),
    ).rejects.toMatchObject({
      status: 503,
    });
  });

  it('refuses an unconsumed permit after the fence moves to migration lock', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const permit = await h.journal.issuePermit(invocation.invocationId, 1_000);
    const before = await h.fence.read();
    await h.fence.transition({
      expected: 'open',
      next: 'migration-locked',
      expectedMutationEpoch: before.mutationEpoch,
      expectedRevision: before.transitionRevision,
      advanceMutationEpoch: true,
    });
    await expect(h.journal.consumePermit(permit)).rejects.toMatchObject({
      status: 503,
    });
    expect(
      (await h.journal.get(invocation.invocationId))?.permitConsumedAt,
    ).toBeUndefined();
  });

  it('refuses a permit when the fence moves after preflight but before the write', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const permit = await h.journal.issuePermit(invocation.invocationId, 1_000);
    const prepare = h.db.prepare.bind(h.db);
    h.db.prepare = (sql) => {
      const statement = prepare(sql);
      if (!sql.includes('SET permit_consumed_at = ?')) return statement;
      return {
        ...statement,
        bind: (...values) => {
          const bound = statement.bind(...values);
          return {
            ...bound,
            all: async <T = unknown>() => {
              const before = await h.fence.read();
              await h.fence.transition({
                expected: 'open',
                next: 'migration-locked',
                expectedMutationEpoch: before.mutationEpoch,
                expectedRevision: before.transitionRevision,
                advanceMutationEpoch: true,
              });
              return bound.all<T>();
            },
          };
        },
      };
    };
    await expect(h.journal.consumePermit(permit)).rejects.toMatchObject({
      status: 409,
    });
    expect(
      (await h.journal.get(invocation.invocationId))?.permitConsumedAt,
    ).toBeUndefined();
  });

  it('refuses dispatch after cancellation or deadline', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const permit = await h.journal.issuePermit(invocation.invocationId, 1_000);
    h.setSummary({ runId: ADDRESS.runId, status: 'cancelled' });
    h.sqlite
      .prepare(`UPDATE mastra_workflow_snapshot SET snapshot = ?`)
      .run('{"status":"cancelled"}');
    await expect(h.journal.consumePermit(permit)).rejects.toMatchObject({
      status: 409,
    });
    h.setNow(10_001);
    await expect(
      h.journal.issuePermit(invocation.invocationId, 1_000),
    ).rejects.toMatchObject({
      status: 409,
    });
  });

  it('retains a workflow result across journal reopen and rejects permit replay', async () => {
    const h = await workflowFixture();
    const journal = h.journal();
    const first = await journal.registerWorkflow(h.address, 10_000, PRINCIPAL);
    const replay = await journal.registerWorkflow(h.address, 10_000, PRINCIPAL);
    expect(replay.invocationId).toBe(first.invocationId);
    expect(first.requestDigest).toBe(
      'f908a6c18fa0b52b0f1295fc8f1cb5db083020cb18dab24ebf26637f55a9af49',
    );
    expect(await journal.get(first.invocationId)).toBeUndefined();
    expect(
      await journal.readWorkflowDispatchRequestJson(first.invocationId),
    ).toBe('{"version":2,"input":{"query":"x"}}');
    await expect(
      journal.readDispatchRequestJson(first.invocationId),
    ).rejects.toMatchObject({ status: 404 });
    expect(await journal.getWorkflow(first.invocationId)).toMatchObject({
      targetKind: 'workflow',
      status: 'pending',
      stepPath: ['execute'],
    });
    await expect(
      h.reopen().issuePermit(first.invocationId, 1_000),
    ).rejects.toMatchObject({
      status: 503,
    });
    const permit = await journal.issuePermit(first.invocationId, 1_000);
    const winner = await journal.consumePermit(permit);
    if (winner.kind !== 'accepted') throw new Error('permit was not won');
    expect(await h.journal().consumePermit(permit)).toEqual({
      kind: 'already-consumed',
    });
    await expect(
      journal.recordResult(
        first.invocationId,
        'A'.repeat(43),
        '{"value":"done"}',
        '{"receipt":"verified"}',
      ),
    ).rejects.toMatchObject({ status: 403 });
    expect(h.verifyWorkflowCompletion).not.toHaveBeenCalled();
    expect(
      await journal.recordResult(
        first.invocationId,
        winner.rawPermit,
        '{"value":"done"}',
        '{"receipt":"verified"}',
      ),
    ).toMatchObject({ kind: 'recorded' });
    expect(h.verifyWorkflowCompletion).toHaveBeenCalledExactlyOnceWith({
      invocation: expect.objectContaining({
        invocationId: first.invocationId,
        targetKind: 'workflow',
        requestDigest: first.requestDigest,
        status: 'dispatched',
      }),
      rawPermit: winner.rawPermit,
      resultJson: '{"value":"done"}',
      evidenceJson: '{"receipt":"verified"}',
      dispatchEpoch: 1,
      permitGeneration: 1,
    });
    const reopened = h.journal();
    await reopened.initialize();
    expect(await reopened.readRetainedResult(first.invocationId)).toMatchObject(
      {
        resultJson: '{"value":"done"}',
      },
    );
    expect(await reopened.recoverableResults(10)).toEqual({
      invocationIds: [],
    });
    expect(
      (await new DeploymentInventory(h.db).read('remote-steps')).entries,
    ).toEqual([expect.objectContaining({ key: [first.invocationId] })]);
    expect(
      await reopened.recordResult(
        first.invocationId,
        winner.rawPermit,
        '{"value":"done"}',
        '{"receipt":"verified"}',
      ),
    ).toMatchObject({ kind: 'replay' });
    await expect(
      reopened.recordResult(
        first.invocationId,
        winner.rawPermit,
        '{"value":"changed"}',
        '{"receipt":"verified"}',
      ),
    ).rejects.toMatchObject({ status: 409 });
    expect(h.verifyWorkflowCompletion).toHaveBeenCalledTimes(1);
    await expect(
      reopened.claimResume(first.invocationId, 1_000),
    ).rejects.toMatchObject({
      status: 404,
    });
  });

  it('refuses workflow dispatch when trusted provenance or suspension changes', async () => {
    const h = await workflowFixture();
    const journal = h.journal();
    await expect(
      journal.registerWorkflow(h.address, 10_000, {
        ...PRINCIPAL,
        id: 'another-operator',
      }),
    ).rejects.toMatchObject({ status: 409 });
    const first = await journal.registerWorkflow(h.address, 10_000, PRINCIPAL);
    h.setSummary(h.summary({ version: 2, input: { query: 'changed' } }));
    await expect(
      journal.issuePermit(first.invocationId, 1_000),
    ).rejects.toMatchObject({
      status: 409,
    });
    h.setSummary(h.summary({ version: 2, input: { query: 'x' } }));
    const permit = await journal.issuePermit(first.invocationId, 1_000);
    const before = await h.fence.read();
    await h.fence.transition({
      expected: 'open',
      next: 'migration-locked',
      expectedMutationEpoch: before.mutationEpoch,
      expectedRevision: before.transitionRevision,
      advanceMutationEpoch: true,
    });
    await expect(journal.consumePermit(permit)).rejects.toMatchObject({
      status: 503,
    });
  });

  it('rejects stale v4-style writes after v5 migration', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    restoreV3Schema(h);
    await h.reopen().initialize();
    expect(() =>
      h.sqlite
        .prepare(
          `UPDATE ${REMOTE_STEP_TABLE} SET deadline_at = ?, write_revision = write_revision + 1 WHERE invocation_id = ?`,
        )
        .run(9_000, invocation.invocationId),
    ).toThrow('remote step writer version changed');
    expect(() =>
      h.sqlite
        .prepare(`INSERT INTO ${REMOTE_STEP_TABLE} (
        invocation_id, principal_json, start_token, deployment_id,
        table_prefix, workflow_id, agent_id, thread_id, resource_id, run_id,
        step_path, suspended_at, resume_count, request_json, deadline_at, status)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending')`)
        .run(
          'old-writer',
          JSON.stringify(PRINCIPAL),
          'start-token',
          ADDRESS.deploymentId,
          ADDRESS.tablePrefix,
          ADDRESS.workflowId,
          ADDRESS.agentId,
          ADDRESS.threadId,
          ADDRESS.resourceId,
          ADDRESS.runId,
          '["execute"]',
          500,
          -1,
          '{}',
          10_000,
        ),
    ).toThrow();
    expect(await h.reopen().get(invocation.invocationId)).toMatchObject({
      deadlineAt: 10_000,
    });
  });

  it('binds a notification effect and one continuation admission to the retained result', async () => {
    const h = await fixture();
    const { invocation } = await h.retainResult();
    const input = {
      threadId: ADDRESS.threadId,
      source: 'remote-step',
      kind: 'result',
      summary: 'Remote work completed',
      payload: { value: 'done' },
      createdAt: new Date('2026-10-13T00:00:00.000Z'),
      deliverAt: new Date('2026-10-14T00:00:00.000Z'),
    };
    const prepared = await h.journal.prepareNotificationOperation(
      invocation.invocationId,
      'result-notification',
      input,
    );
    const projected = await projectNotificationOperation({
      ...input,
      id: prepared.notificationId,
    });
    expect(prepared).toMatchObject({
      state: 'prepared',
      projectionVersion: 'notification-record-values-v1',
      projectionJson: projected.requestJson,
      requestDigest: projected.requestDigest,
    });
    expect(await h.reopen().recoverableResults(10)).toEqual({
      invocationIds: [],
    });
    await expect(
      h.journal.claimResume(invocation.invocationId, 1_000),
    ).rejects.toMatchObject({ status: 409 });
    expect(
      (await h.reopen().admitNotificationEffect(invocation.invocationId)).state,
    ).toBe('effect-admitted');
    const notifications = new D1NotificationsStorage(h.db);
    const receipt = await notifications.createNotificationOnce(
      prepared.operationKey,
      { ...input, id: prepared.notificationId },
    );
    expect(receipt.requestDigest).toBe(prepared.requestDigest);
    expect(
      (
        await h.journal.recordNotificationReceipt(
          invocation.invocationId,
          receipt,
        )
      ).state,
    ).toBe('receipt-recorded');
    expect(
      await notifications.readNotificationOperationReceipt(
        prepared.operationKey,
      ),
    ).toEqual(receipt);
    const owner = await h
      .reopen()
      .admitNotificationResume(invocation.invocationId);
    expect(owner).toMatch(/^[a-f0-9-]{36}$/);
    await expect(
      h.journal.admitNotificationResume(invocation.invocationId),
    ).rejects.toMatchObject({ status: 409 });
    expect(
      await h.reopen().readNotificationOperation(invocation.invocationId),
    ).toMatchObject({
      state: 'resume-admitted',
      requestDigest: receipt.requestDigest,
    });
    expect(
      (await new DeploymentInventory(h.db).read('remote-steps')).count,
    ).toBe(1);
  });

  it('retains an unwitnessed notification continuation in drain inventory after terminal failure', async () => {
    const h = await fixture();
    const { invocation } = await h.retainResult();
    const input = {
      threadId: ADDRESS.threadId,
      source: 'remote-step',
      kind: 'result',
      summary: 'Remote work completed',
      createdAt: new Date('2026-10-13T00:00:00.000Z'),
    };
    const operation = await h.journal.prepareNotificationOperation(
      invocation.invocationId,
      'result-notification',
      input,
    );
    await h.journal.admitNotificationEffect(invocation.invocationId);
    const receipt = await new D1NotificationsStorage(
      h.db,
    ).createNotificationOnce(operation.operationKey, {
      ...input,
      id: operation.notificationId,
    });
    await h.journal.recordNotificationReceipt(invocation.invocationId, receipt);
    const owner = await h.journal.admitNotificationResume(
      invocation.invocationId,
    );
    h.setSummary({ runId: ADDRESS.runId, status: 'cancelled' });
    expect(
      await h.journal.settleAfterResume(invocation.invocationId, owner),
    ).toBe('terminal-not-success');
    const inventory = await new DeploymentInventory(h.db).read('remote-steps');
    expect(inventory.count).toBe(1);
    expect(inventory.entries[0]).toMatchObject({
      key: [invocation.invocationId],
      detail: {
        status: 'failed',
        operation_state: 'resume-admitted',
        settlement_outcome: 'terminal-not-success',
      },
    });
  });

  it('persists a bounded notification recovery cursor across instances and wraps past the final active row', async () => {
    const h = await fixture();
    const ids: string[] = [];
    for (const suspendedAt of [500, 600, 700]) {
      h.setSummary({
        runId: ADDRESS.runId,
        status: 'suspended',
        suspended: [['durable-agentic-execution']],
        suspendedAt: { 'durable-agentic-execution': suspendedAt },
        suspendPayload: {
          'durable-agentic-execution': {
            type: 'suspension',
            toolCallId: `call-${suspendedAt}`,
            toolName: 'remote_lookup',
            toolCallSuspended: {
              remoteStep: REMOTE_STEP_MARKER,
              request: { account: 'acme' },
            },
          },
        },
      });
      const { invocation } = await h.retainResult();
      await h.journal.prepareNotificationOperation(
        invocation.invocationId,
        'result-notification',
        {
          threadId: ADDRESS.threadId,
          source: 'remote-step',
          kind: 'result',
          summary: 'Remote work completed',
          createdAt: new Date('2026-10-13T00:00:00.000Z'),
        },
      );
      ids.push(invocation.invocationId);
    }
    const expected = ids.sort();
    expect(await h.journal.nextNotificationRecoveryBatch(1)).toEqual([
      expected[0],
    ]);
    expect(await h.reopen().nextNotificationRecoveryBatch(1)).toEqual([
      expected[1],
    ]);
    expect(await h.reopen().nextNotificationRecoveryBatch(1)).toEqual([
      expected[2],
    ]);
    expect(await h.reopen().nextNotificationRecoveryBatch(1)).toEqual([
      expected[0],
    ]);
    h.sqlite
      .prepare(
        `UPDATE ${REMOTE_STEP_NOTIFICATION_CURSOR_TABLE} SET version = 2`,
      )
      .run();
    await expect(
      h.reopen().nextNotificationRecoveryBatch(1),
    ).rejects.toMatchObject({ status: 503 });
  });

  it('routes recovery with the stored principal and continues past a failed item', async () => {
    const h = await fixture();
    const ids: string[] = [];
    for (const suspendedAt of [500, 600]) {
      h.setSummary({
        runId: ADDRESS.runId,
        status: 'suspended',
        suspended: [['durable-agentic-execution']],
        suspendedAt: { 'durable-agentic-execution': suspendedAt },
        suspendPayload: {
          'durable-agentic-execution': {
            type: 'suspension',
            toolCallId: `call-${suspendedAt}`,
            toolName: 'remote_lookup',
            toolCallSuspended: {
              remoteStep: REMOTE_STEP_MARKER,
              request: { account: 'acme' },
            },
          },
        },
      });
      const { invocation } = await h.retainResult();
      await h.journal.prepareNotificationOperation(
        invocation.invocationId,
        'result-notification',
        {
          threadId: ADDRESS.threadId,
          source: 'remote-step',
          kind: 'result',
          summary: 'Remote work completed',
          createdAt: new Date('2026-10-13T00:00:00.000Z'),
        },
      );
      await h.journal.admitNotificationEffect(invocation.invocationId);
      ids.push(invocation.invocationId);
    }
    const sorted = ids.sort();
    const firstId = sorted[0];
    const secondId = sorted[1];
    if (!firstId || !secondId) throw new Error('recovery items are missing');
    const secret = 'test-deployment-identity-secret-0001';
    const sent: string[] = [];
    let failFirst = true;
    const namespace: ThreadNamespaceLike<string> = {
      idFromName: (name) => name,
      get: (threadId) => ({
        fetch: (async (
          url: Request | string,
          requestInit?: ThreadRequestInit,
        ) => {
          const request =
            typeof url === 'string' ? new Request(url, requestInit) : url;
          if (
            threadId !== ADDRESS.threadId ||
            !(await credentialsMatch(
              request.headers.get(DEPLOYMENT_IDENTITY_HEADER) ?? '',
              secret,
            )) ||
            JSON.stringify(
              decodeExecutionPrincipal(
                request.headers.get(EXECUTION_PRINCIPAL_HEADER) ?? '',
              ),
            ) !== JSON.stringify(PRINCIPAL)
          )
            return new Response(null, { status: 403 });
          const body = (await request.json()) as { invocationId: string };
          sent.push(body.invocationId);
          if (body.invocationId === firstId && failFirst)
            return new Response(null, { status: 503 });
          const operation = await h.journal.readNotificationOperation(
            body.invocationId,
          );
          if (!operation) return new Response(null, { status: 404 });
          if (operation.state === 'effect-admitted') {
            const saved = JSON.parse(operation.requestJson) as Omit<
              NotificationOperationInput,
              'createdAt'
            > & {
              createdAt: string;
            };
            const receipt = await h.journal
              .notificationStorage()
              .createNotificationOnce(operation.operationKey, {
                ...saved,
                createdAt: new Date(saved.createdAt),
              });
            await h.journal.recordNotificationReceipt(
              body.invocationId,
              receipt,
            );
          }
          return Response.json({ state: 'receipt-recorded' });
        }) as ReturnType<ThreadNamespaceLike<string>['get']>['fetch'],
      }),
    };
    const tick = createRemoteStepNotificationRecoveryTick({
      journal: h.journal,
      namespace,
      deploymentIdentitySecret: secret,
      limit: 2,
    });
    await expect(tick()).rejects.toMatchObject({ status: 503 });
    expect(sent).toEqual(sorted);
    expect((await h.journal.readNotificationOperation(secondId))?.state).toBe(
      'receipt-recorded',
    );
    failFirst = false;
    expect(await tick()).toEqual({
      scanned: 2,
      recovered: 1,
      unresolved: 1,
    });
    expect(sent).toEqual([...sorted, firstId]);
  });

  it('advances a limit-one remote-step inventory cursor past active rows', async () => {
    const h = await fixture();
    const first = await h.retainResult();
    h.setSummary({
      runId: ADDRESS.runId,
      status: 'suspended',
      suspended: [['durable-agentic-execution']],
      suspendedAt: { 'durable-agentic-execution': 600 },
      suspendPayload: {
        'durable-agentic-execution': {
          type: 'suspension',
          toolCallId: 'call-2',
          toolName: 'remote_lookup',
          toolCallSuspended: {
            remoteStep: REMOTE_STEP_MARKER,
            request: { account: 'acme' },
          },
        },
      },
    });
    const second = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    expect(second.invocationId).not.toBe(first.invocation.invocationId);
    const inventory = new DeploymentInventory(h.db);
    const page1 = await inventory.read('remote-steps', { limit: 1 });
    const page2 = await inventory.read('remote-steps', {
      limit: 1,
      cursor: page1.cursor,
    });
    expect(page1.count).toBe(2);
    expect(page2.entries).toHaveLength(1);
    expect(page2.entries[0]?.key).not.toEqual(page1.entries[0]?.key);
    expect(page2.count).toBeUndefined();
    expect(
      (
        await inventory.read('remote-steps', {
          limit: 1,
          cursor: page2.cursor,
        })
      ).entries,
    ).toEqual([]);
  });

  it('refuses a second continuation admission after a committed response is lost and the lease expires', async () => {
    const h = await fixture();
    const { invocation } = await h.retainResult();
    h.sqlite
      .prepare(`UPDATE ${REMOTE_STEP_TABLE}
        SET deadline_at = ?, write_revision = write_revision + 1,
          write_generation = write_generation + 1 WHERE invocation_id = ?`)
      .run(100_000, invocation.invocationId);
    const input = {
      threadId: ADDRESS.threadId,
      source: 'remote-step',
      kind: 'result',
      summary: 'Remote work completed',
      createdAt: new Date('2026-10-13T00:00:00.000Z'),
    };
    const operation = await h.journal.prepareNotificationOperation(
      invocation.invocationId,
      'result-notification',
      input,
    );
    await h.journal.admitNotificationEffect(invocation.invocationId);
    const receipt = await new D1NotificationsStorage(
      h.db,
    ).createNotificationOnce(operation.operationKey, {
      ...input,
      id: operation.notificationId,
    });
    await h.journal.recordNotificationReceipt(invocation.invocationId, receipt);
    const prepare = h.db.prepare.bind(h.db);
    h.db.prepare = (sql) => {
      const statement = prepare(sql);
      if (!sql.includes("operation_state = 'resume-admitted'"))
        return statement;
      return {
        ...statement,
        bind: (...values) => {
          const bound = statement.bind(...values);
          return {
            ...bound,
            all: async <T = unknown>() => {
              await bound.all<T>();
              throw new Error('lost continuation admission response');
            },
          };
        },
      };
    };
    await expect(
      h.journal.admitNotificationResume(invocation.invocationId),
    ).rejects.toThrow('lost continuation admission response');
    expect(
      await h.reopen().readNotificationOperation(invocation.invocationId),
    ).toMatchObject({
      state: 'resume-admitted',
      requestDigest: receipt.requestDigest,
    });
    h.setNow(61_001);
    await expect(
      h.reopen().admitNotificationResume(invocation.invocationId),
    ).rejects.toMatchObject({ status: 409 });
  });

  it('refuses effect admission when the authoritative snapshot changes at the D1 write', async () => {
    const h = await fixture();
    const { invocation } = await h.retainResult();
    await h.journal.prepareNotificationOperation(
      invocation.invocationId,
      'result-notification',
      {
        threadId: ADDRESS.threadId,
        source: 'remote-step',
        kind: 'result',
        summary: 'Remote work completed',
        createdAt: new Date('2026-10-13T00:00:00.000Z'),
      },
    );
    const prepare = h.db.prepare.bind(h.db);
    h.db.prepare = (sql) => {
      const statement = prepare(sql);
      if (!sql.includes("SET operation_state = 'effect-admitted'"))
        return statement;
      return {
        ...statement,
        bind: (...values) => {
          const bound = statement.bind(...values);
          return {
            ...bound,
            all: async <T = unknown>() => {
              h.sqlite
                .prepare('UPDATE mastra_workflow_snapshot SET snapshot = ?')
                .run('{"status":"cancelled"}');
              return bound.all<T>();
            },
          };
        },
      };
    };
    await expect(
      h.journal.admitNotificationEffect(invocation.invocationId),
    ).rejects.toMatchObject({ status: 409 });
    expect(
      await h.reopen().readNotificationOperation(invocation.invocationId),
    ).toMatchObject({ state: 'prepared' });
  });

  it('refuses a changed notification receipt after effect admission', async () => {
    const h = await fixture();
    const { invocation } = await h.retainResult();
    const operation = await h.journal.prepareNotificationOperation(
      invocation.invocationId,
      'result-notification',
      {
        threadId: ADDRESS.threadId,
        source: 'remote-step',
        kind: 'result',
        summary: 'Remote work completed',
        createdAt: new Date('2026-10-13T00:00:00.000Z'),
      },
    );
    await h.journal.admitNotificationEffect(invocation.invocationId);
    await expect(
      h.journal.recordNotificationReceipt(invocation.invocationId, {
        operationKey: operation.operationKey,
        notificationId: operation.notificationId,
        threadId: ADDRESS.threadId,
        requestDigest: 'f'.repeat(64),
      }),
    ).rejects.toMatchObject({ status: 409 });
    expect(
      await h.reopen().readNotificationOperation(invocation.invocationId),
    ).toMatchObject({ state: 'effect-admitted' });
  });

  it('refuses a matching claimed receipt when D1 has no notification effect', async () => {
    const h = await fixture();
    const { invocation } = await h.retainResult();
    const operation = await h.journal.prepareNotificationOperation(
      invocation.invocationId,
      'result-notification',
      {
        threadId: ADDRESS.threadId,
        source: 'remote-step',
        kind: 'result',
        summary: 'Remote work completed',
        createdAt: new Date('2026-10-13T00:00:00.000Z'),
      },
    );
    await new D1NotificationsStorage(h.db).init();
    await h.journal.admitNotificationEffect(invocation.invocationId);
    await expect(
      h.journal.recordNotificationReceipt(invocation.invocationId, {
        operationKey: operation.operationKey,
        notificationId: operation.notificationId,
        threadId: ADDRESS.threadId,
        requestDigest: operation.requestDigest,
      }),
    ).rejects.toMatchObject({ status: 409 });
    expect(
      await h.reopen().readNotificationOperation(invocation.invocationId),
    ).toMatchObject({ state: 'effect-admitted' });
  });

  it('refuses stale principal, start token, result and deadline before effect admission', async () => {
    const cases = [
      {
        column: 'principal_json',
        value: JSON.stringify({ kind: 'human', id: 'other', role: 'operator' }),
        status: 409,
      },
      { column: 'start_token', value: 'other-start', status: 409 },
      { column: 'result_digest', value: 'f'.repeat(64), status: 503 },
      { column: 'deadline_at', value: 1_000, status: 409 },
    ] as const;
    for (const changed of cases) {
      const h = await fixture();
      const { invocation } = await h.retainResult();
      await h.journal.prepareNotificationOperation(
        invocation.invocationId,
        'result-notification',
        {
          threadId: ADDRESS.threadId,
          source: 'remote-step',
          kind: 'result',
          summary: 'Remote work completed',
          createdAt: new Date('2026-10-13T00:00:00.000Z'),
        },
      );
      h.sqlite
        .prepare(`UPDATE ${REMOTE_STEP_TABLE} SET ${changed.column} = ?,
        write_revision = write_revision + 1, write_generation = write_generation + 1`)
        .run(changed.value);
      await expect(
        h.journal.admitNotificationEffect(invocation.invocationId),
      ).rejects.toMatchObject({ status: changed.status });
      expect(
        await h.reopen().readNotificationOperation(invocation.invocationId),
      ).toMatchObject({ state: 'prepared' });
    }
  });

  it('refuses effect admission when the fence moves after its read', async () => {
    const h = await fixture();
    const { invocation } = await h.retainResult();
    await h.journal.prepareNotificationOperation(
      invocation.invocationId,
      'result-notification',
      {
        threadId: ADDRESS.threadId,
        source: 'remote-step',
        kind: 'result',
        summary: 'Remote work completed',
        createdAt: new Date('2026-10-13T00:00:00.000Z'),
      },
    );
    const prepare = h.db.prepare.bind(h.db);
    h.db.prepare = (sql) => {
      const statement = prepare(sql);
      if (!sql.includes("SET operation_state = 'effect-admitted'"))
        return statement;
      return {
        ...statement,
        bind: (...values) => {
          const bound = statement.bind(...values);
          return {
            ...bound,
            all: async <T = unknown>() => {
              const before = await h.fence.read();
              await h.fence.transition({
                expected: 'open',
                next: 'migration-locked',
                expectedMutationEpoch: before.mutationEpoch,
                expectedRevision: before.transitionRevision,
                advanceMutationEpoch: true,
              });
              return bound.all<T>();
            },
          };
        },
      };
    };
    await expect(
      h.journal.admitNotificationEffect(invocation.invocationId),
    ).rejects.toMatchObject({ status: 409 });
    expect(
      await h.reopen().readNotificationOperation(invocation.invocationId),
    ).toMatchObject({ state: 'prepared' });
  });

  it('reads durable effect admission after its write response is lost', async () => {
    const h = await fixture();
    const { invocation } = await h.retainResult();
    const prepared = await h.journal.prepareNotificationOperation(
      invocation.invocationId,
      'result-notification',
      {
        threadId: ADDRESS.threadId,
        source: 'remote-step',
        kind: 'result',
        summary: 'Remote work completed',
        createdAt: new Date('2026-10-13T00:00:00.000Z'),
      },
    );
    const prepare = h.db.prepare.bind(h.db);
    let interrupted = false;
    h.db.prepare = (sql) => {
      const statement = prepare(sql);
      if (!sql.includes("SET operation_state = 'effect-admitted'"))
        return statement;
      return {
        ...statement,
        bind: (...values) => {
          const bound = statement.bind(...values);
          return {
            ...bound,
            all: async <T = unknown>() => {
              const result = await bound.all<T>();
              if (!interrupted) {
                interrupted = true;
                throw new Error('lost admission response');
              }
              return result;
            },
          };
        },
      };
    };
    expect(
      await h.journal.admitNotificationEffect(invocation.invocationId),
    ).toMatchObject({
      state: 'effect-admitted',
      operationKey: prepared.operationKey,
    });
    expect(
      await h.reopen().admitNotificationEffect(invocation.invocationId),
    ).toMatchObject({
      state: 'effect-admitted',
      operationKey: prepared.operationKey,
    });
  });

  it('refuses a real suspended snapshot after runtime persists cancellation intent', async () => {
    const sqlite = openSqlite() as ReturnType<typeof openSqlite> & {
      close(): void;
    };
    databases.push(sqlite);
    const db = sqliteUnitDatabase(sqlite);
    const storage = createD1Storage({ binding: db });
    await storage.init();
    const fence = new ExecutionFenceStore(db);
    await fence.seed('open');
    const { createWorkflow, createStep, runtime } = init(
      { storage },
      { executionFence: fence, startIdempotency: 'none' },
    );
    const gate = createStep({
      id: 'durable-agentic-execution',
      inputSchema: z.object({}),
      outputSchema: z.object({}),
      suspendSchema: z.object({
        type: z.literal('suspension'),
        toolCallId: z.string(),
        toolName: z.string(),
        toolCallSuspended: z.object({
          remoteStep: z.literal(REMOTE_STEP_MARKER),
          request: z.object({ account: z.string() }),
        }),
      }),
      execute: async ({ suspend }) =>
        suspend({
          type: 'suspension',
          toolCallId: 'call-1',
          toolName: 'remote_lookup',
          toolCallSuspended: {
            remoteStep: REMOTE_STEP_MARKER,
            request: { account: 'acme' },
          },
        }),
    });
    createWorkflow({
      id: ADDRESS.workflowId,
      inputSchema: z.object({}),
      outputSchema: z.object({}),
    })
      .then(gate)
      .commit();
    const started = await runtime.start(ADDRESS.workflowId, {
      runId: ADDRESS.runId,
      inputData: {},
      requestedBy: 'operator-1',
      requestedByKind: 'human',
      startIdentity: {
        owner: { kind: 'human', id: 'operator-1' },
        target: {
          kind: 'agent',
          id: ADDRESS.agentId,
          threadId: ADDRESS.threadId,
          resourceId: ADDRESS.resourceId,
        },
      },
      agentStart: { threaded: false },
    });
    expect(started.status).toBe('suspended');
    const journal = new RemoteStepJournal({
      db,
      fence,
      runtime,
      deploymentId: ADDRESS.deploymentId,
      tablePrefix: ADDRESS.tablePrefix,
      allowedToolIds: ['remote_lookup'],
      verifyCompletion: async () => undefined,
    });
    await journal.initialize();
    const invocation = await journal.register(
      ADDRESS,
      Date.now() + 60_000,
      PRINCIPAL,
    );
    const permit = await journal.issuePermit(invocation.invocationId, 30_000);
    expect(permit.generation).toBe(1);
    expect(
      await runtime.cancelActiveExecution(
        ADDRESS.workflowId,
        ADDRESS.runId,
        'cancelled',
        [{ kind: 'human', id: 'operator-1' }],
      ),
    ).toBe(false);
    expect(
      await runtime.authoritativeStatus(ADDRESS.workflowId, ADDRESS.runId),
    ).toMatchObject({ status: 'suspended' });
    const stored = sqlite
      .prepare(
        `SELECT json_type(snapshot,
          '$.requestContext."flowsafe.runLifecycle".transitionIntent') AS intent
         FROM mastra_workflow_snapshot WHERE workflow_name = ? AND run_id = ?`,
      )
      .get(ADDRESS.workflowId, ADDRESS.runId) as { intent: string };
    expect(stored.intent).toBe('object');
    await expect(journal.consumePermit(permit)).rejects.toMatchObject({
      status: 409,
    });
  });

  const FENCE = 'a'.repeat(64);
  const DIGEST = 'b'.repeat(64);
  const OTHER_DIGEST = 'c'.repeat(64);

  async function controlFixture() {
    const h = await workflowFixture();
    const suspendedAt = new Map<string, number>();
    vi.spyOn(h.runtime, 'authoritativeStatus').mockImplementation(
      async (_workflowId, runId) => ({
        ...h.summary({ query: 'x' }),
        runId,
        suspendedAt: { execute: suspendedAt.get(runId) ?? 500 },
      }),
    );
    const { workflowId } = h.address;
    return {
      ...h,
      workflowId,
      start: async (
        journal: RemoteStepJournal,
        runId: string,
        { deadlineAt = 10_000, suspended = 500 } = {},
      ) => {
        suspendedAt.set(runId, suspended);
        h.sqlite
          .prepare(
            'INSERT OR IGNORE INTO mastra_workflow_snapshot VALUES (?, ?, ?)',
          )
          .run(workflowId, runId, '{"status":"suspended"}');
        const { invocationId } = await journal.registerWorkflow(
          { ...h.address, runId },
          deadlineAt,
          PRINCIPAL,
        );
        return invocationId;
      },
      dispatch: async (
        journal: RemoteStepJournal,
        invocationId: string,
        dispatchEpoch = 1,
      ) => {
        const consumed = await journal.consumePermit(
          await journal.issuePermit(invocationId, 500, { dispatchEpoch }),
        );
        if (consumed.kind !== 'accepted') throw new Error('permit was not won');
        return consumed.rawPermit;
      },
      /** Replaces a run's snapshot, or removes it. */
      setRun: (runId: string, snapshot: unknown) => {
        if (snapshot === undefined)
          h.sqlite
            .prepare('DELETE FROM mastra_workflow_snapshot WHERE run_id = ?')
            .run(runId);
        else
          h.sqlite
            .prepare(
              'UPDATE mastra_workflow_snapshot SET snapshot = ? WHERE run_id = ?',
            )
            .run(JSON.stringify(snapshot), runId);
      },
      /** Leaves the schema that journals without side tables created. */
      dropControlSchema: () =>
        h.sqlite.exec(`DROP TRIGGER IF EXISTS ${REMOTE_STEP_HELD_TRIGGER};
          DROP TABLE IF EXISTS ${REMOTE_STEP_EPOCH_TABLE};
          DROP TABLE IF EXISTS ${REMOTE_STEP_HOLD_TABLE}`),
      rows: () =>
        h.sqlite
          .prepare(`SELECT * FROM ${REMOTE_STEP_TABLE} ORDER BY invocation_id`)
          .all(),
    };
  }

  function lifecycleSnapshot(
    lifecycle: Record<string, unknown>,
    status = 'suspended',
  ) {
    return {
      status,
      requestContext: {
        'flowsafe.runLifecycle': { version: 1, revision: 2, ...lifecycle },
      },
    };
  }

  const refusal = (code: string, status = 409) => ({
    status,
    reason: { code },
  });

  it('adds the side tables to an existing journal without changing its rows', async () => {
    const h = await controlFixture();
    const journal = h.journal();
    await h.start(journal, 'pending');
    await journal.issuePermit(await h.start(journal, 'dispatched'), 500);
    await h.dispatch(journal, await h.start(journal, 'consumed'));
    for (const runId of ['retained', 'resuming', 'settled']) {
      const id = await h.start(journal, runId);
      await journal.recordResult(id, await h.dispatch(journal, id), '1', '{}');
      if (runId !== 'retained') await journal.claimWorkflowResume(id, 100);
    }
    h.sqlite.exec(`UPDATE ${REMOTE_STEP_TABLE}
      SET status = 'settled', settlement_outcome = 'applied', settled_at = 1000,
        write_revision = write_revision + 1, write_generation = write_generation + 1
      WHERE run_id = 'settled'`);
    await h.start(journal, 'failed');
    h.setRun('failed', { status: 'failed' });
    await journal.settleClosedRunInvocations(h.workflowId, 'failed');
    h.dropControlSchema();
    const before = h.rows();
    expect(before).toHaveLength(7);

    await h.journal().initialize();
    await h.journal().initialize();

    expect(h.rows()).toEqual(before);
    expect(
      h.sqlite.prepare('SELECT version FROM flowsafe_remote_step_schema').get(),
    ).toMatchObject({ version: 5 });
    expect(
      await h.journal().readCloseBlockers(h.workflowId, 'consumed'),
    ).toMatchObject([{ dispatchEpoch: 1, externallyHeld: false }]);
  });

  it.each([
    `DROP TABLE ${REMOTE_STEP_EPOCH_TABLE}`,
    `DROP TABLE ${REMOTE_STEP_HOLD_TABLE}`,
    `DROP TABLE ${REMOTE_STEP_HELD_WORKFLOW_TABLE}`,
    `DROP TRIGGER ${REMOTE_STEP_HELD_TRIGGER}`,
    `DROP TRIGGER ${REMOTE_STEP_CUSTODY_TRIGGER}`,
  ])('restores the side schema after %s', async (statement) => {
    const h = await controlFixture();
    const schema = () =>
      h.sqlite
        .prepare('SELECT type, name, sql FROM sqlite_schema ORDER BY name')
        .all();
    await h.journal({ hostHeldClose: true }).initialize();
    const complete = schema();
    h.sqlite.exec(statement);

    await h.journal({ hostHeldClose: true }).initialize();

    expect(schema()).toEqual(complete);
  });

  it('refuses a side table with another definition', async () => {
    const h = await controlFixture();
    h.sqlite.exec(`DROP TABLE ${REMOTE_STEP_EPOCH_TABLE};
      CREATE TABLE ${REMOTE_STEP_EPOCH_TABLE} (invocation_id TEXT)`);
    await expect(h.journal().initialize()).rejects.toMatchObject({
      status: 503,
      message: 'remote step schema is unreadable',
    });
  });

  it('serves an upgraded database that no new journal has initialized', async () => {
    const h = await controlFixture();
    const upgraded = () => {
      h.dropControlSchema();
      return h.journal();
    };
    const id = await h.start(upgraded(), 'run-a');
    const permit = await upgraded().issuePermit(id, 500);
    const consumed = await upgraded().consumePermit(permit);
    if (consumed.kind !== 'accepted') throw new Error('permit was not won');
    expect(
      await upgraded().recordResult(id, consumed.rawPermit, '1', '{}'),
    ).toMatchObject({ kind: 'recorded' });
    expect(await upgraded().claimWorkflowResume(id, 100)).toEqual(
      expect.any(String),
    );
    expect(await upgraded().readCloseBlockers(h.workflowId, 'run-a')).toEqual(
      [],
    );

    await h.start(h.journal(), 'run-b', { deadlineAt: 2_000 });
    const single = await h.start(h.journal(), 'run-c', { deadlineAt: 2_001 });
    await h.start(h.journal(), 'run-d');
    h.setWorkflowNow(2_000);
    expect(
      await upgraded().settleExpiredInvocations({ limit: 5 }),
    ).toMatchObject({ settled: 1, awaitingHost: [] });
    h.setWorkflowNow(2_001);
    expect(await upgraded().settleExpiredInvocation(single)).toMatchObject({
      kind: 'settled',
    });
    h.setRun('run-d', { status: 'failed' });
    expect(
      await upgraded().settleClosedRunInvocations(h.workflowId, 'run-d', {
        closeNotices: true,
      }),
    ).toEqual({ settled: 1 });
    expect(
      await upgraded().readCloseNotice(h.workflowId, 'run-d'),
    ).toMatchObject({ invocations: [{ permitConsumed: false }] });
  });

  it('records an agent result on an upgraded database that no new journal has initialized', async () => {
    const h = await fixture();
    const invocation = await h.journal.register(ADDRESS, 10_000, PRINCIPAL);
    const consumed = await h.journal.consumePermit(
      await h.journal.issuePermit(invocation.invocationId, 1_000),
    );
    if (consumed.kind !== 'accepted') throw new Error('permit was not won');
    h.sqlite.exec(`DROP TRIGGER ${REMOTE_STEP_HELD_TRIGGER};
      DROP TABLE ${REMOTE_STEP_EPOCH_TABLE};
      DROP TABLE ${REMOTE_STEP_HOLD_TABLE}`);
    const recorded = await h
      .reopen()
      .recordResult(invocation.invocationId, consumed.rawPermit, '1', '{}');
    expect(recorded).toEqual({
      kind: 'recorded',
      resultJson: '1',
      resultDigest: expect.any(String),
    });
  });

  it('reads a database without a journal as having nothing to settle', async () => {
    const h = await controlFixture();
    h.dropControlSchema();
    h.sqlite.exec(`DROP TABLE ${REMOTE_STEP_TABLE}`);
    const journal = h.journal({ hostHeldClose: true });
    expect(await journal.readCloseBlockers(h.workflowId, 'run-a')).toEqual([]);
    expect(await journal.settleExpiredInvocations({ limit: 5 })).toMatchObject({
      settled: 0,
      awaitingHost: [],
    });
    const scoped = h.journal({ hostHeldClose: { workflowIds: ['listed'] } });
    expect(await scoped.holdsClose('listed')).toBe(true);
    expect(await scoped.holdsClose('another')).toBe(false);
  });

  it('advances a dispatch epoch only past a fence and within the host limit', async () => {
    const h = await controlFixture();
    const journal = h.journal({ maxDispatchEpochs: 3 });
    const id = await h.start(journal, 'run-a');
    const next = (dispatchEpoch: number, writer = journal) =>
      writer.issuePermit(id, 500, { dispatchEpoch });
    const fence = (dispatchEpoch: number, permitGeneration: number) =>
      journal.fenceDispatchEpoch({
        invocationId: id,
        dispatchEpoch,
        permitGeneration,
        fenceDigest: FENCE,
      });
    await h.dispatch(journal, id);
    await expect(next(2)).rejects.toMatchObject(
      refusal('REMOTE_STEP_EPOCH_UNFENCED'),
    );
    await expect(fence(2, 1)).rejects.toMatchObject(
      refusal('REMOTE_STEP_EPOCH_CHANGED'),
    );
    expect(await fence(1, 1)).toMatchObject({ kind: 'fenced' });
    expect(await fence(1, 1)).toMatchObject({ kind: 'replay' });
    await expect(
      journal.fenceDispatchEpoch({
        invocationId: id,
        dispatchEpoch: 1,
        permitGeneration: 1,
        fenceDigest: OTHER_DIGEST,
      }),
    ).rejects.toMatchObject(refusal('REMOTE_STEP_FENCE_CONFLICT'));
    await expect(journal.issuePermit(id, 500)).rejects.toMatchObject({
      status: 409,
      message: 'remote step dispatch is active',
    });
    await expect(next(2, h.journal())).rejects.toMatchObject(
      refusal('REMOTE_STEP_EPOCH_CAP'),
    );
    await expect(next(3)).rejects.toMatchObject(
      refusal('REMOTE_STEP_EPOCH_CHANGED'),
    );

    const issued = (await Promise.allSettled([next(2), next(2)])).flatMap(
      (result) => (result.status === 'fulfilled' ? [result.value] : []),
    );
    expect(new Set(issued.map(({ generation }) => generation))).toEqual(
      new Set([2]),
    );
    // A permit that expires unused is reissued within the same epoch.
    h.setWorkflowNow(1_600);
    await h.dispatch(journal, id, 2);
    await fence(2, 3);
    await h.dispatch(journal, id, 3);
    await fence(3, 4);
    await expect(next(4)).rejects.toMatchObject(
      refusal('REMOTE_STEP_EPOCH_CAP'),
    );
    expect(await journal.readDispatchEpochs(id)).toMatchObject({
      current: 3,
      permitGeneration: 4,
      fenced: [
        { dispatchEpoch: 1, permitGeneration: 1 },
        { dispatchEpoch: 2, permitGeneration: 3 },
        { dispatchEpoch: 3, permitGeneration: 4 },
      ],
    });
    expect(
      h.sqlite
        .prepare(
          `SELECT COUNT(DISTINCT permit_digest) AS digests FROM ${REMOTE_STEP_EPOCH_TABLE}`,
        )
        .get(),
    ).toMatchObject({ digests: 3 });
  });

  it('resumes from an earlier epoch result stored before the next dispatch starts', async () => {
    const h = await controlFixture();
    const journal = h.journal({ maxDispatchEpochs: 2 });
    const id = await h.start(journal, 'run-a');
    const first = await h.dispatch(journal, id);
    await journal.fenceDispatchEpoch({
      invocationId: id,
      dispatchEpoch: 1,
      permitGeneration: 1,
      fenceDigest: FENCE,
    });
    const second = await journal.issuePermit(id, 500, { dispatchEpoch: 2 });

    expect(await journal.recordResult(id, first, '1', '{}')).toMatchObject({
      kind: 'recorded',
      dispatchEpoch: 1,
    });
    expect(h.verifyWorkflowCompletion).toHaveBeenCalledWith(
      expect.objectContaining({ dispatchEpoch: 1, permitGeneration: 1 }),
    );
    expect(await journal.consumePermit(second)).toEqual({
      kind: 'already-consumed',
    });
    expect(await journal.recordResult(id, first, '1', '{}')).toMatchObject({
      kind: 'replay',
      dispatchEpoch: 1,
    });
    await expect(
      journal.recordResult(id, first, '2', '{}'),
    ).rejects.toMatchObject({
      status: 409,
      message: 'remote step result conflicts',
    });
    expect(await journal.readRetainedResult(id)).toMatchObject({
      resultJson: '1',
    });
    expect(await journal.claimWorkflowResume(id, 100)).toEqual(
      expect.any(String),
    );
  });

  it.each([
    { winner: 1, loser: 2 },
    { winner: 2, loser: 1 },
  ] as const)('keeps the epoch $winner result when both dispatches ran', async ({
    winner,
    loser,
  }) => {
    const h = await controlFixture();
    const journal = h.journal({ maxDispatchEpochs: 2 });
    const id = await h.start(journal, 'run-a');
    const first = await h.dispatch(journal, id);
    await journal.fenceDispatchEpoch({
      invocationId: id,
      dispatchEpoch: 1,
      permitGeneration: 1,
      fenceDigest: FENCE,
    });
    const permits = { 1: first, 2: await h.dispatch(journal, id, 2) };

    expect(
      await journal.recordResult(id, permits[winner], '1', '{}'),
    ).toMatchObject({ kind: 'recorded', dispatchEpoch: winner });
    expect(
      await journal.recordResult(id, permits[loser], '1', '{}'),
    ).toMatchObject({ kind: 'replay', dispatchEpoch: loser });
    await expect(
      journal.recordResult(id, permits[loser], '2', '{}'),
    ).rejects.toMatchObject({
      status: 409,
      message: 'remote step result conflicts',
    });
    expect(await journal.readRetainedResult(id)).toMatchObject({
      resultJson: '1',
    });
  });

  it('refuses dispatch and settlement of a held invocation', async () => {
    const h = await controlFixture();
    const journal = h.journal();
    const id = await h.start(journal, 'run-a', { deadlineAt: 2_000 });
    const permit = await journal.issuePermit(id, 500);
    const hold = {
      invocationId: id,
      permitGeneration: 1,
      holdDigest: DIGEST,
    };
    expect(await journal.holdInvocation(hold)).toMatchObject({ kind: 'held' });
    expect(await journal.holdInvocation(hold)).toMatchObject({
      kind: 'replay',
    });
    await expect(
      journal.holdInvocation({ ...hold, holdDigest: OTHER_DIGEST }),
    ).rejects.toMatchObject(refusal('REMOTE_STEP_HOLD_CONFLICT'));
    const held = refusal('REMOTE_STEP_HELD');
    await expect(journal.issuePermit(id, 500)).rejects.toMatchObject(held);
    await expect(journal.consumePermit(permit)).rejects.toMatchObject(held);
    const stored = await journal.getWorkflow(id);
    expect(
      await journal.registerWorkflow(
        { ...h.address, runId: 'run-a' },
        1_500,
        PRINCIPAL,
      ),
    ).toEqual(stored);

    h.setWorkflowNow(2_000);
    await expect(journal.settleExpiredInvocation(id)).rejects.toMatchObject(
      held,
    );
    h.setRun('run-a', { status: 'failed' });
    expect(
      await journal.settleClosedRunInvocations(h.workflowId, 'run-a', {
        closeNotices: true,
      }),
    ).toEqual({ settled: 0 });
    expect(
      await journal.readCloseNotice(h.workflowId, 'run-a'),
    ).toBeUndefined();
    expect(await journal.getWorkflow(id)).toEqual(stored);
  });

  it('retains a result during a hold and resumes it only after finalize', async () => {
    const h = await controlFixture();
    const journal = h.journal();
    const id = await h.start(journal, 'run-a');
    const rawPermit = await h.dispatch(journal, id);
    await journal.holdInvocation({
      invocationId: id,
      permitGeneration: 1,
      holdDigest: DIGEST,
    });
    expect(await journal.recordResult(id, rawPermit, '1', '{}')).toMatchObject({
      kind: 'recorded',
    });
    await expect(journal.claimWorkflowResume(id, 100)).rejects.toMatchObject(
      refusal('REMOTE_STEP_HELD'),
    );
    await journal.resolveHold({
      invocationId: id,
      permitGeneration: 1,
      outcome: 'finalize',
      digest: DIGEST,
    });
    expect(await journal.claimWorkflowResume(id, 100)).toEqual(
      expect.any(String),
    );
  });

  it('refuses to discard a held result while its run can use it', async () => {
    const h = await controlFixture();
    const journal = h.journal();
    const id = await h.start(journal, 'run-a');
    const rawPermit = await h.dispatch(journal, id);
    const generation = { invocationId: id, permitGeneration: 1 };
    await journal.holdInvocation({ ...generation, holdDigest: DIGEST });
    expect(await journal.readHold(id, 1)).not.toHaveProperty('resultRecorded');
    await journal.recordResult(id, rawPermit, '1', '{}');

    for (const outcome of [
      'expire-no-effect',
      'expire-settled-effect',
      'cancel',
    ] as const)
      await expect(
        journal.resolveHold({ ...generation, outcome, digest: DIGEST }),
        outcome,
      ).rejects.toMatchObject(refusal('REMOTE_STEP_RESULT_RETAINED'));

    const hold = await journal.readHold(id, 1);
    expect(hold).toMatchObject({ resultRecorded: true });
    expect(hold?.resolution).toBeUndefined();
    expect(await journal.getWorkflow(id)).toMatchObject({
      status: 'result-retained',
    });
    expect(
      await journal.resolveHold({
        ...generation,
        outcome: 'finalize',
        digest: DIGEST,
      }),
    ).toMatchObject({ kind: 'resolved', hold: { resultRecorded: true } });
  });

  it('says that a settling outcome discarded a result its run could no longer use', async () => {
    const h = await controlFixture();
    const journal = h.journal();
    const id = await h.start(journal, 'run-a');
    const rawPermit = await h.dispatch(journal, id);
    const generation = { invocationId: id, permitGeneration: 1 };
    await journal.holdInvocation({ ...generation, holdDigest: DIGEST });
    await journal.recordResult(id, rawPermit, '1', '{}');
    h.setWorkflowNow(10_000);

    expect(
      await journal.resolveHold({
        ...generation,
        outcome: 'expire-no-effect',
        digest: DIGEST,
      }),
    ).toMatchObject({
      kind: 'resolved',
      hold: {
        resolution: { outcome: 'expire-no-effect' },
        resultRecorded: true,
      },
    });
    expect(await journal.getWorkflow(id)).toMatchObject({ status: 'failed' });
  });

  it('keeps the hold of an earlier generation readable', async () => {
    const h = await controlFixture();
    const journal = h.journal({ maxDispatchEpochs: 2 });
    const id = await h.start(journal, 'run-a');
    await h.dispatch(journal, id);
    const generation = { invocationId: id, permitGeneration: 1 };
    await journal.holdInvocation({ ...generation, holdDigest: DIGEST });
    await journal.fenceDispatchEpoch({
      ...generation,
      dispatchEpoch: 1,
      fenceDigest: FENCE,
    });
    await expect(
      journal.issuePermit(id, 500, { dispatchEpoch: 2 }),
    ).rejects.toMatchObject(refusal('REMOTE_STEP_HELD'));
    await journal.resolveHold({
      ...generation,
      outcome: 'finalize',
      digest: OTHER_DIGEST,
    });
    await journal.issuePermit(id, 500, { dispatchEpoch: 2 });
    expect(await journal.readHold(id, 1)).toEqual({
      ...generation,
      holdDigest: DIGEST,
      heldAt: 1_000,
      resolution: {
        outcome: 'finalize',
        digest: OTHER_DIGEST,
        resolvedAt: 1_000,
      },
    });
    expect(await journal.readHold(id, 2)).toBeUndefined();
    await expect(
      journal.resolveHold({
        invocationId: id,
        permitGeneration: 2,
        outcome: 'cancel',
        digest: DIGEST,
      }),
    ).rejects.toMatchObject(refusal('REMOTE_STEP_HOLD_NOT_FOUND', 404));
  });

  const FINALIZE_UNAVAILABLE = 'REMOTE_STEP_FINALIZE_UNAVAILABLE';
  const CANCEL_EXPIRED = 'REMOTE_STEP_CANCEL_EXPIRED';
  const HOLD_CONFLICT = 'REMOTE_STEP_HOLD_CONFLICT';
  // The invocation deadline is 10_000 in every row.
  it.each([
    {
      run: 'open before the deadline',
      now: 9_999,
      snapshot: { status: 'suspended' },
      finalize: undefined,
      cancel: undefined,
      afterFinalize: { expire: HOLD_CONFLICT, cancel: HOLD_CONFLICT },
    },
    {
      run: 'open at the deadline',
      now: 10_000,
      snapshot: { status: 'suspended' },
      finalize: FINALIZE_UNAVAILABLE,
      cancel: CANCEL_EXPIRED,
    },
    {
      run: 'cancelling since before the deadline',
      now: 12_000,
      snapshot: lifecycleSnapshot({
        transitionIntent: { status: 'cancelled', requestedAt: 9_999 },
      }),
      finalize: FINALIZE_UNAVAILABLE,
      cancel: undefined,
    },
    {
      run: 'cancelling since the deadline',
      now: 12_000,
      snapshot: lifecycleSnapshot({
        transitionIntent: { status: 'cancelled', requestedAt: 10_000 },
      }),
      finalize: FINALIZE_UNAVAILABLE,
      cancel: CANCEL_EXPIRED,
    },
    {
      run: 'timing out',
      now: 2_000,
      snapshot: lifecycleSnapshot({
        transitionIntent: { status: 'timed_out', requestedAt: 1_500 },
      }),
      finalize: FINALIZE_UNAVAILABLE,
      cancel: CANCEL_EXPIRED,
    },
    {
      run: 'cancelled before the deadline',
      now: 12_000,
      snapshot: lifecycleSnapshot(
        { terminal: { status: 'cancelled', transitionedAt: 9_999 } },
        'cancelled',
      ),
      finalize: FINALIZE_UNAVAILABLE,
      cancel: undefined,
    },
    {
      run: 'cancelled at the deadline',
      now: 12_000,
      snapshot: lifecycleSnapshot(
        { terminal: { status: 'cancelled', transitionedAt: 10_000 } },
        'cancelled',
      ),
      finalize: FINALIZE_UNAVAILABLE,
      cancel: CANCEL_EXPIRED,
    },
    {
      run: 'timed out',
      now: 2_000,
      snapshot: lifecycleSnapshot(
        { terminal: { status: 'timed_out', transitionedAt: 1_500 } },
        'timed_out',
      ),
      finalize: FINALIZE_UNAVAILABLE,
      cancel: CANCEL_EXPIRED,
    },
    {
      run: 'failed, before the deadline',
      now: 9_999,
      snapshot: { status: 'failed' },
      finalize: FINALIZE_UNAVAILABLE,
      cancel: undefined,
    },
    {
      run: 'failed, at the deadline',
      now: 10_000,
      snapshot: { status: 'failed' },
      finalize: FINALIZE_UNAVAILABLE,
      cancel: CANCEL_EXPIRED,
    },
    {
      run: 'absent, before the deadline',
      now: 9_999,
      snapshot: undefined,
      finalize: FINALIZE_UNAVAILABLE,
      cancel: undefined,
    },
    {
      run: 'absent, at the deadline',
      now: 10_000,
      snapshot: undefined,
      finalize: FINALIZE_UNAVAILABLE,
      cancel: CANCEL_EXPIRED,
    },
  ])('applies the hold resolution rules to a run that is $run', async ({
    now,
    snapshot,
    finalize,
    cancel,
    afterFinalize = { expire: undefined, cancel },
  }) => {
    const settled = {
      finalize: { status: 'dispatched' },
      'expire-no-effect': {
        status: 'failed',
        settlementOutcome: 'deadline-expired',
      },
      'expire-settled-effect': {
        status: 'failed',
        settlementOutcome: 'deadline-expired',
      },
      cancel: { status: 'failed', settlementOutcome: 'terminal-not-success' },
    };
    const cases: [RemoteStepHoldOutcome, boolean, string | undefined][] = [
      ['finalize', false, finalize],
      ['expire-no-effect', false, undefined],
      ['expire-settled-effect', false, undefined],
      ['cancel', false, cancel],
      ['expire-no-effect', true, afterFinalize.expire],
      ['expire-settled-effect', true, afterFinalize.expire],
      ['cancel', true, afterFinalize.cancel],
    ];
    for (const [outcome, finalized, code] of cases) {
      const h = await controlFixture();
      const journal = h.journal({ hostHeldClose: true });
      const id = await h.start(journal, 'run-a');
      await h.dispatch(journal, id);
      const generation = { invocationId: id, permitGeneration: 1 };
      await journal.holdInvocation({ ...generation, holdDigest: DIGEST });
      const finalizeHold = () =>
        journal.resolveHold({
          ...generation,
          outcome: 'finalize',
          digest: DIGEST,
        });
      if (finalized) await finalizeHold();
      h.setRun('run-a', snapshot);
      h.setWorkflowNow(now);
      const resolution = { ...generation, outcome, digest: OTHER_DIGEST };
      const label = `${finalized ? 'finalize, then ' : ''}${outcome}`;
      if (code) {
        await expect(
          journal.resolveHold(resolution),
          label,
        ).rejects.toMatchObject(refusal(code));
        expect(await journal.getWorkflow(id), label).toMatchObject({
          status: 'dispatched',
        });
        continue;
      }
      expect(await journal.resolveHold(resolution), label).toMatchObject({
        kind: 'resolved',
        hold: {
          resolution: { outcome, digest: OTHER_DIGEST, resolvedAt: now },
        },
      });
      expect(await journal.getWorkflow(id), label).toMatchObject(
        settled[outcome],
      );
      expect(await journal.resolveHold(resolution), label).toMatchObject({
        kind: 'replay',
      });
      await expect(
        journal.resolveHold({ ...resolution, digest: FENCE }),
        label,
      ).rejects.toMatchObject({ status: 409 });
      if (finalized)
        await expect(finalizeHold(), label).rejects.toMatchObject(
          refusal('REMOTE_STEP_HOLD_CONFLICT'),
        );
    }
  });

  it('stores a close settlement for every listed invocation or for none', async () => {
    const h = await controlFixture();
    const journal = h.journal({ hostHeldClose: true });
    const ids = [
      await h.start(journal, 'run-a'),
      await h.start(journal, 'run-b'),
    ];
    for (const id of ids) await h.dispatch(journal, id);
    const settlement = {
      digest: DIGEST,
      invocations: ids.map((invocationId) => ({
        invocationId,
        permitGeneration: 1,
        outcome: 'cancel' as const,
      })),
    };
    const [first, second] = ids as [string, string];
    await journal.holdInvocation({
      invocationId: second,
      permitGeneration: 1,
      holdDigest: FENCE,
    });
    await expect(
      journal.recordCloseSettlement(settlement),
    ).rejects.toMatchObject(refusal('REMOTE_STEP_HELD'));
    expect(await journal.readCloseSettlement(first, 1)).toBeUndefined();
    await journal.resolveHold({
      invocationId: second,
      permitGeneration: 1,
      outcome: 'finalize',
      digest: FENCE,
    });
    await expect(
      journal.recordCloseSettlement({
        digest: DIGEST,
        invocations: settlement.invocations.map((invocation, index) => ({
          ...invocation,
          permitGeneration: index + 1,
        })),
      }),
    ).rejects.toMatchObject(refusal('RUN_CLOSE_SETTLEMENT_MISMATCH'));
    expect(await journal.readCloseSettlement(first, 1)).toBeUndefined();

    await journal.recordCloseSettlement(settlement);
    await journal.recordCloseSettlement(settlement);
    for (const id of ids)
      expect(await journal.readCloseSettlement(id, 1)).toEqual({
        outcome: 'cancel',
        digest: DIGEST,
      });
    await expect(
      journal.recordCloseSettlement({ ...settlement, digest: OTHER_DIGEST }),
    ).rejects.toMatchObject(refusal('RUN_CLOSE_SETTLEMENT_CONFLICT'));
    await expect(
      journal.holdInvocation({
        invocationId: first,
        permitGeneration: 1,
        holdDigest: FENCE,
      }),
    ).rejects.toMatchObject(refusal('REMOTE_STEP_HOLD_CONFLICT'));
  });

  it('refuses a second hold resolution that contradicts a recorded close', async () => {
    const h = await controlFixture();
    const journal = h.journal({ hostHeldClose: true });
    const id = await h.start(journal, 'run-a');
    await h.dispatch(journal, id);
    const generation = { invocationId: id, permitGeneration: 1 };
    await journal.holdInvocation({ ...generation, holdDigest: DIGEST });
    await journal.resolveHold({
      ...generation,
      outcome: 'finalize',
      digest: DIGEST,
    });
    await journal.recordCloseSettlement({
      digest: DIGEST,
      invocations: [{ ...generation, outcome: 'cancel' }],
    });
    h.setWorkflowNow(10_000);

    await expect(
      journal.resolveHold({
        ...generation,
        outcome: 'expire-no-effect',
        digest: OTHER_DIGEST,
      }),
    ).rejects.toMatchObject(refusal('REMOTE_STEP_HOLD_CONFLICT'));
    expect(await journal.readHold(id, 1)).toMatchObject({
      resolution: { outcome: 'finalize' },
    });
  });

  it('refuses a close settlement that contradicts a resolved hold', async () => {
    const h = await controlFixture();
    const journal = h.journal({ hostHeldClose: true });
    const id = await h.start(journal, 'run-a');
    await h.dispatch(journal, id);
    const generation = { invocationId: id, permitGeneration: 1 };
    await journal.holdInvocation({ ...generation, holdDigest: DIGEST });
    await journal.resolveHold({
      ...generation,
      outcome: 'expire-no-effect',
      digest: DIGEST,
    });

    await expect(
      journal.recordCloseSettlement({
        digest: OTHER_DIGEST,
        invocations: [{ ...generation, outcome: 'cancel' }],
      }),
    ).rejects.toMatchObject(refusal('RUN_CLOSE_SETTLEMENT_MISMATCH'));
    expect(await journal.readCloseSettlement(id, 1)).toBeUndefined();
  });

  it('settles by the recorded close outcome when the expiry sweep comes before the run ends', async () => {
    const h = await controlFixture();
    const journal = h.journal({ hostHeldClose: true });
    const id = await h.start(journal, 'run-a', { deadlineAt: 2_000 });
    await h.dispatch(journal, id);
    await journal.recordCloseSettlement({
      digest: DIGEST,
      invocations: [
        { invocationId: id, permitGeneration: 1, outcome: 'cancel' },
      ],
    });
    h.setWorkflowNow(5_000);

    expect(
      await journal.settleExpiredInvocations({ limit: 1, closeNotices: true }),
    ).toMatchObject({ settled: 1 });
    expect(await journal.getWorkflow(id)).toMatchObject({
      status: 'failed',
      settlementOutcome: 'terminal-not-success',
    });
  });

  it('settles a host-settled close by its recorded outcome after the deadline', async () => {
    const h = await controlFixture();
    const journal = h.journal({ hostHeldClose: true });
    const id = await h.start(journal, 'run-a', { deadlineAt: 2_000 });
    await h.dispatch(journal, id);
    await journal.recordCloseSettlement({
      digest: DIGEST,
      invocations: [
        { invocationId: id, permitGeneration: 1, outcome: 'cancel' },
      ],
    });
    h.setRun(
      'run-a',
      lifecycleSnapshot(
        {
          terminal: {
            status: 'cancelled',
            transitionedAt: 1_500,
            cleanupCompletedAt: 1_600,
          },
        },
        'cancelled',
      ),
    );
    h.setWorkflowNow(5_000);
    expect(
      await journal.settleClosedRunInvocations(h.workflowId, 'run-a', {
        closeNotices: true,
      }),
    ).toEqual({ settled: 1 });
    expect(await journal.readCloseNotice(h.workflowId, 'run-a')).toMatchObject({
      closeSettlementDigest: DIGEST,
      invocations: [
        { invocationId: id, settlementOutcome: 'terminal-not-success' },
      ],
    });
  });

  it.each([
    { hostHeldClose: true, held: true },
    { hostHeldClose: { workflowIds: [ADDRESS.workflowId] }, held: true },
    { hostHeldClose: { workflowIds: ['another'] }, held: false },
    { hostHeldClose: false, held: false },
  ])('settles expired and closed neighbors with host-held close $hostHeldClose', async ({
    hostHeldClose,
    held,
  }) => {
    const h = await controlFixture();
    const journal = h.journal({ hostHeldClose, maxDispatchEpochs: 2 });
    const consumed: string[] = [];
    const neighbors: string[] = [];
    for (const runId of ['run-expired', 'run-closed']) {
      const deadlineAt = runId === 'run-expired' ? 2_000 : 10_000;
      const id = await h.start(journal, runId, { deadlineAt });
      await h.dispatch(journal, id);
      const reissued = await h.start(journal, runId, {
        deadlineAt,
        suspended: 600,
      });
      await h.dispatch(journal, reissued);
      await journal.fenceDispatchEpoch({
        invocationId: reissued,
        dispatchEpoch: 1,
        permitGeneration: 1,
        fenceDigest: FENCE,
      });
      await journal.issuePermit(reissued, 500, { dispatchEpoch: 2 });
      consumed.push(id, reissued);
      neighbors.push(
        await h.start(journal, runId, { deadlineAt, suspended: 700 }),
      );
    }
    h.setRun('run-closed', { status: 'failed' });
    h.setWorkflowNow(2_000);
    await journal.settleClosedRunInvocations(h.workflowId, 'run-closed', {
      closeNotices: true,
    });
    await journal.settleExpiredInvocations({ limit: 10, closeNotices: true });

    for (const id of neighbors)
      expect(await journal.getWorkflow(id)).toMatchObject({ status: 'failed' });
    for (const id of consumed)
      expect(await journal.getWorkflow(id)).toMatchObject({
        status: held ? 'dispatched' : 'failed',
      });
    const noticed: { invocationId: string; permitConsumed: boolean }[] = [];
    for (const runId of ['run-expired', 'run-closed'])
      noticed.push(
        ...((await journal.readCloseNotice(h.workflowId, runId))?.invocations ??
          []),
      );
    expect(
      new Map(
        noticed.map(({ invocationId, permitConsumed }) => [
          invocationId,
          permitConsumed,
        ]),
      ),
    ).toEqual(
      new Map([
        ...neighbors.map((id) => [id, false] as const),
        ...(held ? [] : consumed).map((id) => [id, true] as const),
      ]),
    );
    if (held)
      await expect(
        journal.settleExpiredInvocation(consumed[0] as string),
      ).rejects.toMatchObject(refusal('REMOTE_STEP_HELD'));
  });

  it('reports every invocation that only the host can settle', async () => {
    const h = await controlFixture();
    const journal = h.journal({ hostHeldClose: true });
    const ids: Record<string, string> = {};
    for (const runId of [
      'due',
      'cancel-stored',
      'expiry-stored',
      'closing',
      'held',
      'failed',
      'absent',
      'live',
    ]) {
      const id = await h.start(journal, runId, {
        deadlineAt: ['failed', 'absent', 'live'].includes(runId)
          ? 10_000
          : 2_000,
      });
      await h.dispatch(journal, id);
      ids[runId] = id;
    }
    await journal.holdInvocation({
      invocationId: ids.held as string,
      permitGeneration: 1,
      holdDigest: DIGEST,
    });
    h.setRun('failed', { status: 'failed' });
    h.setRun('absent', undefined);
    for (const [runId, status] of [
      ['cancel-stored', 'cancelled'],
      ['expiry-stored', 'timed_out'],
    ] as const)
      h.setRun(
        runId,
        lifecycleSnapshot({
          transitionIntent: { status, requestedAt: 1_500 },
        }),
      );
    h.setRun(
      'closing',
      lifecycleSnapshot({
        version: 2,
        transitionIntent: {
          status: 'cancelled',
          requestedAt: 1_500,
          closeHold: { heldAt: 1_500, invocations: [] },
        },
      }),
    );
    h.setWorkflowNow(2_000);
    const waiting = ['absent', 'due', 'failed'];
    // Starting at each waiting row makes the random start cover all of them.
    const start = vi.spyOn(crypto, 'randomUUID');
    try {
      const reported = new Set<string>();
      for (const runId of waiting) {
        start.mockReturnValueOnce(
          ids[runId] as ReturnType<typeof crypto.randomUUID>,
        );
        const { awaitingHost } = await journal.settleExpiredInvocations({
          limit: 2,
        });
        expect(awaitingHost).toHaveLength(2);
        expect(awaitingHost[0]).toMatchObject({
          invocationId: ids[runId],
          workflowId: h.workflowId,
          runId,
          permitGeneration: 1,
          dispatchEpoch: 1,
          externallyHeld: false,
        });
        for (const entry of awaitingHost) reported.add(entry.runId);
      }
      expect([...reported].sort()).toEqual(waiting);
    } finally {
      start.mockRestore();
    }
    const all = await journal.settleExpiredInvocations({ limit: 10 });
    expect(all.awaitingHost.map(({ runId }) => runId).sort()).toEqual(waiting);
  });

  it.each([
    ['without a host', undefined],
    ['with close notices', { notifyClosed: async () => undefined }],
  ])('reports what the host must settle although another row never settles, %s', async (_label, host) => {
    const h = await controlFixture();
    const journal = h.journal({ hostHeldClose: true });
    await h.start(journal, 'stuck', { deadlineAt: 2_000 });
    const due = await h.start(journal, 'due', { deadlineAt: 2_000 });
    await h.dispatch(journal, due);
    h.setWorkflowNow(2_000);
    const failure = new UnknownWorkflowError(h.workflowId);
    vi.spyOn(h.runtime, 'authoritativeStatus').mockRejectedValue(failure);
    const onAwaitingHost = vi.fn();

    await expect(
      createRemoteStepExpirySweep({ journal, host, onAwaitingHost })(),
    ).rejects.toBe(failure);

    expect(onAwaitingHost).toHaveBeenCalledExactlyOnceWith([
      expect.objectContaining({ invocationId: due, runId: 'due' }),
    ]);
  });

  it('reports an invocation whose run an older writer cancelled', async () => {
    const h = await controlFixture();
    const journal = h.journal({ hostHeldClose: true });
    const id = await h.start(journal, 'run-a');
    await h.dispatch(journal, id);
    h.setRun(
      'run-a',
      lifecycleSnapshot(
        {
          terminal: {
            status: 'cancelled',
            transitionedAt: 1_500,
            cleanupCompletedAt: 1_600,
          },
        },
        'cancelled',
      ),
    );
    expect(() => expireAsOlderWriter(h.sqlite, id)).toThrow(
      'remote step invocation awaits host settlement',
    );
    expect(
      (await journal.settleExpiredInvocations({ limit: 1 })).awaitingHost,
    ).toMatchObject([{ invocationId: id, runId: 'run-a' }]);
  });

  /** The settling write of a journal that does not read the side tables. */
  function expireAsOlderWriter(
    sqlite: ReturnType<typeof openSqlite>,
    invocationId: string,
  ) {
    sqlite
      .prepare(`UPDATE ${REMOTE_STEP_TABLE}
        SET status = 'failed', settlement_outcome = 'deadline-expired', settled_at = ?1,
            write_revision = write_revision + 1, write_generation = write_generation + 1
        WHERE invocation_id = ?2 AND status IN ('pending', 'dispatched')
          AND result_json IS NULL AND operation_state IS NULL
        RETURNING *`)
      .all(20_000, invocationId);
  }

  it('aborts an older writer that would settle a held invocation', async () => {
    const h = await controlFixture();
    const journal = h.journal();
    const id = await h.start(journal, 'run-a');
    await journal.issuePermit(id, 500);
    await journal.holdInvocation({
      invocationId: id,
      permitGeneration: 1,
      holdDigest: DIGEST,
    });
    expect(() => expireAsOlderWriter(h.sqlite, id)).toThrow(
      'remote step invocation is held',
    );
    expect(await journal.getWorkflow(id)).toMatchObject({
      status: 'dispatched',
    });
  });

  it('keeps host-held close on a database that has the custody trigger', async () => {
    const h = await controlFixture();
    await h.journal({ hostHeldClose: true }).initialize();
    const journal = h.journal();
    expect(journal.hostHeldClose).toBe(false);
    const id = await h.start(journal, 'run-a');
    expect(journal.hostHeldClose).toBe(true);
    const rawPermit = await h.dispatch(journal, id);
    h.setRun(
      'run-a',
      lifecycleSnapshot({
        transitionIntent: { status: 'cancelled', requestedAt: 1_500 },
      }),
    );
    await expect(
      h.journal().recordResult(id, rawPermit, '1', '{}'),
    ).rejects.toMatchObject(refusal('REMOTE_STEP_RUN_CLOSING'));

    h.sqlite.exec(`DROP TRIGGER ${REMOTE_STEP_CUSTODY_TRIGGER}`);
    await journal.initialize();
    expect(journal.hostHeldClose).toBe(false);
  });

  it.each([
    ['no ids', []],
    ['an id that is not path safe', ['listed', 'not/safe']],
    ['the stored form of every workflow', ['*']],
    ['a repeated id', ['listed', 'listed']],
    ['no list', undefined],
  ])('refuses a host-held close scope with %s', async (_label, workflowIds) => {
    const h = await controlFixture();
    expect(() =>
      h.journal({
        hostHeldClose: { workflowIds: workflowIds as readonly string[] },
      }),
    ).toThrow('host-held close workflow ids are malformed');
  });

  it('applies the union of the stored scopes in every journal', async () => {
    const h = await controlFixture();
    const held = async (journal: RemoteStepJournal) => {
      const ids: string[] = [];
      for (const id of ['first', 'second', 'third'])
        if (await journal.holdsClose(id)) ids.push(id);
      return ids;
    };
    const first = h.journal({ hostHeldClose: { workflowIds: ['first'] } });
    expect(await held(first)).toEqual(['first']);
    const second = h.journal({ hostHeldClose: { workflowIds: ['second'] } });
    await second.initialize();

    for (const journal of [first, second, h.journal()])
      expect(await held(journal)).toEqual(['first', 'second']);

    await h.journal({ hostHeldClose: true }).initialize();
    await h.journal({ hostHeldClose: { workflowIds: ['first'] } }).initialize();
    expect(await held(first)).toEqual(['first', 'second', 'third']);
  });

  it('limits custody to the workflows in the scope and keeps holds for all', async () => {
    const h = await controlFixture();
    await h
      .journal({ hostHeldClose: { workflowIds: ['another'] } })
      .initialize();
    const journal = h.journal();
    const id = await h.start(journal, 'run-a');
    const rawPermit = await h.dispatch(journal, id);
    const generation = { invocationId: id, permitGeneration: 1 };
    const blockers = () => journal.readCloseBlockers(h.workflowId, 'run-a');

    expect(await blockers()).toEqual([]);
    await journal.holdInvocation({ ...generation, holdDigest: DIGEST });
    expect(await blockers()).toMatchObject([
      { invocationId: id, externallyHeld: true },
    ]);
    await journal.resolveHold({
      ...generation,
      outcome: 'finalize',
      digest: DIGEST,
    });

    h.setRun(
      'run-a',
      lifecycleSnapshot({
        transitionIntent: { status: 'cancelled', requestedAt: 1_500 },
      }),
    );
    expect(await journal.recordResult(id, rawPermit, '1', '{}')).toMatchObject({
      kind: 'recorded',
    });
  });

  it('refuses a custody trigger without its scope table', async () => {
    const h = await controlFixture();
    await h.journal({ hostHeldClose: true }).initialize();
    h.sqlite.exec(`DROP TABLE ${REMOTE_STEP_HELD_WORKFLOW_TABLE}`);
    await expect(h.journal().initialize()).rejects.toMatchObject({
      status: 503,
      message: 'remote step schema is unreadable',
    });
  });

  it('settles without the host once the trigger and its scope are dropped', async () => {
    const h = await controlFixture();
    const id = await h.start(h.journal({ hostHeldClose: true }), 'run-a', {
      deadlineAt: 2_000,
    });
    h.sqlite.exec(`DROP TRIGGER ${REMOTE_STEP_CUSTODY_TRIGGER}`);
    const journal = h.journal();
    await h.dispatch(journal, id);
    h.sqlite.exec(`DROP TABLE ${REMOTE_STEP_HELD_WORKFLOW_TABLE}`);
    h.setWorkflowNow(2_000);

    expect(await journal.settleExpiredInvocations({ limit: 1 })).toMatchObject({
      settled: 1,
      awaitingHost: [],
    });
  });

  it('settles an expired invocation behind more held ones than a sweep reads', async () => {
    const h = await controlFixture();
    const journal = h.journal();
    // A sweep with limit 1 reads at most ten candidates.
    for (let index = 0; index < 11; index += 1) {
      const id = await h.start(journal, `held-${index}`, { deadlineAt: 2_000 });
      await journal.issuePermit(id, 500);
      await journal.holdInvocation({
        invocationId: id,
        permitGeneration: 1,
        holdDigest: DIGEST,
      });
    }
    const later = await h.start(journal, 'later', { deadlineAt: 2_001 });
    h.setWorkflowNow(2_001);
    expect(await journal.settleExpiredInvocations({ limit: 1 })).toMatchObject({
      settled: 1,
    });
    expect(await journal.getWorkflow(later)).toMatchObject({
      status: 'failed',
    });
  });
});
