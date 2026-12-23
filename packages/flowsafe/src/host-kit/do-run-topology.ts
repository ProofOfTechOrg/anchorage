// SPDX-License-Identifier: Apache-2.0
// The DO-stub run topology every DO-routing host repeated verbatim: one
// Durable Object instance per (workflowId, runId), addressed by idFromName,
// with run reads and lifecycle mutations travelling as HTTP through the stub
// and read back via doSummary. Hosts pass their `env.RUNNER` binding directly;
// the namespace/stub types are structural subsets so this module (like the rest
// of host-kit) never imports @cloudflare/workers-types.

import type {
  ApprovalDecision,
  ApprovalRecord,
  ExecutionPrincipal,
  ExecutionPrincipalKind,
} from '../approval-api/index.js';
import {
  defaultResumeData,
  encodeExecutionPrincipal,
  expectedSuspensionFor,
} from '../approval-api/index.js';
import {
  ChildRunRefusedError,
  type ChildRunTopology,
  isChildRunRefusalCode,
} from '../do-runner/child-runs.js';
import { codedReason } from '../do-runner/do-status-error.js';
import {
  deploymentIdentityHeaders,
  EXECUTION_PRINCIPAL_HEADER,
  InvalidRunRequestError,
  type PauseRunOptions,
  type RunLifecycleCas,
  type RunSummary,
  stampMutationEpoch,
} from '../do-runner/index.js';
import { isPathSafeId } from '../do-runner/path-safe-id.js';
import type {
  EarlyQuestionAnswer,
  QuestionRecord,
} from '../do-runner/questions.js';
import type {
  RemoteCloseSettlement,
  RemoteCloseSettlementResult,
} from '../do-runner/remote-step-control.js';
import type { WorkflowRemoteStepResumeResult } from '../do-runner/remote-step-journal.js';
import {
  encodeRunRequester,
  RUN_REQUESTER_HEADER,
} from '../do-runner/run-requester.js';
import type { PersistedStartResult } from '../do-runner/start-idempotency.js';
import { captureReservation } from '../do-runner/start-reservation-contract.js';
import {
  type DoResponseLike,
  doPersistedStart,
  doRemoteStepCloseSettlement,
  doStartLiveness,
  doStartPrincipal,
  doSummary,
  doWorkflowRemoteStepResume,
  objectAnswerError,
  type StartPrincipalReceipt,
} from './do-response.js';
import { RunRouteError } from './run-route-error.js';
import type { RunRouterOptions, RunStartInput } from './run-router.js';

/** The subset of a DurableObjectStub the topology uses. */
export interface RunnerStubLike {
  fetch(
    url: string,
    init?: {
      method?: string;
      headers?: Record<string, string>;
      body?: string;
      signal?: AbortSignal;
    },
  ): Promise<DoResponseLike>;
}

/** The subset of a DurableObjectNamespace the topology uses. */
export interface RunnerNamespaceLike<Id = unknown> {
  idFromName(name: string): Id;
  get(id: Id): RunnerStubLike;
}

export interface DoRunTopology {
  persistedStart(
    workflowId: string,
    runId: string,
  ): Promise<PersistedStartResult<RunSummary> | undefined>;
  /** createRunRouter's `start` thunk. */
  start(input: DoRunStartInput): Promise<RunSummary>;
  /** createRunRouter's `status` thunk (a DO 404 reads as undefined). */
  status(workflowId: string, runId: string): Promise<RunSummary | undefined>;
  /** Waits behind start/recovery before declaring a dispatch absent. */
  dispatchStatus(
    workflowId: string,
    runId: string,
  ): Promise<RunSummary | undefined>;
  startLiveness(workflowId: string, runId: string): Promise<boolean>;
  /** createRunRouter's `resume` thunk. */
  resume(
    workflowId: string,
    runId: string,
    body: unknown,
    requestedBy: string,
    requestedByKind: ExecutionPrincipalKind,
  ): Promise<RunSummary>;
  /**
   * ApprovalServiceOptions.resumeRun base: resume a DECIDED approval's run
   * through its DO stub with the standard resumeData contract and the
   * record's `expectedSuspensionFor(record)`, so a step that moved to another
   * suspension refuses it with SuspensionChangedError. Hand this to
   * buildHostApprovalService, which wraps it in the SoD-guarded re-queue.
   */
  resumeRecord(
    record: ApprovalRecord,
    decision: ApprovalDecision,
  ): Promise<RunSummary>;
}

/** Additive run-lifecycle operations returned by createDoRunTopology. */
export interface DoRunLifecycleTopology extends DoRunTopology {
  /** Reads the authenticated run object's stored start authority. */
  startPrincipal(
    workflowId: string,
    runId: string,
  ): Promise<StartPrincipalReceipt | undefined>;
  terminate(
    workflowId: string,
    runId: string,
    principal: ExecutionPrincipal,
    replayOnly?: boolean,
  ): Promise<RunSummary>;
  pause?(
    workflowId: string,
    runId: string,
    principal: ExecutionPrincipal,
    options: PauseRunOptions,
  ): Promise<RunSummary>;
  resumePaused?(
    workflowId: string,
    runId: string,
    principal: ExecutionPrincipal,
    options: { expectedGeneration: number },
  ): Promise<RunSummary>;
  timeOut(
    workflowId: string,
    runId: string,
    cas: RunLifecycleCas,
    principal: ExecutionPrincipal,
  ): Promise<RunSummary>;
}

export type DoRunStartInput = RunStartInput & {
  /** Prepared trigger paired with scheduleId for a one-shot schedule fire. */
  dispatchId?: string;
  /** Ordinary trusted starts may seed core workflow state. */
  initialState?: unknown;
};

export interface DoRunRemoteStepTopology extends DoRunLifecycleTopology {
  resumeWorkflowRemoteStep(
    workflowId: string,
    runId: string,
    invocationId: string,
    principal: ExecutionPrincipal,
    mutationEpoch?: number,
  ): Promise<WorkflowRemoteStepResumeResult>;
  /**
   * Settle a held close. `invocationId` is one of the settlement's
   * invocations and selects the stored principal.
   */
  settleWorkflowRemoteStepClose?(
    workflowId: string,
    runId: string,
    invocationId: string,
    settlement: RemoteCloseSettlement,
    principal: ExecutionPrincipal,
    mutationEpoch?: number,
  ): Promise<RemoteCloseSettlementResult>;
}

export function createDoRunTopology<Id>(
  namespace: RunnerNamespaceLike<Id>,
  deploymentIdentitySecret: string,
): DoRunRemoteStepTopology &
  Required<Pick<DoRunRemoteStepTopology, 'settleWorkflowRemoteStepClose'>> &
  ChildRunTopology &
  Required<Pick<ChildRunTopology, 'notifyChildSettled'>> &
  Required<Pick<DoRunLifecycleTopology, 'pause' | 'resumePaused'>> & {
    questions: Required<NonNullable<RunRouterOptions['questions']>>;
    authoritativeStatus(
      workflowId: string,
      runId: string,
    ): Promise<RunSummary | null>;
  } {
  // One DO per (workflowId, runId): the name join is unambiguous because
  // PATH_SAFE_ID_PATTERN excludes ':' from both ids.
  const stub = (workflowId: string, runId: string): RunnerStubLike =>
    namespace.get(namespace.idFromName(`${workflowId}:${runId}`));

  const resume = async (
    workflowId: string,
    runId: string,
    body: unknown,
    requestedBy: string,
    requestedByKind: ExecutionPrincipalKind,
  ): Promise<RunSummary> =>
    doSummary(
      await stub(workflowId, runId).fetch(
        `http://do/runs/${workflowId}/${runId}/resume`,
        {
          method: 'POST',
          headers: deploymentIdentityHeaders(deploymentIdentitySecret, {
            'content-type': 'application/json',
          }),
          body: JSON.stringify({
            ...(body && typeof body === 'object' ? body : {}),
            requestedBy,
            requestedByKind,
          }),
        },
      ),
    );

  const sendPauseAction = async (
    workflowId: string,
    runId: string,
    principal: ExecutionPrincipal,
    action: 'pause' | 'resume-paused',
    body: PauseRunOptions | { expectedGeneration: number },
  ): Promise<RunSummary> =>
    doSummary(
      await stub(workflowId, runId).fetch(
        `http://do/runs/${workflowId}/${runId}/${action}`,
        {
          method: 'POST',
          headers: deploymentIdentityHeaders(deploymentIdentitySecret, {
            'content-type': 'application/json',
            [EXECUTION_PRINCIPAL_HEADER]: encodeExecutionPrincipal(principal),
          }),
          body: JSON.stringify(body),
        },
      ),
    );

  return {
    questions: {
      list: async (workflowId, runId) => {
        const response = await stub(workflowId, runId).fetch(
          `http://do/runs/${workflowId}/${runId}/questions`,
          { headers: deploymentIdentityHeaders(deploymentIdentitySecret) },
        );
        if (!response.ok)
          throw await objectAnswerError('runs', response, 'run object');
        return (await response.json()) as QuestionRecord[];
      },
      get: async (workflowId, runId, questionId, suspension) => {
        const query = suspension
          ? `?${new URLSearchParams({
              stepKey: suspension.stepKey,
              suspendedAt: String(suspension.suspendedAt),
              resumeCount: String(suspension.resumeCount),
            })}`
          : '';
        const response = await stub(workflowId, runId).fetch(
          `http://do/runs/${workflowId}/${runId}/questions/${questionId}${query}`,
          { headers: deploymentIdentityHeaders(deploymentIdentitySecret) },
        );
        if (response.status === 404) return null;
        if (!response.ok)
          throw await objectAnswerError('runs', response, 'run object');
        return (await response.json()) as QuestionRecord;
      },
      answer: async (question, principal, body) => {
        const {
          workflowId,
          runId,
          questionId,
          stepKey,
          suspendedAt,
          resumeCount,
        } = question;
        const response = await stub(workflowId, runId).fetch(
          `http://do/runs/${workflowId}/${runId}/questions/${questionId}/answer`,
          {
            method: 'POST',
            headers: deploymentIdentityHeaders(deploymentIdentitySecret, {
              'content-type': 'application/json',
              [EXECUTION_PRINCIPAL_HEADER]: encodeExecutionPrincipal(principal),
            }),
            body: JSON.stringify({
              ...body,
              expected: { stepKey, suspendedAt, resumeCount },
            }),
          },
        );
        if (!response.ok)
          throw await objectAnswerError('runs', response, 'run object');
        return (await response.json()) as QuestionRecord;
      },
      answerEarly: async (
        { workflowId, runId, questionId },
        principal,
        body,
      ) => {
        const response = await stub(workflowId, runId).fetch(
          `http://do/runs/${workflowId}/${runId}/questions/${questionId}/answer`,
          {
            method: 'POST',
            headers: deploymentIdentityHeaders(deploymentIdentitySecret, {
              'content-type': 'application/json',
              [EXECUTION_PRINCIPAL_HEADER]: encodeExecutionPrincipal(principal),
            }),
            body: JSON.stringify({ ...body, early: true }),
          },
        );
        if (!response.ok)
          throw await objectAnswerError('runs', response, 'run object');
        return (await response.json()) as EarlyQuestionAnswer | QuestionRecord;
      },
    },
    resumeWorkflowRemoteStep: async (
      workflowId,
      runId,
      invocationId,
      principal,
      mutationEpoch,
    ) => {
      if (![workflowId, runId, invocationId].every(isPathSafeId))
        throw new RunRouteError(400, 'invalid remote step identity');
      const headers = new Headers({
        'content-type': 'application/json',
        [EXECUTION_PRINCIPAL_HEADER]: encodeExecutionPrincipal(principal),
      });
      stampMutationEpoch(headers, mutationEpoch);
      return doWorkflowRemoteStepResume(
        await stub(workflowId, runId).fetch(
          `http://do/runs/${workflowId}/${runId}/remote-step-resume`,
          {
            method: 'POST',
            headers: deploymentIdentityHeaders(
              deploymentIdentitySecret,
              headers,
            ),
            body: JSON.stringify({ invocationId }),
          },
        ),
        invocationId,
        runId,
      );
    },
    settleWorkflowRemoteStepClose: async (
      workflowId,
      runId,
      invocationId,
      { digest, invocations },
      principal,
      mutationEpoch,
    ) => {
      if (![workflowId, runId, invocationId].every(isPathSafeId))
        throw new RunRouteError(400, 'invalid remote step identity');
      const headers = new Headers({
        'content-type': 'application/json',
        [EXECUTION_PRINCIPAL_HEADER]: encodeExecutionPrincipal(principal),
      });
      stampMutationEpoch(headers, mutationEpoch);
      return doRemoteStepCloseSettlement(
        await stub(workflowId, runId).fetch(
          `http://do/runs/${workflowId}/${runId}/remote-step-close`,
          {
            method: 'POST',
            headers: deploymentIdentityHeaders(
              deploymentIdentitySecret,
              headers,
            ),
            body: JSON.stringify({ invocationId, digest, invocations }),
          },
        ),
        digest,
      );
    },
    startPrincipal: async (workflowId, runId) => {
      if (!isPathSafeId(workflowId) || !isPathSafeId(runId)) {
        throw new RunRouteError(400, 'invalid run identity');
      }
      const response = await stub(workflowId, runId).fetch(
        `http://do/runs/${workflowId}/${runId}/start-principal`,
        { headers: deploymentIdentityHeaders(deploymentIdentitySecret) },
      );
      if (response.status === 404) return undefined;
      return doStartPrincipal(response, { workflowId, runId });
    },
    start: async ({
      workflowId,
      runId,
      inputData,
      requestContext,
      initialState,
      principal,
      runRequester,
      mutationEpoch,
      scheduleId,
      dispatchId,
      deadlineMs,
      idempotencyKey,
      startReservation: suppliedReservation,
    }) => {
      const startReservation =
        suppliedReservation === undefined
          ? undefined
          : captureReservation(suppliedReservation, 'started');
      if (
        startReservation &&
        (startReservation.key !== idempotencyKey ||
          startReservation.runId !== runId ||
          startReservation.targetKind !== 'workflow' ||
          startReservation.targetId !== workflowId ||
          startReservation.threadId !== undefined ||
          startReservation.owner.kind !== principal.kind ||
          startReservation.owner.id !== principal.id)
      )
        throw new InvalidRunRequestError(
          'start reservation does not match the trusted start',
        );
      if ((scheduleId === undefined) !== (dispatchId === undefined)) {
        throw new Error(
          'scheduled run starts require both scheduleId and dispatchId',
        );
      }
      const headers = new Headers({
        'content-type': 'application/json',
        [EXECUTION_PRINCIPAL_HEADER]: encodeExecutionPrincipal(principal),
      });
      if (runRequester !== undefined && scheduleId === undefined)
        headers.set(RUN_REQUESTER_HEADER, encodeRunRequester(runRequester));
      stampMutationEpoch(headers, mutationEpoch);
      return doSummary(
        await stub(workflowId, runId).fetch('http://do/runs', {
          method: 'POST',
          headers: deploymentIdentityHeaders(deploymentIdentitySecret, headers),
          body: JSON.stringify({
            workflowId,
            runId,
            // The key travels on THIS channel and no other: the request
            // carries the deployment-identity header, which a tenant request
            // bearing one is refused for, so the DO can treat what arrives
            // here as the router's own reserved key.
            ...(idempotencyKey === undefined ? {} : { idempotencyKey }),
            ...(startReservation === undefined ? {} : { startReservation }),
            ...(scheduleId === undefined
              ? { inputData, initialState, deadlineMs, requestContext }
              : { scheduleId, dispatchId, deadlineMs }),
          }),
        }),
      );
    },
    startChild: async ({
      workflowId,
      runId,
      inputData,
      deadlineMs,
      requestContext,
    }) => {
      if (!isPathSafeId(workflowId) || !isPathSafeId(runId))
        throw new RunRouteError(400, 'invalid child run identity');
      const response = await stub(workflowId, runId).fetch(
        `http://do/runs/${workflowId}/${runId}/start-child`,
        {
          method: 'POST',
          headers: deploymentIdentityHeaders(deploymentIdentitySecret, {
            'content-type': 'application/json',
          }),
          body: JSON.stringify({ inputData, deadlineMs, requestContext }),
        },
      );
      if (!response.ok) {
        const error = await objectAnswerError(
          'run-object',
          response,
          'child run',
        );
        const code = codedReason(error.reason)?.code;
        if (response.status === 409 && isChildRunRefusalCode(code))
          throw new ChildRunRefusedError(code);
        throw error;
      }
      if (response.status !== 202)
        throw new RunRouteError(
          503,
          'child start admission is not acknowledged',
        );
    },
    resolveChildStart: async (workflowId, runId) => {
      if (!isPathSafeId(workflowId) || !isPathSafeId(runId))
        throw new RunRouteError(400, 'invalid child run identity');
      const response = await stub(workflowId, runId).fetch(
        `http://do/runs/${workflowId}/${runId}/resolve-child-start`,
        {
          method: 'POST',
          headers: deploymentIdentityHeaders(deploymentIdentitySecret),
        },
      );
      if (response.status !== 204)
        throw await objectAnswerError('run-object', response, 'child run');
    },
    cascadeTerminate: async (workflowId, runId, parent, signal) => {
      if (!isPathSafeId(workflowId) || !isPathSafeId(runId))
        throw new RunRouteError(400, 'invalid child run identity');
      const response = await stub(workflowId, runId).fetch(
        `http://do/runs/${workflowId}/${runId}/cascade-terminate`,
        {
          method: 'POST',
          headers: deploymentIdentityHeaders(deploymentIdentitySecret, {
            'content-type': 'application/json',
          }),
          body: JSON.stringify(parent),
          signal,
        },
      );
      if (!response.ok)
        throw await objectAnswerError('run-object', response, 'child run');
    },
    notifyChildSettled: async (workflowId, runId, signal) => {
      if (!isPathSafeId(workflowId) || !isPathSafeId(runId))
        throw new RunRouteError(400, 'invalid parent run identity');
      const response = await stub(workflowId, runId).fetch(
        `http://do/runs/${workflowId}/${runId}/child-settled`,
        {
          method: 'POST',
          headers: deploymentIdentityHeaders(deploymentIdentitySecret),
          signal,
        },
      );
      if (response.status === 404) return 'parent-missing';
      if (response.ok) return 'acknowledged';
      throw new RunRouteError(
        response.status,
        'child settlement notice failed',
      );
    },
    startLiveness: async (workflowId, runId) =>
      doStartLiveness(
        await stub(workflowId, runId).fetch(
          `http://do/runs/${workflowId}/${runId}/start-liveness`,
          { headers: deploymentIdentityHeaders(deploymentIdentitySecret) },
        ),
      ),
    // The DO answers 404 for a run it has never seen; the router turns the
    // undefined into its own 404 rather than leaking the DO's body.
    status: async (workflowId, runId) => {
      const response = await stub(workflowId, runId).fetch(
        `http://do/runs/${workflowId}/${runId}`,
        { headers: deploymentIdentityHeaders(deploymentIdentitySecret) },
      );
      if (response.status === 404) return undefined;
      return doSummary(response);
    },
    authoritativeStatus: async (workflowId, runId) => {
      if (!isPathSafeId(workflowId) || !isPathSafeId(runId)) {
        throw new RunRouteError(400, 'invalid run identity');
      }
      const response = await stub(workflowId, runId).fetch(
        `http://do/runs/${workflowId}/${runId}/authoritative-status`,
        { headers: deploymentIdentityHeaders(deploymentIdentitySecret) },
      );
      // An older runner returns 404 for this route, so only 204 proves absence.
      return response.status === 204 ? null : doSummary(response);
    },
    persistedStart: async (workflowId, runId) => {
      const response = await stub(workflowId, runId).fetch(
        `http://do/runs/${workflowId}/${runId}?replay=1`,
        { headers: deploymentIdentityHeaders(deploymentIdentitySecret) },
      );
      if (response.status === 404) return undefined;
      return doPersistedStart(response, { workflowId, runId });
    },
    dispatchStatus: async (workflowId, runId) => {
      const response = await stub(workflowId, runId).fetch(
        `http://do/runs/${workflowId}/${runId}/dispatch-status`,
        { headers: deploymentIdentityHeaders(deploymentIdentitySecret) },
      );
      if (response.status === 404) return undefined;
      return doSummary(response);
    },
    resume,
    pause: (workflowId, runId, principal, options) =>
      sendPauseAction(workflowId, runId, principal, 'pause', options),
    resumePaused: (workflowId, runId, principal, options) =>
      sendPauseAction(workflowId, runId, principal, 'resume-paused', options),
    terminate: async (workflowId, runId, principal, replayOnly = false) =>
      doSummary(
        await stub(workflowId, runId).fetch(
          `http://do/runs/${workflowId}/${runId}/${
            replayOnly ? 'terminate-replay' : 'terminate'
          }`,
          {
            method: 'POST',
            headers: deploymentIdentityHeaders(deploymentIdentitySecret, {
              [EXECUTION_PRINCIPAL_HEADER]: encodeExecutionPrincipal(principal),
            }),
          },
        ),
      ),
    timeOut: async (workflowId, runId, cas, principal) =>
      doSummary(
        await stub(workflowId, runId).fetch(
          `http://do/runs/${workflowId}/${runId}/deadline`,
          {
            method: 'POST',
            headers: deploymentIdentityHeaders(deploymentIdentitySecret, {
              'content-type': 'application/json',
              [EXECUTION_PRINCIPAL_HEADER]: encodeExecutionPrincipal(principal),
            }),
            body: JSON.stringify(cas),
          },
        ),
      ),
    resumeRecord: (record, decision) => {
      if (!record.decidedBy) {
        throw new Error(`approval '${record.id}' has no decision actor`);
      }
      return resume(
        record.workflowId,
        record.runId,
        {
          step: record.stepPath,
          resumeData: defaultResumeData(record, decision),
          ...expectedSuspensionFor(record),
        },
        record.decidedBy,
        'human',
      );
    },
  };
}
