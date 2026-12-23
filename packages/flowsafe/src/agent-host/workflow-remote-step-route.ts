// SPDX-License-Identifier: Apache-2.0

import { isOwnedBy, samePrincipal } from '../approval-api/principal.js';
import { doErrorResponse } from '../do-runner/do-error-response.js';
import { isPathSafeId } from '../do-runner/path-safe-id.js';
import type { RemoteStepHoldOutcome } from '../do-runner/remote-step-control.js';
import type { RemoteStepPermit } from '../do-runner/remote-step-journal.js';
import type {
  FlowsafeWorkerConfig,
  FlowsafeWorkerEnv,
} from '../host-kit/flowsafe-worker.js';
import { requireResourceAccess } from '../host-kit/resource-access.js';
import {
  RunRouteError,
  runRouteErrorBody,
} from '../host-kit/run-route-error.js';
import { readBoundedBody } from '../http-body.js';
import type {
  AgentThreadDispatchTopology,
  WorkflowRemoteStepControls,
  WorkflowRemoteStepDispatchReader,
} from './thread-topology.js';

export const WORKFLOW_REMOTE_STEP_ROUTE = '/_flowsafe/workflow-remote-step';

export type WorkflowDispatchPort = Pick<
  AgentThreadDispatchTopology,
  | 'registerWorkflowRemoteStep'
  | 'issueWorkflowRemoteStepDispatch'
  | 'consumeWorkflowRemoteStepDispatch'
  | 'recordWorkflowRemoteStepResult'
> &
  Partial<WorkflowRemoteStepControls>;

type Operation =
  | 'register'
  | 'ticket'
  | 'consume'
  | 'result'
  | 'resume'
  | 'fence'
  | 'epochs'
  | 'hold'
  | 'resolve-hold'
  | 'read-hold'
  | 'settle-close';

const fields: Record<Operation, readonly string[]> = {
  register: ['workflowId', 'runId', 'hostDeadlineAt'],
  ticket: ['invocationId', 'lifetimeMs'],
  consume: ['permit'],
  result: ['invocationId', 'rawPermit', 'resultJson', 'evidenceJson'],
  resume: ['invocationId'],
  fence: ['invocationId', 'dispatchEpoch', 'permitGeneration', 'fenceDigest'],
  epochs: ['invocationId'],
  hold: ['invocationId', 'permitGeneration', 'holdDigest'],
  'resolve-hold': ['invocationId', 'permitGeneration', 'outcome', 'digest'],
  'read-hold': ['invocationId', 'permitGeneration'],
  'settle-close': ['invocationId', 'digest', 'invocations'],
};

const optionalFields: Partial<Record<Operation, readonly string[]>> = {
  ticket: ['dispatchEpoch'],
};

const MAX_BODY_BYTES = 65_536;
/** The run object's own limit: the list grows with the run's invocations. */
const MAX_CLOSE_SETTLEMENT_BYTES = 1_048_576;

function json(value: unknown, status = 200): Response {
  return Response.json(value, {
    status,
    headers: { 'cache-control': 'no-store' },
  });
}

function exactBody(
  value: unknown,
  operation: Operation,
): Record<string, unknown> | undefined {
  if (value === null || typeof value !== 'object' || Array.isArray(value))
    return undefined;
  const body = value as Record<string, unknown>;
  const expected = fields[operation];
  const optional = optionalFields[operation] ?? [];
  return expected.every((key) => Object.hasOwn(body, key)) &&
    Object.keys(body).every(
      (key) => expected.includes(key) || optional.includes(key),
    )
    ? body
    : undefined;
}

function positiveInteger(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) > 0;
}

function unavailable(): RunRouteError {
  return new RunRouteError(503, 'remote steps are unavailable');
}

function permit(value: unknown): RemoteStepPermit | undefined {
  if (value === null || typeof value !== 'object' || Array.isArray(value))
    return undefined;
  const candidate = value as Record<string, unknown>;
  if (
    Object.keys(candidate).sort().join(',') !==
      'expiresAt,generation,invocationId,mutationEpoch,transitionRevision' ||
    typeof candidate.invocationId !== 'string' ||
    !isPathSafeId(candidate.invocationId) ||
    !['generation', 'mutationEpoch', 'transitionRevision', 'expiresAt'].every(
      (key) =>
        Number.isSafeInteger(candidate[key]) && (candidate[key] as number) >= 0,
    )
  )
    return undefined;
  return candidate as unknown as RemoteStepPermit;
}

/** A host mounts this route through preRoutes on its private state-script Worker. */
export function createWorkflowRemoteStepPreRoute(
  journal: WorkflowRemoteStepDispatchReader,
  dispatch: WorkflowDispatchPort,
): NonNullable<FlowsafeWorkerConfig<FlowsafeWorkerEnv>['preRoutes']> {
  return async (request, _env, _ctx, kit) => {
    const url = new URL(request.url);
    if (!url.pathname.startsWith(`${WORKFLOW_REMOTE_STEP_ROUTE}/`)) return null;
    const operation = url.pathname.slice(WORKFLOW_REMOTE_STEP_ROUTE.length + 1);
    if (!Object.hasOwn(fields, operation) || url.search)
      return json({ error: 'not found' }, 404);
    if (request.method !== 'POST')
      return json({ error: 'method not allowed' }, 405);
    const unauthorized = await kit.authorizePrivateWorkflowDispatch(request);
    if (unauthorized) return unauthorized;
    const raw = await readBoundedBody(
      request,
      operation === 'settle-close'
        ? MAX_CLOSE_SETTLEMENT_BYTES
        : MAX_BODY_BYTES,
    );
    if (!raw.ok)
      return json(
        { error: 'invalid request body' },
        raw.reason === 'payload-too-large' ? 413 : 400,
      );
    let parsed: unknown;
    try {
      parsed = JSON.parse(raw.text);
    } catch {
      return json({ error: 'invalid request body' }, 400);
    }
    const body = exactBody(parsed, operation as Operation);
    if (!body) return json({ error: 'invalid request body' }, 400);
    try {
      if (operation === 'register') {
        if (
          typeof body.workflowId !== 'string' ||
          !isPathSafeId(body.workflowId) ||
          typeof body.runId !== 'string' ||
          !isPathSafeId(body.runId) ||
          !Number.isSafeInteger(body.hostDeadlineAt) ||
          (body.hostDeadlineAt as number) <= 0
        )
          return json({ error: 'invalid request body' }, 400);
        const context = await kit.contextForStoredWorkflowStart(
          body.workflowId,
          body.runId,
        );
        if (!context) return json({ error: 'run not found' }, 404);
        const invocation = await dispatch.registerWorkflowRemoteStep(
          context,
          body.workflowId,
          body.runId,
          body.hostDeadlineAt as number,
        );
        return json({ invocationId: invocation.invocationId });
      }
      const invocationId =
        operation === 'consume'
          ? permit(body.permit)?.invocationId
          : body.invocationId;
      if (typeof invocationId !== 'string' || !isPathSafeId(invocationId))
        return json({ error: 'invalid request body' }, 400);
      const context = await kit.contextForStoredWorkflowInvocation(
        journal,
        invocationId,
      );
      if (!context) return json({ error: 'invocation not found' }, 404);
      if (operation === 'resume' || operation === 'settle-close') {
        const invocation = await journal.getWorkflow(invocationId);
        if (
          invocation?.targetKind !== 'workflow' ||
          invocation.invocationId !== invocationId ||
          invocation.deploymentId !== journal.deploymentId ||
          invocation.tablePrefix !== journal.tablePrefix ||
          !samePrincipal(invocation.principal, context.principal)
        )
          return json({ error: 'invocation not found' }, 404);
        const owner = await context.resourceOwnerFor('run', invocation.runId);
        if (owner !== undefined) {
          if (!isOwnedBy(owner, invocation.principal))
            return json({ error: 'run not found' }, 404);
          await requireResourceAccess(
            context,
            'run',
            invocation.runId,
            'write',
            'run',
          );
        } else if (
          // A settlement may be repeated after cleanup released the run. The
          // run object then checks the principal recorded at the start.
          operation === 'resume' &&
          (invocation.status !== 'settled' ||
            invocation.settlementOutcome !== 'applied')
        ) {
          return json({ error: 'run not found' }, 404);
        }
        if (operation === 'settle-close') {
          if (
            typeof body.digest !== 'string' ||
            !Array.isArray(body.invocations)
          )
            return json({ error: 'invalid request body' }, 400);
          if (!kit.topology.settleWorkflowRemoteStepClose) throw unavailable();
          return json(
            await kit.topology.settleWorkflowRemoteStepClose(
              invocation.workflowId,
              invocation.runId,
              invocationId,
              // The run object validates every entry of the list.
              { digest: body.digest, invocations: body.invocations },
              context.principal,
              context.mutationEpoch,
            ),
          );
        }
        return json(
          await kit.topology.resumeWorkflowRemoteStep(
            invocation.workflowId,
            invocation.runId,
            invocationId,
            context.principal,
            context.mutationEpoch,
          ),
        );
      }
      if (operation === 'ticket') {
        if (
          !positiveInteger(body.lifetimeMs) ||
          (Object.hasOwn(body, 'dispatchEpoch') &&
            !positiveInteger(body.dispatchEpoch))
        )
          return json({ error: 'invalid request body' }, 400);
        const options: [options?: { dispatchEpoch: number }] = positiveInteger(
          body.dispatchEpoch,
        )
          ? [{ dispatchEpoch: body.dispatchEpoch }]
          : [];
        return json(
          await dispatch.issueWorkflowRemoteStepDispatch(
            context,
            invocationId,
            body.lifetimeMs,
            ...options,
          ),
        );
      }
      if (operation === 'epochs') {
        if (!dispatch.readWorkflowRemoteStepEpochs) throw unavailable();
        return json(
          await dispatch.readWorkflowRemoteStepEpochs(context, invocationId),
        );
      }
      if (
        operation === 'fence' ||
        operation === 'hold' ||
        operation === 'resolve-hold' ||
        operation === 'read-hold'
      ) {
        const { permitGeneration } = body;
        if (!positiveInteger(permitGeneration))
          return json({ error: 'invalid request body' }, 400);
        if (operation === 'read-hold') {
          if (!dispatch.readWorkflowRemoteStepHold) throw unavailable();
          const hold = await dispatch.readWorkflowRemoteStepHold(
            context,
            invocationId,
            permitGeneration,
          );
          return json({ hold: hold ?? null });
        }
        if (operation === 'hold') {
          if (typeof body.holdDigest !== 'string')
            return json({ error: 'invalid request body' }, 400);
          if (!dispatch.holdWorkflowRemoteStep) throw unavailable();
          return json(
            await dispatch.holdWorkflowRemoteStep(context, {
              invocationId,
              permitGeneration,
              holdDigest: body.holdDigest,
            }),
          );
        }
        if (operation === 'fence') {
          if (
            !positiveInteger(body.dispatchEpoch) ||
            typeof body.fenceDigest !== 'string'
          )
            return json({ error: 'invalid request body' }, 400);
          if (!dispatch.fenceWorkflowRemoteStepEpoch) throw unavailable();
          return json(
            await dispatch.fenceWorkflowRemoteStepEpoch(context, {
              invocationId,
              dispatchEpoch: body.dispatchEpoch,
              permitGeneration,
              fenceDigest: body.fenceDigest,
            }),
          );
        }
        if (typeof body.outcome !== 'string' || typeof body.digest !== 'string')
          return json({ error: 'invalid request body' }, 400);
        if (!dispatch.resolveWorkflowRemoteStepHold) throw unavailable();
        return json(
          await dispatch.resolveWorkflowRemoteStepHold(context, {
            invocationId,
            permitGeneration,
            // The journal refuses an outcome it does not know.
            outcome: body.outcome as RemoteStepHoldOutcome,
            digest: body.digest,
          }),
        );
      }
      if (operation === 'consume') {
        const submitted = permit(body.permit);
        if (!submitted) return json({ error: 'invalid request body' }, 400);
        return json(
          await dispatch.consumeWorkflowRemoteStepDispatch(context, submitted),
        );
      }
      if (
        typeof body.rawPermit !== 'string' ||
        typeof body.resultJson !== 'string' ||
        typeof body.evidenceJson !== 'string'
      )
        return json({ error: 'invalid request body' }, 400);
      return json(
        await dispatch.recordWorkflowRemoteStepResult(
          context,
          invocationId,
          body.rawPermit,
          body.resultJson,
          body.evidenceJson,
        ),
      );
    } catch (error) {
      if (error instanceof RunRouteError) {
        const refusal = runRouteErrorBody(error);
        return refusal
          ? json(refusal, error.status)
          : json({ error: 'private workflow dispatch failed' }, 500);
      }
      const response = doErrorResponse(error);
      if (response.status === 500)
        return json({ error: 'private workflow dispatch failed' }, 500);
      response.headers.set('cache-control', 'no-store');
      return response;
    }
  };
}
