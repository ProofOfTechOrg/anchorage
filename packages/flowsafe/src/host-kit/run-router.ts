// SPDX-License-Identifier: Apache-2.0
// Connector approval comes from stored decisions, not client resume data.

import { captureActorContext } from '../approval-api/actor-context.js';
import {
  type ActorContext,
  ActorResolutionError,
  type ActorResolver,
  type ApprovalRecord,
  type ApprovalRole,
  type ExecutionPrincipal,
  type ExecutionPrincipalKind,
  RUN_START_ROLES,
} from '../approval-api/index.js';
import { APPROVAL_ANSWERS_RESUME_KEY } from '../do-runner/constants.js';
import {
  refusalReason,
  refusalStatus,
} from '../do-runner/do-error-response.js';
import {
  isPublishedRefusal,
  refusalBody,
} from '../do-runner/do-status-error.js';
import {
  assertNoReservedExecutionContext,
  ReservedExecutionContextError,
} from '../do-runner/execution-context.js';
import {
  beginIdempotentStart,
  type ExecutionFenceWiring,
  isPathSafeId,
  type PauseRunOptions,
  type PersistedStartResult,
  type RunSummary,
  requireStartIdempotency,
  StartIdempotencyUnsupportedError,
  type StartIdempotencyWiring,
  type StartReservation,
  type StartReservationReading,
} from '../do-runner/index.js';
import {
  type AuthorizeAnswer,
  type EarlyQuestionAnswer,
  isQuestionFingerprint,
  isQuestionId,
  QUESTION_ANSWER_RESUME_KEY,
  type QuestionRecord,
  sameQuestionSuspension,
} from '../do-runner/questions.js';
import {
  captureRunRequester,
  type RunRequester,
} from '../do-runner/run-requester.js';
import {
  assertRunInputDepth,
  parsePauseGeneration,
  parsePauseRunOptions,
} from '../do-runner/runtime.js';
import { CHILDREN_RESUME_KEY } from '../do-runner/suspension-kinds.js';
import { readBoundedBody } from '../http-body.js';
import {
  internalErrorMessage,
  internalErrorResponse,
} from '../internal-error-response.js';
import { queueApprovalForSuspension } from './approval-bridge.js';
import { requireResourceAccess } from './resource-access.js';
import { RunRouteError, runRouteErrorBody } from './run-route-error.js';
import type { WorkflowMeta } from './workflow-meta.js';

export type RunRequesterResolver = (
  context: ActorContext,
  request: Request,
  target: { readonly workflowId: string },
) => RunRequester | null | undefined | Promise<RunRequester | null | undefined>;

export type RunResumeAction = 'resume' | 'restart';

export interface RunRouterOptions {
  /**
   * The catalog: GET /workflows lists these; POST /runs resolves against them
   * and enforces each one's `allowedRoles`.
   *
   * Metadata, not WorkflowModules: the router registers nothing, so depending
   * on the registration machinery would force every host to build a
   * WorkflowModuleContext (and its AuditLogger) just to expose a route. Hosts
   * pass `modules.map((m) => m.meta)`; that the ids match what was actually
   * committed is asserted at registration (see buildShowcaseRuntime).
   */
  workflows: ReadonlyArray<WorkflowMeta>;
  /**
   * Authenticates the request and resolves the actor-scoped approval service
   * and server-owned id minters. undefined yields 401.
   */
  resolve: ActorResolver;
  /**
   * System-principal id used to authorize bridge bookkeeping. Approval
   * requester provenance comes from the run summary, so this id need not be
   * globally disjoint from human ids. Default: 'flowsafe-system'.
   */
  systemPrincipalId?: string;
  /**
   * How this host honours `idempotencyKey` on POST /runs — the reservation
   * store plus the liveness probe that resolves a claimed-but-unpersisted run.
   *
   * REQUIRED, and with no `undefined` in the type, for the reason
   * ExecutionFenceWiring spells out: an option a host may omit is one a host
   * will omit, and the failure mode of omitting THIS one is silent. A router
   * that ignored an unwired key would answer an exactly-once request with
   * at-least-once behaviour, and the caller would have no way to find out. The
   * typed opt-out (`'none'`) is honest — it makes every keyed start refuse with
   * IDEMPOTENT_START_UNSUPPORTED — and unkeyed starts are unaffected either way.
   *
   * The probe travels WITH the store rather than beside it because a store
   * without one cannot answer the only question the reservation cannot settle
   * on its own, and a host that wired the first and forgot the second would
   * fall back to guessing.
   */
  startIdempotency: RunRouterStartIdempotency;
  /** Start through an in-process runtime or a DO stub and preserve any supplied runRequester in the summary. */
  start: (input: RunStartInput) => Promise<RunSummary>;
  status: (
    workflowId: string,
    runId: string,
  ) => Promise<RunSummary | undefined>;
  resume: (
    workflowId: string,
    runId: string,
    body: unknown,
    requestedBy: string,
    requestedByKind: ExecutionPrincipalKind,
  ) => Promise<RunSummary>;
  /**
   * Question records and the trusted run operation that applies an answer.
   * POST .../questions/:questionId/answer accepts `{ answers, idempotencyKey,
   * suspension: { stepKey, suspendedAt, resumeCount } }` or `{ answers,
   * idempotencyKey, early: true }` before the question opens.
   */
  questions?: {
    list(workflowId: string, runId: string): Promise<QuestionRecord[]>;
    /** With a suspension fingerprint, read the record for that suspension. */
    get(
      workflowId: string,
      runId: string,
      questionId: string,
      suspension?: Pick<
        QuestionRecord,
        'stepKey' | 'suspendedAt' | 'resumeCount'
      >,
    ): Promise<QuestionRecord | null>;
    answer(
      question: QuestionRecord,
      principal: ExecutionPrincipal,
      body: { answers: unknown; idempotencyKey: string },
    ): Promise<QuestionRecord>;
    /** Retain an answer for a question that has yet to open. */
    answerEarly?(
      question: EarlyQuestionAnswer,
      principal: ExecutionPrincipal,
      body: { answers: unknown; idempotencyKey: string },
    ): Promise<EarlyQuestionAnswer | QuestionRecord>;
  };
  /**
   * Authorize submissions at the answer route. When the runner rechecks the
   * policy with `context.storedSubmission`, resolve the submitter's current
   * role from their identity before deciding.
   */
  authorizeAnswer?: AuthorizeAnswer;
  /** Optional for compatibility; when supplied, mounts POST .../terminate. */
  terminate?: (
    workflowId: string,
    runId: string,
    principal: ExecutionPrincipal,
    replayOnly: boolean,
  ) => Promise<RunSummary>;
  pause?: (
    workflowId: string,
    runId: string,
    principal: ExecutionPrincipal,
    body: PauseRunOptions,
  ) => Promise<RunSummary>;
  resumePaused?: (
    workflowId: string,
    runId: string,
    principal: ExecutionPrincipal,
    body: { expectedGeneration: number },
  ) => Promise<RunSummary>;
  /**
   * Derive the requester from host-authenticated identity after body parsing.
   * Return null or undefined to start without a requester. Throws, including
   * RunRouteError, return HTTP 503. Use beforeStart for caller-safe refusals.
   */
  resolveRunRequester?: RunRequesterResolver;
  /** Roles that may start with a resolved requester. Defaults to admin and operator. */
  runRequesterRoles?: readonly ApprovalRole[];
  /** Host policy that must pass immediately before a validated run start. */
  beforeStart?: (
    context: ActorContext,
    workflowId: string,
    inputData: unknown,
    requestContext: Record<string, unknown> | undefined,
  ) => Promise<void>;
  /** Host policy for validated `/resume` and `/resume-paused` requests. */
  beforeResume?: (
    context: ActorContext,
    workflowId: string,
    runId: string,
    body: unknown,
    action: RunResumeAction,
  ) => Promise<void>;
  /**
   * Self-healing hook invoked after a status() read reports the run
   * suspended, so every status poll of a stuck run doubles as a check for a
   * gate whose approval never made it into the queue (see
   * reconcileApprovalsForSummary in approval-bridge.ts). Awaited rather than
   * fire-and-forget by default: this host-agnostic layer has no ctx.waitUntil
   * of its own to keep a detached promise alive past the response, so a
   * plain awaited call is what it can offer on its own. Reconciliation pages
   * the run's full approval history and may supersede stale open records
   * before filing a fresh one, so the two ctx-capable hosts
   * (deploy/worker.ts and the showcase worker) hand this hook a wrapper that
   * detaches the real work
   * via ctx.waitUntil and resolves immediately — this option's contract (an
   * awaited function of this exact shape) is unchanged either way, only
   * what a given host's function actually blocks on. A throw is caught and
   * logged here, never surfaced to the caller: a broken reconcile must not
   * turn a working status read into a 500; the next poll simply retries.
   * Absent, a status read files nothing: a gate a DurableObjectRunner reaches
   * on its own, such as the gate after a timer's timeout resume, is then filed
   * only by the run object's DurableObjectRunLifecycleHooks.reconcileApprovals,
   * and a host that wires neither never files it. Pass the topology's
   * authoritative reader to `reconcileApprovalsOnStatus`, or to its detached
   * counterpart, to check filings from status and start replay against storage.
   */
  reconcileApprovals?: (
    context: ActorContext,
    workflowId: string,
    summary: RunSummary,
  ) => Promise<void>;
}

/**
 * The router's idempotent-start wiring: either the typed opt-out, or a store
 * paired with the liveness probe its replay decision depends on.
 *
 * `'none'` is written out as its own arm rather than allowed as a missing
 * `store` field, so a host declares the absence instead of arriving at it.
 */
export type RunRouterStartIdempotency =
  | 'none'
  | {
      store: Exclude<StartIdempotencyWiring, 'none'>;
      /**
       * Is a start for this run executing right now? Hosts wire
       * `createDoRunTopology(...).startLiveness`; an in-process host wires its
       * runtime's own `isRunActive`.
       */
      live: (workflowId: string, runId: string) => Promise<boolean>;
      persistedStart: (
        workflowId: string,
        runId: string,
      ) => Promise<PersistedStartResult<RunSummary> | undefined>;
      /**
       * The deployment execution fence, so a REPLAY can re-assert a proof-only
       * fence's binding to the run this key already made.
       *
       * Named here rather than looked up, and required rather than optional,
       * because it must be the fence over the SAME database the reservation
       * lives in — a second store over a different binding would silently
       * re-bind nothing. `'none'` is the honest answer for a host with no fence.
       *
       * Named `executionFence`, like every other fence-carrying option in the
       * package, so the wiring census can see it: a leaf that spelled the field
       * differently would be one the census could not name, and an uncensused
       * fence field is exactly the kind that quietly becomes optional.
       */
      executionFence: ExecutionFenceWiring;
    };

export interface RunStartInput {
  readonly startReservation?: StartReservationReading;
  readonly mutationEpoch?: number;
  workflowId: string;
  runId: string;
  inputData: unknown;
  requestContext?: Record<string, unknown>;
  /** Full trusted identity stamped onto the target Durable Object request. */
  principal: ExecutionPrincipal;
  /** Human requester supplied by the trusted host. */
  readonly runRequester?: RunRequester;
  /** Present only for a target-verifiable schedule fire. */
  scheduleId?: string;
  /** Relative deadline measured from the accepted start. */
  deadlineMs?: number;
  /**
   * The reserved idempotency key, forwarded to the runtime on the trusted
   * channel so the execution fence's proof-only state can match it. Set by this
   * router from a reservation it already took — never copied straight from a
   * request body, which is what keeps a tenant from naming the proof key.
   * @internal
   */
  idempotencyKey?: string;
}

export type RunRouter = (request: Request) => Promise<Response | null>;

interface StartBody {
  workflowId?: string;
  runId?: string;
  inputData?: unknown;
  requestContext?: Record<string, unknown>;
  deadlineMs?: unknown;
  /**
   * A caller-chosen key that makes this start exactly-once for this caller.
   *
   * The one identifier a client MAY supply, and the reason the runId stays
   * refused two fields up: a key names a REQUEST, so the worst a caller can do
   * with a bad one is converge onto its own earlier run, while a runId names a
   * SLOT in every store this deployment has and a caller that could choose one
   * could collide with anybody's.
   */
  idempotencyKey?: unknown;
}

// no-store is defense in depth: this is an authenticated API served from the
// same origin as (and under) the SPA's `assets` block, and a run projection
// names the actors and payloads of an approval.
function json(payload: unknown, status = 200): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: {
      'content-type': 'application/json',
      'cache-control': 'no-store',
    },
  });
}

function errorResponse(error: unknown): Response {
  if (error instanceof ReservedExecutionContextError) {
    return json({ error: error.message, reason: 'reserved-context-key' }, 400);
  }
  if (error instanceof RunRouteError) {
    const body = runRouteErrorBody(error);
    if (body) return json(body, error.status);
  }
  if (error instanceof ActorResolutionError) {
    // Authenticated but malformed claims are a verifier bug, surfaced as
    // forbidden rather than a retryable 500.
    return json({ error: 'forbidden' }, 403);
  }
  const status = refusalStatus(error);
  const reason = refusalReason(error);
  // A classified 5xx without a reason code can name deployment detail in its
  // message.
  if (status !== undefined && isPublishedRefusal(status, reason)) {
    return json(
      refusalBody(
        error instanceof Error ? error.message : String(error),
        reason,
      ),
      status,
    );
  }
  return internalErrorResponse('runs', error, status);
}

const MAX_RUN_BODY_BYTES = 1_048_576;

async function readJson(request: Request): Promise<unknown> {
  const raw = await readBoundedBody(
    request,
    MAX_RUN_BODY_BYTES,
    'run body exceeds limit',
  );
  if (!raw.ok && raw.reason === 'payload-too-large') {
    throw new RunRouteError(413, 'payload too large');
  }
  if (!raw.ok) return null;
  try {
    return raw.text === '' ? null : JSON.parse(raw.text);
  } catch {
    return null;
  }
}

/**
 * What a keyed POST /runs resolved to: a run this request started, or one an
 * earlier request already started.
 *
 * The distinction is not cosmetic. Filing an approval for a suspension is a
 * SIDE EFFECT of starting a run, and the whole promise of an idempotency key is
 * that a retry repeats none of the first request's side effects — so a replay
 * must not re-file. `replayed` is what carries that fact back to the route.
 */
interface IdempotentStartResult {
  summary: RunSummary;
  replayed: boolean;
}

/**
 * Run a keyed start through the reservation.
 *
 * The reservation decides; this function only supplies the two surface reads it
 * needs (a run's persisted summary, and whether its object is executing it) and
 * then does what it is told. The run id comes from the reservation in BOTH
 * branches — freshly minted through `context.newRunId()` on the branch that
 * creates the row, read back from the winner's row on every other — so the
 * server-minted-run-id rule holds unchanged: the router still mints, and the
 * reservation still only ever stores what it was handed.
 */
async function startIdempotently(
  options: RunRouterOptions,
  context: ActorContext,
  principal: ExecutionPrincipal,
  mutationEpoch: number | undefined,
  workflowId: string,
  body: StartBody,
  runRequester: RunRequester | undefined,
  rawKey: unknown,
  signal: AbortSignal,
): Promise<IdempotentStartResult> {
  const wiring = options.startIdempotency;
  if (wiring === 'none') throw new StartIdempotencyUnsupportedError();
  const store = requireStartIdempotency(wiring.store);
  const live = wiring.live;
  const decision = await beginIdempotentStart<RunSummary>(
    store,
    {
      // No cast: `StartReservationRequest.key` takes `unknown` and `assertKey`
      // is what validates it, so the one field a caller can get wrong reaches
      // the check as whatever the JSON parser actually produced.
      key: rawKey,
      owner: {
        kind: principal.kind,
        id: principal.id,
      },
      targetKind: 'workflow',
      targetId: workflowId,
      mintRunId: () => context.newRunId(),
    },
    {
      persisted: async (reservation: StartReservation) =>
        wiring.persistedStart(workflowId, reservation.runId),
      live: async (reservation: StartReservation) =>
        live(workflowId, reservation.runId),
    },
    wiring.executionFence,
    mutationEpoch,
    { signal },
  );
  if (decision.kind === 'replay') {
    return { summary: decision.persisted, replayed: true };
  }
  const { runId, key } = decision.reservation;
  return {
    summary: await options.start({
      workflowId,
      runId,
      inputData: body.inputData,
      ...(body.requestContext === undefined
        ? {}
        : { requestContext: body.requestContext }),
      principal,
      ...(runRequester === undefined ? {} : { runRequester }),
      mutationEpoch,
      idempotencyKey: key,
      startReservation: decision.reservation,
      ...(body.deadlineMs === undefined
        ? {}
        : { deadlineMs: body.deadlineMs as number }),
    }),
    replayed: false,
  };
}

/** @internal */
export function assertRunStartRole(role: ApprovalRole): void {
  if (!RUN_START_ROLES.includes(role))
    throw new RunRouteError(403, 'forbidden');
}

/** @internal */
export function assertWorkflowStartAccess(
  workflowId: string,
  meta: WorkflowMeta | undefined,
  role: ApprovalRole,
): void {
  if (!meta) throw new RunRouteError(404, `unknown workflow '${workflowId}'`);
  if (meta.allowedRoles && !meta.allowedRoles.includes(role))
    throw new RunRouteError(
      403,
      `role '${role}' may not start '${workflowId}'`,
    );
}

export function createRunRouter(options: RunRouterOptions): RunRouter {
  const { workflows, resolve, resolveRunRequester } = options;
  const runRequesterRoles = new Set<ApprovalRole>(
    options.runRequesterRoles ?? ['admin', 'operator'],
  );
  const systemPrincipalId = options.systemPrincipalId ?? 'flowsafe-system';
  const metaById = new Map(workflows.map((meta) => [meta.id, meta]));

  function metaFor(workflowId: string): WorkflowMeta | undefined {
    return metaById.get(workflowId);
  }

  return async (request: Request): Promise<Response | null> => {
    const url = new URL(request.url);
    const segments = url.pathname.split('/').filter(Boolean);
    if (url.pathname !== '/workflows' && segments[0] !== 'runs') return null;

    try {
      const resolved = await resolve(request);
      if (!resolved) return json({ error: 'authentication required' }, 401);
      const context =
        request.method === 'POST' &&
        segments[0] === 'runs' &&
        segments.length === 1
          ? captureActorContext(resolved)
          : resolved;
      const actor = context.actor;

      if (request.method === 'GET' && url.pathname === '/workflows') {
        // The catalog echoes the AUTHENTICATED identity so the SPA renders
        // role gates from the server's view of the actor — a client that
        // guesses its own role from a local token table is fail-open (an
        // unknown token must not default to admin).
        return json({
          workflows,
          actor: {
            id: actor.id,
            role: actor.role,
            // Display hint: whether THIS caller may decide its own request.
            // The resolver built it — the DECIDER_ROLES guard plus the
            // deployment's SoD policy, fed the SAME allowSelfDecision the
            // service enforces — so the echo can only reflect the server's
            // decide() verdict. The SPA uses it to suppress a now-false "you
            // will be refused" hint. Enforced server-side regardless
            // (ApprovalService.decide).
            canSelfDecide: context.canSelfDecide(actor.role),
          },
        });
      }
      if (segments[0] !== 'runs') return json({ error: 'not found' }, 404);

      const [, workflowId, runId, action] = segments;

      if (request.method === 'POST' && segments.length === 1) {
        assertRunStartRole(actor.role);
        const { principal, mutationEpoch } = context;
        const parsed = (await readJson(request)) as StartBody | null;
        if (!parsed) return json({ error: 'workflowId is required' }, 400);
        const forbidden = [
          'startReservation',
          'mutationEpoch',
          'startIdentity',
          'agentStart',
          'execution',
          'tablePrefix',
          'startToken',
          'attemptToken',
          'runOwnerGuard',
          'onPreparedStartIdentity',
          'onAdmittedStartIdentity',
          'runRequester',
          'requestedBy',
          'requestedByKind',
        ].find((field) => Object.hasOwn(parsed, field));
        if (forbidden !== undefined) {
          return json({ error: `field '${forbidden}' is not allowed` }, 400);
        }
        const {
          workflowId: startTarget,
          idempotencyKey,
          deadlineMs,
          inputData,
          requestContext,
          runId: suppliedRunId,
        } = parsed;
        const body: StartBody = {
          workflowId: startTarget,
          idempotencyKey,
          deadlineMs,
          inputData,
          runId: suppliedRunId,
        };
        if (typeof startTarget !== 'string') {
          return json({ error: 'workflowId is required' }, 400);
        }
        // A client may never choose the runId. 400 (not silent override) so a
        // caller pinning ids finds out.
        if (body.runId !== undefined) {
          return json({ error: 'runId is server-assigned' }, 400);
        }
        assertWorkflowStartAccess(
          startTarget,
          metaFor(startTarget),
          actor.role,
        );
        if (requestContext !== undefined) {
          if (
            typeof requestContext !== 'object' ||
            requestContext === null ||
            Array.isArray(requestContext)
          ) {
            throw new RunRouteError(
              400,
              'requestContext must be an object',
              'reserved-context-key',
            );
          }
          assertNoReservedExecutionContext(requestContext);
        }
        // Before anything claims a reservation or serializes the body to
        // forward it: JSON.stringify throws on nesting a body within
        // MAX_RUN_BODY_BYTES can reach.
        assertRunInputDepth('inputData', inputData);
        for (const value of Object.values(requestContext ?? {}))
          assertRunInputDepth('a requestContext value', value);
        assertRunInputDepth('deadlineMs', deadlineMs);
        body.requestContext = requestContext;
        let runRequester: RunRequester | undefined;
        if (resolveRunRequester) {
          let resolvedRequester: RunRequester | null | undefined;
          try {
            resolvedRequester = await resolveRunRequester(context, request, {
              workflowId: startTarget,
            });
          } catch (error) {
            return internalErrorResponse('run-requester-resolver', error, 503);
          }
          if (resolvedRequester !== null && resolvedRequester !== undefined) {
            if (!runRequesterRoles.has(actor.role)) {
              return json(
                { error: 'forbidden', reason: 'run-requester-not-permitted' },
                403,
              );
            }
            runRequester = captureRunRequester(resolvedRequester);
            if (runRequester === undefined) {
              const reason = 'run-requester-invalid';
              const error = internalErrorMessage(
                reason,
                new Error('expected a valid human principal'),
              );
              return json({ error, reason }, 500);
            }
          }
        }
        await options.beforeStart?.(
          context,
          startTarget,
          inputData,
          requestContext,
        );
        const { summary, replayed } =
          body.idempotencyKey === undefined
            ? {
                summary: await options.start({
                  workflowId: startTarget,
                  runId: context.newRunId(),
                  inputData: body.inputData,
                  ...(body.requestContext === undefined
                    ? {}
                    : { requestContext: body.requestContext }),
                  principal,
                  ...(runRequester === undefined ? {} : { runRequester }),
                  mutationEpoch,
                  ...(body.deadlineMs === undefined
                    ? {}
                    : { deadlineMs: body.deadlineMs as number }),
                }),
                replayed: false,
              }
            : await startIdempotently(
                options,
                context,
                principal,
                mutationEpoch,
                startTarget,
                body,
                runRequester,
                body.idempotencyKey,
                request.signal,
              );
        if (
          !replayed &&
          runRequester !== undefined &&
          (summary.runRequester?.id !== runRequester.id ||
            summary.runRequester?.kind !== runRequester.kind)
        ) {
          const reason = 'run-requester-not-recorded';
          console.error(
            JSON.stringify({
              type: reason,
              workflowId: startTarget,
              runId: summary.runId,
            }),
          );
          return json({ error: 'internal error', reason }, 500);
        }
        if (summary.status !== 'suspended') return json(summary);
        if (replayed) {
          if (options.reconcileApprovals) {
            try {
              await options.reconcileApprovals(context, startTarget, summary);
            } catch (error) {
              console.error(
                JSON.stringify({
                  type: 'reconcile-error',
                  workflowId: startTarget,
                  runId: summary.runId,
                  error: error instanceof Error ? error.message : String(error),
                }),
              );
            }
          }
          return json(summary);
        }
        let approvals: ApprovalRecord[] = [];
        try {
          approvals = await queueApprovalForSuspension(
            context.service(),
            startTarget,
            summary,
            actor.id,
            systemPrincipalId,
          );
        } catch (error) {
          console.error(
            JSON.stringify({
              type: 'approval-filing-error',
              workflowId: startTarget,
              runId: summary.runId,
              error: error instanceof Error ? error.message : String(error),
            }),
          );
        }
        // `approval` remains the single-gate response contract (what the SPA
        // links); `approvals` carries every record a parallel multi-step
        // suspension filed, so no gate is invisible to the caller.
        return json({ ...summary, approval: approvals[0], approvals });
      }

      // Status, resume, and terminate validate the workflow against the
      // catalog: the start route already did, and a passthrough that did not
      // would answer for workflow ids this host never registered.
      if (workflowId && runId && !metaFor(workflowId)) {
        return json({ error: `unknown workflow '${workflowId}'` }, 404);
      }

      // Ownership is resolved before role gates or runner access. A missing id
      // and a resource owned by another principal are the same 404.
      const isTerminate =
        request.method === 'POST' &&
        segments.length === 4 &&
        action === 'terminate' &&
        options.terminate !== undefined;
      let replayOnly = false;
      if (workflowId && runId && segments.length >= 3) {
        try {
          await requireResourceAccess(
            context,
            'run',
            runId,
            request.method === 'GET' ? 'read' : 'write',
            'run',
          );
        } catch (error) {
          if (
            !isTerminate ||
            !(error instanceof RunRouteError) ||
            error.status !== 404
          ) {
            throw error;
          }
          // The start can commit its owner between the first read and the
          // reserved-owner read.
          replayOnly =
            !isPathSafeId(runId) ||
            (!(await context.canAccessReservedResource?.(
              'run',
              runId,
              'write',
            )) &&
              !(await context.canAccessResource('run', runId, 'write')));
        }
      }

      if (request.method === 'POST' && !RUN_START_ROLES.includes(actor.role)) {
        return json({ error: 'forbidden' }, 403);
      }

      // Per-workflow RBAC, mirrored from the start route: a module that
      // narrows who may START a workflow also narrows who may ADVANCE it —
      // resume drives the same state machine. Hoisted above dispatch so a
      // future mutating route cannot forget it; GETs stay coarse
      // (reviewer/viewer inspect runs they may not drive). Placed after the
      // catalog 404 above so an unknown workflow does not become a role oracle.
      if (request.method !== 'GET' && workflowId) {
        const allowedRoles = metaFor(workflowId)?.allowedRoles;
        if (allowedRoles && !allowedRoles.includes(actor.role)) {
          return json(
            { error: `role '${actor.role}' may not advance '${workflowId}'` },
            403,
          );
        }
      }

      if (
        request.method === 'GET' &&
        segments.length === 3 &&
        workflowId &&
        runId
      ) {
        const summary = await options.status(workflowId, runId);
        if (!summary) return json({ error: 'run not found' }, 404);
        if (summary.status === 'suspended' && options.reconcileApprovals) {
          try {
            await options.reconcileApprovals(context, workflowId, summary);
          } catch (error) {
            console.error(
              JSON.stringify({
                type: 'reconcile-error',
                workflowId,
                runId,
                error: error instanceof Error ? error.message : String(error),
              }),
            );
          }
        }
        return json(summary);
      }

      if (isTerminate && workflowId && runId && options.terminate) {
        const summary = await options.terminate(
          workflowId,
          runId,
          context.principal,
          replayOnly,
        );
        return json(summary, summary.closePending ? 202 : 200);
      }

      if (action === 'questions' && workflowId && runId && options.questions) {
        const questionId = segments[4];
        if (request.method === 'GET' && segments.length === 4) {
          return json(await options.questions.list(workflowId, runId));
        }
        if (!isQuestionId(questionId))
          return json({ error: 'question not found' }, 404);
        if (request.method === 'GET' && segments.length === 5) {
          const question = await options.questions.get(
            workflowId,
            runId,
            questionId,
          );
          return question
            ? json(question)
            : json({ error: 'question not found' }, 404);
        }
        if (
          request.method === 'POST' &&
          segments.length === 6 &&
          segments[5] === 'answer'
        ) {
          if (!options.authorizeAnswer) {
            throw new RunRouteError(
              403,
              'question answer authorization is not configured',
              {
                code: 'ANSWER_AUTHORIZATION_UNCONFIGURED',
              },
            );
          }
          const body = await readJson(request);
          if (
            body === null ||
            typeof body !== 'object' ||
            !('answers' in body) ||
            !('idempotencyKey' in body) ||
            !isPathSafeId(body.idempotencyKey)
          ) {
            throw new RunRouteError(
              400,
              'question answer requires answers and a path-safe idempotency key',
            );
          }
          assertRunInputDepth('answers', body.answers);
          if ('early' in body && body.early === true) {
            if ('suspension' in body)
              throw new RunRouteError(
                400,
                'early answers cannot name a suspension',
              );
            const address: EarlyQuestionAnswer = {
              workflowId,
              runId,
              questionId,
              state: 'not-open',
            };
            if (
              (await options.authorizeAnswer(address, context.principal)) !==
              true
            )
              throw new RunRouteError(403, 'forbidden');
            if (!options.questions.answerEarly)
              throw new RunRouteError(409, 'early answers are unavailable', {
                code: 'QUESTION_NOT_OPEN',
              });
            const result = await options.questions.answerEarly(
              address,
              context.principal,
              { answers: body.answers, idempotencyKey: body.idempotencyKey },
            );
            return json(result, result.state === 'not-open' ? 202 : 200);
          }
          if (
            !('suspension' in body) ||
            !isQuestionFingerprint(body.suspension)
          ) {
            throw new RunRouteError(
              400,
              'question answer requires answers, a path-safe idempotency key, and a suspension fingerprint',
            );
          }
          const question = await options.questions.get(
            workflowId,
            runId,
            questionId,
            body.suspension,
          );
          if (
            question &&
            (question.workflowId !== workflowId ||
              question.runId !== runId ||
              question.questionId !== questionId ||
              !sameQuestionSuspension(question, body.suspension))
          ) {
            throw new Error('question record does not match the request');
          }
          const allowed = await options.authorizeAnswer(
            question ?? { workflowId, runId, questionId, state: 'not-open' },
            context.principal,
          );
          if (allowed !== true) throw new RunRouteError(403, 'forbidden');
          if (!question) {
            throw new RunRouteError(409, 'question is not open', {
              code: 'QUESTION_NOT_OPEN',
            });
          }
          return json(
            await options.questions.answer(question, context.principal, {
              answers: body.answers,
              idempotencyKey: body.idempotencyKey,
            }),
          );
        }
      }

      if (
        request.method === 'POST' &&
        segments.length === 4 &&
        action === 'pause' &&
        workflowId &&
        runId &&
        options.pause
      ) {
        const body = parsePauseRunOptions(await readJson(request));
        return json(
          await options.pause(workflowId, runId, context.principal, body),
        );
      }

      if (
        request.method === 'POST' &&
        segments.length === 4 &&
        action === 'resume-paused' &&
        workflowId &&
        runId &&
        options.resumePaused
      ) {
        const input = (await readJson(request)) as {
          expectedGeneration?: unknown;
        } | null;
        const body = {
          expectedGeneration: parsePauseGeneration(input?.expectedGeneration),
        };
        await options.beforeResume?.(
          context,
          workflowId,
          runId,
          body,
          'restart',
        );
        return json(
          await options.resumePaused(
            workflowId,
            runId,
            context.principal,
            body,
          ),
        );
      }

      if (
        request.method === 'POST' &&
        segments.length === 4 &&
        action === 'resume' &&
        workflowId &&
        runId
      ) {
        const body = (await readJson(request)) ?? {};
        if (typeof body === 'object') {
          for (const [field, value] of Object.entries(body)) {
            if (
              field === 'resumeData' &&
              value !== null &&
              typeof value === 'object'
            ) {
              for (const key of [
                APPROVAL_ANSWERS_RESUME_KEY,
                QUESTION_ANSWER_RESUME_KEY,
                CHILDREN_RESUME_KEY,
              ]) {
                if (Object.hasOwn(value, key)) {
                  throw new RunRouteError(
                    400,
                    `resume data must not carry the reserved '${key}' key`,
                  );
                }
              }
            }
            // The refusal names no other key: a caller's key can be as long as
            // the body.
            assertRunInputDepth(
              field === 'resumeData' ? field : 'a resume body field',
              value,
            );
          }
        }
        await options.beforeResume?.(
          context,
          workflowId,
          runId,
          body,
          'resume',
        );
        return json(
          await options.resume(
            workflowId,
            runId,
            body,
            context.principal.id,
            'human',
          ),
        );
      }

      return json({ error: 'not found' }, 404);
    } catch (error) {
      return errorResponse(error);
    }
  };
}
