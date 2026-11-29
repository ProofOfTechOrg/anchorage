// SPDX-License-Identifier: Apache-2.0
// ApprovalService — the queue's business rules: role authorization, CAS
// transitions, SLA escalation, audit emission, and the post-decision resume.
//
// Grant-minting trust boundary (security-threat-model.md, boundary 6): this
// service — via the store records it writes under RBAC — is the ONLY source
// of approval grants. decide() persists the decision; the grant provider
// (grants.ts) derives requestContext grants from approved records at
// start/resume. Nothing here ever reads capability data from client input.

import {
  codedReason,
  DoStatusError,
  isPublishedRefusal,
  isRefusalStatus,
} from '../do-runner/do-status-error.js';
import type { D1RunExecutionIdentity } from '../do-runner/execution-admission.js';
import {
  admitsExistingRun,
  ExecutionFencedError,
  type ExecutionFenceWiring,
  isExecutionFenceRefusal,
  readExecutionFence,
} from '../do-runner/execution-fence.js';
import { isPathSafeId } from '../do-runner/path-safe-id.js';
import { validateTablePrefix } from '../do-runner/table-prefix.js';
import { internalErrorMessage } from '../internal-error-response.js';
import {
  AnswersInvalidError,
  AnswersNotAcceptedError,
  type InvalidAnswerSchemaError,
  validateAnswerSchema,
  validateAnswers,
} from './answer-schema.js';
import type {
  ApprovalActor,
  ApprovalAuditSink,
  ApprovalNotificationEvent,
  ApprovalNotificationSink,
  ApprovalRole,
  ApprovalStreamEvent,
  ApprovalStreamSink,
} from './contract.js';
import { APPROVAL_ROLES, DECIDER_ROLES } from './contract.js';
import {
  type AutomatedExecutionPrincipal,
  canonicalApprovalActor,
  canonicalAutomatedPrincipal,
  EXECUTION_PRINCIPAL_KINDS,
  type ExecutionPrincipalKind,
  isExecutionPrincipalId,
  isExecutionPrincipalKind,
  isTrustedAutomationPrincipal,
  principalActor,
  principalAuditFields,
  type TrustedAutomationPrincipal,
} from './principal.js';
import {
  type ApprovalPatch,
  type ApprovalStore,
  listAllApprovedForRun,
} from './store.js';
import {
  APPROVAL_PRIORITIES,
  type ApprovalDecision,
  type ApprovalListFilter,
  type ApprovalMetrics,
  type ApprovalRecord,
  type ApprovalResumeTarget,
  type ApprovalStatus,
  approvalCursor,
  type BatchDecideItem,
  type BatchDecideResult,
  type CreateApprovalInput,
  canonicalApprovalResumeTarget,
  type DecideResult,
  MAX_APPROVAL_BATCH_DECIDE,
  MAX_APPROVAL_LIST_LIMIT,
  OPEN_STATUSES,
  type ResumeOutcome,
} from './types.js';

/** Requester failed role authorization — HTTP 403. */
export class ApprovalAuthzError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ApprovalAuthzError';
  }
}

/** No approval with that id — HTTP 404. */
export class UnknownApprovalError extends Error {
  constructor(id: string) {
    super(`no approval '${id}'`);
    this.name = 'UnknownApprovalError';
  }
}

/** CAS guard failed: the request moved to a state the action no longer applies to — HTTP 409. */
export class ApprovalConflictError extends Error {
  readonly currentStatus: ApprovalStatus;

  constructor(id: string, action: string, currentStatus: ApprovalStatus) {
    super(`cannot ${action} approval '${id}' in status '${currentStatus}'`);
    this.name = 'ApprovalConflictError';
    this.currentStatus = currentStatus;
  }
}

/** A request the caller can fix — HTTP 400. */
export class InvalidApprovalInputError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'InvalidApprovalInputError';
  }
}

/**
 * Separation-of-duties exemption. `false`/absent = SoD on (the requester can
 * never decide their own request); `true` = every decider may self-decide;
 * `{ roles }` = only actors whose role is listed (single-operator deployments
 * set e.g. `{ roles: ['admin'] }`).
 */
export type SelfDecisionPolicy = boolean | { roles: readonly ApprovalRole[] };

/**
 * Whether an actor of `role` may decide their OWN request under `policy`. Total
 * and pure — the run-router's catalog echo and the service's decide() gate
 * share this ONE definition so the SPA hint and the server verdict can't drift.
 */
export function selfDecisionExempts(
  policy: SelfDecisionPolicy | undefined,
  role: ApprovalRole,
): boolean {
  if (policy === true) return true;
  if (!policy) return false;
  return policy.roles.includes(role);
}

export interface ApprovalServiceOptions {
  /**
   * The deployment's approval store. Obtain via a store factory's store()
   * (one memoized schema pass per isolate).
   */
  store: ApprovalStore;
  /**
   * Structural match for breakwater AuditLogger.record — wire
   * `(event) => auditLogger.record(event)`. Must not throw; failures are
   * contained anyway (availability over export reliability, matching
   * AuditLogger's own sink policy).
   */
  audit?: ApprovalAuditSink;
  /**
   * Notification transport seam — fired once per record actually CREATED
   * (`created: true`; the idempotent re-observation of an already-open step
   * never re-notifies). Fire-and-forget: a throwing or rejecting sink is
   * contained and recorded to the audit sink as `approval.notify`/'error',
   * never failing the create. See ApprovalNotificationSink (contract.ts) for
   * the ctx.waitUntil convention on Workers hosts.
   */
  notify?: ApprovalNotificationSink;
  /**
   * Live-stream fan-out seam — fired once per SUCCESSFUL mutation
   * (create with `created: true`, claim, decide, delegate, supersede) with the
   * POST-transition record. Distinct from `notify` (reviewer transport,
   * created/escalated only): this is the same-trust in-deployment feed the
   * deployment hub relays to open dashboards. Fire-and-forget with the same
   * containment as `notify`: a throwing or rejecting sink is audited as
   * `approval.stream`/'error' and never fails the mutation. See
   * ApprovalStreamSink (contract.ts) for the ctx.waitUntil convention.
   */
  stream?: ApprovalStreamSink;
  /** Applied when CreateApprovalInput.slaSeconds is absent. */
  defaultSlaSeconds?: number;
  /**
   * Resumes a suspension-bound, explicitly run-scoped, or trusted-target run
   * after a decision (approve AND reject — the workflow learns the outcome via
   * resumeData). Decision-only queue records never call this seam. Same-Worker
   * deployments use resumeViaRuntime(runtime); cross-Worker ones fetch the
   * run's DO. A resume call or body built here carries
   * `expectedSuspensionFor(record)`, so a decision for an earlier suspension
   * of the step is refused instead of resuming its current one; without it
   * the resume is unchecked.
   */
  resumeRun?: (
    record: ApprovalRecord,
    decision: ApprovalDecision,
  ) => Promise<unknown>;
  /**
   * Permit the requester to decide their own request. Off by default —
   * separation of duties is the safe enterprise default. `true` exempts every
   * decider; `{ roles }` exempts only those roles (a single-operator
   * deployment sets e.g. `{ roles: ['admin'] }`). A permitted self-decision is
   * audited with `detail.selfDecision: true`.
   */
  allowSelfDecision?: SelfDecisionPolicy;
  /**
   * The deployment execution fence, consulted before a DECISION commits, or
   * `'none'` for a service with no database to fence against.
   *
   * DECIDE is gated wherever resume is, because decide() COMMITS and THEN
   * resumes (see #resume): a lock that only stopped the resume would leave the
   * approval durably decided on a deployment that can never act on it, and the
   * deployment taking over would inherit a decision with no resume behind it.
   * Reads, claims, and delegation stay open in every state — they move no run.
   *
   * REQUIRED, and `'none'` has to be WRITTEN. This service is the last leaf of
   * the wiring to admit an omission, and it is the leaf where an omission costs
   * the most: an unfenced service looks identical to a fenced one until the day
   * an operator locks the deployment, and then it records decisions the
   * deployment can never act on. Naming the opt-out turns that into a decision
   * someone made rather than one they missed. See ExecutionFenceWiring.
   */
  executionFence: ExecutionFenceWiring;
  workflowTablePrefix?: string;
  /** Injectable clock (tests, deterministic SLA math). */
  now?: () => Date;
}

// Role policy from security-threat-model.md: reviewers decide, operators run
// the system, admins do both; every authenticated role may read. (The SLA
// sweep has no role: it is maintenance-owned TCB code; see sweepSLA below.)
// CAN_REVIEW IS the exported DECIDER_ROLES — one source, so the run-router's
// canSelfDecide echo and this gate can never disagree on who may decide.
const CAN_REVIEW: readonly ApprovalRole[] = DECIDER_ROLES;
const CAN_CREATE: readonly ApprovalRole[] = ['operator', 'builder', 'admin'];

function isNonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0;
}

export class ApprovalService {
  readonly #store: ApprovalStore;
  readonly #audit?: ApprovalAuditSink;
  readonly #notify?: ApprovalNotificationSink;
  readonly #stream?: ApprovalStreamSink;
  readonly #defaultSlaSeconds?: number;
  readonly #resumeRun?: (
    record: ApprovalRecord,
    decision: ApprovalDecision,
  ) => Promise<unknown>;
  readonly #allowSelfDecision?: SelfDecisionPolicy;
  readonly #executionFence: ExecutionFenceWiring;
  readonly #workflowTablePrefix?: string;
  readonly #now: () => Date;

  constructor(options: ApprovalServiceOptions) {
    this.#store = options.store;
    this.#audit = options.audit;
    this.#notify = options.notify;
    this.#stream = options.stream;
    this.#defaultSlaSeconds = options.defaultSlaSeconds;
    this.#resumeRun = options.resumeRun;
    this.#allowSelfDecision = options.allowSelfDecision;
    this.#executionFence = options.executionFence;
    this.#workflowTablePrefix = validateTablePrefix(
      options.workflowTablePrefix,
      'workflowTablePrefix',
    )?.toLowerCase();
    this.#now = options.now ?? (() => new Date());
  }

  async create(
    input: CreateApprovalInput,
    actor: ApprovalActor,
    resumeTarget?: ApprovalResumeTarget,
  ): Promise<{ record: ApprovalRecord; created: boolean }> {
    const authorized = this.#authorize(
      actor,
      CAN_CREATE,
      'approval.create',
      'approval',
    );
    if (
      input.requestedByKind !== undefined &&
      input.requestedByKind !== 'human'
    ) {
      throw new InvalidApprovalInputError(
        "human approval creation may only use requestedByKind 'human'",
      );
    }
    return this.#createAuthorized(input, authorized, 'human', resumeTarget);
  }

  /**
   * File an approval on behalf of an AUTOMATED principal — the trusted entry
   * for platform bridges (suspension reconcile, agent host) that have no person
   * behind them.
   *
   * This entry gates on the principal's vouched kind, not on CAN_CREATE. A
   * role projection cannot stand in for that gate: an automated principal
   * projects onto the least-privileged role precisely so it can never decide,
   * and `viewer` is not in CAN_CREATE.
   *
   * There is deliberately NO principal-taking claim/decide/delegate. Filing a
   * request is trusted platform work; deciding one is a human judgement, and an
   * automated principal approving its own request is the separation-of-duties
   * hole this whole model exists to close.
   */
  async createAsPrincipal(
    input: CreateApprovalInput,
    principal: TrustedAutomationPrincipal,
    resumeTarget?: ApprovalResumeTarget,
    options?: { answersSchemaError?: InvalidAnswerSchemaError },
  ): Promise<{ record: ApprovalRecord; created: boolean }> {
    this.#authorizeAutomated(principal, 'approval.create', 'approval');
    const actor = principalActor(principal);
    const provenance = principalAuditFields(principal);
    const result = await this.#createAuthorized(
      input,
      actor,
      principal.kind,
      resumeTarget,
      provenance,
    );
    if (options?.answersSchemaError) {
      this.#record(
        actor,
        'approval.create',
        `approval:${result.record.id}`,
        'error',
        {
          reason: options.answersSchemaError.message,
          detail: {
            workflowId: result.record.workflowId,
            runId: result.record.runId,
            ...provenance,
          },
        },
      );
    }
    return result;
  }

  async #createAuthorized(
    input: CreateApprovalInput,
    actor: ApprovalActor,
    defaultRequestedByKind: ExecutionPrincipalKind,
    resumeTarget?: ApprovalResumeTarget,
    provenance?: Record<string, unknown>,
  ): Promise<{ record: ApprovalRecord; created: boolean }> {
    this.#validateCreate(input);
    const now = this.#now();
    const slaSeconds = input.slaSeconds ?? this.#defaultSlaSeconds;
    const connectors = [...(input.connectors ?? [])];
    let grantScope: ApprovalRecord['grantScope'];
    if (connectors.length === 0) {
      grantScope = undefined;
    } else if (input.runScoped === true) {
      grantScope = 'run';
    } else if (input.toolCallId !== undefined) {
      grantScope = 'tool-call';
    } else {
      grantScope = 'suspension';
    }
    const record: ApprovalRecord = {
      id: crypto.randomUUID(),
      workflowId: input.workflowId,
      runId: input.runId,
      title: input.title,
      connectors,
      priority: input.priority ?? 'normal',
      status: 'pending',
      createdAt: now.toISOString(),
      updatedAt: now.toISOString(),
    };
    if (input.stepPath !== undefined) record.stepPath = [...input.stepPath];
    if (grantScope !== undefined) record.grantScope = grantScope;
    if (input.toolCallId !== undefined) record.toolCallId = input.toolCallId;
    if (input.suspendedAt !== undefined) {
      record.suspendedAt = input.suspendedAt;
    }
    if (input.resumedAt !== undefined) {
      record.resumedAt = input.resumedAt;
    }
    if (input.resumeCount !== undefined) {
      record.resumeCount = input.resumeCount;
    }
    if (input.runScoped !== undefined) record.runScoped = input.runScoped;
    if (input.summary !== undefined) record.summary = input.summary;
    if (input.payload !== undefined) record.payload = input.payload;
    if (input.answersSchema !== undefined) {
      record.answersSchema = validateAnswerSchema(input.answersSchema);
    }
    if (resumeTarget !== undefined) {
      record.resumeTarget = this.#canonicalResumeTarget(resumeTarget);
    }
    // Attribution powers the self-approval check. Trusted bridges may file on
    // behalf of the run requester; direct human creation defaults to its actor.
    record.requestedBy = input.requestedBy ?? actor.id;
    record.requestedByKind = input.requestedByKind ?? defaultRequestedByKind;
    if (slaSeconds !== undefined) {
      record.slaDeadlineAt = new Date(
        now.getTime() + slaSeconds * 1000,
      ).toISOString();
    }
    const result = await this.#store.create(record);
    this.#record(
      actor,
      'approval.create',
      `approval:${result.record.id}`,
      'allowed',
      {
        detail: {
          workflowId: result.record.workflowId,
          runId: result.record.runId,
          grantScope: result.record.grantScope,
          created: result.created,
          ...provenance,
        },
      },
    );
    // Only an actual insert notifies — the idempotent re-observation path
    // (created: false) returns the EXISTING open record, which already
    // notified when it entered the queue.
    if (result.created) {
      // `provenance` rides the subordinate events too. An automated operation
      // whose primary event carries principalKind/principalId/purpose but whose
      // notify and stream failures do not leaves exactly the gaps that make an
      // incident unreconstructable: the failures are the rows an operator reads.
      fireNotification(
        this.#notify,
        { type: 'created', record: result.record },
        (reason) =>
          this.#record(
            actor,
            'approval.notify',
            `approval:${result.record.id}`,
            'error',
            {
              reason,
              detail: { ...provenance },
            },
          ),
      );
      fireStreamEvent(
        this.#stream,
        { type: 'created', record: result.record },
        (reason) =>
          this.#record(
            actor,
            'approval.stream',
            `approval:${result.record.id}`,
            'error',
            {
              reason,
              detail: { ...provenance },
            },
          ),
      );
    }
    return result;
  }

  async get(id: string, actor: ApprovalActor): Promise<ApprovalRecord> {
    this.#authorize(actor, APPROVAL_ROLES, 'approval.read', `approval:${id}`);
    const record = await this.#store.get(id);
    if (!record) throw new UnknownApprovalError(id);
    return record;
  }

  async list(
    filter: ApprovalListFilter,
    actor: ApprovalActor,
  ): Promise<ApprovalRecord[]> {
    this.#authorize(actor, APPROVAL_ROLES, 'approval.read', 'approval');
    return this.#store.list(filter);
  }

  async claim(id: string, actor: ApprovalActor): Promise<ApprovalRecord> {
    const authorized = this.#authorize(
      actor,
      CAN_REVIEW,
      'approval.claim',
      `approval:${id}`,
    );
    const now = this.#now().toISOString();
    // 'claimed' is deliberately not claimable — reassignment is delegate()'s
    // job, so a claim can never silently steal another reviewer's item.
    const updated = await this.#transitionOrExplain(id, 'claim', authorized, {
      from: ['pending', 'escalated'],
      patch: {
        status: 'claimed',
        claimedBy: authorized.id,
        claimedAt: now,
        updatedAt: now,
      },
    });
    this.#record(authorized, 'approval.claim', `approval:${id}`, 'allowed');
    fireStreamEvent(
      this.#stream,
      { type: 'claimed', record: updated },
      (reason) =>
        this.#record(authorized, 'approval.stream', `approval:${id}`, 'error', {
          reason,
        }),
    );
    return updated;
  }

  /**
   * The execution fence, for the one approval operation that moves a run.
   *
   * Placed BEFORE the CAS commit, not around the resume: decide() writes the
   * decision and then resumes, so a check any later would leave the approval
   * durably decided with nothing behind it.
   *
   * `proof-only` costs one extra read, because the proof is a specific RUN and
   * an approval id says nothing about which run it gates until the record is
   * loaded. That read happens only in proof-only — an operational state that
   * lasts minutes — so the steady-state cost stays exactly one fence read.
   *
   * The wiring is resolved through `readExecutionFence` rather than by testing
   * the field here: a written `'none'` and a store both arrive at this one
   * definition of what "no fence" does, so the opt-out cannot be a ternary this
   * gate gets subtly wrong.
   */
  async #assertDecidable(
    id: string,
  ): Promise<D1RunExecutionIdentity | undefined> {
    const fence = this.#executionFence;
    const reading = await readExecutionFence(fence);
    if (reading.state === 'open' || reading.state === 'draining') return;
    if (
      reading.state === 'proof-only' &&
      fence !== 'none' &&
      this.#workflowTablePrefix !== undefined
    ) {
      const record = await this.#store.get(id);
      if (record !== null && record !== undefined) {
        const { workflowId, runId } = record;
        const execution = await fence.readCurrentRunExecution({
          tablePrefix: this.#workflowTablePrefix,
          workflowId,
          runId,
        });
        if (execution !== undefined && admitsExistingRun(reading, execution))
          return execution;
      }
    }
    throw new ExecutionFencedError(reading.state, 'approval decision');
  }

  async #assertRetainedDecidable(
    execution: D1RunExecutionIdentity | undefined,
  ): Promise<void> {
    if (execution === undefined) return;
    const fence = this.#executionFence;
    if (fence === 'none')
      throw new ExecutionFencedError('proof-only', 'approval decision');
    const reading = await fence.read();
    const current = await fence.readCurrentRunExecution(execution);
    if (
      !admitsExistingRun(
        { state: 'proof-only', proofExecution: execution },
        current,
      ) ||
      !admitsExistingRun(reading, execution)
    )
      throw new ExecutionFencedError(reading.state, 'approval decision');
  }

  async decide(
    id: string,
    input: { decision: ApprovalDecision; comment?: string; answers?: unknown },
    actor: ApprovalActor,
  ): Promise<DecideResult> {
    const authorized = this.#authorize(
      actor,
      CAN_REVIEW,
      'approval.decide',
      `approval:${id}`,
    );
    this.#assertDecisionInput(input);
    const admitted = await this.#assertDecidable(id);
    const existing = await this.#store.get(id);
    if (!existing) throw new UnknownApprovalError(id);
    if (!selfDecisionExempts(this.#allowSelfDecision, authorized.role)) {
      // requestedBy and requestedByKind are immutable after create, so this
      // read-then-CAS has no TOCTOU hazard. Missing kind denotes a legacy row
      // and is treated as human: ambiguity must preserve the SoD bar, not let
      // an old row become self-decidable after this field is introduced.
      if (
        existing.requestedBy === authorized.id &&
        (existing.requestedByKind ?? 'human') === 'human'
      ) {
        this.#record(
          authorized,
          'approval.decide',
          `approval:${id}`,
          'denied',
          {
            reason: 'self-approval: decider is the requester',
          },
        );
        throw new ApprovalAuthzError(
          'the requester cannot decide their own approval (separation of duties; set allowSelfDecision to permit)',
        );
      }
      // Cross-gate causal SoD: a reviewer who APPROVED an earlier gate of THIS
      // run advanced it to the gate now before them, so they must not also
      // decide this one. requestedBy attribution cannot carry this on its own:
      // a gate's requestedBy is the run's recorded requester when it is filed,
      // which need not be the reviewer who approved an earlier gate, so the bar
      // is derived from the run's own APPROVED history instead.
      //
      // Read the COMPLETE approved history via the shared complete-reader (the
      // same drain-all-pages helper connectorGrantsForLeg uses, so the SoD
      // bar and grant derivation can never drift): a many-gate run's
      // causally-prior approval can sit past MAX_APPROVAL_LIST_LIMIT, and a
      // single default-bounded first page would drop the newest under FIFO
      // 'created' order and fail the bar OPEN — violating the fail-closed SoD
      // MUST.
      const priorApproved = await listAllApprovedForRun(
        this.#store,
        existing.workflowId,
        existing.runId,
      );
      // APPROVED-ONLY scope: a human REJECTION also resumes the run and re-files
      // the next gate (reject -> revise -> re-review), so barring a prior
      // same-actor rejection would break the normal review cycle; querying
      // 'approved' also excludes system supersede-rejections. The causal anchor
      // priorAt <= gateAt fires for a SEQUENTIAL gate (filed after the earlier
      // approval) but never for PARALLEL gates filed together before any
      // decision, so independent same-actor gates are not over-blocked.
      // existing.createdAt is mandatory so the anchor is always present;
      // requestedBy/decidedBy/decidedAt/createdAt are immutable post-decision,
      // so this read-then-CAS carries no TOCTOU.
      //
      // gateAt is constant per call — compute it once. Fail CLOSED on an
      // unparseable stamp: `NaN <= x` and `x <= NaN` are both false, so a bare
      // `priorAt <= gateAt` would silently DROP the bar (fail OPEN) on garbage,
      // the opposite of the SoD MUST. A NaN priorAt OR a NaN gateAt therefore
      // BARS (a NaN gate bars every prior-by-this-actor — the correct
      // fail-closed direction). Unreachable today (createdAt/decidedAt are
      // server-stamped ISO), but the security bar must not rest on that.
      const gateAt = Date.parse(existing.createdAt);
      const barred = priorApproved.some((prior) => {
        if (prior.id === existing.id) return false;
        if (prior.decidedBy !== authorized.id) return false;
        if (typeof prior.decidedAt !== 'string') return false;
        const priorAt = Date.parse(prior.decidedAt);
        return (
          Number.isNaN(priorAt) || Number.isNaN(gateAt) || priorAt <= gateAt
        );
      });
      if (barred) {
        this.#record(
          authorized,
          'approval.decide',
          `approval:${id}`,
          'denied',
          {
            reason:
              'cross-gate separation of duties: this actor approved an earlier gate of the run',
          },
        );
        throw new ApprovalAuthzError(
          'the reviewer who advanced this run at an earlier gate cannot also decide this gate (separation of duties; set allowSelfDecision to permit)',
        );
      }
    }
    const now = this.#now().toISOString();
    const patch: ApprovalPatch = {
      status: input.decision === 'approve' ? 'approved' : 'rejected',
      decidedBy: authorized.id,
      decision: input.decision,
      decidedAt: now,
      updatedAt: now,
    };
    if (input.comment !== undefined) patch.comment = input.comment;
    if (OPEN_STATUSES.includes(existing.status)) {
      const answers = input.answers;
      if (existing.answersSchema === undefined) {
        if (answers !== undefined) throw new AnswersNotAcceptedError();
      } else {
        const validated = validateAnswers(
          existing.answersSchema,
          answers === undefined ? {} : answers,
        );
        if (answers !== undefined) patch.answers = validated;
      }
    }
    await this.#assertRetainedDecidable(admitted);
    const updated = await this.#transitionOrExplain(id, 'decide', authorized, {
      from: OPEN_STATUSES,
      patch,
      requireRunDecidable: true,
    });
    // Annotate a PERMITTED self-decision from the post-transition record (no
    // extra read): an exercised SoD exemption must leave an audit trail. Fires
    // for both a global `true` and a role-scoped exemption.
    const selfDecision =
      updated.requestedBy === authorized.id &&
      (updated.requestedByKind ?? 'human') === 'human';
    this.#record(authorized, 'approval.decide', `approval:${id}`, 'allowed', {
      detail: {
        decision: input.decision,
        // Queue dwell time (created -> decided), in seconds. Feeds the
        // generic durationSeconds histogram convention breakwater's
        // metricsAuditSink observes — any emitter may adopt the field.
        durationSeconds:
          (Date.parse(now) - Date.parse(updated.createdAt)) / 1000,
        workflowId: updated.workflowId,
        runId: updated.runId,
        grantScope: updated.grantScope,
        connectorCount: updated.connectors.length,
        ...(updated.stepPath === undefined
          ? {}
          : { stepPath: updated.stepPath }),
        ...(updated.suspendedAt === undefined
          ? {}
          : { suspendedAt: updated.suspendedAt }),
        ...(updated.resumeCount === undefined
          ? {}
          : { resumeCount: updated.resumeCount }),
        ...(updated.toolCallId === undefined
          ? {}
          : { toolCallId: updated.toolCallId }),
        ...(updated.answers === undefined
          ? {}
          : { answerFieldIds: Object.keys(updated.answers) }),
        ...(selfDecision ? { selfDecision: true } : {}),
      },
    });
    // Fire the live-stream event AFTER the transition + audit and BEFORE
    // #resume: the queue fan-out reflects the durable decision immediately,
    // independent of whether the subsequent run resume succeeds.
    fireStreamEvent(
      this.#stream,
      { type: 'decided', record: updated },
      (reason) =>
        this.#record(authorized, 'approval.stream', `approval:${id}`, 'error', {
          reason,
        }),
    );
    return {
      record: updated,
      resume: await this.#resume(updated, authorized),
    };
  }

  /**
   * Triage fan-out: apply ONE decision to up to MAX_APPROVAL_BATCH_DECIDE
   * records, each through the EXISTING decide() — per-record CAS, SoD,
   * audit, and resume semantics untouched; the one-decision-per-suspension
   * model is not widened. Partial success is the contract: each record's
   * outcome (or typed failure) is reported in the envelope, never as a
   * thrown error. Only record-INDEPENDENT failures reject the whole batch:
   * the caller's role, malformed ids, the cap, and a malformed decision.
   *
   * Sequential, not Promise.all — preserves audit ordering and avoids
   * hammering the store's CAS with concurrent writes (D1/DO contention);
   * a batch is a reviewer clicking once, not a throughput path.
   */
  async decideBatch(
    ids: readonly string[],
    input: { decision: ApprovalDecision; comment?: string; answers?: unknown },
    actor: ApprovalActor,
  ): Promise<BatchDecideResult> {
    const authorized = this.#authorize(
      actor,
      CAN_REVIEW,
      'approval.decide',
      'approval',
    );
    if (!Array.isArray(ids) || ids.length === 0) {
      throw new InvalidApprovalInputError(
        'ids must be a non-empty array of approval ids',
      );
    }
    if (!ids.every((id) => isNonEmptyString(id))) {
      throw new InvalidApprovalInputError(
        'every id must be a non-empty string',
      );
    }
    // Order-preserving dedupe: deciding an id twice in one batch would
    // guarantee a spurious per-record conflict for the duplicate.
    const unique = [...new Set(ids)];
    if (unique.length > MAX_APPROVAL_BATCH_DECIDE) {
      throw new InvalidApprovalInputError(
        `a batch may decide at most ${MAX_APPROVAL_BATCH_DECIDE} approvals (got ${unique.length} unique ids)`,
      );
    }
    // Same validation decide() applies — hoisted so a malformed decision is
    // one 400, not N identical per-record failures.
    this.#assertDecisionInput(input);
    const results: BatchDecideItem[] = [];
    for (const id of unique) {
      try {
        const { record, resume } = await this.decide(id, input, authorized);
        results.push({ id, ok: true, record, resume });
      } catch (error) {
        const code = approvalErrorCode(error);
        results.push({
          id,
          ok: false,
          // As the single-record route answers: an unclassified failure's
          // message stays in the server log.
          error:
            code === 'error'
              ? internalErrorMessage('approvals.batch', error)
              : errorMessage(error),
          code,
          ...((code === 'invalid' && error instanceof DoStatusError) ||
          isExecutionFenceRefusal(error)
            ? { reason: error.reason }
            : {}),
        });
      }
    }
    const decided = results.filter((item) => item.ok).length;
    const failed = results.length - decided;
    // Summary only — each decide() above already left its own per-record
    // trail (allowed/denied), so this is the batch's one-line correlation.
    this.#record(authorized, 'approval.decide.batch', 'approval', 'allowed', {
      detail: { requested: unique.length, decided, failed },
    });
    return { results, decided, failed };
  }

  /**
   * CAS-transitions a stale open record (pending/claimed/escalated, bound to
   * a suspension its step has since moved past) straight to 'rejected'.
   * Deliberately bypasses decide(): a rejection decision resumes the run
   * with declined semantics via #resume(), and a stale record must die
   * WITHOUT touching a run that is already suspended at a DIFFERENT
   * (current) fingerprint — this method never calls #resume(). 'rejected'
   * (not 'approved') is the deliberate terminal choice: connectorGrantsForLeg
   * (grants.ts) reads ONLY status: 'approved' records when deriving a leg's
   * grants, so a superseded record is excluded by its STATUS alone, not
   * merely by its stale fingerprint — it can never mint even if a future
   * change loosened the fingerprint check.
   *
   * router.ts does not route it. The in-repo reconcile path calls
   * supersedeStaleAsPrincipal instead (host-kit/approval-bridge.ts); this is
   * the host-facing ApprovalActor form of the same transition, exported
   * through `./approval-api` for hosts that file and un-file approvals under
   * an actor. It remains public for those hosts even though no in-repo
   * production path calls it. Authorized like create() (CAN_CREATE, not
   * CAN_REVIEW): superseding is the "un-file" half of the same filing
   * operation, not a reviewer decision.
   *
   * Returns null — mirroring the store's own CAS contract, rather than
   * throwing — when the record is unknown or already left the OPEN set (a
   * real decision won the race): the caller backs off instead of treating a
   * lost race as an error, the same "null = lost a race, skip quietly"
   * contract sweepSLA uses for its own store-level CAS.
   */
  async supersedeStale(
    id: string,
    actor: ApprovalActor,
    reason: string,
  ): Promise<ApprovalRecord | null> {
    const authorized = this.#authorize(
      actor,
      CAN_CREATE,
      'approval.supersede',
      `approval:${id}`,
    );
    return this.#supersedeAuthorized(id, authorized, reason);
  }

  /**
   * Supersede on behalf of an AUTOMATED principal — the reconcile bridge's
   * half of `createAsPrincipal`, and authorized the same way.
   *
   * Superseding is bookkeeping, not a decision: the record's suspension
   * fingerprint no longer matches the run, so it can never be resumed and is
   * closed to stop it shadowing the fresh filing. It is deliberately not
   * reachable through `decide`, so this does not give automation a decision.
   */
  async supersedeStaleAsPrincipal(
    id: string,
    principal: TrustedAutomationPrincipal,
    reason: string,
  ): Promise<ApprovalRecord | null> {
    this.#authorizeAutomated(principal, 'approval.supersede', `approval:${id}`);
    return this.#supersedeAuthorized(
      id,
      principalActor(principal),
      reason,
      principalAuditFields(principal),
    );
  }

  async #supersedeAuthorized(
    id: string,
    actor: ApprovalActor,
    reason: string,
    provenance?: Record<string, unknown>,
  ): Promise<ApprovalRecord | null> {
    const now = this.#now().toISOString();
    const updated = await this.#store.transition(id, OPEN_STATUSES, {
      status: 'rejected',
      decidedBy: actor.id,
      decision: 'reject',
      comment: reason,
      decidedAt: now,
      updatedAt: now,
    });
    if (!updated) return null;
    this.#record(actor, 'approval.supersede', `approval:${id}`, 'allowed', {
      reason,
      detail: {
        workflowId: updated.workflowId,
        runId: updated.runId,
        ...provenance,
      },
    });
    // `reason` here is the supersede reason (method arg); the reportError arg
    // is renamed so it does not shadow it.
    fireStreamEvent(
      this.#stream,
      { type: 'superseded', record: updated },
      (streamError) =>
        this.#record(actor, 'approval.stream', `approval:${id}`, 'error', {
          reason: streamError,
          detail: { ...provenance },
        }),
    );
    return updated;
  }

  async delegate(
    id: string,
    input: { to: string },
    actor: ApprovalActor,
  ): Promise<ApprovalRecord> {
    const authorized = this.#authorize(
      actor,
      CAN_REVIEW,
      'approval.delegate',
      `approval:${id}`,
    );
    if (!isNonEmptyString(input.to)) {
      throw new InvalidApprovalInputError(
        "delegate requires a non-empty 'to' reviewer id",
      );
    }
    const now = this.#now().toISOString();
    // Deliberately last-writer-wins under concurrency: 'claimed' is itself in
    // the guard set, so racing delegations both succeed and the final
    // assignee is the last write. Delegation is reassignment — unlike decide
    // (mutual exclusion) or claim (no-steal), there is no side effect to
    // protect, only a pointer to move.
    const updated = await this.#transitionOrExplain(
      id,
      'delegate',
      authorized,
      {
        from: OPEN_STATUSES,
        patch: {
          status: 'claimed',
          claimedBy: input.to,
          delegatedTo: input.to,
          claimedAt: now,
          updatedAt: now,
        },
      },
    );
    this.#record(authorized, 'approval.delegate', `approval:${id}`, 'allowed', {
      detail: { to: input.to },
    });
    fireStreamEvent(
      this.#stream,
      { type: 'delegated', record: updated },
      (reason) =>
        this.#record(authorized, 'approval.stream', `approval:${id}`, 'error', {
          reason,
        }),
    );
    return updated;
  }

  async metrics(actor: ApprovalActor): Promise<ApprovalMetrics> {
    this.#authorize(actor, APPROVAL_ROLES, 'approval.read', 'approval');
    // Compute in the store contract (SQL aggregate on D1, JS reduction on
    // in-memory) instead of loading every record here.
    return this.#store.metrics(this.#now().getTime());
  }

  // CAS wrapper: on guard failure, disambiguate unknown id (404) from a
  // concurrent state change (409) and leave an audit trail either way.
  async #transitionOrExplain(
    id: string,
    action: string,
    actor: ApprovalActor,
    args: {
      from: readonly ApprovalStatus[];
      patch: ApprovalPatch;
      requireRunDecidable?: boolean;
    },
  ): Promise<ApprovalRecord> {
    const updated = await this.#store.transition(id, args.from, args.patch, {
      ...(args.requireRunDecidable ? { requireRunDecidable: true } : {}),
    });
    if (updated) return updated;
    const current = await this.#store.get(id);
    if (!current) {
      this.#record(actor, `approval.${action}`, `approval:${id}`, 'denied', {
        reason: 'unknown approval',
      });
      throw new UnknownApprovalError(id);
    }
    this.#record(actor, `approval.${action}`, `approval:${id}`, 'denied', {
      reason: `status is '${current.status}'`,
    });
    throw new ApprovalConflictError(id, action, current.status);
  }

  async #resume(
    record: ApprovalRecord,
    actor: ApprovalActor,
  ): Promise<ResumeOutcome> {
    // A plain queue record is a decision log, not proof that a suspended run
    // exists. Only trusted in-process creation can author one of these three
    // resumability anchors; the optional HTTP create route rejects all three.
    // Without an anchor, calling resumeRun would turn an attacker-selected
    // runId on an inert record into a target invocation after review.
    const resumable =
      record.stepPath !== undefined ||
      record.runScoped === true ||
      record.resumeTarget !== undefined;
    if (!this.#resumeRun || !resumable) return { attempted: false };
    // record.decision is set by decide()'s patch before this runs.
    const decision = record.decision as ApprovalDecision;
    try {
      const summary = await this.#resumeRun(record, decision);
      this.#record(
        actor,
        'approval.resume',
        `approval:${record.id}`,
        'allowed',
        {
          detail: {
            workflowId: record.workflowId,
            runId: record.runId,
          },
        },
      );
      return { attempted: true, ok: true, summary };
    } catch (error) {
      // The decision is already durable, so report the failure rather than
      // unwind it; while the run stays at this suspension, a later resume
      // derives the same grants from the store.
      const message = errorMessage(error);
      this.#record(actor, 'approval.resume', `approval:${record.id}`, 'error', {
        reason: message,
        detail: {
          workflowId: record.workflowId,
          runId: record.runId,
        },
      });
      const { status, reason } = (error ?? {}) as {
        status?: unknown;
        reason?: unknown;
      };
      const code = codedReason(reason)?.code;
      // A refusal at a 4xx status, or one that publishes a reason code,
      // carries a caller-safe message; any other failure's can name storage or
      // deployment detail.
      const published = isRefusalStatus(status)
        ? isPublishedRefusal(status, reason)
        : code !== undefined;
      return {
        attempted: true,
        ok: false,
        error: published
          ? message
          : internalErrorMessage('approvals.resume', error),
        ...(code === undefined ? {} : { code }),
      };
    }
  }

  #authorize(
    actor: ApprovalActor,
    roles: readonly ApprovalRole[],
    action: string,
    resource: string,
  ): ApprovalActor {
    const canonical = canonicalApprovalActor(actor);
    if (canonical && roles.includes(canonical.role)) {
      return canonical;
    }
    this.#record(canonical ?? null, action, resource, 'denied', {
      reason: !canonical
        ? 'no actor'
        : `role '${canonical.role}' is not in [${roles.join(', ')}]`,
    });
    throw new ApprovalAuthzError(
      `${action} requires one of roles [${roles.join(', ')}]`,
    );
  }

  /**
   * Authorize an automated caller on kind and brand.
   *
   * The parameter type is NOT the enforcement. `trustAutomationPrincipal` is
   * the only minter, but TypeScript is erased at runtime, so a cast or a value
   * rebuilt from storage reaches here typed correctly and shaped however the
   * caller left it. Re-reading the brand and the shape is what turns "only the
   * minter produces this" from a convention into a check — and it is what stops
   * a principal validated as `system` from being read back as a human `admin`.
   */
  #authorizeAutomated(
    principal: TrustedAutomationPrincipal,
    action: string,
    resource: string,
  ): void {
    if (!isTrustedAutomationPrincipal(principal)) {
      // No actor: an unvouched value has no attribution worth recording, and
      // projecting one through principalActor would read the very fields the
      // check just refused to trust.
      this.#record(null, action, resource, 'denied', {
        reason:
          'principal is not a vouched automated principal (missing trust brand or invalid automated shape)',
      });
      throw new ApprovalAuthzError(
        `${action}: principal is not a vouched automated principal`,
      );
    }
  }

  // Callers pass the final resource string ('approval' for collection-level
  // actions, 'approval:<id>' for record-level) — no format inference here.
  #record(
    actor: ApprovalActor | null,
    action: string,
    resource: string,
    decision: 'allowed' | 'denied' | 'error',
    extra: { reason?: string; detail?: Record<string, unknown> } = {},
  ): void {
    if (!this.#audit) return;
    try {
      const outcome = this.#audit({
        actor,
        action,
        resource,
        decision,
        reason: extra.reason,
        detail: extra.detail,
      });
      // The sink may return a promise (a composed breakwater sink with an
      // async member); a rejection must be contained here too or it becomes
      // an unhandled rejection after the action already returned.
      if (outcome instanceof Promise) {
        outcome.catch(() => {
          // Availability over export reliability — same policy as below.
        });
      }
    } catch {
      // Availability over export reliability (AuditLogger's own policy): a
      // crashing sink must not fail the approval action it records.
    }
  }

  // Shared by decide() and decideBatch() — one home for the decision-shape
  // rules, so the two surfaces can never drift on wording or strictness.
  #assertDecisionInput(input: {
    decision: ApprovalDecision;
    comment?: string;
  }): void {
    if (input.decision !== 'approve' && input.decision !== 'reject') {
      throw new InvalidApprovalInputError(
        "decision must be 'approve' or 'reject'",
      );
    }
    if (input.comment !== undefined && typeof input.comment !== 'string') {
      throw new InvalidApprovalInputError('comment must be a string');
    }
  }

  #validateCreate(input: CreateApprovalInput): void {
    if (!isNonEmptyString(input.workflowId)) {
      throw new InvalidApprovalInputError('workflowId is required');
    }
    if (!isNonEmptyString(input.runId)) {
      throw new InvalidApprovalInputError('runId is required');
    }
    // A cheap run-id check at the only write path: an approval binds to a
    // server-minted run, and every context a runId keys (D1 row, DO name,
    // URL path) requires the path-safe charset. A record filed under a
    // malformed runId would be an orphan no resume can ever reach.
    if (!isPathSafeId(input.runId)) {
      throw new InvalidApprovalInputError(
        `runId '${input.runId}' is not path-safe — approvals bind to server-minted runs`,
      );
    }
    if (!isNonEmptyString(input.title)) {
      throw new InvalidApprovalInputError('title is required');
    }
    if (
      input.stepPath !== undefined &&
      (!Array.isArray(input.stepPath) ||
        !input.stepPath.every((segment) => isNonEmptyString(segment)))
    ) {
      throw new InvalidApprovalInputError(
        'stepPath must be an array of non-empty strings',
      );
    }
    if (
      input.connectors !== undefined &&
      (!Array.isArray(input.connectors) ||
        !input.connectors.every((connector) => isNonEmptyString(connector)))
    ) {
      throw new InvalidApprovalInputError(
        'connectors must be an array of non-empty strings',
      );
    }
    const connectorCount = input.connectors?.length ?? 0;
    if (
      input.toolCallId !== undefined &&
      (!isNonEmptyString(input.toolCallId) || connectorCount !== 1)
    ) {
      throw new InvalidApprovalInputError(
        'toolCallId requires exactly one connector and must be a non-empty string',
      );
    }
    // Attribution is what the separation-of-duties check compares, so an
    // explicit one must be a usable identity — an empty string would silently
    // match no actor and, worse, read as "attributed" to any later reader.
    if (
      input.requestedBy !== undefined &&
      !isExecutionPrincipalId(input.requestedBy)
    ) {
      throw new InvalidApprovalInputError(
        'requestedBy must be a valid execution principal id',
      );
    }
    if (
      input.requestedByKind !== undefined &&
      !isExecutionPrincipalKind(input.requestedByKind)
    ) {
      throw new InvalidApprovalInputError(
        `requestedByKind must be one of [${EXECUTION_PRINCIPAL_KINDS.join(', ')}]`,
      );
    }
    if (
      (input.requestedBy === undefined) !==
      (input.requestedByKind === undefined)
    ) {
      throw new InvalidApprovalInputError(
        'requestedBy and requestedByKind must be provided together',
      );
    }
    // runScoped is a capability switch (mints on every leg); only a real
    // boolean opts in, never a truthy string from a lax caller.
    if (input.runScoped !== undefined && typeof input.runScoped !== 'boolean') {
      throw new InvalidApprovalInputError('runScoped must be a boolean');
    }
    if (input.runScoped === true) {
      if (
        connectorCount === 0 ||
        input.stepPath !== undefined ||
        input.suspendedAt !== undefined ||
        input.resumeCount !== undefined ||
        input.toolCallId !== undefined
      ) {
        throw new InvalidApprovalInputError(
          'runScoped grants require connectors and may not carry step, suspension, resume-count, or tool-call identity',
        );
      }
    } else if (connectorCount > 0) {
      if (input.stepPath === undefined || input.suspendedAt === undefined) {
        throw new InvalidApprovalInputError(
          'step-scoped connector grants require stepPath and suspendedAt',
        );
      }
    }
    if (
      input.runScoped !== true &&
      input.stepPath === undefined &&
      (input.suspendedAt !== undefined ||
        input.resumeCount !== undefined ||
        input.toolCallId !== undefined)
    ) {
      throw new InvalidApprovalInputError(
        'suspension and tool-call identity require a stepPath',
      );
    }
    if (input.resumeCount !== undefined && input.suspendedAt === undefined) {
      throw new InvalidApprovalInputError('resumeCount requires suspendedAt');
    }
    if (
      input.priority !== undefined &&
      !APPROVAL_PRIORITIES.includes(input.priority)
    ) {
      throw new InvalidApprovalInputError(
        `priority must be one of [${APPROVAL_PRIORITIES.join(', ')}]`,
      );
    }
    if (
      input.slaSeconds !== undefined &&
      (typeof input.slaSeconds !== 'number' ||
        !Number.isFinite(input.slaSeconds) ||
        input.slaSeconds <= 0)
    ) {
      throw new InvalidApprovalInputError(
        'slaSeconds must be a positive number',
      );
    }
    if (
      input.suspendedAt !== undefined &&
      (typeof input.suspendedAt !== 'number' ||
        !Number.isFinite(input.suspendedAt) ||
        input.suspendedAt <= 0)
    ) {
      throw new InvalidApprovalInputError(
        'suspendedAt must be a positive epoch-ms number',
      );
    }
    if (
      input.resumedAt !== undefined &&
      (typeof input.resumedAt !== 'number' ||
        !Number.isFinite(input.resumedAt) ||
        input.resumedAt <= 0)
    ) {
      throw new InvalidApprovalInputError(
        'resumedAt must be a positive epoch-ms number',
      );
    }
    // resumeCount is the runtime resume ordinal — a positive integer (1,2,…);
    // undefined means a first suspension. Unlike the timestamps it is a count,
    // so it must be an integer.
    if (
      input.resumeCount !== undefined &&
      (typeof input.resumeCount !== 'number' ||
        !Number.isInteger(input.resumeCount) ||
        input.resumeCount <= 0)
    ) {
      throw new InvalidApprovalInputError(
        'resumeCount must be a positive integer',
      );
    }
    // The record contract is JSON-safe end to end (types.ts); reject what
    // JSON.stringify cannot represent (BigInt, circular refs) here so the
    // two stores never diverge on exotic payloads.
    if (input.payload !== undefined) {
      try {
        JSON.stringify(input.payload);
      } catch (error) {
        throw new InvalidApprovalInputError(
          `payload must be JSON-serializable: ${errorMessage(error)}`,
        );
      }
    }
  }

  #canonicalResumeTarget(target: ApprovalResumeTarget): ApprovalResumeTarget {
    const canonical = canonicalApprovalResumeTarget(target);
    if (!canonical) {
      throw new InvalidApprovalInputError(
        'resumeTarget must be a trusted thread or agent-thread target with path-safe ids and a valid execution principal',
      );
    }
    return canonical;
  }
}

function errorMessage(error: unknown): string {
  try {
    return String(error instanceof Error ? error.message : error);
  } catch {
    return 'unreadable error';
  }
}

/**
 * @internal A decide() failure's BatchDecideItem code. The router answers a
 * single-record failure with the status of the same code, so a batch item and
 * the single-record route classify one failure alike.
 */
export function approvalErrorCode(
  error: unknown,
): NonNullable<BatchDecideItem['code']> {
  if (isExecutionFenceRefusal(error)) return 'unavailable';
  if (error instanceof UnknownApprovalError) return 'not-found';
  if (error instanceof ApprovalConflictError) return 'conflict';
  if (error instanceof ApprovalAuthzError) return 'forbidden';
  if (
    error instanceof InvalidApprovalInputError ||
    error instanceof AnswersInvalidError ||
    error instanceof AnswersNotAcceptedError
  ) {
    return 'invalid';
  }
  return 'error';
}

// Containment for the notification seam (shared by create() and sweepSLA):
// the sink is fire-and-forget — a sync throw is caught here, an async
// rejection is caught on the returned promise — and either failure is
// reported through the AUDIT sink (as `approval.notify`/'error') so the
// evidence survives without the approval action ever failing. Deliberately
// not awaited: hosts that must keep a transport alive past the response wrap
// it in ctx.waitUntil themselves (see ApprovalNotificationSink).
function fireNotification(
  notify: ApprovalNotificationSink | undefined,
  event: ApprovalNotificationEvent,
  reportError: (reason: string) => void,
): void {
  if (!notify) return;
  try {
    const outcome = notify(event);
    if (outcome) {
      outcome.catch((error: unknown) =>
        reportError(`notification sink rejected: ${errorMessage(error)}`),
      );
    }
  } catch (error) {
    reportError(`notification sink threw: ${errorMessage(error)}`);
  }
}

// Containment for the live-stream seam — the SAME house fire-and-forget
// dual-guard idiom as fireNotification: a sync throw is caught by the
// try/catch, an async rejection by the returned promise's .catch (a bare
// Promise.resolve(sink(event)).catch() would miss the sync throw, which is
// evaluated before the .catch attaches). Either failure is reported through
// the AUDIT sink (as `approval.stream`/'error') so the mutation that fired it
// never fails. Deliberately not awaited: a host that must keep a hub publish
// alive past the response wraps it in ctx.waitUntil itself (see
// ApprovalStreamSink); the maintenance sweep collects it into pendingSends instead.
function fireStreamEvent(
  stream: ApprovalStreamSink | undefined,
  event: ApprovalStreamEvent,
  reportError: (reason: string) => void,
): void {
  if (!stream) return;
  try {
    const outcome = stream(event);
    if (outcome) {
      outcome.catch((error: unknown) =>
        reportError(`stream sink rejected: ${errorMessage(error)}`),
      );
    }
  } catch (error) {
    reportError(`stream sink threw: ${errorMessage(error)}`);
  }
}

/** Options for the maintenance-owned SLA sweep. */
export interface SweepSLAOptions {
  /**
   * Attribution identity for audit events (e.g. the worker's system principal).
   * Attribution only — the sweep runs inside the trusted maintenance path, so
   * there is no role check.
   *
   * Automated kinds only, and REFUSED at runtime as well: a human here would
   * stamp `principalKind: 'human'` onto maintenance escalations, which would
   * misattribute automated work to a role-bearing human identity.
   */
  systemPrincipal: AutomatedExecutionPrincipal;
  audit?: ApprovalAuditSink;
  /** Fired for each record escalated. */
  onEscalation?: (record: ApprovalRecord) => void;
  /**
   * Notification transport seam — fired once per escalated record, alongside
   * (not instead of) onEscalation: onEscalation is the hosts' structured-log
   * hook, notify is the reviewer-facing transport. Same containment as
   * ApprovalServiceOptions.notify: failures audit as `approval.notify`/'error'
   * and never abort the sweep.
   */
  notify?: ApprovalNotificationSink;
  /**
   * Live-stream fan-out seam — fired once per escalated record, alongside
   * onEscalation and notify. Same containment as ApprovalServiceOptions.stream:
   * a throwing or rejecting sink is audited as `approval.stream`/'error' and
   * never aborts the sweep. The alarm handler has no request-scoped waitUntil,
   * so the maintenance host collects each publish into its pendingSends and
   * awaits it there (see host-kit's runSlaSweepMaintenance) — never
   * fire-and-forget under a maintenance alarm.
   */
  stream?: ApprovalStreamSink;
  /** Injectable clock (tests, deterministic SLA math). */
  now?: () => Date;
}

/**
 * Escalate every open request past its SLA deadline in this deployment.
 * Idempotent: already escalated records are not re-escalated (their status
 * left the guard set). Trusted-maintenance code — deliberately not a service
 * method and not reachable over HTTP.
 */
export async function sweepSLA(
  store: ApprovalStore,
  options: SweepSLAOptions,
): Promise<ApprovalRecord[]> {
  // The principal is attribution, not authorization. The parameter type
  // excludes a human, and the runtime check closes the erased-type boundary.
  const systemPrincipal = canonicalAutomatedPrincipal(options.systemPrincipal);
  if (systemPrincipal === undefined) {
    throw new Error(
      'sweepSLA: systemPrincipal must be a valid automated execution principal',
    );
  }
  const now = options.now ?? (() => new Date());
  const record = (
    action: string,
    resource: string,
    decision: 'allowed' | 'denied' | 'error',
    extra: { reason?: string; detail?: Record<string, unknown> } = {},
  ): void => {
    if (!options.audit) return;
    try {
      const outcome = options.audit({
        actor: principalActor(systemPrincipal),
        action,
        resource,
        decision,
        reason: extra.reason,
        // Provenance the fabricated maintenance operator never carried: which
        // kind of principal swept, under whose id, and why.
        detail: {
          ...extra.detail,
          ...principalAuditFields(systemPrincipal),
        },
      });
      // Same promise containment as ApprovalService's #record: a composed
      // sink's rejection must never surface as an unhandled rejection.
      if (outcome instanceof Promise) {
        outcome.catch(() => {
          // Availability over export reliability — see below.
        });
      }
    } catch {
      // Availability over export reliability — a crashing sink must not
      // abort the sweep.
    }
  };
  const at = now();
  const nowIso = at.toISOString();
  const escalated: ApprovalRecord[] = [];
  // Page the deployment's open set with an explicit cursor. Keyset paging is on
  // (createdAt, id); escalating a record only drops it from the pending/claimed
  // filter and never changes its cursor position. Every currently-open record
  // is visited exactly once — no skips, no repeats — and every breach as of
  // `at` still escalates regardless of where it sits in FIFO order.
  let after: string | undefined;
  for (;;) {
    const page = await store.list({
      status: ['pending', 'claimed'],
      limit: MAX_APPROVAL_LIST_LIMIT,
      after,
    });
    for (const candidate of page) {
      if (
        candidate.slaDeadlineAt === undefined ||
        Date.parse(candidate.slaDeadlineAt) > at.getTime()
      ) {
        continue;
      }
      const updated = await store.transition(
        candidate.id,
        ['pending', 'claimed'],
        { status: 'escalated', escalatedAt: nowIso, updatedAt: nowIso },
        { humanNotification: 'escalated' },
      );
      // null = lost a race (decided or escalated concurrently) — skip quietly.
      if (!updated) continue;
      escalated.push(updated);
      record('approval.escalate', `approval:${updated.id}`, 'allowed', {
        reason: `SLA deadline ${updated.slaDeadlineAt} breached`,
        detail: {
          workflowId: updated.workflowId,
          runId: updated.runId,
        },
      });
      if (options.onEscalation) {
        try {
          options.onEscalation(updated);
        } catch (error) {
          // The hook is notification-only; a crashing notifier must not
          // abort the sweep. The audit trail keeps the evidence.
          record('approval.escalate', `approval:${updated.id}`, 'error', {
            reason: `onEscalation threw: ${errorMessage(error)}`,
          });
        }
      }
      fireNotification(
        options.notify,
        { type: 'escalated', record: updated },
        (reason) =>
          record('approval.notify', `approval:${updated.id}`, 'error', {
            reason,
          }),
      );
      fireStreamEvent(
        options.stream,
        { type: 'escalated', record: updated },
        (reason) =>
          record('approval.stream', `approval:${updated.id}`, 'error', {
            reason,
          }),
      );
    }
    // Full page ⇒ there may be more; cursor past the last row (FIFO order, so
    // `after` is valid) and continue. Short page ⇒ done.
    const last = page.at(-1);
    if (page.length < MAX_APPROVAL_LIST_LIMIT || !last) break;
    after = approvalCursor(last);
  }
  return escalated;
}
