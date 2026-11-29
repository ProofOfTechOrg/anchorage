// SPDX-License-Identifier: Apache-2.0
// Audit — structured audit logging shared by every breakwater gate (RBAC,
// policy engine, connector SDK) and external consumers (flowsafe approval-api
// adapts its events onto this sink). Mastra ships no audit logging at any
// tier, which is why this module exists.
//
// AuditLogger is a shared sink — NOT a peer processor — because a denial
// aborts the processor chain, so a processor placed after a gate could never
// observe the denial. Each gate records its own audit event as it fires.

import type { RequestContext } from '@mastra/core/request-context';

import type { AgentDecisionCode } from '../agent-decision.js';
import type {
  ConnectorDecisionCode,
  ConnectorPolicyName,
} from '../connector-decision.js';
import {
  assertKnownFields,
  describeEntry,
  readFrozenList,
  readNumberInRange,
  unknownFieldOf,
} from '../host-input.js';
import type { PolicyBundleMetadata } from '../policy-bundle-binding.js';
import type { Actor } from '../rbac/actor.js';

/** Request-context key for trusted agent and run correlation fields. */
export const AGENT_AUDIT_CONTEXT_KEY = 'breakwater.auditContext';

/**
 * Trusted scalar correlation attached to agent authorization and policy
 * events. Hosts must derive these values instead of accepting them from
 * prompts, tool inputs, or other untrusted payloads.
 */
export interface AgentAuditContext {
  /** Guarded agent identifier. */
  agentId: string;
  /** Tenant identifier asserted by the authenticated host. */
  tenantId?: string;
  /** Server-minted run identifier. */
  runId?: string;
  /** Server-minted or tenant-owned thread identifier. */
  threadId?: string;
  /** Server-derived memory resource identifier. */
  resourceId?: string;
  /** Trusted invocation path, such as an HTTP start or approval resume. */
  entryPath: string;
  /** Which kind of principal is executing: human, service, agent, or system. */
  principalKind?: string;
  /**
   * Stable principal identifier. Distinct from the audit event's `actor.id`,
   * which is the identity the gate evaluated: on an approval resume the actor
   * is the restored original principal while the decision belongs to a human
   * reviewer, and a correlated trail needs to name both.
   */
  principalId?: string;
  /** Why an automated principal exists, as declared by the host. */
  purpose?: string;
  /** The principal that delegated this execution, for agent-to-agent work. */
  delegatedBy?: string;
}

const AGENT_AUDIT_REQUIRED_FIELDS = ['agentId', 'entryPath'] as const;

type AgentAuditOptionalField = Exclude<
  keyof AgentAuditContext,
  (typeof AGENT_AUDIT_REQUIRED_FIELDS)[number]
>;

// Exhaustive over those members: one the interface gains is a missing property
// here, one it drops an excess property. `Object.keys` preserves the literal's
// insertion order, which is the order the copy below writes the fields in.
const AGENT_AUDIT_OPTIONAL_FIELD_SET: Record<AgentAuditOptionalField, true> = {
  tenantId: true,
  runId: true,
  threadId: true,
  resourceId: true,
  principalKind: true,
  principalId: true,
  purpose: true,
  delegatedBy: true,
};

const AGENT_AUDIT_OPTIONAL_FIELDS = Object.keys(
  AGENT_AUDIT_OPTIONAL_FIELD_SET,
) as readonly AgentAuditOptionalField[];

const AGENT_AUDIT_CONTEXT_KEYS = {
  agentId: true,
  entryPath: true,
  ...AGENT_AUDIT_OPTIONAL_FIELD_SET,
} satisfies Record<keyof AgentAuditContext, true>;

interface AgentAuditContextRead {
  context?: AgentAuditContext;
  malformed: boolean;
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0;
}

function readAgentAuditContext(
  requestContext: RequestContext | undefined,
): AgentAuditContextRead {
  const value: unknown = requestContext?.get(AGENT_AUDIT_CONTEXT_KEY);
  if (value === undefined) return { malformed: false };
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return { malformed: true };
  }
  try {
    const candidate = value as Record<string, unknown>;
    let malformed =
      unknownFieldOf(candidate, AGENT_AUDIT_CONTEXT_KEYS) !== undefined;
    const agentId = candidate.agentId;
    const entryPath = candidate.entryPath;
    if (!isNonEmptyString(agentId) || !isNonEmptyString(entryPath)) {
      return { malformed: true };
    }
    const context: AgentAuditContext = {
      agentId,
      entryPath,
    };
    for (const field of AGENT_AUDIT_OPTIONAL_FIELDS) {
      const fieldValue = candidate[field];
      if (isNonEmptyString(fieldValue)) {
        context[field] = fieldValue;
      } else if (fieldValue !== undefined) {
        malformed = true;
      }
    }
    return { context, malformed };
  } catch {
    return { malformed: true };
  }
}

/**
 * Read only the documented scalar fields from trusted request context.
 *
 * Unknown properties are not copied, so prompts, tool inputs, URLs, secrets,
 * and model output cannot reach audit detail through this correlation seam.
 * An optional field that is not a non-empty string is not copied either.
 */
export function agentAuditContextFromRequestContext(
  requestContext: RequestContext | undefined,
): AgentAuditContext | undefined {
  return readAgentAuditContext(requestContext).context;
}

/**
 * @internal The error event an entry boundary records when request context
 * carries a `breakwater.auditContext` that is not an object, lacks a valid
 * `agentId` or `entryPath`, has a present optional field that is not a
 * non-empty string, or has a field {@link AgentAuditContext} does not declare.
 * Such a value loses correlation, and the event keeps that loss from passing
 * silently; the boundary still decides as it would without it. `undefined`
 * when the key is absent or well formed.
 */
export function malformedAgentAuditContextEvent(
  requestContext: RequestContext | undefined,
  resource: string,
  actor: Actor | null,
): Omit<AuditEvent, 'timestamp'> | undefined {
  const read = readAgentAuditContext(requestContext);
  if (!read.malformed) return undefined;
  return {
    actor,
    action: 'audit.context',
    resource,
    decision: 'error',
    reason: `request context '${AGENT_AUDIT_CONTEXT_KEY}' is malformed`,
    ...(read.context === undefined ? {} : { detail: { ...read.context } }),
  };
}

/**
 * Merge trusted correlation with boundary-specific detail.
 *
 * Trusted correlation wins if names collide so boundary-provided detail cannot
 * spoof the host-derived run, thread, resource, deployment, or principal.
 *
 * @internal
 */
export function agentAuditDetail(
  requestContext: RequestContext | undefined,
  detail?: Record<string, unknown>,
): Record<string, unknown> | undefined {
  const correlation = agentAuditContextFromRequestContext(requestContext);
  if (!correlation) return detail;
  return { ...detail, ...correlation };
}

/** Structured record emitted by a breakwater enforcement boundary. */
export interface AuditEvent {
  /** ISO 8601 */
  timestamp: string;
  /** Actor attributed to the decision, or `null` when none was resolved. */
  actor: Actor | null;
  /** Dotted verb, e.g. 'agent.input.authorize' */
  action: string;
  /** What was gated, e.g. the processor id */
  resource: string;
  /** 'error' = the gate itself failed (evaluator/getActor threw), not a denial. */
  decision: 'allowed' | 'denied' | 'error';
  decisionCode?: ConnectorDecisionCode | AgentDecisionCode;
  retryable?: boolean;
  policyKind?: ConnectorPolicyName;
  /** Bundle applied at the boundary that recorded this decision. */
  policyBundle?: PolicyBundleMetadata;
  /** Human-readable decision or failure reason. */
  reason?: string;
  /** Additional structured fields supplied by the emitting boundary. */
  detail?: Record<string, unknown>;
}

/** Destination for one synchronous or asynchronous audit event. */
export type AuditSink = (event: AuditEvent) => void | Promise<void>;

/** Configuration for `AuditLogger`. */
export interface AuditLoggerOptions {
  /**
   * Optional external destination. The logger buffers records regardless. A
   * present value must be a function.
   */
  sink?: AuditSink;
  /**
   * Sink failures must not break the agent path; surface them here instead. A
   * present value must be a function.
   */
  onSinkError?: (error: unknown, event: AuditEvent) => void;
  /**
   * In-memory ring buffer capacity. Oldest events drop first. Default 1000. A
   * present value must be a non-negative safe integer.
   */
  maxBuffered?: number;
  /** Optional recorder for durability counters. Recorder failures are isolated. */
  metrics?: MetricsRecorder;
}

const AUDIT_LOGGER_OPTION_KEYS = {
  sink: true,
  onSinkError: true,
  maxBuffered: true,
  metrics: true,
} satisfies Record<keyof AuditLoggerOptions, true>;

/** Audit retention and sink delivery snapshot for one logger. */
export interface AuditLoggerStats {
  /** Events accepted over the lifetime of this logger. */
  recorded: number;
  /** Events currently retained in memory. */
  buffered: number;
  /** Lifetime evictions due to buffer capacity. */
  evicted: number;
  /** Sink invocations that have yet to complete. */
  sinkPending: number;
  /** Lifetime sink invocations that returned or fulfilled successfully. */
  sinkSucceeded: number;
  /** Lifetime sink invocations that threw or rejected. */
  sinkFailed: number;
  /** Milliseconds since the oldest pending invocation started, or zero when idle. */
  oldestPendingAgeMs: number;
}

/** In-memory audit ring buffer with an optional failure-isolated sink. */
export class AuditLogger {
  readonly #sink?: AuditSink;
  readonly #onSinkError?: (error: unknown, event: AuditEvent) => void;
  readonly #maxBuffered: number;
  readonly #metrics?: MetricsRecorder;
  readonly #sinkPending = new Set<{ startedAt: number }>();
  #buffer: AuditEvent[] = [];
  #recorded = 0;
  #evicted = 0;
  #sinkSucceeded = 0;
  #sinkFailed = 0;

  constructor(options: AuditLoggerOptions = {}) {
    assertKnownFields(
      'AuditLogger: options',
      options,
      AUDIT_LOGGER_OPTION_KEYS,
    );
    // A sink that is not a function would count as external while every
    // record it should export is dropped.
    for (const field of ['sink', 'onSinkError'] as const) {
      const callback: unknown = options[field];
      if (callback !== undefined && typeof callback !== 'function') {
        throw new TypeError(
          `AuditLogger: ${field} must be a function when provided (got ${describeEntry(callback)})`,
        );
      }
    }
    this.#sink = options.sink;
    this.#onSinkError = options.onSinkError;
    this.#metrics = options.metrics;
    this.#maxBuffered = readNumberInRange(
      'AuditLogger: maxBuffered',
      options.maxBuffered ?? 1000,
      (capacity) => Number.isSafeInteger(capacity) && capacity >= 0,
      'a non-negative safe integer',
    );
  }

  /** @internal Report a thrown record to the configured audit failure observer. */
  static recordWithErrorReporting(
    audit: AuditLogger | undefined,
    event: Omit<AuditEvent, 'timestamp'>,
  ): void {
    try {
      audit?.record(event);
    } catch (error) {
      if (audit && #onSinkError in audit && audit.#onSinkError) {
        audit.#reportSinkError(error, {
          timestamp: new Date().toISOString(),
          ...event,
        });
      } else {
        console.warn('Breakwater: audit record failed');
      }
    }
  }

  /** @internal Stamp one boundary's events without changing a shared logger. */
  static forPolicyBundle(
    audit: AuditLogger,
    policyBundle: PolicyBundleMetadata,
  ): AuditLogger {
    const record = audit.record.bind(audit);
    const scoped = new AuditLogger({
      onSinkError:
        #onSinkError in audit && audit.#onSinkError
          ? (error, event) =>
              audit.#reportSinkError(error, { ...event, policyBundle })
          : undefined,
    });
    scoped.record = (event) => record({ ...event, policyBundle });
    return scoped;
  }

  /** Stamp, buffer, and optionally export an audit event. */
  record(event: Omit<AuditEvent, 'timestamp'>): AuditEvent {
    const stamped: AuditEvent = {
      timestamp: new Date().toISOString(),
      ...event,
    };
    this.#recorded += 1;
    this.#buffer.push(stamped);
    const overflow = this.#buffer.length - this.#maxBuffered;
    if (overflow > 0) {
      this.#buffer.splice(0, overflow);
      this.#evicted += overflow;
    }
    this.#incrementMetric('breakwater.audit.recorded');
    if (overflow > 0) this.#incrementMetric('breakwater.audit.evicted');
    if (this.#sink) {
      const pending = { startedAt: Date.now() };
      this.#sinkPending.add(pending);
      const fail = (error: unknown): void => {
        this.#settleSink(pending, 'failed');
        this.#reportSinkError(error, stamped);
      };
      try {
        const result = this.#sink(stamped);
        if (result === undefined) {
          this.#settleSink(pending, 'succeeded');
        } else {
          void Promise.resolve(result).then(
            () => this.#settleSink(pending, 'succeeded'),
            fail,
          );
        }
      } catch (error) {
        fail(error);
      }
    }
    return stamped;
  }

  #settleSink(
    pending: { startedAt: number },
    outcome: 'succeeded' | 'failed',
  ): void {
    this.#sinkPending.delete(pending);
    if (outcome === 'succeeded') this.#sinkSucceeded += 1;
    else this.#sinkFailed += 1;
    this.#incrementMetric(`breakwater.audit.sink.${outcome}`);
  }

  #incrementMetric(name: string): void {
    if (!this.#metrics) return;
    try {
      Promise.resolve(this.#metrics.increment(name)).catch(() => {});
    } catch {}
  }

  #reportSinkError(error: unknown, event: AuditEvent): void {
    try {
      Promise.resolve(this.#onSinkError?.(error, event)).catch(() => {});
    } catch {}
  }

  /** Return a snapshot of the currently buffered events. */
  events(): readonly AuditEvent[] {
    return [...this.#buffer];
  }

  /** Return current buffer and delivery counts alongside lifetime totals. */
  stats(): AuditLoggerStats {
    const oldest = this.#sinkPending.values().next().value;
    return {
      recorded: this.#recorded,
      buffered: this.#buffer.length,
      evicted: this.#evicted,
      sinkPending: this.#sinkPending.size,
      sinkSucceeded: this.#sinkSucceeded,
      sinkFailed: this.#sinkFailed,
      oldestPendingAgeMs: oldest
        ? Math.max(0, Date.now() - oldest.startedAt)
        : 0,
    };
  }

  /** Whether this logger exports records beyond its in-memory ring buffer. */
  hasExternalSink(): boolean {
    return typeof this.#sink === 'function';
  }

  /** Remove every buffered event without changing the configured sink. */
  clear(): void {
    this.#buffer = [];
  }
}

/** Result of checking a logger's audit export configuration and history. */
export type AuditDurabilityHealth = 'ok' | 'degraded' | 'missing-sink';

/**
 * Check for a required sink, failed deliveries, or evictions without a sink.
 * The result reflects the lifetime of the logger. Use {@link AuditLogger.stats}
 * to assess pending deliveries against a host-defined age or count limit.
 */
export function auditDurabilityHealth(
  logger: AuditLogger,
  { requireExternalSink = false }: { requireExternalSink?: boolean } = {},
): AuditDurabilityHealth {
  const hasSink = logger.hasExternalSink();
  if (requireExternalSink && !hasSink) return 'missing-sink';
  const { sinkFailed, evicted } = logger.stats();
  if (sinkFailed > 0 || (!hasSink && evicted > 0)) return 'degraded';
  return 'ok';
}

/** Counters/histograms sink — any metrics client (StatsD, Prometheus push, OTel) can implement this. */
export interface MetricsRecorder {
  /** Increment a named counter with optional string tags. */
  increment(name: string, tags?: Record<string, string>): void;
  /** Observe a numeric value for a named metric with optional string tags. */
  observe(name: string, value: number, tags?: Record<string, string>): void;
}

/**
 * Adapts every AuditEvent onto a MetricsRecorder: `breakwater.audit.decision`
 * increments with `{action, decision}` tags — denials, tripwires
 * (`decision: 'error'`), rate-limit rejections, escalations, and SLA
 * breaches all become queryable via those two dimensions without enumerating
 * actions. When `event.detail?.durationSeconds` is a finite number, it also
 * observes `breakwater.audit.duration_seconds` with a `{action}` tag — a
 * generic convention any emitter can adopt (this module does not emit one
 * itself). No Mastra-tracing duplication: counters/histograms over audit
 * events only, never spans.
 *
 * Never throws on a missing, absent, or malformed `detail` — a non-number,
 * NaN, Infinity, or NEGATIVE `durationSeconds` simply skips the observe call
 * (a duration histogram must stay non-negative; cross-isolate clock skew can
 * stamp a decide before its create, and that skew is not a duration).
 *
 * `metrics` must be an object whose `increment` and `observe` are functions:
 * the returned sink counts as external wherever a logger holds it, so one that
 * could export nothing is refused when it is built.
 */
export function metricsAuditSink(metrics: MetricsRecorder): AuditSink {
  if (
    (typeof metrics !== 'object' && typeof metrics !== 'function') ||
    metrics === null
  ) {
    throw new TypeError(
      `metricsAuditSink: metrics must be an object with increment and observe functions (got ${describeEntry(metrics)})`,
    );
  }
  const increment: unknown = metrics.increment;
  const observe: unknown = metrics.observe;
  for (const [member, value] of [
    ['increment', increment],
    ['observe', observe],
  ] as const) {
    if (typeof value !== 'function') {
      throw new TypeError(
        `metricsAuditSink: metrics.${member} must be a function (got ${describeEntry(value)})`,
      );
    }
  }
  const recordDecision = increment as MetricsRecorder['increment'];
  const recordDuration = observe as MetricsRecorder['observe'];
  return (event: AuditEvent): void => {
    recordDecision.call(metrics, 'breakwater.audit.decision', {
      action: event.action,
      decision: event.decision,
    });
    const duration = event.detail?.durationSeconds;
    if (
      typeof duration === 'number' &&
      Number.isFinite(duration) &&
      duration >= 0
    ) {
      recordDuration.call(
        metrics,
        'breakwater.audit.duration_seconds',
        duration,
        { action: event.action },
      );
    }
  };
}

/**
 * Fans one event out to every sink. Each sink runs even if an earlier one
 * throws: a sink's SYNCHRONOUS throw is caught and isolated so the rest still
 * run, and every collected sync error is rethrown together — after all sinks
 * have run — as one AggregateError, so AuditLogger.record's existing
 * try/catch -> onSinkError still surfaces them (matching the containment a
 * single sink already gets).
 *
 * A sink MAY return a promise. Every such promise is collected and awaited
 * via Promise.allSettled rather than Promise.all: allSettled always waits
 * for every pending sink to SETTLE (fulfilled or rejected) before this
 * function's own returned promise resolves, so one async sink rejecting
 * early never short-circuits — and therefore never hides — a later sink's
 * failure the way Promise.all's reject-on-first-rejection would. Every
 * pending promise still gets a handler attached (via allSettled itself, not
 * a hand-rolled per-promise .catch), so nothing is ever left as an unhandled
 * rejection — including the sync-throw-plus-pending-promises case: sync
 * errors collected during the loop are merged with any async rejections
 * once every pending promise has settled, and the combined AggregateError
 * (if any) is thrown from the returned promise. When no sink returned a
 * promise, the sync errors (if any) are thrown immediately and the function
 * returns void synchronously, keeping AuditLogger.record's plain sync
 * try/catch path for an all-sync sink set.
 *
 * At least one sink is required, and every sink must be a function: the
 * combined sink counts as external wherever a logger holds it, so one that
 * could export nothing is refused when it is built.
 */
export function combineAuditSinks(
  ...configuredSinks: readonly AuditSink[]
): AuditSink {
  const sinks = readFrozenList(
    'combineAuditSinks: sinks',
    configuredSinks,
    (entry, index) => {
      if (typeof entry !== 'function') {
        throw new TypeError(
          `combineAuditSinks: sinks entry ${index} must be a function (got ${Array.isArray(entry) ? 'an array' : describeEntry(entry)})`,
        );
      }
      return entry as AuditSink;
    },
    true,
  );
  return (event: AuditEvent): void | Promise<void> => {
    const syncErrors: unknown[] = [];
    const pending: Promise<void>[] = [];
    for (const sink of sinks) {
      try {
        const result = sink(event);
        if (result instanceof Promise) pending.push(result);
      } catch (error) {
        syncErrors.push(error);
      }
    }
    if (pending.length === 0) {
      if (syncErrors.length > 0) {
        throw new AggregateError(
          syncErrors,
          'combineAuditSinks: one or more sinks failed',
        );
      }
      return;
    }
    return Promise.allSettled(pending).then((results) => {
      const errors = [...syncErrors];
      for (const result of results) {
        if (result.status === 'rejected') errors.push(result.reason);
      }
      if (errors.length > 0) {
        throw new AggregateError(
          errors,
          'combineAuditSinks: one or more sinks failed',
        );
      }
    });
  };
}
