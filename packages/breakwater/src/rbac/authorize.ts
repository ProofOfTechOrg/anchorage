// SPDX-License-Identifier: Apache-2.0

import type { RequestContext } from '@mastra/core/request-context';

import {
  type AgentDecisionCode,
  agentDecisionReason,
} from '../agent-decision.js';
import {
  AuditLogger,
  agentAuditDetail,
  malformedAgentAuditContextEvent,
} from '../audit/index.js';
import type { Actor, Role } from './actor.js';
import { PRINCIPAL_KINDS, type PrincipalKind } from './principal.js';

const ACTOR_LOOKUP_FAILED = 'actor lookup failed';

interface ActorFields {
  readonly id: unknown;
  readonly role: unknown;
  readonly kind: unknown;
}

/** Whether an actor ID is nonempty and has no surrounding whitespace or C0/C1 controls. */
export function isNormalizedActorId(id: string): boolean {
  if (id.length === 0 || id !== id.trim()) return false;
  for (const character of id) {
    const code = character.charCodeAt(0);
    if (code <= 0x1f || (code >= 0x7f && code <= 0x9f)) return false;
  }
  return true;
}

/**
 * Host authorization after the principal kind and role checks. Return a boolean
 * synchronously. A throw, Promise, or other non-boolean fails closed.
 */
export type ActorAuthorizationEvaluator = (input: {
  actor: Actor;
  resource: string;
  requestContext: RequestContext | undefined;
}) => boolean;

// Each field is read once, so a later check cannot see a different value.
function actorFieldsOf(value: unknown): ActorFields | undefined {
  if (!value || typeof value !== 'object') return undefined;
  const { id, role, kind } = value as Partial<ActorFields>;
  return { id, role, kind };
}

function isDeclaredKind(kind: unknown): kind is PrincipalKind | undefined {
  return (
    kind === undefined || (PRINCIPAL_KINDS as readonly unknown[]).includes(kind)
  );
}

export interface ActorAuthorizationOptions {
  allowedRoles: readonly Role[];
  /**
   * Required, because both call sites normalize it through
   * `assertPrincipalKinds` first. A default here would be a second place the
   * human-only policy could drift from that one.
   */
  allowedPrincipalKinds: readonly PrincipalKind[];
  audit?: AuditLogger;
  resource: string;
  requestContext?: RequestContext;
  resolveActor: () => Actor | undefined;
  authorize?: ActorAuthorizationEvaluator;
  deny: (reason: string) => never;
}

/**
 * Resolve and authorize one actor, with identical audit behavior at processor
 * and direct-call boundaries.
 */
export function authorizeActor(options: ActorAuthorizationOptions): Actor {
  const malformedAuditContext = malformedAgentAuditContextEvent(
    options.requestContext,
    options.resource,
    null,
  );

  function recordMalformedAuditContext(): void {
    if (malformedAuditContext) {
      AuditLogger.recordWithErrorReporting(
        options.audit,
        malformedAuditContext,
      );
    }
  }

  function deny(
    code: AgentDecisionCode,
    deniedActor: Actor | null,
    reason: string,
    decision: 'denied' | 'error' = 'denied',
  ): never {
    const denialReason = agentDecisionReason(code);
    try {
      if (options.audit) {
        recordMalformedAuditContext();
        AuditLogger.recordWithErrorReporting(options.audit, {
          actor: deniedActor,
          action: 'agent.input.authorize',
          resource: options.resource,
          decision,
          decisionCode: code,
          reason,
          detail: agentAuditDetail(options.requestContext),
        });
      }
    } finally {
      // Mastra's durable preparation needs the denial tripwire to stop after an audit error.
      options.deny(denialReason);
    }
  }

  // A lookup that throws, a getter included, is denied rather than rethrown:
  // Mastra's durable preparation runs the model past an input processor's
  // error that is not a tripwire. The thrown value can carry the credential
  // being parsed, so the record and the reason stay static.
  let fields: ActorFields | undefined;
  try {
    fields = actorFieldsOf(options.resolveActor());
  } catch {
    deny('RBAC_ACTOR_LOOKUP_FAILED', null, ACTOR_LOOKUP_FAILED, 'error');
  }
  const id = fields?.id;
  const role = fields?.role;
  const declaredKind = fields?.kind;
  if (
    typeof id !== 'string' ||
    !isNormalizedActorId(id) ||
    typeof role !== 'string'
  ) {
    deny(
      'RBAC_ACTOR_MISSING',
      null,
      "no actor in request context (key 'breakwater.actor')",
    );
  }
  // Kind before role, and fail closed on an UNDECLARED kind: a host that has not
  // thought about automation must not have its human role allowlist quietly
  // answer a question about a scheduled job. An undeclared kind is not echoed,
  // since it can be any value a custom lookup returns.
  if (!isDeclaredKind(declaredKind)) {
    deny(
      'RBAC_PRINCIPAL_KIND_UNDECLARED',
      null,
      'principal kind is not declared',
    );
  }
  const actor: Actor = {
    id,
    role: role as Role,
    ...(declaredKind !== undefined ? { kind: declaredKind } : {}),
  };
  const allowedKinds = options.allowedPrincipalKinds;
  const kind = declaredKind ?? 'human';
  if (!allowedKinds.includes(kind)) {
    deny(
      'RBAC_PRINCIPAL_KIND_DENIED',
      actor,
      `principal kind '${kind}' is not in allowed kinds [${allowedKinds.join(', ')}]`,
    );
  }
  // Roles describe human authority, so they are authoritative only for humans.
  // An automated principal carries a role solely because `Actor.role` is
  // required; checking it here would mean either admitting whichever human role
  // the host projected, or forcing hosts to add that role to `allowedRoles` and
  // thereby admitting real humans holding it.
  if (kind === 'human' && !options.allowedRoles.includes(actor.role)) {
    deny(
      'RBAC_ROLE_DENIED',
      actor,
      `role '${actor.role}' is not in allowed roles [${options.allowedRoles.join(', ')}]`,
    );
  }
  const authorize = options.authorize;
  if (authorize !== undefined) {
    let decision: unknown;
    try {
      decision = authorize({
        actor: { ...actor },
        resource: options.resource,
        requestContext: options.requestContext,
      });
      if (decision !== null && typeof decision === 'object') {
        // Observe rejected promises without invoking arbitrary thenables.
        void Promise.prototype.then.call(decision, undefined, () => {});
      }
    } catch {
      decision = undefined;
    }
    if (decision !== true) {
      const denied = decision === false;
      deny(
        denied ? 'AUTHZ_PERMISSION_DENIED' : 'AUTHZ_EVALUATOR_FAILED',
        actor,
        denied ? 'authorization denied' : 'authorization evaluator failed',
        denied ? 'denied' : 'error',
      );
    }
  }
  recordMalformedAuditContext();
  options.audit?.record({
    actor,
    action: 'agent.input.authorize',
    resource: options.resource,
    decision: 'allowed',
    detail: agentAuditDetail(options.requestContext),
  });
  return actor;
}
