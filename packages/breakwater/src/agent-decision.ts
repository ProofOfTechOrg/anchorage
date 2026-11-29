// SPDX-License-Identifier: Apache-2.0

function decision<const P extends string, const R extends boolean>(
  policyKind: P,
  retryable: R,
) {
  return Object.freeze({ policyKind, retryable });
}

/** Stable classification for agent authorization and content policy decisions. */
export const AGENT_DECISIONS = Object.freeze({
  RBAC_ACTOR_MISSING: decision('rbac', false),
  RBAC_ACTOR_LOOKUP_FAILED: decision('rbac', true),
  RBAC_PRINCIPAL_KIND_UNDECLARED: decision('rbac', false),
  RBAC_PRINCIPAL_KIND_DENIED: decision('rbac', false),
  RBAC_ROLE_DENIED: decision('rbac', false),
  AUTHZ_PERMISSION_DENIED: decision('authorization', false),
  AUTHZ_EVALUATOR_FAILED: decision('authorization', true),
  POLICY_CONTENT_DENIED: decision('content-policy', false),
  POLICY_CLASSIFIER_FAILED_CLOSED: decision('content-policy', true),
  POLICY_EVALUATION_FAILED: decision('content-policy', true),
  POLICY_OUTPUT_UNCOVERED: decision('content-policy', false),
});

/** A machine-readable agent decision. */
export type AgentDecisionCode = keyof typeof AGENT_DECISIONS;

/** Fixed public messages for agent decisions. */
export const AGENT_DECISION_MESSAGES = Object.freeze({
  RBAC_ACTOR_MISSING: 'a caller identity is required',
  RBAC_ACTOR_LOOKUP_FAILED: 'the caller identity could not be resolved',
  RBAC_PRINCIPAL_KIND_UNDECLARED: 'the caller principal kind is unrecognized',
  RBAC_PRINCIPAL_KIND_DENIED:
    "the caller's principal kind is not allowed for this agent",
  RBAC_ROLE_DENIED: "the caller's role is not allowed for this agent",
  AUTHZ_PERMISSION_DENIED: 'the caller is not authorized for this agent',
  AUTHZ_EVALUATOR_FAILED: 'the caller authorization could not be evaluated',
  POLICY_CONTENT_DENIED: 'a content policy denied the request',
  POLICY_CLASSIFIER_FAILED_CLOSED:
    'a content classifier could not be evaluated',
  POLICY_EVALUATION_FAILED: 'a content policy could not be evaluated',
  POLICY_OUTPUT_UNCOVERED: 'no structured value reached the content policy',
} satisfies Record<AgentDecisionCode, string>);

/** Whether a value names an own member of the agent decision catalogue. */
export function isAgentDecisionCode(
  value: unknown,
): value is AgentDecisionCode {
  return typeof value === 'string' && Object.hasOwn(AGENT_DECISIONS, value);
}

/** Whether the same operation may be retried after its condition clears. */
export function agentDecisionRetryable(code: AgentDecisionCode): boolean {
  if (!isAgentDecisionCode(code)) {
    throw new TypeError('invalid agent decision code');
  }
  return AGENT_DECISIONS[code].retryable;
}

/** @internal */
export function agentDecisionReason(code: AgentDecisionCode): string {
  return `${code}: ${AGENT_DECISION_MESSAGES[code]}`;
}
