// SPDX-License-Identifier: Apache-2.0

import type { MastraModelConfig } from '@mastra/core/llm';
import { RequestContext } from '@mastra/core/request-context';
import { describe, expect, it, vi } from 'vitest';

import {
  ACTOR_CONTEXT_KEY,
  AuditLogger,
  type ConnectorPolicies,
  compilePolicyBundle,
  connectorManifest,
  createConnector,
  createGuardedAgent,
  IDEMPOTENCY_KEY_CONTEXT_KEY,
  InMemoryIdempotencyStore,
  invokeConnector,
  migrateLegacyConnectorIdempotency,
  type PolicyBundleAgentInput,
  type PolicyBundleConnectorInput,
  type PolicyBundleInput,
  policyCoverage,
  policyDenialReason,
} from './index.js';

const metadata = {
  id: 'base',
  version: '1',
  issuedAt: '2030-01-01T00:00:00.000Z',
};

function agentPolicy(
  overrides: Partial<PolicyBundleAgentInput> = {},
): PolicyBundleAgentInput {
  return {
    id: 'assistant',
    allowedRoles: ['operator'],
    maxSteps: 2,
    toolChoice: 'none',
    policies: [
      { kind: 'deny-patterns', patterns: [/blocked/i] },
      { kind: 'max-text-length', maxChars: 100 },
    ],
    ...overrides,
  };
}

function connectorPolicy(
  overrides: Partial<PolicyBundleConnectorInput> = {},
): PolicyBundleConnectorInput {
  return {
    id: 'lookup',
    permissions: {
      sideEffect: 'read',
      egress: ['api.example.com'],
      egressEnforcement: 'enforced',
    },
    ...overrides,
  };
}

function agentWiring(audit: AuditLogger) {
  const model: MastraModelConfig = {
    specificationVersion: 'v2',
    provider: 'breakwater-test',
    modelId: 'no-model-call',
    supportedUrls: {},
    doGenerate: async () => {
      throw new Error('unexpected model call');
    },
    doStream: async () => {
      throw new Error('unexpected model call');
    },
  };
  return {
    id: 'assistant',
    name: 'Assistant',
    instructions: 'Answer the request.',
    model,
    audit,
  };
}

const connectorWiring = {
  id: 'lookup',
  description: 'Fetch a record.',
  execute: async () => 'ok',
};

describe('compilePolicyBundle', () => {
  it('hashes canonical declarations and declared code identities', async () => {
    function input(allow: boolean): PolicyBundleInput {
      const authorize = allow ? () => true : () => false;
      return {
        ...metadata,
        agents: [agentPolicy({ authorize })],
        connectors: [connectorPolicy(), connectorPolicy({ id: 'other' })],
        implementations: [
          { id: 'agent-authorize', version: '1', value: authorize },
        ],
      };
    }
    const original = await compilePolicyBundle(input(true));
    const recompiled = await compilePolicyBundle({
      ...input(false),
      connectors: [
        connectorPolicy({ id: 'other' }),
        connectorPolicy({
          permissions: {
            egressEnforcement: 'enforced',
            egress: ['api.example.com'],
            sideEffect: 'read',
          },
        }),
      ],
    });

    expect(original.hash).toMatch(/^[0-9a-f]{64}$/);
    expect(recompiled.hash).toBe(original.hash);
  });

  it('changes the hash when a declaration changes', async () => {
    const idempotencyStore = new InMemoryIdempotencyStore();
    const connector = connectorPolicy({
      policies: { idempotencyStore },
      permissions: {
        sideEffect: 'read',
        idempotencyKey: true,
        egress: ['api.example.com'],
        requiredPermissions: ['record.read'],
      },
    });
    const base = {
      ...metadata,
      agents: [agentPolicy()],
      connectors: [connector],
      implementations: [{ id: 'store', version: '1', value: idempotencyStore }],
    };
    const expected = (await compilePolicyBundle(base)).hash;
    const changes: Partial<PolicyBundleInput>[] = [
      { version: '2' },
      { agents: [agentPolicy({ allowedRoles: ['reviewer'] })] },
      { agents: [agentPolicy({ maxSteps: 3 })] },
      {
        agents: [
          agentPolicy({
            policies: [
              { kind: 'deny-patterns', patterns: [/blocked/] },
              { kind: 'max-text-length', maxChars: 100 },
            ],
          }),
        ],
      },
      {
        agents: [
          agentPolicy({
            policies: [
              { kind: 'deny-patterns', patterns: [/blocked/i] },
              { kind: 'max-text-length', maxChars: 101 },
            ],
          }),
        ],
      },
      {
        connectors: [
          {
            ...connector,
            permissions: {
              ...connector.permissions,
              egress: ['other.example.com'],
            },
          },
        ],
      },
      {
        connectors: [
          {
            ...connector,
            permissions: {
              ...connector.permissions,
              requiredPermissions: ['record.update'],
            },
          },
        ],
      },
      {
        implementations: [
          { id: 'store', version: '2', value: idempotencyStore },
        ],
      },
    ];
    for (const change of changes) {
      expect((await compilePolicyBundle({ ...base, ...change })).hash).not.toBe(
        expected,
      );
    }
  });

  it('validates connector and content declarations before construction', async () => {
    const badPattern = connectorPolicy({
      policies: { writePermissions: { requireApproval: ['bad pattern'] } },
    });
    await expect(
      compilePolicyBundle({ ...metadata, connectors: [badPattern] }),
    ).rejects.toThrow(/requireApproval/);
    const badHost = connectorPolicy({
      permissions: { sideEffect: 'read', egress: ['https://api.example.com'] },
    });
    await expect(
      compilePolicyBundle({ ...metadata, connectors: [badHost] }),
    ).rejects.toThrow(/egress/);
    const badAgent = agentPolicy({
      policies: [{ kind: 'max-text-length', maxChars: -1 }],
    });
    await expect(
      compilePolicyBundle({ ...metadata, agents: [badAgent] }),
    ).rejects.toThrow(/maxChars/);
  });

  it('refuses undeclared callbacks and stores', async () => {
    const authorize = () => true;
    await expect(
      compilePolicyBundle({
        ...metadata,
        agents: [agentPolicy({ authorize })],
      }),
    ).rejects.toThrow(/undeclared implementation.*authorize/);
    await expect(
      compilePolicyBundle({
        ...metadata,
        connectors: [
          connectorPolicy({
            policies: { idempotencyStore: new InMemoryIdempotencyStore() },
          }),
        ],
      }),
    ).rejects.toThrow(/undeclared implementation.*idempotencyStore/);
  });

  it('snapshots caller-owned declarations before returning the bundle', async () => {
    const egress = ['api.example.com'];
    const compiling = compilePolicyBundle({
      ...metadata,
      connectors: [
        connectorPolicy({ permissions: { sideEffect: 'read', egress } }),
      ],
    });
    egress[0] = 'other.example.com';
    const bundle = await compiling;
    const connector = createConnector({
      ...connectorWiring,
      policyBundle: bundle,
    });

    expect(Object.isFrozen(bundle)).toBe(true);
    expect(connectorManifest(connector)?.egress).toEqual(['api.example.com']);
    expect(Object.isFrozen(connectorManifest(connector)?.egress)).toBe(true);
  });

  it('keeps the bundled migration acknowledgement after source policies change', async () => {
    const store = new InMemoryIdempotencyStore();
    const policies: ConnectorPolicies = { idempotencyStore: store };
    const policyBundle = await compilePolicyBundle({
      ...metadata,
      connectors: [
        connectorPolicy({
          permissions: { sideEffect: 'read', idempotencyKey: true },
          policies,
        }),
      ],
      implementations: [{ id: 'store', version: '1', value: store }],
    });
    const connector = createConnector({ ...connectorWiring, policyBundle });

    policies.idempotencyKeyMigration = 'legacy-writers-drained';

    const requestContext = new RequestContext();
    requestContext.set(IDEMPOTENCY_KEY_CONTEXT_KEY, 'operation');
    await expect(
      invokeConnector(connector, {}, { requestContext }),
    ).rejects.toMatchObject({ code: 'IDEMPOTENCY_MIGRATION_REQUIRED' });
    await expect(
      migrateLegacyConnectorIdempotency(connector, {
        idempotencyKey: 'operation:legacy',
        expectedRecord: { result: 'legacy' },
      }),
    ).rejects.toThrow(/idempotencyKeyMigration/);
  });

  it('refuses ambiguous inline policy or missing target entries', async () => {
    const policyBundle = await compilePolicyBundle({
      ...metadata,
      agents: [agentPolicy()],
    });
    const conflictingWiring = {
      ...agentWiring(new AuditLogger()),
      policyBundle,
      allowedRoles: ['admin'] as const,
    };
    expect(() => createGuardedAgent(conflictingWiring)).toThrow(
      /allowedRoles.*bundle/,
    );
    expect(() => createConnector({ ...connectorWiring, policyBundle })).toThrow(
      /no compiled bundle policy/,
    );
  });
});

describe('bundle audit attribution', () => {
  it('stamps agent and connector decisions with the bound policy identity', async () => {
    const sink = vi.fn();
    const audit = new AuditLogger({ sink });
    const resolveActor = () => ({ id: 'actor', role: 'operator' as const });
    const policyBundle = await compilePolicyBundle({
      ...metadata,
      agents: [agentPolicy({ resolveActor })],
      connectors: [connectorPolicy()],
      implementations: [{ id: 'resolver', version: '1', value: resolveActor }],
    });
    const agent = createGuardedAgent({ ...agentWiring(audit), policyBundle });
    const connector = createConnector({
      ...connectorWiring,
      policyBundle,
      audit,
    });
    const requestContext = new RequestContext();

    const result = await agent.generate('blocked', { requestContext });
    expect(result.tripwire?.reason).toBe(
      policyDenialReason('deny-patterns', 'input'),
    );
    await expect(invokeConnector(connector, {})).resolves.toBe('ok');

    const stamp = { id: 'base', version: '1', hash: policyBundle.hash };
    expect(audit.events()).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          action: 'agent.input.authorize',
          decision: 'allowed',
          actor: { id: 'actor', role: 'operator' },
          policyBundle: stamp,
        }),
        expect.objectContaining({
          action: 'agent.input.policy',
          decision: 'denied',
          actor: { id: 'actor', role: 'operator' },
          policyBundle: stamp,
        }),
        expect.objectContaining({
          action: 'connector.execute',
          decisionCode: 'CONNECTOR_ALLOWED',
          policyBundle: stamp,
        }),
      ]),
    );
    expect(sink).toHaveBeenCalledWith(
      expect.objectContaining({ policyBundle: stamp }),
    );
  });

  it('keeps inline policy and audit behavior for unbundled construction', async () => {
    const audit = new AuditLogger();
    const policyBundle = await compilePolicyBundle({
      ...metadata,
      connectors: [connectorPolicy()],
    });
    createConnector({ ...connectorWiring, policyBundle, audit });
    const agent = createGuardedAgent({
      ...agentWiring(audit),
      allowedRoles: ['operator'],
      maxSteps: 2,
      policies: [],
      toolChoice: 'none',
    });
    const connector = createConnector({
      ...connectorWiring,
      permissions: { sideEffect: 'read' },
      policies: { audit },
    });
    const requestContext = new RequestContext();
    requestContext.set(ACTOR_CONTEXT_KEY, { id: 'actor', role: 'viewer' });

    await expect(agent.generate('hello', { requestContext })).rejects.toThrow(
      /RBAC_ROLE_DENIED/,
    );
    await expect(invokeConnector(connector, {})).resolves.toBe('ok');
    expect(audit.events().map(({ decisionCode }) => decisionCode)).toEqual([
      'RBAC_ROLE_DENIED',
      'CONNECTOR_ALLOWED',
    ]);
    expect(
      audit.events().some((event) => Object.hasOwn(event, 'policyBundle')),
    ).toBe(false);
  });
});

describe('policyCoverage', () => {
  it('reports an agent without mandatory RBAC or content checks', () => {
    const report = policyCoverage({
      agents: [{ agent: { id: 'raw' }, routeAuthorization: true }],
      connectors: [],
    });
    expect(report.agents).toEqual([
      {
        id: 'raw',
        hasRouteAuthorization: true,
        hasMandatoryRbac: false,
        hasMandatoryContentProcessor: false,
        hasContentPolicies: false,
        hasDurableAuditSink: false,
      },
    ]);
  });

  it('reports a write connector with uncovered idempotency, egress and audit', () => {
    const connector = createConnector({
      ...connectorWiring,
      permissions: { sideEffect: 'write', requiresApproval: true },
    });
    const report = policyCoverage({ agents: [], connectors: [{ connector }] });

    expect(report.connectors).toMatchObject([
      {
        id: 'lookup',
        sideEffect: 'write',
        requiresApproval: true,
        hasIdempotencyStore: false,
        hasDurableIdempotencyStore: false,
        egressEnforcement: 'declaration-only',
        egress: [],
        requiresIsolationScope: false,
        hasDurableAuditSink: false,
      },
    ]);
  });
});
