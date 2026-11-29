// SPDX-License-Identifier: Apache-2.0

import { describe, expect, it } from 'vitest';
import { AuditLogger } from '../audit/index.js';
import { tenantIsolation } from '../policy-engine/index.js';
import { manifest, noEgress } from './egress-conformance.fixtures.js';
import {
  type ConnectorConfig,
  connectorInventory,
  connectorPolicyDrift,
  createConnector,
  InMemoryIdempotencyStore,
  InMemoryRateLimitStore,
  validateConnectorPosture,
} from './index.js';

function fixture(
  options: Pick<
    ConnectorConfig,
    'id' | 'permissions' | 'policies' | 'dryRunExecute'
  >,
) {
  return createConnector({
    ...options,
    description: 'Inventory fixture',
    execute: async () => ({}),
  });
}

describe('connectorInventory', () => {
  it('reports a read connector without treating an unused store as active', () => {
    const connector = fixture({
      id: 'vendor.read',
      permissions: manifest,
      policies: { idempotencyStore: new InMemoryIdempotencyStore() },
    });

    expect(connectorInventory([connector])).toEqual([
      {
        id: 'vendor.read',
        sideEffect: 'read',
        egress: ['api.vendor.example'],
        egressEnforcement: 'enforced',
        requiresApproval: false,
        declaresApproval: false,
        hasIdempotencyStore: false,
        dryRun: false,
        rateLimit: undefined,
        hasExternalAuditSink: false,
        background: false,
        requiresIsolationScope: false,
      },
    ]);
  });

  it('reports the configured controls on a write connector', () => {
    const connector = fixture({
      id: 'vendor.write',
      permissions: {
        ...manifest,
        sideEffect: 'write',
        idempotencyKey: true,
        dryRun: true,
        rateLimit: '10/min',
      },
      policies: {
        writePermissions: { requireApproval: ['vendor.*'] },
        idempotencyStore: new InMemoryIdempotencyStore(),
        idempotencyKeyMigration: 'legacy-writers-drained',
        rateLimitStore: new InMemoryRateLimitStore(),
        evaluators: [tenantIsolation({ name: 'scope-required' })],
      },
      dryRunExecute: async () => ({}),
    });

    expect(connectorInventory([connector])).toMatchObject([
      {
        sideEffect: 'write',
        requiresApproval: true,
        declaresApproval: false,
        hasIdempotencyStore: true,
        dryRun: true,
        rateLimit: '10/min',
        requiresIsolationScope: true,
      },
    ]);
  });

  it('reports default approval and egress posture on a destructive connector', () => {
    const connector = fixture({
      id: 'vendor.delete',
      permissions: {
        ...noEgress,
        sideEffect: 'destructive',
        egressEnforcement: undefined,
      },
    });

    expect(connectorInventory([connector])).toMatchObject([
      {
        sideEffect: 'destructive',
        egress: [],
        egressEnforcement: 'declaration-only',
        requiresApproval: true,
        declaresApproval: false,
      },
    ]);
  });

  it('reports a read connector that opts in to background execution', () => {
    const connector = fixture({
      id: 'vendor.background',
      permissions: { ...manifest, background: true },
    });

    expect(connectorInventory([connector])).toMatchObject([
      { sideEffect: 'read', background: true },
    ]);
  });

  it('freezes the inventory, its rows, and their egress lists', () => {
    const connector = fixture({ id: 'vendor.read', permissions: manifest });
    const rows = connectorInventory([connector]);

    expect(Object.isFrozen(rows)).toBe(true);
    expect(rows.map(Object.isFrozen)).toEqual([true]);
    expect(rows.map(({ egress }) => Object.isFrozen(egress))).toEqual([true]);
  });
});

describe('validateConnectorPosture', () => {
  it.each([
    'write',
    'destructive',
  ] as const)('fails a %s connector with no active idempotency store', (sideEffect) => {
    const connector = fixture({
      id: 'vendor.change',
      permissions: { ...manifest, sideEffect, requiresApproval: true },
    });

    expect(
      validateConnectorPosture(connectorInventory([connector])).failures,
    ).toEqual([
      { connectorId: 'vendor.change', code: 'MISSING_IDEMPOTENCY_STORE' },
    ]);
  });

  it('fails a write inventory row when its declared approval is not enforced', () => {
    const connector = fixture({
      id: 'vendor.change',
      permissions: {
        ...manifest,
        sideEffect: 'write',
        requiresApproval: true,
        idempotencyKey: true,
      },
      policies: {
        idempotencyStore: new InMemoryIdempotencyStore(),
        idempotencyKeyMigration: 'legacy-writers-drained',
      },
    });
    const rows = connectorInventory([connector]).map((row) => ({
      ...row,
      requiresApproval: false,
    }));

    expect(validateConnectorPosture(rows).failures).toEqual([
      { connectorId: 'vendor.change', code: 'MISSING_REQUIRED_APPROVAL' },
    ]);
  });

  it.each([
    { code: 'EMPTY_EGRESS', permissions: noEgress },
    {
      code: 'UNGUARDED_EGRESS',
      permissions: { ...manifest, egressEnforcement: 'declaration-only' },
    },
  ] as const)('fails a connector with $code', ({ code, permissions }) => {
    const connector = fixture({ id: 'vendor.read', permissions });

    expect(
      validateConnectorPosture(connectorInventory([connector])).failures,
    ).toEqual([{ connectorId: 'vendor.read', code }]);
  });

  it.each([
    { code: 'MISSING_DRY_RUN', dryRun: false },
    { code: 'MISSING_RATE_LIMIT', rateLimited: false },
    { code: 'MISSING_AUDIT_SINK', externalAuditSink: false },
  ])('warns without failing on $code', ({
    code,
    dryRun = true,
    rateLimited = true,
    externalAuditSink = true,
  }) => {
    const connector = fixture({
      id: 'vendor.read',
      permissions: {
        ...manifest,
        dryRun,
        rateLimit: rateLimited ? '10/min' : undefined,
      },
      policies: {
        audit: new AuditLogger(externalAuditSink ? { sink: () => {} } : {}),
        rateLimitStore: new InMemoryRateLimitStore(),
      },
      dryRunExecute: dryRun ? async () => ({}) : undefined,
    });

    expect(validateConnectorPosture(connectorInventory([connector]))).toEqual({
      failures: [],
      warnings: [{ connectorId: 'vendor.read', code }],
    });
  });
});

describe('connectorPolicyDrift', () => {
  it('reports the row with a host outside the organization allowlist', () => {
    const approved = fixture({
      id: 'vendor.read',
      permissions: { ...manifest, egress: ['API.VENDOR.EXAMPLE.'] },
    });
    const outside = fixture({
      id: 'vendor.read-other',
      permissions: {
        ...manifest,
        egress: ['api.vendor.example', 'other.example'],
      },
    });
    const rows = connectorInventory([approved, outside]);

    expect(
      connectorPolicyDrift(rows, { allowedHosts: ['*.vendor.example'] }),
    ).toEqual([expect.objectContaining({ id: 'vendor.read-other' })]);
  });
});
