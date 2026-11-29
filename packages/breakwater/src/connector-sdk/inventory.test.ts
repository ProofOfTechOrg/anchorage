// SPDX-License-Identifier: Apache-2.0

import { describe, expect, it } from 'vitest';
import { tenantIsolation } from '../policy-engine/index.js';
import { manifest, noEgress } from './egress-conformance.fixtures.js';
import {
  type ConnectorConfig,
  connectorInventory,
  createConnector,
  InMemoryIdempotencyStore,
  InMemoryRateLimitStore,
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
