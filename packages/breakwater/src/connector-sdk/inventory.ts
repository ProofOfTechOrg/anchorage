// SPDX-License-Identifier: Apache-2.0

import {
  assertEgressHostList,
  domainAllowed,
  normalizeDomain,
} from '../policy-engine/tool-policy.js';
import type {
  ConnectorEgressPosture,
  PermissionManifest,
} from './contracts.js';

/** Construction-time policy posture of a Breakwater connector. */
export interface ConnectorInventoryRow {
  readonly id: string;
  readonly sideEffect: PermissionManifest['sideEffect'];
  readonly egress: readonly string[];
  readonly egressEnforcement: ConnectorEgressPosture;
  /** Approval required by the manifest or the resolved write policy. */
  readonly requiresApproval: boolean;
  readonly declaresApproval: boolean;
  /** Whether execution uses an idempotency store. */
  readonly hasIdempotencyStore: boolean;
  /** Present for an active D1-backed idempotency store. */
  readonly knownDurableIdempotency?: true;
  readonly dryRun: boolean;
  readonly rateLimit: string | undefined;
  /** Whether the connector's audit logger has a configured external sink. */
  readonly hasExternalAuditSink: boolean;
  readonly background: boolean;
  /** Whether the built-in `tenantIsolation()` evaluator is registered. */
  readonly requiresIsolationScope: boolean;
}

const registrations = new WeakMap<
  object,
  { manifest: PermissionManifest; row: ConnectorInventoryRow }
>();

/** @internal */
export function registerConnectorInventory(
  connector: object,
  manifest: PermissionManifest & { egress: readonly string[] },
  posture: Pick<
    ConnectorInventoryRow,
    | 'id'
    | 'egressEnforcement'
    | 'requiresApproval'
    | 'hasIdempotencyStore'
    | 'knownDurableIdempotency'
    | 'hasExternalAuditSink'
    | 'requiresIsolationScope'
  >,
): void {
  const row = Object.freeze({
    ...posture,
    sideEffect: manifest.sideEffect,
    egress: manifest.egress,
    declaresApproval: manifest.requiresApproval === true,
    dryRun: manifest.dryRun === true,
    rateLimit: manifest.rateLimit,
    background: manifest.background === true,
  });
  registrations.set(connector, { manifest, row });
}

/** Manifest a connector was created with (undefined for plain tools). */
export function connectorManifest(
  tool: object,
): PermissionManifest | undefined {
  return registrations.get(tool)?.manifest;
}

/** Resolved egress posture; `undefined` for a tool createConnector did not build. */
export function connectorEgressPosture(
  tool: object,
): ConnectorEgressPosture | undefined {
  return registrations.get(tool)?.row.egressEnforcement;
}

/**
 * Read a frozen inventory in input order.
 * @throws TypeError if this copy of Breakwater did not create a supplied tool.
 */
export function connectorInventory(
  connectors: Iterable<object>,
): readonly ConnectorInventoryRow[] {
  const rows: ConnectorInventoryRow[] = [];
  for (const connector of connectors) {
    const registration = registrations.get(connector);
    if (registration === undefined) {
      throw new TypeError(
        'connectorInventory requires connectors created by this copy of createConnector()',
      );
    }
    rows.push(registration.row);
  }
  return Object.freeze(rows);
}

/** A missing control in a connector's declared or resolved posture. */
export interface ConnectorPostureFinding {
  readonly connectorId: string;
  readonly code:
    | 'MISSING_IDEMPOTENCY_STORE'
    | 'MISSING_REQUIRED_APPROVAL'
    | 'EMPTY_EGRESS'
    | 'UNGUARDED_EGRESS'
    | 'MISSING_DRY_RUN'
    | 'MISSING_RATE_LIMIT'
    | 'MISSING_AUDIT_SINK';
}

/** Security failures and advisory warnings in connector inventory order. */
export interface ConnectorPostureReport {
  readonly failures: readonly ConnectorPostureFinding[];
  readonly warnings: readonly ConnectorPostureFinding[];
}

/**
 * Check construction-time posture. The empty-egress check also applies to
 * connectors that use platform bindings. The audit check reports whether an
 * external sink is configured. Verify durable delivery separately.
 */
export function validateConnectorPosture(
  rows: readonly ConnectorInventoryRow[],
): ConnectorPostureReport {
  const failures: ConnectorPostureFinding[] = [];
  const warnings: ConnectorPostureFinding[] = [];
  for (const row of rows) {
    const connectorId = row.id;
    if (row.sideEffect === 'write' || row.sideEffect === 'destructive') {
      if (!row.hasIdempotencyStore) {
        failures.push({ connectorId, code: 'MISSING_IDEMPOTENCY_STORE' });
      }
      if (row.declaresApproval && !row.requiresApproval) {
        failures.push({ connectorId, code: 'MISSING_REQUIRED_APPROVAL' });
      }
    }
    if (row.egress.length === 0) {
      failures.push({ connectorId, code: 'EMPTY_EGRESS' });
    }
    if (row.egressEnforcement !== 'enforced') {
      failures.push({ connectorId, code: 'UNGUARDED_EGRESS' });
    }
    if (!row.dryRun) {
      warnings.push({ connectorId, code: 'MISSING_DRY_RUN' });
    }
    if (row.rateLimit === undefined) {
      warnings.push({ connectorId, code: 'MISSING_RATE_LIMIT' });
    }
    if (!row.hasExternalAuditSink) {
      warnings.push({ connectorId, code: 'MISSING_AUDIT_SINK' });
    }
  }
  return { failures, warnings };
}

/** Return rows with an egress declaration outside the organization allowlist. */
export function connectorPolicyDrift(
  rows: readonly ConnectorInventoryRow[],
  { allowedHosts }: { allowedHosts: readonly string[] },
): readonly ConnectorInventoryRow[] {
  const allowed = assertEgressHostList(
    'connectorPolicyDrift: allowedHosts',
    allowedHosts,
    (entry) =>
      `connectorPolicyDrift: allowed host '${entry}' must be a bare hostname or wildcard`,
  ).map(normalizeDomain);

  return rows.filter((row) =>
    row.egress.some((host) => !domainAllowed(normalizeDomain(host), allowed)),
  );
}
