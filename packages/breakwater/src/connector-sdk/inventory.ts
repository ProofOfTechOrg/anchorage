// SPDX-License-Identifier: Apache-2.0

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
  readonly dryRun: boolean;
  readonly rateLimit: string | undefined;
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
