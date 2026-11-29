// SPDX-License-Identifier: Apache-2.0

import { resolve } from 'node:path';
import process from 'node:process';
import { pathToFileURL } from 'node:url';
import {
  connectorInventory,
  connectorPolicyDrift,
  validateConnectorPosture,
} from '@proofoftech/breakwater/connector-sdk';

const [, , modulePath, ...allowedHosts] = process.argv;

if (!modulePath) {
  console.error(
    'Usage: node connector-posture.mjs <module exporting connectors> [allowed-host ...]',
  );
  process.exitCode = 1;
} else {
  const { connectors } = await import(pathToFileURL(resolve(modulePath)).href);
  const rows = connectorInventory(connectors);
  const { failures, warnings } = validateConnectorPosture(rows);
  const drift = connectorPolicyDrift(rows, { allowedHosts });

  console.log(JSON.stringify({ failures, warnings, drift }, null, 2));
  if (failures.length > 0) process.exitCode = 1;
}
