// SPDX-License-Identifier: Apache-2.0

import { createRecordActionConnector } from '../src/agent.ts';

export const connectors = [
  createRecordActionConnector({
    prepare() {
      throw new Error('connector posture must not query D1');
    },
  }),
];
