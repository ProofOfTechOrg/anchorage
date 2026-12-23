// SPDX-License-Identifier: Apache-2.0
// A Worker that needs only the guard imports this entry; the connector-sdk
// barrel loads @mastra/core at runtime.

export type {
  EgressCompletionRecord,
  EgressDecisionRecord,
  EgressDenial,
  EgressFetchBase,
  EgressFetchOptions,
  EgressGuardedFetch,
  EgressGuardMetadata,
  EgressHopRecord,
  EgressRequestInit,
  EgressResponse,
  EgressResponseHeaders,
  EgressTerminalReason,
} from '../connector-sdk/egress-fetch.js';
export {
  EgressDeniedError,
  EgressGuardError,
  egressFetch,
} from '../connector-sdk/egress-fetch.js';
