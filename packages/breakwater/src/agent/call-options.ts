// SPDX-License-Identifier: Apache-2.0

import type { RequestContext } from '@mastra/core/request-context';
import type { z } from 'zod';

/** Call options for unstructured guarded execution. */
export interface GuardedAgentCallOptions {
  /** Trusted context containing the authenticated actor and host correlation. */
  requestContext: RequestContext;
  /** Optional host-minted run identifier. */
  runId?: string;
  /**
   * Optional memory binding: the thread, as its id or an object holding only
   * its id, and the resource that owns it. Memory configuration and thread
   * fields such as metadata belong on the agent's `Memory`.
   */
  memory?: {
    readonly thread: string | { readonly id: string };
    readonly resource: string;
  };
  /** Optional caller cancellation signal. */
  abortSignal?: AbortSignal;
  structuredOutput?: undefined;
}

export type GuardedStructuredCallOptions = Omit<
  GuardedAgentCallOptions,
  'structuredOutput'
> & {
  /** Schema for a structured call on an opted-in agent. */
  structuredOutput?: { readonly schema: z.ZodType };
};
