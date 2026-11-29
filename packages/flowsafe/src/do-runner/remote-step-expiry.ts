// SPDX-License-Identifier: Apache-2.0

import type {
  RemoteStepExpirySweepResult,
  RemoteStepJournal,
} from './remote-step-journal.js';

export function createRemoteStepExpirySweep({
  journal,
  limit = 16,
}: {
  journal: RemoteStepJournal;
  limit?: number;
}): () => Promise<RemoteStepExpirySweepResult> {
  return () => journal.settleExpiredInvocations({ limit });
}
