// SPDX-License-Identifier: Apache-2.0

import type { Schedule, ScheduleUpdate } from '@mastra/core/storage';
import type { ApprovalRole } from '../approval-api/contract.js';
import type { ExecutionPrincipalKind } from '../approval-api/principal-identity.js';

export type ScheduleOverlapPolicy = 'allow' | 'skip' | 'queue_one';

export interface ScheduleCatchUp {
  readonly maxMissed: number;
  readonly windowMs: number;
}

export interface ScheduleExtensions {
  readonly at?: number;
  readonly completedAt?: number;
  readonly overlapPolicy?: ScheduleOverlapPolicy;
  readonly catchUp?: ScheduleCatchUp;
  readonly jitterMs?: number;
  readonly heldFireAt?: number;
  readonly nominalFireAt?: number;
  readonly admissionRefusals?: number;
}

export type FlowsafeSchedule = Schedule & ScheduleExtensions;

export type FlowsafeScheduleUpdate = ScheduleUpdate & {
  at?: number | null;
  completedAt?: null;
  heldFireAt?: null;
  overlapPolicy?: ScheduleOverlapPolicy | null;
  catchUp?: ScheduleCatchUp | null;
  jitterMs?: number | null;
};

export interface ScheduleOrigin {
  readonly id: string;
  readonly owner?: {
    readonly kind: ExecutionPrincipalKind;
    readonly id: string;
  };
  readonly creatorRole?: ApprovalRole;
  readonly ownerType?: string;
  readonly ownerId?: string;
  readonly metadata?: Readonly<Record<string, unknown>>;
  readonly scheduledFireAt: number;
  readonly timing: 'cron' | 'at';
}

export const SCHEDULE_AT_MAX_HORIZON_MS = 31_622_400_000;
export const SCHEDULE_JITTER_MAX_MS = 900_000;
export const SCHEDULE_CATCH_UP_MAX_MISSED = 10;
export const SCHEDULE_CATCH_UP_MAX_WINDOW_MS = 86_400_000;
export const SCHEDULE_ADMISSION_MAX_RETRIES = 10;
