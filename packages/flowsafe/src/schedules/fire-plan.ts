// SPDX-License-Identifier: Apache-2.0

import { computeNextFireAt } from '@mastra/core/workflows';
import type { FlowsafeSchedule } from './schedule-extensions.js';

export interface ScheduleFirePlan {
  readonly fire: { readonly nominal: number };
  readonly dropped?: {
    readonly count: number;
    readonly first: number;
    readonly last: number;
  };
  readonly successor:
    | {
        readonly nominal: number;
        readonly fireAt: number;
      }
    | undefined;
  /** The tick can report the capped search without making the planner log. */
  readonly catchUpEnumerationCapped?: true;
}

export interface ScheduleFirePreview {
  readonly scheduledFireAt: number;
  readonly fireAt: number;
}

const CATCH_UP_ENUMERATION_LIMIT = 1_500;
export const SCHEDULE_PREVIEW_MAX_COUNT = 50;
const utf8 = new TextEncoder();

export function scheduleJitterOffset(
  scheduleId: string,
  nominalFireAt: number,
  jitterMs: number,
): number {
  if (jitterMs === 0) return 0;
  let hash = 0x811c9dc5;
  for (const byte of utf8.encode(`${scheduleId}\u0000${nominalFireAt}`)) {
    hash = Math.imul(hash ^ byte, 0x01000193);
  }
  return (hash >>> 0) % jitterMs;
}

function nextCronFire(schedule: FlowsafeSchedule, after: number): number {
  const next = computeNextFireAt(schedule.cron, {
    ...(schedule.timezone !== undefined ? { timezone: schedule.timezone } : {}),
    after,
  });
  if (next <= after) throw new RangeError('cron did not advance');
  return next;
}

function jitteredFireAt(schedule: FlowsafeSchedule, nominal: number): number {
  const offset = scheduleJitterOffset(
    schedule.id,
    nominal,
    schedule.jitterMs ?? 0,
  );
  if (offset === 0) return nominal;
  return (
    nominal + Math.min(offset, nextCronFire(schedule, nominal) - nominal - 1)
  );
}

/** Plan a due occurrence. If the window expired, advance to the future `fire.nominal` without claiming it. */
export function planScheduleFire(
  schedule: FlowsafeSchedule,
  at: number,
): ScheduleFirePlan {
  if (schedule.at !== undefined) {
    return { fire: { nominal: schedule.at }, successor: undefined };
  }

  const nominal = schedule.nominalFireAt ?? schedule.nextFireAt;
  const { catchUp } = schedule;
  if (catchUp === undefined) {
    const next = nextCronFire(schedule, at);
    return {
      fire: { nominal },
      successor: { nominal: next, fireAt: jitteredFireAt(schedule, next) },
    };
  }

  const due = [nominal];
  let next = nextCronFire(schedule, nominal);
  while (next <= at) {
    if (due.length === CATCH_UP_ENUMERATION_LIMIT) {
      const future = nextCronFire(schedule, at);
      return {
        fire: { nominal },
        successor: {
          nominal: future,
          fireAt: jitteredFireAt(schedule, future),
        },
        catchUpEnumerationCapped: true,
      };
    }
    due.push(next);
    next = nextCronFire(schedule, next);
  }

  const windowStart = at - catchUp.windowMs;
  const firstInWindow = due.findIndex((time) => time > windowStart);
  const firstKept = Math.max(
    firstInWindow === -1 ? due.length : firstInWindow,
    due.length - (catchUp.maxMissed + 1),
  );
  const fire = due[firstKept] ?? next;
  const lastDropped = due[firstKept - 1];
  const successor =
    due[firstKept + 1] ?? (fire === next ? nextCronFire(schedule, next) : next);
  return {
    fire: { nominal: fire },
    ...(lastDropped !== undefined
      ? { dropped: { count: firstKept, first: nominal, last: lastDropped } }
      : {}),
    successor: {
      nominal: successor,
      fireAt: successor <= at ? successor : jitteredFireAt(schedule, successor),
    },
  };
}

export function previewScheduleFires(
  schedule: FlowsafeSchedule,
  { after, count }: { after: number; count: number },
): ScheduleFirePreview[] {
  if (
    !Number.isInteger(count) ||
    count < 1 ||
    count > SCHEDULE_PREVIEW_MAX_COUNT
  ) {
    throw new RangeError(
      `count must be an integer from 1 to ${SCHEDULE_PREVIEW_MAX_COUNT}`,
    );
  }
  if (schedule.status === 'paused' || schedule.completedAt !== undefined) {
    return [];
  }
  if (schedule.at !== undefined) {
    return [{ scheduledFireAt: schedule.at, fireAt: schedule.at }];
  }

  const fires: ScheduleFirePreview[] = [];
  const armedNominal = schedule.nominalFireAt ?? schedule.nextFireAt;
  let nominal = after;
  if (armedNominal <= after && schedule.nextFireAt > after) {
    fires.push({
      scheduledFireAt: armedNominal,
      fireAt: schedule.nextFireAt,
    });
    nominal = schedule.nextFireAt;
  }
  while (fires.length < count) {
    nominal = nextCronFire(schedule, nominal);
    fires.push({
      scheduledFireAt: nominal,
      fireAt:
        nominal === armedNominal
          ? schedule.nextFireAt
          : jitteredFireAt(schedule, nominal),
    });
  }
  return fires;
}
