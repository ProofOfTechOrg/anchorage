// SPDX-License-Identifier: Apache-2.0

import { describe, expect, it } from 'vitest';
import {
  planScheduleFire,
  previewScheduleFires,
  scheduleJitterOffset,
} from './fire-plan.js';
import type { FlowsafeSchedule } from './schedule-extensions.js';

const HOUR = 3_600_000;
const QUARTER = HOUR / 4;
const START = Date.parse('2027-01-01T00:00:00Z');

function schedule(overrides: Partial<FlowsafeSchedule> = {}): FlowsafeSchedule {
  return {
    id: 'schedule-1',
    target: { type: 'workflow', workflowId: 'wf' },
    status: 'active',
    cron: '*/15 * * * *',
    timezone: 'UTC',
    nextFireAt: START + QUARTER,
    createdAt: START,
    updatedAt: START,
    ...overrides,
  };
}

describe('planScheduleFire', () => {
  const outageEnd = START + 3 * HOUR;

  it('fires the stored nominal time once and advances past the outage without catch-up', () => {
    const nominalFireAt = START + QUARTER;
    const row = schedule({ nominalFireAt, nextFireAt: nominalFireAt + 500 });
    expect(planScheduleFire(row, outageEnd)).toEqual({
      fire: { nominal: START + QUARTER },
      successor: { nominal: outageEnd + QUARTER, fireAt: outageEnd + QUARTER },
    });
  });

  it('groups earlier missed fires when only the latest occurrence is retained', () => {
    const row = schedule({ catchUp: { maxMissed: 0, windowMs: 3 * HOUR } });
    expect(planScheduleFire(row, outageEnd)).toEqual({
      fire: { nominal: outageEnd },
      dropped: {
        count: 11,
        first: START + QUARTER,
        last: outageEnd - QUARTER,
      },
      successor: { nominal: outageEnd + QUARTER, fireAt: outageEnd + QUARTER },
    });
  });

  it('advances through three distinct replays one at a time without jitter', () => {
    const row = schedule({
      catchUp: { maxMissed: 2, windowMs: 3 * HOUR },
      jitterMs: 50_000,
    });
    const first = planScheduleFire(row, outageEnd);
    expect(first.dropped).toEqual({
      count: 9,
      first: START + QUARTER,
      last: outageEnd - 3 * QUARTER,
    });
    expect(first.fire.nominal).toBe(outageEnd - 2 * QUARTER);
    expect(first.successor).toEqual({
      nominal: outageEnd - QUARTER,
      fireAt: outageEnd - QUARTER,
    });

    const second = planScheduleFire(
      { ...row, nextFireAt: outageEnd - QUARTER },
      outageEnd + 60_000,
    );
    expect(second.fire.nominal).toBe(outageEnd - QUARTER);
    expect(second.dropped).toBeUndefined();
    expect(second.successor).toEqual({ nominal: outageEnd, fireAt: outageEnd });

    const third = planScheduleFire(
      { ...row, nextFireAt: outageEnd },
      outageEnd + 120_000,
    );
    expect(third.fire.nominal).toBe(outageEnd);
    expect(third.dropped).toBeUndefined();
    expect(third.successor?.nominal).toBe(outageEnd + QUARTER);
  });

  it('excludes an occurrence at the start of the catch-up window', () => {
    const plan = planScheduleFire(
      schedule({ catchUp: { maxMissed: 10, windowMs: QUARTER } }),
      START + 2 * QUARTER,
    );
    expect(plan.dropped).toEqual({
      count: 1,
      first: START + QUARTER,
      last: START + QUARTER,
    });
    expect(plan.fire.nominal).toBe(START + 2 * QUARTER);
  });

  it('plans the next future occurrence when the entire backlog expired', () => {
    const plan = planScheduleFire(
      schedule({ catchUp: { maxMissed: 10, windowMs: 60_000 } }),
      START + QUARTER + 120_000,
    );
    expect(plan.dropped).toEqual({
      count: 1,
      first: START + QUARTER,
      last: START + QUARTER,
    });
    expect(plan.fire.nominal).toBe(START + 2 * QUARTER);
  });

  it('signals the enumeration cap and falls back to the stored occurrence', () => {
    const row = schedule({
      cron: '* * * * * *',
      nextFireAt: START,
      catchUp: { maxMissed: 2, windowMs: HOUR },
    });
    const now = START + 1_500_000;
    expect(planScheduleFire(row, now)).toEqual({
      fire: { nominal: START },
      successor: { nominal: now + 1_000, fireAt: now + 1_000 },
      catchUpEnumerationCapped: true,
    });
  });

  it('plans a one-off from its original instant even when its due time moved', () => {
    const row = schedule({ at: START, cron: '', nextFireAt: START + 60_000 });
    expect(planScheduleFire(row, START + 60_000)).toEqual({
      fire: { nominal: START },
      successor: undefined,
    });
  });
});

describe('schedule jitter', () => {
  it('gives the same FNV-1a offset for the same schedule and occurrence', () => {
    const nominal = START + QUARTER;
    expect(scheduleJitterOffset('schedule-1', nominal, 30_000)).toBe(15_289);
    expect(scheduleJitterOffset('schedule-1', nominal, 30_000)).toBe(15_289);
    expect(scheduleJitterOffset('schedule-1', nominal, 0)).toBe(0);
  });

  it('keeps offsets in range and spreads 1,000 schedules across at least eight buckets', () => {
    const buckets = new Set<number>();
    for (let i = 0; i < 1_000; i++) {
      const offset = scheduleJitterOffset(`schedule-${i}`, START, 10_000);
      expect(offset).toBeGreaterThanOrEqual(0);
      expect(offset).toBeLessThan(10_000);
      buckets.add(Math.floor(offset / 1_000));
    }
    expect(buckets.size).toBeGreaterThanOrEqual(8);
  });

  it('clamps a jittered successor to the millisecond before the following nominal fire', () => {
    const row = schedule({
      cron: '* * * * * *',
      nextFireAt: START - 1_000,
      jitterMs: 900_000,
    });
    expect(planScheduleFire(row, START - 1_000).successor).toEqual({
      nominal: START,
      fireAt: START + 999,
    });
  });
});

describe('previewScheduleFires', () => {
  it('shows an armed occurrence still waiting for its jittered time', () => {
    const first = START + QUARTER;
    const row = schedule({
      nominalFireAt: first,
      nextFireAt: first + 15_289,
      jitterMs: 30_000,
    });
    expect(previewScheduleFires(row, { after: first, count: 1 })).toEqual([
      { scheduledFireAt: first, fireAt: first + 15_289 },
    ]);
  });

  it('uses the same nominal time and jitter for a projected fire and a planned successor', () => {
    const row = schedule({
      nextFireAt: START,
      cron: '* * * * *',
      jitterMs: 30_000,
    });
    const successor = { nominal: START + 60_000, fireAt: START + 72_181 };
    expect(planScheduleFire(row, START).successor).toEqual(successor);
    expect(previewScheduleFires(row, { after: START, count: 1 })).toEqual([
      { scheduledFireAt: START + 60_000, fireAt: START + 72_181 },
    ]);
  });

  it.each([
    [
      'America/New_York',
      '2027-03-13T00:00:00Z',
      ['2027-03-13T07:30:00Z', '2027-03-14T07:30:00Z', '2027-03-15T06:30:00Z'],
    ],
    [
      'Europe/Berlin',
      '2027-03-27T00:00:00Z',
      ['2027-03-27T01:30:00Z', '2027-03-28T01:30:00Z', '2027-03-29T00:30:00Z'],
    ],
  ] as const)('uses the pinned cron scheduler’s spring-gap behavior in %s', (timezone, start, expected) => {
    const row = schedule({ cron: '30 2 * * *', timezone });
    const fires = previewScheduleFires(row, {
      after: Date.parse(start),
      count: 10,
    });
    expect(fires).toHaveLength(10);
    expect(
      fires.slice(0, 3).map(({ scheduledFireAt }) => scheduledFireAt),
    ).toEqual(expected.map((iso) => Date.parse(iso)));
  });

  it('previews a repeated daily time once, at its first occurrence', () => {
    const row = schedule({ cron: '30 1 * * *', timezone: 'America/New_York' });
    const after = Date.parse('2027-11-07T00:00:00Z');
    expect(previewScheduleFires(row, { after, count: 2 })).toEqual(
      ['2027-11-07T05:30:00Z', '2027-11-08T06:30:00Z'].map((iso) => ({
        scheduledFireAt: Date.parse(iso),
        fireAt: Date.parse(iso),
      })),
    );
  });
});
