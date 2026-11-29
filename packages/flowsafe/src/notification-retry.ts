// SPDX-License-Identifier: Apache-2.0

export const DEFAULT_MAX_NOTIFICATION_DELIVERY_ATTEMPTS = 10;

export function notificationRetryDelayMs(attempts: number): number {
  return Math.min(300_000, 1_000 * 2 ** Math.min(attempts - 1, 8));
}
