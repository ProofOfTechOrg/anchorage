// SPDX-License-Identifier: Apache-2.0

export function ownDataCopy(
  value: unknown,
  refuse: () => never,
): Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    return refuse();
  }
  const copy: Record<string, unknown> = Object.create(null);
  for (const [key, descriptor] of Object.entries(
    Object.getOwnPropertyDescriptors(value),
  )) {
    if (!('value' in descriptor)) return refuse();
    copy[key] = descriptor.value;
  }
  return copy;
}
