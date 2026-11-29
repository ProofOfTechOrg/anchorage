// SPDX-License-Identifier: Apache-2.0
import { expect, it, vi } from 'vitest';

import { ownDataCopy } from './own-data-copy.js';

it('copies data into a null-prototype record and refuses accessors with the caller error', () => {
  const refusal = new Error('record refused');
  const refuse = () => {
    throw refusal;
  };

  const copied = ownDataCopy({ value: 1 }, refuse);
  expect(Object.getPrototypeOf(copied)).toBeNull();
  expect(copied.value).toBe(1);

  const read = vi.fn(() => 2);
  const accessor = Object.defineProperty({}, 'value', { get: read });
  let thrown: unknown;
  try {
    ownDataCopy(accessor, refuse);
  } catch (error) {
    thrown = error;
  }
  expect(thrown).toBe(refusal);
  expect(read).not.toHaveBeenCalled();
});
