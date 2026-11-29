// SPDX-License-Identifier: Apache-2.0

import { describe, expect, it } from 'vitest';
import {
  AnswersInvalidError,
  answerSchemaToJsonSchema,
  InvalidAnswerSchemaError,
  validateAnswerSchema,
  validateAnswers,
} from './answer-schema.js';

const choice = {
  id: 'channels',
  label: 'Channels',
  required: true,
  kind: 'choice',
  multiple: true,
  options: [
    { id: 'email', label: 'Email' },
    { id: 'chat', label: 'Chat' },
  ],
} as const;
const text = {
  id: 'note',
  label: 'Note',
  required: false,
  kind: 'text',
} as const;
const number = {
  id: 'quantity',
  label: 'Quantity',
  required: false,
  kind: 'number',
} as const;
const boolean = {
  id: 'confirmed',
  label: 'Confirm receipt',
  required: false,
  kind: 'boolean',
} as const;

describe('validateAnswerSchema', () => {
  it.each([
    ['an unknown version', { version: 2, fields: [] }],
    ['duplicate field ids', { version: 1, fields: [text, text] }],
    [
      'duplicate option ids',
      {
        version: 1,
        fields: [
          { ...choice, options: [choice.options[0], choice.options[0]] },
        ],
      },
    ],
    [
      'a selection minimum on a single choice',
      { version: 1, fields: [{ ...choice, multiple: false, minSelected: 1 }] },
    ],
    [
      'a selection maximum on a single choice',
      { version: 1, fields: [{ ...choice, multiple: false, maxSelected: 1 }] },
    ],
    [
      'a selection minimum above the maximum',
      { version: 1, fields: [{ ...choice, minSelected: 2, maxSelected: 1 }] },
    ],
    [
      'a selection maximum above the option count',
      { version: 1, fields: [{ ...choice, maxSelected: 3 }] },
    ],
    [
      'a number minimum above the maximum',
      { version: 1, fields: [{ ...number, min: 2, max: 1 }] },
    ],
    [
      'a required integer range without an integer',
      {
        version: 1,
        fields: [
          { ...number, required: true, integer: true, min: 0.1, max: 0.9 },
        ],
      },
    ],
    [
      'a text minimum above the maximum',
      { version: 1, fields: [{ ...text, minLength: 3, maxLength: 2 }] },
    ],
    [
      'a choice without options',
      { version: 1, fields: [{ ...choice, options: [] }] },
    ],
    [
      'an unsupported field keyword',
      { version: 1, fields: [{ ...text, pattern: '.' }] },
    ],
    [
      'more than 32 fields',
      {
        version: 1,
        fields: Array.from({ length: 33 }, (_, index) => ({
          ...text,
          id: `field-${index}`,
        })),
      },
    ],
    [
      'more than 64 options',
      {
        version: 1,
        fields: [
          {
            ...choice,
            options: Array.from({ length: 65 }, (_, index) => ({
              id: `option-${index}`,
              label: 'Option',
            })),
          },
        ],
      },
    ],
    [
      'a descriptor above 16,384 UTF-8 bytes',
      { version: 1, fields: [{ ...text, label: '界'.repeat(6_000) }] },
    ],
  ])('refuses %s', (_case, schema) => {
    expect(() => validateAnswerSchema(schema)).toThrow(
      InvalidAnswerSchemaError,
    );
  });
});

describe('validateAnswers', () => {
  const schema = validateAnswerSchema({
    version: 1,
    fields: [
      { ...choice, minSelected: 1, maxSelected: 2 },
      { ...choice, id: 'primary', required: false, multiple: false },
      { ...text, minLength: 2, maxLength: 4 },
      { ...number, min: 0, max: 2, integer: true },
      boolean,
    ],
  });

  it('accepts typed values and preserves a supplied false, zero, and option order', () => {
    expect(
      validateAnswers(schema, {
        channels: ['chat', 'email'],
        primary: 'email',
        note: '🙂a',
        quantity: 0,
        confirmed: false,
      }),
    ).toEqual({
      channels: ['chat', 'email'],
      primary: 'email',
      note: '🙂a',
      quantity: 0,
      confirmed: false,
    });
  });

  it('allows omission of optional fields', () => {
    expect(validateAnswers(schema, { channels: ['email'] })).toEqual({
      channels: ['email'],
    });
  });

  it.each([
    ['duplicate choices', { channels: ['email', 'email'] }, ['channels']],
    ['a non-array multiple choice', { channels: 'email' }, ['channels']],
    ['an unknown option id', { channels: ['unknown'] }, ['channels']],
    ['too few selections', { channels: [] }, ['channels']],
    ['a missing required field', {}, ['channels']],
    ['text below the minimum', { channels: ['email'], note: 'a' }, ['note']],
    [
      'text above the maximum',
      { channels: ['email'], note: 'abcde' },
      ['note'],
    ],
    ['a non-integer', { channels: ['email'], quantity: 1.5 }, ['quantity']],
    [
      'a number above the maximum',
      { channels: ['email'], quantity: 3 },
      ['quantity'],
    ],
    [
      'a non-boolean',
      { channels: ['email'], confirmed: 'true' },
      ['confirmed'],
    ],
  ])('refuses %s with field ids', (_case, answers, fieldIds) => {
    expect(() => validateAnswers(schema, answers)).toThrow(
      expect.objectContaining({ name: 'AnswersInvalidError', fieldIds }),
    );
  });

  it('reports unknown fields by count and keeps known invalid field IDs', () => {
    expect(() =>
      validateAnswers(schema, { extra: true, ['x'.repeat(20_000)]: true }),
    ).toThrow(
      expect.objectContaining({
        reason: {
          code: 'ANSWERS_INVALID',
          fieldIds: ['channels'],
          unknownFieldCount: 2,
        },
      }),
    );
  });

  it('refuses text above 4,000 characters without a field-specific limit', () => {
    const unboundedText = validateAnswerSchema({ version: 1, fields: [text] });
    expect(() =>
      validateAnswers(unboundedText, { note: 'a'.repeat(4_001) }),
    ).toThrow(expect.objectContaining({ fieldIds: ['note'] }));
  });

  it('refuses answers above 16,384 UTF-8 bytes', () => {
    const severalNotes = validateAnswerSchema({
      version: 1,
      fields: [text, { ...text, id: 'other' }],
    });
    expect(() =>
      validateAnswers(severalNotes, {
        note: '界'.repeat(3_000),
        other: '界'.repeat(3_000),
      }),
    ).toThrow(AnswersInvalidError);
  });
});

describe('answerSchemaToJsonSchema', () => {
  it('renders field constraints, option labels and required fields for a form', () => {
    const schema = validateAnswerSchema({
      version: 1,
      fields: [
        { ...choice, minSelected: 1 },
        { ...text, minLength: 2 },
        { ...number, min: 0, max: 3, integer: true },
        boolean,
      ],
    });

    expect(answerSchemaToJsonSchema(schema)).toEqual({
      type: 'object',
      additionalProperties: false,
      required: ['channels'],
      properties: {
        channels: {
          title: 'Channels',
          type: 'array',
          items: {
            type: 'string',
            oneOf: [
              { const: 'email', title: 'Email' },
              { const: 'chat', title: 'Chat' },
            ],
          },
          uniqueItems: true,
          minItems: 1,
          maxItems: 2,
        },
        note: { title: 'Note', type: 'string', minLength: 2, maxLength: 4_000 },
        quantity: {
          title: 'Quantity',
          type: 'integer',
          minimum: 0,
          maximum: 3,
        },
        confirmed: { title: 'Confirm receipt', type: 'boolean' },
      },
    });
  });
});
