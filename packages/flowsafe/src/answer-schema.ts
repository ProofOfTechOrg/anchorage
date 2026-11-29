// SPDX-License-Identifier: Apache-2.0

import type {
  AnswerField,
  AnswerSchema,
  AnswerValues,
} from './approval-api/types.js';
import { DoStatusError } from './do-runner/do-status-error.js';

const MAX_FIELDS = 32;
const MAX_OPTIONS = 64;
const MAX_JSON_BYTES = 16_384;
const MAX_TEXT_LENGTH = 4_000;
const utf8 = new TextEncoder();

export class InvalidAnswerSchemaError extends DoStatusError {
  readonly status = 400;
  readonly reason = { code: 'ANSWER_SCHEMA_INVALID' } as const;

  constructor() {
    super('invalid answers schema');
    this.name = 'InvalidAnswerSchemaError';
  }
}

export class AnswersInvalidError extends DoStatusError {
  readonly status = 400;
  readonly reason: {
    readonly code: 'ANSWERS_INVALID';
    readonly fieldIds: string[];
    readonly unknownFieldCount?: number;
  };

  constructor(
    readonly fieldIds: string[],
    unknownFieldCount = 0,
  ) {
    super('answers do not match the schema');
    this.name = 'AnswersInvalidError';
    this.reason = {
      code: 'ANSWERS_INVALID',
      fieldIds,
      ...(unknownFieldCount > 0 ? { unknownFieldCount } : {}),
    };
  }
}

export class AnswersNotAcceptedError extends DoStatusError {
  readonly status = 400;
  readonly reason = { code: 'ANSWERS_NOT_ACCEPTED' } as const;

  constructor() {
    super('this approval does not accept answers');
    this.name = 'AnswersNotAcceptedError';
  }
}

function record(value: unknown): Record<string, unknown> | undefined {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    return undefined;
  }
  const prototype = Object.getPrototypeOf(value);
  if (prototype !== null && prototype !== Object.prototype) return undefined;
  return value as Record<string, unknown>;
}

function descriptor(
  value: unknown,
  keys: readonly string[],
): Record<string, unknown> {
  const object = record(value);
  if (!object || Object.keys(object).some((key) => !keys.includes(key))) {
    throw new InvalidAnswerSchemaError();
  }
  return object;
}

function option(value: unknown): { id: string; label: string } {
  const { id, label } = descriptor(value, ['id', 'label']);
  if (typeof id !== 'string' || id.length === 0 || typeof label !== 'string') {
    throw new InvalidAnswerSchemaError();
  }
  return { id, label };
}

function optionalNumber(value: unknown): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    throw new InvalidAnswerSchemaError();
  }
  return value;
}

function optionalCount(
  value: unknown,
  max = Number.MAX_SAFE_INTEGER,
): number | undefined {
  const count = optionalNumber(value);
  if (
    count !== undefined &&
    (!Number.isInteger(count) || count < 0 || count > max)
  ) {
    throw new InvalidAnswerSchemaError();
  }
  return count;
}

function textLengthLimit(maxLength?: number): number {
  return Math.min(maxLength ?? MAX_TEXT_LENGTH, MAX_TEXT_LENGTH);
}

const FIELD_KEYS = {
  choice: ['multiple', 'options', 'minSelected', 'maxSelected'],
  text: ['minLength', 'maxLength'],
  number: ['min', 'max', 'integer'],
  boolean: [],
} as const;

function isFieldKind(kind: unknown): kind is AnswerField['kind'] {
  return typeof kind === 'string' && Object.hasOwn(FIELD_KEYS, kind);
}

function answerField(value: unknown): AnswerField {
  const kind = record(value)?.kind;
  if (!isFieldKind(kind)) throw new InvalidAnswerSchemaError();
  const field = descriptor(value, [
    'kind',
    'id',
    'label',
    'required',
    ...FIELD_KEYS[kind],
  ]);
  const { id, label, required } = field;
  if (
    typeof id !== 'string' ||
    id.length === 0 ||
    typeof label !== 'string' ||
    typeof required !== 'boolean'
  ) {
    throw new InvalidAnswerSchemaError();
  }
  const base = { id, label, required };
  switch (kind) {
    case 'choice': {
      const { multiple, options: rawOptions } = field;
      if (
        typeof multiple !== 'boolean' ||
        !Array.isArray(rawOptions) ||
        rawOptions.length === 0 ||
        rawOptions.length > MAX_OPTIONS
      ) {
        throw new InvalidAnswerSchemaError();
      }
      const options = Array.from(rawOptions, option);
      const ids = new Set(options.map((entry) => entry.id));
      const minSelected = optionalCount(field.minSelected, options.length);
      const maxSelected = optionalCount(field.maxSelected, options.length);
      if (
        ids.size !== options.length ||
        (!multiple &&
          (minSelected !== undefined || maxSelected !== undefined)) ||
        (minSelected ?? 0) > (maxSelected ?? options.length)
      ) {
        throw new InvalidAnswerSchemaError();
      }
      return {
        ...base,
        kind,
        multiple,
        options,
        ...(minSelected === undefined ? {} : { minSelected }),
        ...(maxSelected === undefined ? {} : { maxSelected }),
      };
    }
    case 'text': {
      const minLength = optionalCount(field.minLength);
      const maxLength = optionalCount(field.maxLength);
      if ((minLength ?? 0) > textLengthLimit(maxLength)) {
        throw new InvalidAnswerSchemaError();
      }
      return {
        ...base,
        kind,
        ...(minLength === undefined ? {} : { minLength }),
        ...(maxLength === undefined ? {} : { maxLength }),
      };
    }
    case 'number': {
      const min = optionalNumber(field.min);
      const max = optionalNumber(field.max);
      const { integer } = field;
      const lowerBound =
        required && integer === true && min !== undefined
          ? Math.ceil(min)
          : min;
      if (
        (lowerBound !== undefined && max !== undefined && lowerBound > max) ||
        (integer !== undefined && typeof integer !== 'boolean')
      ) {
        throw new InvalidAnswerSchemaError();
      }
      return {
        ...base,
        kind,
        ...(min === undefined ? {} : { min }),
        ...(max === undefined ? {} : { max }),
        ...(integer === undefined ? {} : { integer }),
      };
    }
    case 'boolean':
      return { ...base, kind };
  }
}

function withinJsonLimit(value: object): boolean {
  const json = JSON.stringify(value);
  return (
    json.length <= MAX_JSON_BYTES &&
    utf8.encode(json).byteLength <= MAX_JSON_BYTES
  );
}

export function validateAnswerSchema(value: unknown): AnswerSchema {
  const { version, fields: rawFields } = descriptor(value, [
    'version',
    'fields',
  ]);
  if (
    version !== 1 ||
    !Array.isArray(rawFields) ||
    rawFields.length > MAX_FIELDS
  ) {
    throw new InvalidAnswerSchemaError();
  }
  const fields = Array.from(rawFields, answerField);
  const schema = { version, fields } satisfies AnswerSchema;
  if (
    new Set(fields.map((field) => field.id)).size !== fields.length ||
    !withinJsonLimit(schema)
  ) {
    throw new InvalidAnswerSchemaError();
  }
  return schema;
}

function matchesField(
  field: AnswerField,
  value: unknown,
): value is AnswerValues[string] {
  switch (field.kind) {
    case 'choice': {
      const isOption = (id: unknown): id is string =>
        field.options.some((entry) => entry.id === id);
      if (!field.multiple) return isOption(value);
      if (
        !Array.isArray(value) ||
        value.length < (field.minSelected ?? 0) ||
        value.length > (field.maxSelected ?? field.options.length)
      ) {
        return false;
      }
      const selected = new Set(value);
      return (
        selected.size === value.length && Array.from(selected).every(isOption)
      );
    }
    case 'text': {
      if (typeof value !== 'string' || value.length > MAX_TEXT_LENGTH * 2) {
        return false;
      }
      const length = Array.from(value).length;
      return (
        length >= (field.minLength ?? 0) &&
        length <= textLengthLimit(field.maxLength)
      );
    }
    case 'number':
      return (
        typeof value === 'number' &&
        Number.isFinite(value) &&
        (!field.integer || Number.isInteger(value)) &&
        (field.min === undefined || value >= field.min) &&
        (field.max === undefined || value <= field.max)
      );
    case 'boolean':
      return typeof value === 'boolean';
  }
}

export function validateAnswers(
  schema: AnswerSchema,
  answers: unknown,
): AnswerValues {
  const object = record(answers);
  if (!object) throw new AnswersInvalidError([]);
  const fields = new Map(schema.fields.map((field) => [field.id, field]));
  const invalid = new Set<string>();
  const entries = new Map<string, AnswerValues[string]>();
  let unknownFieldCount = 0;
  for (const id of Object.keys(object)) {
    const field = fields.get(id);
    if (!field) {
      unknownFieldCount += 1;
      continue;
    }
    const value = object[id];
    if (!matchesField(field, value)) {
      invalid.add(id);
    } else {
      entries.set(id, Array.isArray(value) ? [...value] : value);
    }
  }
  for (const field of schema.fields) {
    if (field.required && !entries.has(field.id)) invalid.add(field.id);
  }
  if (invalid.size > 0 || unknownFieldCount > 0) {
    throw new AnswersInvalidError([...invalid], unknownFieldCount);
  }

  const canonical = Object.fromEntries(entries);
  if (!withinJsonLimit(canonical)) throw new AnswersInvalidError([]);
  return canonical;
}

function jsonSchemaForField(field: AnswerField): Record<string, unknown> {
  switch (field.kind) {
    case 'choice': {
      const choice = {
        type: 'string',
        oneOf: field.options.map(({ id, label }) => ({
          const: id,
          title: label,
        })),
      };
      if (!field.multiple) return choice;
      return {
        type: 'array',
        items: choice,
        uniqueItems: true,
        minItems: field.minSelected ?? 0,
        maxItems: field.maxSelected ?? field.options.length,
      };
    }
    case 'text':
      return {
        type: 'string',
        minLength: field.minLength ?? 0,
        maxLength: textLengthLimit(field.maxLength),
      };
    case 'number':
      return {
        type: field.integer ? 'integer' : 'number',
        ...(field.min === undefined ? {} : { minimum: field.min }),
        ...(field.max === undefined ? {} : { maximum: field.max }),
      };
    case 'boolean':
      return { type: 'boolean' };
  }
}

export function answerSchemaToJsonSchema(
  schema: AnswerSchema,
): Record<string, unknown> {
  return {
    type: 'object',
    additionalProperties: false,
    properties: Object.fromEntries(
      schema.fields.map((field) => [
        field.id,
        { title: field.label, ...jsonSchemaForField(field) },
      ]),
    ),
    required: schema.fields
      .filter((field) => field.required)
      .map((field) => field.id),
  };
}
