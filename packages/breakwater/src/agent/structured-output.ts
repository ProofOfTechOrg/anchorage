// SPDX-License-Identifier: Apache-2.0

import {
  type Agent,
  aiV5ModelMessageToV2PromptMessage,
  type ModelFallbackSettings,
} from '@mastra/core/agent';
import {
  type MastraDBMessage,
  MessageList,
  type MessageListInput,
} from '@mastra/core/agent/message-list';
import { modelSupportsTemperature } from '@mastra/core/llm';
import {
  MASTRA_RESOURCE_ID_KEY,
  MASTRA_THREAD_ID_KEY,
  type RequestContext,
} from '@mastra/core/request-context';
import type { LanguageModelUsage } from '@mastra/core/stream';
import { z } from 'zod';

import { type AuditLogger, agentAuditDetail } from '../audit/index.js';
import { assertKnownFields, readNumberInRange } from '../host-input.js';
import {
  canonicalJsonValue,
  type PolicyEngine,
} from '../policy-engine/index.js';
import { assertAcceptedCallProviderOptions } from '../policy-engine/provider-options.js';
import type { Actor } from '../rbac/index.js';
import type { GuardedAgentCallOptions } from './call-options.js';

/** Construction-time bounds for guarded structured generation. */
export interface GuardedStructuredOutputOptions {
  maxSchemaBytes?: number;
  maxSchemaDepth?: number;
  maxObjectBytes?: number;
  maxRepairs?: number;
}

/** Provider token counts summed across the structured call's attempts. */
export type GuardedObjectUsage = Omit<LanguageModelUsage, 'raw'>;

/** The validated value released by the guarded generate path. */
export interface GuardedObjectOutput<T> {
  object: T;
  schemaDigest: string;
  objectDigest: string;
  repairs: number;
  usage?: GuardedObjectUsage;
}

/** Events for the final value or a failed structured call. */
export type GuardedObjectStreamPart<T> =
  | { type: 'object-result'; object: T }
  | { type: 'finish'; usage?: GuardedObjectUsage }
  | { type: 'error'; error: { code: string }; usage?: GuardedObjectUsage };

/** Result of a guarded structured stream call. */
export interface GuardedObjectStream<T> {
  object: Promise<T>;
  fullStream: ReadableStream<GuardedObjectStreamPart<T>>;
  /** Resolves to reported token counts across attempts, including on failure. */
  usage: Promise<GuardedObjectUsage | undefined>;
}

/** A policy denied the validated value. */
export class GuardedStructuredOutputRefusedError extends Error {
  constructor(
    readonly policy: string,
    readonly channel: 'object' | 'answer',
    readonly usage?: GuardedObjectUsage,
  ) {
    super(
      `Guarded structured output refused by policy '${policy}' on '${channel}'`,
    );
    this.name = 'GuardedStructuredOutputRefusedError';
  }
}

/** The provider did not produce a valid value within the configured bounds. */
export class GuardedStructuredOutputInvalidError extends Error {
  constructor(
    readonly issuePaths: string[],
    readonly usage?: GuardedObjectUsage,
  ) {
    super('Guarded structured output is invalid');
    this.name = 'GuardedStructuredOutputInvalidError';
  }
}

const BOUNDS = {
  maxSchemaBytes: { defaultValue: 16_384, min: 1, max: 65_536 },
  maxSchemaDepth: { defaultValue: 8, min: 1, max: 16 },
  maxObjectBytes: { defaultValue: 65_536, min: 1, max: 1_048_576 },
  maxRepairs: { defaultValue: 1, min: 0, max: 3 },
} satisfies Record<keyof GuardedStructuredOutputOptions, object>;

const BOUND_KEYS = {
  maxSchemaBytes: true,
  maxSchemaDepth: true,
  maxObjectBytes: true,
  maxRepairs: true,
} satisfies Record<keyof GuardedStructuredOutputOptions, true>;

type Bounds = Readonly<Required<GuardedStructuredOutputOptions>>;

export function readStructuredOutputBounds(
  options: GuardedStructuredOutputOptions,
): Bounds {
  assertKnownFields(
    'createGuardedAgent: structuredOutput',
    options,
    BOUND_KEYS,
  );
  function read(key: keyof Bounds): number {
    const { defaultValue, min, max } = BOUNDS[key];
    const value = options[key];
    if (value === undefined) return defaultValue;
    return readNumberInRange(
      `createGuardedAgent: structuredOutput.${key}`,
      value,
      (number) =>
        Number.isSafeInteger(number) && number >= min && number <= max,
      `an integer from ${min} to ${max}`,
    );
  }
  return Object.freeze({
    maxSchemaBytes: read('maxSchemaBytes'),
    maxSchemaDepth: read('maxSchemaDepth'),
    maxObjectBytes: read('maxObjectBytes'),
    maxRepairs: read('maxRepairs'),
  });
}

const UTF8 = new TextEncoder();

function withinBytes(value: string, maxBytes: number): boolean {
  return value.length <= maxBytes && UTF8.encode(value).byteLength <= maxBytes;
}

async function digest(snapshot: string): Promise<string> {
  const bytes = await crypto.subtle.digest('SHA-256', UTF8.encode(snapshot));
  return Array.from(new Uint8Array(bytes), (byte) =>
    byte.toString(16).padStart(2, '0'),
  ).join('');
}

function freezeSchema(
  node: unknown,
  depth: number,
  maxDepth: number,
  propertyNames: Set<string>,
): void {
  if (node === null || typeof node !== 'object') return;
  if (depth > maxDepth) {
    throw new TypeError(
      'GuardedAgent: structuredOutput schema exceeds maxSchemaDepth',
    );
  }
  if (
    'properties' in node &&
    node.properties &&
    typeof node.properties === 'object'
  ) {
    for (const key of Object.keys(node.properties)) propertyNames.add(key);
  }
  for (const value of Object.values(node)) {
    freezeSchema(value, depth + 1, maxDepth, propertyNames);
  }
  Object.freeze(node);
}

function compileSchema(schema: z.ZodType, bounds: Bounds) {
  let canonical: ReturnType<typeof canonicalJsonValue>;
  try {
    canonical = canonicalJsonValue(
      z.toJSONSchema(schema, { cycles: 'throw', target: 'draft-07' }),
    );
  } catch {
    throw new TypeError(
      'GuardedAgent: structuredOutput schema must be representable as JSON Schema',
    );
  }
  const propertyNames = new Set<string>();
  const { value, snapshot } = canonical;
  freezeSchema(value, 1, bounds.maxSchemaDepth, propertyNames);
  if (!withinBytes(snapshot, bounds.maxSchemaBytes)) {
    throw new TypeError(
      'GuardedAgent: structuredOutput schema exceeds maxSchemaBytes',
    );
  }
  return {
    jsonSchema: value as unknown as ModelJsonSchema,
    snapshot,
    propertyNames,
  };
}

type TextPart = { type: 'text'; text: string };
type TextMessage = { role: 'user' | 'assistant'; content: TextPart[] };

function textDBMessage({ role, content }: TextMessage): MastraDBMessage {
  return {
    id: crypto.randomUUID(),
    role,
    createdAt: new Date(),
    content: { format: 2, parts: content.map((part) => ({ ...part })) },
  };
}

const TEXT_ONLY = 'GuardedAgent: structuredOutput requires text-only messages';

function textParts(parts: readonly unknown[]): TextPart[] {
  return parts.map((part) => {
    if (
      !part ||
      typeof part !== 'object' ||
      !('type' in part) ||
      part.type !== 'text' ||
      !('text' in part) ||
      typeof part.text !== 'string'
    ) {
      throw new TypeError(TEXT_ONLY);
    }
    return { type: 'text', text: part.text };
  });
}

function textMessages(messages: MessageListInput): TextMessage[] {
  const entries: unknown[] = Array.isArray(messages)
    ? messages.flat()
    : [messages];
  for (const entry of entries) {
    if (typeof entry === 'string') continue;
    if (
      !entry ||
      typeof entry !== 'object' ||
      !('role' in entry) ||
      (entry.role !== 'user' && entry.role !== 'assistant')
    ) {
      throw new TypeError(TEXT_ONLY);
    }
    if ('parts' in entry && Array.isArray(entry.parts)) textParts(entry.parts);
    if ('content' in entry && Array.isArray(entry.content))
      textParts(entry.content);
    if (
      'experimental_attachments' in entry &&
      Array.isArray(entry.experimental_attachments) &&
      entry.experimental_attachments.length > 0
    ) {
      throw new TypeError(TEXT_ONLY);
    }
    if (
      'content' in entry &&
      entry.content &&
      typeof entry.content === 'object'
    ) {
      const content = entry.content;
      if ('parts' in content && Array.isArray(content.parts))
        textParts(content.parts);
      if (
        'experimental_attachments' in content &&
        Array.isArray(content.experimental_attachments) &&
        content.experimental_attachments.length > 0
      ) {
        throw new TypeError(TEXT_ONLY);
      }
    }
  }
  return new MessageList()
    .add(messages, 'input')
    .get.all.db()
    .map((message) => {
      if (message.role !== 'user' && message.role !== 'assistant') {
        throw new TypeError(TEXT_ONLY);
      }
      return { role: message.role, content: textParts(message.content.parts) };
    });
}

function modelPrompt(messageList: MessageList) {
  return messageList.get.all.aiV5.prompt().map((message) => {
    const converted = aiV5ModelMessageToV2PromptMessage(message);
    if (converted.role === 'system') {
      return { role: converted.role, content: converted.content };
    }
    if (converted.role !== 'user' && converted.role !== 'assistant') {
      throw new TypeError(TEXT_ONLY);
    }
    return { role: converted.role, content: textParts(converted.content) };
  });
}

type Model = Exclude<
  Awaited<ReturnType<Agent['getModel']>>,
  { specificationVersion: 'v1' }
>;
type ModelCall<Version extends Model['specificationVersion']> = Parameters<
  Extract<Model, { specificationVersion: Version }>['doGenerate']
>[0];
type ModelJsonSchema = NonNullable<
  Extract<ModelCall<'v2'>['responseFormat'], { type: 'json' }>['schema']
>;
type ModelRequestSettings = Omit<ModelFallbackSettings, 'timeout'> &
  Pick<ModelCall<'v2'>, 'headers' | 'providerOptions'>;
type V2ProviderOptions = NonNullable<ModelCall<'v2'>['providerOptions']>;
type ModelEntryProviderOptions = NonNullable<
  ModelCall<'v3'>['providerOptions']
>;

function v2ProviderOptionValue(
  value: Exclude<ModelEntryProviderOptions[string][string], undefined>,
): V2ProviderOptions[string][string] {
  if (Array.isArray(value)) return value.map(v2ProviderOptionValue);
  if (value === null || typeof value !== 'object') return value;
  return v2ProviderOptionRecord(value);
}

function v2ProviderOptionRecord(
  record: ModelEntryProviderOptions[string],
): V2ProviderOptions[string] {
  return Object.fromEntries(
    Object.entries(record).flatMap(([key, value]) =>
      value === undefined ? [] : [[key, v2ProviderOptionValue(value)] as const],
    ),
  );
}

// Model settings must not introduce tools or override the guarded request.
const GENERATION_SETTING_KEYS = new Set<string>([
  'maxOutputTokens',
  'temperature',
  'topP',
  'topK',
  'presencePenalty',
  'frequencyPenalty',
  'stopSequences',
  'seed',
  'reasoning',
] satisfies (keyof ModelRequestSettings)[]);
const SAMPLING_SETTING_KEYS = new Set(['temperature', 'topP', 'topK']);

interface StructuredModel {
  model: Awaited<ReturnType<Agent['getModel']>>;
  modelSettings?: ModelFallbackSettings;
  providerOptions?: ModelEntryProviderOptions;
  headers?: Record<string, string>;
}

const DETAIL_TOKEN_FIELDS = [
  'reasoningTokens',
  'cachedInputTokens',
  'cacheCreationInputTokens',
  'cacheCreationInputTokens5m',
  'cacheCreationInputTokens1h',
] as const;

function tokenCount(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
    ? value
    : undefined;
}

function tokenUsage(value: unknown): GuardedObjectUsage | undefined {
  if (
    !value ||
    typeof value !== 'object' ||
    !('inputTokens' in value) ||
    !('outputTokens' in value)
  )
    return undefined;
  const { inputTokens, outputTokens } = value;
  if (
    inputTokens &&
    typeof inputTokens === 'object' &&
    outputTokens &&
    typeof outputTokens === 'object'
  ) {
    const input = tokenCount(
      'total' in inputTokens ? inputTokens.total : undefined,
    );
    const output = tokenCount(
      'total' in outputTokens ? outputTokens.total : undefined,
    );
    return {
      inputTokens: input,
      outputTokens: output,
      totalTokens:
        input === undefined || output === undefined
          ? undefined
          : input + output,
      reasoningTokens: tokenCount(
        'reasoning' in outputTokens ? outputTokens.reasoning : undefined,
      ),
      cachedInputTokens: tokenCount(
        'cacheRead' in inputTokens ? inputTokens.cacheRead : undefined,
      ),
      cacheCreationInputTokens: tokenCount(
        'cacheWrite' in inputTokens ? inputTokens.cacheWrite : undefined,
      ),
    };
  }
  const usage: GuardedObjectUsage = {
    inputTokens: tokenCount(inputTokens),
    outputTokens: tokenCount(outputTokens),
    totalTokens: tokenCount(
      'totalTokens' in value ? value.totalTokens : undefined,
    ),
  };
  const reported = value as Partial<
    Record<(typeof DETAIL_TOKEN_FIELDS)[number], unknown>
  >;
  for (const key of DETAIL_TOKEN_FIELDS) {
    const count = tokenCount(reported[key]);
    if (count !== undefined) usage[key] = count;
  }
  return usage;
}

function sumTokenUsage(
  total: GuardedObjectUsage | undefined,
  report: unknown,
): GuardedObjectUsage | undefined {
  const usage = tokenUsage(report);
  if (!total || !usage) return total ?? usage;
  for (const key of [
    'inputTokens',
    'outputTokens',
    'totalTokens',
    ...DETAIL_TOKEN_FIELDS,
  ] as const) {
    const count = usage[key];
    if (count !== undefined) total[key] = (total[key] ?? 0) + count;
  }
  return total;
}

function withTimeout(signal: AbortSignal | undefined, ms: number | undefined) {
  if (ms === undefined) return signal;
  if (!Number.isFinite(ms) || ms <= 0) {
    throw new TypeError(
      'GuardedAgent: model timeout must be positive and finite',
    );
  }
  const timeout = AbortSignal.timeout(Math.min(Math.ceil(ms), 2_147_483_647));
  return signal ? AbortSignal.any([signal, timeout]) : timeout;
}

async function generateText(
  model: Model,
  settings: ModelRequestSettings,
  prompt: ReturnType<typeof modelPrompt>,
  schema: ModelJsonSchema,
  maxBytes: number,
  reportUsage: (usage: unknown) => void,
  abortSignal?: AbortSignal,
): Promise<string | undefined> {
  const parts: string[] = [];
  let length = 0;
  let usage: unknown;
  try {
    abortSignal?.throwIfAborted();
    const output = await model.doGenerate({
      ...settings,
      prompt,
      responseFormat: { type: 'json', schema },
      abortSignal,
    });
    // Resolved Mastra models wrap doGenerate results in a provider event stream.
    if ('usage' in output) usage = output.usage;
    for await (const part of output.stream) {
      if (part.type === 'finish') usage = part.usage;
      abortSignal?.throwIfAborted();
      if (part.type === 'text-delta' && length <= maxBytes) {
        length += part.delta.length;
        if (length <= maxBytes) parts.push(part.delta);
      } else if (part.type === 'error') {
        throw new Error('provider generation failed');
      }
    }
  } catch {
    abortSignal?.throwIfAborted();
    throw new Error('Guarded structured output model call failed');
  } finally {
    reportUsage(usage);
  }
  abortSignal?.throwIfAborted();
  if (length > maxBytes) return undefined;
  const text = parts.join('');
  return withinBytes(text, maxBytes) ? text : undefined;
}

interface Issue {
  path: string;
  code: string;
}

function validationIssue(
  issue: z.core.$ZodIssue,
  propertyNames: ReadonlySet<string>,
): Issue {
  // Record keys and custom issue paths can contain content from the model.
  const segments = issue.path.map((key) =>
    typeof key === 'string' && propertyNames.has(key) ? key : '*',
  );
  return {
    path:
      segments.length > 0
        ? `$/${segments.map((key) => key.replaceAll('~', '~0').replaceAll('/', '~1')).join('/')}`
        : '$',
    code: issue.code,
  };
}

async function validateObject(
  text: string,
  schema: z.ZodType,
  propertyNames: ReadonlySet<string>,
): Promise<
  | { valid: true; canonical: ReturnType<typeof canonicalJsonValue> }
  | { valid: false; issues: Issue[] }
> {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    return { valid: false, issues: [{ path: '$', code: 'invalid_json' }] };
  }
  try {
    const result = await schema.safeParseAsync(value);
    return result.success
      ? { valid: true, canonical: canonicalJsonValue(result.data) }
      : {
          valid: false,
          issues: result.error.issues.map((issue) =>
            validationIssue(issue, propertyNames),
          ),
        };
  } catch {
    return { valid: false, issues: [{ path: '$', code: 'invalid_value' }] };
  }
}

interface StructuredCall {
  messages: MessageListInput;
  options: Omit<GuardedAgentCallOptions, 'structuredOutput'>;
  schema: z.ZodType;
  bounds: Bounds;
  actor: Actor;
  agent: {
    id: string;
    getInstructions(options: {
      requestContext: RequestContext;
    }): ReturnType<Agent['getInstructions']>;
    getMemory(options: {
      requestContext: RequestContext;
    }): ReturnType<Agent['getMemory']>;
  };
  resolveModel: () => Promise<StructuredModel>;
  policy: PolicyEngine;
  audit: AuditLogger;
}

export async function generateGuardedObject(
  {
    messages,
    options: { requestContext, memory, abortSignal },
    schema,
    bounds,
    actor,
    agent,
    resolveModel,
    policy,
    audit,
  }: StructuredCall,
  onTotalUsage?: (usage: GuardedObjectUsage) => void,
): Promise<GuardedObjectOutput<unknown>> {
  abortSignal?.throwIfAborted();
  const { jsonSchema, snapshot, propertyNames } = compileSchema(schema, bounds);
  const original = textMessages(messages);
  const schemaDigest = await digest(snapshot);
  const attempts = [...original];
  let model: Model | undefined;
  let settings: ModelRequestSettings = {};
  let stepTimeout: number | undefined;
  let instructions: Awaited<ReturnType<Agent['getInstructions']>> | undefined;
  let usage: GuardedObjectUsage | undefined;
  const reportUsage = (value: unknown) => {
    usage = sumTokenUsage(usage, value);
  };
  try {
    for (let repairs = 0; repairs <= bounds.maxRepairs; repairs++) {
      abortSignal?.throwIfAborted();
      const inputMessages = attempts.map(({ role, content }) => {
        // Mastra's core-message adapter keeps empty text as a placeholder.
        const nonempty = content.filter((part) => part.text !== '');
        return textDBMessage({
          role,
          content: nonempty.length > 0 ? nonempty : content,
        });
      });
      const messageList = new MessageList().add(inputMessages, 'input');
      await policy.processInput({
        messages: messageList.get.input.db(),
        messageList,
        systemMessages: [],
        requestContext,
        abortSignal,
        retryCount: repairs,
        state: {},
        abort: (reason) => {
          throw new Error(reason);
        },
      });
      abortSignal?.throwIfAborted();
      if (model === undefined) {
        const {
          model: resolvedModel,
          modelSettings,
          providerOptions,
          headers,
        } = await resolveModel();
        if (resolvedModel.specificationVersion === 'v1') {
          throw new TypeError(
            'GuardedAgent: structuredOutput requires an AI SDK v5 or later model',
          );
        }
        assertAcceptedCallProviderOptions(providerOptions);
        const modelRoute = `${resolvedModel.provider.split('.')[0]}/${resolvedModel.modelId}`;
        const supportsSampling =
          modelSettings === undefined ||
          modelSupportsTemperature(modelRoute) !== false;
        const generationSettings = Object.fromEntries(
          Object.entries(modelSettings ?? {}).filter(
            ([key]) =>
              GENERATION_SETTING_KEYS.has(key) &&
              (supportsSampling || !SAMPLING_SETTING_KEYS.has(key)),
          ),
        );
        settings = {
          ...generationSettings,
          providerOptions: providerOptions
            ? Object.fromEntries(
                Object.entries(providerOptions).flatMap(([name, entries]) =>
                  entries === undefined
                    ? []
                    : [[name, v2ProviderOptionRecord(entries)] as const],
                ),
              )
            : undefined,
          headers: headers
            ? Object.fromEntries(
                Object.entries(headers).map(([key, value]) => [
                  key.toLowerCase(),
                  value,
                ]),
              )
            : undefined,
        };
        stepTimeout = modelSettings?.timeout?.stepMs;
        model = resolvedModel;
        instructions = await agent.getInstructions({ requestContext });
      }
      messageList.addSystem(instructions ?? null);
      const prompt = modelPrompt(messageList);
      abortSignal?.throwIfAborted();

      const record = (
        auditOutcome: 'allowed' | 'denied' | 'error',
        detail: {
          channel?: 'object' | 'answer';
          objectDigest?: string;
          policy?: string;
        } = {},
      ) =>
        audit.record({
          actor,
          action: 'agent.output.object',
          decision: auditOutcome,
          resource: `agent:${agent.id}`,
          detail: agentAuditDetail(requestContext, {
            channel: 'object',
            schemaDigest,
            repairs,
            ...(usage !== undefined ? { usage } : {}),
            ...detail,
          }),
        });

      const text = await generateText(
        model,
        settings,
        prompt,
        jsonSchema,
        bounds.maxObjectBytes,
        reportUsage,
        withTimeout(abortSignal, stepTimeout),
      ).catch((error: unknown) => {
        record('error');
        throw error;
      });
      if (text === undefined) {
        record('error');
        throw new GuardedStructuredOutputInvalidError(['$'], usage);
      }
      const validated = await validateObject(text, schema, propertyNames);
      if (!validated.valid) {
        const { issues } = validated;
        if (repairs === bounds.maxRepairs) {
          record('error');
          throw new GuardedStructuredOutputInvalidError(
            issues.map(({ path }) => path),
            usage,
          );
        }
        attempts.push({
          role: 'user',
          content: [
            {
              type: 'text',
              text: `Return valid JSON for the original schema. Issues: ${JSON.stringify(issues)}`,
            },
          ],
        });
        continue;
      }
      const { canonical } = validated;
      if (!withinBytes(canonical.snapshot, bounds.maxObjectBytes)) {
        record('error');
        throw new GuardedStructuredOutputInvalidError(['$'], usage);
      }
      abortSignal?.throwIfAborted();
      const decision = await policy.evaluateOutputValue({
        value: canonical.value,
        requestContext,
        actor,
      });
      if (decision.outcome === 'denied') {
        record('denied', {
          channel: decision.channel,
          policy: decision.policy,
        });
        throw new GuardedStructuredOutputRefusedError(
          decision.policy,
          decision.channel,
          usage,
        );
      }
      if (decision.outcome === 'error') {
        record('error');
        throw new Error('Guarded structured output policy evaluation failed');
      }
      const objectDigest = await digest(canonical.snapshot);
      abortSignal?.throwIfAborted();
      if (memory) {
        await saveExchange(
          agent,
          requestContext,
          memory,
          original,
          canonical.snapshot,
          abortSignal,
        );
      }
      record('allowed', { objectDigest });
      return {
        object: canonical.value,
        schemaDigest,
        objectDigest,
        repairs,
        ...(usage !== undefined ? { usage } : {}),
      };
    }
    throw new GuardedStructuredOutputInvalidError(['$'], usage);
  } catch (error) {
    if (
      usage === undefined ||
      error instanceof GuardedStructuredOutputInvalidError ||
      error instanceof GuardedStructuredOutputRefusedError
    ) {
      throw error;
    }
    const failure = new Error(
      error instanceof Error
        ? error.message
        : 'Guarded structured output failed',
      { cause: error },
    );
    if (error instanceof Error) failure.name = error.name;
    throw Object.assign(failure, { usage });
  } finally {
    if (usage !== undefined) onTotalUsage?.(usage);
  }
}

export function streamGuardedObject(
  call: StructuredCall,
): GuardedObjectStream<unknown> {
  let totalUsage: GuardedObjectUsage | undefined;
  const object = generateGuardedObject(call, (attemptUsage) => {
    totalUsage = { ...attemptUsage };
  }).then((result) => result.object);
  const readUsage = () => totalUsage;
  const usage = object.then(readUsage, readUsage);
  const usageDetail = () =>
    totalUsage === undefined ? {} : { usage: { ...totalUsage } };
  let cancelled = false;
  const fullStream = new ReadableStream<GuardedObjectStreamPart<unknown>>({
    start(controller) {
      return object.then(
        (value) => {
          if (cancelled) return;
          // The promise and stream can have different consumers.
          controller.enqueue({
            type: 'object-result',
            object: structuredClone(value),
          });
          controller.enqueue({ type: 'finish', ...usageDetail() });
          controller.close();
        },
        (error: unknown) => {
          if (cancelled) return;
          let code = 'STRUCTURED_OUTPUT_FAILED';
          if (error instanceof GuardedStructuredOutputRefusedError) {
            code = 'STRUCTURED_OUTPUT_REFUSED';
          } else if (error instanceof GuardedStructuredOutputInvalidError) {
            code = 'STRUCTURED_OUTPUT_INVALID';
          }
          controller.enqueue({
            type: 'error',
            error: { code },
            ...usageDetail(),
          });
          controller.close();
        },
      );
    },
    cancel() {
      cancelled = true;
    },
  });
  return { object, fullStream, usage };
}

async function saveExchange(
  agent: Pick<StructuredCall['agent'], 'getMemory'>,
  requestContext: RequestContext,
  binding: NonNullable<GuardedAgentCallOptions['memory']>,
  original: TextMessage[],
  snapshot: string,
  abortSignal?: AbortSignal,
): Promise<void> {
  const memory = await agent.getMemory({ requestContext });
  if (!memory) return;
  const memoryConfig = memory.getMergedThreadConfig();
  if (memoryConfig.readOnly) return;
  const threadId =
    requestContext.get(MASTRA_THREAD_ID_KEY) ??
    (typeof binding.thread === 'string' ? binding.thread : binding.thread.id);
  const resourceId =
    requestContext.get(MASTRA_RESOURCE_ID_KEY) ?? binding.resource;
  if (
    typeof threadId !== 'string' ||
    !threadId ||
    typeof resourceId !== 'string' ||
    !resourceId
  ) {
    throw new TypeError(
      'GuardedAgent: invalid memory binding in request context',
    );
  }
  const thread = await memory.getThreadById({ threadId });
  if (thread?.resourceId && thread.resourceId !== resourceId) {
    throw new Error(
      'GuardedAgent: memory thread belongs to a different resource',
    );
  }
  abortSignal?.throwIfAborted();
  if (!thread)
    await memory.createThread({ threadId, resourceId, memoryConfig });
  abortSignal?.throwIfAborted();
  const messages: TextMessage[] = [
    ...original,
    { role: 'assistant', content: [{ type: 'text', text: snapshot }] },
  ];
  await memory.saveMessages({
    memoryConfig,
    messages: messages.map((message) => ({
      ...textDBMessage(message),
      threadId,
      resourceId,
    })),
  });
}
