// SPDX-License-Identifier: Apache-2.0

import {
  Agent,
  type AgentConfig,
  type AgentExecutionOptionsBase,
  MessageList,
  type ToolsInput,
  TripWire,
} from '@mastra/core/agent';
import type {
  MastraDBMessage,
  MessageListInput,
} from '@mastra/core/agent/message-list';
import { Classifier } from '@mastra/core/classifier';
import { MastraScorer } from '@mastra/core/evals';
import {
  defaultGateways,
  findGatewayForModel,
  MastraGateway,
  type MastraModelGatewayInterface,
  ModelRouterLanguageModel,
  ModelsDevGateway,
} from '@mastra/core/llm';
import { MastraMemory } from '@mastra/core/memory';
import type {
  ComputeStateSignalArgs,
  ErrorProcessorOrWorkflow,
  InputProcessor,
  InputProcessorOrWorkflow,
  LLMRequestProcessorOrWorkflow,
  OutputProcessorOrWorkflow,
  ProcessInputArgs,
  ProcessInputResult,
  ProcessInputStepArgs,
  Processor,
} from '@mastra/core/processors';
import {
  isReservedRequestContextKey as isReservedMastraContextKey,
  MASTRA_INHERITED_MEMORY_KEY,
  RequestContext,
} from '@mastra/core/request-context';
import type { FullOutput, MastraModelOutput } from '@mastra/core/stream';
import {
  getEntryWorkflow,
  type StepFlowEntry,
  Workflow,
} from '@mastra/core/workflows';
import { z } from 'zod';

import { AuditLogger, agentAuditDetail } from '../audit/index.js';
import { assertKnownFields, readFrozenList } from '../host-input.js';
import { type Refusal, stopWithoutCallMessages } from '../input-refusal.js';
import {
  type PolicyBundle,
  policyBundleMetadata,
} from '../policy-bundle-binding.js';
import { PolicyEngine, type PolicyEvaluator } from '../policy-engine/index.js';
import {
  inputAssetUrls,
  UNCLASSIFIED_INPUT_CONTENT,
} from '../policy-engine/prompt-media.js';
import {
  callerOutcomeMessageIds,
  type PromptSnapshot,
  recordClientToolOutcomes,
  recordProcessorAdditions,
  snapshotPromptMessages,
} from '../processor-additions.js';
import {
  type ActorAuthorizationEvaluator,
  authorizeActor,
} from '../rbac/authorize.js';
import {
  ACTOR_CONTEXT_KEY,
  type Actor,
  actorFromRequestContext,
  RBACMiddleware,
  type Role,
} from '../rbac/index.js';
import { assertPrincipalKinds, type PrincipalKind } from '../rbac/principal.js';
import { readAllowedRoles } from '../rbac/roles.js';
import type {
  GuardedAgentCallOptions,
  GuardedStructuredCallOptions,
} from './call-options.js';
import {
  CLIENT_TOOL_OUTPUT_PROCESSOR_ID,
  clientToolOutputProcessor,
  type InputAssetCheck,
} from './client-tool-output.js';
import {
  createSignalRenderCompatProcessor,
  SIGNAL_RENDER_COMPAT_PROCESSOR,
  SIGNAL_RENDER_COMPAT_PROCESSOR_ID,
} from './signal-render-compat.js';
import {
  type GuardedObjectOutput,
  type GuardedObjectStream,
  type GuardedStructuredOutputOptions,
  generateGuardedObject,
  readStructuredOutputBounds,
  streamGuardedObject,
} from './structured-output.js';

export {
  assertAcceptedCallProviderOptions,
  providerOptionsCarryContent,
} from '../policy-engine/provider-options.js';
export type { GuardedAgentCallOptions } from './call-options.js';

const CLIENT_TOOL_OUTCOME_RECORDER_PROCESSOR_ID =
  'breakwater-client-tool-outcome-recorder';

const baseResolveInputProcessors = Reflect.get(
  Agent.prototype,
  'resolveInputProcessors',
);
const basePushMessageToSource = Reflect.get(
  MessageList.prototype,
  'pushMessageToSource',
);

const RESERVED_PROCESSOR_IDS = new Set([
  'breakwater-rbac',
  'breakwater-memory',
  'breakwater-input-assets',
  SIGNAL_RENDER_COMPAT_PROCESSOR_ID,
  CLIENT_TOOL_OUTPUT_PROCESSOR_ID,
  CLIENT_TOOL_OUTCOME_RECORDER_PROCESSOR_ID,
  'breakwater-policy-engine',
]);

const INPUT_ASSET_SCHEME_DENIED = 'input asset URL scheme is not allowed';
const INPUT_ASSET_CREDENTIALS_DENIED =
  'input asset URL credentials are not allowed';
const INPUT_ASSET_ORIGIN_DENIED = 'input asset URL origin is not allowed';
/** The reason a call stops when an input processor fails. */
const INPUT_PROCESSOR_FAILED = 'input processor failed';

const GUARDED_CALL_OPTION_KEY_SET: Record<
  keyof GuardedStructuredCallOptions,
  true
> = {
  requestContext: true,
  runId: true,
  memory: true,
  abortSignal: true,
  structuredOutput: true,
};

const GUARDED_CALL_OPTION_KEYS = new Set(
  Object.keys(GUARDED_CALL_OPTION_KEY_SET),
);

/** Well-known inter-package key for guarded host compatibility metadata. */
export const GUARDED_AGENT_HOST_PROTOCOL = Symbol.for(
  '@proofoftech/breakwater/guarded-agent-host/v1',
);

/** Runtime metadata consumed by hosts that cannot call the narrow handle. */
export type GuardedAgentHostProtocol =
  | { readonly version: 1; readonly supportsDurableStructuredOutput: false }
  | { readonly version: 2; readonly supportsDurableStructuredOutput: true };

const UNSAFE_CONSTRUCTION_KEYS = new Set([
  'agent',
  'inputProcessors',
  'outputProcessors',
  'errorProcessors',
  'errorProcessorDefaults',
  'maxProcessorRetries',
  'defaultGenerateOptionsLegacy',
  'defaultStreamOptionsLegacy',
  'defaultOptions',
  'defaultNetworkOptions',
  'backgroundTasks',
  'channels',
  'durable',
  'goal',
  'signals',
  'editor',
  'rawConfig',
  'knowledge',
  'scopes',
]);

// The hooks of core's Processor the guarded surfaces reason about. The
// forbidden sets below are derived from it, so a name dropped here is an excess
// property there.
type ProcessorHook = Extract<
  keyof Processor,
  | 'processInput'
  | 'processInputStep'
  | 'computeStateSignal'
  | 'processLLMRequest'
  | 'processLLMResponse'
  | 'processOutputStream'
  | 'processOutputResult'
  | 'processOutputStep'
  | 'processAPIError'
  | 'processToolResult'
>;

// The hooks an application input processor must implement.
const INPUT_PROCESSOR_REQUIRED_HOOKS = ['processInput'] as const;

// The hooks an application output processor must implement, in the order the
// validator reports a missing one.
const OUTPUT_PROCESSOR_REQUIRED_HOOKS = [
  'processOutputStream',
  'processOutputResult',
] as const;

// The hooks an application input processor may not implement: ProcessorHook
// without INPUT_PROCESSOR_REQUIRED_HOOKS.
type InputProcessorForbiddenHook = Exclude<
  ProcessorHook,
  (typeof INPUT_PROCESSOR_REQUIRED_HOOKS)[number]
>;

// The hooks an application output processor may not implement: ProcessorHook
// without OUTPUT_PROCESSOR_REQUIRED_HOOKS.
type OutputProcessorForbiddenHook = Exclude<
  ProcessorHook,
  (typeof OUTPUT_PROCESSOR_REQUIRED_HOOKS)[number]
>;

// Exhaustive over InputProcessorForbiddenHook: a hook ProcessorHook gains is a
// missing property here, one it drops an excess property. `Object.keys`
// preserves the literal's insertion order, so the order written here is the
// order checked, and a processor implementing several is refused for the first.
const INPUT_PROCESSOR_FORBIDDEN_HOOK_SET: Record<
  InputProcessorForbiddenHook,
  true
> = {
  processInputStep: true,
  computeStateSignal: true,
  processLLMRequest: true,
  processLLMResponse: true,
  processOutputStream: true,
  processOutputResult: true,
  processOutputStep: true,
  processAPIError: true,
  processToolResult: true,
};

const INPUT_PROCESSOR_FORBIDDEN_HOOKS = Object.keys(
  INPUT_PROCESSOR_FORBIDDEN_HOOK_SET,
) as readonly InputProcessorForbiddenHook[];

// Exhaustive over OutputProcessorForbiddenHook on the same terms.
const OUTPUT_PROCESSOR_FORBIDDEN_HOOK_SET: Record<
  OutputProcessorForbiddenHook,
  true
> = {
  processInput: true,
  processInputStep: true,
  computeStateSignal: true,
  processLLMRequest: true,
  processLLMResponse: true,
  processOutputStep: true,
  processAPIError: true,
  processToolResult: true,
};

const OUTPUT_PROCESSOR_FORBIDDEN_HOOKS = Object.keys(
  OUTPUT_PROCESSOR_FORBIDDEN_HOOK_SET,
) as readonly OutputProcessorForbiddenHook[];

type ProcessorMember = Exclude<keyof Processor, ProcessorHook>;

// Exhaustive over ProcessorMember: whether the application input processor
// wrapper carries each member from the processor it wraps. A member a Mastra
// release adds is a missing property here until it is classified.
const PROCESSOR_MEMBER_FORWARDING = {
  id: 'forward',
  name: 'forward',
  description: 'forward',
  // Mastra reads it from every configured input processor to decide whether
  // to add its own skill processor.
  providesSkillDiscovery: 'forward',
  spanType: 'forward',
  spanName: 'forward',
  spanAttributes: 'forward',
  onViolation: 'forward',
  __registerMastra: 'forward',
  // Read for output streams only.
  processDataParts: 'omit',
  // Read with computeStateSignal only, which validation refuses.
  stateId: 'omit',
  // Mastra writes it onto the processor object it runs.
  processorIndex: 'omit',
} satisfies Record<ProcessorMember, 'forward' | 'omit'>;

const FORWARDED_PROCESSOR_MEMBERS = (
  Object.keys(PROCESSOR_MEMBER_FORWARDING) as ProcessorMember[]
).filter((member) => PROCESSOR_MEMBER_FORWARDING[member] === 'forward');

// Forwarded members Mastra calls as methods of the object it holds, so they
// run bound to the wrapped processor. Mastra calls a function-valued span
// member unbound, so those are copied as they are.
const BOUND_PROCESSOR_MEMBERS: ReadonlySet<ProcessorMember> = new Set([
  'onViolation',
  '__registerMastra',
]);

/**
 * Application input processor accepted by {@link createGuardedAgent}.
 *
 * It can transform or reject the initial input only. Per-step, provider,
 * output, tool-result, and error hooks are unavailable because they can mutate
 * execution after the mandatory input gates have run.
 *
 * Its return value is applied to the call's message list as Mastra's durable
 * runner applies one, on every loop, except that a returned message Mastra
 * holds as both remembered and call input stays both, such as a remembered
 * assistant message with the caller's client tool outcome. A processor that
 * throws other than through its `abort` or a `TripWire`, or returns a value
 * that cannot be applied, stops the call with one `agent.input.processor`
 * error event and the reason `input processor failed`.
 *
 * The input policies read what the processor adds to the prompt, or changes
 * in it, outside the call's input, as they read the input: system messages
 * with their provider options, and messages of every other source, a history
 * message it rewrites through any source included, and a remembered message
 * carrying the caller's client tool outcome it keeps but moves out of the
 * call's input, read whole, stored history included. Client tool result
 * mapping applies to messages of the call's input; a moved message gets no
 * new `toModelOutput` mapping, and cached output is read and sent. A system
 * message it adds or changes must hold text alone in data properties, and
 * what it adds or changes must be a value `structuredClone` can copy, or the
 * call stops as above.
 *
 * A call that RBAC, an input policy or an application input processor
 * refuses has its input, its response messages, and every other non-system
 * message its application input processors added or changed, the refusing
 * processor's own included, and a remembered message carrying the caller's
 * client tool outcome a processor keeps but moves out of the input, even
 * before aborting or throwing, removed from Mastra's message list before it
 * stops. It saves none of them to memory, Mastra's durable loop generates no
 * thread title from them, and on `generate()` and `stream()` the result's
 * `messages` and `rememberedMessages` omit them, a history message such a
 * processor changed included.
 */
export interface GuardedInputProcessor {
  readonly id: string;
  readonly name?: string;
  readonly description?: string;
  processDataParts?: boolean;
  onViolation?: Processor['onViolation'];
  processInput: (args: ProcessInputArgs) =>
    | ProcessInputResult
    | null
    | undefined
    | void
    // biome-ignore lint/suspicious/noConfusingVoidType: an async processor with no `return` resolves to void, which the wrapper applies as nothing.
    | Promise<ProcessInputResult | null | undefined | void>;
  processInputStep?: never;
  computeStateSignal?: never;
  processLLMRequest?: never;
  processLLMResponse?: never;
  processOutputStream?: never;
  processOutputResult?: never;
  processOutputStep?: never;
  processAPIError?: never;
  processToolResult?: never;
}

/**
 * Application output processor accepted by {@link createGuardedAgent}.
 *
 * Both stream and final-result hooks are required so the processor enforces
 * the same rule on `stream()` and `generate()`.
 */
export interface GuardedOutputProcessor {
  readonly id: string;
  readonly name?: string;
  readonly description?: string;
  processDataParts?: boolean;
  onViolation?: Processor['onViolation'];
  processInput?: never;
  processInputStep?: never;
  computeStateSignal?: never;
  processLLMRequest?: never;
  processLLMResponse?: never;
  processOutputStream: NonNullable<Processor['processOutputStream']>;
  processOutputResult: NonNullable<Processor['processOutputResult']>;
  processOutputStep?: never;
  processAPIError?: never;
  processToolResult?: never;
}

type AssertNever<T extends never> = T;
type _GuardedInputProcessorDeclaresForbiddenHooks = AssertNever<
  Exclude<InputProcessorForbiddenHook, keyof GuardedInputProcessor>
>;
type _GuardedOutputProcessorDeclaresForbiddenHooks = AssertNever<
  Exclude<OutputProcessorForbiddenHook, keyof GuardedOutputProcessor>
>;

/** Fixed tool-selection behavior for every guarded execution. */
export type GuardedToolChoice = NonNullable<
  AgentExecutionOptionsBase<undefined>['toolChoice']
>;

/**
 * Construction-time configuration for a guarded Mastra agent.
 *
 * Processor and execution defaults are replaced by dedicated validated
 * fields. The factory never accepts an existing raw `Agent`.
 */
export type GuardedAgentConfig<
  TAgentId extends string = string,
  TTools extends ToolsInput = ToolsInput,
  TRequestContext extends Record<string, unknown> | unknown = unknown,
> = Omit<
  AgentConfig<TAgentId, TTools, undefined, TRequestContext, false>,
  | 'inputProcessors'
  | 'outputProcessors'
  | 'errorProcessors'
  | 'errorProcessorDefaults'
  | 'maxProcessorRetries'
  | 'defaultGenerateOptionsLegacy'
  | 'defaultStreamOptionsLegacy'
  | 'defaultOptions'
  | 'defaultNetworkOptions'
  | 'backgroundTasks'
  | 'channels'
  | 'durable'
  | 'goal'
  | 'signals'
  | 'editor'
  | 'rawConfig'
  | 'knowledge'
  | 'scopes'
> & {
  /** Exact actor roles authorized for direct and durable execution. */
  allowedRoles: readonly Role[];
  /**
   * Exact principal kinds authorized for direct and durable execution.
   * Defaults to `['human']`: an agent that does not name its automation denies
   * every scheduled, signal, service, and agent-delegated entry.
   */
  allowedPrincipalKinds?: readonly PrincipalKind[];
  /**
   * Optional synchronous authorization after the principal kind and role checks.
   * Each direct `generate` or `stream` call uses a shallow copy of the
   * caller's request context. Writes to context entries affect only that copy.
   */
  authorize?: ActorAuthorizationEvaluator;
  /**
   * Origins user file and image parts may name as network URLs, regardless of
   * who fetches them. Absent or empty refuses all network URLs; data: URLs
   * are inline data. Network URLs in the client tool outputs the call supplies
   * are checked too. The check runs again before each model step.
   * On the durable loop, signals drained before the first model step are not checked.
   * This is independent of connector egress allowlists.
   */
  allowedInputAssetOrigins?: readonly string[];
  /**
   * Provider IDs permitted at construction and guarded execution. With no
   * host allowlist, an SDK model's provider ID is self-declared by its factory.
   * Processor code that makes its own network calls without a Mastra model
   * is outside this check.
   */
  allowedProviders?: readonly string[];
  /**
   * Endpoint hostnames permitted at construction and guarded execution.
   * Entries may include a port. Requests require HTTPS, or WSS for WebSockets.
   * Use routed model IDs or router configs with a URL. This check refuses SDK
   * models because their endpoint cannot be verified. Processor code that
   * makes its own network calls without a Mastra model is outside this check.
   */
  allowedModelHosts?: readonly string[];
  /** Mandatory input and output policies, evaluated in array order. */
  policies: readonly PolicyEvaluator[];
  /** Required failure-isolated audit logger for every mandatory gate. */
  audit: AuditLogger;
  /** Fixed positive step budget for every execution. */
  maxSteps: number;
  /** Fixed tool-selection behavior for every execution. */
  toolChoice: GuardedToolChoice;
  /** Initial-input-only application processors. */
  applicationInputProcessors?: readonly GuardedInputProcessor[];
  /** Stream-and-result application output processors. */
  applicationOutputProcessors?: readonly GuardedOutputProcessor[];
  /** Enable guarded structured generation with these construction-time bounds. */
  structuredOutput?: GuardedStructuredOutputOptions;
};

/** The guarded-agent policy fields a policy bundle supplies instead of the agent's own config. */
export type GuardedAgentPolicyOptions = Pick<
  GuardedAgentConfig,
  | 'allowedRoles'
  | 'allowedPrincipalKinds'
  | 'authorize'
  | 'allowedInputAssetOrigins'
  | 'allowedProviders'
  | 'allowedModelHosts'
  | 'policies'
  | 'maxSteps'
  | 'toolChoice'
>;

/** Resolve an actor from trusted context for a bundle-bound guarded agent. */
export type PolicyBundleActorResolver = (
  requestContext: RequestContext | undefined,
) => Actor | undefined;

/** Wiring for an agent whose policy is selected by its ID from a bundle. */
export type BundledGuardedAgentConfig<
  TAgentId extends string = string,
  TTools extends ToolsInput = ToolsInput,
  TRequestContext extends Record<string, unknown> | unknown = unknown,
> = Omit<
  GuardedAgentConfig<TAgentId, TTools, TRequestContext>,
  keyof GuardedAgentPolicyOptions
> & {
  policyBundle: PolicyBundle;
};

const BUNDLED_AGENT_POLICY_KEYS = {
  allowedRoles: true,
  allowedPrincipalKinds: true,
  authorize: true,
  allowedInputAssetOrigins: true,
  allowedProviders: true,
  allowedModelHosts: true,
  policies: true,
  maxSteps: true,
  toolChoice: true,
} satisfies Record<keyof GuardedAgentPolicyOptions, true>;

// Every GuardedAgentConfig key: Breakwater's own options, then the keys it
// keeps from Mastra's AgentConfig. Mastra ignores a key its config does not
// declare, so a misspelled one would drop what the host configured; a key
// Mastra adds or removes fails to compile here.
const GUARDED_AGENT_CONFIG_KEYS = {
  ...BUNDLED_AGENT_POLICY_KEYS,
  policyBundle: true,
  audit: true,
  applicationInputProcessors: true,
  applicationOutputProcessors: true,
  structuredOutput: true,
  id: true,
  name: true,
  description: true,
  metadata: true,
  instructions: true,
  model: true,
  maxRetries: true,
  tools: true,
  hooks: true,
  workflows: true,
  mastra: true,
  pubsub: true,
  agents: true,
  scorers: true,
  memory: true,
  skills: true,
  skillsFormat: true,
  browser: true,
  voice: true,
  workspace: true,
  options: true,
  requestContextSchema: true,
  notifications: true,
  transform: true,
} satisfies Record<keyof GuardedAgentConfig | 'policyBundle', true>;

/**
 * Narrow in-process API for a guarded agent.
 *
 * This handle prevents accidental access to raw Mastra execution methods. It
 * is not a sandbox against hostile code running in the same JavaScript
 * process.
 */
export interface GuardedAgentHandle {
  /** Agent identifier used by catalogs and audit resources. */
  readonly id: string;
  /** Exact role allowlist enforced at every guarded entry. */
  readonly allowedRoles: readonly Role[];
  /** Exact principal-kind allowlist enforced at every guarded entry. */
  readonly allowedPrincipalKinds: readonly PrincipalKind[];
  /** Fixed maximum execution steps. */
  readonly maxSteps: number;
  /** Host compatibility metadata; not an alternate execution surface. */
  readonly [GUARDED_AGENT_HOST_PROTOCOL]: GuardedAgentHostProtocol;

  /** Generate a validated, policy-approved value using the supplied schema. */
  generate<T>(
    messages: MessageListInput,
    options: Omit<GuardedAgentCallOptions, 'structuredOutput'> & {
      structuredOutput: { readonly schema: z.ZodType<T> };
    },
  ): Promise<GuardedObjectOutput<T>>;

  /** Generate one unstructured result through all mandatory gates. */
  // ReturnType reads the last overload.
  generate(
    messages: MessageListInput,
    options: GuardedAgentCallOptions,
  ): Promise<FullOutput<undefined>>;

  /**
   * Stream the final policy-approved value using the supplied schema.
   * Cancelling `fullStream` stops event delivery while the model call continues
   * and an approved result still triggers any requested memory save and the
   * `allowed` audit event.
   */
  stream<T>(
    messages: MessageListInput,
    options: Omit<GuardedAgentCallOptions, 'structuredOutput'> & {
      structuredOutput: { readonly schema: z.ZodType<T> };
    },
  ): Promise<GuardedObjectStream<T>>;

  /** Stream one unstructured result through all mandatory gates. */
  stream(
    messages: MessageListInput,
    options: GuardedAgentCallOptions,
  ): Promise<MastraModelOutput<undefined>>;
}

const guardedAgentHandles = new WeakMap<
  object,
  { hasContentPolicies: boolean; hasExternalAuditSink: boolean }
>();

/** @internal Report the actual policy installation of a guarded agent. */
export function guardedAgentPolicyCoverage(agent: object) {
  return guardedAgentHandles.get(agent);
}

/** Return whether `value` was created by this package's guarded factory. */
export function isGuardedAgentHandle(
  value: unknown,
): value is GuardedAgentHandle {
  return (
    (typeof value === 'object' || typeof value === 'function') &&
    value !== null &&
    guardedAgentHandles.has(value)
  );
}

function assertConstructionOptions(options: object): void {
  for (const key of Reflect.ownKeys(options)) {
    if (typeof key === 'string' && UNSAFE_CONSTRUCTION_KEYS.has(key)) {
      throw new TypeError(
        `createGuardedAgent: construction option '${key}' is not allowed`,
      );
    }
  }
}

function assertGuardedMemoryTitleDisabled(memory: MastraMemory): void {
  const { generateTitle } = memory.getMergedThreadConfig();
  if (generateTitle !== undefined && generateTitle !== false) {
    throw new TypeError(
      "createGuardedAgent: disable generateTitle on the guarded agent's Memory",
    );
  }
}

type ModelSlots = {
  model: unknown;
  agents?: unknown;
  scorers?: unknown;
  memory?: unknown;
  workflows?: unknown;
  applicationInputProcessors?: readonly GuardedInputProcessor[];
  applicationOutputProcessors?: readonly GuardedOutputProcessor[];
};

const guardedModelSlots = new WeakMap<object, Omit<ModelSlots, 'model'>>();

// These bundled SDK defaults apply when the models.dev entry has no URL.
const modelRouterSdkUrls = new Map([
  ['anthropic', 'https://api.anthropic.com'],
  ['cerebras', 'https://api.cerebras.ai'],
  ['deepinfra', 'https://api.deepinfra.com'],
  ['gemini', 'https://generativelanguage.googleapis.com'],
  ['google', 'https://generativelanguage.googleapis.com'],
  ['openai', 'https://api.openai.com'],
  ['perplexity', 'https://api.perplexity.ai'],
  ['togetherai', 'https://api.together.xyz'],
  ['vercel', 'https://ai-gateway.vercel.sh'],
  ['xai', 'https://api.x.ai'],
]);

function modelAllowlistError(slot: string, reason: string): TypeError {
  return new TypeError(`createGuardedAgent: ${slot} ${reason}`);
}

function modelEndpoint(
  url: unknown,
  protocol: 'https:' | 'wss:',
): URL | undefined {
  if (typeof url !== 'string') return undefined;
  try {
    const endpoint = new URL(url);
    if (
      endpoint.protocol === protocol &&
      !endpoint.username &&
      !endpoint.password
    ) {
      return endpoint;
    }
  } catch {
    return undefined;
  }
}

function readModelAllowlist(
  name: 'allowedProviders' | 'allowedModelHosts',
  value: readonly string[] | undefined,
): readonly string[] | undefined {
  if (value === undefined) return undefined;
  return readFrozenList(
    `createGuardedAgent: ${name}`,
    value,
    (entry, index) => {
      const slot = `${name}[${index}]`;
      if (typeof entry !== 'string' || !/^[^\s*]+$/.test(entry)) {
        throw modelAllowlistError(slot, 'must be a non-empty string');
      }
      if (name === 'allowedProviders') return entry;
      const host = entry.toLowerCase();
      const endpoint = modelEndpoint(`https://${entry}`, 'https:');
      // URL omits the default port from its normalized host.
      if (
        !endpoint ||
        (endpoint.host !== host && `${endpoint.hostname}:443` !== host)
      ) {
        throw modelAllowlistError(
          slot,
          'must be a hostname with an optional port',
        );
      }
      return host;
    },
  );
}

function isModelSlotRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function modelSlotRecord(
  value: unknown,
  slot: string,
): Record<string, unknown> {
  if (!isModelSlotRecord(value)) {
    throw modelAllowlistError(slot, 'cannot be determined statically');
  }
  return value;
}

function assertAllowedModels(
  slots: ModelSlots,
  providers: ReadonlySet<string> | undefined,
  hosts: ReadonlySet<string> | undefined,
  customGateways: readonly MastraModelGatewayInterface[],
  prefix = '',
  visitedAgents = new WeakSet<object>(),
): void {
  const visitedWorkflows = new WeakSet<object>();
  const gateways = [...customGateways, ...defaultGateways];

  function checkHost(
    url: unknown,
    slot: string,
    protocol: 'https:' | 'wss:' = 'https:',
  ): void {
    if (!hosts) return;
    const endpoint = modelEndpoint(url, protocol);
    if (!endpoint) {
      throw modelAllowlistError(slot, 'has no determinable model host');
    }
    if (
      !hosts.has(endpoint.hostname) &&
      !hosts.has(`${endpoint.hostname}:${endpoint.port || '443'}`)
    ) {
      throw modelAllowlistError(
        slot,
        'uses a model host outside allowedModelHosts',
      );
    }
  }

  function checkModel(value: unknown, slot: string): void {
    let provider: string | undefined;
    let url: unknown;
    const model =
      typeof value === 'string' ? undefined : modelSlotRecord(value, slot);
    if (model && 'specificationVersion' in model) {
      if (hosts) {
        throw modelAllowlistError(slot, 'has no determinable model host');
      }
      provider =
        typeof model.provider === 'string'
          ? model.provider.split('.')[0]
          : undefined;
    } else {
      const route =
        typeof value === 'string'
          ? value
          : typeof model?.providerId === 'string' &&
              typeof model.modelId === 'string'
            ? `${model.providerId}/${model.modelId}`
            : model?.id;
      if (typeof route !== 'string') {
        throw modelAllowlistError(slot, 'has no determinable model provider');
      }
      try {
        provider = new ModelRouterLanguageModel(route, [...customGateways])
          .provider;
        url = model?.url;
        if (hosts && url === undefined) {
          const gateway = findGatewayForModel(route, gateways);
          if (
            gateway instanceof ModelsDevGateway &&
            defaultGateways.includes(gateway)
          ) {
            url = gateway.buildUrl(route) ?? modelRouterSdkUrls.get(provider);
          } else if (
            gateway instanceof MastraGateway &&
            defaultGateways.includes(gateway)
          ) {
            // The bundled gateway reads its base URL synchronously behind buildUrl.
            const readBaseUrl = Reflect.get(gateway, 'getBaseUrl');
            if (typeof readBaseUrl === 'function') {
              url = Reflect.apply(readBaseUrl, gateway, []);
            }
          }
        }
      } catch {
        throw modelAllowlistError(slot, 'has no determinable model route');
      }
    }
    if (typeof provider !== 'string' || provider.length === 0) {
      throw modelAllowlistError(slot, 'has no determinable model provider');
    }
    if (providers && !providers.has(provider)) {
      throw modelAllowlistError(
        slot,
        'uses a provider outside allowedProviders',
      );
    }
    checkHost(url, slot);
  }

  function checkTransport(value: unknown, slot: string): void {
    if (!hosts || value === undefined) return;
    const options = modelSlotRecord(value, slot);
    for (const key of ['openai', 'azure']) {
      const provider = options[key];
      if (provider === undefined) continue;
      const { websocket } = modelSlotRecord(provider, `${slot}.${key}`);
      if (websocket === undefined) continue;
      const path = `${slot}.${key}.websocket`;
      const { url } = modelSlotRecord(websocket, path);
      if (url !== undefined) checkHost(url, path, 'wss:');
    }
  }

  function checkModelSelection(value: unknown, slot: string): void {
    if (!Array.isArray(value)) {
      checkModel(value, slot);
      return;
    }
    readFrozenList(
      slot,
      value,
      (entry, index) => {
        const path = `${slot}[${index}]`;
        const fallback = modelSlotRecord(entry, path);
        checkModel(fallback.model, `${path}.model`);
        checkTransport(fallback.providerOptions, `${path}.providerOptions`);
      },
      true,
    );
  }

  function checkMemory(value: unknown, slot: string): void {
    if (value === undefined) return;
    if (!(value instanceof MastraMemory)) {
      throw modelAllowlistError(slot, 'cannot be determined statically');
    }
    if (value.embedder !== undefined) {
      checkModel(value.embedder, `${slot}.embedder`);
    }
    const { generateTitle, observationalMemory } =
      value.getMergedThreadConfig();
    if (
      typeof generateTitle === 'object' &&
      generateTitle.model !== undefined
    ) {
      checkModel(generateTitle.model, `${slot}.generateTitle.model`);
    }
    if (!observationalMemory) return;
    const config = observationalMemory === true ? {} : observationalMemory;
    if (config.enabled === false) return;
    const path = `${slot}.observationalMemory`;
    checkModelSelection(
      config.observation?.model ?? config.model,
      `${path}.observation.model`,
    );
    checkModelSelection(
      config.reflection?.model ?? config.model,
      `${path}.reflection.model`,
    );
    checkTransport(
      config.observation?.providerOptions,
      `${path}.observation.providerOptions`,
    );
    checkTransport(
      config.reflection?.providerOptions,
      `${path}.reflection.providerOptions`,
    );
  }

  function checkScorer(value: unknown, slot: string): void {
    const { scorer } = modelSlotRecord(value, slot);
    if (!(scorer instanceof MastraScorer)) {
      throw modelAllowlistError(slot, 'cannot be determined statically');
    }
    const judge = scorer.judge;
    if (judge !== undefined) {
      checkModel(judge.model, `${slot}.judge.model`);
      checkMemory(judge.memory, `${slot}.judge.memory`);
    }
    if (!scorer.getSteps().some((step) => step.type === 'prompt')) return;
    // The public step summaries omit judge overrides.
    readFrozenList(
      `${slot}.steps`,
      Reflect.get(scorer, 'steps'),
      (step, index) => {
        const path = `${slot}.steps[${index}]`;
        const { isPromptObject, definition } = modelSlotRecord(step, path);
        if (isPromptObject === false) return;
        const { judge: override } = modelSlotRecord(definition, path);
        const stepJudge =
          override === undefined
            ? {}
            : modelSlotRecord(override, `${path}.judge`);
        if (stepJudge.model !== undefined || judge === undefined) {
          checkModel(stepJudge.model, `${path}.judge.model`);
        }
      },
    );
  }

  function checkRecord(
    value: unknown,
    slot: string,
    check: (entry: unknown, path: string) => void,
  ): void {
    if (value === undefined) return;
    for (const [key, entry] of Object.entries(modelSlotRecord(value, slot))) {
      check(entry, `${slot}[${JSON.stringify(key)}]`);
    }
  }

  function checkAgent(value: unknown, slot: string): void {
    if (!(value instanceof Agent)) {
      throw modelAllowlistError(slot, 'cannot be determined statically');
    }
    if (visitedAgents.has(value)) return;
    visitedAgents.add(value);
    const nested = guardedModelSlots.get(value);
    const { model } = value.__getOverridableFields();
    assertAllowedModels(
      { ...nested, model },
      providers,
      hosts,
      Object.values(value.getMastraInstance()?.listGateways() ?? {}),
      `${slot}.`,
      visitedAgents,
    );
    if (!nested) {
      // Core exposes no static reader for a raw agent's memory, scorers or workflows.
      throw modelAllowlistError(
        slot,
        'has nested model slots that cannot be determined statically',
      );
    }
  }

  function checkProcessors(
    processors: readonly (GuardedInputProcessor | GuardedOutputProcessor)[],
    slot: string,
  ): void {
    for (const [index, processor] of processors.entries()) {
      for (const key of Reflect.ownKeys(processor)) {
        const path = `${slot}[${index}].${String(key)}`;
        const descriptor = Object.getOwnPropertyDescriptor(processor, key);
        if (!descriptor || !('value' in descriptor)) {
          throw modelAllowlistError(path, 'cannot be read statically');
        }
        if (descriptor.value instanceof Agent) {
          checkAgent(descriptor.value, path);
        }
      }
    }
  }

  function checkWorkflowStep(entry: StepFlowEntry, slot: string): void {
    switch (entry.type) {
      case 'agent': {
        const path = `${slot}[${JSON.stringify(entry.id)}]`;
        checkAgent(entry.agent, `${path}.agent`);
        break;
      }
      case 'classifier': {
        const path = `${slot}[${JSON.stringify(entry.id)}].classifier`;
        if (!(entry.classifier instanceof Classifier)) {
          throw modelAllowlistError(path, 'cannot be determined statically');
        }
        checkModel(entry.classifier.model, `${path}.model`);
        checkTransport(
          entry.options?.providerOptions,
          `${path}.providerOptions`,
        );
        break;
      }
      case 'step': {
        const path = `${slot}[${JSON.stringify(entry.step.id)}]`;
        const nested = getEntryWorkflow(entry);
        if (nested) {
          checkWorkflow(nested, path);
        } else if ('component' in entry.step) {
          if (entry.step.component === 'AGENT') {
            throw modelAllowlistError(`${path}.agent`, 'cannot be read');
          }
          if (entry.step.component === 'PROCESSOR') {
            // Core captures the processor inside the step's execute closure.
            throw modelAllowlistError(`${path}.processor`, 'cannot be read');
          }
        }
        break;
      }
      case 'parallel':
      case 'conditional':
        for (const step of entry.steps) checkWorkflowStep(step, slot);
        break;
      case 'loop':
      case 'foreach':
        checkWorkflowStep(entry.step, slot);
        break;
      case 'tool':
      case 'mapping':
      case 'sleep':
      case 'sleepUntil':
        break;
      default:
        throw modelAllowlistError(slot, 'contains an unreadable step');
    }
  }

  function checkWorkflow(value: unknown, slot: string): void {
    if (!(value instanceof Workflow)) {
      throw modelAllowlistError(slot, 'cannot be determined statically');
    }
    if (visitedWorkflows.has(value)) return;
    visitedWorkflows.add(value);
    const graph = value.stepGraph;
    if (!Array.isArray(graph)) {
      throw modelAllowlistError(`${slot}.steps`, 'cannot be read');
    }
    for (const entry of graph) {
      if (!entry) {
        throw modelAllowlistError(
          `${slot}.steps`,
          'contains an unreadable step',
        );
      }
      checkWorkflowStep(entry, `${slot}.steps`);
    }
    for (const [id, step] of Object.entries(value.steps)) {
      checkRecord(
        step.scorers,
        `${slot}.steps[${JSON.stringify(id)}].scorers`,
        checkScorer,
      );
    }
  }

  checkModelSelection(slots.model, `${prefix}model`);
  checkRecord(slots.agents, `${prefix}agents`, checkAgent);
  checkRecord(slots.scorers, `${prefix}scorers`, checkScorer);
  checkMemory(slots.memory, `${prefix}memory`);
  checkRecord(slots.workflows, `${prefix}workflows`, checkWorkflow);
  checkProcessors(
    slots.applicationInputProcessors ?? [],
    `${prefix}applicationInputProcessors`,
  );
  checkProcessors(
    slots.applicationOutputProcessors ?? [],
    `${prefix}applicationOutputProcessors`,
  );
}

function readAllowedInputAssetOrigins(value: unknown): readonly string[] {
  if (value === undefined) return Object.freeze([]);
  const subject = 'createGuardedAgent: allowedInputAssetOrigins';
  return readFrozenList(subject, value, (entry, index) => {
    const prefix = `${subject}[${index}]`;
    if (typeof entry !== 'string') {
      throw new TypeError(`${prefix} must be a string`);
    }
    if (entry.includes('*')) {
      throw new TypeError(
        `${prefix}: wildcards are not supported; list each origin`,
      );
    }
    if (/[@?#]/.test(entry)) {
      throw new TypeError(
        `${prefix} must not contain userinfo, query, or fragment`,
      );
    }
    let url: URL;
    try {
      url = new URL(entry);
    } catch {
      throw new TypeError(`${prefix} must be a URL origin`);
    }
    if (url.protocol !== 'http:' && url.protocol !== 'https:') {
      throw new TypeError(`${prefix} must use http or https`);
    }
    if (entry.includes('\\') || !/^https?:\/\/[^/]+\/?$/i.test(entry)) {
      throw new TypeError(`${prefix} must be an origin without a path`);
    }
    return url.origin;
  });
}

function inputAssetCheck(
  origins: readonly string[],
  resource: string,
  audit: AuditLogger,
): InputAssetCheck {
  const allowed = new Set(origins);
  return (args, readUrls) => {
    let reason: string | undefined;
    let decision: 'denied' | 'error' = 'denied';
    try {
      for (const url of readUrls()) {
        if (url.protocol !== 'http:' && url.protocol !== 'https:') {
          reason = INPUT_ASSET_SCHEME_DENIED;
        } else if (url.username || url.password) {
          reason = INPUT_ASSET_CREDENTIALS_DENIED;
        } else if (!allowed.has(url.origin)) {
          reason = INPUT_ASSET_ORIGIN_DENIED;
        }
        if (reason !== undefined) break;
      }
    } catch {
      // An unreadable asset prompt has the same audit result as unreadable policy input.
      reason = UNCLASSIFIED_INPUT_CONTENT;
      decision = 'error';
    }
    const refusalReason = reason;
    if (refusalReason === undefined) return args.messageList;
    try {
      audit.record({
        actor: actorFromRequestContext(args.requestContext) ?? null,
        action:
          decision === 'error' ? 'agent.input.policy' : 'agent.input.asset',
        resource,
        decision,
        reason: refusalReason,
        detail: agentAuditDetail(args.requestContext),
      });
    } finally {
      stopWithoutCallMessages(args.messageList, {}, () =>
        args.abort(refusalReason),
      );
    }
  };
}

// Mastra builds llmPrompt and downloads user asset URLs after input processors,
// including history on every call, and drained signals join the list between
// steps. Each step runs input processors' processInputStep before the prompt
// build; this hook checks the list then. It returns nothing because core
// assigns a returned list into the step input.
// prepareForDurableExecution logs and skips non-tripwire input-processor errors,
// so refusals use a tripwire.
function inputAssetProcessor(check: InputAssetCheck): InputProcessor {
  return {
    id: 'breakwater-input-assets',
    processInput(args) {
      return check(args, () => inputAssetUrls(args.messageList.get.all.db()));
    },
    processInputStep(args) {
      check(args, () => inputAssetUrls(args.messageList.get.all.db()));
    },
  };
}

function assertToolChoice(toolChoice: GuardedToolChoice): GuardedToolChoice {
  if (
    toolChoice === 'auto' ||
    toolChoice === 'none' ||
    toolChoice === 'required'
  ) {
    return toolChoice;
  }
  if (
    !toolChoice ||
    typeof toolChoice !== 'object' ||
    Object.getPrototypeOf(toolChoice) !== Object.prototype ||
    Reflect.ownKeys(toolChoice).some(
      (key) => key !== 'type' && key !== 'toolName',
    ) ||
    toolChoice.type !== 'tool' ||
    typeof toolChoice.toolName !== 'string' ||
    toolChoice.toolName.length === 0
  ) {
    throw new TypeError(
      'createGuardedAgent: toolChoice must be auto, none, required, or one named tool',
    );
  }
  return Object.freeze({
    type: 'tool' as const,
    toolName: toolChoice.toolName,
  });
}

function assertProcessorId(processor: Processor, kind: string): void {
  if (typeof processor.id !== 'string' || processor.id.length === 0) {
    throw new TypeError(
      `createGuardedAgent: ${kind} processor id must be non-empty`,
    );
  }
  if (RESERVED_PROCESSOR_IDS.has(processor.id)) {
    throw new TypeError(
      `createGuardedAgent: application processor id '${processor.id}' is reserved`,
    );
  }
}

function hasHook(processor: Processor, hook: ProcessorHook): boolean {
  return typeof processor[hook] === 'function';
}

function validateApplicationProcessors(
  side: 'input',
  processors: readonly GuardedInputProcessor[],
): readonly GuardedInputProcessor[];
function validateApplicationProcessors(
  side: 'output',
  processors: readonly GuardedOutputProcessor[],
): readonly GuardedOutputProcessor[];
function validateApplicationProcessors(
  side: 'input' | 'output',
  processors: unknown,
): readonly (GuardedInputProcessor | GuardedOutputProcessor)[] {
  const { field, requiredHooks, forbiddenHooks } = {
    input: {
      field: 'applicationInputProcessors',
      requiredHooks: INPUT_PROCESSOR_REQUIRED_HOOKS,
      forbiddenHooks: INPUT_PROCESSOR_FORBIDDEN_HOOKS,
    },
    output: {
      field: 'applicationOutputProcessors',
      requiredHooks: OUTPUT_PROCESSOR_REQUIRED_HOOKS,
      forbiddenHooks: OUTPUT_PROCESSOR_FORBIDDEN_HOOKS,
    },
  }[side];
  return readFrozenList(`createGuardedAgent: ${field}`, processors, (entry) => {
    if (!entry || typeof entry !== 'object') {
      throw new TypeError(
        `createGuardedAgent: application ${side} processors must be processor objects`,
      );
    }
    const processor = entry as Processor;
    assertProcessorId(processor, `application ${side}`);
    for (const hook of requiredHooks) {
      if (!hasHook(processor, hook)) {
        throw new TypeError(
          `createGuardedAgent: ${side} processor '${processor.id}' must implement ${hook}`,
        );
      }
    }
    for (const hook of forbiddenHooks) {
      if (hasHook(processor, hook)) {
        throw new TypeError(
          `createGuardedAgent: ${side} processor '${processor.id}' must not implement ${hook}`,
        );
      }
    }
    return processor as GuardedInputProcessor | GuardedOutputProcessor;
  });
}

const INPUT_RESULT_NOT_APPLICABLE =
  'an application input processor returned a value that cannot be applied';

function isObjectValue(value: unknown): value is object {
  return (
    (typeof value === 'object' && value !== null) || typeof value === 'function'
  );
}

type MessageSourceChecker = ReturnType<MessageList['makeMessageSourceChecker']>;

function applyInputMessages(
  messageList: MessageList,
  messages: readonly MastraDBMessage[],
  before: readonly string[],
  check: MessageSourceChecker,
): void {
  const omitted = before.filter(
    (id) => !messages.some((message) => message.id === id),
  );
  if (omitted.length > 0) messageList.removeByIds(omitted);
  const systemEntries = messages.filter(({ role }) => role === 'system');
  const otherEntries = messages.filter(({ role }) => role !== 'system');
  const sharedIds = new Set<string>();
  for (const entry of systemEntries) {
    messageList.addSystem(
      entry.content.content ??
        entry.content.parts
          ?.map((part) => (part.type === 'text' ? part.text : ''))
          .join('\n') ??
        '',
    );
  }
  for (const entry of otherEntries) {
    messageList.removeByIds([entry.id]);
    messageList.add(entry, check.getSource(entry) ?? 'input', {
      merge: false,
    });
    if (check.memory.has(entry.id) && check.input.has(entry.id)) {
      sharedIds.add(entry.id);
    }
  }
  // getSource names memory first, so a message Mastra held as both remembered
  // and call input, such as a caller's client tool outcome merged into a
  // remembered message, would leave the input the policies read and Mastra
  // saves. pushMessageToSource returns it without add's part stamping, which
  // would change its fingerprint and record it as a processor change.
  if (sharedIds.size > 0) {
    for (const message of messageList.get.all.db()) {
      if (sharedIds.has(message.id)) {
        Reflect.apply(basePushMessageToSource, messageList, [message, 'input']);
      }
    }
  }
}

// Applies an input processor's return value to the call's message list. A
// returned system entry keeps its id in the input, as Mastra's durable
// runner keeps it; Mastra's standard loop removes that id, so a processor
// returning its input as system entries would leave the input policies an
// empty input. `before` holds the ids of the processor's `messages`,
// including thread history.
function applyInputResult(
  messageList: MessageList,
  result: unknown,
  before: readonly string[],
  check: MessageSourceChecker,
): void {
  if (!result || result === messageList) return;
  if (result instanceof MessageList || typeof result !== 'object') {
    throw new TypeError(INPUT_RESULT_NOT_APPLICABLE);
  }
  if (Array.isArray(result)) {
    applyInputMessages(messageList, result, before, check);
    return;
  }
  const { messages, systemMessages } = result as {
    messages?: unknown;
    systemMessages?: unknown;
  };
  if (!Array.isArray(messages) || !Array.isArray(systemMessages)) {
    throw new TypeError(INPUT_RESULT_NOT_APPLICABLE);
  }
  messageList.replaceAllSystemMessages(systemMessages);
  applyInputMessages(messageList, messages, before, check);
}

// The members of `inner` that the wrapper carries.
function forwardedMembers(
  inner: GuardedInputProcessor | InputProcessor,
): Record<string, unknown> {
  const members: Record<string, unknown> = {};
  for (const member of FORWARDED_PROCESSOR_MEMBERS) {
    const value: unknown = (inner as Processor)[member];
    if (value === undefined) continue;
    if (!BOUND_PROCESSOR_MEMBERS.has(member)) {
      members[member] = value;
    } else if (typeof value === 'function') {
      members[member] = value.bind(inner);
    }
  }
  return members;
}

function failInputProcessor(
  args: Pick<
    ProcessInputArgs | ProcessInputStepArgs,
    'messageList' | 'abort' | 'requestContext'
  >,
  resource: string,
  audit: AuditLogger,
  processorId: string,
  refusal: Refusal = {},
): never {
  try {
    audit.record({
      actor: actorFromRequestContext(args.requestContext) ?? null,
      action: 'agent.input.processor',
      resource,
      decision: 'error',
      reason: INPUT_PROCESSOR_FAILED,
      detail: agentAuditDetail(args.requestContext, { processor: processorId }),
    });
  } finally {
    stopWithoutCallMessages(args.messageList, refusal, () =>
      args.abort(INPUT_PROCESSOR_FAILED),
    );
  }
}

function isForwardedAbortOrTripWire(
  error: unknown,
  abortErrors: WeakSet<object>,
): boolean {
  return (
    (isObjectValue(error) && abortErrors.has(error)) ||
    error instanceof TripWire
  );
}

function forwardingProcessorAbort(incomingAbort: ProcessInputArgs['abort']): {
  abort: ProcessInputArgs['abort'];
  abortErrors: WeakSet<object>;
} {
  // Every error the forwarded abort threw, so a processor that aborts
  // twice is still recognised.
  const abortErrors = new WeakSet<object>();
  const abort: ProcessInputArgs['abort'] = (reason, options) => {
    try {
      return incomingAbort(reason, options);
    } catch (error) {
      if (isObjectValue(error)) abortErrors.add(error);
      throw error;
    }
  };
  return { abort, abortErrors };
}

function guardMemoryInputProcessor(
  inner: InputProcessor,
  resource: string,
  audit: AuditLogger,
): InputProcessor {
  const processInput = inner.processInput?.bind(inner);
  const processInputStep = inner.processInputStep?.bind(inner);
  const computeStateSignal = inner.computeStateSignal?.bind(inner);
  const run = async (
    args: ProcessInputArgs | ProcessInputStepArgs | ComputeStateSignalArgs,
    hook: (args: never) => unknown,
  ): Promise<unknown> => {
    const { abort, abortErrors } = forwardingProcessorAbort(args.abort);
    try {
      return await hook({ ...args, abort } as never);
    } catch (error) {
      if (isForwardedAbortOrTripWire(error, abortErrors)) throw error;
      return failInputProcessor(args, resource, audit, inner.id);
    }
  };
  return {
    ...forwardedMembers(inner),
    ...(inner.stateId !== undefined ? { stateId: inner.stateId } : {}),
    ...(processInput
      ? { processInput: (args: ProcessInputArgs) => run(args, processInput) }
      : {}),
    ...(processInputStep
      ? {
          processInputStep: (args: ProcessInputStepArgs) =>
            run(args, processInputStep),
        }
      : {}),
    ...(computeStateSignal
      ? {
          computeStateSignal: (args: ComputeStateSignalArgs) =>
            run(args, computeStateSignal),
        }
      : {}),
  } as InputProcessor;
}

// Mastra's durable preparation logs an input processor's error, unless it is
// a tripwire, and runs the model past every later processor, the policy
// engine included. The wrapper applies the processor's return value itself
// and returns the list, so Mastra applies nothing after it, and turns any
// error other than the processor's own abort or tripwire into an audited
// abort. Either way the refusal drops the call's messages, those the
// processor added or changed before it failed included, and remembered
// caller outcomes it moved out of the input. Those moved messages and what
// the processor adds or changes outside the input are recorded for the policy
// engine. The wrapper stays extensible: Mastra writes `processorIndex` onto it.
function guardInputProcessor(
  inner: GuardedInputProcessor,
  resource: string,
  audit: AuditLogger,
): InputProcessor {
  return {
    ...forwardedMembers(inner),
    async processInput(args: ProcessInputArgs): Promise<ProcessInputResult> {
      const { abort, abortErrors } = forwardingProcessorAbort(args.abort);
      let snapshot: PromptSnapshot | undefined;
      let outcomeIds: ReadonlySet<string> | undefined;
      try {
        const { messageList } = args;
        outcomeIds = callerOutcomeMessageIds(messageList);
        // Durable preparation passes input-only args.messages; the list includes loaded history.
        const messages = messageList.get.all.db();
        const beforeIds = messages.map(({ id }) => id);
        const check = messageList.makeMessageSourceChecker();
        snapshot = snapshotPromptMessages(messageList);
        const result: unknown = await inner.processInput({
          ...args,
          messages,
          abort,
        });
        applyInputResult(messageList, result, beforeIds, check);
        recordProcessorAdditions(messageList, snapshot, {
          callerOutcomeMessageIds: outcomeIds,
        });
      } catch (error) {
        const refusal: Refusal = {
          snapshot,
          callerOutcomeMessageIds: outcomeIds,
        };
        if (isForwardedAbortOrTripWire(error, abortErrors)) {
          return stopWithoutCallMessages(args.messageList, refusal, () => {
            throw error;
          });
        }
        return failInputProcessor(args, resource, audit, inner.id, refusal);
      }
      return args.messageList;
    },
  } as InputProcessor;
}

function guardedCallOptions(
  options: unknown,
  allowStructuredOutput = false,
): GuardedStructuredCallOptions {
  if (!options || typeof options !== 'object' || Array.isArray(options)) {
    throw new TypeError(
      'GuardedAgent: options must be a plain object with requestContext',
    );
  }
  const prototype = Object.getPrototypeOf(options);
  if (prototype !== Object.prototype && prototype !== null) {
    throw new TypeError('GuardedAgent: options must be a plain object');
  }
  for (const key of Reflect.ownKeys(options)) {
    if (
      typeof key !== 'string' ||
      !GUARDED_CALL_OPTION_KEYS.has(key) ||
      (key === 'structuredOutput' && !allowStructuredOutput)
    ) {
      throw new TypeError(
        `GuardedAgent: call option '${String(key)}' is not allowed`,
      );
    }
    const descriptor = Object.getOwnPropertyDescriptor(options, key);
    if (descriptor?.get || descriptor?.set) {
      throw new TypeError(
        `GuardedAgent: call option '${key}' must be a data property`,
      );
    }
  }
  const candidate = options as Partial<GuardedStructuredCallOptions>;
  if (!(candidate.requestContext instanceof RequestContext)) {
    throw new TypeError(
      'GuardedAgent: requestContext is required and must be a RequestContext',
    );
  }
  for (const key of candidate.requestContext.keys()) {
    if (isReservedMastraContextKey(key)) {
      throw new TypeError('GuardedAgent: reserved Mastra request context key');
    }
  }
  if (candidate.runId !== undefined && typeof candidate.runId !== 'string') {
    throw new TypeError('GuardedAgent: runId must be a string');
  }
  const memory =
    candidate.memory !== undefined
      ? guardedMemoryOption(candidate.memory as unknown)
      : undefined;
  const structuredOutput =
    Object.hasOwn(options, 'structuredOutput') &&
    candidate.structuredOutput !== undefined
      ? guardedStructuredOutputOption(candidate.structuredOutput)
      : undefined;
  return Object.freeze({
    requestContext: candidate.requestContext,
    ...(candidate.runId !== undefined ? { runId: candidate.runId } : {}),
    ...(memory !== undefined ? { memory } : {}),
    ...(candidate.abortSignal !== undefined
      ? { abortSignal: candidate.abortSignal }
      : {}),
    ...(structuredOutput !== undefined ? { structuredOutput } : {}),
  });
}

const MEMORY_OPTION_KEYS: ReadonlySet<string> = new Set(['thread', 'resource']);
const MEMORY_THREAD_KEYS: ReadonlySet<string> = new Set(['id']);
const STRUCTURED_OUTPUT_OPTION_KEYS: ReadonlySet<string> = new Set(['schema']);

// The own data fields of a plain object, or a TypeError naming what is
// refused.
function readDataFields(
  label: string,
  value: unknown,
  keys: ReadonlySet<string>,
): Readonly<Record<string, unknown>> {
  const prototype =
    typeof value === 'object' && value !== null && !Array.isArray(value)
      ? Object.getPrototypeOf(value)
      : undefined;
  if (prototype !== Object.prototype && prototype !== null) {
    throw new TypeError(`GuardedAgent: ${label} must be a plain object`);
  }
  const fields = value as Readonly<Record<string, unknown>>;
  for (const key of Reflect.ownKeys(fields)) {
    if (typeof key !== 'string' || !keys.has(key)) {
      throw new TypeError(
        `GuardedAgent: ${label} field '${String(key)}' is not allowed`,
      );
    }
    const descriptor = Object.getOwnPropertyDescriptor(fields, key);
    if (descriptor?.get || descriptor?.set) {
      throw new TypeError(
        `GuardedAgent: ${label} field '${key}' must be a data property`,
      );
    }
  }
  return fields;
}

function guardedStructuredOutputOption(
  value: unknown,
): NonNullable<GuardedStructuredCallOptions['structuredOutput']> {
  const fields = readDataFields(
    'structuredOutput',
    value,
    STRUCTURED_OUTPUT_OPTION_KEYS,
  );
  if (
    !Object.hasOwn(fields, 'schema') ||
    !(fields.schema instanceof z.ZodType)
  ) {
    throw new TypeError(
      'GuardedAgent: structuredOutput.schema must be a Zod 4 schema',
    );
  }
  return Object.freeze({ schema: fields.schema });
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0;
}

// Mastra takes a memory option's `options` as the call's memory configuration
// and saves a thread object's other fields; working memory renders both, the
// thread's metadata included, into the system prompt, which the input policies
// do not read. Only the thread and resource ids pass, copied.
function guardedMemoryOption(
  memory: unknown,
): NonNullable<GuardedAgentCallOptions['memory']> {
  const fields = readDataFields('memory', memory, MEMORY_OPTION_KEYS);
  const { thread, resource } = fields;
  let threadId: string | { readonly id: string };
  if (isNonEmptyString(thread)) {
    threadId = thread;
  } else if (typeof thread === 'object' && thread !== null) {
    const { id } = readDataFields('memory.thread', thread, MEMORY_THREAD_KEYS);
    if (!isNonEmptyString(id)) {
      throw new TypeError(
        'GuardedAgent: memory.thread.id must be a non-empty string',
      );
    }
    threadId = Object.freeze({ id });
  } else {
    throw new TypeError(
      'GuardedAgent: memory.thread must be a non-empty string or an object whose only field is a non-empty string id',
    );
  }
  if (!isNonEmptyString(resource)) {
    throw new TypeError(
      'GuardedAgent: memory.resource must be a non-empty string',
    );
  }
  return Object.freeze({ thread: threadId, resource });
}

// Mastra moves a system-role message into the call's system messages, which
// the input policies do not read, and gives it instruction authority. System
// instructions belong in the agent's `instructions`. The entries are
// normalized as Mastra's `MessageList.add` normalizes them: it flattens one
// nested list and throws on a deeper one, which is refused here first.
/**
 * Refuse caller system messages and lists nested deeper than Mastra flattens.
 * Hosts starting a guarded durable loop apply this check before preparation.
 */
export function assertNoGuardedSystemMessages(messages: unknown): void {
  const entries: unknown[] = Array.isArray(messages)
    ? messages.flat()
    : [messages];
  for (const message of entries) {
    if (Array.isArray(message)) {
      throw new TypeError(
        'GuardedAgent: a message list nested more than one level deep is not accepted',
      );
    }
    if (
      typeof message === 'object' &&
      message !== null &&
      (message as { role?: unknown }).role === 'system'
    ) {
      throw new TypeError(
        "GuardedAgent: a message with role 'system' is not accepted; set system instructions through the agent's instructions",
      );
    }
  }
}

function directAuthorizationError(reason: string): never {
  throw new Error(`GuardedAgent authorization denied: ${reason}`);
}

const ACTOR_AUTHORIZATION_CONTEXT_KEY = Symbol('breakwater.actorAuthorization');

/** @internal Apply the guarded agent's construction validators to bundle policy. */
export function snapshotGuardedAgentPolicy(options: GuardedAgentPolicyOptions) {
  if (!Number.isSafeInteger(options.maxSteps) || options.maxSteps < 1) {
    throw new TypeError(
      'createGuardedAgent: maxSteps must be a positive safe integer',
    );
  }
  return Object.freeze({
    policies: readFrozenList(
      'createGuardedAgent: policies',
      options.policies,
      (entry) => entry as PolicyEvaluator,
    ),
    allowedRoles: readAllowedRoles('createGuardedAgent', options.allowedRoles),
    allowedPrincipalKinds: assertPrincipalKinds(
      options.allowedPrincipalKinds,
      'createGuardedAgent',
    ),
    authorize: options.authorize,
    allowedInputAssetOrigins: readAllowedInputAssetOrigins(
      options.allowedInputAssetOrigins,
    ),
    allowedProviders: readModelAllowlist(
      'allowedProviders',
      options.allowedProviders,
    ),
    allowedModelHosts: readModelAllowlist(
      'allowedModelHosts',
      options.allowedModelHosts,
    ),
    maxSteps: options.maxSteps,
    toolChoice: assertToolChoice(options.toolChoice),
  });
}

/** @internal Apply the content validators shared by construction and compilation. */
export function guardedAgentPolicyEngine(
  id: string,
  policies: readonly PolicyEvaluator[],
  audit: AuditLogger,
): PolicyEngine {
  return new PolicyEngine({
    policies,
    audit,
    holdBack: true,
    resource: `agent:${id}`,
  });
}

type BundledAgentPolicy = ReturnType<typeof snapshotGuardedAgentPolicy> & {
  readonly resolveActor?: PolicyBundleActorResolver;
};

const bundledAgentPolicies = new WeakMap<
  PolicyBundle,
  ReadonlyMap<string, BundledAgentPolicy>
>();

/** @internal Register the agent policies of a newly compiled bundle. */
export function registerBundledAgentPolicies(
  bundle: PolicyBundle,
  agents: ReadonlyMap<string, BundledAgentPolicy>,
): void {
  if (bundledAgentPolicies.has(bundle)) {
    throw new TypeError('A bundle already has registered agent policies');
  }
  bundledAgentPolicies.set(bundle, new Map(agents));
}

class GuardedAgent<
  TAgentId extends string,
  TTools extends ToolsInput,
  TRequestContext extends Record<string, unknown> | unknown,
> extends Agent<TAgentId, TTools, undefined, TRequestContext, false> {
  readonly allowedRoles: readonly Role[];
  readonly allowedPrincipalKinds: readonly PrincipalKind[];
  readonly maxSteps: number;
  readonly [GUARDED_AGENT_HOST_PROTOCOL]: GuardedAgentHostProtocol;
  readonly #audit: AuditLogger;
  readonly #policy: PolicyEngine;
  readonly #structuredOutput?: ReturnType<typeof readStructuredOutputBounds>;
  readonly #guardedInput: readonly InputProcessor[];
  readonly #guardedOutput: readonly OutputProcessorOrWorkflow[];
  readonly #rbac: Pick<RBACMiddleware, 'id' | 'processInput'>;
  readonly #authorize?: ActorAuthorizationEvaluator;
  readonly #resolveActor?: PolicyBundleActorResolver;
  readonly #toolChoice: GuardedToolChoice;
  readonly #allowedProviders?: ReadonlySet<string>;
  readonly #allowedModelHosts?: ReadonlySet<string>;
  readonly #memoryError: InputProcessor;
  readonly #failedMemoryResolutions = new WeakSet<RequestContext>();
  readonly #clientToolOutcomeRecorder: InputProcessor;
  readonly #signalRenderCompat = createSignalRenderCompatProcessor();
  readonly #memoryResolutions = new WeakMap<
    RequestContext,
    Promise<
      | { input: InputProcessor[]; output: OutputProcessorOrWorkflow[] }
      | undefined
    >
  >();

  static {
    // Core's TS-private resolveInputProcessors rules out a method override.
    Object.defineProperty(GuardedAgent.prototype, 'resolveInputProcessors', {
      async value(
        this: GuardedAgent<string, ToolsInput, unknown>,
        ...args: unknown[]
      ): Promise<InputProcessorOrWorkflow[]> {
        const recorder = this.#clientToolOutcomeRecorder;
        const processors = (await Reflect.apply(
          baseResolveInputProcessors,
          this,
          args,
        )) as InputProcessorOrWorkflow[];
        // Memory merges client tool outcomes into stored parts without
        // preserving their provenance.
        return [recorder, this.#signalRenderCompat, ...processors];
      },
    });
  }

  constructor(
    options: GuardedAgentConfig<TAgentId, TTools, TRequestContext>,
    bundle?: PolicyBundle,
    resolveActor?: PolicyBundleActorResolver,
  ) {
    if (typeof baseResolveInputProcessors !== 'function') {
      throw new TypeError(
        'GuardedAgent: incompatible @mastra/core; Agent.resolveInputProcessors is unavailable',
      );
    }
    assertConstructionOptions(options);
    assertKnownFields(
      'createGuardedAgent: config',
      options,
      GUARDED_AGENT_CONFIG_KEYS,
    );
    const auditLogger = options.audit;
    if (!auditLogger || typeof auditLogger.record !== 'function') {
      throw new TypeError('createGuardedAgent: audit must be an AuditLogger');
    }
    const audit = bundle
      ? AuditLogger.forPolicyBundle(auditLogger, policyBundleMetadata(bundle))
      : auditLogger;
    const {
      allowedRoles,
      allowedPrincipalKinds,
      allowedInputAssetOrigins,
      allowedProviders,
      allowedModelHosts,
      authorize,
      policies,
      maxSteps,
      toolChoice,
    } = snapshotGuardedAgentPolicy(options);
    const configuredMemory = options.memory;
    if (
      configuredMemory !== undefined &&
      typeof configuredMemory !== 'function'
    ) {
      assertGuardedMemoryTitleDisabled(configuredMemory);
    }
    const configuredInputProcessors = validateApplicationProcessors(
      'input',
      options.applicationInputProcessors ?? [],
    );
    // Wrapped before any hand-off to Mastra: its standard loop runs the
    // per-call processors, not listInputProcessors.
    const applicationInputProcessors = Object.freeze(
      configuredInputProcessors.map((processor) =>
        guardInputProcessor(processor, `agent:${options.id}`, audit),
      ),
    );
    if (
      applicationInputProcessors.length > 0 &&
      typeof basePushMessageToSource !== 'function'
    ) {
      throw new TypeError(
        'GuardedAgent: incompatible @mastra/core; MessageList.pushMessageToSource is unavailable',
      );
    }
    const applicationOutputProcessors = validateApplicationProcessors(
      'output',
      options.applicationOutputProcessors ?? [],
    );
    const structuredOutput =
      options.structuredOutput === undefined
        ? undefined
        : readStructuredOutputBounds(options.structuredOutput);
    if (structuredOutput) {
      if (applicationInputProcessors.length > 0) {
        throw new TypeError(
          'createGuardedAgent: structuredOutput cannot be used with applicationInputProcessors',
        );
      }
      if (applicationOutputProcessors.length > 0) {
        throw new TypeError(
          'createGuardedAgent: structuredOutput cannot be used with applicationOutputProcessors',
        );
      }
    }
    const {
      allowedRoles: _allowedRoles,
      allowedPrincipalKinds: _allowedPrincipalKinds,
      authorize: _authorize,
      allowedInputAssetOrigins: _allowedInputAssetOrigins,
      allowedProviders: _allowedProviders,
      allowedModelHosts: _allowedModelHosts,
      policies: _policies,
      audit: _audit,
      maxSteps: _maxSteps,
      toolChoice: _toolChoice,
      applicationInputProcessors: _applicationInputProcessors,
      applicationOutputProcessors: _applicationOutputProcessors,
      structuredOutput: _structuredOutput,
      ...agentConfig
    } = options;
    const modelSlots = {
      agents: agentConfig.agents,
      scorers: agentConfig.scorers,
      memory: agentConfig.memory,
      workflows: agentConfig.workflows,
      applicationInputProcessors: configuredInputProcessors,
      applicationOutputProcessors,
    };
    const providers = allowedProviders && new Set(allowedProviders);
    const hosts = allowedModelHosts && new Set(allowedModelHosts);
    if (providers || hosts) {
      assertAllowedModels(
        { ...modelSlots, model: agentConfig.model },
        providers,
        hosts,
        Object.values(agentConfig.mastra?.listGateways() ?? {}),
      );
    }
    const policy = guardedAgentPolicyEngine(options.id, policies, audit);
    if (!structuredOutput && policy.objectOnlyPolicyNames.length > 0) {
      throw new TypeError(
        `createGuardedAgent: object-only polic${policy.objectOnlyPolicyNames.length === 1 ? 'y' : 'ies'} [${policy.objectOnlyPolicyNames.join(', ')}] cannot be enforced without structuredOutput; enable the option or include 'answer' in each affected policy's channels`,
      );
    }
    const rbac = new RBACMiddleware({
      allowedRoles,
      allowedPrincipalKinds,
      authorize,
      audit,
      resource: `agent:${options.id}`,
    });
    const assetCheck = inputAssetCheck(
      allowedInputAssetOrigins,
      `agent:${options.id}`,
      audit,
    );
    const inputAssets = inputAssetProcessor(assetCheck);
    super({
      ...agentConfig,
      // Mastra-level defaults must not enable snapshotting and recovery here.
      durable: false,
      // Core's default error processors rewrite model requests and retry with
      // a fixed continuation signal after Breakwater's input chain, which the
      // guarded agent keeps closed.
      errorProcessorDefaults: false,
      inputProcessors: [
        ...applicationInputProcessors,
      ] as InputProcessorOrWorkflow[],
      outputProcessors: [
        ...applicationOutputProcessors,
      ] as OutputProcessorOrWorkflow[],
      defaultOptions: {
        maxSteps,
        toolChoice,
        disableBackgroundTasks: true,
      },
    } as AgentConfig<TAgentId, TTools, undefined, TRequestContext, false>);
    guardedModelSlots.set(this, modelSlots);
    this.#allowedProviders = providers;
    this.#allowedModelHosts = hosts;
    this.allowedRoles = allowedRoles;
    this.allowedPrincipalKinds = allowedPrincipalKinds;
    this.maxSteps = maxSteps;
    this[GUARDED_AGENT_HOST_PROTOCOL] = structuredOutput
      ? Object.freeze({ version: 2, supportsDurableStructuredOutput: true })
      : Object.freeze({ version: 1, supportsDurableStructuredOutput: false });
    this.#audit = audit;
    this.#policy = policy;
    this.#structuredOutput = structuredOutput;
    this.#clientToolOutcomeRecorder = {
      id: CLIENT_TOOL_OUTCOME_RECORDER_PROCESSOR_ID,
      processInput: (args) => {
        try {
          recordClientToolOutcomes(args.messageList);
          return args.messageList;
        } catch {
          return failInputProcessor(
            args,
            `agent:${options.id}`,
            audit,
            CLIENT_TOOL_OUTCOME_RECORDER_PROCESSOR_ID,
          );
        }
      },
    };
    // Core's execution assembly applies renamed keys and converted tool types
    // that its own client-output mapper reads.
    const clientToolOutput = clientToolOutputProcessor(
      (toolOptions) => this.getToolsForExecution(toolOptions),
      (args) =>
        failInputProcessor(
          args,
          `agent:${options.id}`,
          audit,
          CLIENT_TOOL_OUTPUT_PROCESSOR_ID,
        ),
      assetCheck,
    );
    this.#rbac = resolveActor
      ? {
          id: rbac.id,
          processInput: (args) => {
            const context = args.requestContext;
            const actor = authorizeActor({
              allowedRoles,
              allowedPrincipalKinds,
              audit,
              resource: `agent:${options.id}`,
              requestContext: context,
              resolveActor: () => resolveActor(context),
              authorize,
              deny: (reason) =>
                stopWithoutCallMessages(args.messageList, {}, () =>
                  args.abort(reason),
                ),
            });
            context?.setRaw(ACTOR_CONTEXT_KEY, Object.freeze(actor));
            return args.messages;
          },
        }
      : rbac;
    this.#authorize = authorize;
    this.#resolveActor = resolveActor;
    this.#toolChoice = toolChoice;
    this.#guardedInput = Object.freeze([
      ...applicationInputProcessors,
      inputAssets,
      clientToolOutput,
      policy,
    ]);
    this.#guardedOutput = Object.freeze([
      ...applicationOutputProcessors,
      policy,
    ]);
    const failMemory = (args: ProcessInputArgs | ProcessInputStepArgs) =>
      failInputProcessor(
        args,
        `agent:${this.id}`,
        this.#audit,
        'breakwater-memory',
      );
    this.#memoryError = {
      id: 'breakwater-memory',
      processInput: failMemory,
      // A resume with a live run registry entry skips processInput; durable steps run processInputStep.
      processInputStep: failMemory,
    };
    Object.defineProperty(this, SIGNAL_RENDER_COMPAT_PROCESSOR, {
      value: this.#signalRenderCompat,
    });
    this.disableBackgroundTasks();
    guardedAgentHandles.set(
      this,
      Object.freeze({
        hasExternalAuditSink:
          auditLogger instanceof AuditLogger &&
          AuditLogger.prototype.hasExternalSink.call(auditLogger),
        hasContentPolicies: policies.length > 0,
      }),
    );
  }

  #assertAllowedModels(requestContext?: RequestContext): void {
    if (!this.#allowedProviders && !this.#allowedModelHosts) return;
    const slots = guardedModelSlots.get(this);
    if (!slots) {
      throw modelAllowlistError('model', 'has no readable slot configuration');
    }
    const inherited = requestContext?.getRaw(MASTRA_INHERITED_MEMORY_KEY);
    const memory =
      slots.memory ??
      (isModelSlotRecord(inherited) && inherited.agentId === this.id
        ? inherited.memory
        : undefined);
    assertAllowedModels(
      { ...slots, model: this.model, memory },
      this.#allowedProviders,
      this.#allowedModelHosts,
      Object.values(this.getMastraInstance()?.listGateways() ?? {}),
    );
  }

  override __setMemory(
    memory: Parameters<
      Agent<TAgentId, TTools, undefined, TRequestContext, false>['__setMemory']
    >[0],
  ): void {
    super.__setMemory(memory);
    const slots = guardedModelSlots.get(this);
    if (slots) slots.memory = memory;
  }

  override async __getModelAndModelList(options?: {
    requestContext?: RequestContext;
  }) {
    this.#assertAllowedModels(options?.requestContext);
    return super.__getModelAndModelList(options);
  }

  async #assertResolvedMemoryTitleDisabled(
    requestContext: RequestContext,
  ): Promise<void> {
    await this.getMemory({ requestContext });
  }

  // Mastra resolves memory through getMemory for saving, recall and processors, so each resolution needs the title check.
  override async getMemory(options?: {
    requestContext?: RequestContext;
  }): Promise<MastraMemory | undefined> {
    const memory = await super.getMemory(options);
    if (memory) assertGuardedMemoryTitleDisabled(memory);
    return memory;
  }

  async #resolveMemoryProcessors(requestContext: RequestContext) {
    try {
      const memory = await this.getMemory({ requestContext });
      if (!memory) return { input: [], output: [] };
      const input = await memory.getInputProcessors(
        [...this.#guardedInput],
        requestContext,
      );
      const output = await memory.getOutputProcessors(
        [...this.#guardedOutput],
        requestContext,
      );
      // Core's resolveInputProcessors and listResolvedOutputProcessors omit inherited observational-memory.
      const inherited = requestContext.getRaw(MASTRA_INHERITED_MEMORY_KEY);
      const inheritedMemory =
        inherited !== null &&
        typeof inherited === 'object' &&
        'agentId' in inherited &&
        inherited.agentId === this.id &&
        'memory' in inherited
          ? inherited.memory
          : undefined;
      if (!inheritedMemory) return { input, output };
      return {
        input: input.filter(
          (processor) => processor.id !== 'observational-memory',
        ),
        output: output.filter(
          (processor) => processor.id !== 'observational-memory',
        ),
      };
    } catch {
      return undefined;
    }
  }

  override async generate(
    messages: MessageListInput,
    rawOptions?: unknown,
    // biome-ignore lint/suspicious/noExplicitAny: the subclass must match Mastra's inherited overloads. The factory publishes the guarded call's result type.
  ): Promise<FullOutput<any>> {
    const bounds = this.#structuredOutput;
    const options = guardedCallOptions(rawOptions, bounds !== undefined);
    assertNoGuardedSystemMessages(messages);
    if (bounds && options.structuredOutput) {
      const call = await this.#prepareStructuredCall(
        messages,
        options,
        options.structuredOutput.schema,
        bounds,
      );
      const result = await generateGuardedObject(call);
      return result as unknown as FullOutput<unknown>;
    }
    const execution = this.#executionOptions(options);
    this.#assertUnstructuredCallAllowed();
    await this.#assertResolvedMemoryTitleDisabled(execution.requestContext);
    return super.generate(messages, execution);
  }

  async #resolveStructuredModel(requestContext: RequestContext) {
    const context = { requestContext, mastra: this.getMastraInstance() };
    let selection = this.model;
    if (typeof selection === 'function') {
      selection = await selection({
        ...context,
        requestContext: requestContext as RequestContext<TRequestContext>,
      });
    }
    const model = await this.getModel({
      requestContext,
      modelConfig: selection,
    });
    if (!Array.isArray(selection)) return { model };

    const entry = selection.find(({ enabled }) => enabled ?? true);
    const { modelSettings, providerOptions, headers } = entry ?? {};
    const [settings, options, requestHeaders] = await Promise.all([
      typeof modelSettings === 'function'
        ? modelSettings(context)
        : modelSettings,
      typeof providerOptions === 'function'
        ? providerOptions(context)
        : providerOptions,
      typeof headers === 'function' ? headers(context) : headers,
    ]);
    return {
      model,
      modelSettings: settings,
      providerOptions: options,
      headers: requestHeaders,
    };
  }

  override async stream(
    messages: MessageListInput,
    rawOptions?: unknown,
    // biome-ignore lint/suspicious/noExplicitAny: the subclass must match Mastra's inherited overloads. The factory publishes the guarded call's result type.
  ): Promise<MastraModelOutput<any>> {
    const bounds = this.#structuredOutput;
    const options = guardedCallOptions(rawOptions, bounds !== undefined);
    assertNoGuardedSystemMessages(messages);
    if (bounds && options.structuredOutput) {
      const call = await this.#prepareStructuredCall(
        messages,
        options,
        options.structuredOutput.schema,
        bounds,
      );
      return streamGuardedObject(call) as unknown as MastraModelOutput<unknown>;
    }
    const execution = this.#executionOptions(options);
    this.#assertUnstructuredCallAllowed();
    await this.#assertResolvedMemoryTitleDisabled(execution.requestContext);
    return super.stream(messages, execution);
  }

  override async listInputProcessors(
    requestContext: RequestContext = new RequestContext(),
  ): Promise<InputProcessorOrWorkflow[]> {
    const resolution = this.#resolveMemoryProcessors(requestContext);
    this.#memoryResolutions.set(requestContext, resolution);
    const result = await resolution;
    if (!result) {
      this.#failedMemoryResolutions.add(requestContext);
      return [this.#rbac, this.#signalRenderCompat, this.#memoryError];
    }
    this.#failedMemoryResolutions.delete(requestContext);
    return [
      this.#rbac,
      this.#clientToolOutcomeRecorder,
      this.#signalRenderCompat,
      ...result.input.map((processor) =>
        guardMemoryInputProcessor(processor, `agent:${this.id}`, this.#audit),
      ),
      ...this.#guardedInput,
    ];
  }

  override async listOutputProcessors(
    requestContext: RequestContext = new RequestContext(),
  ): Promise<OutputProcessorOrWorkflow[]> {
    const resolution =
      this.#memoryResolutions.get(requestContext) ??
      this.#resolveMemoryProcessors(requestContext);
    this.#memoryResolutions.delete(requestContext);
    const result = await resolution;
    return [...this.#guardedOutput, ...(result?.output ?? [])];
  }

  override resolveTitleGenerationConfig(
    _config: Parameters<Agent['resolveTitleGenerationConfig']>[0],
  ): ReturnType<Agent['resolveTitleGenerationConfig']> {
    // Core calls this at each finish, even when memory resolves again after the refusal.
    return { shouldGenerate: false };
  }

  /**
   * Error processor overrides add processors after Breakwater's input chain to
   * the LLM-request lane, which the guarded agent keeps closed. Guarded agents
   * refuse call-level errorProcessors, so no guarded call supplies an override.
   */
  override async __listLLMRequestProcessors(
    requestContext?: RequestContext,
    _errorProcessorOverrides?: ErrorProcessorOrWorkflow[],
  ): Promise<LLMRequestProcessorOrWorkflow[]> {
    if (
      requestContext &&
      this.#failedMemoryResolutions.delete(requestContext)
    ) {
      // The input lane's audited memory tripwire must run before another lookup can reject preparation.
      return [this.#clientToolOutcomeRecorder, this.#signalRenderCompat];
    }
    return super.__listLLMRequestProcessors(requestContext);
  }

  #assertUnstructuredCallAllowed(): void {
    if (this.#policy.objectOnlyPolicyNames.length > 0) {
      throw new TypeError(
        'GuardedAgent: object-only policies require a structuredOutput call',
      );
    }
  }

  async #prepareStructuredCall(
    messages: MessageListInput,
    options: GuardedStructuredCallOptions,
    schema: z.ZodType,
    bounds: ReturnType<typeof readStructuredOutputBounds>,
  ) {
    const { actor, requestContext } = this.#preauthorize(
      options.requestContext,
    );
    const validation = await this.requestContextSchema?.['~standard'].validate(
      requestContext.all,
    );
    if (validation?.issues) {
      throw new TypeError('GuardedAgent: request context validation failed');
    }
    const structuredOptions = { ...options, requestContext };
    await this.requireAgentExecutionFGA(structuredOptions);
    this.#assertAllowedModels(requestContext);
    return {
      messages,
      options: structuredOptions,
      schema,
      bounds,
      actor,
      agent: this,
      resolveModel: () => this.#resolveStructuredModel(requestContext),
      policy: this.#policy,
      audit: this.#audit,
    };
  }

  #preauthorize(callerContext: RequestContext) {
    const requestContext =
      this.#authorize || this.#resolveActor
        ? new RequestContext(callerContext.entries())
        : callerContext;
    const resolveActor = this.#resolveActor ?? actorFromRequestContext;
    const actor = authorizeActor({
      allowedRoles: this.allowedRoles,
      allowedPrincipalKinds: this.allowedPrincipalKinds,
      audit: this.#audit,
      resource: `agent:${this.id}`,
      requestContext,
      resolveActor: () => resolveActor(requestContext),
      authorize: this.#authorize,
      deny: directAuthorizationError,
    });
    if (requestContext !== callerContext) {
      requestContext.setRaw(ACTOR_CONTEXT_KEY, Object.freeze(actor));
    }
    return { actor, requestContext };
  }

  #executionOptions(
    options: GuardedStructuredCallOptions,
  ): AgentExecutionOptionsBase<unknown> & {
    requestContext: RequestContext;
    structuredOutput?: never;
  } {
    const { requestContext } = this.#preauthorize(options.requestContext);
    this.#assertAllowedModels(requestContext);
    const inputProcessors = [...this.#guardedInput];
    if (requestContext !== options.requestContext) {
      // A private context property keeps the decision out of request-context schemas.
      const decision = Symbol();
      Object.defineProperty(requestContext, ACTOR_AUTHORIZATION_CONTEXT_KEY, {
        value: decision,
      });
      inputProcessors.unshift({
        id: this.#rbac.id,
        processInput: (args) =>
          args.requestContext &&
          Object.getOwnPropertyDescriptor(
            args.requestContext,
            ACTOR_AUTHORIZATION_CONTEXT_KEY,
          )?.value === decision
            ? args.messages
            : this.#rbac.processInput(args),
      });
    }
    return {
      requestContext,
      ...(options.runId !== undefined ? { runId: options.runId } : {}),
      ...(options.memory !== undefined ? { memory: options.memory } : {}),
      ...(options.abortSignal !== undefined
        ? { abortSignal: options.abortSignal }
        : {}),
      maxSteps: this.maxSteps,
      toolChoice: this.#toolChoice,
      disableBackgroundTasks: true,
      // A step's server tools start after its stream policies judge the later
      // chunks in that step.
      eagerToolExecution: false,
      inputProcessors,
      outputProcessors: [...this.#guardedOutput],
    };
  }
}

/**
 * Construct a mandatory-policy agent and return only its narrow guarded
 * handle.
 */
export function createGuardedAgent<
  TAgentId extends string,
  TTools extends ToolsInput = ToolsInput,
  TRequestContext extends Record<string, unknown> | unknown = unknown,
>(
  options:
    | GuardedAgentConfig<TAgentId, TTools, TRequestContext>
    | BundledGuardedAgentConfig<TAgentId, TTools, TRequestContext>,
): GuardedAgentHandle {
  if (!('policyBundle' in options)) {
    return new GuardedAgent(options) as unknown as GuardedAgentHandle;
  }
  const { policyBundle: bundle, ...wiring } = options;
  const policy = bundledAgentPolicies.get(bundle)?.get(options.id);
  if (!policy) {
    throw new TypeError(
      `createGuardedAgent: no compiled bundle policy for '${options.id}'`,
    );
  }
  for (const key of Object.keys(BUNDLED_AGENT_POLICY_KEYS)) {
    if (Object.hasOwn(wiring, key)) {
      throw new TypeError(`createGuardedAgent: '${key}' belongs in the bundle`);
    }
  }
  const { resolveActor, ...configuration } = policy;
  return new GuardedAgent(
    { ...wiring, ...configuration },
    bundle,
    resolveActor,
  ) as unknown as GuardedAgentHandle;
}
