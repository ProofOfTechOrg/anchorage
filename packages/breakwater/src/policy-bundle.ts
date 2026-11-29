// SPDX-License-Identifier: Apache-2.0

import {
  type GuardedAgentConfig,
  guardedAgentPolicyCoverage,
  guardedAgentPolicyEngine,
  type PolicyBundleActorResolver,
  registerBundledAgentPolicies,
  snapshotGuardedAgentPolicy,
} from './agent/index.js';
import { AuditLogger } from './audit/index.js';
import type {
  ConnectorPolicies,
  PermissionManifest,
} from './connector-sdk/contracts.js';
import {
  registerBundledConnectorPolicies,
  validateConnectorPolicy,
} from './connector-sdk/index.js';
import {
  type ConnectorInventoryRow,
  connectorInventory,
} from './connector-sdk/inventory.js';
import { CONNECTOR_POLICIES_KEYS } from './connector-sdk/single-tenant-preset.js';
import { assertKnownFields, readFrozenList } from './host-input.js';
import type { PolicyBundle } from './policy-bundle-binding.js';
import { copyRegExpEntry } from './policy-engine/content-inspection.js';
import {
  denyPatterns,
  maxTextLength,
  type PolicyEvaluator,
  snapshotBundleEvaluator,
} from './policy-engine/index.js';

/** Host-declared identity for a callback or store used by a bundle. */
export interface PolicyBundleImplementation {
  readonly value: object;
  readonly id: string;
  /** Host's version of the implementation and its opaque configuration. */
  readonly version: string;
}

/** A declarative content policy or a host-versioned evaluator. */
export type PolicyBundleContentPolicy =
  | {
      readonly kind: 'deny-patterns';
      readonly patterns: readonly (string | RegExp)[];
      readonly options?: Parameters<typeof denyPatterns>[1];
    }
  | {
      readonly kind: 'max-text-length';
      readonly maxChars: number;
      readonly options?: Parameters<typeof maxTextLength>[1];
    }
  | {
      readonly kind: 'evaluator';
      readonly evaluator: PolicyEvaluator;
    };

/** A guarded agent's bundled policy and execution limits. */
export interface PolicyBundleAgentInput
  extends Pick<
    GuardedAgentConfig,
    | 'allowedRoles'
    | 'allowedPrincipalKinds'
    | 'authorize'
    | 'allowedInputAssetOrigins'
    | 'allowedProviders'
    | 'allowedModelHosts'
    | 'maxSteps'
    | 'toolChoice'
  > {
  readonly id: string;
  readonly resolveActor?: PolicyBundleActorResolver;
  readonly policies: readonly PolicyBundleContentPolicy[];
}

/** A connector's bundled permissions and policy configuration. */
export interface PolicyBundleConnectorInput {
  readonly id: string;
  readonly permissions: PermissionManifest;
  readonly policies?: Omit<ConnectorPolicies, 'audit'>;
}

/** Declarations validated and fingerprinted by {@link compilePolicyBundle}. */
export interface PolicyBundleInput {
  readonly id: string;
  readonly version: string;
  readonly issuedAt: string;
  readonly agents?: readonly PolicyBundleAgentInput[];
  readonly connectors?: readonly PolicyBundleConnectorInput[];
  readonly implementations?: readonly PolicyBundleImplementation[];
}

type ImplementationIdentity = Pick<
  PolicyBundleImplementation,
  'id' | 'version'
>;
type DeclareImplementation = (
  value: object,
  subject: string,
) => ImplementationIdentity;

const CONTENT_OPTIONS = { name: true, phases: true, channels: true } as const;
const { audit: _audit, ...BUNDLED_CONNECTOR_POLICY_KEYS } =
  CONNECTOR_POLICIES_KEYS;

function nonEmptyText(subject: string, value: unknown): string {
  if (typeof value !== 'string' || value.trim() === '') {
    throw new TypeError(
      `compilePolicyBundle: ${subject} must be a non-empty string`,
    );
  }
  return value;
}

function declaration<T>(value: T): T;
function declaration(value: unknown): unknown {
  if (
    value === undefined ||
    value === null ||
    typeof value === 'string' ||
    typeof value === 'boolean' ||
    typeof value === 'number'
  ) {
    return value;
  }
  if (Array.isArray(value)) {
    return readFrozenList(
      'compilePolicyBundle: declaration',
      value,
      declaration,
    );
  }
  if (
    typeof value !== 'object' ||
    (Object.getPrototypeOf(value) !== Object.prototype &&
      Object.getPrototypeOf(value) !== null) ||
    Object.getOwnPropertySymbols(value).length > 0
  ) {
    throw new TypeError('compilePolicyBundle: expected a declarative value');
  }
  return Object.freeze(
    Object.fromEntries(
      Object.keys(value)
        .sort()
        .map((key) => [key, declaration(Reflect.get(value, key))]),
    ),
  );
}

function implementationRegistry(
  input: readonly PolicyBundleImplementation[],
): DeclareImplementation {
  const identities = new WeakMap<object, ImplementationIdentity>();
  const entries = readFrozenList<PolicyBundleImplementation>(
    'compilePolicyBundle: implementations',
    input,
    (entry) => {
      assertKnownFields('compilePolicyBundle: implementation', entry, {
        value: true,
        id: true,
        version: true,
      });
      return entry as PolicyBundleImplementation;
    },
  );
  for (const { id, version, value } of entries) {
    if (
      (typeof value !== 'function' && typeof value !== 'object') ||
      value === null ||
      identities.has(value)
    ) {
      throw new TypeError(
        'compilePolicyBundle: implementation values must be unique callbacks or objects',
      );
    }
    identities.set(
      value,
      Object.freeze({
        id: nonEmptyText('implementation id', id),
        version: nonEmptyText('implementation version', version),
      }),
    );
  }
  return (value, subject) => {
    const identity = identities.get(value);
    if (!identity) {
      throw new TypeError(
        `compilePolicyBundle: undeclared implementation for ${subject}`,
      );
    }
    return identity;
  };
}

function declaredCallback<T extends object>(
  value: T | undefined,
  subject: string,
  declare: DeclareImplementation,
): ImplementationIdentity | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'function') {
    throw new TypeError(`compilePolicyBundle: ${subject} must be a function`);
  }
  return declare(value, subject);
}

function compileContentPolicy(
  entry: PolicyBundleContentPolicy,
  declare: DeclareImplementation,
) {
  switch (entry?.kind) {
    case 'deny-patterns': {
      assertKnownFields('compilePolicyBundle: deny-patterns', entry, {
        kind: true,
        patterns: true,
        options: true,
      });
      const options = declaration(entry.options);
      if (options !== undefined) {
        assertKnownFields(
          'compilePolicyBundle: deny-patterns options',
          options,
          {
            ...CONTENT_OPTIONS,
            holdBackChars: true,
          },
        );
      }
      const patterns = readFrozenList(
        'compilePolicyBundle: deny-patterns patterns',
        entry.patterns,
        (pattern, index) => {
          if (typeof pattern === 'string') return pattern;
          copyRegExpEntry(
            'compilePolicyBundle: deny-patterns patterns',
            pattern,
            index,
          );
          return new RegExp(pattern as RegExp);
        },
        true,
      );
      return {
        evaluator: Object.freeze(denyPatterns(patterns, options)),
        hashed: {
          kind: entry.kind,
          options,
          patterns: patterns.map((pattern) =>
            typeof pattern === 'string'
              ? pattern
              : { source: pattern.source, flags: pattern.flags },
          ),
        },
      };
    }
    case 'max-text-length': {
      assertKnownFields('compilePolicyBundle: max-text-length', entry, {
        kind: true,
        maxChars: true,
        options: true,
      });
      const options = declaration(entry.options);
      const maxChars = entry.maxChars;
      return {
        evaluator: Object.freeze(maxTextLength(maxChars, options)),
        hashed: { kind: entry.kind, maxChars, options },
      };
    }
    case 'evaluator': {
      assertKnownFields('compilePolicyBundle: content evaluator', entry, {
        kind: true,
        evaluator: true,
      });
      let identity: ImplementationIdentity | undefined;
      const evaluator = snapshotBundleEvaluator(entry.evaluator, (evaluate) => {
        identity = declaredCallback(evaluate, 'content evaluator', declare);
      });
      const { name, phases, channels, holdBackChars } = evaluator;
      return {
        evaluator,
        hashed: {
          kind: entry.kind,
          name: nonEmptyText('content evaluator name', name),
          phases,
          channels,
          holdBackChars,
          evaluate: identity,
        },
      };
    }
    default:
      throw new TypeError('compilePolicyBundle: unknown content policy kind');
  }
}

function compileAgentPolicy(
  input: PolicyBundleAgentInput,
  declare: DeclareImplementation,
  audit: AuditLogger,
) {
  assertKnownFields('compilePolicyBundle: agent', input, {
    id: true,
    allowedRoles: true,
    allowedPrincipalKinds: true,
    authorize: true,
    resolveActor: true,
    allowedInputAssetOrigins: true,
    allowedProviders: true,
    allowedModelHosts: true,
    maxSteps: true,
    toolChoice: true,
    policies: true,
  });
  const { id, authorize, resolveActor, policies, ...settings } = input;
  nonEmptyText('agent id', id);
  const declarative = declaration(settings);
  const content = readFrozenList(
    `compilePolicyBundle: agent '${id}' policies`,
    policies,
    (entry) =>
      compileContentPolicy(entry as PolicyBundleContentPolicy, declare),
  );
  const policy = snapshotGuardedAgentPolicy({
    ...declarative,
    authorize,
    policies: content.map(({ evaluator }) => evaluator),
  });
  guardedAgentPolicyEngine(id, policy.policies, audit);
  return {
    id,
    policy: Object.freeze({ ...policy, resolveActor }),
    hashed: {
      id,
      ...declarative,
      authorize: declaredCallback(authorize, 'authorize', declare),
      resolveActor: declaredCallback(resolveActor, 'resolveActor', declare),
      policies: content.map(({ hashed }) => hashed),
    },
  };
}

function declaredStore(
  store: object | undefined,
  subject: string,
  methods: readonly string[],
  declare: DeclareImplementation,
) {
  if (store === undefined) return undefined;
  if (
    typeof store !== 'object' ||
    store === null ||
    methods.some((method) => typeof Reflect.get(store, method) !== 'function')
  ) {
    throw new TypeError(`compilePolicyBundle: invalid ${subject}`);
  }
  return declare(store, subject);
}

function compileConnectorPolicy(
  input: PolicyBundleConnectorInput,
  declare: DeclareImplementation,
) {
  assertKnownFields('compilePolicyBundle: connector', input, {
    id: true,
    permissions: true,
    policies: true,
  });
  const { id, permissions, policies } = input;
  if (policies !== undefined) {
    assertKnownFields(
      'compilePolicyBundle: connector policies',
      policies,
      BUNDLED_CONNECTOR_POLICY_KEYS,
    );
    if (Object.getOwnPropertySymbols(policies).length > 0) {
      throw new TypeError(
        'compilePolicyBundle: connector policies must be declarations',
      );
    }
  }
  const { evaluators, idempotencyStore, rateLimitStore, fetch, ...settings } =
    policies ?? {};
  const declarative = declaration(settings);
  const manifest = declaration(permissions);
  const idempotencyIdentity = declaredStore(
    idempotencyStore,
    'idempotencyStore',
    ['get', 'put'],
    declare,
  );
  const rateLimitIdentity = declaredStore(
    rateLimitStore,
    'rateLimitStore',
    ['increment'],
    declare,
  );
  const fetchIdentity = declaredCallback(fetch, 'fetch', declare);
  if (declarative.networkEgress !== undefined) {
    assertKnownFields(
      'compilePolicyBundle: networkEgress',
      declarative.networkEgress,
      {
        allowedDomains: true,
        name: true,
      },
    );
  }
  const evaluatorIdentities: {
    name: string;
    evaluate: ImplementationIdentity;
  }[] = [];
  const policy = validateConnectorPolicy(
    id,
    manifest,
    Object.freeze({
      ...declarative,
      evaluators,
      idempotencyStore,
      rateLimitStore,
      fetch,
    }),
    (name, evaluate) => {
      evaluatorIdentities.push({
        name,
        evaluate: declare(evaluate, 'connector evaluator'),
      });
    },
  );
  return {
    id,
    policy,
    hashed: {
      id,
      permissions: manifest,
      policies: {
        ...declarative,
        evaluators: evaluatorIdentities,
        idempotencyStore: idempotencyIdentity,
        rateLimitStore: rateLimitIdentity,
        fetch: fetchIdentity,
      },
    },
  };
}

function compileTargets<
  T extends { id: string; policy: unknown; hashed: object },
>(
  subject: string,
  entries: unknown,
  compile: (entry: unknown) => T,
): { policies: Map<string, T['policy']>; hashed: object[] } {
  const policies = new Map<string, T['policy']>();
  const targets = [...readFrozenList(subject, entries, compile)].sort(
    (left, right) => (left.id < right.id ? -1 : Number(left.id > right.id)),
  );
  for (const { id, policy } of targets) {
    if (policies.has(id)) {
      throw new TypeError(
        `compilePolicyBundle: duplicate ${subject} id '${id}'`,
      );
    }
    policies.set(id, policy);
  }
  return { policies, hashed: targets.map(({ hashed }) => hashed) };
}

async function sha256(value: object): Promise<string> {
  const { crypto, TextEncoder } = globalThis as {
    crypto?: {
      subtle: {
        digest(algorithm: 'SHA-256', input: Uint8Array): Promise<ArrayBuffer>;
      };
    };
    TextEncoder?: new () => { encode(text: string): Uint8Array };
  };
  if (!crypto?.subtle || !TextEncoder) {
    throw new Error('compilePolicyBundle requires Web Crypto and TextEncoder');
  }
  const json = JSON.stringify(declaration(value), (_key, entry: unknown) =>
    entry === Number.POSITIVE_INFINITY ? { number: 'Infinity' } : entry,
  );
  const digest = await crypto.subtle.digest(
    'SHA-256',
    new TextEncoder().encode(json),
  );
  return Array.from(new Uint8Array(digest), (byte) =>
    byte.toString(16).padStart(2, '0'),
  ).join('');
}

/**
 * Validate and snapshot policies before computing their SHA-256 fingerprint.
 * The hash covers declarations and host-issued implementation IDs and
 * versions. It does not attest evaluator or store code.
 */
export async function compilePolicyBundle(
  input: PolicyBundleInput,
): Promise<PolicyBundle> {
  assertKnownFields('compilePolicyBundle: input', input, {
    id: true,
    version: true,
    issuedAt: true,
    agents: true,
    connectors: true,
    implementations: true,
  });
  const { agents = [], connectors = [], implementations = [] } = input;
  const id = nonEmptyText('id', input.id);
  const version = nonEmptyText('version', input.version);
  const issuedAt = nonEmptyText('issuedAt', input.issuedAt);
  const declare = implementationRegistry(implementations);
  const audit = new AuditLogger();
  const agentPolicies = compileTargets('agents', agents, (entry) =>
    compileAgentPolicy(entry as PolicyBundleAgentInput, declare, audit),
  );
  const connectorPolicies = compileTargets('connectors', connectors, (entry) =>
    compileConnectorPolicy(entry as PolicyBundleConnectorInput, declare),
  );
  const hash = await sha256({
    id,
    version,
    issuedAt,
    agents: agentPolicies.hashed,
    connectors: connectorPolicies.hashed,
  });
  const bundle = Object.freeze({ id, version, issuedAt, hash });
  registerBundledAgentPolicies(bundle, agentPolicies.policies);
  registerBundledConnectorPolicies(bundle, connectorPolicies.policies);
  return bundle;
}

/** Agent and host declarations to include in the policy coverage report. */
export interface PolicyCoverageAgent {
  readonly agent: { readonly id: string };
  /** The host enforces authorization on its routes to this agent. */
  readonly routeAuthorization?: boolean;
  /** The agent's decisions reach a durable audit destination. */
  readonly durableAuditSink?: boolean;
}

/** Connector and host declarations to include in the policy coverage report. */
export interface PolicyCoverageConnector {
  readonly connector: object;
  /** Trusted host responsible for minting the required opaque scope. */
  readonly isolationScopeMinter?: string;
  /** The active custom idempotency store provides durable atomic reservations. */
  readonly durableIdempotencyStore?: boolean;
  /** The configured external audit sink delivers to durable storage. */
  readonly durableAuditSink?: boolean;
}

/** Report inputs in the host's preferred output order. */
export interface PolicyCoverageOptions {
  readonly agents: Iterable<PolicyCoverageAgent>;
  readonly connectors: Iterable<PolicyCoverageConnector>;
}

/** Agent gates and host-declared coverage. */
export interface PolicyCoverageAgentRow {
  readonly id: string;
  readonly hasRouteAuthorization: boolean;
  readonly hasMandatoryRbac: boolean;
  readonly hasMandatoryContentProcessor: boolean;
  readonly hasContentPolicies: boolean;
  readonly hasDurableAuditSink: boolean;
}

/** Connector inventory plus deployment coverage. */
export interface PolicyCoverageConnectorRow extends ConnectorInventoryRow {
  readonly hasDurableIdempotencyStore: boolean;
  readonly hasDurableAuditSink: boolean;
  readonly isolationScopeMinter?: string;
}

/** Report of installed gates and host-declared controls. */
export interface PolicyCoverageReport {
  readonly agents: readonly PolicyCoverageAgentRow[];
  readonly connectors: readonly PolicyCoverageConnectorRow[];
}

/**
 * Inspect registered Breakwater controls. Route checks, scope minting, and
 * audit delivery depend on host declarations.
 */
export function policyCoverage({
  agents,
  connectors,
}: PolicyCoverageOptions): PolicyCoverageReport {
  const agentRows = Array.from(
    agents,
    ({ agent, routeAuthorization, durableAuditSink }) => {
      const installed = guardedAgentPolicyCoverage(agent);
      return Object.freeze({
        id: agent.id,
        hasRouteAuthorization: routeAuthorization === true,
        hasMandatoryRbac: installed !== undefined,
        hasMandatoryContentProcessor: installed !== undefined,
        hasContentPolicies: installed?.hasContentPolicies ?? false,
        hasDurableAuditSink:
          durableAuditSink === true &&
          (installed?.hasExternalAuditSink ?? true),
      });
    },
  );
  const connectorEntries = Array.from(connectors);
  const inventory = connectorInventory(
    connectorEntries.map(({ connector }) => connector),
  );
  const connectorRows = inventory.map((row, index) => {
    const entry = connectorEntries[index];
    return Object.freeze({
      ...row,
      hasDurableIdempotencyStore:
        row.hasIdempotencyStore &&
        (row.knownDurableIdempotency === true ||
          entry?.durableIdempotencyStore === true),
      hasDurableAuditSink:
        row.hasExternalAuditSink && entry?.durableAuditSink === true,
      isolationScopeMinter: row.requiresIsolationScope
        ? entry?.isolationScopeMinter
        : undefined,
    });
  });
  return Object.freeze({
    agents: Object.freeze(agentRows),
    connectors: Object.freeze(connectorRows),
  });
}
