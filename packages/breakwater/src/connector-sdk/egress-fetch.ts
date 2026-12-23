// SPDX-License-Identifier: Apache-2.0
// Structural fetch types keep the ES2022 build independent of DOM declarations.
// Manual redirects let the guard check Location before the transport follows it.

import {
  CONNECTOR_DECISIONS,
  type ConnectorDenialCode,
  type ConnectorDenialMetadata,
  captureConnectorDenialMetadata,
} from '../connector-decision.js';
import {
  describeEntry,
  readFrozenList,
  readNumberInRange,
} from '../host-input.js';
import {
  assertEgressHostList,
  domainAllowed,
  endsInNumber,
  hasEmptyLabel,
  isEgressHostEntry,
  matchingDomainEntry,
  normalizeDomain,
} from '../policy-engine/tool-policy.js';
import {
  discard,
  type EgressBoundCode,
  EgressExchange,
  type EgressOutcome,
  type EgressTerminalReason,
  requireGlobal,
} from './egress-exchange.js';

export type { EgressTerminalReason } from './egress-exchange.js';

/** Response headers subset the guard and its callers read. */
export interface EgressResponseHeaders {
  /** Return a header value by case-insensitive name, or `null` when absent. */
  get(name: string): string | null;
}

/**
 * Response subset a guarded fetch resolves to — members every fetch
 * implementation provides. The guard returns the base fetch's response
 * OBJECT untouched, so a connector needing more (streaming body, clone) can
 * safely cast back to its own runtime's Response type — the underlying value
 * IS that Response, nothing is wrapped or consumed. Under `maxRequestBytes`,
 * `maxResponseBytes`, `timeoutMs` or `onDecision` a response with a body is
 * instead a new platform Response over a metered copy of that body.
 */
export interface EgressResponse {
  /** Numeric HTTP status code. */
  readonly status: number;
  /** Whether the status is in the successful 200–299 range. */
  readonly ok: boolean;
  /** HTTP status text supplied by the transport. */
  readonly statusText: string;
  /** Final response URL reported by the transport. */
  readonly url: string;
  /** Response headers. */
  readonly headers: EgressResponseHeaders;
  /** Parse the response body as JSON. */
  json(): Promise<unknown>;
  /** Read the response body as text. */
  text(): Promise<string>;
  /** Read the response body as an `ArrayBuffer`. */
  arrayBuffer(): Promise<ArrayBuffer>;
}

/**
 * RequestInit subset the guarded fetch understands. The guard forwards own
 * enumerable members and the standard and Workers request-init members it
 * defines, whether own or inherited, reading each once per call. Class
 * instances, Object.create objects, and Requests passed as init retain their
 * method, headers, body, and signal. The base fetch always receives
 * `redirect: 'manual'`; the guard applies the checked mode itself.
 */
export interface EgressRequestInit {
  /** HTTP method. Defaults to the base fetch implementation's default. */
  method?: string;
  /**
   * 'follow' (default) follows redirects with a per-hop allowlist check.
   * 'manual' returns a 3xx to the caller; no hop happens here, so nothing
   * escapes the initial check.
   * 'error' rejects a 301, 302, 303, 307 or 308 response, or a browser's opaque
   * redirect, with TypeError('fetch failed') whose cause is
   * Error('unexpected redirect'), as Node's fetch does. It behaves the same on
   * Workers, whose fetch refuses 'error'.
   * Any other value is refused with EGRESS_INPUT_INVALID before any request.
   */
  redirect?: 'follow' | 'error' | 'manual';
  /** Header initializer forwarded to the base fetch. */
  headers?: unknown;
  /** Request body forwarded to the base fetch. */
  body?: unknown;
  /** Cancellation signal forwarded to the base fetch. */
  signal?: unknown;
  [key: string]: unknown;
}

// Spread copies only own enumerable members; Requests and class instances carry
// request-init members on their prototypes.
const STANDARD_INIT_MEMBERS = [
  'method',
  'headers',
  'body',
  'redirect',
  'signal',
  'cache',
  'credentials',
  'integrity',
  'keepalive',
  'mode',
  'referrer',
  'referrerPolicy',
  'window',
  'duplex',
  'priority',
] as const;

const WORKERS_INIT_MEMBERS = ['cf', 'fetcher', 'encodeResponseBody'] as const;

const REQUEST_INIT_MEMBERS = [
  ...STANDARD_INIT_MEMBERS,
  ...WORKERS_INIT_MEMBERS,
] as const;

function forwardedInit(init: EgressRequestInit | undefined): EgressRequestInit {
  const snapshot: EgressRequestInit = { ...init };
  if (init == null) return snapshot;
  for (const key of REQUEST_INIT_MEMBERS) {
    if (Object.hasOwn(snapshot, key)) continue;
    const value = init[key];
    if (value !== undefined) (snapshot as Record<string, unknown>)[key] = value;
  }
  return snapshot;
}

// The snapshot under strictInit: no other member is read.
function standardInit(init: EgressRequestInit | undefined): EgressRequestInit {
  const snapshot: Record<string, unknown> = {};
  if (init == null) return snapshot;
  for (const key of STANDARD_INIT_MEMBERS) {
    const value = init[key];
    if (value !== undefined) snapshot[key] = value;
  }
  return snapshot;
}

const STANDARD_INIT_MEMBER_SET: ReadonlySet<string> = new Set(
  STANDARD_INIT_MEMBERS,
);

// `cf` and its siblings can sit on a Request's prototype, where Object.keys
// does not see them.
function hasNonstandardMember(init: EgressRequestInit | undefined): boolean {
  if (init == null) return false;
  return (
    Object.keys(init).some((key) => !STANDARD_INIT_MEMBER_SET.has(key)) ||
    WORKERS_INIT_MEMBERS.some((key) => init[key] !== undefined)
  );
}

/**
 * The guarded fetch. Takes a URL string or URL object — never a Request
 * object, so the guard sees every request whole (a Request smuggles url,
 * body, and redirect state the wrapper would have to re-derive).
 */
export type EgressGuardedFetch = (
  input: string | { readonly href: string },
  init?: EgressRequestInit,
) => Promise<EgressResponse>;

/**
 * Any fetch-shaped function — the runtime global, a vendor mock, an
 * instrumented wrapper. The `never[]` parameters make every fetch signature
 * assignable (parameters are contravariant); the runtime contract is
 * `(url: string, init?: object) => Promise<Response-shaped>`.
 */
export type EgressFetchBase = (...args: never[]) => Promise<unknown>;

/**
 * One denied request. `host` is null when the URL never parsed; `hop` is 0
 * for the initial request, n for the nth redirect. Paths and query strings
 * can contain secrets, so diagnostic fields use the hostname.
 */
export interface EgressDenial {
  /**
   * Stable request refusal code; absent when a caller constructs a denial
   * without one.
   */
  readonly code?: Exclude<
    Extract<ConnectorDenialCode, `EGRESS_${string}`>,
    'EGRESS_HOST_NOT_ALLOWED_BY_ORG'
  >;
  /** Denied hostname, or `null` when the URL was invalid. */
  readonly host: string | null;
  /** Safe explanation that excludes the path and query string. */
  readonly reason: string;
  /** Zero for the initial request, or the one-based redirect hop number. */
  readonly hop: number;
}

type AuthoredEgressDenial = EgressDenial & {
  readonly code: NonNullable<EgressDenial['code']>;
};

type EgressDecisionMetadata = Extract<
  ConnectorDenialMetadata,
  { code: NonNullable<EgressDenial['code']> }
>;

/**
 * What the guard decided about one hop, before the transport ran for it.
 * Fields name the destination and never the path, query, headers or body.
 */
export interface EgressHopRecord {
  /** Record discriminator. */
  readonly kind: 'hop';
  /** One-based number of the call on this guard; joins a call's records. */
  readonly call: number;
  /** Whether the guard let the hop reach the transport. */
  readonly decision: 'allowed' | 'denied';
  /** Stable refusal code, or `null` when allowed. */
  readonly code: NonNullable<EgressDenial['code']> | null;
  /**
   * Normalized allow or deny entry that decided the hop, or `null` when no
   * entry did.
   */
  readonly rule: string | null;
  /** Normalized hostname, or `null` when the URL was invalid. */
  readonly host: string | null;
  /** Effective port, or `null` when the URL was invalid or names none. */
  readonly port: number | null;
  /** URL scheme without its colon, or `null` when the URL was invalid. */
  readonly scheme: string | null;
  /**
   * Uppercase method, or `null` when it is not an HTTP token of at most 32
   * characters.
   */
  readonly method: string | null;
  /** Zero for the initial request, or the one-based redirect hop number. */
  readonly hop: number;
}

/**
 * How one guarded call ended. The destination fields describe its last hop,
 * and `code` names the refusal that ended it, a bound included.
 */
export interface EgressCompletionRecord extends Omit<EgressHopRecord, 'kind'> {
  /** Record discriminator. */
  readonly kind: 'completion';
  /** Why the call ended. */
  readonly reason: EgressTerminalReason;
  /**
   * Request body bytes handed to the transport, summed over hops, or `null`
   * when a body's length could not be measured.
   */
  readonly bytesSent: number | null;
  /** Response body bytes read from the transport for the caller. */
  readonly bytesReceived: number;
  /** Milliseconds from the start of the call to its end. */
  readonly durationMs: number;
}

/** One entry of the evidence {@link EgressFetchOptions.onDecision} receives. */
export type EgressDecisionRecord = EgressHopRecord | EgressCompletionRecord;

/** Code-specific metadata for a redirect, bound or response-status refusal. */
export type EgressGuardMetadata = Extract<
  ConnectorDenialMetadata,
  {
    code:
      | 'EGRESS_REDIRECT_UNVERIFIABLE'
      | 'EGRESS_REDIRECT_LIMIT_EXCEEDED'
      | 'EGRESS_REDIRECT_BODY_UNREPLAYABLE'
      | 'EGRESS_REQUEST_BODY_TOO_LARGE'
      | 'EGRESS_RESPONSE_BODY_TOO_LARGE'
      | 'EGRESS_TIMEOUT'
      | 'EGRESS_RESPONSE_STATUS_UNSUPPORTED';
  }
>;

/** Error thrown when {@link egressFetch} refuses a request. */
export class EgressDeniedError extends Error {
  /** Structural discriminator for a request denial. */
  readonly kind = 'egress-denied';
  /** Stable refusal code. */
  readonly code: EgressDecisionMetadata['code'];
  /** Canonical policy category independent of diagnostic names. */
  readonly policyKind: 'egress-fetch';
  /** Whether the unchanged logical operation may be retried. */
  readonly retryable: false;
  /** Copied safe decision fields, excluding request contents. */
  readonly details: EgressDecisionMetadata['details'];
  /** Denied hostname, or `null` when the URL was invalid. */
  readonly host: string | null;
  /** Zero for the initial request, or the one-based redirect hop number. */
  readonly hop: number;
  /** Safe explanation that excludes the path and query string. */
  readonly reason: string;

  constructor(denial: EgressDenial) {
    super(`egress denied: ${denial.reason}`);
    const metadata = captureConnectorDenialMetadata({
      code: denial.code ?? 'EGRESS_DENIED',
      details: {
        host: denial.host === null ? null : normalizeDomain(denial.host),
        hop: denial.hop,
      },
    });
    this.name = 'EgressDeniedError';
    this.code = metadata.code;
    this.policyKind = CONNECTOR_DECISIONS[this.code].policyKind;
    this.retryable = CONNECTOR_DECISIONS[this.code].retryable;
    this.details = metadata.details;
    this.host = denial.host;
    this.hop = denial.hop;
    this.reason = denial.reason;
  }
}

/**
 * A redirect, bound or response-status refusal that retains the guard's
 * TypeError boundary.
 */
export class EgressGuardError extends TypeError {
  /** Structural discriminator for a redirect, bound or response-status refusal. */
  readonly kind = 'egress-guard';
  /** Stable refusal code. */
  readonly code: EgressGuardMetadata['code'];
  /** Canonical policy category independent of diagnostic names. */
  readonly policyKind: 'egress-fetch';
  /** Whether the unchanged logical operation may be retried. */
  readonly retryable: false;
  /** Copied safe decision fields, excluding request contents. */
  readonly details: EgressGuardMetadata['details'];

  constructor(message: string, metadata: EgressGuardMetadata) {
    super(message);
    const captured = captureConnectorDenialMetadata(metadata);
    this.name = 'EgressGuardError';
    this.code = captured.code;
    this.policyKind = CONNECTOR_DECISIONS[this.code].policyKind;
    this.retryable = CONNECTOR_DECISIONS[this.code].retryable;
    this.details = captured.details;
  }
}

/** Configuration for {@link egressFetch}. */
export interface EgressFetchOptions {
  /**
   * Base fetch the guard wraps. Defaults to the runtime's global fetch,
   * resolved per call.
   */
  fetch?: EgressFetchBase;
  /**
   * Map a request denial to a caller-owned error.
   * Default: `new EgressDeniedError(denial)`.
   */
  denied?: (denial: EgressDenial) => Error;
  /** Redirect hops followed before throwing a TypeError (default 20, the
   * fetch spec's cap). */
  maxRedirects?: number;
  /** Additional credential header names to strip on followed redirects. */
  credentialHeaders?: readonly string[];
  /**
   * Refuse a URL whose parsed host is an IP address, on the first request and
   * every hop, with `EGRESS_IP_LITERAL_DENIED`. The URL parser has already
   * turned decimal, hexadecimal, octal and short IPv4 forms into dotted form.
   * An allowlist entry that names an address is refused at construction. A
   * DNS name that resolves to a private address is not detected.
   */
  denyIpLiterals?: boolean;
  /**
   * Hosts refused with `EGRESS_HOST_DENYLISTED` even when `allowedHosts`
   * admits them, on the first request and every hop: exact
   * ('api.example.com'), subdomains only ('*.example.com'), or the apex and
   * its subdomains ('**.example.com'). A label may contain an underscore.
   */
  deniedHosts?: readonly string[];
  /**
   * Effective ports the first request and every hop may use; any other is
   * refused with `EGRESS_PORT_NOT_ALLOWED`. An omitted URL port counts as 80
   * for HTTP or 443 for HTTPS. An empty list refuses every port.
   */
  allowedPorts?: readonly number[];
  /**
   * Cap on each request body, in bytes. A body of known length, or a stream
   * whose `content-length` header declares one, is refused before sending. A
   * stream is counted as the transport reads it, and passing the cap aborts
   * the call. Refusals carry `EGRESS_REQUEST_BODY_TOO_LARGE`. A body that is
   * not a string, bytes, Blob, URLSearchParams or ReadableStream is refused
   * with `EGRESS_INPUT_INVALID`. A stream without a `content-length` header is
   * sent chunked.
   */
  maxRequestBytes?: number;
  /**
   * Cap on the response body, in bytes as the caller reads them, after any
   * decompression by the transport. Passing it errors the caller's read with
   * `EGRESS_RESPONSE_BODY_TOO_LARGE` and cancels the upstream body.
   */
  maxResponseBytes?: number;
  /**
   * Total time for the call in milliseconds, across every hop and until the
   * response body is read to its end, at most 2^31-1. Passing it rejects the
   * call, or errors the caller's body read, with `EGRESS_TIMEOUT`.
   */
  timeoutMs?: number;
  /**
   * Receives one record per hop, before its request is sent, and one when the
   * call ends. A call whose response body is neither read to its end nor
   * cancelled ends when `init.signal` aborts or at `timeoutMs`, and never
   * without either. A runtime that discards the guard's context first delivers
   * no completion record: Workers does so when its caller goes away, unless
   * `init.signal` is the incoming `request.signal` and `waitUntil` holds the
   * context. The callback is synchronous: a throw on a hop record stops the
   * call before that hop is sent, and a throw on the completion record is
   * discarded.
   */
  onDecision?: (record: EgressDecisionRecord) => void;
  /**
   * Receives one promise per call, before its first check, that resolves once
   * `onDecision` has returned from the completion record, or thrown on it. It
   * never rejects. On Workers, pass it to the request's `ctx.waitUntil()`. A
   * throw ends the call before anything is sent. Requires `onDecision`.
   */
  waitUntil?: (delivered: Promise<void>) => void;
  /**
   * Limit `init` to the standard fetch members, and its headers to those a
   * client may forward. 'drop' leaves out Workers members (`cf`, `fetcher`,
   * `encodeResponseBody`), unknown members, `Host`, hop-by-hop headers and the
   * headers `Connection` names. 'refuse' denies the call with
   * `EGRESS_INPUT_INVALID` when any is present; a Workers `Request` passed as
   * `init` can carry `cf` and `Host`, so use 'drop' for one.
   */
  strictInit?: 'drop' | 'refuse';
}

// Internal view of the base fetch: what the guard actually sends and the
// members it actually reads. The seam cast from EgressFetchBase is confined
// to construction.
type InternalFetch = (
  input: string,
  init?: Record<string, unknown>,
) => Promise<EgressResponse>;

interface UrlLike {
  readonly protocol: string;
  readonly hostname: string;
  readonly port: string;
  readonly href: string;
}

type UrlConstructor = new (input: string, base?: string) => UrlLike;

function effectivePort(url: UrlLike): number {
  if (url.port !== '') return Number(url.port);
  return url.protocol === 'https:' ? 443 : 80;
}

interface HeadersLike {
  get(name: string): string | null;
  delete(name: string): void;
}

type HeadersConstructor = new (init?: unknown) => HeadersLike;

const REDIRECT_STATUSES = new Set([301, 302, 303, 307, 308]);

// Fetch spec: 303 rewrites every non-HEAD method to GET; 301/302 rewrite
// only POST. 307/308 always preserve the method.
function redirectMethod(status: number, method: string): string {
  if (status === 303) return method === 'HEAD' ? 'HEAD' : 'GET';
  if ((status === 301 || status === 302) && method === 'POST') return 'GET';
  return method;
}

// Headers that describe a body, stripped when a redirect drops it.
const BODY_HEADER_NAMES = [
  'content-encoding',
  'content-language',
  'content-length',
  'content-location',
  'content-type',
  'transfer-encoding',
] as const;

const CREDENTIAL_HEADER_NAMES = [
  'authorization',
  'cookie',
  'proxy-authorization',
] as const;

/** @internal */
export function isCredentialHeaderName(value: unknown): value is string {
  return (
    typeof value === 'string' &&
    value.length > 0 &&
    !/[^!#$%&'*+.^_`|~0-9A-Za-z-]/.test(value)
  );
}

// `Host` and the hop-by-hop headers of RFC 9110 section 7.6.1, with the
// proxy headers RFC 2616 listed among them.
const CONNECTION_HEADER_NAMES = [
  'host',
  'connection',
  'keep-alive',
  'proxy-authenticate',
  'proxy-authorization',
  'proxy-connection',
  'te',
  'trailer',
  'transfer-encoding',
  'upgrade',
] as const;

function connectionHeaderNames(headers: HeadersLike): readonly string[] {
  const named = (headers.get('connection') ?? '')
    .split(',')
    .map((name) => name.trim())
    .filter(isCredentialHeaderName);
  return [...CONNECTION_HEADER_NAMES, ...named];
}

function declaredLength(headers: HeadersLike): number | undefined {
  const value = headers.get('content-length');
  return value !== null && /^\d+$/.test(value) ? Number(value) : undefined;
}

// The method is caller text, so only a short HTTP token reaches a record.
function recordedMethod(method: unknown): string | null {
  if (method === undefined || method === null) return 'GET';
  return isCredentialHeaderName(method) && method.length <= 32
    ? method.toUpperCase()
    : null;
}

// What a call's records are built from, updated as the call moves on.
interface CallTrace {
  readonly call: number;
  readonly init: EgressRequestInit | undefined;
  url: UrlLike | undefined;
  hop: number;
  // Undefined until init is read; a refused URL leaves init unread.
  method: string | null | undefined;
  code: NonNullable<EgressDenial['code']> | null;
  rule: string | null;
}

function traceMethod(trace: CallTrace): string | null {
  if (trace.method === undefined) {
    try {
      trace.method = recordedMethod(trace.init?.method);
    } catch {
      // A throwing getter on init leaves the method unknown.
      trace.method = null;
    }
  }
  return trace.method;
}

function recordFields(trace: CallTrace): Omit<EgressHopRecord, 'kind'> {
  const { url } = trace;
  let port: number | null = null;
  if (url !== undefined) {
    if (url.protocol === 'http:' || url.protocol === 'https:') {
      port = effectivePort(url);
    } else if (url.port !== '') {
      port = Number(url.port);
    }
  }
  return {
    call: trace.call,
    decision: trace.code === null ? 'allowed' : 'denied',
    code: trace.code,
    rule: trace.rule,
    host: url === undefined ? null : normalizeDomain(url.hostname),
    port,
    scheme: url === undefined ? null : url.protocol.slice(0, -1),
    method: traceMethod(trace),
    hop: trace.hop,
  };
}

const BOUND_MESSAGES: Readonly<Record<EgressBoundCode, string>> = {
  EGRESS_REQUEST_BODY_TOO_LARGE:
    'egressFetch: the request body exceeds maxRequestBytes',
  EGRESS_RESPONSE_BODY_TOO_LARGE:
    'egressFetch: the response body exceeds maxResponseBytes',
  EGRESS_TIMEOUT: 'egressFetch: the call exceeded timeoutMs',
};

function guardError(
  trace: CallTrace,
  message: string,
  code: EgressGuardMetadata['code'],
): EgressGuardError {
  const { url, hop } = trace;
  return new EgressGuardError(message, {
    code,
    details: {
      host: url === undefined ? null : normalizeDomain(url.hostname),
      hop,
    },
  });
}

interface DenyRule {
  readonly entry: string;
  readonly hosts: readonly string[];
}

// EGRESS_HOSTNAME_PATTERN with underscores, which a requested host can contain
// and a wildcard allowlist entry admits.
const DENIED_HOST_PATTERN = /^(\*\.)?[a-z0-9_][a-z0-9_.-]*$/i;

function isDeniedHostEntry(entry: string): boolean {
  return (
    isEgressHostEntry(entry, DENIED_HOST_PATTERN) &&
    !hasEmptyLabel(normalizeDomain(entry))
  );
}

function readDenyRule(entry: unknown, index: number): DenyRule {
  if (typeof entry !== 'string') {
    throw new TypeError(
      `egressFetch: deniedHosts entry ${index} must be a string (got ${describeEntry(entry)})`,
    );
  }
  const withApex = entry.startsWith('**.');
  const apex = entry.slice(3);
  const hosts = withApex ? [apex, `*.${apex}`] : [entry];
  if (!hosts.every(isDeniedHostEntry)) {
    throw new TypeError(
      `egressFetch: denied host '${entry}' must be a bare hostname ('api.example.com'), wildcard ('*.example.com') or wildcard with its apex ('**.example.com')`,
    );
  }
  return { entry: normalizeDomain(entry), hosts: hosts.map(normalizeDomain) };
}

// setTimeout runs a delay above this at once instead of waiting it out.
const MAX_TIMEOUT_MS = 2 ** 31 - 1;

function readByteCap(name: string, value: unknown): number | undefined {
  if (value === undefined) return undefined;
  return readNumberInRange(
    `egressFetch: ${name}`,
    value,
    (bytes) => Number.isSafeInteger(bytes) && bytes >= 0,
    'a non-negative safe integer',
  );
}

// A one-shot body — a ReadableStream (getReader) or a Node Readable /
// async-iterable (Symbol.asyncIterator) — can be sent exactly once; re-sending
// it across a 307/308 hop would silently transmit an empty body. Buffered
// bodies (string, ArrayBuffer, TypedArray, URLSearchParams, FormData, Blob)
// carry neither and are not misclassified.
function isOneShotBody(body: unknown): boolean {
  if (typeof body !== 'object' || body === null) return false;
  const candidate = body as {
    getReader?: unknown;
    [Symbol.asyncIterator]?: unknown;
  };
  return (
    typeof candidate.getReader === 'function' ||
    typeof candidate[Symbol.asyncIterator] === 'function'
  );
}

// Release a redirect response the loop is discarding. The caller never sees
// that response again, but its body is a live stream over a connection
// (Node/Undici, workerd). Left unconsumed it keeps the connection checked out
// until GC finalizes the stream, so sustained redirected traffic can exhaust
// the pool and an unbounded 3xx body can stay live indefinitely. cancel()
// releases the connection WITHOUT draining the body. EgressResponse omits
// `body`, so the stream is reached structurally.
// discard() holds the cancel() to best effort: a locked or errored stream
// rejects, and an injected vendor body can throw.
function releaseResponse(response: EgressResponse): void {
  const body = (response as { readonly body?: unknown }).body;
  if (
    typeof body !== 'object' ||
    body === null ||
    typeof (body as { cancel?: unknown }).cancel !== 'function'
  ) {
    return;
  }
  discard(body as { cancel(): unknown });
}

// workerd carries an accepted WebSocket on the response beside a null body.
function switchedProtocols(response: EgressResponse): boolean {
  const { webSocket } = response as { readonly webSocket?: unknown };
  return response.status === 101 || (webSocket ?? null) !== null;
}

// Metering copies a body into a new Response, whose constructor throws an
// uncoded RangeError for any other status.
function hasUncopyableStatus(response: EgressResponse): boolean {
  const { body } = response as { readonly body?: unknown };
  return (
    (body ?? null) !== null && (response.status < 200 || response.status > 599)
  );
}

/**
 * Wrap a fetch so every request — redirect hops included — must resolve to
 * an allowed host (exact or `*.wildcard`) over http(s), or the call throws
 * before the base fetch is invoked. An empty allowlist denies everything: no
 * declared egress means no network. The options add an IP-literal ban, a deny
 * list, a port list, byte and time bounds, and decision records. A byte or time
 * bound also refuses a protocol upgrade with `EGRESS_INPUT_INVALID`, because an
 * upgraded connection such as a WebSocket carries no body to meter.
 */
export function egressFetch(
  allowedHosts: readonly string[],
  options: EgressFetchOptions = {},
): EgressGuardedFetch {
  const hosts = assertEgressHostList(
    'egressFetch: allowedHosts',
    allowedHosts,
    (entry) =>
      `egressFetch: allowed host '${entry}' must be a bare hostname ('api.example.com') or wildcard ('*.example.com')`,
  );
  const strippedHeaderNames = new Set<string>(CREDENTIAL_HEADER_NAMES);
  const credentialHeaders = options.credentialHeaders;
  if (credentialHeaders !== undefined) {
    const names = readFrozenList(
      'egressFetch: credentialHeaders',
      credentialHeaders,
      (name, index) => {
        if (!isCredentialHeaderName(name)) {
          throw new TypeError(
            `egressFetch: credentialHeaders entry ${index} must be an HTTP token`,
          );
        }
        return name.toLowerCase();
      },
    );
    for (const name of names) strippedHeaderNames.add(name);
  }
  // Normalize the allowlist ONCE per guard; only the incoming host is
  // normalized per hop (checkUrl).
  const normalizedHosts = hosts.map(normalizeDomain);
  const denyIpLiterals: unknown = options.denyIpLiterals;
  if (denyIpLiterals !== undefined && typeof denyIpLiterals !== 'boolean') {
    throw new TypeError(
      `egressFetch: denyIpLiterals must be a boolean (got ${describeEntry(denyIpLiterals)})`,
    );
  }
  if (denyIpLiterals) {
    const address = normalizedHosts.find(endsInNumber);
    if (address !== undefined) {
      throw new TypeError(
        `egressFetch: allowed host '${address}' names an IP address, which denyIpLiterals refuses`,
      );
    }
  }
  const deniedHosts = options.deniedHosts;
  const denyRules =
    deniedHosts === undefined
      ? []
      : readFrozenList('egressFetch: deniedHosts', deniedHosts, readDenyRule);
  const portList = options.allowedPorts;
  const allowedPorts =
    portList === undefined
      ? undefined
      : new Set(
          readFrozenList('egressFetch: allowedPorts', portList, (port, index) =>
            readNumberInRange(
              `egressFetch: allowedPorts entry ${index}`,
              port,
              (value) =>
                Number.isInteger(value) && value >= 1 && value <= 65535,
              'an integer from 1 to 65535',
            ),
          ),
        );
  const maxRequestBytes = readByteCap(
    'maxRequestBytes',
    options.maxRequestBytes,
  );
  const maxResponseBytes = readByteCap(
    'maxResponseBytes',
    options.maxResponseBytes,
  );
  const timeout: unknown = options.timeoutMs;
  const timeoutMs =
    timeout === undefined
      ? undefined
      : readNumberInRange(
          'egressFetch: timeoutMs',
          timeout,
          (value) =>
            Number.isInteger(value) && value >= 1 && value <= MAX_TIMEOUT_MS,
          `an integer from 1 to ${MAX_TIMEOUT_MS}`,
        );
  const onDecision = options.onDecision;
  if (onDecision !== undefined && typeof onDecision !== 'function') {
    throw new TypeError('egressFetch: onDecision must be a function');
  }
  const waitUntil = options.waitUntil;
  if (waitUntil !== undefined) {
    if (typeof waitUntil !== 'function') {
      throw new TypeError('egressFetch: waitUntil must be a function');
    }
    if (onDecision === undefined) {
      throw new TypeError('egressFetch: waitUntil requires onDecision');
    }
  }
  const strictInit = options.strictInit;
  if (
    strictInit !== undefined &&
    strictInit !== 'drop' &&
    strictInit !== 'refuse'
  ) {
    throw new TypeError("egressFetch: strictInit must be 'drop' or 'refuse'");
  }
  const bounded =
    maxRequestBytes !== undefined ||
    maxResponseBytes !== undefined ||
    timeoutMs !== undefined;
  const metered = bounded || onDecision !== undefined;
  const UrlCtor = requireGlobal<UrlConstructor>('URL');
  const denied: (denial: AuthoredEgressDenial) => Error =
    options.denied ?? ((denial: EgressDenial) => new EgressDeniedError(denial));
  // A non-negative integer, symmetric with the allowlist validation above:
  // NaN/negative/fractional would make `hop > maxRedirects` never fire and an
  // allowed self-redirect loop unbounded. 0 stays valid (refuse all redirects).
  if (
    options.maxRedirects !== undefined &&
    !(Number.isInteger(options.maxRedirects) && options.maxRedirects >= 0)
  ) {
    throw new TypeError(
      `egressFetch: maxRedirects must be a non-negative integer (got ${options.maxRedirects})`,
    );
  }
  const maxRedirects = options.maxRedirects ?? 20;
  const base: InternalFetch = options.fetch
    ? (options.fetch as InternalFetch)
    : (input, init) => {
        const globalFetch = (globalThis as { fetch?: InternalFetch }).fetch;
        if (typeof globalFetch !== 'function') {
          throw new Error(
            'egressFetch: the runtime has no global fetch and none was injected',
          );
        }
        return globalFetch(input, init);
      };
  let calls = 0;

  function recordHop(trace: CallTrace): void {
    onDecision?.(Object.freeze({ kind: 'hop', ...recordFields(trace) }));
  }

  function recordCompletion(trace: CallTrace, outcome: EgressOutcome): void {
    if (onDecision === undefined) return;
    try {
      onDecision(
        Object.freeze({
          kind: 'completion',
          ...recordFields(trace),
          ...outcome,
        }),
      );
    } catch {
      // The call is over and can end inside a timer or an abort listener, where
      // a throw would reach no caller.
    }
  }

  function refuse(
    trace: CallTrace,
    denial: AuthoredEgressDenial,
    rule: string | null = null,
  ): Error {
    trace.code = denial.code;
    trace.rule = rule;
    recordHop(trace);
    return denied(denial);
  }

  function refuseRedirect(
    trace: CallTrace,
    message: string,
    code: EgressGuardMetadata['code'],
  ): EgressGuardError {
    trace.code = code;
    trace.rule = null;
    recordHop(trace);
    return guardError(trace, message, code);
  }

  function refuseBound(
    trace: CallTrace,
    code: EgressBoundCode,
  ): EgressGuardError {
    trace.code = code;
    trace.rule = null;
    return guardError(trace, BOUND_MESSAGES[code], code);
  }

  function checkUrl(
    raw: string,
    hop: number,
    trace: CallTrace,
    from?: UrlLike,
  ): UrlLike {
    trace.hop = hop;
    let url: UrlLike;
    try {
      url = from ? new UrlCtor(raw, from.href) : new UrlCtor(raw);
    } catch {
      trace.url = undefined;
      throw refuse(trace, {
        code: hop === 0 ? 'EGRESS_URL_INVALID' : 'EGRESS_REDIRECT_URL_INVALID',
        host: null,
        reason:
          hop === 0
            ? 'request URL is not an absolute, parseable URL'
            : 'redirect Location is not a parseable URL',
        hop,
      });
    }
    trace.url = url;
    if (url.protocol !== 'http:' && url.protocol !== 'https:') {
      throw refuse(trace, {
        code:
          hop === 0
            ? 'EGRESS_SCHEME_NOT_ALLOWED'
            : 'EGRESS_REDIRECT_SCHEME_NOT_ALLOWED',
        host: url.hostname,
        reason: `scheme '${url.protocol}' is not http(s)`,
        hop,
      });
    }
    // The parser returns IPv6 in brackets and IPv4 as dotted decimal; any other
    // host ending in a number is no DNS name either.
    if (
      denyIpLiterals &&
      (url.hostname.startsWith('[') || endsInNumber(url.hostname))
    ) {
      throw refuse(trace, {
        code: 'EGRESS_IP_LITERAL_DENIED',
        host: url.hostname,
        reason: `host '${url.hostname}' is an IP address`,
        hop,
      });
    }
    const host = normalizeDomain(url.hostname);
    // The deny entry for 'example.com' does not match '.example.com', which a
    // wildcard allowlist entry can admit.
    if (hasEmptyLabel(host)) {
      throw refuse(trace, {
        code:
          hop === 0
            ? 'EGRESS_HOST_NOT_DECLARED'
            : 'EGRESS_REDIRECT_HOST_DENIED',
        host: url.hostname,
        reason: `host '${url.hostname}' has an empty label`,
        hop,
      });
    }
    const denyRule = denyRules.find((rule) => domainAllowed(host, rule.hosts));
    if (denyRule !== undefined) {
      throw refuse(
        trace,
        {
          code: 'EGRESS_HOST_DENYLISTED',
          host: url.hostname,
          reason: `host '${url.hostname}' is in the denied egress hosts`,
          hop,
        },
        denyRule.entry,
      );
    }
    const allowRule = matchingDomainEntry(host, normalizedHosts);
    if (allowRule === undefined) {
      throw refuse(trace, {
        code:
          hop === 0
            ? 'EGRESS_HOST_NOT_DECLARED'
            : 'EGRESS_REDIRECT_HOST_DENIED',
        host: url.hostname,
        reason: `host '${url.hostname}' is not in the allowed egress hosts`,
        hop,
      });
    }
    trace.rule = allowRule;
    const port = effectivePort(url);
    if (allowedPorts !== undefined && !allowedPorts.has(port)) {
      throw refuse(trace, {
        code: 'EGRESS_PORT_NOT_ALLOWED',
        host: url.hostname,
        reason: `port ${port} is not in the allowed egress ports`,
        hop,
      });
    }
    return url;
  }

  function refuseUnsafeHop(
    from: UrlLike,
    next: UrlLike,
    hop: number,
    trace: CallTrace,
  ): void {
    const fromPort = effectivePort(from);
    const nextPort = effectivePort(next);
    const downgrade = from.protocol === 'https:' && next.protocol === 'http:';
    const defaultUpgrade =
      from.protocol === 'http:' &&
      fromPort === 80 &&
      next.protocol === 'https:' &&
      nextPort === 443;
    if (downgrade || (fromPort !== nextPort && !defaultUpgrade)) {
      throw refuse(trace, {
        code: downgrade
          ? 'EGRESS_REDIRECT_SCHEME_DOWNGRADE'
          : 'EGRESS_REDIRECT_PORT_CHANGED',
        host: next.hostname,
        reason: `redirect from ${from.protocol} port ${fromPort} to ${next.protocol} port ${nextPort}`,
        hop,
      });
    }
  }

  function refuseInit(trace: CallTrace, url: UrlLike, reason: string): Error {
    return refuse(trace, {
      code: 'EGRESS_INPUT_INVALID',
      host: url.hostname,
      reason,
      hop: trace.hop,
    });
  }

  // Normalize init.headers once: an iterable initializer can be read only once.
  function checkedHeaders(
    initializer: unknown,
    trace: CallTrace,
    url: UrlLike,
  ): HeadersLike {
    const HeadersCtor = requireGlobal<HeadersConstructor>('Headers');
    const headers = new HeadersCtor(initializer);
    if (strictInit !== undefined) {
      const names = connectionHeaderNames(headers);
      if (
        strictInit === 'refuse' &&
        names.some((name) => headers.get(name) !== null)
      ) {
        throw refuseInit(
          trace,
          url,
          'init.headers carries Host or a hop-by-hop header',
        );
      }
      for (const name of names) headers.delete(name);
    }
    if (bounded && headers.get('upgrade') !== null) {
      throw refuseInit(
        trace,
        url,
        'init.headers asks for a protocol upgrade, which no bound can meter',
      );
    }
    return headers;
  }

  async function send(
    url: UrlLike,
    init: EgressRequestInit,
    trace: CallTrace,
    exchange: EgressExchange | undefined,
  ): Promise<EgressResponse> {
    if (exchange === undefined) return base(url.href, init);
    exchange.throwIfStopped();
    const body = init.body ?? null;
    const admitted = exchange.admitBody(
      body,
      declaredLength(init.headers as HeadersLike),
    );
    if (admitted.status === 'too-large') {
      const error = refuseBound(trace, 'EGRESS_REQUEST_BODY_TOO_LARGE');
      recordHop(trace);
      throw error;
    }
    if (admitted.status === 'unmeasurable') {
      throw refuseInit(
        trace,
        url,
        'the length of init.body cannot be measured — send a string, bytes, Blob, URLSearchParams or ReadableStream',
      );
    }
    recordHop(trace);
    const hopInit: EgressRequestInit = { ...init, signal: exchange.signal };
    if (admitted.body !== body) hopInit.body = admitted.body;
    const response = await exchange.send(
      () => base(url.href, hopInit),
      releaseResponse,
    );
    if (bounded && switchedProtocols(response)) {
      releaseResponse(response);
      trace.code = 'EGRESS_INPUT_INVALID';
      trace.rule = null;
      throw denied({
        code: 'EGRESS_INPUT_INVALID',
        host: url.hostname,
        reason: 'the response switched protocols, which no bound can meter',
        hop: trace.hop,
      });
    }
    return response;
  }

  async function follow(
    input: Parameters<EgressGuardedFetch>[0],
    init: EgressRequestInit | undefined,
    trace: CallTrace,
    exchange: EgressExchange | undefined,
  ): Promise<EgressResponse> {
    const raw =
      typeof input === 'string'
        ? input
        : typeof input?.href === 'string'
          ? input.href
          : undefined;
    if (raw === undefined) {
      throw refuse(trace, {
        code: 'EGRESS_INPUT_INVALID',
        host: null,
        reason:
          'input must be a URL string or URL object — pass (url, init), not a Request',
        hop: 0,
      });
    }
    let url = checkUrl(raw, 0, trace);
    const requestInit =
      strictInit === undefined ? forwardedInit(init) : standardInit(init);
    trace.method = recordedMethod(requestInit.method);
    if (strictInit === 'refuse' && hasNonstandardMember(init)) {
      throw refuseInit(
        trace,
        url,
        'init carries a member outside the standard fetch set',
      );
    }
    // Reading the mode once and always sending 'manual' prevents conversion or
    // a changing getter from making the base follow a hop without a check.
    const mode: unknown = requestInit.redirect;
    if (
      mode !== undefined &&
      mode !== 'follow' &&
      mode !== 'manual' &&
      mode !== 'error'
    ) {
      throw refuseInit(
        trace,
        url,
        "init.redirect must be 'follow', 'manual' or 'error'",
      );
    }
    if (exchange !== undefined && !exchange.link(requestInit.signal)) {
      throw refuseInit(trace, url, 'init.signal must be an AbortSignal');
    }
    // An aborted signal has ended the call, so no hop record may follow.
    exchange?.throwIfStopped();
    if (strictInit !== undefined || metered) {
      requestInit.headers = checkedHeaders(requestInit.headers, trace, url);
    }
    // A malformed method can throw during normalization before a request is sent.
    let method = (requestInit.method ?? 'GET').toUpperCase();
    let body = requestInit.body ?? null;
    let headers: HeadersLike | undefined; // built on the first hop only
    let response = await send(
      url,
      { ...requestInit, redirect: 'manual' },
      trace,
      exchange,
    );
    if (mode === 'manual') return response;
    if (mode === 'error') {
      // workerd refuses 'error'; fetch rejects redirect statuses even without
      // Location, and browsers represent opaque redirects with status 0.
      if (response.status === 0 || REDIRECT_STATUSES.has(response.status)) {
        releaseResponse(response);
        throw new TypeError('fetch failed', {
          cause: new Error('unexpected redirect'),
        });
      }
      return response;
    }

    for (let hop = 1; ; hop++) {
      if (response.status === 0) {
        releaseResponse(response);
        trace.hop = hop;
        throw refuseRedirect(
          trace,
          'egressFetch: received an opaque redirect (status 0) whose Location cannot be read — this guard cannot verify the hop, so it fails closed; on a browser use redirect: "manual" and handle the 3xx yourself',
          'EGRESS_REDIRECT_UNVERIFIABLE',
        );
      }
      if (!REDIRECT_STATUSES.has(response.status)) return response;
      const location = response.headers.get('location');
      if (location === null) return response;
      const status = response.status;
      releaseResponse(response);
      if (hop > maxRedirects) {
        trace.hop = hop;
        throw refuseRedirect(
          trace,
          `egressFetch: exceeded ${maxRedirects} redirects`,
          'EGRESS_REDIRECT_LIMIT_EXCEEDED',
        );
      }
      const nextMethod = redirectMethod(status, method);
      trace.method = recordedMethod(nextMethod);
      const nextUrl = checkUrl(location, hop, trace, url);
      refuseUnsafeHop(url, nextUrl, hop, trace);
      headers ??= new (requireGlobal<HeadersConstructor>('Headers'))(
        requestInit.headers,
      );
      if (nextMethod !== method) {
        body = null;
        for (const name of BODY_HEADER_NAMES) headers.delete(name);
      } else if (body !== null && isOneShotBody(body)) {
        throw refuseRedirect(
          trace,
          'egressFetch: cannot follow a redirect that re-sends a one-shot (stream) body — buffer the body or handle the 3xx with redirect: "manual"',
          'EGRESS_REDIRECT_BODY_UNREPLAYABLE',
        );
      }
      for (const name of strippedHeaderNames) headers.delete(name);
      method = nextMethod;
      url = nextUrl;
      response = await send(
        url,
        { ...requestInit, method, headers, body, redirect: 'manual' },
        trace,
        exchange,
      );
    }
  }

  return async function guardedFetch(input, init) {
    calls += 1;
    const trace: CallTrace = {
      call: calls,
      init,
      url: undefined,
      hop: 0,
      method: undefined,
      code: null,
      rule: null,
    };
    if (!metered) return follow(input, init, trace, undefined);
    let delivered: (() => void) | undefined;
    const exchange = new EgressExchange(
      { maxRequestBytes, maxResponseBytes, timeoutMs },
      {
        refuse: (code) => refuseBound(trace, code),
        report: (outcome) => {
          recordCompletion(trace, outcome);
          delivered?.();
        },
      },
    );
    try {
      waitUntil?.(
        new Promise<void>((resolve) => {
          delivered = resolve;
        }),
      );
      const response = await follow(input, init, trace, exchange);
      if (hasUncopyableStatus(response)) {
        releaseResponse(response);
        trace.code = 'EGRESS_RESPONSE_STATUS_UNSUPPORTED';
        trace.rule = null;
        throw guardError(
          trace,
          `egressFetch: cannot meter a response with status ${response.status}, which is outside 200-599`,
          'EGRESS_RESPONSE_STATUS_UNSUPPORTED',
        );
      }
      return exchange.receive(response);
    } catch (error) {
      throw exchange.fail(error, trace.code === null ? 'failed' : 'refused');
    }
  };
}
