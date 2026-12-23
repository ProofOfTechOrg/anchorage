// SPDX-License-Identifier: Apache-2.0
// The metering of one guarded call: byte caps, the total time bound, and the
// single outcome the call ends with. egress-fetch.ts owns the refusal errors
// and passes them in, which keeps the two modules free of an import cycle.

/**
 * Why a guarded call ended. `completed`: the response body was read to its
 * end, or there was none. `cancelled`: the caller cancelled the response body.
 * `aborted`: the caller's signal aborted. `refused`: the guard refused or
 * stopped the call, and the record carries the code. `failed`: the transport
 * or the caller's input failed.
 */
export type EgressTerminalReason =
  | 'completed'
  | 'cancelled'
  | 'aborted'
  | 'refused'
  | 'failed';

/** @internal Codes for a call stopped at one of its bounds. */
export type EgressBoundCode =
  | 'EGRESS_REQUEST_BODY_TOO_LARGE'
  | 'EGRESS_RESPONSE_BODY_TOO_LARGE'
  | 'EGRESS_TIMEOUT';

/** @internal */
export interface EgressBounds {
  readonly maxRequestBytes: number | undefined;
  readonly maxResponseBytes: number | undefined;
  readonly timeoutMs: number | undefined;
}

/** @internal */
export interface EgressOutcome {
  readonly reason: EgressTerminalReason;
  readonly bytesSent: number | null;
  readonly bytesReceived: number;
  readonly durationMs: number;
}

/** @internal */
export interface EgressExchangeHooks {
  /** Build the error for a bound the call reached. */
  readonly refuse: (code: EgressBoundCode) => Error;
  /** Receive the outcome, once per call. Must not throw. */
  readonly report: (outcome: EgressOutcome) => void;
}

/** @internal */
export type AdmittedBody =
  | { readonly status: 'admitted'; readonly body: unknown }
  | { readonly status: 'too-large' }
  | { readonly status: 'unmeasurable' };

interface AbortSignalLike {
  readonly aborted: boolean;
  readonly reason: unknown;
  addEventListener(type: 'abort', listener: () => void): void;
  removeEventListener(type: 'abort', listener: () => void): void;
}

interface AbortControllerLike {
  readonly signal: unknown;
  abort(reason: unknown): void;
}

type AbortControllerConstructor = new () => AbortControllerLike;

interface TimerGlobals {
  setTimeout(handler: () => void, timeoutMs: number): unknown;
  clearTimeout(handle: unknown): void;
}

interface StreamReader {
  read(): Promise<{ readonly done: boolean; readonly value?: unknown }>;
  cancel(reason?: unknown): Promise<void>;
}

interface StreamBody {
  getReader(): StreamReader;
}

interface StreamController {
  enqueue(chunk: unknown): void;
  close(): void;
  error(reason: unknown): void;
}

type StreamConstructor = new (
  source: {
    start(controller: StreamController): void;
    pull(controller: StreamController): Promise<void>;
    cancel(reason: unknown): Promise<void>;
  },
  strategy: { readonly highWaterMark: number },
) => object;

type ResponseConstructor = new (body: unknown, init: unknown) => object;

type TextEncoderConstructor = new () => {
  encode(input: string): { readonly byteLength: number };
};

/** @internal */
export function requireGlobal<T>(
  name:
    | 'URL'
    | 'Headers'
    | 'AbortController'
    | 'ReadableStream'
    | 'Response'
    | 'TextEncoder',
): T {
  const ctor = (globalThis as Record<string, unknown>)[name];
  if (typeof ctor !== 'function') {
    throw new Error(
      `egressFetch requires the ${name} global (Workers, Node >= 18, or a browser)`,
    );
  }
  return ctor as T;
}

/**
 * @internal Cancel a stream or reader the guard no longer needs. A vendor
 * cancel() can reject or throw, and neither may mask the call's own result.
 */
export function discard(target: { cancel(reason?: unknown): unknown }): void {
  try {
    Promise.resolve(target.cancel()).catch(() => {});
  } catch {
    // cancel() threw synchronously; disposal is best-effort — nothing to do.
  }
}

function isInstance(name: 'Blob' | 'URLSearchParams', value: object): boolean {
  const ctor = (globalThis as Record<string, unknown>)[name];
  return typeof ctor === 'function' && value instanceof ctor;
}

function isStreamBody(body: unknown): body is StreamBody {
  return (
    typeof body === 'object' &&
    body !== null &&
    typeof (body as { getReader?: unknown }).getReader === 'function'
  );
}

function knownLength(body: unknown): number | undefined {
  if (typeof body === 'string') {
    const Encoder = requireGlobal<TextEncoderConstructor>('TextEncoder');
    return new Encoder().encode(body).byteLength;
  }
  if (typeof body !== 'object' || body === null) return undefined;
  if (ArrayBuffer.isView(body) || body instanceof ArrayBuffer) {
    return body.byteLength;
  }
  // The serialized form is ASCII, so its length is its byte length.
  if (isInstance('URLSearchParams', body)) return String(body).length;
  if (isInstance('Blob', body)) return (body as { readonly size: number }).size;
  return undefined;
}

type FixedLengthStreamConstructor = new (
  length: number,
) => {
  readonly readable: object;
  readonly writable: object;
};

/**
 * Give a relayed stream its declared length. Workers sends any other
 * constructed stream chunked, whatever `content-length` says, and its
 * FixedLengthStream fails a body that misses the length. Other runtimes have
 * no such class and are left with the header.
 */
function withLength(stream: object, length: number | undefined): object {
  const { FixedLengthStream } = globalThis as unknown as {
    readonly FixedLengthStream?: FixedLengthStreamConstructor;
  };
  if (
    length === undefined ||
    !Number.isSafeInteger(length) ||
    typeof FixedLengthStream !== 'function'
  ) {
    return stream;
  }
  const { readable, writable } = new FixedLengthStream(length);
  const source = stream as { pipeTo(target: object): Promise<void> };
  // A failed pipe errors `readable`, which is where the transport sees it.
  source.pipeTo(writable).catch(() => {});
  return readable;
}

interface Relay {
  readonly stream: object;
  /** Error the relayed stream and cancel its source. */
  stop(error: unknown): void;
}

/**
 * Pass a byte stream through one chunk per read, so the source is never read
 * ahead of the consumer. `admit` sees each chunk's size first and returns
 * false after stopping the relay itself.
 */
function relay(
  body: StreamBody,
  admit: (size: number) => boolean,
  ended: (how: 'completed' | 'cancelled' | 'failed') => void,
): Relay {
  const Stream = requireGlobal<StreamConstructor>('ReadableStream');
  const reader = body.getReader();
  let output: StreamController | undefined;
  let open = true;
  const end = (how: 'completed' | 'cancelled' | 'failed'): void => {
    open = false;
    ended(how);
  };
  const stream = new Stream(
    {
      start(controller) {
        output = controller;
      },
      async pull(controller) {
        let chunk: Awaited<ReturnType<StreamReader['read']>>;
        try {
          chunk = await reader.read();
        } catch (error) {
          if (!open) return;
          end('failed');
          throw error;
        }
        // A stop or a cancel can settle the stream while the read is pending.
        if (!open) return;
        if (chunk.done) {
          controller.close();
          end('completed');
          return;
        }
        if (!ArrayBuffer.isView(chunk.value)) {
          end('failed');
          discard(reader);
          throw new TypeError(
            'egressFetch: a metered body stream must yield byte chunks',
          );
        }
        if (admit(chunk.value.byteLength)) controller.enqueue(chunk.value);
      },
      cancel(reason) {
        if (open) end('cancelled');
        return reader.cancel(reason);
      },
    },
    { highWaterMark: 0 },
  );
  return {
    stream,
    stop(error) {
      if (!open) return;
      open = false;
      output?.error(error);
      discard(reader);
    },
  };
}

// The Response constructor refuses any body for these statuses.
const NULL_BODY_STATUSES = new Set([204, 205, 304]);

/** @internal One guarded call, from its first check to its last body byte. */
export class EgressExchange {
  readonly #bounds: EgressBounds;
  readonly #hooks: EgressExchangeHooks;
  readonly #startedAt = Date.now();
  readonly #controller: AbortControllerLike;
  readonly #timers = globalThis as unknown as TimerGlobals;
  readonly #timer: unknown;
  #unlink: (() => void) | undefined;
  #interrupt: ((error: unknown) => void) | undefined;
  #upload: Relay | undefined;
  #download: Relay | undefined;
  #stopped: { readonly error: unknown } | undefined;
  #settled = false;
  #nextBodyBytes: number | null = 0;
  #bytesSent: number | null = 0;
  #bytesReceived = 0;

  constructor(bounds: EgressBounds, hooks: EgressExchangeHooks) {
    this.#bounds = bounds;
    this.#hooks = hooks;
    const Controller =
      requireGlobal<AbortControllerConstructor>('AbortController');
    this.#controller = new Controller();
    this.#timer =
      bounds.timeoutMs === undefined
        ? undefined
        : this.#timers.setTimeout(
            () => this.#refuse('EGRESS_TIMEOUT'),
            bounds.timeoutMs,
          );
  }

  /** Aborts when the caller's signal aborts or a bound stops the call. */
  get signal(): unknown {
    return this.#controller.signal;
  }

  /** Follow the caller's signal; false when the value is not an AbortSignal. */
  link(signal: unknown): boolean {
    if (signal === undefined || signal === null) return true;
    const source = signal as AbortSignalLike;
    if (
      typeof source.aborted !== 'boolean' ||
      typeof source.addEventListener !== 'function' ||
      typeof source.removeEventListener !== 'function'
    ) {
      return false;
    }
    const abort = () => this.#stop('aborted', source.reason);
    if (source.aborted) {
      abort();
      return true;
    }
    source.addEventListener('abort', abort);
    this.#unlink = () => source.removeEventListener('abort', abort);
    return true;
  }

  throwIfStopped(): void {
    if (this.#stopped !== undefined) throw this.#stopped.error;
  }

  /**
   * Measure the next request body, or wrap a stream so it is counted as the
   * transport reads it. A declared length over the cap refuses a stream
   * unread; a stream that declares one under it is still counted.
   */
  admitBody(body: unknown, declaredLength: number | undefined): AdmittedBody {
    const max = this.#bounds.maxRequestBytes;
    this.#nextBodyBytes = 0;
    if (body === null) return { status: 'admitted', body };
    if (isStreamBody(body)) {
      if (
        max !== undefined &&
        declaredLength !== undefined &&
        declaredLength > max
      ) {
        return { status: 'too-large' };
      }
      let sent = 0;
      this.#upload = relay(
        body,
        (size) => {
          sent += size;
          if (max !== undefined && sent > max) {
            this.#refuse('EGRESS_REQUEST_BODY_TOO_LARGE');
            return false;
          }
          this.#countSent(size);
          return true;
        },
        () => {},
      );
      return {
        status: 'admitted',
        body: withLength(this.#upload.stream, declaredLength),
      };
    }
    const length = knownLength(body);
    if (length === undefined) {
      if (max !== undefined) return { status: 'unmeasurable' };
      this.#nextBodyBytes = null;
      return { status: 'admitted', body };
    }
    if (max !== undefined && length > max) return { status: 'too-large' };
    this.#nextBodyBytes = length;
    return { status: 'admitted', body };
  }

  /**
   * Run one transport request. The race holds the bound for a transport that
   * ignores its signal; a response that arrives after the stop is released.
   */
  async send<T>(
    request: () => Promise<T>,
    release: (response: T) => void,
  ): Promise<T> {
    this.throwIfStopped();
    this.#countSent(this.#nextBodyBytes);
    const pending = request();
    const interrupted = new Promise<never>((_resolve, reject) => {
      this.#interrupt = reject;
    });
    try {
      const response = await Promise.race([pending, interrupted]);
      this.throwIfStopped();
      return response;
    } catch (error) {
      if (this.#stopped === undefined) throw error;
      Promise.resolve(pending).then(release, () => {});
      throw this.#stopped.error;
    } finally {
      this.#interrupt = undefined;
    }
  }

  /** Return the response with its body counted as the caller reads it. */
  receive<T extends { readonly status: number; readonly url: string }>(
    response: T,
  ): T {
    const { body } = response as { readonly body?: unknown };
    // The caller can abort between the transport's answer and this call, when
    // the bounds are already released.
    if (this.#stopped !== undefined) {
      if (isStreamBody(body)) discard(body as unknown as StreamReader);
      throw this.#stopped.error;
    }
    if (body === null) {
      this.#settle('completed');
      return response;
    }
    if (!isStreamBody(body)) {
      throw new TypeError(
        'egressFetch: maxRequestBytes, maxResponseBytes, timeoutMs and onDecision require a base fetch that resolves to a platform Response',
      );
    }
    const ResponseCtor = requireGlobal<ResponseConstructor>('Response');
    if (NULL_BODY_STATUSES.has(response.status)) {
      discard(body as unknown as StreamReader);
      const empty = this.#rebuild(ResponseCtor, null, response);
      this.#settle('completed');
      return empty;
    }
    const max = this.#bounds.maxResponseBytes;
    this.#download = relay(
      body,
      (size) => {
        this.#bytesReceived += size;
        if (max !== undefined && this.#bytesReceived > max) {
          this.#refuse('EGRESS_RESPONSE_BODY_TOO_LARGE');
          return false;
        }
        return true;
      },
      (how) => this.#settle(how),
    );
    return this.#rebuild(ResponseCtor, this.#download.stream, response);
  }

  /** End the call on an error and return the error the caller receives. */
  fail(error: unknown, reason: 'refused' | 'failed'): unknown {
    if (this.#stopped !== undefined) return this.#stopped.error;
    this.#settle(reason);
    this.#controller.abort(error);
    this.#download?.stop(error);
    return error;
  }

  // The base response as init carries over the runtime's own members, such as
  // `cf` on Workers. A constructed Response reports an empty url.
  #rebuild<T extends { readonly url: string }>(
    ResponseCtor: ResponseConstructor,
    body: unknown,
    response: T,
  ): T {
    return Object.defineProperty(new ResponseCtor(body, response), 'url', {
      value: response.url,
      configurable: true,
    }) as T;
  }

  #countSent(size: number | null): void {
    this.#bytesSent =
      this.#bytesSent === null || size === null ? null : this.#bytesSent + size;
  }

  #refuse(code: EgressBoundCode): void {
    if (this.#settled) return;
    this.#stop('refused', this.#hooks.refuse(code));
  }

  #stop(reason: 'refused' | 'aborted', error: unknown): void {
    if (this.#settled) return;
    this.#stopped = { error };
    this.#settle(reason);
    this.#controller.abort(error);
    this.#download?.stop(error);
    this.#interrupt?.(error);
  }

  #settle(reason: EgressTerminalReason): void {
    if (this.#settled) return;
    this.#settled = true;
    if (this.#timer !== undefined) this.#timers.clearTimeout(this.#timer);
    this.#unlink?.();
    // A server can answer before the upload ends; nothing bounds what would
    // still be sent after the call is over.
    this.#upload?.stop(
      this.#stopped === undefined
        ? new TypeError('egressFetch: the call ended before its body was sent')
        : this.#stopped.error,
    );
    this.#hooks.report({
      reason,
      bytesSent: this.#bytesSent,
      bytesReceived: this.#bytesReceived,
      durationMs: Math.max(0, Date.now() - this.#startedAt),
    });
  }
}
