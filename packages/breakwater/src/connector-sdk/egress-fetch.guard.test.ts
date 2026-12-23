// SPDX-License-Identifier: Apache-2.0
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import {
  type EgressDecisionRecord,
  EgressDeniedError,
  type EgressFetchOptions,
  EgressGuardError,
  type EgressRequestInit,
  egressFetch,
} from './egress-fetch.js';

const START = 'https://api.example.com/start';

type TransportInit = Record<string, unknown>;
type Answer = Response | ((init: TransportInit) => Promise<Response>);

// A base fetch that gives each request the next answer, and fails one that has
// none, so a test cannot pass on a request it did not expect.
function transport(...answers: Answer[]) {
  const calls: { url: string; init: TransportInit }[] = [];
  const queue = [...answers];
  const fn = async (url: string, init: TransportInit): Promise<Response> => {
    calls.push({ url, init });
    const answer = queue.shift();
    if (answer === undefined) throw new Error(`unexpected request to ${url}`);
    return typeof answer === 'function' ? answer(init) : answer;
  };
  return { fn, calls };
}

function redirectTo(location: string, status = 302): Response {
  return new Response(null, { status, headers: { location } });
}

// With a zero high-water mark the source stays open until its end is read, so
// a cancel always reaches it.
function byteSource(sizes: readonly number[], atEnd: 'close' | 'stall') {
  const cancel = vi.fn(() => {});
  const pulled = vi.fn(() => {});
  const queue = [...sizes];
  const stream = new ReadableStream<Uint8Array>(
    {
      pull(controller) {
        pulled();
        const size = queue.shift();
        if (size !== undefined) controller.enqueue(new Uint8Array(size));
        else if (atEnd === 'close') controller.close();
      },
      cancel,
    },
    { highWaterMark: 0 },
  );
  return { stream, cancel, pulled };
}

async function drainBody(init: TransportInit): Promise<Response> {
  await new Response(init.body as ReadableStream).arrayBuffer();
  return new Response(null, { status: 204 });
}

function failureOf(call: Promise<unknown>): Promise<unknown> {
  return call.then(
    () => {
      throw new Error('expected the call to be refused');
    },
    (error: unknown) => error,
  );
}

function headersOf(init: TransportInit | undefined): Headers {
  return init?.headers as Headers;
}

describe('egressFetch denyIpLiterals', () => {
  const ipForms: [string, string][] = [
    ['127.0.0.1', '127.0.0.1'],
    ['127.0.0.1.', '127.0.0.1'],
    ['2130706433', '127.0.0.1'],
    ['0x7f000001', '127.0.0.1'],
    ['0177.0.0.1', '127.0.0.1'],
    ['127.1', '127.0.0.1'],
    ['%31%32%37.0.0.1', '127.0.0.1'],
    // Full-width digits, percent-encoded because a Location header holds bytes.
    ['%EF%BC%91%EF%BC%92%EF%BC%97.0.0.1', '127.0.0.1'],
    ['[::1]', '[::1]'],
    ['[::ffff:127.0.0.1]', '[::ffff:7f00:1]'],
  ];

  it.each(ipForms)('refuses %s on the first request', async (form, host) => {
    const { fn, calls } = transport();
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      denyIpLiterals: true,
    });

    const failure = await failureOf(guarded(`https://${form}/`));

    expect(failure).toBeInstanceOf(EgressDeniedError);
    expect(failure).toMatchObject({
      code: 'EGRESS_IP_LITERAL_DENIED',
      details: { host, hop: 0 },
    });
    expect(calls).toHaveLength(0);
  });

  it.each(ipForms)('refuses %s on a redirect hop', async (form, host) => {
    const { fn, calls } = transport(redirectTo(`https://${form}/`));
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      denyIpLiterals: true,
    });

    const failure = await failureOf(guarded(START));

    expect(failure).toMatchObject({
      code: 'EGRESS_IP_LITERAL_DENIED',
      details: { host, hop: 1 },
    });
    expect(calls).toHaveLength(1);
  });

  it('admits a DNS name that contains digits', async () => {
    const { fn, calls } = transport(new Response('ok'));
    const guarded = egressFetch(['*.example.com'], {
      fetch: fn,
      denyIpLiterals: true,
    });

    await guarded('https://127.0.0.1.example.com/');

    expect(calls).toHaveLength(1);
  });

  it('leaves a declared address reachable when it is off', async () => {
    const { fn, calls } = transport(new Response('ok'));

    await egressFetch(['127.0.0.1'], { fetch: fn })('http://2130706433/');

    expect(calls.map((call) => call.url)).toEqual(['http://127.0.0.1/']);
  });

  it.each([
    '127.0.0.1',
    '*.0.0.1',
    '*.1.1',
  ])('refuses the allowlist entry %s at construction', (entry) => {
    expect(() => egressFetch([entry])).not.toThrow();
    expect(() => egressFetch([entry], { denyIpLiterals: true })).toThrow(
      TypeError,
    );
  });
});

describe('egressFetch host labels', () => {
  const emptyLabels = [
    '.internal.example.com',
    'internal..example.com',
    'internal.example.com..',
  ];
  // The second entry admits the doubled trailing dot, which normalization
  // shortens to one.
  const allowed = ['*.example.com', 'internal.example.com..'];

  it.each(
    emptyLabels,
  )('refuses the empty label in %s on the first request', async (host) => {
    const { fn, calls } = transport();

    const failure = await failureOf(
      egressFetch(allowed, { fetch: fn })(`https://${host}/`),
    );

    expect(failure).toBeInstanceOf(EgressDeniedError);
    expect(failure).toMatchObject({ code: 'EGRESS_HOST_NOT_DECLARED', hop: 0 });
    expect(calls).toHaveLength(0);
  });

  it.each(
    emptyLabels,
  )('refuses the empty label in %s on a redirect hop', async (host) => {
    const { fn, calls } = transport(redirectTo(`https://${host}/`));

    const failure = await failureOf(egressFetch(allowed, { fetch: fn })(START));

    expect(failure).toBeInstanceOf(EgressDeniedError);
    expect(failure).toMatchObject({
      code: 'EGRESS_REDIRECT_HOST_DENIED',
      hop: 1,
    });
    expect(calls).toHaveLength(1);
  });

  it('follows a redirect to a host with one trailing dot', async () => {
    const { fn, calls } = transport(
      redirectTo('https://cdn.example.com./'),
      new Response('ok'),
    );

    await egressFetch(['*.example.com'], { fetch: fn })(START);

    expect(calls.map((call) => call.url)).toEqual([
      START,
      'https://cdn.example.com./',
    ]);
  });

  it('matches a deny entry against a host with one trailing dot', async () => {
    const { fn, calls } = transport();
    const guarded = egressFetch(['*.example.com'], {
      fetch: fn,
      deniedHosts: ['internal.example.com'],
    });

    const failure = await failureOf(guarded('https://internal.example.com./'));

    expect(failure).toMatchObject({ code: 'EGRESS_HOST_DENYLISTED' });
    expect(calls).toHaveLength(0);
  });
});

describe('egressFetch deniedHosts', () => {
  const allowed = ['example.com', '*.example.com', 'notexample.com'];
  const denials: [string, string][] = [
    ['api.example.com', 'api.example.com'],
    ['API.Example.com.', 'api.example.com'],
    ['*.example.com', 'deep.api.example.com'],
    ['**.example.com', 'example.com'],
    ['**.example.com', 'api.example.com'],
    ['my_host.example.com', 'my_host.example.com'],
    ['**._tcp.example.com', '_tcp.example.com'],
  ];

  it.each(
    denials,
  )('entry %s beats the allowlist for %s on the first request', async (entry, host) => {
    const { fn, calls } = transport();
    const guarded = egressFetch(allowed, { fetch: fn, deniedHosts: [entry] });

    const failure = await failureOf(guarded(`https://${host}/`));

    expect(failure).toBeInstanceOf(EgressDeniedError);
    expect(failure).toMatchObject({
      code: 'EGRESS_HOST_DENYLISTED',
      details: { host, hop: 0 },
    });
    expect(calls).toHaveLength(0);
  });

  it.each(
    denials,
  )('entry %s beats the allowlist for %s on a redirect hop', async (entry, host) => {
    const { fn, calls } = transport(redirectTo(`https://${host}/`));
    const guarded = egressFetch(allowed, { fetch: fn, deniedHosts: [entry] });

    const failure = await failureOf(guarded('https://notexample.com/'));

    expect(failure).toMatchObject({
      code: 'EGRESS_HOST_DENYLISTED',
      details: { host, hop: 1 },
    });
    expect(calls).toHaveLength(1);
  });

  it.each([
    ['api.example.com', 'v2.api.example.com'],
    ['*.example.com', 'example.com'],
    ['**.example.com', 'notexample.com'],
  ])('entry %s leaves %s to the allowlist', async (entry, host) => {
    const { fn, calls } = transport(new Response('ok'));
    const guarded = egressFetch(allowed, { fetch: fn, deniedHosts: [entry] });

    await guarded(`https://${host}/`);

    expect(calls).toHaveLength(1);
  });
});

describe('egressFetch allowedPorts', () => {
  it.each([
    ['https://api.example.com/', [443]],
    ['http://api.example.com/', [80]],
    ['https://api.example.com:8443/', [443, 8443]],
  ])('admits %s for ports %j', async (url, allowedPorts) => {
    const { fn, calls } = transport(new Response('ok'));

    await egressFetch(['api.example.com'], { fetch: fn, allowedPorts })(url);

    expect(calls).toHaveLength(1);
  });

  it.each([
    ['https://api.example.com:8443/', [443]],
    ['http://api.example.com/', [443]],
    ['https://api.example.com/', []],
  ])('refuses %s for ports %j', async (url, allowedPorts) => {
    const { fn, calls } = transport();
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      allowedPorts,
    });

    const failure = await failureOf(guarded(url));

    expect(failure).toBeInstanceOf(EgressDeniedError);
    expect(failure).toMatchObject({
      code: 'EGRESS_PORT_NOT_ALLOWED',
      details: { host: 'api.example.com', hop: 0 },
    });
    expect(calls).toHaveLength(0);
  });

  it.each([
    ['an undeclared port', 9443, 'EGRESS_PORT_NOT_ALLOWED'],
    ['a change between allowed ports', 8443, 'EGRESS_REDIRECT_PORT_CHANGED'],
  ])('refuses a hop to %s', async (_label, port, code) => {
    const { fn, calls } = transport(
      redirectTo(`https://api.example.com:${port}/`),
    );
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      allowedPorts: [443, 8443],
    });

    const failure = await failureOf(guarded(START));

    expect(failure).toMatchObject({ code, details: { hop: 1 } });
    expect(calls).toHaveLength(1);
  });
});

describe('egressFetch maxRequestBytes', () => {
  // Each body is one byte over a cap of 4.
  it.each<[string, () => unknown]>([
    ['a string measured in UTF-8', () => 'ééa'],
    ['a typed array', () => new Uint8Array(5)],
    ['an ArrayBuffer', () => new ArrayBuffer(5)],
    ['a Blob', () => new Blob(['12345'])],
    ['URLSearchParams', () => new URLSearchParams('a=123')],
  ])('refuses %s over the cap before sending', async (_label, body) => {
    const { fn, calls } = transport();
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      maxRequestBytes: 4,
    });

    const failure = await failureOf(
      guarded(START, { method: 'POST', body: body() }),
    );

    expect(failure).toBeInstanceOf(EgressGuardError);
    expect(failure).toMatchObject({
      code: 'EGRESS_REQUEST_BODY_TOO_LARGE',
      details: { host: 'api.example.com', hop: 0 },
    });
    expect(calls).toHaveLength(0);
  });

  it('sends a body of known length that meets the cap unwrapped', async () => {
    const { fn, calls } = transport(new Response('ok'));
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      maxRequestBytes: 4,
    });

    await guarded(START, { method: 'POST', body: 'éé' });

    expect(calls[0]?.init.body).toBe('éé');
  });

  it('refuses a stream whose declared length is over the cap unread', async () => {
    const source = byteSource([5], 'close');
    const { fn, calls } = transport();
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      maxRequestBytes: 4,
    });

    const failure = await failureOf(
      guarded(START, {
        method: 'POST',
        headers: { 'content-length': '5' },
        body: source.stream,
      }),
    );

    expect(failure).toMatchObject({ code: 'EGRESS_REQUEST_BODY_TOO_LARGE' });
    expect(calls).toHaveLength(0);
    expect(source.pulled).not.toHaveBeenCalled();
  });

  it.each<[string, Record<string, string>]>([
    ['no declared length', {}],
    ['a declared length below its size', { 'content-length': '2' }],
  ])('stops a stream with %s when it passes the cap', async (_label, headers) => {
    const source = byteSource([3, 3], 'stall');
    const { fn, calls } = transport(drainBody);
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      maxRequestBytes: 4,
    });

    const failure = await failureOf(
      guarded(START, { method: 'POST', headers, body: source.stream }),
    );

    expect(failure).toBeInstanceOf(EgressGuardError);
    expect(failure).toMatchObject({ code: 'EGRESS_REQUEST_BODY_TOO_LARGE' });
    expect(source.cancel).toHaveBeenCalledTimes(1);
    expect((calls[0]?.init.signal as AbortSignal).aborted).toBe(true);
  });

  it('delivers a stream that meets the cap', async () => {
    const received: number[] = [];
    const { fn } = transport(async (init) => {
      const body = new Response(init.body as ReadableStream);
      received.push((await body.arrayBuffer()).byteLength);
      return new Response(null, { status: 204 });
    });
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      maxRequestBytes: 4,
    });

    await guarded(START, {
      method: 'POST',
      body: byteSource([2, 2], 'close').stream,
    });

    expect(received).toEqual([4]);
  });

  it('refuses a body it cannot measure', async () => {
    const { fn, calls } = transport();
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      maxRequestBytes: 4,
    });

    const failure = await failureOf(
      guarded(START, { method: 'POST', body: new FormData() }),
    );

    expect(failure).toMatchObject({ code: 'EGRESS_INPUT_INVALID' });
    expect(calls).toHaveLength(0);
  });
});

describe('egressFetch maxResponseBytes', () => {
  it.each<[string, () => Record<string, string>]>([
    ['of unknown length', () => ({})],
    ['of known length', () => ({ 'content-length': '6' })],
  ])('errors the read of a body %s and cancels the upstream', async (_label, headers) => {
    const source = byteSource([3, 3], 'stall');
    const { fn, calls } = transport(
      new Response(source.stream, { headers: headers() }),
    );
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      maxResponseBytes: 4,
    });

    const response = await guarded(START);
    const failure = await failureOf(response.arrayBuffer());

    expect(failure).toBeInstanceOf(EgressGuardError);
    expect(failure).toMatchObject({
      code: 'EGRESS_RESPONSE_BODY_TOO_LARGE',
      details: { host: 'api.example.com', hop: 0 },
    });
    expect(source.cancel).toHaveBeenCalledTimes(1);
    expect((calls[0]?.init.signal as AbortSignal).aborted).toBe(true);
  });

  it('returns a body that meets the cap with its status, headers and url', async () => {
    const upstream = new Response('1234', {
      status: 201,
      headers: { 'x-test': 'kept' },
    });
    Object.defineProperty(upstream, 'url', { value: START });
    const { fn } = transport(upstream);
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      maxResponseBytes: 4,
    });

    const response = await guarded(START);

    expect(response.status).toBe(201);
    expect(response.headers.get('x-test')).toBe('kept');
    expect(response.url).toBe(START);
    expect(await response.text()).toBe('1234');
  });
});

describe('egressFetch response status under metering', () => {
  it.each([199, 999])('refuses status %i with a code', async (status) => {
    const source = byteSource([3], 'stall');
    const upstream = new Response(source.stream);
    // The Response constructor refuses these statuses; a transport does not.
    Object.defineProperty(upstream, 'status', { value: status });
    const records: EgressDecisionRecord[] = [];
    const { fn } = transport(upstream);
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      onDecision: (record) => records.push(record),
    });

    const failure = await failureOf(guarded(START));

    expect(failure).toBeInstanceOf(EgressGuardError);
    expect(failure).toMatchObject({
      code: 'EGRESS_RESPONSE_STATUS_UNSUPPORTED',
      details: { host: 'api.example.com', hop: 0 },
    });
    expect(source.cancel).toHaveBeenCalledTimes(1);
    expect(records.at(-1)).toMatchObject({
      kind: 'completion',
      code: 'EGRESS_RESPONSE_STATUS_UNSUPPORTED',
      reason: 'refused',
    });
  });
});

describe('egressFetch timeoutMs', () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  function answerAfter(delayMs: number, response: Response): Answer {
    return () =>
      new Promise((resolve) => {
        setTimeout(() => resolve(response), delayMs);
      });
  }

  it('errors the read of a stalled response body and cancels the upstream', async () => {
    const source = byteSource([3], 'stall');
    const { fn } = transport(new Response(source.stream));
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      timeoutMs: 1000,
    });
    const response = await guarded(START);
    const read = failureOf(response.arrayBuffer());

    await vi.advanceTimersByTimeAsync(999);
    expect(source.cancel).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(1);

    expect(await read).toMatchObject({ code: 'EGRESS_TIMEOUT' });
    expect(source.cancel).toHaveBeenCalledTimes(1);
  });

  it('stops a stalled request body and cancels its source', async () => {
    const source = byteSource([3], 'stall');
    const { fn } = transport(drainBody);
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      timeoutMs: 1000,
    });
    const call = failureOf(
      guarded(START, { method: 'POST', body: source.stream }),
    );

    await vi.advanceTimersByTimeAsync(1000);

    expect(await call).toBeInstanceOf(EgressGuardError);
    expect(await call).toMatchObject({ code: 'EGRESS_TIMEOUT' });
    expect(source.cancel).toHaveBeenCalledTimes(1);
  });

  it('counts every hop against one total', async () => {
    const { fn, calls } = transport(
      answerAfter(600, redirectTo('/next')),
      answerAfter(600, new Response('late')),
    );
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      timeoutMs: 1000,
    });
    const call = failureOf(guarded(START));

    await vi.advanceTimersByTimeAsync(1000);

    expect(await call).toMatchObject({
      code: 'EGRESS_TIMEOUT',
      details: { host: 'api.example.com', hop: 1 },
    });
    expect(calls).toHaveLength(2);
  });

  it('releases a response that arrives after the timeout', async () => {
    const source = byteSource([3], 'stall');
    const { fn } = transport(answerAfter(2000, new Response(source.stream)));
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      timeoutMs: 1000,
    });
    const call = failureOf(guarded(START));

    await vi.advanceTimersByTimeAsync(2000);

    expect(await call).toMatchObject({ code: 'EGRESS_TIMEOUT' });
    expect(source.cancel).toHaveBeenCalledTimes(1);
  });

  it('leaves no timer once the body is read', async () => {
    const { fn } = transport(new Response('done'));
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      timeoutMs: 1000,
    });

    const response = await guarded(START);
    expect(vi.getTimerCount()).toBe(1);
    await response.text();

    expect(vi.getTimerCount()).toBe(0);
  });
});

describe('egressFetch caller signal under a bound', () => {
  it('stops the body read with the reason and cancels the upstream', async () => {
    const caller = new AbortController();
    const reason = new Error('caller stopped');
    const source = byteSource([3], 'stall');
    const { fn } = transport(new Response(source.stream));
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      maxResponseBytes: 100,
    });
    const response = await guarded(START, { signal: caller.signal });
    const read = failureOf(response.arrayBuffer());

    caller.abort(reason);

    expect(await read).toBe(reason);
    expect(source.cancel).toHaveBeenCalledTimes(1);
  });

  it('releases a response the caller aborts before receiving', async () => {
    const caller = new AbortController();
    const reason = new Error('caller stopped');
    const source = byteSource([3], 'stall');
    const upstream = new Response(source.stream);
    Object.defineProperty(upstream, 'status', {
      get() {
        caller.abort(reason);
        return 200;
      },
    });
    const { fn } = transport(upstream);
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      maxResponseBytes: 100,
    });

    const failure = await failureOf(guarded(START, { signal: caller.signal }));

    expect(failure).toBe(reason);
    expect(source.cancel).toHaveBeenCalledTimes(1);
  });

  it('sends nothing for a signal that is already aborted', async () => {
    const reason = new Error('caller stopped');
    const records: EgressDecisionRecord[] = [];
    const { fn, calls } = transport();
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      onDecision: (record) => records.push(record),
    });

    const failure = await failureOf(
      guarded(START, { signal: AbortSignal.abort(reason) }),
    );

    expect(failure).toBe(reason);
    expect(calls).toHaveLength(0);
    expect(records).toMatchObject([{ kind: 'completion', reason: 'aborted' }]);
  });

  it('refuses a signal it cannot follow', async () => {
    const { fn, calls } = transport();
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      timeoutMs: 1000,
    });

    const failure = await failureOf(
      guarded(START, { signal: { aborted: false } }),
    );

    expect(failure).toMatchObject({ code: 'EGRESS_INPUT_INVALID' });
    expect(calls).toHaveLength(0);
  });
});

describe('egressFetch protocol upgrades', () => {
  const upgrade: EgressRequestInit = {
    headers: { connection: 'Upgrade', upgrade: 'websocket' },
  };
  const bounds: EgressFetchOptions[] = [
    { maxRequestBytes: 100 },
    { maxResponseBytes: 100 },
    { timeoutMs: 1000 },
  ];

  it.each(bounds)('refuses an Upgrade header under %j', async (bound) => {
    const { fn, calls } = transport();
    const guarded = egressFetch(['api.example.com'], { fetch: fn, ...bound });

    const failure = await failureOf(guarded(START, upgrade));

    expect(failure).toBeInstanceOf(EgressDeniedError);
    expect(failure).toMatchObject({ code: 'EGRESS_INPUT_INVALID' });
    expect(calls).toHaveLength(0);
  });

  it.each(bounds)('refuses a switched response under %j', async (bound) => {
    // The Response constructor refuses status 101.
    const switched = {
      status: 101,
      headers: new Headers(),
      body: null,
    } as unknown as Response;
    const { fn, calls } = transport(switched);
    const guarded = egressFetch(['api.example.com'], { fetch: fn, ...bound });

    const failure = await failureOf(guarded(START, { redirect: 'manual' }));

    expect(failure).toBeInstanceOf(EgressDeniedError);
    expect(failure).toMatchObject({ code: 'EGRESS_INPUT_INVALID' });
    expect((calls[0]?.init.signal as AbortSignal).aborted).toBe(true);
  });

  it("sends a plain request when strictInit 'drop' removes the header", async () => {
    const { fn, calls } = transport(new Response('ok'));
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      maxResponseBytes: 100,
      strictInit: 'drop',
    });

    await guarded(START, upgrade);

    expect(headersOf(calls[0]?.init).get('upgrade')).toBeNull();
  });

  it('forwards an upgrade when no bound is set', async () => {
    const { fn, calls } = transport(new Response('ok'));

    await egressFetch(['api.example.com'], { fetch: fn })(START, upgrade);

    expect(calls[0]?.init.headers).toBe(upgrade.headers);
  });
});

describe('egressFetch strictInit', () => {
  it("'drop' forwards only standard members and end-to-end headers", async () => {
    const { fn, calls } = transport(new Response('ok'));
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      strictInit: 'drop',
    });

    await guarded(START, {
      method: 'POST',
      body: 'payload',
      cf: { resolveOverride: 'internal.example.com' },
      fetcher: {},
      encodeResponseBody: 'manual',
      custom: true,
      headers: {
        host: 'internal.example.com',
        connection: 'x-named',
        'x-named': '1',
        'keep-alive': 'timeout=5',
        'proxy-authorization': 'Basic dummy',
        'proxy-connection': 'keep-alive',
        te: 'trailers',
        trailer: 'x-end',
        'transfer-encoding': 'chunked',
        upgrade: 'websocket',
        'x-kept': '1',
      },
    });

    const init = calls[0]?.init;
    expect(Object.keys(init ?? {}).sort()).toEqual([
      'body',
      'headers',
      'method',
      'redirect',
    ]);
    expect([...headersOf(init)]).toEqual([['x-kept', '1']]);
  });

  it.each<[string, () => EgressRequestInit]>([
    ['a Workers member', () => ({ cf: {} })],
    ['an inherited Workers member', () => Object.create({ cf: {} })],
    ['an unknown member', () => ({ custom: true })],
    ['Host', () => ({ headers: { host: 'internal.example.com' } })],
    ['a hop-by-hop header', () => ({ headers: { te: 'trailers' } })],
  ])("'refuse' denies init that carries %s", async (_label, init) => {
    const { fn, calls } = transport();
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      strictInit: 'refuse',
    });

    const failure = await failureOf(guarded(START, init()));

    expect(failure).toBeInstanceOf(EgressDeniedError);
    expect(failure).toMatchObject({ code: 'EGRESS_INPUT_INVALID' });
    expect(calls).toHaveLength(0);
  });

  it("'refuse' admits a standard init", async () => {
    const { fn, calls } = transport(new Response('ok'));
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      strictInit: 'refuse',
    });

    await guarded(START, {
      method: 'POST',
      headers: { 'content-type': 'text/plain' },
      body: 'payload',
    });

    expect(calls[0]?.init).toMatchObject({ method: 'POST', body: 'payload' });
  });
});

describe('egressFetch decision records', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it('describes each hop and the end of the call without request contents', async () => {
    vi.useFakeTimers();
    const records: EgressDecisionRecord[] = [];
    const { fn } = transport(
      redirectTo('https://cdn.example.net:443/secret-path?q=secret-query', 307),
      new Response('secret-answer'),
    );
    const guarded = egressFetch(['api.example.com', '*.example.net'], {
      fetch: fn,
      onDecision: (record) => records.push(record),
    });

    const response = await guarded(
      'https://secret-user:secret-pass@API.example.com./secret-path?q=secret-query#secret-hash',
      {
        method: 'post',
        headers: { authorization: 'secret-header' },
        body: 'secret-body',
      },
    );
    await response.text();

    const hop0 = {
      call: 1,
      decision: 'allowed',
      code: null,
      rule: 'api.example.com',
      host: 'api.example.com',
      port: 443,
      scheme: 'https',
      method: 'POST',
      hop: 0,
    };
    const hop1 = {
      ...hop0,
      rule: '*.example.net',
      host: 'cdn.example.net',
      hop: 1,
    };
    expect(records).toEqual([
      { kind: 'hop', ...hop0 },
      { kind: 'hop', ...hop1 },
      {
        kind: 'completion',
        ...hop1,
        reason: 'completed',
        bytesSent: 22,
        bytesReceived: 13,
        durationMs: 0,
      },
    ]);
    expect(JSON.stringify(records)).not.toContain('secret');
  });

  it('names the deny entry and code of a refused hop', async () => {
    const records: EgressDecisionRecord[] = [];
    const { fn } = transport(
      redirectTo('https://bad.example.com/secret-path?q=secret-query'),
    );
    const guarded = egressFetch(['*.example.com'], {
      fetch: fn,
      deniedHosts: ['**.Bad.example.com'],
      onDecision: (record) => records.push(record),
    });

    await failureOf(guarded(START));

    const refused = {
      decision: 'denied',
      code: 'EGRESS_HOST_DENYLISTED',
      rule: '**.bad.example.com',
      host: 'bad.example.com',
      hop: 1,
    };
    expect(records).toMatchObject([
      { kind: 'hop', decision: 'allowed', rule: '*.example.com', hop: 0 },
      { kind: 'hop', ...refused },
      { kind: 'completion', ...refused, reason: 'refused' },
    ]);
    expect(JSON.stringify(records)).not.toContain('secret');
  });

  it('leaves out a method that is not an HTTP token', async () => {
    const records: EgressDecisionRecord[] = [];
    const { fn } = transport(new Response(null, { status: 204 }));
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      onDecision: (record) => records.push(record),
    });

    await guarded(START, { method: 'GET /secret-path' });

    expect(records.map((record) => record.method)).toEqual([null, null]);
  });

  it('reports a bound that trips while the caller reads', async () => {
    const records: EgressDecisionRecord[] = [];
    const { fn } = transport(new Response('12345'));
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      maxResponseBytes: 4,
      onDecision: (record) => records.push(record),
    });

    const response = await guarded(START);
    await failureOf(response.text());

    expect(records.at(-1)).toMatchObject({
      kind: 'completion',
      decision: 'denied',
      code: 'EGRESS_RESPONSE_BODY_TOO_LARGE',
      reason: 'refused',
      bytesReceived: 5,
    });
  });

  it('reports a body the caller cancels', async () => {
    const source = byteSource([3], 'stall');
    const records: EgressDecisionRecord[] = [];
    const { fn } = transport(new Response(source.stream));
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      onDecision: (record) => records.push(record),
    });

    const response = (await guarded(START)) as unknown as Response;
    await response.body?.cancel();

    expect(source.cancel).toHaveBeenCalledTimes(1);
    expect(records.at(-1)).toMatchObject({
      kind: 'completion',
      reason: 'cancelled',
    });
  });

  it('reports a transport failure and rethrows it', async () => {
    const outage = new Error('connection reset');
    const records: EgressDecisionRecord[] = [];
    const { fn } = transport(() => Promise.reject(outage));
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      onDecision: (record) => records.push(record),
    });

    expect(await failureOf(guarded(START))).toBe(outage);
    expect(records.at(-1)).toMatchObject({
      kind: 'completion',
      reason: 'failed',
      code: null,
    });
  });

  it('sends nothing when the callback throws on a hop record', async () => {
    const full = new Error('audit log is full');
    const { fn, calls } = transport();
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      onDecision: () => {
        throw full;
      },
    });

    expect(await failureOf(guarded(START))).toBe(full);
    expect(calls).toHaveLength(0);
  });

  it('discards a throw on the completion record', async () => {
    const { fn } = transport(new Response('ok'));
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      onDecision: (record) => {
        if (record.kind === 'completion') throw new Error('audit log is full');
      },
    });

    const response = await guarded(START);

    expect(await response.text()).toBe('ok');
  });
});

describe('egressFetch waitUntil', () => {
  it('holds one promise until the completion record of an aborted read', async () => {
    const caller = new AbortController();
    const events: string[] = [];
    const held: Promise<void>[] = [];
    const { fn } = transport(new Response(byteSource([3], 'stall').stream));
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      onDecision: (record) =>
        events.push(record.kind === 'completion' ? record.reason : record.kind),
      waitUntil: (delivered) => {
        held.push(delivered.then(() => void events.push('delivered')));
      },
    });

    await guarded(START, { signal: caller.signal });
    expect(held).toHaveLength(1);
    expect(events).toEqual(['hop']);
    caller.abort(new Error('caller went away'));
    await Promise.all(held);

    expect(events).toEqual(['hop', 'aborted', 'delivered']);
  });

  it('resolves for a refused call whose callback throws', async () => {
    const held: Promise<void>[] = [];
    const { fn } = transport();
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      onDecision: () => {
        throw new Error('audit log is full');
      },
      waitUntil: (delivered) => held.push(delivered),
    });

    await failureOf(guarded('https://other.example.net/'));

    expect(await Promise.all(held)).toEqual([undefined]);
  });

  it('sends nothing when it throws', async () => {
    const ended = new Error('the context has ended');
    const { fn, calls } = transport();
    const guarded = egressFetch(['api.example.com'], {
      fetch: fn,
      onDecision: () => {},
      waitUntil: () => {
        throw ended;
      },
    });

    expect(await failureOf(guarded(START))).toBe(ended);
    expect(calls).toHaveLength(0);
  });
});

describe('egressFetch option validation', () => {
  it.each<[string, unknown]>([
    ['denyIpLiterals', 'true'],
    ['deniedHosts', 'api.example.com'],
    ['deniedHosts', [7]],
    ['deniedHosts', ['https://api.example.com']],
    ['deniedHosts', ['**.']],
    ['deniedHosts', ['127.1']],
    ['deniedHosts', ['my_host.1']],
    ['deniedHosts', ['internal..example.com']],
    ['deniedHosts', ['**.example.com..']],
    ['allowedPorts', 443],
    ['allowedPorts', ['443']],
    ['allowedPorts', [0]],
    ['allowedPorts', [65536]],
    ['maxRequestBytes', -1],
    ['maxRequestBytes', Number.POSITIVE_INFINITY],
    ['maxResponseBytes', '100'],
    ['maxResponseBytes', Number.NaN],
    ['timeoutMs', 0],
    ['timeoutMs', 2 ** 31],
    ['onDecision', {}],
    ['strictInit', true],
  ])('refuses %s: %j at construction', (name, value) => {
    const options = { [name]: value } as unknown as EgressFetchOptions;

    expect(() => egressFetch(['api.example.com'], options)).toThrow(TypeError);
  });

  it.each<[string, unknown]>([
    ['a waitUntil that is not a function', { onDecision() {}, waitUntil: {} }],
    ['waitUntil without onDecision', { waitUntil() {} }],
  ])('refuses %s at construction', (_label, options) => {
    expect(() =>
      egressFetch(['api.example.com'], options as EgressFetchOptions),
    ).toThrow(TypeError);
  });
});
