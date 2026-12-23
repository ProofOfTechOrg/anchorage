// SPDX-License-Identifier: Apache-2.0
import { SELF } from 'cloudflare:test';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  EgressDeniedError,
  type EgressRequestInit,
  egressFetch,
} from '../src/connector-sdk/egress-fetch.js';

const guarded = egressFetch(['api.example.com'], {
  // SELF uses Workers RequestInit types; the guard forwards their runtime values.
  fetch: (url: string, init?: EgressRequestInit) =>
    SELF.fetch(url, init as RequestInit),
});

describe('guarded fetch error mode inside workerd', () => {
  it('rejects a redirect with the fetch error contract', async () => {
    const error = await guarded('https://api.example.com/redirect', {
      redirect: 'error',
    }).catch((failure: unknown) => failure);

    expect(error).toBeInstanceOf(TypeError);
    expect(error).toMatchObject({
      message: 'fetch failed',
      cause: new Error('unexpected redirect'),
    });
  });

  it('returns a non-redirect response', async () => {
    const response = await guarded('https://api.example.com/start', {
      redirect: 'error',
    });

    expect(response.status).toBe(200);
  });
});

describe('guarded fetch redirects inside workerd', () => {
  it('removes built-in and declared credentials from a same-origin hop', async () => {
    const observedHeaders: Headers[] = [];
    const credentialGuard = egressFetch(['api.example.com'], {
      credentialHeaders: ['X-API-Key'],
      fetch: async (url: string, init?: EgressRequestInit) => {
        observedHeaders.push(new Headers(init?.headers as HeadersInit));
        return url === 'https://api.example.com/start'
          ? new Response(null, { status: 302, headers: { location: '/final' } })
          : new Response(null, { status: 200 });
      },
    });

    const response = await credentialGuard('https://api.example.com/start', {
      headers: { authorization: 'Bearer dummy', 'x-api-key': 'dummy-key' },
    });

    expect(response.status).toBe(200);
    expect(
      observedHeaders.map((headers) => headers.get('authorization')),
    ).toEqual(['Bearer dummy', null]);
    expect(observedHeaders.map((headers) => headers.get('x-api-key'))).toEqual([
      'dummy-key',
      null,
    ]);
  });

  it.each([
    ['http://api.example.com:443/final', 'EGRESS_REDIRECT_SCHEME_DOWNGRADE'],
    ['https://api.example.com:8443/final', 'EGRESS_REDIRECT_PORT_CHANGED'],
  ])('refuses the hop to %s before invoking the transport', async (location, code) => {
    const fetch = vi.fn(
      async () => new Response(null, { status: 302, headers: { location } }),
    );
    const redirectGuard = egressFetch(['api.example.com'], { fetch });

    const error = await redirectGuard('https://api.example.com/start').catch(
      (failure: unknown) => failure,
    );

    expect(error).toBeInstanceOf(EgressDeniedError);
    expect(error).toMatchObject({
      code,
      details: { host: 'api.example.com', hop: 1 },
    });
    expect(fetch).toHaveBeenCalledExactlyOnceWith(
      'https://api.example.com/start',
      { redirect: 'manual' },
    );
  });
});

function failureOf(call: Promise<unknown>): Promise<unknown> {
  return call.then(
    () => {
      throw new Error('expected the call to be refused');
    },
    (error: unknown) => error,
  );
}

// A source that stalls after its chunks, or closes when `atEnd` says so.
function byteSource(sizes: readonly number[], atEnd: 'close' | 'stall') {
  const cancel = vi.fn(() => {});
  const queue = [...sizes];
  const stream = new ReadableStream<Uint8Array>(
    {
      pull(controller) {
        const size = queue.shift();
        if (size !== undefined) controller.enqueue(new Uint8Array(size));
        else if (atEnd === 'close') controller.close();
        else return new Promise<void>(() => {});
      },
      cancel,
    },
    { highWaterMark: 0 },
  );
  return { stream, cancel };
}

describe('guarded fetch IP literals inside workerd', () => {
  const ipForms: [string, string][] = [
    ['127.0.0.1', '127.0.0.1'],
    ['2130706433', '127.0.0.1'],
    ['0x7f000001', '127.0.0.1'],
    ['0177.0.0.1', '127.0.0.1'],
    ['127.1', '127.0.0.1'],
    ['[::1]', '[::1]'],
    ['[::ffff:127.0.0.1]', '[::ffff:7f00:1]'],
  ];

  it.each(
    ipForms,
  )('refuses %s on the first request and on a hop', async (form, host) => {
    const fetch = vi.fn(
      async () =>
        new Response(null, {
          status: 302,
          headers: { location: `https://${form}/` },
        }),
    );
    const ipGuard = egressFetch(['api.example.com'], {
      fetch,
      denyIpLiterals: true,
    });

    expect(await failureOf(ipGuard(`https://${form}/`))).toMatchObject({
      code: 'EGRESS_IP_LITERAL_DENIED',
      details: { host, hop: 0 },
    });
    expect(fetch).not.toHaveBeenCalled();
    expect(
      await failureOf(ipGuard('https://api.example.com/start')),
    ).toMatchObject({
      code: 'EGRESS_IP_LITERAL_DENIED',
      details: { host, hop: 1 },
    });
    expect(fetch).toHaveBeenCalledTimes(1);
  });
});

describe('guarded fetch bounds inside workerd', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  const receivedBytes = async (_url: string, init?: EgressRequestInit) => {
    const body = await new Response(init?.body as ReadableStream).arrayBuffer();
    return new Response(String(body.byteLength));
  };

  it.each<[string, Record<string, string>]>([
    ['a declared length', { 'content-length': '6' }],
    ['no declared length', {}],
  ])('delivers a request stream with %s through a service', async (_label, headers) => {
    const boundedGuard = egressFetch(['api.example.com'], {
      fetch: (url: string, init?: EgressRequestInit) =>
        SELF.fetch(url, init as RequestInit),
      maxRequestBytes: 6,
      maxResponseBytes: 6,
    });

    const response = await boundedGuard('https://api.example.com/echo', {
      method: 'POST',
      headers,
      body: byteSource([3, 3], 'close').stream,
    });

    expect((await response.arrayBuffer()).byteLength).toBe(6);
  });

  // Only a stream that carries its length to the transport can miss it.
  it('fails a request stream shorter than its declared length', async () => {
    const boundedGuard = egressFetch(['api.example.com'], {
      fetch: receivedBytes,
      maxRequestBytes: 10,
    });

    const failure = await failureOf(
      boundedGuard('https://api.example.com/start', {
        method: 'POST',
        headers: { 'content-length': '6' },
        body: byteSource([3], 'close').stream,
      }),
    );

    expect(failure).toBeInstanceOf(TypeError);
  });

  it.each<[string, Record<string, string>]>([
    ['a declared length below its size', { 'content-length': '4' }],
    ['no declared length', {}],
  ])('stops a request stream with %s at the cap', async (_label, headers) => {
    const source = byteSource([3, 3], 'stall');
    const boundedGuard = egressFetch(['api.example.com'], {
      fetch: receivedBytes,
      maxRequestBytes: 4,
    });

    const failure = await failureOf(
      boundedGuard('https://api.example.com/start', {
        method: 'POST',
        headers,
        body: source.stream,
      }),
    );

    expect(failure).toMatchObject({ code: 'EGRESS_REQUEST_BODY_TOO_LARGE' });
    expect(source.cancel).toHaveBeenCalledTimes(1);
  });

  it('errors the response read at the cap and cancels the upstream', async () => {
    const source = byteSource([3, 3], 'stall');
    const boundedGuard = egressFetch(['api.example.com'], {
      fetch: async () => new Response(source.stream),
      maxResponseBytes: 4,
    });

    const response = await boundedGuard('https://api.example.com/start');

    expect(await failureOf(response.arrayBuffer())).toMatchObject({
      code: 'EGRESS_RESPONSE_BODY_TOO_LARGE',
    });
    expect(source.cancel).toHaveBeenCalledTimes(1);
  });

  it('errors a stalled response read at the time bound', async () => {
    vi.useFakeTimers();
    const source = byteSource([3], 'stall');
    const boundedGuard = egressFetch(['api.example.com'], {
      fetch: async () => new Response(source.stream),
      timeoutMs: 1000,
    });
    const response = await boundedGuard('https://api.example.com/start');
    const read = failureOf(response.arrayBuffer());

    await vi.advanceTimersByTimeAsync(1000);

    expect(await read).toMatchObject({ code: 'EGRESS_TIMEOUT' });
    expect(source.cancel).toHaveBeenCalledTimes(1);
  });

  it('refuses a WebSocket the transport returns', async () => {
    const boundedGuard = egressFetch(['api.example.com'], {
      fetch: async () =>
        new Response(null, { status: 101, webSocket: new WebSocketPair()[0] }),
      maxResponseBytes: 4,
    });

    expect(
      await failureOf(boundedGuard('https://api.example.com/start')),
    ).toMatchObject({ code: 'EGRESS_INPUT_INVALID' });
  });
});
