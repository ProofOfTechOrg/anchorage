// SPDX-License-Identifier: Apache-2.0
import { SELF } from 'cloudflare:test';
import { describe, expect, it, vi } from 'vitest';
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
