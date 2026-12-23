// SPDX-License-Identifier: Apache-2.0

export default {
  fetch(request: Request): Response {
    const { pathname } = new URL(request.url);
    if (pathname === '/redirect') {
      return new Response(null, {
        status: 302,
        headers: { Location: 'https://other.example/x' },
      });
    }
    if (pathname === '/echo') return new Response(request.body);
    return new Response('breakwater worker test fixture');
  },
} satisfies ExportedHandler<Cloudflare.Env>;
