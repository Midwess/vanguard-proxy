// The fetch-style adapters over real sockets: Deno (`Deno.listen` + `Deno.serveHttp`) and
// Bun (`node:net` + a loopback relay to `Bun.serve`). Each runs only on its runtime.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import type { VanguardRequestInfo } from '../src/facts.js';
import { helloOf } from '../src/facts.js';
import { silentLogger } from '../src/log.js';
import { approve, middlewareCallback } from '../src/middleware.js';
import {
  concat,
  ordersVerifier,
  rawExchange,
  refusalText,
  runtime,
  TestSigner,
  text,
  unixNow,
} from './support.js';

interface Served {
  address: { port: number };
  refused: number;
  close(): Promise<void>;
}

type Handler = (request: Request, info: VanguardRequestInfo) => Response | Promise<Response>;

async function start(handler: Handler): Promise<Served> {
  const verifier = ordersVerifier({
    now: unixNow,
    timeoutMs: 300,
    provided: ['auth'],
    logger: silentLogger,
  });
  if (runtime === 'deno') {
    const { serve } = await import('../src/deno/index.js');
    return serve(verifier, handler, { port: 0, hostname: '127.0.0.1' });
  }
  const { serve } = await import('../src/bun/index.js');
  return serve(verifier, handler, { port: 0, hostname: '127.0.0.1' });
}

const skip = runtime === 'node' ? 'the Deno and Bun adapters run on their runtimes' : false;

const GET = (path: string, extra = '') =>
  text(
    `GET ${path} HTTP/1.1\r\nhost: orders\r\nvanguard-client-ip: 203.0.113.7\r\nvanguard-request-id: 7f3a9c0e5b2d4f81000000000000002a\r\nvanguard-route: orders\r\nvanguard-listener: proxy\r\n${extra}\r\n`,
  );

describe(`serve on ${runtime}`, { skip }, () => {
  const auth = middlewareCallback(
    ordersVerifier({ now: unixNow, provided: ['auth'], logger: silentLogger }),
    (request) => {
      request.headers.set('x-user-id', 'u-42');
      return approve();
    },
  );
  // Deno's node:test has no before/after hooks: set up on first use, close in the last test.
  let started: Promise<{ signer: TestSigner; server: Served }> | undefined;
  const setup = () => {
    started ??= (async () => ({
      signer: await TestSigner.rfc8032(),
      server: await start((request, info) => {
        if (new URL(request.url).pathname === '/_vanguard/middleware/auth') {
          return auth(request);
        }
        return Response.json({
          path: new URL(request.url).pathname,
          service: info.hello.service,
          same: helloOf(request) === info.hello,
          facts: info.facts,
        });
      }),
    }))();
    return started;
  };
  let signer: TestSigner;
  let server: Served;
  const ready = async () => {
    ({ signer, server } = await setup());
  };

  const hello = (
    client: { address: string; port: number },
    local: { address: string; port: number },
    fields: Parameters<TestSigner['hello']>[0] = {},
  ) =>
    signer.hello({
      source: client.address,
      sourcePort: client.port,
      destination: local.address,
      destinationPort: local.port,
      signedAt: unixNow(),
      ...fields,
    });

  const servesVerifiedConnections = async () => {
    const { received } = await rawExchange(
      server.address.port,
      async (client, local) =>
        concat(await hello(client, local), GET('/one'), GET('/two', 'connection: close\r\n')),
      { waitMs: 3_000 },
    );
    const bodies = [...received.matchAll(/\r\n\r\n(\{.*?\})(?=HTTP|$)/gs)].map((match) =>
      JSON.parse(match[1] ?? 'null'),
    );
    assert.deepEqual(bodies, [
      {
        path: '/one',
        service: 'orders',
        same: true,
        facts: {
          clientIp: '203.0.113.7',
          requestId: '7f3a9c0e5b2d4f81000000000000002a',
          route: 'orders',
          listener: 'proxy',
        },
      },
      {
        path: '/two',
        service: 'orders',
        same: true,
        facts: {
          clientIp: '203.0.113.7',
          requestId: '7f3a9c0e5b2d4f81000000000000002a',
          route: 'orders',
          listener: 'proxy',
        },
      },
    ]);
  };

  const answersCallbacks = async () => {
    const body = JSON.stringify({
      method: 'GET',
      path: '/orders/7',
      headers: {},
      client_ip: '203.0.113.7',
      service: 'orders',
      route: 'orders',
      request_id: '7f3a9c0e5b2d4f81000000000000002a',
      middleware: 'auth',
    });
    const { received } = await rawExchange(server.address.port, async (client, local) =>
      concat(
        await hello(client, local),
        text(
          `POST /_vanguard/middleware/auth HTTP/1.1\r\nhost: orders\r\ncontent-length: ${body.length}\r\nconnection: close\r\n\r\n${body}`,
        ),
      ),
    );
    assert.match(received, /^HTTP\/1\.1 200/);
    assert.deepEqual(JSON.parse(received.split('\r\n\r\n')[1] ?? ''), {
      decision: 'approve',
      request_headers: { set: { 'x-user-id': ['u-42'] }, remove: [] },
      response_headers: {},
    });
  };

  // Each case with the reason code its refusal carries.
  const refusals: Array<[string, number, Parameters<typeof rawExchange>[1]]> = [
    ['no preamble', 2, () => GET('/')],
    [
      'a bad signature',
      7,
      async (client, local) => {
        const bytes = await hello(client, local);
        bytes[40] = (bytes[40] ?? 0) ^ 1;
        return concat(bytes, GET('/'));
      },
    ],
    [
      'another replica',
      10,
      async (client, local) => concat(await hello(client, local, { replica: 'x' }), GET('/')),
    ],
    [
      'another source',
      11,
      async (client, local) =>
        concat(await hello(client, local, { sourcePort: client.port + 1 }), GET('/')),
    ],
    ['a slow hello', 1, async (client, local) => (await hello(client, local)).slice(0, 20)],
    [
      'an oversized hello',
      3,
      async (client, local) => {
        const bytes = await hello(client, local);
        bytes[14] = 0x07;
        return bytes;
      },
    ],
  ];
  // Deno's node:test runs the tests of a suite concurrently: one test, in order.
  test('serves verified connections and closes every other one', async () => {
    await ready();
    await servesVerifiedConnections();
    await answersCallbacks();
    for (const [name, code, first] of refusals) {
      const before = server.refused;
      const { received, closed } = await rawExchange(server.address.port, first, {
        waitMs: 1_500,
      });
      assert.equal(received, refusalText(code), name);
      assert.equal(closed, true, name);
      assert.equal(server.refused, before + 1, name);
    }
    await server.close();
  });
});
