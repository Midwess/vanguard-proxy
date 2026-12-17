// The node:net listener and node:http/http2 serving, over real sockets: verified
// connections are served (on Node by handing the socket to node:http, on Bun through the
// loopback relay), and every other connection is closed before HTTP.

import assert from 'node:assert/strict';
import http from 'node:http';
import http2 from 'node:http2';
import net from 'node:net';
import { after, before, describe, test } from 'node:test';
import { silentLogger } from '../src/log.js';
import { approve } from '../src/middleware.js';
import {
  helloGuard,
  middlewareCallback,
  requireHello,
  serve,
  serveH2c,
  VanguardListener,
  type VanguardServer,
} from '../src/node/index.js';
import {
  concat,
  ordersVerifier,
  rawExchange,
  refusalText,
  runtime,
  sleep,
  TestSigner,
  text,
  unixNow,
} from './support.js';

const skip = runtime === 'deno' ? 'the node adapter serves Node.js and Bun' : false;

const verifier = () =>
  ordersVerifier({ now: unixNow, timeoutMs: 300, provided: ['auth'], logger: silentLogger });

/** Echoes what the handler saw. */
const echo: http.RequestListener = (request, response) => {
  const info = request.vanguard;
  response.setHeader('content-type', 'application/json');
  response.end(
    JSON.stringify({
      path: request.url,
      service: info?.hello.service,
      version: info?.hello.version,
      replica: info?.hello.replicaId,
      facts: info?.facts,
    }),
  );
};

async function helloFor(
  signer: TestSigner,
  client: { address: string; port: number },
  server: { address: string; port: number },
  fields: Parameters<TestSigner['hello']>[0] = {},
): Promise<Uint8Array> {
  return signer.hello({
    source: client.address,
    sourcePort: client.port,
    destination: server.address,
    destinationPort: server.port,
    signedAt: unixNow(),
    ...fields,
  });
}

const GET = (path: string, extra = '') =>
  text(
    `GET ${path} HTTP/1.1\r\nhost: orders\r\nvanguard-client-ip: 203.0.113.7\r\nvanguard-request-id: 7f3a9c0e5b2d4f81000000000000002a\r\nvanguard-route: orders\r\nvanguard-listener: proxy\r\n${extra}\r\n`,
  );

function bodies(received: string): unknown[] {
  return [...received.matchAll(/\r\n\r\n(\{[^\r]*?\})(?=HTTP|$)/g)].map((match) =>
    JSON.parse(match[1] ?? 'null'),
  );
}

describe('serve (HTTP/1.1)', { skip }, () => {
  let signer: TestSigner;
  let server: VanguardServer;

  before(async () => {
    signer = await TestSigner.rfc8032();
    server = await serve(verifier(), echo, { port: 0, host: '127.0.0.1', shutdownGraceMs: 200 });
  });

  after(async () => {
    await server.close();
  });

  test('a verified connection is served, with the hello and the gateway facts', async () => {
    const { received } = await rawExchange(
      server.address.port,
      async (client, local) => concat(await helloFor(signer, client, local), GET('/orders/7')),
      { until: (received) => received.includes('}') },
    );
    assert.match(received, /^HTTP\/1\.1 200 OK/);
    assert.deepEqual(bodies(received), [
      {
        path: '/orders/7',
        service: 'orders',
        version: '1.8.0',
        replica: 'orders-7f9c',
        facts: {
          clientIp: '203.0.113.7',
          requestId: '7f3a9c0e5b2d4f81000000000000002a',
          route: 'orders',
          listener: 'proxy',
        },
      },
    ]);
  });

  test('later requests on the same connection are served too (keep-alive)', async () => {
    const socket = net.connect({ port: server.address.port, host: '127.0.0.1' });
    await new Promise((resolve) => socket.once('connect', resolve));
    let received = '';
    socket.on('data', (chunk) => {
      received += chunk.toString();
    });
    socket.write(
      concat(
        await helloFor(
          signer,
          { address: socket.localAddress ?? '', port: socket.localPort ?? 0 },
          { address: socket.remoteAddress ?? '', port: socket.remotePort ?? 0 },
        ),
        GET('/first'),
      ),
    );
    for (let tries = 0; !received.includes('/first') && tries < 100; tries += 1) {
      await sleep(10);
    }
    // A request in a separate write, after the first answer.
    socket.write(GET('/second', 'connection: close\r\n'));
    await new Promise((resolve) => socket.once('close', resolve));
    assert.deepEqual(
      bodies(received).map((body) => (body as { path: string }).path),
      ['/first', '/second'],
    );
  });

  // Each case with the reason code its refusal carries.
  const refusals: Array<
    [string, number, (signer: TestSigner) => Parameters<typeof rawExchange>[1]]
  > = [
    ['no preamble (plain HTTP)', 2, () => () => GET('/')],
    ['garbage', 2, () => () => text('\r\n\r\n\0\r\nQUIX garbage garbage')],
    [
      'a bad signature',
      7,
      (signer) => async (client, local) => {
        const hello = await helloFor(signer, client, local);
        hello[hello.length - 1] = (hello[hello.length - 1] ?? 0) ^ 1;
        return concat(hello, GET('/'));
      },
    ],
    [
      'another replica',
      10,
      (signer) => async (client, local) =>
        concat(await helloFor(signer, client, local, { replica: 'orders-0000' }), GET('/')),
    ],
    [
      'another version',
      9,
      (signer) => async (client, local) =>
        concat(await helloFor(signer, client, local, { service: 'orders@1.9.0' }), GET('/')),
    ],
    [
      'another source',
      11,
      (signer) => async (client, local) =>
        concat(await helloFor(signer, client, local, { sourcePort: client.port + 1 }), GET('/')),
    ],
    [
      'another destination',
      12,
      (signer) => async (client, local) =>
        concat(
          await helloFor(signer, client, local, { destinationPort: local.port + 1 }),
          GET('/'),
        ),
    ],
    [
      'a stale signing time',
      8,
      (signer) => async (client, local) =>
        concat(await helloFor(signer, client, local, { signedAt: unixNow() - 31 }), GET('/')),
    ],
    [
      'an unknown key generation',
      6,
      () => async (client, local) =>
        concat(await helloFor(await TestSigner.rfc8032(9), client, local), GET('/')),
    ],
    [
      'an oversized hello',
      3,
      (signer) => async (client, local) => {
        const hello = await helloFor(signer, client, local);
        hello[14] = 0x07;
        hello[15] = 0xff;
        return hello;
      },
    ],
    [
      'a slow hello',
      1,
      (signer) => async (client, local) => (await helloFor(signer, client, local)).slice(0, 20),
    ],
  ];

  for (const [name, code, first] of refusals) {
    test(`a connection with ${name} is refused without an answer`, async () => {
      const before = server.refused;
      const { received, closed } = await rawExchange(server.address.port, first(signer), {
        waitMs: 1_500,
      });
      assert.equal(received, refusalText(code), 'the refusal and nothing else');
      assert.equal(closed, true);
      assert.equal(server.refused, before + 1);
    });
  }
});

describe('listener limits', { skip }, () => {
  test('connections beyond the pending-hello limit are closed at once', async () => {
    const listener = new VanguardListener(verifier(), (socket) => socket.destroy(), {
      maxPendingHellos: 1,
    });
    const { port } = await listener.listen(0, '127.0.0.1');
    const first = rawExchange(port, () => new Uint8Array(0), { waitMs: 1_000 });
    await sleep(50);
    const second = await rawExchange(port, () => new Uint8Array(0), { waitMs: 1_000 });
    assert.equal(second.closed, true);
    assert.equal((await first).closed, true, 'the first one times out');
    assert.equal(listener.refused, 2);
    await listener.close();
  });
});

describe('requireHello', () => {
  test('a handler on a plain server answers 403 (fails closed)', async () => {
    let ran = false;
    const plain = http.createServer(
      requireHello(() => {
        ran = true;
      }),
    );
    await new Promise<void>((resolve) => plain.listen(0, '127.0.0.1', resolve));
    const address = plain.address() as net.AddressInfo;
    const response = await fetch(`http://127.0.0.1:${address.port}/`);
    assert.equal(response.status, 403);
    assert.equal(await response.text(), '');
    assert.equal(ran, false);
    const guard = http.createServer((request, response) =>
      helloGuard()(request, response, () => {
        ran = true;
      }),
    );
    await new Promise<void>((resolve) => guard.listen(0, '127.0.0.1', resolve));
    const guarded = await fetch(`http://127.0.0.1:${(guard.address() as net.AddressInfo).port}/`);
    assert.equal(guarded.status, 403);
    assert.equal(ran, false);
    plain.close();
    guard.close();
  });
});

describe('serveH2c (HTTP/2 without TLS)', { skip }, () => {
  test('a verified h2c connection is served, with the hello', async () => {
    const signer = await TestSigner.rfc8032();
    const server = await serveH2c(
      verifier(),
      (request, response) => {
        response.setHeader('content-type', 'application/json');
        response.end(
          JSON.stringify({
            path: request.url,
            service: request.vanguard?.hello.service,
            route: request.vanguard?.facts.route,
          }),
        );
      },
      { port: 0, host: '127.0.0.1', shutdownGraceMs: 200 },
    );
    const socket = net.connect({ port: server.address.port, host: '127.0.0.1' });
    await new Promise((resolve) => socket.once('connect', resolve));
    const hello = await helloFor(
      signer,
      { address: socket.localAddress ?? '', port: socket.localPort ?? 0 },
      { address: socket.remoteAddress ?? '', port: socket.remotePort ?? 0 },
    );
    // Exercise Node's handoff with the first HTTP/2 frames in the hello read.
    if (runtime === 'node') socket.cork();
    socket.write(hello);
    const session = http2.connect(`http://127.0.0.1:${server.address.port}`, {
      createConnection: () => socket,
    });
    const ask = (path: string) =>
      new Promise<string>((resolve, reject) => {
        const stream = session.request({ ':path': path, 'vanguard-route': 'orders' });
        let body = '';
        stream.setEncoding('utf8');
        stream.on('data', (chunk) => {
          body += chunk;
        });
        stream.on('end', () => resolve(body));
        stream.on('error', reject);
      });
    try {
      const first = ask('/a');
      if (runtime === 'node') socket.uncork();
      assert.deepEqual(JSON.parse(await first), {
        path: '/a',
        service: 'orders',
        route: 'orders',
      });
      assert.equal(JSON.parse(await ask('/b')).path, '/b');
    } finally {
      session.destroy();
      socket.destroy();
      await server.close();
    }
  });
});

describe('middlewareCallback (node:http)', { skip }, () => {
  let signer: TestSigner;
  let server: VanguardServer;

  before(async () => {
    signer = await TestSigner.rfc8032();
    const auth = middlewareCallback(verifier(), (request) => {
      if (request.headers.get('authorization') !== 'Bearer good') {
        return new Response('{"message":"no"}', {
          status: 401,
          headers: { 'content-type': 'application/json', 'www-authenticate': 'Bearer' },
        });
      }
      request.headers.set('x-user-id', 'u-42');
      request.headers.delete('authorization');
      return approve({ 'x-auth': 'checked' });
    });
    server = await serve(
      verifier(),
      (request, response) => {
        if (request.url === '/_vanguard/middleware/auth') {
          auth(request, response);
        } else {
          response.statusCode = 404;
          response.end();
        }
      },
      { port: 0, host: '127.0.0.1', shutdownGraceMs: 200 },
    );
  });

  after(async () => {
    await server.close();
  });

  const callback = (body: unknown) => {
    const json = JSON.stringify(body);
    return text(
      `POST /_vanguard/middleware/auth HTTP/1.1\r\nhost: orders\r\ncontent-type: application/json\r\ncontent-length: ${Buffer.byteLength(json)}\r\nconnection: close\r\n\r\n${json}`,
    );
  };
  const metadata = (middleware: string, authorization: string) => ({
    method: 'GET',
    authority: 'api.example.com',
    path: '/orders/7?x=1',
    headers: { authorization: [authorization] },
    client_ip: '203.0.113.7',
    service: 'orders',
    route: 'orders',
    request_id: '7f3a9c0e5b2d4f81000000000000002a',
    middleware,
  });
  const decision = async (body: unknown) => {
    const { received } = await rawExchange(server.address.port, async (client, local) =>
      concat(await helloFor(signer, client, local), callback(body)),
    );
    const [head = '', payload = ''] = received.split('\r\n\r\n');
    return { status: Number(head.split(' ')[1]), payload };
  };

  test('an approval carries the header edits and the response headers', async () => {
    const { status, payload } = await decision(metadata('auth', 'Bearer good'));
    assert.equal(status, 200);
    assert.deepEqual(JSON.parse(payload), {
      decision: 'approve',
      request_headers: { set: { 'x-user-id': ['u-42'] }, remove: ['authorization'] },
      response_headers: { 'x-auth': ['checked'] },
    });
  });

  test('a response short-circuits', async () => {
    const { status, payload } = await decision(metadata('auth', 'Bearer bad'));
    assert.equal(status, 200);
    assert.deepEqual(JSON.parse(payload), {
      decision: 'respond',
      status: 401,
      headers: { 'content-type': ['application/json'], 'www-authenticate': ['Bearer'] },
      body: '{"message":"no"}',
    });
  });

  test('a middleware this service version does not provide answers 401', async () => {
    const { status } = await decision(metadata('audit', 'Bearer good'));
    assert.equal(status, 401);
  });

  test('a callback on a plain server answers 401', async () => {
    const auth = middlewareCallback(verifier(), () => approve());
    const plain = http.createServer(auth);
    await new Promise<void>((resolve) => plain.listen(0, '127.0.0.1', resolve));
    const response = await fetch(
      `http://127.0.0.1:${(plain.address() as net.AddressInfo).port}/_vanguard/middleware/auth`,
      { method: 'POST', body: JSON.stringify(metadata('auth', 'Bearer good')) },
    );
    assert.equal(response.status, 401);
    plain.close();
  });
});
