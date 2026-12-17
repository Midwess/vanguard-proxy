// End to end against the real gateway and admin: register with the TypeScript SDK, let
// Vanguard forward over hello-verified connections to a TypeScript server, run a
// middleware chain whose provider is that server, refuse direct connections, and reach
// the gateway through the proxy directory. On Node.js the app uses the node:http adapter;
// on Bun and Deno it uses their fetch-style adapters.

import assert from 'node:assert/strict';
import type http from 'node:http';
import { test } from 'node:test';
import { AdminClient, namedMiddleware, type Registration } from '../../src/admin.js';
import { ProxyDirectory } from '../../src/directory.js';
import type { VanguardRequestInfo } from '../../src/facts.js';
import { GatewayFetch } from '../../src/gateway.js';
import { HelloVerifier } from '../../src/hello.js';
import { silentLogger } from '../../src/log.js';
import {
  approve,
  middlewareCallback as fetchCallback,
  type MiddlewareHandler,
} from '../../src/middleware.js';
import { rawExchange, refusalText, runtime, text } from '../support.js';
import {
  advertiseAddress,
  eventually,
  freePort,
  type Gateway,
  skipReason,
  startGateway,
} from './gateway.js';

const skip = skipReason;
const REPLICA_ID = `ts-${runtime}-${Date.now().toString(36)}`;

interface App {
  readonly refused: number;
  close(): Promise<void>;
}

/** What the app's handler saw for one request. */
function describeRequest(
  path: string,
  info: VanguardRequestInfo | undefined,
  header: (name: string) => string | undefined,
) {
  return {
    path,
    service: info?.hello.service,
    version: info?.hello.version,
    replica: info?.hello.replicaId,
    gateway: info?.hello.gateway.address,
    facts: info?.facts,
    userId: header('x-user-id') ?? null,
    authorization: header('authorization') ?? null,
  };
}

let handled = 0;

const auth: MiddlewareHandler = (request) => {
  if (request.headers.get('authorization') !== 'Bearer good') {
    return new Response('{"message":"denied"}', {
      status: 401,
      headers: { 'content-type': 'application/json', 'www-authenticate': 'Bearer' },
    });
  }
  request.headers.set('x-user-id', 'u-42');
  request.headers.delete('authorization');
  return approve({ 'x-auth': 'checked' });
};

async function startApp(verifier: HelloVerifier, port: number): Promise<App> {
  const callbackPath = '/_vanguard/middleware/ts-auth';
  // VANGUARD_E2E_ADAPTER=node runs the node:http adapter on Bun too (through its relay).
  if (runtime === 'node' || process.env.VANGUARD_E2E_ADAPTER === 'node') {
    const { serve, middlewareCallback } = await import('../../src/node/index.js');
    const callback = middlewareCallback(verifier, auth);
    const handler: http.RequestListener = (request, response) => {
      if (request.url === callbackPath) {
        callback(request, response);
        return;
      }
      handled += 1;
      response.setHeader('content-type', 'application/json');
      response.end(
        JSON.stringify(
          describeRequest(request.url ?? '', request.vanguard, (name) => {
            const value = request.headers[name];
            return Array.isArray(value) ? value[0] : value;
          }),
        ),
      );
    };
    return serve(verifier, handler, { port, host: '127.0.0.1', shutdownGraceMs: 500 });
  }
  const callback = fetchCallback(verifier, auth);
  const handler = (request: Request, info: VanguardRequestInfo) => {
    const url = new URL(request.url);
    if (url.pathname === callbackPath) {
      return callback(request);
    }
    handled += 1;
    return Response.json(
      describeRequest(
        `${url.pathname}${url.search}`,
        info,
        (name) => request.headers.get(name) ?? undefined,
      ),
    );
  };
  if (runtime === 'deno') {
    const { serve } = await import('../../src/deno/index.js');
    return serve(verifier, handler, { port, hostname: '127.0.0.1' });
  }
  const { serve } = await import('../../src/bun/index.js');
  return serve(verifier, handler, { port, hostname: '127.0.0.1' });
}

interface World {
  gateway: Gateway;
  admin: AdminClient;
  orders: Registration;
  provider: Registration;
  appPort: number;
  app: App;
}

let world: Promise<World> | undefined;

/** Starts the gateway, registers both services, and serves the app; once. */
function setup(): Promise<World> {
  world ??= (async () => {
    const gateway = await startGateway();
    const admin = new AdminClient(gateway.adminUrl, REPLICA_ID, { logger: silentLogger });
    const appPort = await freePort();
    const replica = {
      url: `http://127.0.0.1:${appPort}`,
      detect_ip: false as const,
    };
    const provider = await admin.register(
      'ts-auth',
      '1.0.0',
      {
        provided_middleware: [
          namedMiddleware('ts-auth', [{ name: 'auth', priority: 0 }], {
            forward_headers: ['authorization'],
          }),
        ],
      },
      { ...replica, groups: ['auth'] },
    );
    const orders = await admin.register(
      'ts-orders',
      '1.0.0',
      {
        middleware: ['ts-auth'],
        routes: [
          {
            name: 'orders',
            path_prefix: '/ts-orders',
            replica_groups: [{ name: 'default', priority: 0 }],
          },
          {
            name: 'open',
            path_prefix: '/ts-open',
            replica_groups: [{ name: 'default', priority: 0 }],
            middleware: [],
          },
        ],
      },
      { ...replica, groups: ['default'] },
    );
    const verifier = new HelloVerifier(admin, orders, { logger: silentLogger }).withRegistration(
      provider,
    );
    const app = await startApp(verifier, appPort);
    return { gateway, admin, orders, provider, appPort, app };
  })();
  return world;
}

test('registration returns current statuses and the gateway signing keys', { skip }, async () => {
  const { admin, orders, provider } = await setup();
  assert.equal(orders.status, 'current');
  assert.equal(provider.status, 'current');
  assert.equal(orders.current_version, '1.0.0');
  assert.ok(orders.signing_keys.length >= 1);
  assert.deepEqual(await admin.signingKeys(), orders.signing_keys);
  const registrations = await admin.registrations();
  assert.deepEqual(registrations?.map((entry) => entry.service).sort(), ['ts-auth', 'ts-orders']);
});

test('Vanguard forwards over a hello-verified connection and the handler sees the facts', {
  skip,
}, async () => {
  const { gateway } = await setup();
  const response = await eventually(async () => {
    const answer = await fetch(`${gateway.proxyUrl}/ts-open/items?x=1`, {
      headers: { 'vanguard-route': 'forged', 'vanguard-client-ip': '6.6.6.6' },
    });
    return answer.status === 200 ? answer : undefined;
  });
  const seen = (await response.json()) as ReturnType<typeof describeRequest>;
  assert.equal(seen.path, '/ts-open/items?x=1');
  assert.equal(seen.service, 'ts-orders');
  assert.equal(seen.version, '1.0.0');
  assert.equal(seen.replica, REPLICA_ID);
  assert.equal(seen.gateway, '127.0.0.1');
  assert.equal(seen.facts?.route, 'open', 'a client-sent vanguard-route is replaced');
  assert.equal(seen.facts?.listener, 'proxy');
  assert.equal(seen.facts?.clientIp, '127.0.0.1', 'a client-sent vanguard-client-ip is replaced');
  assert.match(seen.facts?.requestId ?? '', /^[0-9a-f]{32}$/);
  // More requests, over pooled or new connections, are all served.
  for (let index = 0; index < 10; index += 1) {
    const again = await fetch(`${gateway.proxyUrl}/ts-open/items/${index}`);
    assert.equal(again.status, 200);
    assert.equal(((await again.json()) as { path: string }).path, `/ts-open/items/${index}`);
  }
});

test('a direct connection without a hello is refused before HTTP', { skip }, async () => {
  const { app, appPort } = await setup();
  const before = app.refused;
  const exchange = await rawExchange(appPort, () =>
    text('GET /ts-open/items HTTP/1.1\r\nhost: x\r\n\r\n'),
  );
  assert.deepEqual(exchange, { received: refusalText(2), closed: true });
  await assert.rejects(fetch(`http://127.0.0.1:${appPort}/ts-open/items`));
  // Some fetch implementations (Deno's) retry once on a connection closed before a response.
  assert.ok(app.refused >= before + 2, `${app.refused} refusals`);
});

test('a middleware chain runs the TypeScript provider: approve edits, respond short-circuits', {
  skip,
}, async () => {
  const { gateway } = await setup();
  const approved = await eventually(async () => {
    const answer = await fetch(`${gateway.proxyUrl}/ts-orders/7`, {
      headers: { authorization: 'Bearer good' },
    });
    return answer.status === 200 ? answer : undefined;
  });
  assert.equal(approved.headers.get('x-auth'), 'checked');
  const seen = (await approved.json()) as ReturnType<typeof describeRequest>;
  assert.equal(seen.userId, 'u-42');
  assert.equal(seen.authorization, null, 'the provider removed it');
  assert.equal(seen.facts?.route, 'orders');

  const before = handled;
  const denied = await fetch(`${gateway.proxyUrl}/ts-orders/7`, {
    headers: { authorization: 'Bearer bad' },
  });
  assert.equal(denied.status, 401);
  assert.equal(denied.headers.get('www-authenticate'), 'Bearer');
  assert.deepEqual(await denied.json(), { message: 'denied' });
  assert.equal(handled, before, 'the upstream was not contacted');
});

test('the proxy directory finds the gateway and GatewayFetch sends through it', {
  skip: skip || (advertiseAddress === undefined && 'this host has no non-loopback IPv4 address'),
}, async () => {
  const { gateway } = await setup();
  const directory = new ProxyDirectory(gateway.adminUrl, {
    region: 'local',
    refreshIntervalMs: 200,
  });
  const target = await eventually(async () => {
    const tier = await directory.bestTier();
    return tier.find(
      (candidate) => candidate.authority === `${advertiseAddress}:${gateway.proxyPort}`,
    );
  });
  assert.equal(target.region, 'local');
  const response = await new GatewayFetch(directory).fetch('/ts-open/via-directory');
  assert.equal(response.status, 200);
  assert.equal(((await response.json()) as { path: string }).path, '/ts-open/via-directory');
});

const nodeAdapter = runtime === 'node' || process.env.VANGUARD_E2E_ADAPTER === 'node';

/**
 * Serves `GET` with the replica's name and, on the node:http adapter, fails every `POST`
 * after reading it: the socket is destroyed without an answer, like a handler that crashed
 * after acting on the request.
 */
async function startEcho(
  verifier: HelloVerifier,
  port: number,
  name: string,
  posts: { count: number },
): Promise<App> {
  if (nodeAdapter) {
    const { serve } = await import('../../src/node/index.js');
    return serve(
      verifier,
      (request, response) => {
        if (request.method === 'POST') {
          request.resume();
          request.on('end', () => {
            posts.count += 1;
            response.socket?.destroy();
          });
          return;
        }
        response.setHeader('content-type', 'application/json');
        response.end(JSON.stringify({ replica: name }));
      },
      { port, host: '127.0.0.1', shutdownGraceMs: 500 },
    );
  }
  const handler = () => Response.json({ replica: name });
  if (runtime === 'deno') {
    const { serve } = await import('../../src/deno/index.js');
    return serve(verifier, handler, { port, hostname: '127.0.0.1' });
  }
  const { serve } = await import('../../src/bun/index.js');
  return serve(verifier, handler, { port, hostname: '127.0.0.1' });
}

test('a refused hello is retried on another replica; a handler that fails is not replayed', {
  skip,
}, async () => {
  const { gateway } = await setup();
  const register = async (replicaId: string, port: number) => {
    const admin = new AdminClient(gateway.adminUrl, replicaId, { logger: silentLogger });
    const registration = await admin.register(
      'ts-refuse',
      '1.0.0',
      {
        routes: [
          {
            name: 'refuse',
            path_prefix: '/ts-refuse',
            replica_groups: [{ name: 'default', priority: 0 }],
          },
        ],
      },
      { url: `http://127.0.0.1:${port}`, detect_ip: false as const, groups: ['default'] },
    );
    return { admin, registration };
  };
  const servingPort = await freePort();
  const refusingPort = await freePort();
  const serving = await register(`${REPLICA_ID}-serving`, servingPort);
  const refusing = await register(`${REPLICA_ID}-refusing`, refusingPort);
  const posts = { count: 0 };
  const servingVerifier = new HelloVerifier(serving.admin, serving.registration, {
    logger: silentLogger,
  });
  // The refusing replica checks hellos as the serving one: every hello names another
  // replica, so it refuses each with reason wrong_replica.
  const apps = [
    await startEcho(servingVerifier, servingPort, 'serving', posts),
    await startEcho(servingVerifier, refusingPort, 'refusing', posts),
  ];
  try {
    await eventually(async () => {
      const answer = await fetch(`${gateway.proxyUrl}/ts-refuse/ready`);
      await answer.body?.cancel();
      return answer.status === 200 ? true : undefined;
    });
    for (let index = 0; index < 6; index += 1) {
      const answer = await fetch(`${gateway.proxyUrl}/ts-refuse/items/${index}`);
      assert.equal(answer.status, 200, `request ${index}`);
      assert.deepEqual(await answer.json(), { replica: 'serving' });
    }
    assert.ok(apps[1] && apps[1].refused >= 1, 'the refusing replica refused a hello');
    assert.match(gateway.logs(), /hello_refused/);
    assert.match(gateway.logs(), /wrong_replica/);
    if (nodeAdapter) {
      const charged = await fetch(`${gateway.proxyUrl}/ts-refuse/charge`, {
        method: 'POST',
        body: '{"amount":100}',
      });
      await charged.body?.cancel();
      assert.equal(charged.status, 502);
      assert.equal(posts.count, 1, 'the POST was replayed');
    }
  } finally {
    for (const app of apps) {
      await app.close();
    }
    await refusing.admin.deregister().catch(() => {});
    await serving.admin.deleteService('ts-refuse').catch(() => {});
  }
});

test('deregister removes the instance from every service', { skip }, async () => {
  const { gateway, admin, app } = await setup();
  try {
    assert.equal(await admin.deregister(), true);
    assert.equal(await admin.registrations(), null);
    assert.equal(await admin.deregister(), false);
    await eventually(async () => {
      const answer = await fetch(`${gateway.proxyUrl}/ts-open/gone`);
      await answer.body?.cancel();
      return answer.status !== 200 ? answer.status : undefined;
    });
  } finally {
    await app.close();
    await admin.deleteService('ts-orders').catch(() => {});
    await admin.deleteService('ts-auth').catch(() => {});
    await gateway.stop();
  }
});
