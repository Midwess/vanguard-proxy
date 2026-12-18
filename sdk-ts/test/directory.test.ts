// The proxy directory and GatewayFetch: region tiers, refresh with ETag, ejection after a
// connect failure, and retries only for connections that were never made (over real
// sockets, so each runtime's connect error is recognised).

import assert from 'node:assert/strict';
import http from 'node:http';
import net from 'node:net';
import { describe, test } from 'node:test';
import { DiscoveryError, directoryOptionsFromEnv, ProxyDirectory } from '../src/directory.js';
import { GatewayFetch, isConnectFailure } from '../src/gateway.js';
import { silentLogger } from '../src/log.js';
import { sleep } from './support.js';

interface Instance {
  id: string;
  region: string;
  address: string;
  http_port: number;
  https_port: number | null;
}

function instance(id: string, region: string, port = 8000, address = '10.0.0.1'): Instance {
  return { id, region, address, http_port: port, https_port: null };
}

/** A fake `GET /proxy-instances` with an ETag, counting requests. */
function fakeAdmin(initial: Instance[]) {
  const state = { instances: initial, requests: 0, notModified: 0, failing: false };
  const fakeFetch: typeof globalThis.fetch = (async (
    _input: string | URL | Request,
    init: RequestInit = {},
  ) => {
    state.requests += 1;
    if (state.failing) {
      return new Response(null, { status: 500 });
    }
    const body = JSON.stringify({ data: state.instances });
    const tag = `"${body.length}-${[...body].reduce((sum, c) => sum + c.charCodeAt(0), 0)}"`;
    const headers = new Headers(init.headers);
    if (headers.get('if-none-match') === tag) {
      state.notModified += 1;
      return new Response(null, { status: 304, headers: { etag: tag } });
    }
    return new Response(body, { headers: { etag: tag, 'content-type': 'application/json' } });
  }) as typeof fetch;
  return { state, fetch: fakeFetch };
}

const fast = { refreshIntervalMs: 100, retrySpacingMs: 20, maxBackoffMs: 100, skipForMs: 5_000 };

describe('picks', () => {
  test("the caller's region first, then the configured order, then the rest", async () => {
    const admin = fakeAdmin([
      instance('a', 'us-west'),
      instance('b', 'eu-west'),
      instance('c', 'ap-south'),
    ]);
    const directory = new ProxyDirectory('http://admin:8001', {
      region: 'eu-west',
      regionOrder: ['ap-south'],
      fetch: admin.fetch,
    });
    for (let index = 0; index < 20; index += 1) {
      assert.equal((await directory.pick()).id, 'b');
    }
    assert.equal((await directory.pickExcept(['b'])).id, 'c');
    assert.equal((await directory.pickExcept(['b', 'c'])).id, 'a');
    assert.deepEqual(
      (await directory.bestTier()).map((target) => target.id),
      ['b'],
    );
    assert.equal(admin.state.requests, 1, 'the list is cached');
  });

  test('random within a tier', async () => {
    const admin = fakeAdmin([instance('a', 'r'), instance('b', 'r'), instance('c', 'r')]);
    const directory = new ProxyDirectory('http://admin:8001', { region: 'r', fetch: admin.fetch });
    const seen = new Set<string | undefined>();
    for (let index = 0; index < 200; index += 1) {
      seen.add((await directory.pick()).id);
    }
    assert.deepEqual([...seen].sort(), ['a', 'b', 'c']);
  });

  test('authorities put IPv6 in brackets', async () => {
    const admin = fakeAdmin([{ ...instance('a', 'r', 8000, 'fd00::1'), https_port: 8443 }]);
    const directory = new ProxyDirectory('http://admin:8001', { fetch: admin.fetch });
    const target = await directory.pick();
    assert.equal(target.authority, '[fd00::1]:8000');
    assert.equal(target.httpsAuthority, '[fd00::1]:8443');
  });

  test('the fallback is used when no instance is known, else no_instance', async () => {
    const empty = fakeAdmin([]);
    const events: unknown[] = [];
    const record = (_: string, fields?: Record<string, unknown>) => events.push(fields?.event);
    const withFallback = new ProxyDirectory('http://admin:8001', {
      fallback: 'vanguard.railway.internal:8000',
      refreshIntervalMs: 0,
      fetch: empty.fetch,
      logger: { ...silentLogger, info: record, warn: record },
    });
    assert.deepEqual(await withFallback.pick(), {
      id: undefined,
      region: undefined,
      authority: 'vanguard.railway.internal:8000',
      httpsAuthority: undefined,
    });
    assert.equal((await withFallback.bestTier())[0]?.authority, 'vanguard.railway.internal:8000');
    empty.state.instances = [instance('available', 'r')];
    assert.equal((await withFallback.pick()).id, 'available');
    assert.deepEqual(events, [
      'sdk.proxy_list_refreshed',
      'sdk.proxy_fallback',
      'sdk.proxy_list_refreshed',
      'sdk.proxy_fallback_recovered',
    ]);
    empty.state.instances = [];
    const without = new ProxyDirectory('http://admin:8001', {
      fetch: empty.fetch,
      logger: silentLogger,
    });
    await assert.rejects(
      without.pick(),
      (error: unknown) => error instanceof DiscoveryError && error.kind === 'no_instance',
    );
  });
});

describe('refresh', () => {
  test('after the interval, with If-None-Match; a new list replaces the old one', async () => {
    const admin = fakeAdmin([instance('a', 'r')]);
    const directory = new ProxyDirectory('http://admin:8001', { ...fast, fetch: admin.fetch });
    assert.equal((await directory.pick()).id, 'a');
    await sleep(130);
    assert.equal((await directory.pick()).id, 'a');
    assert.equal(admin.state.requests, 2);
    assert.equal(admin.state.notModified, 1);
    admin.state.instances = [instance('b', 'r')];
    await sleep(130);
    assert.equal((await directory.pick()).id, 'b');
  });

  test('a failed refresh keeps the list and backs off', async () => {
    const admin = fakeAdmin([instance('a', 'r')]);
    const directory = new ProxyDirectory('http://admin:8001', { ...fast, fetch: admin.fetch });
    await directory.pick();
    admin.state.failing = true;
    await sleep(130);
    assert.equal((await directory.pick()).id, 'a');
    const requests = admin.state.requests;
    // Backing off: picks right after the failure do not refetch.
    await directory.pick();
    await directory.pick();
    assert.equal(admin.state.requests, requests);
  });

  test('a reported failure skips the instance and brings the refresh forward', async () => {
    const admin = fakeAdmin([instance('a', 'r'), instance('b', 'r')]);
    const directory = new ProxyDirectory('http://admin:8001', {
      ...fast,
      refreshIntervalMs: 60_000,
      fetch: admin.fetch,
    });
    const first = await directory.pick();
    directory.reportFailure(first);
    await sleep(30);
    for (let index = 0; index < 20; index += 1) {
      assert.notEqual((await directory.pick()).id, first.id);
    }
    assert.equal(admin.state.requests, 2, 'refreshed early, once');
  });

  test('options from the environment', () => {
    assert.deepEqual(
      directoryOptionsFromEnv({
        RAILWAY_REPLICA_REGION: 'us-west2',
        VANGUARD_REGION_ORDER: ' eu-west4, ,asia ',
        VANGUARD_PROXY_FALLBACK: 'vanguard.railway.internal:8000',
      }),
      {
        region: 'us-west2',
        regionOrder: ['eu-west4', 'asia'],
        fallback: 'vanguard.railway.internal:8000',
      },
    );
    assert.equal(
      directoryOptionsFromEnv({ VANGUARD_REGION: 'a', RAILWAY_REPLICA_REGION: 'b' }).region,
      'a',
    );
  });
});

/** An address nothing listens on: connections to it are refused. */
async function refusingPort(): Promise<number> {
  const server = net.createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as net.AddressInfo;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

/** An HTTP server answering with its name and the request it saw. */
async function namedServer(name: string): Promise<{ port: number; close(): void }> {
  const server = http.createServer(async (request, response) => {
    let body = '';
    for await (const chunk of request) {
      body += chunk;
    }
    response.setHeader('x-server', name);
    response.end([name, request.method, request.url, request.headers.host, body].join('|'));
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    port: (server.address() as net.AddressInfo).port,
    close: () => {
      server.closeAllConnections?.();
      server.close();
    },
  };
}

describe('GatewayFetch', () => {
  test('a refused connection is retried on another instance and ejected', async () => {
    const refused = await refusingPort();
    const live = await namedServer('live');
    const admin = fakeAdmin([
      instance('dead', 'r', refused, '127.0.0.1'),
      instance('live', 'other', live.port, '127.0.0.1'),
    ]);
    const directory = new ProxyDirectory('http://admin:8001', {
      region: 'r',
      refreshIntervalMs: 60_000,
      fetch: admin.fetch,
    });
    try {
      const gateway = new GatewayFetch(directory);
      const response = await gateway.fetch('http://ignored.example/orders/7?x=1', {
        method: 'POST',
        body: 'payload',
      });
      assert.equal(response.headers.get('x-server'), 'live');
      const [name, method, path, , body] = (await response.text()).split('|');
      assert.deepEqual([name, method, path, body], ['live', 'POST', '/orders/7?x=1', 'payload']);
      // The refusing instance is skipped now, though it is in the preferred region.
      for (let index = 0; index < 10; index += 1) {
        assert.equal((await directory.pick()).id, 'live');
      }
      // A Request object works too; only its path and query are used.
      const again = await gateway.fetch(new Request('http://x/health', { method: 'GET' }));
      assert.match(await again.text(), /^live\|GET\|\/health\|/);
    } finally {
      live.close();
    }
  });
});

test('connect failures are recognised in this runtime', async () => {
  const port = await refusingPort();
  try {
    await fetch(`http://127.0.0.1:${port}/`);
    assert.fail('connected');
  } catch (error) {
    assert.equal(isConnectFailure(error), true, String((error as Error).message));
  }
  assert.equal(isConnectFailure(new Error('socket hang up')), false);
});

test('every instance refusing is unreachable after at most three attempts', async () => {
  const ports = [
    await refusingPort(),
    await refusingPort(),
    await refusingPort(),
    await refusingPort(),
  ];
  const admin = fakeAdmin(
    ports.map((port, index) => instance(`dead-${index}`, 'r', port, '127.0.0.1')),
  );
  const gateway = new GatewayFetch(new ProxyDirectory('http://admin:8001', { fetch: admin.fetch }));
  await assert.rejects(gateway.fetch('/x'), (error: unknown) => {
    assert.ok(error instanceof DiscoveryError);
    assert.equal(error.kind, 'unreachable');
    assert.match(error.message, /^could not connect to any of 3 proxy instances/);
    return true;
  });
});
