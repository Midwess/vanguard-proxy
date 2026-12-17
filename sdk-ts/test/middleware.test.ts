// The callback contract (`approve`/`respond` JSON) shared by every runtime adapter, tested
// through `answerCallback`: what Vanguard's `proxy/src/middleware/callback.rs` parses.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import type { ConnectionHello } from '../src/hello.js';
import { silentLogger } from '../src/log.js';
import {
  answerCallback,
  approve,
  MAX_CALLBACK_BYTES,
  type MiddlewareHandler,
  middlewareCallback,
} from '../src/middleware.js';
import { ordersVerifier, T, text } from './support.js';

const HELLO: ConnectionHello = {
  service: 'orders',
  version: '1.8.0',
  replicaId: 'orders-7f9c',
  keyGeneration: 1,
  signedAt: T,
  gateway: { address: '10.0.0.5', port: 51234 },
};

const verifier = ordersVerifier({ provided: ['auth', 'audit'], logger: silentLogger });

function metadata(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    method: 'GET',
    authority: 'api.example.com',
    path: '/orders/7?x=1',
    headers: {
      authorization: ['Bearer t'],
      cookie: ['a=1', 'b=2'],
      'x-trace': ['abc'],
    },
    client_ip: '203.0.113.7',
    service: 'orders',
    route: 'orders',
    request_id: '7f3a9c0e5b2d4f81000000000000002a',
    middleware: 'auth',
    ...overrides,
  };
}

async function decide(
  handler: MiddlewareHandler,
  body: Record<string, unknown> = metadata(),
  hello: ConnectionHello | null = HELLO,
): Promise<{ status: number; decision?: unknown }> {
  const answer = await answerCallback(
    verifier,
    hello ?? undefined,
    text(JSON.stringify(body)),
    handler,
    '/_vanguard/middleware/auth',
  );
  return answer.body === undefined
    ? { status: answer.status }
    : { status: answer.status, decision: JSON.parse(answer.body) };
}

describe('approve', () => {
  test('returning nothing approves without edits', async () => {
    assert.deepEqual(await decide(() => undefined), {
      status: 200,
      decision: {
        decision: 'approve',
        request_headers: { set: {}, remove: [] },
        response_headers: {},
      },
    });
  });

  test('header changes become set and remove edits; response headers are added', async () => {
    const { decision } = await decide((request) => {
      request.headers.set('x-user-id', 'u-42');
      request.headers.set('x-trace', 'def');
      request.headers.delete('authorization');
      return approve([
        ['set-cookie', 'session=1'],
        ['set-cookie', 'theme=dark'],
        ['x-auth', 'checked'],
      ]);
    });
    assert.deepEqual(decision, {
      decision: 'approve',
      request_headers: {
        set: { 'x-trace': ['def'], 'x-user-id': ['u-42'] },
        remove: ['authorization'],
      },
      response_headers: { 'set-cookie': ['session=1', 'theme=dark'], 'x-auth': ['checked'] },
    });
  });

  test("Vanguard's own headers are never sent as edits", async () => {
    const { decision } = await decide((request) => {
      request.headers.set('host', 'evil.example.com');
      request.headers.set('vanguard-client-ip', '10.0.0.1');
      request.headers.set('transfer-encoding', 'chunked');
      return approve({ 'content-length': '5', 'vanguard-route': 'x', connection: 'close' });
    });
    assert.deepEqual(decision, {
      decision: 'approve',
      request_headers: { set: {}, remove: [] },
      response_headers: {},
    });
  });

  test('internal headers are edits like any other', async () => {
    const { decision } = await decide(
      (request) => {
        request.headers.set('x-internal-user', 'u-42');
        request.headers.delete('x-internal-trace');
        return approve({ 'x-internal-session': 's-1', 'set-cookie': 'session=1' });
      },
      metadata({ headers: { 'x-internal-trace': ['t-0'] } }),
    );
    assert.deepEqual(decision, {
      decision: 'approve',
      request_headers: { set: { 'x-internal-user': ['u-42'] }, remove: ['x-internal-trace'] },
      response_headers: { 'set-cookie': ['session=1'], 'x-internal-session': ['s-1'] },
    });
  });

  test('the handler sees the request and the gateway context', async () => {
    let seen: unknown;
    await decide((request) => {
      seen = {
        method: request.method,
        path: request.path,
        host: request.headers.get('host'),
        // Runtimes join repeated cookie headers with "; " (undici) or ", ".
        cookie: request.headers.get('cookie')?.replace('; ', ', '),
        gateway: request.gateway,
        hello: request.hello,
      };
    });
    assert.deepEqual(seen, {
      method: 'GET',
      path: '/orders/7?x=1',
      host: 'api.example.com',
      cookie: 'a=1, b=2',
      gateway: {
        clientIp: '203.0.113.7',
        service: 'orders',
        route: 'orders',
        requestId: '7f3a9c0e5b2d4f81000000000000002a',
        authority: 'api.example.com',
        middleware: 'auth',
      },
      hello: HELLO,
    });
  });
});

describe('respond', () => {
  test('a returned response, even a 2xx, short-circuits', async () => {
    const { decision } = await decide(
      () =>
        new Response('cached', {
          status: 200,
          headers: { 'content-type': 'text/plain', 'content-length': '6', 'x-cache': 'hit' },
        }),
    );
    assert.deepEqual(decision, {
      decision: 'respond',
      status: 200,
      headers: { 'content-type': ['text/plain'], 'x-cache': ['hit'] },
      body: 'cached',
    });
  });

  test('internal headers are kept in a short-circuit', async () => {
    const { decision } = await decide(
      () =>
        new Response(null, {
          status: 401,
          headers: { 'x-internal-reason': 'expired', 'www-authenticate': 'Bearer' },
        }),
    );
    assert.deepEqual(decision, {
      decision: 'respond',
      status: 401,
      headers: { 'www-authenticate': ['Bearer'], 'x-internal-reason': ['expired'] },
      body: '',
    });
  });

  test('a body longer than 48 KiB is cut', async () => {
    const { decision } = await decide(() => new Response('x'.repeat(60 * 1024), { status: 403 }));
    assert.equal((decision as { body: string }).body.length, 48 * 1024);
  });
});

describe('refusals', () => {
  test('no verified hello answers 401 and the handler does not run', async () => {
    let ran = false;
    const answer = await decide(
      () => {
        ran = true;
      },
      metadata(),
      null,
    );
    assert.deepEqual(answer, { status: 401 });
    assert.equal(ran, false);
  });

  test('a middleware the service version does not provide answers 401', async () => {
    assert.deepEqual(await decide(() => undefined, metadata({ middleware: 'billing' })), {
      status: 401,
    });
    // The hello names another version than the one that provides it.
    assert.deepEqual(await decide(() => undefined, metadata(), { ...HELLO, version: '1.7.0' }), {
      status: 401,
    });
  });

  test('a body that is not callback metadata answers 400', async () => {
    for (const body of [
      metadata({ client_ip: 'not-an-ip' }),
      metadata({ path: 'relative' }),
      metadata({ method: 'GE T' }),
      metadata({ headers: { 'x-a': 'not-a-list' } }),
      metadata({ middleware: 7 }),
      metadata({ headers: { 'bad name': ['v'] } }),
    ]) {
      assert.equal((await decide(() => undefined, body)).status, 400, JSON.stringify(body));
    }
    const answer = await answerCallback(verifier, HELLO, text('{'), () => undefined, '/');
    assert.equal(answer.status, 400);
  });

  test('an oversized body answers 413', async () => {
    const answer = await answerCallback(verifier, HELLO, undefined, () => undefined, '/');
    assert.equal(answer.status, 413);
  });
});

describe('middlewareCallback (fetch)', () => {
  test('only POST is answered, and a request the SDK did not verify answers 401', async () => {
    const callback = middlewareCallback(verifier, () => approve());
    const get = await callback(new Request('http://replica/_vanguard/middleware/auth'));
    assert.equal(get.status, 405);
    const unverified = await callback(
      new Request('http://replica/_vanguard/middleware/auth', {
        method: 'POST',
        body: JSON.stringify(metadata()),
      }),
    );
    assert.equal(unverified.status, 401);
    const huge = await callback(
      new Request('http://replica/_vanguard/middleware/auth', {
        method: 'POST',
        body: 'x'.repeat(MAX_CALLBACK_BYTES + 1),
      }),
    );
    assert.equal(huge.status, 401, 'the hello is checked before the body');
  });
});
