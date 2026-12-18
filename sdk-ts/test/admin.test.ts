// AdminClient against a recording fake `fetch`: local validation, the replica ID header,
// the startup registration body and response, and typed errors.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import {
  AdminClient,
  namedMiddleware,
  type Registration,
  replicaUrl,
  type ServiceRules,
} from '../src/admin.js';
import { VanguardError, type VanguardErrorKind } from '../src/errors.js';
import { type Logger, silentLogger } from '../src/log.js';
import { validVersion } from '../src/validate.js';

interface Sent {
  method: string;
  url: string;
  headers: Record<string, string>;
  body: unknown;
}

function fakeAdmin(answer: (sent: Sent) => Response): { fetch: typeof fetch; sent: Sent[] } {
  const sent: Sent[] = [];
  const fakeFetch: typeof globalThis.fetch = (async (
    input: string | URL | Request,
    init: RequestInit = {},
  ) => {
    const request = new Request(input, init);
    const body = request.body === null ? undefined : JSON.parse(await request.text());
    const record: Sent = {
      method: request.method,
      url: request.url,
      headers: Object.fromEntries(request.headers),
      body,
    };
    sent.push(record);
    return answer(record);
  }) as typeof fetch;
  return { fetch: fakeFetch, sent };
}

function client(
  answer: (sent: Sent) => Response = () => Response.json({}),
  logger: Logger = silentLogger,
) {
  const admin = fakeAdmin(answer);
  return {
    admin: new AdminClient('http://admin.internal:8001/', 'orders-7f9c', {
      fetch: admin.fetch,
      logger,
    }),
    sent: admin.sent,
  };
}

function fails(kind: VanguardErrorKind, status?: number) {
  return (error: unknown) => {
    assert.ok(error instanceof VanguardError, String(error));
    assert.equal(error.kind, kind, error.message);
    assert.equal(error.status, status);
    return true;
  };
}

const RULES: ServiceRules = {
  routes: [
    {
      name: 'orders',
      path_prefix: '/orders',
      replica_groups: [{ name: 'default', priority: 0 }],
    },
  ],
  middleware: ['auth'],
  provided_middleware: [namedMiddleware('audit', [{ name: 'default', priority: 0 }])],
};

const KEY = {
  generation: 1,
  algorithm: 'ed25519',
  public_key: '11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo',
  created_at: '2026-12-16T09:00:00+00:00',
};

describe('construction', () => {
  test('the replica ID is 1 to 128 characters of [A-Za-z0-9._:-], other than . and ..', () => {
    for (const id of ['orders-7f9c', 'pod.name_1:a', 'a', 'x'.repeat(128), '01JFA']) {
      assert.equal(new AdminClient('http://admin:8001', id).replicaId, id);
    }
    for (const id of ['', '.', '..', 'x'.repeat(129), 'a/b', 'a b', 'é', 'a%2f']) {
      assert.throws(() => new AdminClient('http://admin:8001', id), fails('invalid_replica_id'));
    }
  });

  test('the admin URL must be http with a host', () => {
    for (const url of ['https://admin:8001', 'admin:8001', 'not a url', 'ftp://admin']) {
      assert.throws(() => new AdminClient(url, 'r1'), fails('invalid_url'));
    }
  });
});

describe('register', () => {
  test('sends one PUT with the version, rules and replica, and the replica ID header', async () => {
    const { admin, sent } = client(() =>
      Response.json({
        status: 'current',
        version: '1.8.0',
        current_version: '1.8.0',
        signing_keys: [KEY],
      }),
    );
    const registration = await admin.register('orders', '1.8.0+build.7', RULES, {
      ...replicaUrl('http://10.0.0.9:8080'),
      groups: ['default'],
    });
    assert.equal(sent.length, 1);
    const [put] = sent;
    assert.equal(put?.method, 'PUT');
    assert.equal(put?.url, 'http://admin.internal:8001/services/orders/replicas/orders-7f9c');
    assert.equal(put?.headers['vanguard-replica-id'], 'orders-7f9c');
    assert.equal(put?.headers['content-type'], 'application/json');
    assert.deepEqual(put?.body, {
      version: '1.8.0+build.7',
      rules: {
        routes: [
          {
            name: 'orders',
            path_prefix: '/orders',
            replica_groups: [{ name: 'default', priority: 0 }],
          },
        ],
        middleware: ['auth'],
        provided_middleware: [
          {
            name: 'audit',
            path: '/_vanguard/middleware/audit',
            replica_groups: [{ name: 'default', priority: 0 }],
          },
        ],
      },
      replica: { url: 'http://10.0.0.9:8080', detect_ip: false, groups: ['default'] },
    });
    assert.deepEqual(registration, {
      status: 'current',
      version: '1.8.0',
      current_version: '1.8.0',
      signing_keys: [KEY],
      service: 'orders',
      replica_id: 'orders-7f9c',
      provided_middleware: ['audit'],
    } satisfies Registration);
  });

  test('outdated and conflict are registrations, not errors', async () => {
    for (const status of ['outdated', 'conflict'] as const) {
      const { admin } = client(() =>
        Response.json({ status, version: '1.4.0', current_version: '1.5.0', reason: 'why' }),
      );
      const registration = await admin.register('orders', '1.4.0', RULES, {
        port: 8080,
        protocol: 'http',
        groups: [],
      });
      assert.equal(registration.status, status);
      assert.equal(registration.reason, 'why');
      assert.deepEqual(registration.signing_keys, []);
    }
  });

  test('a version that is not SemVer fails before anything is sent', async () => {
    const { admin, sent } = client();
    for (const version of ['latest', '1.2', 'v1.2.0', '01.2.0', '', `1.0.0-${'a'.repeat(123)}`]) {
      await assert.rejects(
        admin.register('orders', version, RULES, { port: 1, protocol: 'http', groups: [] }),
        fails('invalid_version'),
      );
    }
    assert.equal(sent.length, 0);
  });

  test('versions are SemVer 2.0.0 of at most 128 bytes', () => {
    for (const version of [
      '1.0.0',
      '1.4.0-rc.1',
      '1.4.0+build.7',
      '0.0.0',
      `1.0.0-${'a'.repeat(122)}`,
    ]) {
      assert.equal(validVersion(version), true, version);
    }
    for (const version of ['1.0.0-01', '1.0.0-', '1.0.0+', '18446744073709551616.0.0']) {
      assert.equal(validVersion(version), false, version);
    }
  });

  test("admin's refusal is a typed error with its message", async () => {
    const events: unknown[] = [];
    const { admin } = client(
      () => Response.json({ message: 'replica group x is not declared' }, { status: 400 }),
      { ...silentLogger, warn: (_, fields) => events.push(fields) },
    );
    await assert.rejects(
      admin.register('orders', '1.0.0', RULES, { port: 1, protocol: 'http', groups: ['x'] }),
      (error: unknown) =>
        fails('rejected', 400)(error) &&
        (error as Error).message === 'admin API answered 400: replica group x is not declared',
    );
    assert.deepEqual(events, [
      {
        event: 'sdk.registration_failed',
        service: 'orders',
        version: '1.0.0',
        replica_id: 'orders-7f9c',
        kind: 'rejected',
        status: 400,
      },
    ]);
  });

  test('an unknown status or a body that is not JSON is a response error', async () => {
    for (const body of ['{"status":"draining","version":"1.0.0"}', 'not json']) {
      const { admin } = client(() => new Response(body));
      await assert.rejects(
        admin.register('orders', '1.0.0', RULES, { port: 1, protocol: 'http', groups: [] }),
        fails('response'),
      );
    }
  });

  test('a transport failure is a typed error', async () => {
    const admin = new AdminClient('http://admin:8001', 'r1', {
      fetch: (async () => {
        throw new TypeError('fetch failed');
      }) as typeof fetch,
      logger: silentLogger,
    });
    await assert.rejects(admin.signingKeys(), fails('transport'));
  });
});

describe('the other admin calls', () => {
  test('signingKeys lists GET /signing-keys', async () => {
    const { admin, sent } = client(() => Response.json({ data: [KEY] }));
    assert.deepEqual(await admin.signingKeys(), [KEY]);
    assert.equal(sent[0]?.url, 'http://admin.internal:8001/signing-keys');
    assert.equal(sent[0]?.headers['vanguard-replica-id'], 'orders-7f9c');
  });

  test('deregister deletes /replicas/{id}: true on 204, false on 404, an error otherwise', async () => {
    for (const [status, expected] of [
      [204, true],
      [404, false],
    ] as const) {
      const { admin, sent } = client(() => new Response(null, { status }));
      assert.equal(await admin.deregister(), expected);
      assert.equal(sent[0]?.method, 'DELETE');
      assert.equal(sent[0]?.url, 'http://admin.internal:8001/replicas/orders-7f9c');
    }
    const { admin } = client(() => new Response('{"message":"locked"}', { status: 403 }));
    await assert.rejects(admin.deregister(), fails('rejected', 403));
  });

  test('registrations lists GET /replicas/{id}, null on 404', async () => {
    const { admin } = client((sent) =>
      sent.url.endsWith('/replicas/orders-7f9c')
        ? Response.json({ id: 'orders-7f9c', registrations: [{ service: 'orders' }] })
        : new Response(null, { status: 500 }),
    );
    assert.deepEqual(await admin.registrations(), [{ service: 'orders' }]);
    const { admin: missing } = client(() => new Response(null, { status: 404 }));
    assert.equal(await missing.registrations(), null);
  });

  test('getService answers null for a missing service', async () => {
    const { admin } = client(
      () => new Response('{"message":"service not found"}', { status: 404 }),
    );
    assert.equal(await admin.getService('orders'), null);
  });
});
