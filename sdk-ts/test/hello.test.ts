// Every check with an injected clock, against hellos made with the RFC 8032 test key,
// including the worked example that `vanguard-proxy` writes byte for byte.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { VanguardError } from '../src/errors.js';
import {
  type ConnectionHello,
  HelloError,
  type HelloErrorKind,
  PreambleReader,
  parseHello,
  REFUSAL_LEN,
} from '../src/hello.js';
import { decodeBase64Url, parseKeys } from '../src/keys.js';
import {
  FakeKeys,
  hex,
  ordersVerifier,
  RFC8032_PUBLIC_BASE64,
  registration,
  T,
  TestSigner,
  text,
  unhex,
  WORKED_EXAMPLE_HEX,
} from './support.js';

const VANGUARD = { address: '10.0.0.5', port: 51234 };
const REPLICA = { address: '10.0.0.9', port: 8080 };

async function check(preamble: Uint8Array, now = T + 10): Promise<ConnectionHello> {
  return ordersVerifier({ now: () => now }).verify(preamble, VANGUARD, REPLICA);
}

async function refused(
  promise: Promise<unknown>,
  kind: HelloErrorKind,
  message?: string,
): Promise<void> {
  await assert.rejects(promise, (error: unknown) => {
    assert.ok(error instanceof HelloError, `expected a HelloError, got ${String(error)}`);
    assert.equal(error.kind, kind, error.message);
    if (message !== undefined) {
      assert.equal(error.message, message);
    }
    return true;
  });
}

describe('the worked example', () => {
  test('is what a Vanguard-style encoder writes, byte for byte', async () => {
    const signer = await TestSigner.rfc8032();
    assert.equal(hex(await signer.hello()), WORKED_EXAMPLE_HEX);
  });

  test('is accepted, with its facts', async () => {
    const hello = await check(unhex(WORKED_EXAMPLE_HEX));
    assert.deepEqual(
      { ...hello },
      {
        service: 'orders',
        version: '1.8.0',
        replicaId: 'orders-7f9c',
        keyGeneration: 1,
        signedAt: T,
        gateway: VANGUARD,
      },
    );
  });

  test('parses into its fields', () => {
    const parsed = parseHello(unhex(WORKED_EXAMPLE_HEX));
    assert.deepEqual(parsed.source, VANGUARD);
    assert.deepEqual(parsed.destination, REPLICA);
    assert.equal(parsed.keyGeneration, 1);
    assert.equal(parsed.signedAt, T);
    assert.equal(parsed.service, 'orders@1.8.0');
    assert.equal(parsed.replica, 'orders-7f9c');
    assert.equal(parsed.signed.length + parsed.signature.length, 135);
  });
});

test('IPv6 and IPv4-mapped endpoints are accepted', async () => {
  const signer = await TestSigner.rfc8032();
  const six = await signer.hello({ source: 'fd00::5', destination: 'fd00::9' });
  await ordersVerifier().verify(
    six,
    { address: 'fd00::5', port: 51234 },
    { address: 'fd00:0:0::9', port: 8080 },
  );
  // A dual-stack listener sees IPv4 peers as IPv4-mapped IPv6 addresses.
  await ordersVerifier().verify(
    await signer.hello(),
    { address: '::ffff:10.0.0.5', port: 51234 },
    { address: '::ffff:10.0.0.9', port: 8080 },
  );
});

test('anything but a PROXY v2 header is refused', async () => {
  for (const bytes of [
    text('GET / HTTP/1.1\r\nHost: x\r\n\r\n'),
    text('PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n'),
    text('PROXY TCP4 10.0.0.5 10.0.0.9 51234 8080\r\n'),
    new Uint8Array(64),
    new Uint8Array(0),
  ]) {
    await refused(check(bytes), 'not_proxy_v2');
  }
});

describe('a malformed header is refused before any key lookup', () => {
  test('each shape error', async () => {
    const signer = await TestSigner.rfc8032();
    const good = await signer.hello();
    const changed = (index: number, value: number) => {
      const copy = good.slice();
      copy[index] = value;
      return copy;
    };
    await refused(
      check(changed(12, 0x20)),
      'malformed',
      'malformed connection hello: not version 2 with the PROXY command',
    );
    await refused(
      check(changed(13, 0x12)),
      'malformed',
      'malformed connection hello: not TCP over IPv4 or IPv6',
    );
    await refused(
      check(changed(28, 0x04)),
      'malformed',
      'malformed connection hello: the first TLV is not the hello',
    );
    // A trailing unsigned TLV.
    const trailing = new Uint8Array([...good, 0x04, 0, 0]);
    const length = ((trailing[14] ?? 0) << 8) + (trailing[15] ?? 0) + 3;
    trailing[14] = length >> 8;
    trailing[15] = length & 0xff;
    await refused(
      check(trailing),
      'malformed',
      'malformed connection hello: the hello TLV does not end the header',
    );
    await refused(check(changed(31, 2)), 'unsupported_format');
    await refused(
      check(good.subarray(0, good.length - 1)),
      'malformed',
      'malformed connection hello: length',
    );
    await refused(
      check(await signer.hello({ replica: '' })),
      'malformed',
      'malformed connection hello: not visible ASCII',
    );
    await refused(
      check(await signer.hello({ service: 'orders 1.8.0' })),
      'malformed',
      'malformed connection hello: not visible ASCII',
    );
  });
});

test('any changed byte is a bad signature', async () => {
  const good = await (await TestSigner.rfc8032()).hello();
  // The destination port, the time, the service, and the signature itself.
  for (const index of [27, 36, 47, good.length - 1]) {
    const changed = good.slice();
    changed[index] = (changed[index] ?? 0) ^ 1;
    await refused(check(changed), 'bad_signature');
  }
});

test('a hello signed by another key is a bad signature', async () => {
  const other = await TestSigner.generate(1);
  await refused(check(await other.hello()), 'bad_signature');
});

describe('key generations', () => {
  test('an unknown generation is refused when admin cannot supply it', async () => {
    const signer = await TestSigner.rfc8032(2);
    await refused(check(await signer.hello()), 'unknown_key', 'unknown signing key generation 2');
  });

  test('an unknown generation is fetched from admin once, then used', async () => {
    const rotated = await TestSigner.generate(2);
    const source = new FakeKeys([rotated.published()]);
    const verifier = ordersVerifier({ source });
    const hello = await verifier.verify(await rotated.hello(), VANGUARD, REPLICA);
    assert.equal(hello.keyGeneration, 2);
    assert.equal(source.fetches, 1);
    // Known now: no second fetch.
    await verifier.verify(await rotated.hello(), VANGUARD, REPLICA);
    assert.equal(source.fetches, 1);
  });

  test('refetches are rate-limited, and concurrent callers share one', async () => {
    const source = new FakeKeys(undefined);
    const verifier = ordersVerifier({ source });
    const unknown = await (await TestSigner.generate(3)).hello();
    await Promise.all([
      refused(verifier.verify(unknown, VANGUARD, REPLICA), 'unknown_key'),
      refused(verifier.verify(unknown, VANGUARD, REPLICA), 'unknown_key'),
    ]);
    await refused(verifier.verify(unknown, VANGUARD, REPLICA), 'unknown_key');
    assert.equal(source.fetches, 1);
  });

  test('concurrent hellos of a new generation all wait for one fetch', async () => {
    const first = await TestSigner.rfc8032();
    const rotated = await TestSigner.generate(2);
    const source = new FakeKeys([first.published(), rotated.published()]);
    source.delayMs = 50;
    const verifier = ordersVerifier({ source });
    const hello = await rotated.hello();
    const results = await Promise.all(
      Array.from({ length: 50 }, () => verifier.verify(hello, VANGUARD, REPLICA)),
    );
    assert.deepEqual(
      results.map((result) => result.keyGeneration),
      Array.from({ length: 50 }, () => 2),
    );
    assert.equal(source.fetches, 1);
  });

  test('a bogus generation does not delay a real rotation', async () => {
    const first = await TestSigner.rfc8032();
    const source = new FakeKeys([first.published()]);
    const verifier = ordersVerifier({ source });
    // Any peer can name a generation; one newer than any known is fetched once.
    const bogus = await (await TestSigner.generate(999)).hello();
    await refused(verifier.verify(bogus, VANGUARD, REPLICA), 'unknown_key');
    assert.equal(source.fetches, 1);
    // Again within the interval: not fetched again.
    await refused(verifier.verify(bogus, VANGUARD, REPLICA), 'unknown_key');
    assert.equal(source.fetches, 1);
    // A generation no newer than the newest known is never fetched.
    const older = await (await TestSigner.generate(0)).hello();
    await refused(verifier.verify(older, VANGUARD, REPLICA), 'unknown_key');
    assert.equal(source.fetches, 1);
    // The gateway rotates: the new generation is fetched at once and accepted.
    const rotated = await TestSigner.generate(2);
    source.keys = [first.published(), rotated.published()];
    const hello = await verifier.verify(await rotated.hello(), VANGUARD, REPLICA);
    assert.equal(hello.keyGeneration, 2);
    assert.equal(source.fetches, 2);
  });

  test('published keys must be 32-byte ed25519 keys of a positive generation', () => {
    const good = {
      generation: 1,
      algorithm: 'ed25519',
      public_key: RFC8032_PUBLIC_BASE64,
      created_at: '',
    };
    assert.equal(parseKeys([good])[0]?.publicKey.length, 32);
    for (const bad of [
      { ...good, algorithm: 'rsa' },
      { ...good, generation: 0 },
      { ...good, public_key: `${RFC8032_PUBLIC_BASE64}A` },
      { ...good, public_key: RFC8032_PUBLIC_BASE64.slice(0, 40) },
      { ...good, public_key: `${RFC8032_PUBLIC_BASE64.slice(0, 42)}=` },
    ]) {
      assert.throws(
        () => parseKeys([bad]),
        (error: unknown) => error instanceof VanguardError && error.kind === 'invalid_signing_key',
      );
    }
    // Non-canonical trailing bits are refused, like Rust's strict decoder.
    assert.equal(decodeBase64Url('11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURp'), undefined);
  });
});

test('the signing time must be within 30 seconds either way', async () => {
  const hello = await (await TestSigner.rfc8032()).hello();
  for (const accepted of [T - 30, T, T + 30]) {
    await check(hello, accepted);
  }
  for (const now of [T - 31, T + 31]) {
    await refused(
      check(hello, now),
      'outside_window',
      `signed at ${T}, more than 30 seconds from now (${now}, unix seconds)`,
    );
  }
});

test('another service version or replica is refused', async () => {
  const signer = await TestSigner.rfc8032();
  await refused(
    check(await signer.hello({ service: 'orders@1.9.0' })),
    'wrong_service',
    'the hello names orders@1.9.0, but this replica serves orders@1.8.0',
  );
  await refused(
    check(await signer.hello({ service: 'billing@1.8.0' })),
    'wrong_service',
    'the hello names billing@1.8.0, but this replica serves orders@1.8.0',
  );
  await refused(
    check(await signer.hello({ replica: 'orders-0000' })),
    'wrong_replica',
    'the hello names replica orders-0000, but this is orders-7f9c',
  );
});

test("the hello must name the connection's own endpoints", async () => {
  const hello = await (await TestSigner.rfc8032()).hello();
  const verifier = ordersVerifier();
  await refused(
    verifier.verify(hello, { address: '10.0.0.6', port: 51234 }, REPLICA),
    'source_mismatch',
    'the hello names source 10.0.0.5:51234, but the connection comes from 10.0.0.6:51234',
  );
  await refused(
    verifier.verify(hello, { address: '10.0.0.5', port: 51235 }, REPLICA),
    'source_mismatch',
  );
  await refused(
    verifier.verify(hello, VANGUARD, { address: '10.0.0.9', port: 8081 }),
    'destination_mismatch',
    'the hello names destination 10.0.0.9:8080, but the connection arrived at 10.0.0.9:8081',
  );
  await refused(
    verifier.verify(hello, VANGUARD, { address: '10.0.0.10', port: 8080 }),
    'destination_mismatch',
  );
});

test('a second registration of the same replica is accepted too', async () => {
  const signer = await TestSigner.rfc8032();
  const key = {
    generation: 1,
    algorithm: 'ed25519',
    public_key: RFC8032_PUBLIC_BASE64,
    created_at: '',
  };
  const verifier = ordersVerifier().withRegistration(
    registration('identity', '2.3.0', 'orders-7f9c', [key], ['auth']),
  );
  const hello = await verifier.verify(
    await signer.hello({ service: 'identity@2.3.0' }),
    VANGUARD,
    REPLICA,
  );
  assert.deepEqual([hello.service, hello.version], ['identity', '2.3.0']);
  assert.equal(verifier.provides(hello, 'auth'), true);
  assert.equal(verifier.provides(hello, 'audit'), false);
  await refused(
    verifier.verify(await signer.hello({ service: 'billing@1.0.0' }), VANGUARD, REPLICA),
    'wrong_service',
    'the hello names billing@1.0.0, but this replica serves orders@1.8.0, identity@2.3.0',
  );
  // Another instance's registration cannot be added.
  assert.throws(
    () => ordersVerifier().withRegistration(registration('identity', '2.3.0', 'other-1', [key])),
    (error: unknown) => error instanceof VanguardError && error.kind === 'invalid_replica_id',
  );
});

describe('reading the preamble', () => {
  test('exactly the hello is taken, and the request bytes after it are handed back', async () => {
    const hello = await (await TestSigner.rfc8032()).hello();
    const request = text('GET / HTTP/1.1\r\n');
    const reader = new PreambleReader();
    // One byte at a time.
    const all = new Uint8Array([...hello, ...request]);
    let result: ReturnType<PreambleReader['push']>;
    let index = 0;
    do {
      result = reader.push(all.subarray(index, index + 1));
      index += 1;
    } while (!result && index < hello.length);
    assert.ok(result);
    assert.equal(index, hello.length);
    assert.equal(hex(result.preamble), hex(hello));
    assert.equal(result.rest.length, 0);
    // In one chunk.
    const whole = new PreambleReader().push(all);
    assert.ok(whole);
    assert.equal(hex(whole.preamble), hex(hello));
    assert.equal(new TextDecoder().decode(whole.rest), 'GET / HTTP/1.1\r\n');
  });

  test('an oversized hello is refused without reading it', async () => {
    const header = (await (await TestSigner.rfc8032()).hello()).slice(0, 16);
    header[14] = 2000 >> 8;
    header[15] = 2000 & 0xff;
    assert.throws(
      () => new PreambleReader().push(header),
      (error: unknown) =>
        error instanceof HelloError &&
        error.kind === 'oversized' &&
        error.message === 'the connection hello announces 2016 bytes, more than 1024',
    );
  });

  test('a byte that is not the PROXY v2 signature is refused at once', () => {
    assert.throws(
      () => new PreambleReader().push(text('G')),
      (error: unknown) => error instanceof HelloError && error.kind === 'not_proxy_v2',
    );
    const reader = new PreambleReader();
    assert.equal(reader.push(unhex('0d0a0d0a')), undefined);
    assert.equal(reader.length, 4);
  });
});

describe('a refusal', () => {
  test('is the pinned bytes with the code of the check that failed', () => {
    // The shared test vector: vanguard-proxy and the Rust SDK pin these bytes too.
    const refusal = new HelloError('wrong_service', 'another version').refusal();
    assert.equal(refusal && hex(refusal), '0d0a0d0a000d0a5245465553450a0109');
    const codes: Array<[HelloErrorKind, number]> = [
      ['io', 0],
      ['timeout', 1],
      ['not_proxy_v2', 2],
      ['oversized', 3],
      ['malformed', 4],
      ['unsupported_format', 5],
      ['unknown_key', 6],
      ['bad_signature', 7],
      ['outside_window', 8],
      ['wrong_service', 9],
      ['wrong_replica', 10],
      ['source_mismatch', 11],
      ['destination_mismatch', 12],
      ['overloaded', 13],
    ];
    for (const [kind, code] of codes) {
      const bytes = new HelloError(kind, kind).refusal();
      assert.ok(bytes, kind);
      assert.equal(hex(bytes.subarray(0, 15)), '0d0a0d0a000d0a5245465553450a01', kind);
      assert.equal(bytes[15], code, kind);
      assert.equal(bytes.length, REFUSAL_LEN, kind);
    }
  });

  test('is not written to a peer that closed before its hello', () => {
    assert.equal(HelloError.closed().refusal(), undefined);
  });
});
