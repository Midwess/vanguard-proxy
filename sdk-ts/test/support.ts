// Shared test helpers: the RFC 8032 test key, a hello encoder written from the format's
// description (not from the SDK's parser), registrations, and raw socket clients.

import net from 'node:net';
import type { GatewayPublicKey, Registration } from '../src/admin.js';
import { HelloVerifier, type HelloVerifierOptions } from '../src/hello.js';
import { parseIp } from '../src/ip.js';
import type { SigningKeySource } from '../src/keys.js';
import { silentLogger } from '../src/log.js';

export const runtime: 'node' | 'bun' | 'deno' =
  'Deno' in globalThis ? 'deno' : 'Bun' in globalThis ? 'bun' : 'node';

export function unhex(text: string): Uint8Array {
  const out = new Uint8Array(text.length / 2);
  for (let index = 0; index < out.length; index += 1) {
    out[index] = Number.parseInt(text.slice(index * 2, index * 2 + 2), 16);
  }
  return out;
}

export function hex(bytes: Uint8Array): string {
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('');
}

/** RFC 8032 section 7.1, test 1. */
export const RFC8032_SEED = unhex(
  '9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60',
);
export const RFC8032_PUBLIC = unhex(
  'd75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a',
);
export const RFC8032_PUBLIC_BASE64 = '11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo';

/** The signing time of the worked example. */
export const T = 1_765_843_200;

/**
 * Source `10.0.0.5:51234`, destination `10.0.0.9:8080`, `orders@1.8.0`, `orders-7f9c`, key
 * generation 1, signed at `T`: pinned byte for byte in `vanguard-proxy`'s tests
 * (`proxy/src/hello/tests.rs`) and the Rust SDK's (`sdk/src/hello/tests.rs`).
 */
export const WORKED_EXAMPLE_HEX = [
  '0d0a0d0a000d0a515549540a', // PROXY v2 signature
  '21', // version 2, PROXY
  '11', // TCP over IPv4
  '0077', // 119 bytes follow
  '0a000005', // source 10.0.0.5
  '0a000009', // destination 10.0.0.9
  'c822', // source port 51234
  '1f90', // destination port 8080
  'e0', // the hello TLV
  '0068', // 104 bytes of value
  '01', // format 1
  '00000001', // key generation 1
  '000000006940a100', // signed at 1765843200
  '000c',
  '6f726465727340312e382e30', // orders@1.8.0
  '000b',
  '6f72646572732d37663963', // orders-7f9c
  '5febe6968a5cd01739374bcfb2f0e852d0c9d791b0b85d05681a406e398fda19',
  'bb60357d1d6abbe37b41db3f6872f9eafed5312e41ac350b7c34e46965df3f00',
].join('');

type SigningKey = Awaited<ReturnType<typeof crypto.subtle.importKey>>;

/** Signs connection hellos the way Vanguard does, with an ed25519 key of one generation. */
export class TestSigner {
  private constructor(
    private readonly key: SigningKey,
    readonly publicKey: Uint8Array,
    readonly generation: number,
  ) {}

  /** The RFC 8032 test key as generation 1. */
  static async rfc8032(generation = 1): Promise<TestSigner> {
    const pkcs8 = new Uint8Array([...unhex('302e020100300506032b657004220420'), ...RFC8032_SEED]);
    const key = await crypto.subtle.importKey('pkcs8', pkcs8, { name: 'Ed25519' }, false, ['sign']);
    return new TestSigner(key, RFC8032_PUBLIC, generation);
  }

  /** A fresh random key. */
  static async generate(generation: number): Promise<TestSigner> {
    const pair = (await crypto.subtle.generateKey({ name: 'Ed25519' }, true, [
      'sign',
      'verify',
    ])) as { privateKey: SigningKey; publicKey: SigningKey };
    const raw = new Uint8Array(await crypto.subtle.exportKey('raw', pair.publicKey));
    return new TestSigner(pair.privateKey, raw, generation);
  }

  /** The key as admin publishes it. */
  published(): GatewayPublicKey {
    return {
      generation: this.generation,
      algorithm: 'ed25519',
      public_key: base64Url(this.publicKey),
      created_at: '2026-12-16T09:00:00+00:00',
    };
  }

  async hello(fields: Partial<HelloFields> = {}): Promise<Uint8Array> {
    const hello: HelloFields = { ...DEFAULT_HELLO, generation: this.generation, ...fields };
    const unsigned = encodeUnsigned(hello);
    const signature = new Uint8Array(await crypto.subtle.sign('Ed25519', this.key, unsigned));
    return concat(unsigned, signature);
  }
}

export interface HelloFields {
  source: string;
  sourcePort: number;
  destination: string;
  destinationPort: number;
  generation: number;
  signedAt: number;
  service: string;
  replica: string;
}

export const DEFAULT_HELLO: HelloFields = {
  source: '10.0.0.5',
  sourcePort: 51234,
  destination: '10.0.0.9',
  destinationPort: 8080,
  generation: 1,
  signedAt: T,
  service: 'orders@1.8.0',
  replica: 'orders-7f9c',
};

/** The preamble up to (not including) the signature, from the format's description. */
function encodeUnsigned(hello: HelloFields): Uint8Array {
  const source = parseIp(hello.source);
  const destination = parseIp(hello.destination);
  if (!source || !destination || source.length !== destination.length) {
    throw new Error('one address family');
  }
  const text = (value: string) => {
    const bytes = new TextEncoder().encode(value);
    return concat(u16(bytes.length), bytes);
  };
  const fields = concat(
    Uint8Array.of(1),
    u32(hello.generation),
    u64(hello.signedAt),
    text(hello.service),
    text(hello.replica),
  );
  const addresses = concat(source, destination, u16(hello.sourcePort), u16(hello.destinationPort));
  const value = fields.length + 64;
  return concat(
    unhex('0d0a0d0a000d0a515549540a'),
    Uint8Array.of(0x21, source.length === 4 ? 0x11 : 0x21),
    u16(addresses.length + 3 + value),
    addresses,
    Uint8Array.of(0xe0),
    u16(value),
    fields,
  );
}

export function concat(...parts: Uint8Array[]): Uint8Array {
  const out = new Uint8Array(parts.reduce((total, part) => total + part.length, 0));
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.length;
  }
  return out;
}

function u16(value: number): Uint8Array {
  return Uint8Array.of(value >> 8, value & 0xff);
}

function u32(value: number): Uint8Array {
  const out = new Uint8Array(4);
  new DataView(out.buffer).setUint32(0, value);
  return out;
}

function u64(value: number): Uint8Array {
  const out = new Uint8Array(8);
  new DataView(out.buffer).setBigUint64(0, BigInt(value));
  return out;
}

export function base64Url(bytes: Uint8Array): string {
  return btoa(String.fromCharCode(...bytes))
    .replace(/\+/g, '-')
    .replace(/\//g, '_')
    .replace(/=+$/, '');
}

export function registration(
  service: string,
  version: string,
  replica: string,
  keys: GatewayPublicKey[],
  provided: string[] = [],
): Registration {
  return {
    status: 'current',
    version,
    current_version: version,
    signing_keys: keys,
    service,
    replica_id: replica,
    provided_middleware: provided,
  };
}

/** A key source that counts fetches and answers with `keys`, or fails when it is undefined. */
export class FakeKeys implements SigningKeySource {
  fetches = 0;
  /** How long each fetch takes. */
  delayMs = 0;

  constructor(public keys: GatewayPublicKey[] | undefined = undefined) {}

  async signingKeys(): Promise<GatewayPublicKey[]> {
    this.fetches += 1;
    if (this.delayMs > 0) {
      await sleep(this.delayMs);
    }
    if (!this.keys) {
      throw new Error('admin is unreachable');
    }
    return this.keys;
  }
}

/** The verifier for `orders@1.8.0` replica `orders-7f9c` with the RFC 8032 key, clock at `now`. */
export function ordersVerifier(
  options: HelloVerifierOptions & { source?: SigningKeySource; provided?: string[] } = {},
): HelloVerifier {
  const { source, provided, ...rest } = options;
  return new HelloVerifier(
    source ?? new FakeKeys(),
    registration(
      'orders',
      '1.8.0',
      'orders-7f9c',
      [
        {
          generation: 1,
          algorithm: 'ed25519',
          public_key: RFC8032_PUBLIC_BASE64,
          created_at: '2026-12-16T09:00:00+00:00',
        },
      ],
      provided ?? [],
    ),
    { logger: silentLogger, now: () => T + 10, ...rest },
  );
}

/** Unix seconds now. */
export function unixNow(): number {
  return Math.floor(Date.now() / 1000);
}

/** The result of one raw connection: everything the server sent before closing. */
export interface RawExchange {
  received: string;
  /** Whether the server closed the connection (rather than the client timing out). */
  closed: boolean;
}

/**
 * Connects to `port`, writes `first(local, remote)` (the hello, usually followed by a
 * request), then any `more` writes, and collects what comes back until the server closes
 * or `waitMs` passes.
 */
export function rawExchange(
  port: number,
  first: (
    client: { address: string; port: number },
    server: { address: string; port: number },
  ) => Uint8Array | Promise<Uint8Array>,
  options: { waitMs?: number; until?: (received: string) => boolean; host?: string } = {},
): Promise<RawExchange> {
  return new Promise((resolve, reject) => {
    const socket = net.connect({ port, host: options.host ?? '127.0.0.1' });
    let received = '';
    let done = false;
    const finish = (closed: boolean) => {
      if (done) {
        return;
      }
      done = true;
      clearTimeout(timer);
      socket.destroy();
      resolve({ received, closed });
    };
    const timer = setTimeout(() => finish(false), options.waitMs ?? 2_000);
    socket.on('connect', async () => {
      try {
        const bytes = await first(
          { address: socket.localAddress ?? '', port: socket.localPort ?? 0 },
          { address: socket.remoteAddress ?? '', port: socket.remotePort ?? 0 },
        );
        if (bytes.length > 0) {
          socket.write(bytes);
        }
      } catch (error) {
        reject(error);
      }
    });
    socket.on('data', (chunk) => {
      received += chunk.toString('latin1');
      if (options.until?.(received)) {
        finish(false);
      }
    });
    socket.on('error', () => finish(true));
    socket.on('close', () => finish(true));
  });
}

export function text(value: string): Uint8Array {
  return new TextEncoder().encode(value);
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * What the SDK writes before closing a connection whose hello failed the check with reason
 * `code`, as `rawExchange` receives it (latin1): the refusal signature, format 1, the code.
 */
export function refusalText(code: number): string {
  return `\r\n\r\n\0\r\nREFUSE\n\x01${String.fromCharCode(code)}`;
}
