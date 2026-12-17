/**
 * Accepts only connections Vanguard opened for this replica: each one must start with a
 * connection hello, a signed PROXY protocol v2 preamble, before any HTTP.
 *
 * Vanguard writes the hello as the first bytes of every connection it opens to a replica,
 * for upstream forwards and middleware callbacks alike, and signs it once with its
 * gateway-wide ed25519 key. Requests on the connection carry no signature. The hello is a
 * standard PROXY protocol v2 header (https://www.haproxy.org/download/2.9/doc/proxy-protocol.txt)
 * whose address block holds the connection's own endpoints, Vanguard's address and port as
 * the source and the replica's as the destination, and one TLV of type `HELLO_TLV`:
 *
 * ```text
 * format      u8    1
 * key         u32   signing key generation
 * signed at   u64   unix seconds
 * service     u16 length, then `name@version`
 * replica     u16 length, then the replica ID
 * signature   64    ed25519 over every preamble byte before it
 * ```
 *
 * A connection that passed came from Vanguard and was meant for this replica of this
 * service version, so every request on it went through Vanguard's routing, plugins and
 * middleware. Nothing is encrypted, and an attacker on the network path who can both read
 * and inject packets can still tamper with a connection after its hello.
 *
 * A refused connection gets `HelloError.refusal()` before it closes: 16 bytes, the refusal
 * signature `\r\n\r\n\0\r\nREFUSE\n`, format 1, and the code of the check that
 * failed (`REFUSAL_CODES`). Vanguard retries the request on another replica, and counts the
 * refusal against this replica's health, only when a new connection's first bytes are a
 * refusal; a connection that closes without one (a handler that crashed) is an ordinary
 * upstream failure, because the request may have been acted on, and is never resent.
 */

import type { Registration } from './admin.js';
import { VanguardError } from './errors.js';
import { type Endpoint, formatEndpoint, formatIp, sameEndpoint } from './ip.js';
import { KeyRing, parseKeys, type SigningKeySource } from './keys.js';
import { consoleLogger, type Logger } from './log.js';

/** The twelve bytes every PROXY protocol v2 header starts with. */
export const PROXY_V2_SIGNATURE: Uint8Array = Uint8Array.of(
  0x0d,
  0x0a,
  0x0d,
  0x0a,
  0x00,
  0x0d,
  0x0a,
  0x51,
  0x55,
  0x49,
  0x54,
  0x0a,
);
/** Version 2, command `PROXY`. */
const VERSION_PROXY = 0x21;
const TCP_OVER_IPV4 = 0x11;
const TCP_OVER_IPV6 = 0x21;
/** The hello's TLV type, from the range PROXY protocol v2 leaves to applications. */
export const HELLO_TLV = 0xe0;
/** The TLV layout this SDK reads. */
export const HELLO_FORMAT = 1;
const SIGNATURE_LEN = 64;
/** The most bytes a hello may take; Vanguard's longest is about 530. */
export const MAX_HELLO_BYTES = 1024;
/** How long a new connection may take to deliver its hello, unless the verifier says otherwise. */
export const HELLO_TIMEOUT_MS = 3_000;
/** How far the hello's signing time may be from the local clock, either way, in seconds. */
export const HELLO_WINDOW_SECONDS = 30;
/**
 * A refusal's first fifteen bytes: the signature `\r\n\r\n\0\r\nREFUSE\n` and format 1.
 * The sixteenth is the reason code. No HTTP/1.1 response, HTTP/2 frame or TLS record starts
 * this way.
 */
export const REFUSAL_PREFIX: Uint8Array = Uint8Array.of(
  0x0d,
  0x0a,
  0x0d,
  0x0a,
  0x00,
  0x0d,
  0x0a,
  0x52,
  0x45,
  0x46,
  0x55,
  0x53,
  0x45,
  0x0a,
  0x01,
);
/** A whole refusal. */
export const REFUSAL_LEN = 16;

/** Why a connection was closed. Each kind is one check, in the order they run. */
export type HelloErrorKind =
  | 'timeout'
  | 'closed'
  | 'io'
  | 'not_proxy_v2'
  | 'oversized'
  | 'malformed'
  | 'unsupported_format'
  | 'unknown_key'
  | 'bad_signature'
  | 'outside_window'
  | 'wrong_service'
  | 'wrong_replica'
  | 'source_mismatch'
  | 'destination_mismatch'
  /** The listener already had its maximum of connections waiting for their hello. */
  | 'overloaded';

/**
 * The code a refusal carries for each check, the same as the Rust SDK's; a peer that closed
 * before its hello (`closed`) reads nothing more and gets no refusal.
 */
export const REFUSAL_CODES: Readonly<Record<Exclude<HelloErrorKind, 'closed'>, number>> =
  Object.freeze({
    io: 0,
    timeout: 1,
    not_proxy_v2: 2,
    oversized: 3,
    malformed: 4,
    unsupported_format: 5,
    unknown_key: 6,
    bad_signature: 7,
    outside_window: 8,
    wrong_service: 9,
    wrong_replica: 10,
    source_mismatch: 11,
    destination_mismatch: 12,
    overloaded: 13,
  });

export class HelloError extends Error {
  override readonly name = 'HelloError';

  constructor(
    readonly kind: HelloErrorKind,
    message: string,
  ) {
    super(message);
  }

  /**
   * The bytes to write before closing a connection refused for this reason, so Vanguard
   * knows the replica read none of the request and may retry it elsewhere; `undefined` for
   * a peer that already closed.
   */
  refusal(): Uint8Array | undefined {
    if (this.kind === 'closed') {
      return undefined;
    }
    const refusal = new Uint8Array(REFUSAL_LEN);
    refusal.set(REFUSAL_PREFIX);
    refusal[REFUSAL_PREFIX.length] = REFUSAL_CODES[this.kind];
    return refusal;
  }

  static timeout(ms: number): HelloError {
    return new HelloError('timeout', `no connection hello within ${ms} ms`);
  }

  static closed(): HelloError {
    return new HelloError('closed', 'the connection closed before its hello');
  }

  static io(error: unknown): HelloError {
    const code = (error as { code?: unknown } | undefined)?.code;
    return new HelloError('io', `reading the connection hello failed: ${String(code ?? error)}`);
  }

  static notProxyV2(): HelloError {
    return new HelloError(
      'not_proxy_v2',
      'the connection did not start with a PROXY protocol v2 header',
    );
  }

  static overloaded(): HelloError {
    return new HelloError('overloaded', 'too many connections are waiting for their hello');
  }
}

function malformed(detail: string): HelloError {
  return new HelloError('malformed', `malformed connection hello: ${detail}`);
}

/** What a verified hello says about its connection. */
export interface ConnectionHello {
  /** The service the connection was opened for. */
  readonly service: string;
  /** The service version, in its stored form, the requests are routed under. */
  readonly version: string;
  /** This replica's ID. */
  readonly replicaId: string;
  readonly keyGeneration: number;
  /** Unix seconds. */
  readonly signedAt: number;
  /** The Vanguard worker's address and port: the connection's TCP peer. */
  readonly gateway: Endpoint;
}

/** A preamble split into its fields. */
export interface ParsedHello {
  readonly source: Endpoint;
  readonly destination: Endpoint;
  readonly keyGeneration: number;
  readonly signedAt: number;
  readonly service: string;
  readonly replica: string;
  /** Every byte before the signature. */
  readonly signed: Uint8Array;
  readonly signature: Uint8Array;
}

/**
 * Collects a connection's first bytes until the whole preamble is there: the 16-byte
 * header, then exactly the length it announces. Rejects as soon as a byte differs from the
 * PROXY v2 signature or the announced length is over `MAX_HELLO_BYTES`.
 */
export class PreambleReader {
  #buffer = new Uint8Array(0);

  /**
   * Adds `chunk`. Returns `undefined` while more bytes are needed, or the preamble and the
   * bytes after it (the connection's first request bytes, to hand back to the stream).
   * Throws a `HelloError` for anything that cannot become a hello.
   */
  push(chunk: Uint8Array): { preamble: Uint8Array; rest: Uint8Array } | undefined {
    const joined = new Uint8Array(this.#buffer.length + chunk.length);
    joined.set(this.#buffer);
    joined.set(chunk, this.#buffer.length);
    this.#buffer = joined;
    const prefix = Math.min(joined.length, PROXY_V2_SIGNATURE.length);
    for (let index = 0; index < prefix; index += 1) {
      if (joined[index] !== PROXY_V2_SIGNATURE[index]) {
        throw HelloError.notProxyV2();
      }
    }
    const total = announcedLength(joined);
    if (total === undefined || joined.length < total) {
      return undefined;
    }
    return { preamble: joined.subarray(0, total), rest: joined.subarray(total) };
  }

  /** Bytes collected so far. */
  get length(): number {
    return this.#buffer.length;
  }
}

/**
 * The whole preamble's length from its 16-byte header, or `undefined` before 16 bytes.
 * Throws `oversized` when it is over `MAX_HELLO_BYTES`.
 */
export function announcedLength(header: Uint8Array): number | undefined {
  if (header.length < 16) {
    return undefined;
  }
  const total = 16 + (((header[14] ?? 0) << 8) | (header[15] ?? 0));
  if (total > MAX_HELLO_BYTES) {
    throw new HelloError(
      'oversized',
      `the connection hello announces ${total} bytes, more than ${MAX_HELLO_BYTES}`,
    );
  }
  return total;
}

/** Splits one whole preamble into its fields; throws a `HelloError` when it is not a hello. */
export function parseHello(preamble: Uint8Array): ParsedHello {
  if (preamble.length < 16 || !startsWithSignature(preamble)) {
    throw HelloError.notProxyV2();
  }
  if (preamble[12] !== VERSION_PROXY) {
    throw malformed('not version 2 with the PROXY command');
  }
  const view = new DataView(preamble.buffer, preamble.byteOffset, preamble.byteLength);
  const length = view.getUint16(14);
  if (preamble.length !== 16 + length) {
    throw malformed('length');
  }
  const reader = new Reader(view, 16);
  let source: Endpoint;
  let destination: Endpoint;
  switch (preamble[13]) {
    case TCP_OVER_IPV4: {
      const from = formatIp(reader.bytes(4));
      const to = formatIp(reader.bytes(4));
      source = { address: from, port: reader.u16() };
      destination = { address: to, port: reader.u16() };
      break;
    }
    case TCP_OVER_IPV6: {
      const from = formatIp(reader.bytes(16));
      const to = formatIp(reader.bytes(16));
      source = { address: from, port: reader.u16() };
      destination = { address: to, port: reader.u16() };
      break;
    }
    default:
      throw malformed('not TCP over IPv4 or IPv6');
  }
  // Exactly one TLV, the hello, running to the end: nothing unsigned follows it.
  if (reader.u8() !== HELLO_TLV) {
    throw malformed('the first TLV is not the hello');
  }
  if (reader.u16() !== reader.remaining) {
    throw malformed('the hello TLV does not end the header');
  }
  const format = reader.u8();
  if (format !== HELLO_FORMAT) {
    throw new HelloError(
      'unsupported_format',
      `connection hello format ${format} is not supported`,
    );
  }
  const keyGeneration = reader.u32();
  const signedAt = reader.u64();
  const service = reader.text();
  const replica = reader.text();
  if (reader.remaining !== SIGNATURE_LEN) {
    throw malformed('signature');
  }
  const split = preamble.length - SIGNATURE_LEN;
  return {
    source,
    destination,
    keyGeneration,
    signedAt,
    service,
    replica,
    signed: preamble.subarray(0, split),
    signature: preamble.subarray(split),
  };
}

function startsWithSignature(bytes: Uint8Array): boolean {
  return PROXY_V2_SIGNATURE.every((byte, index) => bytes[index] === byte);
}

/** Reads big-endian fields from the front of a view. */
class Reader {
  constructor(
    private readonly view: DataView,
    private offset: number,
  ) {}

  get remaining(): number {
    return this.view.byteLength - this.offset;
  }

  #take(length: number): number {
    if (this.remaining < length) {
      throw malformed('truncated');
    }
    const at = this.offset;
    this.offset += length;
    return at;
  }

  bytes(length: number): Uint8Array {
    const at = this.#take(length);
    return new Uint8Array(this.view.buffer, this.view.byteOffset + at, length);
  }

  u8(): number {
    return this.view.getUint8(this.#take(1));
  }

  u16(): number {
    return this.view.getUint16(this.#take(2));
  }

  u32(): number {
    return this.view.getUint32(this.#take(4));
  }

  /** Unix seconds; above 2^53 only for a forged or broken hello, which the window refuses. */
  u64(): number {
    return Number(this.view.getBigUint64(this.#take(8)));
  }

  /** A `u16` length, then that many visible ASCII bytes. */
  text(): string {
    const bytes = this.bytes(this.u16());
    if (bytes.length === 0 || !bytes.every((byte) => byte >= 0x21 && byte <= 0x7e)) {
      throw malformed('not visible ASCII');
    }
    return String.fromCharCode(...bytes);
  }
}

/** One registered service version this replica serves. */
interface RegisteredService {
  readonly service: string;
  readonly version: string;
  /** `service@version`, compared with the hello's service. */
  readonly signedService: string;
  readonly providedMiddleware: ReadonlySet<string>;
}

function registered(registration: Registration): RegisteredService {
  return {
    service: registration.service,
    version: registration.version,
    signedService: `${registration.service}@${registration.version}`,
    providedMiddleware: new Set(registration.provided_middleware),
  };
}

export interface HelloVerifierOptions {
  /** How long a new connection may take to deliver its hello; `HELLO_TIMEOUT_MS` by default. */
  timeoutMs?: number;
  logger?: Logger;
  /** Unix seconds now; the system clock by default. For tests. */
  now?: () => number;
}

interface VerifierState {
  readonly replicaId: string;
  readonly timeoutMs: number;
  readonly logger: Logger;
  readonly services: readonly RegisteredService[];
  readonly keys: KeyRing;
  readonly now: () => number;
}

/** Handed from `#copy` to the constructor, which runs synchronously right after. */
let copying: VerifierState | undefined;

/**
 * Checks connection hellos for one replica: the services it registered and their keys.
 * Copies made by `withRegistration` and `withTimeout` share the keys.
 */
export class HelloVerifier {
  readonly #state: VerifierState;

  /**
   * Verifies hellos for the registration's service version and replica ID with its signing
   * keys. `admin` is kept to refetch the keys when a hello names an unknown generation.
   * Throws `invalid_signing_key` when a key is not a usable ed25519 key.
   */
  constructor(
    admin: SigningKeySource,
    registration: Registration,
    options: HelloVerifierOptions = {},
  ) {
    if (copying) {
      this.#state = copying;
      copying = undefined;
      return;
    }
    const logger = options.logger ?? consoleLogger;
    this.#state = {
      replicaId: registration.replica_id,
      timeoutMs: options.timeoutMs ?? HELLO_TIMEOUT_MS,
      logger,
      services: [registered(registration)],
      keys: new KeyRing(admin, parseKeys(registration.signing_keys), logger),
      now: options.now ?? (() => Math.floor(Date.now() / 1000)),
    };
  }

  static #copy(state: VerifierState): HelloVerifier {
    copying = state;
    return new HelloVerifier(undefined as never, undefined as never);
  }

  /** The replica ID every accepted hello must name. */
  get replicaId(): string {
    return this.#state.replicaId;
  }

  /** How long a new connection may take to deliver its hello, in milliseconds. */
  get timeoutMs(): number {
    return this.#state.timeoutMs;
  }

  get logger(): Logger {
    return this.#state.logger;
  }

  /**
   * Also accepts hellos for another service this instance registered with the same replica
   * ID, such as a middleware provider served on the same listener.
   */
  withRegistration(registration: Registration): HelloVerifier {
    if (registration.replica_id !== this.#state.replicaId) {
      throw new VanguardError(
        'invalid_replica_id',
        `the registration is for replica ${JSON.stringify(registration.replica_id)}, but this verifier is for ${JSON.stringify(this.#state.replicaId)}`,
      );
    }
    return HelloVerifier.#copy({
      ...this.#state,
      services: [...this.#state.services, registered(registration)],
    });
  }

  /** How long a new connection may take to deliver its hello. */
  withTimeout(timeoutMs: number): HelloVerifier {
    return HelloVerifier.#copy({ ...this.#state, timeoutMs });
  }

  /**
   * Verifies one whole preamble, as read from a connection from `peer` (the TCP peer) to
   * `local` (the address the connection arrived at). Throws a `HelloError` on failure.
   */
  async verify(preamble: Uint8Array, peer: Endpoint, local: Endpoint): Promise<ConnectionHello> {
    const state = this.#state;
    // 1. Shape.
    const hello = parseHello(preamble);
    // 2. Key and signature: the fields below are Vanguard's from here on.
    const key = await state.keys.key(hello.keyGeneration);
    if (!key) {
      throw new HelloError('unknown_key', `unknown signing key generation ${hello.keyGeneration}`);
    }
    const valid = await crypto.subtle.verify(
      'Ed25519',
      key,
      new Uint8Array(hello.signature),
      new Uint8Array(hello.signed),
    );
    if (!valid) {
      throw new HelloError('bad_signature', "the connection hello's signature does not verify");
    }
    // 3. Time.
    const now = state.now();
    if (Math.abs(now - hello.signedAt) > HELLO_WINDOW_SECONDS) {
      throw new HelloError(
        'outside_window',
        `signed at ${hello.signedAt}, more than ${HELLO_WINDOW_SECONDS} seconds from now (${now}, unix seconds)`,
      );
    }
    // 4. Service version.
    const service = state.services.find((entry) => entry.signedService === hello.service);
    if (!service) {
      throw new HelloError(
        'wrong_service',
        `the hello names ${hello.service}, but this replica serves ${state.services.map((entry) => entry.signedService).join(', ')}`,
      );
    }
    // 5. Replica.
    if (hello.replica !== state.replicaId) {
      throw new HelloError(
        'wrong_replica',
        `the hello names replica ${hello.replica}, but this is ${state.replicaId}`,
      );
    }
    // 6. The connection's own endpoints.
    if (!sameEndpoint(hello.source, peer)) {
      throw new HelloError(
        'source_mismatch',
        `the hello names source ${formatEndpoint(hello.source)}, but the connection comes from ${formatEndpoint(peer)}`,
      );
    }
    if (!sameEndpoint(hello.destination, local)) {
      throw new HelloError(
        'destination_mismatch',
        `the hello names destination ${formatEndpoint(hello.destination)}, but the connection arrived at ${formatEndpoint(local)}`,
      );
    }
    return Object.freeze({
      service: service.service,
      version: service.version,
      replicaId: state.replicaId,
      keyGeneration: hello.keyGeneration,
      signedAt: hello.signedAt,
      gateway: Object.freeze({ address: peer.address, port: peer.port }),
    });
  }

  /** Whether the hello's service version provides the named middleware `name`. */
  provides(hello: ConnectionHello, name: string): boolean {
    return this.#state.services.some(
      (entry) =>
        entry.service === hello.service &&
        entry.version === hello.version &&
        entry.providedMiddleware.has(name),
    );
  }
}
