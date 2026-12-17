// The gateway's public signing keys as a verifier holds them, refetched from admin when a
// connection hello names a generation newer than any the verifier knows.

import type { GatewayPublicKey } from './admin.js';
import { describe } from './admin.js';
import { VanguardError } from './errors.js';
import type { Logger } from './log.js';

/** A WebCrypto key, named without relying on DOM or runtime-specific global types. */
type CryptoKey = Awaited<ReturnType<typeof crypto.subtle.importKey>>;

/** A generation a fetch did not find is not fetched again for this long. */
export const REFETCH_INTERVAL_MS = 30_000;
/** Generations remembered as missing at most; the oldest is forgotten first. */
const MAX_MISSES = 64;

/** Anything that lists the gateway's public keys; an `AdminClient` in practice. */
export interface SigningKeySource {
  signingKeys(): Promise<GatewayPublicKey[]>;
}

const BASE64URL = /^[A-Za-z0-9_-]*$/;
const ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_';

/** Strict base64url without padding; `undefined` for anything else, including non-zero spare bits. */
export function decodeBase64Url(text: string): Uint8Array | undefined {
  if (!BASE64URL.test(text) || text.length % 4 === 1) {
    return undefined;
  }
  const out = new Uint8Array(Math.floor((text.length * 3) / 4));
  let buffer = 0;
  let bits = 0;
  let index = 0;
  for (const character of text) {
    buffer = (buffer << 6) | ALPHABET.indexOf(character);
    bits += 6;
    if (bits >= 8) {
      bits -= 8;
      out[index] = (buffer >> bits) & 0xff;
      index += 1;
    }
  }
  // The leftover bits must be zero for a canonical encoding.
  if ((buffer & ((1 << bits) - 1)) !== 0) {
    return undefined;
  }
  return out;
}

export interface VerifyingKey {
  readonly generation: number;
  readonly publicKey: Uint8Array;
}

/** Decodes published keys; every key must be an ed25519 key of 32 bytes. */
export function parseKeys(keys: readonly GatewayPublicKey[]): VerifyingKey[] {
  return keys.map((key) => {
    if (key.algorithm !== 'ed25519') {
      throw new VanguardError(
        'invalid_signing_key',
        `invalid gateway signing key: generation ${key.generation} uses unsupported algorithm ${JSON.stringify(key.algorithm)}`,
      );
    }
    if (!Number.isInteger(key.generation) || key.generation < 1 || key.generation > 0xffffffff) {
      throw new VanguardError(
        'invalid_signing_key',
        `invalid gateway signing key: generation ${key.generation}`,
      );
    }
    const publicKey = decodeBase64Url(key.public_key);
    if (publicKey?.length !== 32) {
      throw new VanguardError(
        'invalid_signing_key',
        `invalid gateway signing key: generation ${key.generation} is not 32 bytes of base64url`,
      );
    }
    return { generation: key.generation, publicKey };
  });
}

/**
 * The public keys a verifier knows, fetched from admin for a generation newer than any of
 * them, the same rule as the Rust SDK's.
 *
 * Only a hello whose generation is newer than the newest known key starts a fetch: a
 * rotation always adds a newer generation, so an older or retired one is never fetched. One
 * fetch runs at a time; hellos that arrive meanwhile wait for it and use what it brought. A
 * generation the fetch did not bring (a bogus one any peer can send) is remembered for
 * `REFETCH_INTERVAL_MS` and not fetched again, without delaying a fetch for another
 * generation, such as a real rotation.
 */
export class KeyRing {
  #keys: VerifyingKey[];
  readonly #imported = new Map<number, Promise<CryptoKey>>();
  readonly #source: SigningKeySource;
  readonly #logger: Logger;
  /** Generations a fetch missed, with when (`performance.now()`). */
  #misses: Array<{ generation: number; at: number }> = [];
  #refetching: Promise<void> | undefined;

  constructor(source: SigningKeySource, keys: VerifyingKey[], logger: Logger) {
    this.#source = source;
    this.#keys = keys;
    this.#logger = logger;
  }

  /** The key of `generation`, fetching the keys when it is newer than every known one. */
  async key(generation: number): Promise<CryptoKey | undefined> {
    let found = this.#find(generation);
    // Two fetches that ended after this hello arrived and did not bring the key end the
    // wait. (One may have been answered just before a rotation.)
    for (let fetches = 0; !found && fetches < 2 && this.#worthFetching(generation); fetches += 1) {
      await this.#refetch(generation);
      found = this.#find(generation);
    }
    if (!found) {
      return undefined;
    }
    let imported = this.#imported.get(generation);
    if (!imported) {
      imported = crypto.subtle.importKey(
        'raw',
        new Uint8Array(found.publicKey),
        { name: 'Ed25519' },
        false,
        ['verify'],
      );
      this.#imported.set(generation, imported);
      // A key the runtime refuses is not cached, so a later refetch can replace it.
      imported.catch(() => this.#imported.delete(generation));
    }
    return imported;
  }

  #find(generation: number): VerifyingKey | undefined {
    return this.#keys.find((key) => key.generation === generation);
  }

  /** Whether `generation` is newer than every known key and was not missed recently. */
  #worthFetching(generation: number): boolean {
    const newest = Math.max(0, ...this.#keys.map((key) => key.generation));
    const now = performance.now();
    const missed = this.#misses.some(
      (miss) => miss.generation === generation && now - miss.at < REFETCH_INTERVAL_MS,
    );
    return generation > newest && !missed;
  }

  /**
   * Fetches `GET /signing-keys` for `generation`, or waits for the fetch already running,
   * and remembers `generation` as missed when the answer does not have it.
   */
  async #refetch(generation: number): Promise<void> {
    if (this.#refetching) {
      return this.#refetching;
    }
    this.#refetching = (async () => {
      try {
        const keys = parseKeys(await this.#source.signingKeys());
        this.#keys = keys;
        this.#imported.clear();
      } catch (error) {
        this.#logger.warn(`could not refetch Vanguard's signing keys: ${describe(error)}`, {
          event: 'sdk.keys_refetch_failed',
        });
      } finally {
        const now = performance.now();
        this.#misses = this.#misses.filter((miss) => now - miss.at < REFETCH_INTERVAL_MS);
        if (!this.#find(generation)) {
          if (this.#misses.length >= MAX_MISSES) {
            this.#misses.shift();
          }
          this.#misses.push({ generation, at: now });
        }
        this.#refetching = undefined;
      }
    })();
    return this.#refetching;
  }
}
