// The gateway's public signing keys as a verifier holds them, refetched from admin when a
// connection hello names a generation the verifier does not know.

import type { GatewayPublicKey } from './admin.js';
import { describe } from './admin.js';
import { VanguardError } from './errors.js';
import type { Logger } from './log.js';

/** A WebCrypto key, named without relying on DOM or runtime-specific global types. */
type CryptoKey = Awaited<ReturnType<typeof crypto.subtle.importKey>>;

/** At most one key refetch per verifier in this interval. */
export const REFETCH_INTERVAL_MS = 30_000;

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

/** The public keys a verifier knows, refetched from admin for an unknown generation. */
export class KeyRing {
  #keys: VerifyingKey[];
  readonly #imported = new Map<number, Promise<CryptoKey>>();
  readonly #source: SigningKeySource;
  readonly #logger: Logger;
  #nextRefetch = 0;
  #refetching: Promise<void> | undefined;

  constructor(source: SigningKeySource, keys: VerifyingKey[], logger: Logger) {
    this.#source = source;
    this.#keys = keys;
    this.#logger = logger;
  }

  /** The key of `generation`, refetching the keys once (rate-limited) when it is unknown. */
  async key(generation: number): Promise<CryptoKey | undefined> {
    let found = this.#find(generation);
    if (!found) {
      await this.#refetch();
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

  /**
   * Fetches `GET /signing-keys` unless a fetch ran within the refetch interval. Callers
   * that arrive while a fetch is running wait for it.
   */
  async #refetch(): Promise<void> {
    if (this.#refetching) {
      return this.#refetching;
    }
    const now = performance.now();
    if (now < this.#nextRefetch) {
      return;
    }
    this.#nextRefetch = now + REFETCH_INTERVAL_MS;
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
        this.#refetching = undefined;
      }
    })();
    return this.#refetching;
  }
}
