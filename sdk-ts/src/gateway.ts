/**
 * Sends HTTP requests to a Vanguard proxy instance chosen by the `ProxyDirectory`.
 *
 * A request is retried on another instance only when connecting failed, so no request
 * bytes reached a proxy and a retry cannot run anything twice, whatever the method. Any
 * error after the connection was made is returned as is.
 */

import { describe } from './admin.js';
import { DiscoveryError, type ProxyDirectory, type ProxyTarget } from './directory.js';

/** The most instances one request is offered to. */
export const MAX_ATTEMPTS = 3;

/** Error codes and messages runtimes use when a TCP connection could not be made. */
const CONNECT_FAILURE =
  /ECONNREFUSED|EHOSTUNREACH|ENETUNREACH|EADDRNOTAVAIL|UND_ERR_CONNECT_TIMEOUT|ConnectionRefused|FailedToOpenSocket|ConnectTimeout|Connection refused|tcp connect error/i;

/**
 * Whether `error`, thrown by `fetch`, says the connection was never made: Node's undici
 * (`cause.code`), Bun (`code`), and Deno (`tcp connect error` in the message).
 */
export function isConnectFailure(error: unknown): boolean {
  for (let current = error, depth = 0; current && depth < 5; depth += 1) {
    const { code, message, cause } = current as {
      code?: unknown;
      message?: unknown;
      cause?: unknown;
    };
    if (
      (typeof code === 'string' && CONNECT_FAILURE.test(code)) ||
      (typeof message === 'string' && CONNECT_FAILURE.test(message))
    ) {
      return true;
    }
    current = cause;
  }
  return false;
}

export interface GatewayFetchOptions {
  /** The `fetch` to send with; the global one by default. */
  fetch?: typeof fetch;
}

/**
 * A `fetch` that sends requests through Vanguard. Only the path and query of the URL are
 * used; set `host` when the route matches on it. The body is read once up front so a
 * request can be offered to another instance after a connect failure.
 */
export class GatewayFetch {
  readonly directory: ProxyDirectory;
  readonly #fetch: typeof fetch;

  constructor(directory: ProxyDirectory, options: GatewayFetchOptions = {}) {
    this.directory = directory;
    this.#fetch = options.fetch ?? globalThis.fetch.bind(globalThis);
  }

  /** Sends the request to a proxy instance; `input` may be a path such as `/orders/7`. */
  async fetch(input: string | URL | Request, init: RequestInit = {}): Promise<Response> {
    let path: string;
    let base: RequestInit;
    if (input instanceof Request) {
      const url = new URL(input.url);
      path = `${url.pathname}${url.search}`;
      base = {
        method: input.method,
        headers: input.headers,
        body: input.body === null ? null : await input.arrayBuffer(),
        redirect: input.redirect,
        signal: input.signal,
      };
    } else {
      const url = new URL(String(input), 'http://vanguard.invalid');
      path = `${url.pathname}${url.search}`;
      base = {};
    }
    const merged: RequestInit = { ...base, ...init };
    if (merged.body instanceof ReadableStream) {
      merged.body = await new Response(merged.body).arrayBuffer();
    }
    const tried: string[] = [];
    let last: { error: unknown; target: ProxyTarget } | undefined;
    let attempts = 0;
    while (attempts < MAX_ATTEMPTS) {
      let target: ProxyTarget;
      try {
        target = await this.directory.pickExcept(tried);
      } catch (error) {
        // Every known instance refused: report the last refusal.
        if (last) {
          break;
        }
        throw error;
      }
      attempts += 1;
      try {
        return await this.#fetch(`http://${target.authority}${path}`, merged);
      } catch (error) {
        if (!isConnectFailure(error)) {
          throw new DiscoveryError(
            'request',
            `request to proxy instance failed: ${describe(error)}`,
            { cause: error },
          );
        }
        this.directory.reportFailure(target);
        if (target.id !== undefined) {
          tried.push(target.id);
        }
        last = { error, target };
      }
    }
    if (!last) {
      throw new DiscoveryError(
        'no_instance',
        'no live proxy instance is known and no fallback is configured',
      );
    }
    throw new DiscoveryError(
      'unreachable',
      `could not connect to any of ${attempts} proxy instances: ${describe(last.error)}`,
      { cause: last.error },
    );
  }
}
