// Per-request facts Vanguard sets as plain headers, and the verified hello of the
// connection a request arrived on.

import type { ConnectionHello } from './hello.js';

/** The `vanguard-*` request headers Vanguard sets on every forward. */
export const GATEWAY_HEADERS = {
  clientIp: 'vanguard-client-ip',
  requestId: 'vanguard-request-id',
  route: 'vanguard-route',
  listener: 'vanguard-listener',
} as const;

/**
 * What Vanguard says about one request. Vanguard removes every `vanguard-*` header a client
 * sends and sets these as the last change to the request head, so on a hello-verified
 * connection they are Vanguard's. Absent on middleware callbacks, whose body carries the
 * same facts.
 */
export interface GatewayFacts {
  /** The client IP Vanguard resolved (the peer, or from a trusted proxy's `X-Forwarded-For`). */
  readonly clientIp: string | undefined;
  /** Vanguard's 32-hex request ID, logged as `request_id`, for joining logs. */
  readonly requestId: string | undefined;
  /** The name of the route that matched. */
  readonly route: string | undefined;
  /** The configured proxy port-group name used for this request. */
  readonly listener: string | undefined;
}

/** A request served on a hello-verified connection. */
export interface VanguardRequestInfo {
  readonly hello: ConnectionHello;
  readonly facts: GatewayFacts;
}

type HeaderSource =
  { get(name: string): string | null } | Record<string, string | string[] | undefined>;

/** Reads the gateway headers from a Web `Headers` or a Node `IncomingHttpHeaders` object. */
export function gatewayFacts(headers: HeaderSource): GatewayFacts {
  const read = (name: string): string | undefined => {
    if (typeof headers.get === 'function') {
      return (headers as { get(name: string): string | null }).get(name) ?? undefined;
    }
    const value = (headers as Record<string, string | string[] | undefined>)[name];
    return Array.isArray(value) ? value[0] : value;
  };
  return Object.freeze({
    clientIp: read(GATEWAY_HEADERS.clientIp),
    requestId: read(GATEWAY_HEADERS.requestId),
    route: read(GATEWAY_HEADERS.route),
    listener: read(GATEWAY_HEADERS.listener),
  });
}

const hellos = new WeakMap<object, ConnectionHello>();

/**
 * The verified hello of the connection `request` arrived on: a Web `Request` the Deno or
 * Bun adapter served, or a Node request that passed `requireHello`. `undefined` for anything
 * else, which must be refused.
 */
export function helloOf(request: object): ConnectionHello | undefined {
  return hellos.get(request);
}

/** @internal Records the hello of a request or connection object. */
export function attachHello(target: object, hello: ConnectionHello): void {
  hellos.set(target, hello);
}
