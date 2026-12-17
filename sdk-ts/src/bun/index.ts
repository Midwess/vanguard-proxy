/**
 * Serving Vanguard's connections on Bun with a fetch-style handler (`Bun.serve`, Hono,
 * Elysia's `fetch`, ...). Bun's servers cannot take a socket accepted elsewhere, so the
 * SDK accepts with `node:net`, verifies each connection's hello, and relays verified
 * connections over loopback to an internal `Bun.serve` bound to `127.0.0.1` on a random
 * port. The internal server serves a request only when its peer is a live relay, so a
 * local process that connects to it directly gets `403`. For `node:http` handlers on Bun
 * (Express), use `@midwess/vanguard-sdk/node`, which relays the same way.
 */

import { attachHello, gatewayFacts, type VanguardRequestInfo } from '../facts.js';
import type { HelloVerifier } from '../hello.js';
import type { Endpoint } from '../ip.js';
import type { Logger } from '../log.js';
import { bridgedHello, LoopbackBridge } from '../node/bridge.js';
import { VanguardListener } from '../node/listener.js';

export type { VanguardRequestInfo } from '../facts.js';
export { MAX_PENDING_HELLOS } from '../node/listener.js';

interface BunServer {
  readonly port: number;
  requestIP(request: Request): { address: string; port: number } | null;
  stop(closeActiveConnections?: boolean): Promise<void> | void;
}

interface BunNamespace {
  serve(options: {
    hostname: string;
    port: number;
    fetch(request: Request, server: BunServer): Response | Promise<Response>;
    error?(error: Error): Response | Promise<Response>;
  }): BunServer;
}

function bun(): BunNamespace {
  const found = (globalThis as { Bun?: BunNamespace }).Bun;
  if (!found) {
    throw new Error('@midwess/vanguard-sdk/bun runs on Bun; use /node on Node.js or /deno on Deno');
  }
  return found;
}

/** A fetch-style handler for requests on verified connections. */
export type VanguardHandler = (
  request: Request,
  info: VanguardRequestInfo,
) => Response | Promise<Response>;

export interface BunServeOptions {
  /** 0 picks a free port. */
  port: number;
  /** All interfaces when absent. */
  hostname?: string;
  /** Connections whose hello is still being read, at most. */
  maxPendingHellos?: number;
  /** The verifier's logger by default. */
  logger?: Logger;
}

/** A running server for Vanguard's connections. */
export interface VanguardBunServer {
  readonly address: Endpoint;
  /** Connections closed because their hello was missing or invalid, since the start. */
  readonly refused: number;
  /** Stops accepting and closes every connection. */
  close(): Promise<void>;
}

/**
 * Serves `handler` on the verified connections of a new listener. HTTP/1.1, the protocol
 * Vanguard uses for `http` replicas.
 */
export async function serve(
  verifier: HelloVerifier,
  handler: VanguardHandler,
  options: BunServeOptions,
): Promise<VanguardBunServer> {
  const logger = options.logger ?? verifier.logger;
  const internal = bun().serve({
    hostname: '127.0.0.1',
    port: 0,
    async fetch(request, server) {
      const peer = server.requestIP(request);
      const hello =
        peer &&
        bridgedHello({
          localPort: server.port,
          remoteAddress: peer.address,
          remotePort: peer.port,
        });
      if (!hello) {
        logger.warn('refused a request that did not arrive on a verified Vanguard connection', {
          event: 'sdk.request_refused',
          path: new URL(request.url).pathname,
        });
        return new Response(null, { status: 403 });
      }
      attachHello(request, hello);
      return handler(request, { hello, facts: gatewayFacts(request.headers) });
    },
    error(error) {
      logger.error('a request handler failed', {
        event: 'sdk.handler_failed',
        error: error.message,
      });
      return new Response(null, { status: 500 });
    },
  });
  const bridge = new LoopbackBridge(internal.port, logger);
  const listener = new VanguardListener(verifier, (socket, hello) => bridge.attach(socket, hello), {
    ...(options.maxPendingHellos === undefined
      ? {}
      : { maxPendingHellos: options.maxPendingHellos }),
    logger,
  });
  const address = await listener.listen(options.port, options.hostname);
  return {
    address,
    get refused() {
      return listener.refused;
    },
    async close() {
      // Stop accepting first, then end the relays: the listener's close waits for every
      // connection it accepted, and Vanguard keeps pooled ones open.
      const closed = listener.close();
      bridge.close();
      await closed;
      await internal.stop(true);
    },
  };
}
