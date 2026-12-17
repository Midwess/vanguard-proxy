/**
 * Serving Vanguard's connections on Deno: `Deno.listen` accepts, the SDK reads and verifies
 * each connection's hello with exact-size reads (never past it), and `Deno.serveHttp`
 * serves HTTP/1.1 on the verified connection with a fetch-style handler. Every request the
 * handler sees arrived on a verified connection; `helloOf(request)` and the handler's
 * second argument carry the hello and the gateway facts.
 *
 * `Deno.serveHttp` is marked deprecated in Deno's documentation in favour of `Deno.serve`,
 * which cannot serve a connection accepted elsewhere; it is present and working in Deno 2.
 */

import { attachHello, gatewayFacts, type VanguardRequestInfo } from '../facts.js';
import { announcedLength, HelloError, type HelloVerifier, PreambleReader } from '../hello.js';
import type { Endpoint } from '../ip.js';
import type { Logger } from '../log.js';
import { Refusals } from '../refusals.js';

export type { VanguardRequestInfo } from '../facts.js';

/** Connections whose hello is still being read, at most. */
export const MAX_PENDING_HELLOS = 1024;

interface DenoNetAddr {
  transport: string;
  hostname: string;
  port: number;
}

interface DenoConn {
  readonly localAddr: DenoNetAddr;
  readonly remoteAddr: DenoNetAddr;
  read(buffer: Uint8Array): Promise<number | null>;
  close(): void;
  setNoDelay?(noDelay?: boolean): void;
}

interface DenoListener extends AsyncIterable<DenoConn> {
  readonly addr: DenoNetAddr;
  close(): void;
}

interface DenoRequestEvent {
  readonly request: Request;
  respondWith(response: Response | Promise<Response>): Promise<void>;
}

interface DenoHttpConn extends AsyncIterable<DenoRequestEvent> {
  close(): void;
}

interface DenoNamespace {
  listen(options: { port: number; hostname?: string; transport?: 'tcp' }): DenoListener;
  serveHttp?(conn: DenoConn): DenoHttpConn;
}

function deno(): DenoNamespace {
  const found = (globalThis as { Deno?: DenoNamespace }).Deno;
  if (!found) {
    throw new Error('@midwess/vanguard-sdk/deno runs on Deno; use /node on Node.js or /bun on Bun');
  }
  return found;
}

/** A fetch-style handler for requests on verified connections. */
export type VanguardHandler = (
  request: Request,
  info: VanguardRequestInfo,
) => Response | Promise<Response>;

export interface DenoServeOptions {
  /** 0 picks a free port. */
  port: number;
  /** All interfaces when absent. */
  hostname?: string;
  /** Connections whose hello is still being read, at most; `MAX_PENDING_HELLOS` by default. */
  maxPendingHellos?: number;
  /** The verifier's logger by default. */
  logger?: Logger;
}

/** A running server for Vanguard's connections. */
export interface VanguardDenoServer {
  readonly address: Endpoint;
  /** Connections closed because their hello was missing or invalid, since the start. */
  readonly refused: number;
  /** Stops accepting and closes every connection. */
  close(): Promise<void>;
}

/**
 * Serves `handler` on the verified connections of a new listener. HTTP/1.1, the protocol
 * Vanguard uses for `http` replicas; h2c (for `grpc` replicas) is not available on Deno.
 */
export function serve(
  verifier: HelloVerifier,
  handler: VanguardHandler,
  options: DenoServeOptions,
): VanguardDenoServer {
  const runtime = deno();
  const serveHttp = runtime.serveHttp?.bind(runtime);
  if (!serveHttp) {
    throw new Error('this Deno has no Deno.serveHttp, which serving a verified connection needs');
  }
  const logger = options.logger ?? verifier.logger;
  const maxPending = options.maxPendingHellos ?? MAX_PENDING_HELLOS;
  const refusals = new Refusals(logger);
  const listener = runtime.listen({
    port: options.port,
    transport: 'tcp',
    ...(options.hostname === undefined ? {} : { hostname: options.hostname }),
  });
  const open = new Set<DenoConn>();
  let pending = 0;
  let closing = false;

  const accept = async (conn: DenoConn) => {
    const peer = { address: conn.remoteAddr.hostname, port: conn.remoteAddr.port };
    const local = { address: conn.localAddr.hostname, port: conn.localAddr.port };
    if (pending >= maxPending) {
      refusals.record(HelloError.overloaded(), peer);
      conn.close();
      return;
    }
    pending += 1;
    open.add(conn);
    conn.setNoDelay?.(true);
    let timedOut = false;
    const timer = setTimeout(() => {
      timedOut = true;
      close(conn);
    }, verifier.timeoutMs);
    let hello: Awaited<ReturnType<HelloVerifier['verify']>>;
    try {
      // The reader checks the PROXY v2 signature and the announced length.
      const reader = new PreambleReader();
      const header = await readExact(conn, 16);
      const complete =
        reader.push(header) ??
        reader.push(await readExact(conn, (announcedLength(header) ?? 16) - 16));
      if (!complete) {
        throw HelloError.closed();
      }
      hello = await verifier.verify(complete.preamble, peer, local);
    } catch (error) {
      clearTimeout(timer);
      pending -= 1;
      open.delete(conn);
      close(conn);
      const refusal = timedOut
        ? HelloError.timeout(verifier.timeoutMs)
        : error instanceof HelloError
          ? error
          : HelloError.io(error);
      refusals.record(refusal, peer);
      return;
    }
    clearTimeout(timer);
    pending -= 1;
    const facts = (request: Request) => ({ hello, facts: gatewayFacts(request.headers) });
    try {
      for await (const event of serveHttp(conn)) {
        attachHello(event.request, hello);
        const response = (async () => {
          try {
            return await handler(event.request, facts(event.request));
          } catch (error) {
            logger.error('a request handler failed', {
              event: 'sdk.handler_failed',
              error: error instanceof Error ? error.message : String(error),
            });
            return new Response(null, { status: 500 });
          }
        })();
        event.respondWith(response).catch(() => {});
      }
    } catch {
      // The connection ended.
    } finally {
      open.delete(conn);
      close(conn);
    }
  };

  const accepting = (async () => {
    try {
      for await (const conn of listener) {
        void accept(conn);
      }
    } catch (error) {
      if (!closing) {
        logger.error('the Vanguard listener failed', {
          event: 'sdk.accept_failed',
          error: error instanceof Error ? error.message : String(error),
        });
      }
    }
  })();

  return {
    address: { address: listener.addr.hostname, port: listener.addr.port },
    get refused() {
      return refusals.total;
    },
    async close() {
      closing = true;
      try {
        listener.close();
      } catch {
        // Already closed.
      }
      for (const conn of open) {
        close(conn);
      }
      await accepting;
    },
  };
}

function close(conn: DenoConn): void {
  try {
    conn.close();
  } catch {
    // Already closed.
  }
}

/** Reads exactly `length` bytes: a `Deno.Conn` read never fills more than the buffer given. */
async function readExact(conn: DenoConn, length: number): Promise<Uint8Array> {
  const buffer = new Uint8Array(length);
  let filled = 0;
  while (filled < length) {
    const read = await conn.read(buffer.subarray(filled));
    if (read === null) {
      throw HelloError.closed();
    }
    filled += read;
  }
  return buffer;
}
