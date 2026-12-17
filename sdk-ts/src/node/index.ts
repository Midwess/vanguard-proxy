/**
 * Serving Vanguard's connections on Node.js (and Bun's Node compatibility): a listener that
 * hands on only connections whose connection hello passed, `serve` for any `node:http`
 * request listener (Express, Koa's `app.callback()`, Hono's `getRequestListener`, ...),
 * `serveH2c` for HTTP/2 without TLS, and `requireHello`, which answers `403` to any request
 * that did not arrive on a verified connection.
 *
 * On Node.js each verified socket is handed to the HTTP server with
 * `server.emit('connection', socket)`. Bun's HTTP servers do not take sockets accepted
 * elsewhere, so on Bun verified connections are relayed over loopback to an internal
 * server bound to `127.0.0.1` (see `README.md`, "Runtimes").
 */

import http from 'node:http';
import http2 from 'node:http2';
import type net from 'node:net';
import { Duplex } from 'node:stream';
import { attachHello, type GatewayFacts, gatewayFacts, helloOf } from '../facts.js';
import type { ConnectionHello, HelloVerifier } from '../hello.js';
import type { Endpoint } from '../ip.js';
import type { Logger } from '../log.js';
import { answerCallback, MAX_CALLBACK_BYTES, type MiddlewareHandler } from '../middleware.js';
import { bridgedHello, LoopbackBridge } from './bridge.js';
import { VanguardListener, type VanguardListenerOptions } from './listener.js';

export type { VanguardListenerOptions, VerifiedConnectionHandler } from './listener.js';
export { endpoints, MAX_PENDING_HELLOS, VanguardListener } from './listener.js';

/** What `requireHello` attaches to a request it lets through, as `req.vanguard`. */
export interface VanguardRequest {
  readonly hello: ConnectionHello;
  readonly facts: GatewayFacts;
}

declare module 'node:http' {
  interface IncomingMessage {
    /** Set by `requireHello` on requests that arrived on a hello-verified connection. */
    vanguard?: VanguardRequest;
  }
}

declare module 'node:http2' {
  interface Http2ServerRequest {
    /** Set by `requireHello` on requests that arrived on a hello-verified connection. */
    vanguard?: VanguardRequest;
  }
}

type NodeRequest = http.IncomingMessage | http2.Http2ServerRequest;
type NodeResponse = http.ServerResponse | http2.Http2ServerResponse;

const isBun = typeof (globalThis as { Bun?: unknown }).Bun !== 'undefined';

/**
 * The verified hello of the connection `request` arrived on, or `undefined`. Works for
 * `node:http` and `node:http2` requests served by `serve`/`serveH2c` (or a
 * `VanguardListener` the app attached itself).
 */
export function vanguardHello(request: NodeRequest): ConnectionHello | undefined {
  const found = helloOf(request);
  if (found) {
    return found;
  }
  const socket = request.socket as net.Socket | undefined;
  const session = (request as { stream?: { session?: object } }).stream?.session;
  return (
    (socket && helloOf(socket)) ?? (session && helloOf(session)) ?? (socket && bridgedHello(socket))
  );
}

/** The hello and gateway facts of a request that passed `requireHello`. */
export function vanguardOf(request: NodeRequest): VanguardRequest | undefined {
  return request.vanguard;
}

function admit(request: NodeRequest, logger: Logger | undefined): VanguardRequest | undefined {
  const hello = vanguardHello(request);
  if (!hello) {
    logger?.warn('refused a request that did not arrive on a verified Vanguard connection', {
      event: 'sdk.request_refused',
      path: request.url,
    });
    return undefined;
  }
  const info: VanguardRequest = Object.freeze({ hello, facts: gatewayFacts(request.headers) });
  attachHello(request, hello);
  request.vanguard = info;
  return info;
}

function forbid(response: NodeResponse): void {
  response.statusCode = 403;
  response.end();
}

/**
 * Wraps a request listener so it runs only for requests that arrived on a hello-verified
 * connection, with `req.vanguard` set; any other request is answered `403` with an empty
 * body, so a handler attached to a plain server by mistake fails closed. `serve` and
 * `serveH2c` apply it.
 */
export function requireHello<Request extends NodeRequest, Response extends NodeResponse>(
  handler: (request: Request, response: Response) => void,
  logger?: Logger,
): (request: Request, response: Response) => void {
  return (request, response) => {
    if (admit(request, logger)) {
      handler(request, response);
    } else {
      forbid(response);
    }
  };
}

/** `requireHello` as Express/Connect middleware: `app.use(helloGuard())`. */
export function helloGuard(
  logger?: Logger,
): (request: NodeRequest, response: NodeResponse, next: (error?: unknown) => void) => void {
  return (request, response, next) => {
    if (admit(request, logger)) {
      next();
    } else {
      forbid(response);
    }
  };
}

export interface ServeOptions extends VanguardListenerOptions {
  /** 0 picks a free port. */
  port: number;
  /** All interfaces when absent. */
  host?: string;
  /** How long `close` lets requests in flight finish before closing their connections; 10 s. */
  shutdownGraceMs?: number;
}

/** A running server for Vanguard's connections. */
export interface VanguardServer {
  /** Where the listener is bound. */
  readonly address: Endpoint;
  readonly listener: VanguardListener;
  /** Connections closed because their hello was missing or invalid, since the start. */
  readonly refused: number;
  /**
   * Stops accepting, lets requests in flight finish (up to `shutdownGraceMs`), then closes
   * every connection.
   */
  close(): Promise<void>;
}

/** Tracks connections and requests in flight, for a graceful close. */
class Connections {
  readonly #sockets = new Map<net.Socket, number>();
  #closing = false;
  #drained: (() => void) | undefined;

  add(socket: net.Socket): void {
    this.#sockets.set(socket, 0);
    socket.once('close', () => {
      this.#sockets.delete(socket);
      this.#check();
    });
  }

  /** Counts a request on its connection until its response is done. */
  track(request: NodeRequest, response: NodeResponse): void {
    const socket = request.socket as net.Socket;
    if (!this.#sockets.has(socket)) {
      return;
    }
    this.#sockets.set(socket, (this.#sockets.get(socket) ?? 0) + 1);
    if (this.#closing && 'setHeader' in response && !response.headersSent) {
      (response as http.ServerResponse).setHeader('connection', 'close');
    }
    let done = false;
    const finish = () => {
      if (done) {
        return;
      }
      done = true;
      const left = (this.#sockets.get(socket) ?? 1) - 1;
      this.#sockets.set(socket, left);
      if (this.#closing && left === 0) {
        socket.end();
      }
    };
    response.once('finish', finish);
    response.once('close', finish);
  }

  /** Ends idle connections now, and the rest when their last request is done or after `graceMs`. */
  async close(graceMs: number): Promise<void> {
    this.#closing = true;
    for (const [socket, inFlight] of this.#sockets) {
      if (inFlight === 0) {
        socket.end();
      }
    }
    const drained = new Promise<void>((resolve) => {
      this.#drained = resolve;
    });
    this.#check();
    let timer: ReturnType<typeof setTimeout> | undefined;
    await Promise.race([
      drained,
      new Promise<void>((resolve) => {
        timer = setTimeout(resolve, graceMs);
      }),
    ]);
    clearTimeout(timer);
    for (const socket of this.#sockets.keys()) {
      socket.destroy();
    }
  }

  #check(): void {
    if (this.#closing && this.#sockets.size === 0) {
      this.#drained?.();
    }
  }
}

/**
 * Serves `handler` (any `node:http` request listener, such as an Express app) on the
 * verified connections of a new listener bound to `options.port`. HTTP/1.1, the protocol
 * Vanguard uses for `http` replicas. Every request runs behind `requireHello`, so it carries
 * `req.vanguard`. Serve health checks that do not come through Vanguard on another port.
 */
export async function serve(
  verifier: HelloVerifier,
  handler: http.RequestListener,
  options: ServeOptions,
): Promise<VanguardServer> {
  const logger = options.logger ?? verifier.logger;
  const connections = new Connections();
  const guarded = requireHello<http.IncomingMessage, http.ServerResponse>((request, response) => {
    connections.track(request, response);
    handler(request, response);
  }, logger);
  const server = http.createServer(guarded);
  return start(verifier, server, connections, options, (socket, hello) => {
    attachHello(socket, hello);
    server.emit('connection', socket);
    socket.resume();
  });
}

/** An HTTP/2 compatibility-API request listener. */
export type Http2RequestListener = (
  request: http2.Http2ServerRequest,
  response: http2.Http2ServerResponse,
) => void;

/**
 * Like `serve`, for HTTP/2 without TLS (h2c with prior knowledge): the protocol Vanguard
 * uses for `grpc` replicas and for middleware callbacks to them. `handler` uses
 * `node:http2`'s compatibility API.
 */
export async function serveH2c(
  verifier: HelloVerifier,
  handler: Http2RequestListener,
  options: ServeOptions,
): Promise<VanguardServer> {
  const logger = options.logger ?? verifier.logger;
  const connections = new Connections();
  const guarded = requireHello<http2.Http2ServerRequest, http2.Http2ServerResponse>(
    (request, response) => {
      connections.track(request, response);
      handler(request, response);
    },
    logger,
  );
  const server = http2.createServer(guarded);
  // The session is created synchronously while the connection is emitted.
  let emitting: ConnectionHello | undefined;
  server.on('session', (session) => {
    if (emitting) {
      attachHello(session, emitting);
    }
  });
  return start(verifier, server, connections, options, (socket, hello) => {
    attachHello(socket, hello);
    // The native HTTP/2 reader skips bytes already in the socket's JavaScript buffer.
    // Use a stream adapter when the listener read HTTP/2 bytes along with the hello.
    const stream = socket.readableLength
      ? Duplex.from({ readable: socket, writable: socket })
      : socket;
    emitting = hello;
    try {
      server.emit('connection', stream);
    } finally {
      emitting = undefined;
    }
    if (stream === socket) {
      socket.resume();
    }
  });
}

async function start(
  verifier: HelloVerifier,
  server: http.Server | http2.Http2Server,
  connections: Connections,
  options: ServeOptions,
  emit: (socket: net.Socket, hello: ConnectionHello) => void,
): Promise<VanguardServer> {
  const graceMs = options.shutdownGraceMs ?? 10_000;
  if (isBun) {
    return startBridged(verifier, server, connections, options, graceMs);
  }
  const listener = new VanguardListener(
    verifier,
    (socket, hello) => {
      connections.add(socket);
      emit(socket, hello);
    },
    options,
  );
  const address = await listener.listen(options.port, options.host);
  return {
    address,
    listener,
    get refused() {
      return listener.refused;
    },
    async close() {
      await listener.close();
      await connections.close(graceMs);
    },
  };
}

/** Bun: relays verified connections to `server` bound on loopback. */
async function startBridged(
  verifier: HelloVerifier,
  server: http.Server | http2.Http2Server,
  connections: Connections,
  options: ServeOptions,
  graceMs: number,
): Promise<VanguardServer> {
  server.on('connection', (socket: net.Socket) => connections.add(socket));
  const internalPort = await new Promise<number>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      server.off('error', reject);
      const address = server.address();
      if (address === null || typeof address === 'string') {
        reject(new Error('the internal server is not bound to a TCP port'));
        return;
      }
      resolve(address.port);
    });
  });
  const bridge = new LoopbackBridge(internalPort, options.logger ?? verifier.logger);
  const listener = new VanguardListener(
    verifier,
    (socket, hello) => bridge.attach(socket, hello),
    options,
  );
  const address = await listener.listen(options.port, options.host);
  return {
    address,
    listener,
    get refused() {
      return listener.refused;
    },
    async close() {
      // The listener's close waits for every connection it accepted, and Vanguard keeps
      // pooled ones open: end them, then wait.
      const closed = listener.close();
      server.close();
      await connections.close(graceMs);
      bridge.close();
      await closed;
    },
  };
}

/**
 * A `node:http` request listener serving one named middleware's callbacks. Mount it for
 * `POST` at the middleware's path (`/_vanguard/middleware/{name}` by default) in the app
 * served by `serve` with the same verifier, for example
 * `app.post('/_vanguard/middleware/auth', middlewareCallback(verifier, handler))`.
 * The callback runs only on a verified connection and for a middleware the hello's service
 * version provides; anything else answers `401`.
 */
export function middlewareCallback(
  verifier: HelloVerifier,
  handler: MiddlewareHandler,
): (request: NodeRequest, response: NodeResponse) => void {
  return (request, response) => {
    void (async () => {
      if (request.method !== 'POST') {
        response.statusCode = 405;
        (response as http.ServerResponse).setHeader('allow', 'POST');
        response.end();
        return;
      }
      const body = await readBody(request);
      const answer = await answerCallback(
        verifier,
        vanguardHello(request),
        body,
        handler,
        request.url ?? '/',
      );
      response.statusCode = answer.status;
      if (answer.body !== undefined) {
        (response as http.ServerResponse).setHeader('content-type', 'application/json');
      }
      response.end(answer.body ?? '');
    })().catch((error: unknown) => {
      verifier.logger.error('a middleware callback failed', {
        event: 'sdk.callback_failed',
        error: error instanceof Error ? error.message : String(error),
      });
      if (!response.headersSent) {
        response.statusCode = 500;
      }
      response.end();
    });
  };
}

/**
 * The request body up to `MAX_CALLBACK_BYTES`, or `undefined` when longer. A body an
 * earlier middleware already parsed (such as `express.json()`) is serialized again.
 */
async function readBody(request: NodeRequest): Promise<Uint8Array | undefined> {
  const parsed = (request as { body?: unknown }).body;
  if (parsed !== undefined && request.readableEnded) {
    const text = typeof parsed === 'string' ? parsed : JSON.stringify(parsed);
    const bytes = new TextEncoder().encode(text);
    return bytes.length > MAX_CALLBACK_BYTES ? undefined : bytes;
  }
  const chunks: Buffer[] = [];
  let length = 0;
  for await (const chunk of request as AsyncIterable<Buffer>) {
    length += chunk.length;
    if (length > MAX_CALLBACK_BYTES) {
      return undefined;
    }
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
}
