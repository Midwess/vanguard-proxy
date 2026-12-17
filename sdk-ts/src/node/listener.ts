// The accept loop for Node.js and Bun (through `node:net`): every connection's hello is
// read and verified before anything else sees the socket.

import net from 'node:net';
import { type ConnectionHello, HelloError, type HelloVerifier, PreambleReader } from '../hello.js';
import type { Endpoint } from '../ip.js';
import type { Logger } from '../log.js';
import { Refusals } from '../refusals.js';

/** Connections whose hello is still being read, at most. Beyond this a new connection is refused at once. */
export const MAX_PENDING_HELLOS = 1024;
/**
 * How long a refused connection is kept open, reading and dropping what the peer still
 * sends, so it closes after the refusal with a FIN rather than a reset that could overtake it.
 */
export const REFUSAL_LINGER_MS = 500;

/**
 * Writes `error`'s refusal, ends the write side, and destroys the socket once the peer
 * closes or `REFUSAL_LINGER_MS` passed. A peer that already left is destroyed at once.
 */
export function refuse(socket: net.Socket, error: HelloError): void {
  // Keep a listener so a late socket error is not an uncaught exception.
  socket.on('error', () => {});
  const refusal = error.refusal();
  if (!refusal || socket.destroyed) {
    socket.destroy();
    return;
  }
  const timer = setTimeout(() => socket.destroy(), REFUSAL_LINGER_MS);
  socket.once('close', () => clearTimeout(timer));
  socket.on('data', () => {});
  socket.once('end', () => socket.destroy());
  socket.resume();
  socket.end(refusal);
}

export interface VanguardListenerOptions {
  /** Connections whose hello is still being read, at most; `MAX_PENDING_HELLOS` by default. */
  maxPendingHellos?: number;
  /** The verifier's logger by default. */
  logger?: Logger;
}

/**
 * Receives each connection whose hello passed. The socket is paused and positioned at its
 * first byte after the hello (bytes already read are put back with `unshift`); attach it
 * to an HTTP server or resume it.
 */
export type VerifiedConnectionHandler = (socket: net.Socket, hello: ConnectionHello) => void;

/** Where a socket is connected, when the runtime still knows. */
export function endpoints(socket: net.Socket): { peer: Endpoint; local: Endpoint } | undefined {
  const { remoteAddress, remotePort, localAddress, localPort } = socket;
  if (
    remoteAddress === undefined ||
    remotePort === undefined ||
    localAddress === undefined ||
    localPort === undefined
  ) {
    return undefined;
  }
  return {
    peer: { address: remoteAddress, port: remotePort },
    local: { address: localAddress, port: localPort },
  };
}

/**
 * A TCP listener that hands on only connections whose connection hello passed. It owns the
 * accept loop: every connection's hello is read and verified on its own, so a slow or
 * hostile peer never delays the others; a connection that fails is closed inside the
 * listener, counted, and logged (at most one line a second).
 */
export class VanguardListener {
  readonly server: net.Server;
  readonly #verifier: HelloVerifier;
  readonly #handler: VerifiedConnectionHandler;
  readonly #maxPending: number;
  readonly #refusals: Refusals;
  readonly #pending = new Set<net.Socket>();

  constructor(
    verifier: HelloVerifier,
    handler: VerifiedConnectionHandler,
    options: VanguardListenerOptions = {},
  ) {
    this.#verifier = verifier;
    this.#handler = handler;
    this.#maxPending = options.maxPendingHellos ?? MAX_PENDING_HELLOS;
    this.#refusals = new Refusals(options.logger ?? verifier.logger);
    this.server = net.createServer((socket) => this.#accept(socket));
    this.server.on('error', (error) => {
      (options.logger ?? verifier.logger).error('the Vanguard listener failed', {
        event: 'sdk.accept_failed',
        error: error.message,
      });
    });
  }

  /** Binds `host:port` (port 0 picks a free one) and starts accepting. */
  listen(port: number, host?: string): Promise<Endpoint> {
    return new Promise((resolve, reject) => {
      const onError = (error: Error) => reject(error);
      this.server.once('error', onError);
      this.server.listen(port, host, () => {
        this.server.off('error', onError);
        resolve(this.address());
      });
    });
  }

  /** The bound address. */
  address(): Endpoint {
    const address = this.server.address();
    if (address === null || typeof address === 'string') {
      throw new Error('the Vanguard listener is not bound to a TCP port');
    }
    return { address: address.address, port: address.port };
  }

  /** Connections closed because their hello was missing or invalid, since the start. */
  get refused(): number {
    return this.#refusals.total;
  }

  /** Stops accepting and closes connections still waiting for their hello. */
  close(): Promise<void> {
    for (const socket of this.#pending) {
      socket.destroy();
    }
    return new Promise((resolve) => {
      this.server.close(() => resolve());
    });
  }

  #accept(socket: net.Socket): void {
    const where = endpoints(socket);
    if (!where) {
      socket.destroy();
      return;
    }
    if (this.#pending.size >= this.#maxPending) {
      const overloaded = HelloError.overloaded();
      this.#refusals.record(overloaded, where.peer);
      refuse(socket, overloaded);
      return;
    }
    this.#pending.add(socket);
    socket.setNoDelay(true);
    const reader = new PreambleReader();
    const timeoutMs = this.#verifier.timeoutMs;
    let settled = false;

    const detach = () => {
      clearTimeout(timer);
      socket.off('data', onData);
      socket.off('end', onEnd);
      socket.off('close', onEnd);
      socket.off('error', onError);
      this.#pending.delete(socket);
    };
    const fail = (error: unknown) => {
      if (settled) {
        return;
      }
      settled = true;
      detach();
      const refusal =
        error instanceof HelloError
          ? error
          : new HelloError('io', `verifying the connection hello failed: ${String(error)}`);
      refuse(socket, refusal);
      this.#refusals.record(refusal, where.peer);
    };
    const onData = (chunk: Buffer) => {
      let complete: ReturnType<PreambleReader['push']>;
      try {
        complete = reader.push(chunk);
      } catch (error) {
        fail(error);
        return;
      }
      if (!complete) {
        return;
      }
      socket.pause();
      socket.off('data', onData);
      const { preamble, rest } = complete;
      this.#verifier.verify(preamble, where.peer, where.local).then(
        (hello) => {
          if (settled) {
            return;
          }
          settled = true;
          detach();
          if (rest.length > 0) {
            socket.unshift(Buffer.from(rest.buffer, rest.byteOffset, rest.byteLength));
          }
          this.#handler(socket, hello);
        },
        (error: unknown) => fail(error),
      );
    };
    const onEnd = () => fail(HelloError.closed());
    const onError = (error: Error) => fail(HelloError.io(error));
    const timer = setTimeout(() => fail(HelloError.timeout(timeoutMs)), timeoutMs);
    socket.on('data', onData);
    socket.on('end', onEnd);
    socket.on('close', onEnd);
    socket.on('error', onError);
  }
}
