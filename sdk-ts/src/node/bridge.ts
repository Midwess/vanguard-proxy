// Bun's HTTP servers cannot take a socket accepted elsewhere, so on Bun each verified
// connection is relayed over loopback to an HTTP server bound to 127.0.0.1 on a random
// port. The relay's local port identifies the verified connection: the internal server
// serves a request only when its peer is a live relay, and answers 403 otherwise.

import net from 'node:net';
import type { ConnectionHello } from '../hello.js';
import { canonicalIp, formatIp, parseIp } from '../ip.js';
import type { Logger } from '../log.js';

const LOOPBACK = '127.0.0.1';

/** Live bridges by the port of the internal server they relay to. */
const bridges = new Map<number, LoopbackBridge>();

/** The hello of the relay a request on an internal server arrived through, if any. */
export function bridgedHello(socket: {
  localPort?: number | undefined;
  remoteAddress?: string | undefined;
  remotePort?: number | undefined;
}): ConnectionHello | undefined {
  if (socket.localPort === undefined) {
    return undefined;
  }
  return bridges.get(socket.localPort)?.lookup(socket.remoteAddress, socket.remotePort);
}

function key(address: string, port: number): string | undefined {
  const bytes = parseIp(address);
  return bytes ? `${formatIp(canonicalIp(bytes))}#${port}` : undefined;
}

/** Relays verified connections to an internal server on `127.0.0.1:targetPort`. */
export class LoopbackBridge {
  readonly #targetPort: number;
  readonly #logger: Logger;
  readonly #relays = new Map<string, ConnectionHello>();
  readonly #sockets = new Set<net.Socket>();

  constructor(targetPort: number, logger: Logger) {
    this.#targetPort = targetPort;
    this.#logger = logger;
    bridges.set(targetPort, this);
  }

  /** The hello of the relay connected from `address:port`, while it is open. */
  lookup(address: string | undefined, port: number | undefined): ConnectionHello | undefined {
    if (address === undefined || port === undefined) {
      return undefined;
    }
    const found = key(address, port);
    return found === undefined ? undefined : this.#relays.get(found);
  }

  /** Relays `socket`, paused at its first byte after the hello, to the internal server. */
  attach(socket: net.Socket, hello: ConnectionHello): void {
    const relay = net.connect({ host: LOOPBACK, port: this.#targetPort });
    this.#sockets.add(socket);
    this.#sockets.add(relay);
    relay.setNoDelay(true);
    let relayKey: string | undefined;
    const close = () => {
      if (relayKey !== undefined) {
        this.#relays.delete(relayKey);
        relayKey = undefined;
      }
      this.#sockets.delete(socket);
      this.#sockets.delete(relay);
      socket.destroy();
      relay.destroy();
    };
    socket.on('error', close);
    socket.on('close', close);
    relay.on('error', (error) => {
      this.#logger.debug('the loopback relay failed', {
        event: 'sdk.relay_failed',
        error: error.message,
      });
      close();
    });
    relay.on('close', close);
    relay.on('connect', () => {
      const { localAddress, localPort } = relay;
      relayKey =
        localAddress === undefined || localPort === undefined
          ? undefined
          : key(localAddress, localPort);
      if (relayKey === undefined) {
        close();
        return;
      }
      // Recorded before any byte is relayed, so the internal server always finds it.
      this.#relays.set(relayKey, hello);
      socket.pipe(relay);
      relay.pipe(socket);
      socket.resume();
    });
  }

  /** Closes every relay and stops answering lookups. */
  close(): void {
    for (const socket of this.#sockets) {
      socket.destroy();
    }
    this.#relays.clear();
    if (bridges.get(this.#targetPort) === this) {
      bridges.delete(this.#targetPort);
    }
  }

  /** Relays still open. */
  get open(): number {
    return this.#relays.size;
  }
}
