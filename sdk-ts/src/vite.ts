/**
 * Runs Vite's HTTP server behind a hello-verified listener. This entry point is for Vite
 * running on Node.js and uses only Vite's plugin hook contract at runtime.
 */

import http from 'node:http';
import type { Socket } from 'node:net';
import { attachHello } from './facts.js';
import type { HelloVerifier } from './hello.js';
import type { Endpoint } from './ip.js';
import { helloGuard, VanguardListener, type VanguardListenerOptions } from './node/index.js';

interface ViteDevServer {
  readonly httpServer: unknown;
  readonly config: { server: { host?: string | boolean | undefined } };
  readonly middlewares: {
    use(
      handler: (
        request: http.IncomingMessage,
        response: http.ServerResponse,
        next: () => void,
      ) => void,
    ): unknown;
  };
}

export interface VanguardViteOptions extends VanguardListenerOptions {
  /** The replica port registered with Vanguard. */
  port: number;
  /** The verified listener's bind address. Defaults to loopback. */
  host?: string;
}

export interface VanguardVitePlugin {
  name: 'vanguard:vite';
  apply: 'serve';
  config(): { server: { host: string } };
  configureServer(vite: ViteDevServer): Promise<() => void>;
  closeBundle(): Promise<void>;
  address(): Endpoint | undefined;
}

/**
 * Runs a separate Vanguard listener alongside Vite's loopback HTTP server. Verified sockets
 * enter Vite's existing HTTP server so its middleware and WebSocket handlers see them.
 */
export function vanguardVite(
  verifier: HelloVerifier,
  options: VanguardViteOptions,
): VanguardVitePlugin {
  let running: { listener: VanguardListener; address: Endpoint; sockets: Set<Socket> } | undefined;
  return {
    name: 'vanguard:vite',
    apply: 'serve',
    config: () => ({ server: { host: '127.0.0.1' } }),
    async configureServer(vite) {
      const server = vite.httpServer;
      if (!(server instanceof http.Server)) {
        throw new Error('vanguardVite requires the Vite HTTP server without upstream TLS');
      }
      const host = vite.config.server.host;
      if (
        host !== '127.0.0.1' &&
        host !== '::1' &&
        host !== 'localhost' &&
        host !== false &&
        host !== undefined
      ) {
        throw new Error('vanguardVite requires Vite’s direct HTTP listener to bind to loopback');
      }
      const sockets = new Set<Socket>();
      vite.middlewares.use(helloGuard(options.logger ?? verifier.logger));
      let ready = false;
      const listener = new VanguardListener(
        verifier,
        (socket, hello) => {
          if (!ready) {
            socket.destroy();
            return;
          }
          sockets.add(socket);
          socket.once('close', () => sockets.delete(socket));
          attachHello(socket, hello);
          server.emit('connection', socket);
          socket.resume();
        },
        options,
      );
      const address = await listener.listen(options.port, options.host ?? '127.0.0.1');
      running = { listener, address, sockets };
      // Vite calls this hook after its own middleware is installed.
      return () => {
        ready = true;
      };
    },
    async closeBundle() {
      const current = running;
      running = undefined;
      if (!current) return;
      const closed = current.listener.close();
      for (const socket of current.sockets) socket.destroy();
      await closed;
    },
    address: () => running?.address,
  };
}
