// Runs the real Vanguard gateway (proxy and admin in one process) for integration tests.
//
// Set VANGUARD_E2E_BIN_DIR to a directory holding the `vanguard-proxy` and `migrate`
// binaries (`cargo build -p vanguard-proxy -p vanguard-postgres --bins`), and
// VANGUARD_E2E_DATABASE_URL to an empty PostgreSQL database the tests may migrate. Without
// both, the integration tests are skipped.

import { type ChildProcess, spawn } from 'node:child_process';
import net from 'node:net';
import { networkInterfaces } from 'node:os';
import { join } from 'node:path';

export const binDir = process.env.VANGUARD_E2E_BIN_DIR;
export const databaseUrl = process.env.VANGUARD_E2E_DATABASE_URL;
export const configured = Boolean(binDir && databaseUrl);
export const skipReason = configured
  ? false
  : 'set VANGUARD_E2E_BIN_DIR and VANGUARD_E2E_DATABASE_URL to run against a real gateway';

/**
 * A non-loopback IPv4 address of this host, for the proxy to advertise in the instance
 * registry (it refuses loopback addresses); `undefined` when the host has none.
 */
export const advertiseAddress: string | undefined = configured ? firstLanAddress() : undefined;

function firstLanAddress(): string | undefined {
  try {
    return Object.values(networkInterfaces())
      .flat()
      .find((entry) => entry && entry.family === 'IPv4' && !entry.internal)?.address;
  } catch {
    // Deno without --allow-sys.
    return undefined;
  }
}

export async function freePort(): Promise<number> {
  const server = net.createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as net.AddressInfo;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

function run(command: string, args: string[], env: Record<string, string>): Promise<string> {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, { env: { ...process.env, ...env } });
    let output = '';
    child.stdout?.on('data', (chunk) => {
      output += chunk;
    });
    child.stderr?.on('data', (chunk) => {
      output += chunk;
    });
    child.on('error', reject);
    child.on('exit', (code) =>
      code === 0 ? resolve(output) : reject(new Error(`${command} exited ${code}: ${output}`)),
    );
  });
}

export interface Gateway {
  readonly adminUrl: string;
  readonly proxyUrl: string;
  readonly proxyPort: number;
  /** Everything the gateway logged so far. */
  logs(): string;
  stop(): Promise<void>;
}

/** Migrates the database and starts the gateway, waiting until admin answers. */
export async function startGateway(): Promise<Gateway> {
  if (!binDir || !databaseUrl) {
    throw new Error(String(skipReason));
  }
  await run(join(binDir, 'migrate'), ['up'], { DATABASE_URL: databaseUrl });
  const proxyPort = await freePort();
  const adminPort = await freePort();
  const child: ChildProcess = spawn(join(binDir, 'vanguard-proxy'), [], {
    env: {
      ...process.env,
      DATABASE_URL: databaseUrl,
      // A proxy on loopback, or advertising a loopback address, does not register in the
      // instance registry, which the directory test reads.
      VANGUARD_PROXY_ADDR: `${advertiseAddress === undefined ? '127.0.0.1' : '0.0.0.0'}:${proxyPort}`,
      VANGUARD_ADMIN_ADDR: `127.0.0.1:${adminPort}`,
      VANGUARD_PROXY_WORKERS: '1',
      VANGUARD_REGION: 'local',
      ...(advertiseAddress === undefined ? {} : { VANGUARD_ADVERTISE_ADDR: advertiseAddress }),
      RUST_LOG: process.env.RUST_LOG ?? 'info',
    },
  });
  let logs = '';
  child.stdout?.on('data', (chunk) => {
    logs += chunk;
  });
  child.stderr?.on('data', (chunk) => {
    logs += chunk;
  });
  const exited = new Promise<void>((resolve) => child.once('exit', () => resolve()));
  const adminUrl = `http://127.0.0.1:${adminPort}`;
  for (let attempt = 0; ; attempt += 1) {
    try {
      const response = await fetch(`${adminUrl}/healthz`);
      if (response.ok) {
        break;
      }
    } catch {
      // Not listening yet.
    }
    if (attempt > 150 || child.exitCode !== null) {
      child.kill('SIGKILL');
      throw new Error(`the gateway did not start:\n${logs}`);
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  return {
    adminUrl,
    proxyUrl: `http://127.0.0.1:${proxyPort}`,
    proxyPort,
    logs: () => logs,
    async stop() {
      if (child.exitCode === null) {
        child.kill('SIGTERM');
        const timer = setTimeout(() => child.kill('SIGKILL'), 5_000);
        await exited;
        clearTimeout(timer);
      }
    },
  };
}

/** Retries `attempt` until it returns a value, for up to `ms` (the proxy reloads its snapshot). */
export async function eventually<T>(
  attempt: () => Promise<T | undefined>,
  ms = 10_000,
): Promise<T> {
  const deadline = Date.now() + ms;
  let last: unknown;
  for (;;) {
    try {
      const value = await attempt();
      if (value !== undefined) {
        return value;
      }
    } catch (error) {
      last = error;
    }
    if (Date.now() > deadline) {
      throw new Error(`timed out; last error: ${String(last)}`);
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
}
