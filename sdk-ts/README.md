# @midwess/vanguard-sdk

The TypeScript SDK for [Vanguard](https://github.com/Midwess/vanguard-proxy), a lightweight
gateway for internal services. It does what the Rust crate `vanguard-sdk` does, with the same
wire contract and the same version (0.2.0):

- **Register** a service version's rules and this instance's replica with the admin API, and
  deregister on shutdown.
- **Serve behind Vanguard**: accept only connections Vanguard opened for this replica (each
  starts with a signed *connection hello*), and hand only those to your HTTP framework.
- **Provide named middleware**: answer Vanguard's callbacks with approve/respond decisions.
- **Call services through Vanguard**: find live proxy instances by region and send requests
  through one.

Zero runtime dependencies, ESM, TypeScript types included.

```sh
npm install @midwess/vanguard-sdk
```

| Entry point | Runtime | What it adds |
| --- | --- | --- |
| `@midwess/vanguard-sdk` | Node.js, Bun, Deno | Admin client, hello verifier, middleware decisions, proxy directory, `GatewayFetch` |
| `@midwess/vanguard-sdk/node` | Node.js, Bun | `serve` for any `node:http` request listener (Express, Koa, Hono's node adapter), `serveH2c`, `requireHello`, `VanguardListener` |
| `@midwess/vanguard-sdk/bun` | Bun | `serve` for a fetch-style handler (`Bun.serve`, Hono, Elysia) |
| `@midwess/vanguard-sdk/deno` | Deno | `serve` for a fetch-style handler |

On Deno, import it as `npm:@midwess/vanguard-sdk` (and `npm:@midwess/vanguard-sdk/deno`).

## Runtimes

| Runtime | Supported | Verified on | Notes |
| --- | --- | --- | --- |
| Node.js | 20 and later | 23.11 locally; 20, 22 and 24 in CI | WebCrypto Ed25519 needs no flag on Node.js 20 (it is marked experimental there). |
| Bun | 1.3 and later | 1.3.14 | Uses WebCrypto Ed25519 and `node:net`/`node:http`/`node:http2`. Verified connections are relayed over loopback (below). Earlier versions are not verified. |
| Deno | 2.x | 2.7.13 | Serving uses `Deno.listen` and `Deno.serveHttp`. Needs `--allow-net` (and `--allow-env` for `directoryOptionsFromEnv`). Earlier versions are not verified. |

The portable core uses only `fetch`, WebCrypto (`crypto.subtle.verify("Ed25519", ...)`),
`Uint8Array` and `TextEncoder`/`TextDecoder`.

How each runtime serves a verified connection:

- **Node.js**: the SDK's `node:net` listener reads and verifies the hello, puts back any bytes
  it read past it, and hands the socket to a `node:http` (or `node:http2`) server with
  `server.emit('connection', socket)`. For HTTP/2 connections with bytes already buffered,
  the SDK hands over a duplex stream so Node reads those bytes before reading from the socket again.
- **Bun**: Bun's HTTP servers cannot take a socket accepted elsewhere, so each verified
  connection is relayed over loopback to an internal server bound to `127.0.0.1` on a random
  port. The internal server serves a request only when its peer is a live relay (matched by
  the relay's local port) and answers `403` otherwise, so a local process that connects to
  it directly gets nothing. The relay costs one extra in-process copy per byte.
- **Deno**: `Deno.listen` accepts, the SDK reads exactly the hello's bytes with exact-size
  reads, and `Deno.serveHttp` serves the same connection. Deno's documentation marks
  `Deno.serveHttp` deprecated in favour of `Deno.serve`, which cannot serve a connection
  accepted elsewhere; it is present and working in Deno 2.7. Deno's `node:http` cannot be
  used instead: it serves only the first request of a connection handed to it with
  `emit('connection')`.
- **HTTP/2 without TLS (h2c)**, which Vanguard uses for `grpc` replicas: `serveH2c` from
  `/node`, on Node.js and on Bun. Not available on Deno (`Deno.serveHttp` speaks HTTP/2 only
  over TLS); register Deno replicas with protocol `http`.

## Register

Each instance builds one `AdminClient` with its replica ID (for example `RAILWAY_REPLICA_ID`
or the pod name: 1 to 128 characters of `[A-Za-z0-9._:-]`), and registers once per service at
every start, with the service version and the version's complete rules. Vanguard stores the
rules of a version the first time it sees them and never changes them: **raise the version
whenever the rules change**, or the new replicas register as `conflict`.

Rules, replicas and registrations use the admin API's JSON field names (`path_prefix`,
`replica_groups`, `current_version`, ...), exactly as `sdk/HERO.md` and the admin API show
them.

```ts
import { AdminClient, HelloVerifier, replicaUrl } from '@midwess/vanguard-sdk';

const admin = new AdminClient('http://vanguard-admin:8001', process.env.RAILWAY_REPLICA_ID!);
const registration = await admin.register(
  'orders',
  '1.8.0', // SemVer 2.0.0; usually your package.json version
  {
    routes: [
      {
        name: 'orders',
        path_prefix: '/orders',
        replica_groups: [{ name: 'default', priority: 0 }],
        // listeners: ['public'] to restrict this route to a configured proxy group
      },
    ],
  },
  { ...replicaUrl('http://10.0.0.9:8080'), groups: ['default'] },
  // or { port: 8080, protocol: 'http', groups: ['default'] } to let admin detect the address
);
// registration.status: 'current' | 'outdated' | 'conflict' (logged; never thrown)

const verifier = new HelloVerifier(admin, registration);

process.on('SIGTERM', async () => {
  await admin.deregister(); // removes this instance from every service
  process.exit(0);
});
```

Errors are `VanguardError` with a `kind`: `invalid_url`, `invalid_replica_id`,
`invalid_version` (checked before anything is sent), `transport`, `rejected` (with `status`
and admin's message), `response`, `invalid_signing_key`.

## Serve behind Vanguard

### Node.js with Express

```ts
import express from 'express';
import { serve } from '@midwess/vanguard-sdk/node';

const app = express();
app.get('/orders/:id', (req, res) => {
  // Set by the SDK on every request it lets through:
  const { hello, facts } = req.vanguard!;
  res.json({
    id: req.params.id,
    version: hello.version,      // the service version this request was routed under
    clientIp: facts.clientIp,    // vanguard-client-ip
    requestId: facts.requestId,  // vanguard-request-id, Vanguard's request_id
    route: facts.route,          // vanguard-route
    listener: facts.listener,    // vanguard-listener: the configured proxy port group
  });
});

const server = await serve(verifier, app, { port: 8080 });
// server.refused: connections closed for a missing or invalid hello
// await server.close(): stops accepting, lets requests in flight finish
```

Serve health checks on another port: requests that do not come through Vanguard never reach
`app` on the Vanguard port.

### Node.js with plain `node:http`

```ts
import { serve } from '@midwess/vanguard-sdk/node';

await serve(
  verifier,
  (req, res) => {
    res.end(`hello from ${req.vanguard!.hello.replicaId}`);
  },
  { port: 8080 },
);
```

Any framework that produces a `node:http` request listener works the same way; the SDK's
own tests use plain `node:http`. Koa: `serve(verifier, app.callback(), opts)`. Hono on Node.js:
`serve(verifier, getRequestListener(app.fetch), opts)` (from `@hono/node-server`). Fastify:
`await fastify.ready(); serve(verifier, (req, res) => fastify.routing(req, res), opts)`.
gRPC and other h2c servers: `serveH2c(verifier, handler, opts)` with `node:http2`'s
compatibility API, or attach a `VanguardListener` yourself (below).

### Vite and SvelteKit development

The optional Node.js plugin uses Vite's HTTP server and keeps its direct listener on
loopback. Register the plugin's port as an `http` replica port. Build `verifier` from
that registration.

```ts
import { defineConfig } from 'vite';
import { AdminClient, HelloVerifier, replicaUrl } from '@midwess/vanguard-sdk';
import { vanguardVite } from '@midwess/vanguard-sdk/vite';

export default defineConfig(async () => {
  const admin = new AdminClient('http://vanguard-admin:8001', process.env.RAILWAY_REPLICA_ID!);
  const registration = await admin.register('orders', '1.8.0', {
    routes: [{ name: 'orders', path_prefix: '/orders', replica_groups: [{ name: 'default', priority: 0 }] }],
  }, { ...replicaUrl('http://10.0.0.9:8080'), groups: ['default'] });
  const verifier = new HelloVerifier(admin, registration);
  return {
    plugins: [vanguardVite(verifier, { port: 8080 })],
    server: { allowedHosts: ['app.example.test'] },
  };
});
```

Use the hostname through which Vanguard serves the app in `allowedHosts`. The verified
port accepts HTTP and HMR WebSocket upgrades through the same Vite server. For SvelteKit,
include `vanguardVite` alongside `sveltekit()` and use an app-owned health route such
as `GET /healthz` as the registered readiness path. Set the plugin's `host` when Vanguard
connects from another machine or container.

### Bun

```ts
import { serve } from '@midwess/vanguard-sdk/bun';

await serve(
  verifier,
  (request, { hello, facts }) => Response.json({ version: hello.version, ip: facts.clientIp }),
  { port: 8080 },
);
```

An Express app on Bun uses `@midwess/vanguard-sdk/node` exactly as on Node.js.

### Deno

```ts
import { AdminClient, HelloVerifier } from 'npm:@midwess/vanguard-sdk';
import { serve } from 'npm:@midwess/vanguard-sdk/deno';

serve(verifier, (request, { hello, facts }) => new Response(`${hello.service} ${facts.route}`), {
  port: 8080,
});
```

### Your own server

`VanguardListener` (from `/node`) owns the accept loop and calls you only with verified
sockets, paused at their first byte after the hello:

```ts
import http from 'node:http';
import { VanguardListener, requireHello } from '@midwess/vanguard-sdk/node';

const server = http.createServer(requireHello(handler));
const listener = new VanguardListener(verifier, (socket) => {
  server.emit('connection', socket);
  socket.resume();
});
await listener.listen(8080);
```

`requireHello(handler)` (and `helloGuard()` as Express middleware) answers `403` with an
empty body to any request whose connection the SDK did not verify, so a handler attached to a
plain server by mistake fails closed. For a fully custom accept loop, `PreambleReader` reads
the preamble from chunks and `verifier.verify(preamble, peer, local)` checks it.

## Provide named middleware

Declare the middleware in the provider's rules and serve its callback, on the same verified
port, at the declared path. The handler sees the client's request metadata (never the body)
and the headers listed in `forward_headers`:

- return nothing, or `approve(responseHeaders?)`: Vanguard forwards the request with the
  request headers as the handler left them (`set`/`remove` edits are computed from
  `request.headers`) and adds `responseHeaders` to the client's response;
- return a `Response` (any status, even `2xx`): Vanguard answers the client with it and does
  not contact the upstream. Bodies are cut to 48 KiB.

```ts
import { approve, namedMiddleware } from '@midwess/vanguard-sdk';
import { middlewareCallback, serve } from '@midwess/vanguard-sdk/node';

const provider = await admin.register(
  'identity',
  '2.3.0',
  {
    provided_middleware: [
      namedMiddleware('auth', [{ name: 'default', priority: 0 }], {
        forward_headers: ['authorization'],
      }),
    ],
  },
  { ...replicaUrl('http://10.0.0.9:8080'), groups: ['default'] },
);
// One instance serving two services: one verifier for both registrations.
const verifier = new HelloVerifier(admin, registration).withRegistration(provider);

app.post(
  '/_vanguard/middleware/auth',
  middlewareCallback(verifier, async (request) => {
    const user = await authenticate(request.headers.get('authorization'));
    if (!user) {
      return Response.json({ message: 'unauthorized' }, { status: 401 });
    }
    request.headers.set('x-user-id', user.id);
    request.headers.delete('authorization');
    return approve({ 'x-auth': 'checked' });
  }),
);
```

`request.gateway` carries the callback's metadata (`clientIp`, `service`, `route`,
`requestId`, `authority`, `middleware`) and `request.hello` the connection's hello. A
callback that did not arrive on a verified connection, or names a middleware the hello's
service version does not provide, answers `401` and the handler does not run.

Consumers list the names in order: `middleware: ['auth']` in their rules, or a route's own
`middleware` (`[]` turns it off for the route).

On Bun and Deno, `middlewareCallback` from the root entry point returns a fetch-style handler:
route `POST /_vanguard/middleware/auth` to it from the handler you give `serve`.

## Call services through Vanguard

```ts
import { directoryOptionsFromEnv, GatewayFetch, ProxyDirectory } from '@midwess/vanguard-sdk';

const directory = new ProxyDirectory('http://vanguard-admin:8001', directoryOptionsFromEnv());
const gateway = new GatewayFetch(directory);
const response = await gateway.fetch('/orders/7', { headers: { authorization: token } });
```

The directory caches `GET /proxy-instances` and refreshes it on use after 30 s (±10%), with
`If-None-Match`. Picks prefer this client's region (`VANGUARD_REGION`, else
`RAILWAY_REPLICA_REGION`), then `VANGUARD_REGION_ORDER`, then the rest, at random within a
region; `VANGUARD_PROXY_FALLBACK` (`host:port`) is used when no instance is known. A request
is offered to another instance (at most 3 in all) only when connecting failed, so a retry can
never run anything twice; an instance that refused a connection is skipped for 30 s and the
list is refreshed early. Only the URL's path and query are used, and the body is read once
up front so it can be resent.

## Security model

Vanguard opens every connection to a replica, for forwards and middleware callbacks alike,
with a **connection hello**: a standard PROXY protocol v2 header whose address block is the
connection's own endpoints (Vanguard's address and port → the replica's) and whose TLV
`0xE0` carries the format, the signing key generation, the signing time, `service@version`,
the replica ID, and an Ed25519 signature over every byte before it, made with the
gateway-wide key published by `GET /signing-keys` and in the registration response.

Before any HTTP byte, the SDK reads exactly the preamble (at most 1,024 bytes, within 3 s)
and keeps the connection only when, in this order: it is a PROXY v2 header with exactly one
hello TLV; the key generation is known (one newer than every known key is fetched from admin, one
fetch at a time that concurrent hellos wait for; an older one never is, and one a fetch did
not bring is not fetched again for 30 s); the signature verifies; the signing time is within 30 s of the local clock; the
service version is one this instance registered; the replica ID is its own; the source is
the TCP peer; and the destination is the address the connection arrived at. Anything else
gets a refusal and no HTTP answer, is closed, counted (`server.refused`), and logged at most
once a second.

The refusal is 16 bytes: `\r\n\r\n\0\r\nREFUSE\n`, format `1`, and the code of the
check that failed (`HelloError.refusal()`, `REFUSAL_CODES`; the same codes as the Rust SDK).
Vanguard retries the request on another replica, and counts the refusal against the
replica's health, only when a new connection's first bytes are a refusal. A connection that
closes without one, such as a handler that crashes after reading a `POST`, is an ordinary
`502`: the request may have been acted on, so it is never resent and costs no health.

**What this protects**: every request your handler sees arrived on a connection Vanguard
opened for this replica of this service version, so it passed Vanguard's routing, plugins
and middleware chain. The `vanguard-*` headers on it (`vanguard-client-ip`,
`vanguard-request-id`, `vanguard-route`, `vanguard-listener`) are Vanguard's: Vanguard
removes any a client sends. Headers set by middleware (such as `x-user-id`) replace the
client's values. A hello is bound to its own TCP endpoints and is valid for 30 s, so it
cannot be replayed on another connection.

**What it does not protect**: nothing is encrypted, and an attacker on the network path who
can both read and inject packets can tamper with a connection after its hello; use `https`
or `grpcs` replicas when that matters. Request bodies, responses, and client headers Vanguard
does not set are not authenticated beyond "they came through Vanguard". The admin API is
unauthenticated and must stay on the private network. Serve health checks and anything not
meant to come through Vanguard on a separate port.

## Development

```sh
npm ci
npm run check            # tsc (strict) and Biome lint/format
npm test                 # unit tests on Node.js (node:test)
npm run test:bun         # the same tests on Bun
npm run test:deno        # the same tests on Deno
```

The tests use `node:test` and `node:assert`, which Node.js, Bun and Deno all provide, so one
suite runs everywhere with no test framework dependency; `tsc` compiles it to `build/` first.

The integration suite runs the real gateway. Build it, create an empty database, and point
the tests at both:

```sh
cargo build -p vanguard-proxy -p vanguard-postgres --bins
createdb vanguard_ts_e2e
VANGUARD_E2E_BIN_DIR=$PWD/../target/debug \
VANGUARD_E2E_DATABASE_URL=postgres://user:password@127.0.0.1:5432/vanguard_ts_e2e \
  npm run test:integration
```

The proxy registers in the instance registry only when it advertises a non-loopback address,
so the directory test binds the proxy to `0.0.0.0` and advertises this host's first
non-loopback IPv4 address (it skips itself when there is none).

Releases: `.github/workflows/release.yml` tests this package on every push to `master` and
publishes it to npm when `version` in `package.json` is not there yet. Keep it in lockstep
with `sdk/Cargo.toml`.
