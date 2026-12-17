/**
 * Serves a named middleware's callbacks.
 *
 * A provider declares the middleware in its rules (`namedMiddleware`) and serves the
 * callback at the declared path, `/_vanguard/middleware/{name}` by default, through a
 * hello-verified listener. A callback is accepted only on a connection whose hello passed,
 * and only for a middleware the hello's service version provides; anything else answers
 * `401` and the handler does not run. For each accepted callback the SDK rebuilds the
 * client's request from its metadata (no body) and calls the handler:
 *
 * - Returning nothing, or `approve(...)`, approves: Vanguard forwards the request with the
 *   request headers as the handler left them (`set` and `remove` edits computed from
 *   `request.headers`) and adds the approval's response headers to the client's response.
 * - Returning a `Response`, even a `2xx`, answers the client with it instead of forwarding.
 */

import { isObject } from './admin.js';
import { helloOf } from './facts.js';
import type { ConnectionHello, HelloVerifier } from './hello.js';
import { parseIp } from './ip.js';

/** Callback metadata is small; anything larger is not from Vanguard. */
export const MAX_CALLBACK_BYTES = 64 * 1024;
/** Short-circuit bodies are cut to this many bytes, matching Vanguard's decision limit. */
export const MAX_RESPONSE_BYTES = 48 * 1024;
/** Headers Vanguard keeps for itself; never sent as edits. So is every `vanguard-*` header. */
const RESERVED = new Set([
  'host',
  'connection',
  'content-length',
  'keep-alive',
  'proxy-connection',
  'te',
  'trailer',
  'transfer-encoding',
  'upgrade',
]);

function reserved(name: string): boolean {
  return RESERVED.has(name) || name.startsWith('vanguard-');
}

/** Anything `new Headers(...)` accepts. */
export type HeadersInit = ConstructorParameters<typeof Headers>[0];

/** Gateway metadata about the request, read from the callback body. */
export interface GatewayContext {
  readonly clientIp: string;
  readonly service: string;
  readonly route: string;
  readonly requestId: string;
  /** The authority the client used. */
  readonly authority: string | undefined;
  /** The named middleware Vanguard called, so one app can serve several names. */
  readonly middleware: string;
}

/** The client's request as a middleware sees it: metadata only, never the body. */
export interface MiddlewareRequest {
  readonly method: string;
  /** Path and query. */
  readonly path: string;
  /**
   * The forwarded headers (only those the middleware declares in `forward_headers`), plus
   * `host`. Change them to edit the request Vanguard forwards; `host`, framing headers and
   * `vanguard-*` headers are Vanguard's and changes to them are ignored.
   */
  readonly headers: Headers;
  readonly gateway: GatewayContext;
  /** The verified hello of the callback's connection. */
  readonly hello: ConnectionHello;
}

/** Approves the request, adding `responseHeaders` to the client's response. */
export class Approval {
  readonly responseHeaders: Headers;

  constructor(responseHeaders?: HeadersInit) {
    this.responseHeaders = new Headers(responseHeaders);
  }
}

/** Approves the request; `responseHeaders` are added to the response the client receives. */
export function approve(responseHeaders?: HeadersInit): Approval {
  return new Approval(responseHeaders);
}

// biome-ignore lint/suspicious/noConfusingVoidType: a handler that returns nothing approves.
export type MiddlewareOutcome = Approval | Response | undefined | void;

export type MiddlewareHandler = (
  request: MiddlewareRequest,
) => MiddlewareOutcome | Promise<MiddlewareOutcome>;

/** The HTTP answer to one callback. */
export interface CallbackAnswer {
  readonly status: number;
  /** The decision JSON for `200`; absent otherwise. */
  readonly body?: string;
}

interface Metadata {
  method: string;
  authority: string | undefined;
  path: string;
  headers: Record<string, string[]>;
  clientIp: string;
  service: string;
  route: string;
  requestId: string;
  middleware: string;
}

/**
 * Answers one callback: checks the hello and the middleware name, runs `handler`, and
 * returns the decision. `body` is the callback body, or `undefined` when it was larger
 * than `MAX_CALLBACK_BYTES`. Runtime adapters call this; apps use `middlewareCallback`.
 */
export async function answerCallback(
  verifier: HelloVerifier,
  hello: ConnectionHello | undefined,
  body: Uint8Array | undefined,
  handler: MiddlewareHandler,
  path: string,
): Promise<CallbackAnswer> {
  if (!hello) {
    verifier.logger.warn(
      'refused a middleware callback that did not arrive on a verified Vanguard connection; serve the app with a Vanguard listener',
      { event: 'sdk.callback_refused', path },
    );
    return { status: 401 };
  }
  if (!body) {
    return { status: 413 };
  }
  const metadata = parseMetadata(body);
  if (!metadata) {
    return { status: 400 };
  }
  // The connection was opened for a service version; it must provide this middleware.
  if (!verifier.provides(hello, metadata.middleware)) {
    verifier.logger.error(
      'refused a callback for a middleware this service version does not provide',
      {
        event: 'sdk.callback_refused',
        service: hello.service,
        version: hello.version,
        middleware: metadata.middleware,
      },
    );
    return { status: 401 };
  }
  let original: Headers;
  let headers: Headers;
  try {
    original = new Headers();
    if (metadata.authority !== undefined) {
      original.set('host', metadata.authority);
    }
    for (const [name, values] of Object.entries(metadata.headers)) {
      for (const value of values) {
        original.append(name, value);
      }
    }
    headers = new Headers(original);
  } catch {
    return { status: 400 };
  }
  const request: MiddlewareRequest = {
    method: metadata.method,
    path: metadata.path,
    headers,
    gateway: Object.freeze({
      clientIp: metadata.clientIp,
      service: metadata.service,
      route: metadata.route,
      requestId: metadata.requestId,
      authority: metadata.authority,
      middleware: metadata.middleware,
    }),
    hello,
  };
  const outcome = await handler(request);
  const decision = await decide(original, headers, outcome);
  return { status: 200, body: JSON.stringify(decision) };
}

function parseMetadata(body: Uint8Array): Metadata | undefined {
  let value: unknown;
  try {
    value = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(body));
  } catch {
    return undefined;
  }
  if (!isObject(value)) {
    return undefined;
  }
  const text = (field: unknown): field is string => typeof field === 'string';
  const { method, authority, path, client_ip, service, route, request_id, middleware } = value;
  if (
    !text(method) ||
    !/^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/.test(method) ||
    !(authority === undefined || authority === null || text(authority)) ||
    !text(path) ||
    !path.startsWith('/') ||
    !text(client_ip) ||
    !parseIp(client_ip) ||
    !text(service) ||
    !text(route) ||
    !text(request_id) ||
    !text(middleware)
  ) {
    return undefined;
  }
  const headers: Record<string, string[]> = {};
  const listed = value.headers ?? {};
  if (!isObject(listed)) {
    return undefined;
  }
  for (const [name, values] of Object.entries(listed)) {
    if (!Array.isArray(values) || !values.every(text)) {
      return undefined;
    }
    headers[name] = values;
  }
  return {
    method,
    authority: authority ?? undefined,
    path,
    headers,
    clientIp: client_ip,
    service,
    route,
    requestId: request_id,
    middleware,
  };
}

async function decide(
  original: Headers,
  edited: Headers,
  outcome: MiddlewareOutcome,
): Promise<Record<string, unknown>> {
  if (outcome instanceof Response) {
    const bytes = new Uint8Array(await outcome.arrayBuffer());
    const body = new TextDecoder().decode(bytes.subarray(0, MAX_RESPONSE_BYTES));
    return {
      decision: 'respond',
      status: outcome.status,
      headers: headerObject(outcome.headers),
      body,
    };
  }
  const { set, remove } = edits(original, edited);
  return {
    decision: 'approve',
    request_headers: { set, remove },
    response_headers: headerObject(outcome?.responseHeaders ?? new Headers()),
  };
}

/** Every value of `name`, separately for `set-cookie`, combined for the rest. */
function valuesOf(headers: Headers, name: string): string[] {
  if (name === 'set-cookie') {
    return headers.getSetCookie();
  }
  const value = headers.get(name);
  return value === null ? [] : [value];
}

function names(headers: Headers): string[] {
  return [...new Set([...headers.keys()])];
}

/** Headers the handler added or changed (all their values), and headers it removed. */
function edits(
  original: Headers,
  edited: Headers,
): { set: Record<string, string[]>; remove: string[] } {
  const set: Record<string, string[]> = {};
  for (const name of names(edited)) {
    if (reserved(name)) {
      continue;
    }
    const after = valuesOf(edited, name);
    const before = valuesOf(original, name);
    if (after.length !== before.length || after.some((value, index) => value !== before[index])) {
      set[name] = after;
    }
  }
  const remove = names(original)
    .filter((name) => !edited.has(name) && !reserved(name))
    .sort();
  return { set, remove };
}

function headerObject(headers: Headers): Record<string, string[]> {
  const object: Record<string, string[]> = {};
  for (const name of names(headers)) {
    if (!reserved(name)) {
      object[name] = valuesOf(headers, name);
    }
  }
  return object;
}

/** Reads a body stream up to `limit` bytes; `undefined` when it is longer. */
export async function readLimited(
  stream: ReadableStream<Uint8Array> | null,
  limit: number,
): Promise<Uint8Array | undefined> {
  if (!stream) {
    return new Uint8Array(0);
  }
  const chunks: Uint8Array[] = [];
  let length = 0;
  const reader = stream.getReader();
  for (;;) {
    const { done, value } = await reader.read();
    if (done) {
      break;
    }
    length += value.length;
    if (length > limit) {
      await reader.cancel();
      return undefined;
    }
    chunks.push(value);
  }
  const out = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.length;
  }
  return out;
}

/**
 * A fetch-style handler serving one named middleware's callbacks, for the Deno and Bun
 * adapters (and any server whose requests the SDK's listener verified). Route `POST`
 * requests for the middleware's path to it.
 */
export function middlewareCallback(
  verifier: HelloVerifier,
  handler: MiddlewareHandler,
): (request: Request) => Promise<Response> {
  return async (request) => {
    if (request.method !== 'POST') {
      return new Response(null, { status: 405, headers: { allow: 'POST' } });
    }
    const body = await readLimited(request.body, MAX_CALLBACK_BYTES);
    const answer = await answerCallback(
      verifier,
      helloOf(request),
      body,
      handler,
      new URL(request.url).pathname,
    );
    return new Response(answer.body ?? null, {
      status: answer.status,
      headers: answer.body === undefined ? {} : { 'content-type': 'application/json' },
    });
  };
}
