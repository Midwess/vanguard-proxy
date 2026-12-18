/**
 * A typed client for Vanguard's private admin API, on behalf of one app instance. Callers
 * never write admin requests.
 *
 * The documents sent and received (service rules, replicas, registrations) keep the admin
 * API's JSON field names (`path_prefix`, `replica_groups`, `current_version`, ...), so they
 * read the same as the admin API, `HERO.md` and the Rust SDK's serialized types.
 */

import { VanguardError } from './errors.js';
import { consoleLogger, type Logger } from './log.js';
import { validReplicaId, validVersion } from './validate.js';

/** The request header that carries the client's replica ID on every admin request. */
export const REPLICA_ID_HEADER = 'vanguard-replica-id';

/** Listeners a route accepts: `proxy` (cleartext, internal) and `proxy_tls` (public). */
export type Listener = string;

/** How Vanguard talks to a replica. `http` is HTTP/1.1; `grpc` is HTTP/2 without TLS (h2c). */
export type Protocol = 'http' | 'https' | 'grpc' | 'grpcs';

export interface ReplicaGroupDefinition {
  name: string;
  /** Higher tiers are used first. */
  priority: number;
}

export interface PluginDefinition {
  name: string;
  config?: unknown;
  /** `true` when absent. */
  enabled?: boolean;
}

/** A route, matched by host, path prefix, methods, headers, and caller group. */
export interface RouteDefinition {
  name: string;
  priority?: number;
  host?: string;
  path_prefix?: string;
  methods?: string[];
  headers?: Record<string, string[]>;
  caller_group_id?: string;
  /** The route's replica groups. A replica joins every group named in its `groups`. */
  replica_groups: ReplicaGroupDefinition[];
  /** Plugins for this route only; they replace service plugins of the same name. */
  plugins?: PluginDefinition[];
  strip_path?: boolean;
  strip_prefix?: string;
  preserve_host?: boolean;
  /** Absent means every configured proxy group. */
  listeners?: Listener[];
  /**
   * The route's own middleware chain. Absent inherits the service's chain; `[]` turns
   * middleware off for the route; a list replaces the service's.
   */
  middleware?: string[];
}

/** A named middleware a service provides. Serve its callbacks at `path`. */
export interface NamedMiddleware {
  /** The global name consumers list in their chains: 1 to 128 characters of `[A-Za-z0-9._~-]`. */
  name: string;
  /** `/_vanguard/` followed by path segments, appended to each replica's base path. */
  path: string;
  /** The whole budget of one callback; 1000 when absent, at most 600000. */
  timeout_ms?: number;
  /** Request headers copied into each callback, such as `authorization`; at most 32. */
  forward_headers?: string[];
  /** The replica groups whose current replicas serve the callbacks; at least one. */
  replica_groups: ReplicaGroupDefinition[];
}

/**
 * A service version's complete rules. The rules of a version never change once registered,
 * so a build whose rules differ must use a higher version.
 */
export interface ServiceRules {
  routes?: RouteDefinition[];
  /** Plugins for every route; a route plugin of the same name replaces one on its route. */
  plugins?: PluginDefinition[];
  /** Kong's default, 5, when absent. */
  retries?: number;
  /** 60000 when absent, like the other timeouts. */
  connect_timeout_ms?: number;
  write_timeout_ms?: number;
  read_timeout_ms?: number;
  /** The named middleware every route calls, in order, unless the route lists its own. */
  middleware?: string[];
  /** The named middleware this service provides. */
  provided_middleware?: NamedMiddleware[];
}

/** Where Vanguard dials the replica. */
export type ReplicaDestination =
  /** A complete URL, such as `http://10.0.0.9:8080/`. */
  | { url: string; detect_ip: false }
  /** The address the registration came from, on `port`. */
  | { port: number; protocol: Protocol };

/** A replica's destination, weight (1 when absent) and replica group names. */
export type ReplicaDefinition = ReplicaDestination & {
  weight?: number;
  /** Each must be declared by a route or a provided middleware in the registered rules. */
  groups: string[];
  /** Optional HTTP readiness path. gRPC replicas must use the standard health path. */
  readiness_path?: string;
};

/** `name`, served at `/_vanguard/middleware/{name}` with the default timeout. */
export function namedMiddleware(
  name: string,
  replicaGroups: ReplicaGroupDefinition[],
  options: { timeout_ms?: number; forward_headers?: string[] } = {},
): NamedMiddleware {
  return { name, path: `/_vanguard/middleware/${name}`, replica_groups: replicaGroups, ...options };
}

/** A destination Vanguard dials by URL. */
export function replicaUrl(url: string): ReplicaDestination {
  return { url, detect_ip: false };
}

/** A destination at the address admin sees the registration come from. */
export function detectedReplica(port: number, protocol: Protocol): ReplicaDestination {
  return { port, protocol };
}

/** Whether a registered replica receives new requests. */
export type ReplicaStatus = 'current' | 'outdated' | 'conflict';

/** A gateway public key, from `GET /signing-keys` or the registration response. */
export interface GatewayPublicKey {
  /** The key generation a connection hello names. */
  generation: number;
  /** `ed25519`. */
  algorithm: string;
  /** base64url without padding: 43 characters for ed25519. */
  public_key: string;
  /** RFC 3339. */
  created_at: string;
}

export interface GatewayDetails {
  id: string;
  endpoints: GatewayEndpoint[];
  development: boolean;
}

export interface GatewayEndpoint {
  group: string;
  address: string;
  tls: boolean;
}

export interface Readiness {
  state: string;
  path?: string;
  address?: string;
  reason?: string;
  checked_at_ms?: number;
}

export interface ReplicaEndpoint {
  url: string;
  ip?: string;
}

/** What admin recorded for one startup registration. Build a `HelloVerifier` from it. */
export interface Registration {
  status: ReplicaStatus;
  /** The registered version in its stored form, without build metadata. */
  version: string;
  /** The version whose rules Vanguard serves; `null` only when a new service's first version was rejected. */
  current_version: string | null;
  /** Why the replica receives no new requests; absent for `current`. */
  reason?: string;
  /** The gateway's public signing keys, as `GET /signing-keys` lists them. */
  signing_keys: GatewayPublicKey[];
  gateway?: GatewayDetails;
  readiness?: Readiness;
  endpoint?: ReplicaEndpoint;
  /** The registered service (filled by `register`). */
  service: string;
  /** The replica ID of the client that registered (filled by `register`). */
  replica_id: string;
  /** The names of the named middleware the registered rules provide (filled by `register`). */
  provided_middleware: string[];
}

/** A registered service with its current version's routes (`GET /services/{name}`). */
export interface Service {
  id: string;
  name: string;
  current_version: string | null;
  routes: Array<{
    id: string;
    name: string;
    listeners: Listener[];
    replica_groups: Array<{ id: string; name: string; priority: number }>;
  }>;
}

/** One registration of this instance, as `GET /replicas/{id}` lists them. */
export interface ReplicaRegistration {
  service: string;
  service_id: string;
  status: ReplicaStatus;
  version: string;
  weight: number;
  groups: string[];
  url: string | null;
  ip: string | null;
  port: number | null;
  protocol: Protocol | null;
  detect_ip: boolean;
  readiness_path?: string | null;
  readiness?: Readiness;
  [field: string]: unknown;
}

export interface AdminClientOptions {
  /** The `fetch` to send admin requests with; the global one by default. */
  fetch?: typeof fetch;
  logger?: Logger;
  /** How long one admin request may take; 10 seconds by default. */
  timeoutMs?: number;
}

const STATUSES: readonly string[] = ['current', 'outdated', 'conflict'];

/**
 * A connection to the admin API, such as `http://vanguard-admin:8001`, on behalf of one
 * app instance, named by its replica ID.
 */
export class AdminClient {
  readonly replicaId: string;
  readonly #base: string;
  readonly #fetch: typeof fetch;
  readonly #logger: Logger;
  readonly #timeoutMs: number;

  /**
   * `replicaId` names this app instance under every service it registers, for example
   * `RAILWAY_REPLICA_ID` or the pod name: 1 to 128 characters of `[A-Za-z0-9._:-]`, other
   * than `.` and `..`. It is validated here, after the URL; nothing is sent.
   */
  constructor(adminUrl: string, replicaId: string, options: AdminClientOptions = {}) {
    const base = adminUrl.replace(/\/+$/, '');
    let url: URL;
    try {
      url = new URL(base);
    } catch (cause) {
      throw new VanguardError('invalid_url', `invalid admin URL: ${adminUrl}`, { cause });
    }
    if (url.protocol !== 'http:' || url.host === '') {
      throw new VanguardError('invalid_url', `invalid admin URL: ${adminUrl}`);
    }
    if (!validReplicaId(replicaId)) {
      throw new VanguardError(
        'invalid_replica_id',
        `invalid replica ID ${JSON.stringify(replicaId)}: expected 1 to 128 characters of A-Z, a-z, 0-9, '.', '_', ':' or '-', other than "." and ".."`,
      );
    }
    this.replicaId = replicaId;
    this.#base = base;
    this.#fetch = options.fetch ?? globalThis.fetch.bind(globalThis);
    this.#logger = options.logger ?? consoleLogger;
    this.#timeoutMs = options.timeoutMs ?? 10_000;
  }

  /**
   * Registers this instance's replica of `service`, running `version`, with the version's
   * complete `rules`. Call it at every start, once per service the instance serves.
   *
   * `version` is SemVer 2.0.0 chosen by the app, normally its package version. Vanguard
   * stores the rules of a version the first time it sees them and never changes them, so
   * raise the version whenever the rules change. Only a `current` replica receives new
   * requests; `outdated` and `conflict` are logged (warning, error) but are not errors. A
   * version that is not SemVer fails with `invalid_version` before anything is sent, and
   * rules admin refuses fail with `rejected`.
   */
  async register(
    service: string,
    version: string,
    rules: ServiceRules,
    replica: ReplicaDefinition,
  ): Promise<Registration> {
    if (!validVersion(version)) {
      throw new VanguardError('invalid_version', `invalid service version: ${version}`);
    }
    const fields = { service, version, replica_id: this.replicaId };
    this.#logger.debug('registering a replica with Vanguard', {
      event: 'sdk.registering',
      ...fields,
    });
    let registration: Registration;
    try {
      const body = await this.#call(
        'PUT',
        `/services/${encodeURIComponent(service)}/replicas/${encodeURIComponent(this.replicaId)}`,
        { version, rules, replica },
      );
      registration = parseRegistration(body);
    } catch (error) {
      this.#logger.warn('could not register a replica with Vanguard', {
        event: 'sdk.registration_failed',
        ...fields,
        kind: error instanceof VanguardError ? error.kind : 'invalid_request',
        status: error instanceof VanguardError ? error.status : undefined,
      });
      throw error;
    }
    registration.service = service;
    registration.replica_id = this.replicaId;
    registration.provided_middleware = (rules.provided_middleware ?? []).map(
      (middleware) => middleware.name,
    );
    this.#logRegistration(registration);
    return registration;
  }

  /** The gateway's public signing keys that are not retired (`GET /signing-keys`). */
  async signingKeys(): Promise<GatewayPublicKey[]> {
    const body = await this.#call('GET', '/signing-keys');
    if (!isObject(body) || !Array.isArray(body.data)) {
      throw new VanguardError('response', 'unexpected admin response: no key list');
    }
    return body.data.map(parseKey);
  }

  /** Returns this admin listener's gateway identity and advertised proxy endpoints. */
  async gateway(): Promise<GatewayDetails> {
    const body = await this.#call('GET', '/gateway');
    return parseGateway(body);
  }

  /** The service and its current version's routes, or `null` when it is not registered. */
  async getService(name: string): Promise<Service | null> {
    const { status, body } = await this.#send('GET', `/services/${encodeURIComponent(name)}`);
    if (status === 404) {
      return null;
    }
    return this.#json(status, body) as Service;
  }

  /**
   * Removes the service with its routes, replicas, plugins, and every stored version, which
   * also releases the middleware names it provides.
   */
  async deleteService(name: string): Promise<void> {
    const { status, body } = await this.#send('DELETE', `/services/${encodeURIComponent(name)}`);
    if (status < 200 || status >= 300) {
      throw rejected(status, body);
    }
  }

  /** Removes this instance's replica of `service`. */
  async deleteReplica(service: string): Promise<void> {
    const path = `/services/${encodeURIComponent(service)}/replicas/${encodeURIComponent(this.replicaId)}`;
    const { status, body } = await this.#send('DELETE', path);
    if (status < 200 || status >= 300) {
      throw rejected(status, body);
    }
  }

  /** Every registration of this instance across services, or `null` when it has none. */
  async registrations(): Promise<ReplicaRegistration[] | null> {
    const { status, body } = await this.#send(
      'GET',
      `/replicas/${encodeURIComponent(this.replicaId)}`,
    );
    if (status === 404) {
      return null;
    }
    const parsed = this.#json(status, body);
    if (!isObject(parsed) || !Array.isArray(parsed.registrations)) {
      throw new VanguardError('response', 'unexpected admin response: no registrations');
    }
    return parsed.registrations as ReplicaRegistration[];
  }

  /**
   * Removes this instance from every service it is registered under. Call it during
   * graceful shutdown. `false` when admin had no registration for this replica ID.
   */
  async deregister(): Promise<boolean> {
    const { status, body } = await this.#send(
      'DELETE',
      `/replicas/${encodeURIComponent(this.replicaId)}`,
    );
    if (status === 204) {
      this.#logger.info('deregistered the replica from Vanguard', {
        event: 'sdk.deregistered',
        replica_id: this.replicaId,
      });
      return true;
    }
    if (status === 404) {
      return false;
    }
    throw rejected(status, body);
  }

  async #call(method: string, path: string, body?: unknown): Promise<unknown> {
    const response = await this.#send(method, path, body);
    return this.#json(response.status, response.body);
  }

  #json(status: number, body: string): unknown {
    if (status < 200 || status >= 300) {
      throw rejected(status, body);
    }
    try {
      return JSON.parse(body);
    } catch (cause) {
      throw new VanguardError('response', 'unexpected admin response: not JSON', { cause });
    }
  }

  async #send(
    method: string,
    path: string,
    body?: unknown,
  ): Promise<{ status: number; body: string }> {
    const headers: Record<string, string> = { [REPLICA_ID_HEADER]: this.replicaId };
    let payload: string | undefined;
    if (body !== undefined) {
      headers['content-type'] = 'application/json';
      payload = JSON.stringify(body);
    }
    try {
      const response = await this.#fetch(`${this.#base}${path}`, {
        method,
        headers,
        ...(payload === undefined ? {} : { body: payload }),
        signal: AbortSignal.timeout(this.#timeoutMs),
      });
      return { status: response.status, body: await response.text() };
    } catch (cause) {
      throw new VanguardError('transport', `admin request failed: ${describe(cause)}`, { cause });
    }
  }

  #logRegistration(registration: Registration): void {
    const { service, version } = registration;
    const fields = {
      event: 'sdk.registered',
      service,
      version,
      replica_id: registration.replica_id,
      status: registration.status,
      current_version: registration.current_version,
      gateway_id: registration.gateway?.id,
      readiness: registration.readiness?.state,
    };
    if (registration.readiness !== undefined && registration.readiness.state !== 'ready') {
      this.#logger.warn('registered replica is not ready according to Vanguard', {
        ...fields,
        event: 'sdk.replica_unready',
        reason: registration.readiness.reason,
      });
    }
    switch (registration.status) {
      case 'current':
        this.#logger.info(`registered ${service} ${version}, the current version`, fields);
        break;
      case 'outdated':
        this.#logger.warn(
          `registered ${service} ${version} as outdated: version ${registration.current_version ?? 'none'} is current, so this replica receives no new requests`,
          fields,
        );
        break;
      case 'conflict':
        this.#logger.error(
          `registered ${service} ${version} in conflict, so this replica receives no requests: ${registration.reason ?? 'its rules differ from the stored rules'}. Raise the service version whenever the rules change`,
          fields,
        );
        break;
    }
  }
}

function parseRegistration(body: unknown): Registration {
  if (!isObject(body) || typeof body.status !== 'string' || !STATUSES.includes(body.status)) {
    throw new VanguardError('response', 'unexpected admin response: no replica status');
  }
  if (typeof body.version !== 'string') {
    throw new VanguardError('response', 'unexpected admin response: no version');
  }
  const current = body.current_version;
  if (current !== null && current !== undefined && typeof current !== 'string') {
    throw new VanguardError('response', 'unexpected admin response: current_version');
  }
  const keys = body.signing_keys ?? [];
  if (!Array.isArray(keys)) {
    throw new VanguardError('response', 'unexpected admin response: signing_keys');
  }
  const registration: Registration = {
    status: body.status as ReplicaStatus,
    version: body.version,
    current_version: current ?? null,
    signing_keys: keys.map(parseKey),
    service: '',
    replica_id: '',
    provided_middleware: [],
  };
  if (typeof body.reason === 'string') {
    registration.reason = body.reason;
  }
  if (body.gateway !== undefined) registration.gateway = parseGateway(body.gateway);
  if (body.readiness !== undefined) registration.readiness = parseReadiness(body.readiness);
  if (body.endpoint !== undefined) registration.endpoint = parseReplicaEndpoint(body.endpoint);
  return registration;
}

function parseGateway(value: unknown): GatewayDetails {
  if (!isObject(value) || typeof value.id !== 'string' || typeof value.development !== 'boolean') {
    throw new VanguardError('response', 'unexpected admin response: gateway');
  }
  if (!Array.isArray(value.endpoints)) {
    throw new VanguardError('response', 'unexpected admin response: gateway endpoints');
  }
  return {
    id: value.id,
    development: value.development,
    endpoints: value.endpoints.map(parseGatewayEndpoint),
  };
}

function parseGatewayEndpoint(value: unknown): GatewayEndpoint {
  if (
    !isObject(value) ||
    typeof value.group !== 'string' ||
    typeof value.address !== 'string' ||
    typeof value.tls !== 'boolean'
  ) {
    throw new VanguardError('response', 'unexpected admin response: gateway endpoint');
  }
  return { group: value.group, address: value.address, tls: value.tls };
}

function parseReadiness(value: unknown): Readiness {
  if (!isObject(value) || typeof value.state !== 'string') {
    throw new VanguardError('response', 'unexpected admin response: readiness');
  }
  return {
    state: value.state,
    ...(typeof value.path === 'string' ? { path: value.path } : {}),
    ...(typeof value.address === 'string' ? { address: value.address } : {}),
    ...(typeof value.reason === 'string' ? { reason: value.reason } : {}),
    ...(typeof value.checked_at_ms === 'number' ? { checked_at_ms: value.checked_at_ms } : {}),
  };
}

function parseReplicaEndpoint(value: unknown): ReplicaEndpoint {
  if (!isObject(value) || typeof value.url !== 'string') {
    throw new VanguardError('response', 'unexpected admin response: endpoint');
  }
  return {
    url: value.url,
    ...(typeof value.ip === 'string' ? { ip: value.ip } : {}),
  };
}

function parseKey(key: unknown): GatewayPublicKey {
  if (
    !isObject(key) ||
    typeof key.generation !== 'number' ||
    typeof key.algorithm !== 'string' ||
    typeof key.public_key !== 'string'
  ) {
    throw new VanguardError('response', 'unexpected admin response: a signing key');
  }
  return {
    generation: key.generation,
    algorithm: key.algorithm,
    public_key: key.public_key,
    created_at: typeof key.created_at === 'string' ? key.created_at : '',
  };
}

function rejected(status: number, body: string): VanguardError {
  let message = body;
  try {
    const parsed: unknown = JSON.parse(body);
    if (isObject(parsed) && typeof parsed.message === 'string') {
      message = parsed.message;
    }
  } catch {
    // Not JSON: keep the text.
  }
  return new VanguardError('rejected', `admin API answered ${status}: ${message}`, { status });
}

export function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function describe(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
