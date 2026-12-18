/**
 * Finds Vanguard proxy instances for this client, by region.
 *
 * The directory caches the admin API's list of live proxy instances and refreshes it
 * during a pick once it is older than the refresh interval (30 s ±10%), so nothing runs in
 * the background. Only one caller refreshes at a time; the others keep using the cached
 * list (or wait for the first one). A failed refresh keeps the list and backs off.
 *
 * Picks prefer the caller's region, then the regions in the configured order, then the
 * remaining regions, and choose at random within that tier. An instance that refused a
 * connection is skipped for 30 s, and the failure brings the next refresh forward (at most
 * every 2 s), because a refused connection usually means the list is stale.
 */

import { isObject } from './admin.js';
import { formatEndpoint, parseIp } from './ip.js';
import { consoleLogger, type Logger } from './log.js';

export type DiscoveryErrorKind =
  | 'invalid_admin_url'
  /** No live proxy instance is known and no fallback is configured. */
  | 'no_instance'
  | 'invalid_request'
  /** The proxy accepted the request and then failed; it was not retried. */
  | 'request'
  /** Every attempt failed to connect. */
  | 'unreachable';

export class DiscoveryError extends Error {
  override readonly name = 'DiscoveryError';

  constructor(
    readonly kind: DiscoveryErrorKind,
    message: string,
    options: { cause?: unknown } = {},
  ) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause });
  }
}

/** How the directory chooses and refreshes proxy instances. Times are in milliseconds. */
export interface DirectoryOptions {
  /** Structured logger for discovery decisions. */
  logger?: Logger;
  /** This client's region: `VANGUARD_REGION`, else `RAILWAY_REPLICA_REGION`. */
  region?: string | undefined;
  /** Regions to try, in order, when this client's region has no live instance. */
  regionOrder?: string[];
  /** `host:port` to use when no instance is known (`VANGUARD_PROXY_FALLBACK`). */
  fallback?: string | undefined;
  /** How long a fetched list is used before a pick refreshes it (±10%); 30 s. */
  refreshIntervalMs?: number;
  /** The shortest gap between refreshes caused by failures, and the first back-off; 2 s. */
  retrySpacingMs?: number;
  /** The longest back-off after repeated failed refreshes; 30 s. */
  maxBackoffMs?: number;
  /** How long an instance that refused a connection is skipped; 30 s. */
  skipForMs?: number;
  /** How long a refresh may take; 500 ms. */
  fetchTimeoutMs?: number;
  /** The `fetch` the directory lists instances with; the global one by default. */
  fetch?: typeof fetch;
}

type Settings = Required<Omit<DirectoryOptions, 'region' | 'fallback' | 'logger'>> &
  Pick<DirectoryOptions, 'region' | 'fallback'>;

/** Reads `VANGUARD_REGION` (else `RAILWAY_REPLICA_REGION`), `VANGUARD_REGION_ORDER` and `VANGUARD_PROXY_FALLBACK`. */
export function directoryOptionsFromEnv(
  env: Record<string, string | undefined> = processEnv(),
): DirectoryOptions {
  const value = (name: string) => {
    const found = env[name];
    return found !== undefined && found.trim() !== '' ? found : undefined;
  };
  return {
    region: value('VANGUARD_REGION') ?? value('RAILWAY_REPLICA_REGION'),
    regionOrder: (value('VANGUARD_REGION_ORDER') ?? '')
      .split(',')
      .map((region) => region.trim())
      .filter((region) => region !== ''),
    fallback: value('VANGUARD_PROXY_FALLBACK'),
  };
}

function processEnv(): Record<string, string | undefined> {
  const process = (globalThis as { process?: { env?: Record<string, string | undefined> } })
    .process;
  return process?.env ?? {};
}

/** One proxy instance to send a request to. */
export interface ProxyTarget {
  /** The registry ID; `undefined` for the configured fallback. */
  readonly id: string | undefined;
  readonly region: string | undefined;
  /** `host:port` of the cleartext listener, IPv6 in brackets. */
  readonly authority: string;
  /** `host:port` of the HTTPS listener, when the instance has one. */
  readonly httpsAuthority: string | undefined;
}

interface Entry {
  readonly target: ProxyTarget;
  /** Skipped until this time (`performance.now()` milliseconds); carried into the next view. */
  skipUntil: number;
}

interface View {
  readonly tag: string | undefined;
  readonly instances: Entry[];
  /** Indices into `instances`, best tier first; no tier is empty. */
  readonly tiers: number[][];
}

interface Listed {
  id: string;
  region: string;
  address: string;
  http_port: number;
  https_port: number | null;
}

/** A shared cache of live proxy instances. */
export class ProxyDirectory {
  readonly options: Readonly<Settings>;
  readonly #instancesUrl: string;
  readonly #fetch: typeof fetch;
  readonly #logger: Logger;
  #view: View | undefined;
  #refreshing: Promise<void> | undefined;
  #refreshAt = 0;
  #lastAttempt = 0;
  #failures = 0;
  #usingFallback = false;

  /** A directory over the admin API at `adminUrl`, such as `http://vanguard-admin:8001`. */
  constructor(adminUrl: string, options: DirectoryOptions = {}) {
    const base = adminUrl.replace(/\/+$/, '');
    let url: URL | undefined;
    try {
      url = new URL(base);
    } catch {
      url = undefined;
    }
    if (url?.protocol !== 'http:' || url.host === '') {
      throw new DiscoveryError('invalid_admin_url', `invalid admin URL: ${adminUrl}`);
    }
    this.#instancesUrl = `${base}/proxy-instances`;
    this.#fetch = options.fetch ?? globalThis.fetch.bind(globalThis);
    this.#logger = options.logger ?? consoleLogger;
    this.options = Object.freeze({
      region: options.region,
      regionOrder: options.regionOrder ?? [],
      fallback: options.fallback,
      refreshIntervalMs: options.refreshIntervalMs ?? 30_000,
      retrySpacingMs: options.retrySpacingMs ?? 2_000,
      maxBackoffMs: options.maxBackoffMs ?? 30_000,
      skipForMs: options.skipForMs ?? 30_000,
      fetchTimeoutMs: options.fetchTimeoutMs ?? 500,
      fetch: this.#fetch,
    });
  }

  /** An instance for the next request, refreshing the list first when it is due. */
  pick(): Promise<ProxyTarget> {
    return this.pickExcept([]);
  }

  /** Like `pick`, avoiding the instances in `tried` (by ID) when any other instance is known. */
  async pickExcept(tried: readonly string[]): Promise<ProxyTarget> {
    await this.#refreshIfDue();
    const chosen = this.#view && choose(this.#view, performance.now(), tried);
    if (chosen) {
      this.#selectedDiscoveredProxy();
      this.#logger.debug('selected a live proxy instance', {
        event: 'sdk.proxy_found',
        id: chosen.id,
        region: chosen.region,
        authority: chosen.authority,
      });
      return chosen;
    }
    const target = this.#fallback();
    if (!target) {
      throw new DiscoveryError(
        'no_instance',
        'no live proxy instance is known and no fallback is configured',
      );
    }
    return target;
  }

  /** Every instance in the best tier that has any, for clients that balance over a set, or the fallback. */
  async bestTier(): Promise<ProxyTarget[]> {
    await this.#refreshIfDue();
    const view = this.#view;
    const tier = view?.tiers[0];
    if (view && tier) {
      this.#selectedDiscoveredProxy();
      return tier.flatMap((index) => {
        const entry = view.instances[index];
        return entry ? [entry.target] : [];
      });
    }
    const fallback = this.#fallback();
    return fallback ? [fallback] : [];
  }

  /**
   * Records that connecting to `target` failed before any request bytes were sent: it is
   * skipped for a while, and the list is refreshed early.
   */
  reportFailure(target: ProxyTarget): void {
    const now = performance.now();
    const entry = this.#view?.instances.find((candidate) => candidate.target.id === target.id);
    const newlySkipped = entry !== undefined && entry.skipUntil <= now;
    const skipMs = this.options.skipForMs;
    if (entry) entry.skipUntil = now + skipMs;
    const earliest = this.#lastAttempt + this.options.retrySpacingMs;
    this.#refreshAt = Math.min(this.#refreshAt, Math.max(earliest, now));
    const fields = { event: 'sdk.proxy_connect_failed', id: target.id };
    if (newlySkipped) {
      this.#logger.warn(
        'could not connect to a Vanguard proxy and marked it temporarily unavailable',
        {
          ...fields,
          region: target.region,
          skip_ms: skipMs,
        },
      );
    } else {
      this.#logger.debug('could not connect to a Vanguard proxy', fields);
    }
  }

  #fallback(): ProxyTarget | undefined {
    const authority = this.options.fallback;
    if (authority === undefined) {
      this.#logger.debug('no usable proxy instance or configured fallback', {
        event: 'sdk.proxy_unavailable',
      });
      return undefined;
    }
    if (!this.#usingFallback) {
      this.#usingFallback = true;
      this.#logger.warn('using the configured Vanguard proxy fallback', {
        event: 'sdk.proxy_fallback',
      });
    }
    return { id: undefined, region: undefined, authority, httpsAuthority: undefined };
  }

  #selectedDiscoveredProxy(): void {
    if (this.#usingFallback) {
      this.#usingFallback = false;
      this.#logger.info('resumed using discovered Vanguard proxy instances', {
        event: 'sdk.proxy_fallback_recovered',
      });
    }
  }

  async #refreshIfDue(): Promise<void> {
    const cached = this.#view !== undefined;
    if (cached && performance.now() < this.#refreshAt) {
      return;
    }
    if (this.#refreshing) {
      // Another caller is refreshing; use the cached list, or wait for the first.
      if (!cached) {
        await Promise.race([this.#refreshing, delay(this.options.fetchTimeoutMs)]);
      }
      return;
    }
    this.#refreshing = this.#refresh().finally(() => {
      this.#refreshing = undefined;
    });
    await this.#refreshing;
  }

  async #refresh(): Promise<void> {
    const now = performance.now();
    this.#lastAttempt = now;
    let changed: View | undefined;
    try {
      const fetched = await this.#fetchListing(this.#view?.tag);
      if (fetched) {
        changed = buildView(fetched.tag, fetched.listing, this.options, this.#view);
        this.#view = changed;
      }
      this.#failures = 0;
      const interval = this.options.refreshIntervalMs * (0.9 + 0.2 * Math.random());
      this.#refreshAt = now + interval;
    } catch (error) {
      const failures = Math.min(this.#failures, 16);
      this.#failures += 1;
      const backoff = Math.min(
        this.options.retrySpacingMs * 2 ** failures,
        this.options.maxBackoffMs,
      );
      this.#refreshAt = now + backoff;
      const kind =
        error instanceof ListingError
          ? error.kind
          : error instanceof Error && error.name === 'TimeoutError'
            ? 'timeout'
            : 'transport';
      this.#logger.warn('could not refresh the live proxy instance list', {
        event: 'sdk.proxy_list_refresh_failed',
        kind,
        status: error instanceof ListingError ? error.status : undefined,
        cached_instances: this.#view?.instances.length ?? 0,
        retry_in_ms: backoff,
      });
      return;
    }
    if (changed) {
      this.#logger.info('refreshed the live proxy instance list', {
        event: 'sdk.proxy_list_refreshed',
        instances: changed.instances.length,
      });
    } else {
      this.#logger.debug('the live proxy instance list is unchanged', {
        event: 'sdk.proxy_list_unchanged',
      });
    }
  }

  /** The listing, or `undefined` when it is unchanged (`304`). Throws on any failure. */
  async #fetchListing(
    tag: string | undefined,
  ): Promise<{ tag: string | undefined; listing: Listed[] } | undefined> {
    const response = await this.#fetch(this.#instancesUrl, {
      headers: tag === undefined ? {} : { 'if-none-match': tag },
      signal: AbortSignal.timeout(this.options.fetchTimeoutMs),
    });
    if (response.status === 304) {
      await response.body?.cancel();
      return undefined;
    }
    if (response.status !== 200) {
      await response.body?.cancel();
      throw new ListingError('unexpected_status', response.status);
    }
    const body: unknown = await response.json().catch((error: unknown) => {
      if (error instanceof SyntaxError) throw new ListingError('invalid_listing');
      throw error;
    });
    if (!isObject(body) || !Array.isArray(body.data)) {
      throw new ListingError('invalid_listing');
    }
    const listing = body.data.map((item: unknown): Listed => {
      if (
        !isObject(item) ||
        typeof item.id !== 'string' ||
        typeof item.region !== 'string' ||
        typeof item.address !== 'string' ||
        !parseIp(item.address) ||
        typeof item.http_port !== 'number'
      ) {
        throw new ListingError('invalid_listing');
      }
      return {
        id: item.id,
        region: item.region,
        address: item.address,
        http_port: item.http_port,
        https_port: typeof item.https_port === 'number' ? item.https_port : null,
      };
    });
    return { tag: response.headers.get('etag') ?? undefined, listing };
  }
}

class ListingError extends Error {
  constructor(
    readonly kind: 'unexpected_status' | 'invalid_listing',
    readonly status?: number,
  ) {
    super(kind);
  }
}

function buildView(
  tag: string | undefined,
  listing: Listed[],
  options: Readonly<Settings>,
  previous: View | undefined,
): View {
  const instances: Entry[] = listing.map((listed) => ({
    target: Object.freeze({
      id: listed.id,
      region: listed.region,
      authority: formatEndpoint({ address: listed.address, port: listed.http_port }),
      httpsAuthority:
        listed.https_port === null
          ? undefined
          : formatEndpoint({ address: listed.address, port: listed.https_port }),
    }),
    skipUntil: previous?.instances.find((entry) => entry.target.id === listed.id)?.skipUntil ?? 0,
  }));
  const order: string[] = options.region === undefined ? [] : [options.region];
  for (const region of options.regionOrder) {
    if (!order.includes(region)) {
      order.push(region);
    }
  }
  const tiers: number[][] = Array.from({ length: order.length + 1 }, () => []);
  instances.forEach((entry, index) => {
    const position = order.indexOf(entry.target.region ?? '');
    tiers[position === -1 ? order.length : position]?.push(index);
  });
  return { tag, instances, tiers: tiers.filter((tier) => tier.length > 0) };
}

/**
 * A random instance from the best tier that has one not skipped and not tried; when every
 * untried instance is skipped, any untried instance rather than none.
 */
function choose(view: View, now: number, tried: readonly string[]): ProxyTarget | undefined {
  const untried = (index: number) => {
    const id = view.instances[index]?.target.id;
    return id === undefined || !tried.includes(id);
  };
  const ready = (index: number) => (view.instances[index]?.skipUntil ?? 0) <= now;
  for (const tier of view.tiers) {
    const index = sample(tier.filter((index) => untried(index) && ready(index)));
    if (index !== undefined) {
      return view.instances[index]?.target;
    }
  }
  const index = sample(view.tiers.flat().filter(untried));
  return index === undefined ? undefined : view.instances[index]?.target;
}

function sample(candidates: number[]): number | undefined {
  return candidates.length === 0
    ? undefined
    : candidates[Math.floor(Math.random() * candidates.length)];
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
