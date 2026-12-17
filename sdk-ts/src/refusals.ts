import type { HelloError } from './hello.js';
import { type Endpoint, formatEndpoint } from './ip.js';
import type { Logger } from './log.js';

/** Counts refused connections and logs them at most once a second. */
export class Refusals {
  total = 0;
  #unlogged = 0;
  #loggedAt = Number.NEGATIVE_INFINITY;

  constructor(private readonly logger: Logger) {}

  record(error: HelloError, peer: Endpoint | undefined): void {
    this.total += 1;
    const fields = {
      event: 'sdk.hello_rejected',
      peer: peer ? formatEndpoint(peer) : undefined,
      kind: error.kind,
      error: error.message,
    };
    // A peer that connects and closes without a byte is a TCP health probe.
    if (error.kind === 'closed') {
      this.logger.debug('refused a connection without a connection hello', fields);
      return;
    }
    const now = performance.now();
    if (now - this.#loggedAt < 1_000) {
      this.#unlogged += 1;
      return;
    }
    this.#loggedAt = now;
    const suppressed = this.#unlogged;
    this.#unlogged = 0;
    if (error.kind === 'wrong_service' || error.kind === 'wrong_replica') {
      this.logger.error(
        'refused a connection Vanguard opened for another service version or replica',
        { ...fields, suppressed },
      );
    } else {
      this.logger.warn('refused a connection without a valid connection hello', {
        ...fields,
        suppressed,
      });
    }
  }
}
