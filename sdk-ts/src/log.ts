/**
 * Where the SDK reports registrations, proxy discovery, refused connections and callbacks,
 * and failed key refetches. Every message has a stable `event` field, like the Rust SDK's
 * log records (`sdk.hello_rejected`, `sdk.request_refused`, ...).
 */
export interface Logger {
  debug(message: string, fields?: Record<string, unknown>): void;
  info(message: string, fields?: Record<string, unknown>): void;
  warn(message: string, fields?: Record<string, unknown>): void;
  error(message: string, fields?: Record<string, unknown>): void;
}

const PREFIX = '[vanguard-sdk]';

/** Writes info, warnings and errors to the console; debug messages are dropped. */
export const consoleLogger: Logger = {
  debug() {},
  info(message, fields) {
    console.info(PREFIX, message, ...(fields ? [fields] : []));
  },
  warn(message, fields) {
    console.warn(PREFIX, message, ...(fields ? [fields] : []));
  },
  error(message, fields) {
    console.error(PREFIX, message, ...(fields ? [fields] : []));
  },
};

/** Drops everything. */
export const silentLogger: Logger = {
  debug() {},
  info() {},
  warn() {},
  error() {},
};
