/**
 * The Vanguard SDK for TypeScript: register versioned service rules and replicas with a
 * Vanguard gateway, accept only Vanguard's connections, serve named middleware callbacks,
 * and call services through the gateway.
 *
 * This entry point is portable (Web-standard `fetch`, WebCrypto Ed25519, `Uint8Array`) and
 * runs on Node.js 20+, Bun and Deno. Serving needs a TCP accept loop, which lives in the
 * runtime entry points: `@midwess/vanguard-sdk/node` (Node.js, and Bun with `node:http`
 * handlers), `@midwess/vanguard-sdk/bun` and `@midwess/vanguard-sdk/deno`.
 */

export {
  AdminClient,
  type AdminClientOptions,
  detectedReplica,
  type GatewayDetails,
  type GatewayEndpoint,
  type GatewayPublicKey,
  type Listener,
  type NamedMiddleware,
  namedMiddleware,
  type PluginDefinition,
  type Protocol,
  REPLICA_ID_HEADER,
  type Readiness,
  type Registration,
  type ReplicaDefinition,
  type ReplicaDestination,
  type ReplicaEndpoint,
  type ReplicaGroupDefinition,
  type ReplicaRegistration,
  type ReplicaStatus,
  type RouteDefinition,
  replicaUrl,
  type Service,
  type ServiceRules,
} from './admin.js';
export {
  type DirectoryOptions,
  DiscoveryError,
  type DiscoveryErrorKind,
  directoryOptionsFromEnv,
  ProxyDirectory,
  type ProxyTarget,
} from './directory.js';
export { VanguardError, type VanguardErrorKind } from './errors.js';
export {
  GATEWAY_HEADERS,
  type GatewayFacts,
  gatewayFacts,
  helloOf,
  type VanguardRequestInfo,
} from './facts.js';
export {
  GatewayFetch,
  type GatewayFetchOptions,
  isConnectFailure,
  MAX_ATTEMPTS,
} from './gateway.js';
export {
  announcedLength,
  type ConnectionHello,
  HELLO_FORMAT,
  HELLO_TIMEOUT_MS,
  HELLO_TLV,
  HELLO_WINDOW_SECONDS,
  HelloError,
  type HelloErrorKind,
  HelloVerifier,
  type HelloVerifierOptions,
  MAX_HELLO_BYTES,
  type ParsedHello,
  PROXY_V2_SIGNATURE,
  PreambleReader,
  parseHello,
} from './hello.js';
export type { Endpoint } from './ip.js';
export { REFETCH_INTERVAL_MS, type SigningKeySource } from './keys.js';
export { consoleLogger, type Logger, silentLogger } from './log.js';
export {
  Approval,
  answerCallback,
  approve,
  type CallbackAnswer,
  type GatewayContext,
  type HeadersInit,
  MAX_CALLBACK_BYTES,
  MAX_RESPONSE_BYTES,
  type MiddlewareHandler,
  type MiddlewareOutcome,
  type MiddlewareRequest,
  middlewareCallback,
} from './middleware.js';
