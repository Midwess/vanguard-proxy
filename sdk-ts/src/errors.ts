/** What went wrong in an admin call or with the SDK's configuration. */
export type VanguardErrorKind =
  /** The admin URL is not an `http://host[:port]` URL. */
  | 'invalid_url'
  /** The replica ID is not 1 to 128 characters of `[A-Za-z0-9._:-]`, or is `.` or `..`. */
  | 'invalid_replica_id'
  /** The service version is not SemVer 2.0.0, or is longer than 128 bytes. Nothing was sent. */
  | 'invalid_version'
  /** The admin request could not be sent or its answer could not be read. */
  | 'transport'
  /** The admin API answered with an error status; `status` and the message say which. */
  | 'rejected'
  /** The admin API answered with a body this SDK does not understand. */
  | 'response'
  /** A published gateway signing key this SDK cannot verify with. */
  | 'invalid_signing_key';

export class VanguardError extends Error {
  override readonly name = 'VanguardError';
  /** The admin API's HTTP status, for `rejected`. */
  readonly status: number | undefined;

  constructor(
    readonly kind: VanguardErrorKind,
    message: string,
    options: { status?: number; cause?: unknown } = {},
  ) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause });
    this.status = options.status;
  }
}
