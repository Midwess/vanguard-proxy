// Local checks the admin API applies too; the SDK repeats them to fail before sending.

const REPLICA_ID = /^[A-Za-z0-9._:-]{1,128}$/;

/** 1 to 128 characters of `[A-Za-z0-9._:-]`, other than `.` and `..` (dot path segments). */
export function validReplicaId(value: string): boolean {
  return REPLICA_ID.test(value) && value !== '.' && value !== '..';
}

const NUMERIC = '0|[1-9]\\d*';
const IDENTIFIER = `(?:${NUMERIC}|\\d*[A-Za-z-][0-9A-Za-z-]*)`;
// https://semver.org/#is-there-a-suggested-regular-expression-regex-to-check-a-semver-string
const SEMVER = new RegExp(
  `^(${NUMERIC})\\.(${NUMERIC})\\.(${NUMERIC})` +
    `(?:-${IDENTIFIER}(?:\\.${IDENTIFIER})*)?` +
    '(?:\\+[0-9A-Za-z-]+(?:\\.[0-9A-Za-z-]+)*)?$',
);
const U64_MAX = 18446744073709551615n;

/**
 * SemVer 2.0.0 and at most 128 bytes, with major, minor and patch within 64 bits: the
 * rule admin applies (it parses with Rust's `semver` crate).
 */
export function validVersion(value: string): boolean {
  if (value.length > 128) {
    return false;
  }
  const match = SEMVER.exec(value);
  if (!match) {
    return false;
  }
  return [match[1], match[2], match[3]].every((part) => BigInt(part ?? '0') <= U64_MAX);
}
