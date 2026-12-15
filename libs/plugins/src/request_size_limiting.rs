//! `request-size-limiting`: rejects requests whose declared `Content-Length` exceeds a limit.
//!
//! Kong reference: 3.9.5, `kong/plugins/request-size-limiting/{schema,handler}.lua` and
//! `spec/03-plugins/12-request-size-limiting`. Same fields and defaults (128 megabytes,
//! units of 1024, `require_content_length: false`), the same `413`/`417` statuses, and
//! the same `411` when a length is required.
//!
//! Intentional differences:
//! - Vanguard never reads request bodies, so a request without `Content-Length` is not
//!   measured. Kong buffers and measures such bodies. With `require_content_length`,
//!   Vanguard answers `411` for every request without a valid length, including chunked
//!   requests, which Kong would buffer instead.
//! - `allowed_payload_size` must be non-negative and the byte limit must fit in 64 bits.

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default = "default_allowed_payload_size")]
    pub allowed_payload_size: u64,
    #[serde(default)]
    pub size_unit: SizeUnit,
    #[serde(default)]
    pub require_content_length: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SizeUnit {
    #[default]
    Megabytes,
    Kilobytes,
    Bytes,
}

impl SizeUnit {
    const fn bytes(self) -> u64 {
        match self {
            SizeUnit::Megabytes => 1_048_576,
            SizeUnit::Kilobytes => 1_024,
            SizeUnit::Bytes => 1,
        }
    }
}

fn default_allowed_payload_size() -> u64 {
    128
}

impl Config {
    /// The largest accepted `Content-Length`, in bytes.
    pub fn allowed_bytes(&self) -> u64 {
        self.allowed_payload_size
            .checked_mul(self.size_unit.bytes())
            .expect("validated configuration fits in 64 bits")
    }

    pub(crate) fn check(&self) -> Result<(), &'static str> {
        self.allowed_payload_size
            .checked_mul(self.size_unit.bytes())
            .map(drop)
            .ok_or("allowed_payload_size is too large for size_unit")
    }
}
