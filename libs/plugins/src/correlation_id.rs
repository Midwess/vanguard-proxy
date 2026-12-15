//! `correlation-id`: reads or generates a request ID header and can echo it to the client.
//!
//! Kong reference: 3.9.5, `kong/plugins/correlation-id/{schema,handler}.lua` and
//! `spec/03-plugins/11-correlation-id`. Same fields and defaults (`Kong-Request-ID`,
//! `uuid#counter`, `echo_downstream: false`).
//!
//! Intentional differences:
//! - The `tracker` generator is not supported: it is built from nginx connection serials.
//! - `header_name` must be a valid HTTP header name; Kong accepts any string.

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default = "default_header_name")]
    pub header_name: String,
    #[serde(default)]
    pub generator: Generator,
    #[serde(default)]
    pub echo_downstream: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Generator {
    /// A random version 4 UUID per request.
    #[serde(rename = "uuid")]
    Uuid,
    /// A per-worker UUID followed by `#` and a per-worker request counter.
    #[default]
    #[serde(rename = "uuid#counter")]
    UuidCounter,
}

fn default_header_name() -> String {
    "Kong-Request-ID".to_owned()
}

impl Config {
    pub(crate) fn check(&self) -> Result<(), &'static str> {
        http::HeaderName::from_bytes(self.header_name.as_bytes())
            .map(drop)
            .map_err(|_| "header_name must be a valid HTTP header name")
    }
}
