//! `response-transformer`: edits response headers before they reach the client.
//!
//! Kong reference: 3.9.5, `kong/plugins/response-transformer/{schema,header_transformer}.lua`
//! and `spec/03-plugins/15-response-transformer/01-header_transformer_spec.lua`. Same
//! order (`remove`, `rename`, `replace`, `add`, `append`), and like Kong, `rename`,
//! `replace`, and `add` test for a header in the response as it arrived, before any edit.
//! A `remove` entry may carry a `:value` suffix, which is ignored.
//!
//! Intentional differences:
//! - Every `json` and `json_types` operation is rejected: Vanguard never reads bodies.
//! - Headers that frame the message or the connection (`content-length`,
//!   `transfer-encoding`, and hop-by-hop headers) cannot be written, because changing them
//!   would corrupt the streamed body.
//! - Renaming a header to its own name keeps it; Kong sets and then clears it.

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Targets {
    #[serde(default)]
    pub json: Vec<String>,
    #[serde(default)]
    pub headers: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TypedTargets {
    #[serde(default)]
    pub json: Vec<String>,
    #[serde(default)]
    pub json_types: Vec<String>,
    #[serde(default)]
    pub headers: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub remove: Targets,
    #[serde(default)]
    pub rename: Targets,
    #[serde(default)]
    pub replace: TypedTargets,
    #[serde(default)]
    pub add: TypedTargets,
    #[serde(default)]
    pub append: TypedTargets,
}

/// Headers that frame the message or the connection.
const FRAMING: [&str; 8] = [
    "connection",
    "content-length",
    "keep-alive",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

/// The header a `remove` entry names: the part before any colon.
pub fn removed_name(entry: &str) -> &str {
    entry.split_once(':').map_or(entry, |(name, _)| name)
}

impl Config {
    pub(crate) fn check(&self) -> Result<(), &'static str> {
        let body = !self.remove.json.is_empty()
            || !self.rename.json.is_empty()
            || [&self.replace, &self.add, &self.append]
                .iter()
                .any(|targets| !targets.json.is_empty() || !targets.json_types.is_empty());
        if body {
            return Err(
                "json transformations are not supported: Vanguard never reads response bodies",
            );
        }
        let header_name = |name: &str| http::HeaderName::from_bytes(name.as_bytes()).is_ok();
        let writable = |name: &str| {
            !FRAMING
                .iter()
                .any(|framing| name.eq_ignore_ascii_case(framing))
        };
        if !self
            .remove
            .headers
            .iter()
            .all(|entry| header_name(removed_name(entry)))
        {
            return Err("remove.headers entries must be header names");
        }
        for entry in &self.rename.headers {
            match crate::request_transformer::pair(entry) {
                Some((old, new)) if header_name(old) && header_name(new) => {
                    if !writable(new) {
                        return Err("framing and hop-by-hop headers cannot be written");
                    }
                }
                _ => return Err("rename.headers entries must be old_name:new_name"),
            }
        }
        for entry in self
            .replace
            .headers
            .iter()
            .chain(&self.add.headers)
            .chain(&self.append.headers)
        {
            match crate::request_transformer::pair(entry) {
                Some((name, value))
                    if header_name(name)
                        && !value.is_empty()
                        && http::HeaderValue::from_str(value).is_ok() =>
                {
                    if !writable(name) {
                        return Err("framing and hop-by-hop headers cannot be written");
                    }
                }
                _ => return Err("header entries must be name:value with a valid value"),
            }
        }
        Ok(())
    }
}
