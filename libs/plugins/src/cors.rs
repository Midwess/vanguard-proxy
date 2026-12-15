//! `cors`: answers browser preflight requests and adds CORS headers to responses.
//!
//! Kong reference: 3.9.5, `kong/plugins/cors/{schema,handler}.lua` and
//! `spec/03-plugins/13-cors/01-access_spec.lua`. Same fields and defaults (all nine methods,
//! `credentials`, `private_network`, and `preflight_continue` false; other fields unset).
//!
//! Intentional differences:
//! - Origin patterns use the `regex` crate (RE2 syntax) instead of PCRE, so look-around and
//!   back-references are rejected.
//! - `headers`, `exposed_headers`, and the joined method list must be valid header values.
//! - `max_age` must be a non-negative number.

use serde::{Deserialize, Serialize};
use serde_json::Number;

pub const METHODS: [&str; 9] = [
    "GET", "HEAD", "PUT", "PATCH", "POST", "DELETE", "OPTIONS", "TRACE", "CONNECT",
];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub origins: Option<Vec<String>>,
    #[serde(default)]
    pub headers: Option<Vec<String>>,
    #[serde(default)]
    pub exposed_headers: Option<Vec<String>>,
    /// `null` means the default list, as in Kong.
    #[serde(default = "default_methods")]
    pub methods: Option<Vec<String>>,
    #[serde(default)]
    pub max_age: Option<Number>,
    #[serde(default)]
    pub credentials: bool,
    #[serde(default)]
    pub private_network: bool,
    #[serde(default)]
    pub preflight_continue: bool,
}

fn default_methods() -> Option<Vec<String>> {
    Some(METHODS.iter().map(|method| (*method).to_owned()).collect())
}

/// An origin entry as Kong interprets it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OriginPattern<'a> {
    Any,
    /// Letters, digits, `.`, `:`, `/`, and `-` only: compared literally.
    Literal(&'a str),
    /// Anything else is a regular expression, anchored at both ends.
    Regex(String),
}

impl Config {
    /// How each configured origin is matched.
    pub fn origin_patterns(&self) -> impl Iterator<Item = OriginPattern<'_>> {
        self.origins
            .iter()
            .flatten()
            .map(|origin| origin_pattern(origin))
    }

    pub(crate) fn check(&self) -> Result<(), &'static str> {
        for pattern in self.origin_patterns() {
            if let OriginPattern::Regex(regex) = pattern {
                regex::Regex::new(&regex)
                    .map_err(|_| "origins must be * or valid regular expressions")?;
            }
        }
        if self
            .methods
            .iter()
            .flatten()
            .any(|method| !METHODS.contains(&method.as_str()))
        {
            return Err(
                "methods may only contain GET, HEAD, PUT, PATCH, POST, DELETE, OPTIONS, TRACE, CONNECT",
            );
        }
        for list in [&self.headers, &self.exposed_headers].into_iter().flatten() {
            if http::HeaderValue::from_str(&list.join(",")).is_err() {
                return Err("headers and exposed_headers must be valid header values");
            }
        }
        if self
            .max_age
            .as_ref()
            .is_some_and(|age| age.as_f64().is_none_or(|age| age < 0.0))
        {
            return Err("max_age must be a non-negative number");
        }
        Ok(())
    }
}

fn origin_pattern(origin: &str) -> OriginPattern<'_> {
    if origin == "*" {
        return OriginPattern::Any;
    }
    if origin
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b".:/-".contains(&b))
    {
        return OriginPattern::Literal(origin);
    }
    // Kong 0.x did not anchor patterns; users may have anchored them explicitly.
    let body = origin.strip_prefix('^').unwrap_or(origin);
    let body = body.strip_suffix('$').unwrap_or(body);
    OriginPattern::Regex(format!("^(?:{body})$"))
}
