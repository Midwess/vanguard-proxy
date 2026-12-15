//! `request-transformer`: edits the request head before it is forwarded.
//!
//! Kong reference: 3.9.5, `kong/plugins/request-transformer/{schema,access}.lua` and
//! `spec/03-plugins/36-request-transformer/02-access_spec.lua`. Same operations and order:
//! `replace.uri`, `http_method`, then headers and query string each through `remove`,
//! `rename` (when present), `replace` (when present; `host` always), `add` (when absent),
//! and `append`.
//!
//! Intentional differences, from Vanguard never reading request bodies:
//! - Every `body` operation is rejected.
//! - Changing the method to `GET`, `HEAD`, or `TRACE` does not move a form body into the
//!   query string.
//!
//! Values are literal: Kong's `$(...)` Lua templates are rejected. A `host` header value
//! must be a valid authority because it becomes the upstream `Host` or `:authority`.

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Targets {
    #[serde(default)]
    pub body: Vec<String>,
    #[serde(default)]
    pub headers: Vec<String>,
    #[serde(default)]
    pub querystring: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplaceTargets {
    #[serde(default)]
    pub body: Vec<String>,
    #[serde(default)]
    pub headers: Vec<String>,
    #[serde(default)]
    pub querystring: Vec<String>,
    #[serde(default)]
    pub uri: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub http_method: Option<String>,
    #[serde(default)]
    pub remove: Targets,
    #[serde(default)]
    pub rename: Targets,
    #[serde(default)]
    pub replace: ReplaceTargets,
    #[serde(default)]
    pub add: Targets,
    #[serde(default)]
    pub append: Targets,
}

/// Splits Kong's `name:value` entry at its first colon.
pub fn pair(entry: &str) -> Option<(&str, &str)> {
    let (name, value) = entry.split_once(':')?;
    (!name.is_empty()).then_some((name, value))
}

impl Config {
    pub(crate) fn check(&self) -> Result<(), &'static str> {
        let bodies = [
            &self.remove.body,
            &self.rename.body,
            &self.replace.body,
            &self.add.body,
            &self.append.body,
        ];
        if bodies.iter().any(|body| !body.is_empty()) {
            return Err(
                "body transformations are not supported: Vanguard never reads request bodies",
            );
        }
        if let Some(method) = &self.http_method {
            let valid = !method.is_empty() && method.bytes().all(|b| b.is_ascii_uppercase());
            if !valid {
                return Err("http_method must be an uppercase HTTP method");
            }
        }
        // Like Kong, the path is percent-encoded where needed when it is applied.
        if self
            .replace
            .uri
            .as_deref()
            .is_some_and(|uri| !uri.starts_with('/'))
        {
            return Err("replace.uri must start with /");
        }
        let header_name = |name: &str| http::HeaderName::from_bytes(name.as_bytes()).is_ok();
        if !self.remove.headers.iter().all(|name| header_name(name)) {
            return Err("remove.headers entries must be header names");
        }
        for entry in &self.rename.headers {
            match pair(entry) {
                Some((old, new)) if header_name(old) && header_name(new) => {}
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
            match pair(entry) {
                Some((name, value))
                    if header_name(name)
                        && !value.is_empty()
                        && http::HeaderValue::from_str(value).is_ok() =>
                {
                    // A `host` value becomes the upstream authority.
                    if name.eq_ignore_ascii_case("host")
                        && http::uri::Authority::try_from(value).is_err()
                    {
                        return Err("a host header value must be a valid authority");
                    }
                }
                _ => return Err("header entries must be name:value with a valid value"),
            }
        }
        for entry in &self.rename.querystring {
            match pair(entry) {
                Some((_, new)) if !new.is_empty() => {}
                _ => return Err("rename.querystring entries must be old_name:new_name"),
            }
        }
        for entry in self
            .replace
            .querystring
            .iter()
            .chain(&self.add.querystring)
            .chain(&self.append.querystring)
        {
            match pair(entry) {
                Some((_, value)) if !value.is_empty() => {}
                _ => return Err("querystring entries must be name:value"),
            }
        }
        let templated = self
            .replace
            .headers
            .iter()
            .chain(&self.add.headers)
            .chain(&self.append.headers)
            .chain(&self.replace.querystring)
            .chain(&self.add.querystring)
            .chain(&self.append.querystring)
            .chain(self.replace.uri.iter())
            .any(|value| value.contains("$("));
        if templated {
            return Err("$(...) templates are not supported");
        }
        Ok(())
    }
}
