//! `request-transformer` (Kong 3.9.5 reference; see `vanguard_plugins::request_transformer`).
//!
//! Only the headers it names change. The query string is rebuilt only when a query
//! operation is configured, and parameters it does not name keep their bytes and order;
//! Kong instead re-encodes every parameter and sorts them. Bodies are never read.

use crate::pipeline::exchange::{MatchedRoute, RequestHead};
use hyper::{
    HeaderMap, Method, Uri,
    header::{HOST, HeaderName, HeaderValue},
    http::uri::PathAndQuery,
};
use percent_encoding::{
    AsciiSet, CONTROLS, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode,
};
use sec::{Mut, Read};
use std::{borrow::Cow, io};
use vanguard_plugins::request_transformer::{Config, pair};

/// Characters escaped in a configured path: RFC 3986's path percent-encode set.
const PATH: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'#')
    .add(b'<')
    .add(b'>')
    .add(b'?')
    .add(b'`')
    .add(b'{')
    .add(b'}');

/// Characters escaped in added query names and values: all but unreserved, as
/// `ngx.escape_uri` does.
const QUERY: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

pub struct Compiled {
    method: Option<Method>,
    path: Option<Box<str>>,
    headers: HeaderEdits,
    /// `None` when no query operation is configured, so the query is never touched.
    query: Option<QueryEdits>,
}

#[derive(Default)]
struct HeaderEdits {
    remove: Vec<HeaderName>,
    rename: Vec<(HeaderName, HeaderName)>,
    replace: Vec<(HeaderName, HeaderValue)>,
    add: Vec<(HeaderName, HeaderValue)>,
    append: Vec<(HeaderName, HeaderValue)>,
}

#[derive(Default)]
struct QueryEdits {
    remove: Vec<Box<str>>,
    rename: Vec<(Box<str>, Box<str>)>,
    replace: Vec<(Box<str>, Box<str>)>,
    add: Vec<(Box<str>, Box<str>)>,
    append: Vec<(Box<str>, Box<str>)>,
}

impl Compiled {
    pub fn new(config: &Config) -> io::Result<Self> {
        let invalid = || {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid request-transformer configuration",
            )
        };
        let name = |name: &str| HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid());
        let pairs = |entries: &[String]| -> io::Result<Vec<(HeaderName, HeaderValue)>> {
            entries
                .iter()
                .map(|entry| {
                    let (header, value) = pair(entry).ok_or_else(invalid)?;
                    Ok((
                        name(header)?,
                        HeaderValue::from_str(value).map_err(|_| invalid())?,
                    ))
                })
                .collect()
        };
        let headers = HeaderEdits {
            remove: config
                .remove
                .headers
                .iter()
                .map(|header| name(header))
                .collect::<io::Result<_>>()?,
            rename: config
                .rename
                .headers
                .iter()
                .map(|entry| {
                    let (old, new) = pair(entry).ok_or_else(invalid)?;
                    Ok((name(old)?, name(new)?))
                })
                .collect::<io::Result<_>>()?,
            replace: pairs(&config.replace.headers)?,
            add: pairs(&config.add.headers)?,
            append: pairs(&config.append.headers)?,
        };

        let params = |entries: &[String]| -> io::Result<Vec<(Box<str>, Box<str>)>> {
            entries
                .iter()
                .map(|entry| {
                    pair(entry)
                        .map(|(name, value)| (name.into(), value.into()))
                        .ok_or_else(invalid)
                })
                .collect()
        };
        let query = QueryEdits {
            remove: config
                .remove
                .querystring
                .iter()
                .map(|name| name.as_str().into())
                .collect(),
            rename: params(&config.rename.querystring)?,
            replace: params(&config.replace.querystring)?,
            add: params(&config.add.querystring)?,
            append: params(&config.append.querystring)?,
        };
        let touches_query = !(query.remove.is_empty()
            && query.rename.is_empty()
            && query.replace.is_empty()
            && query.add.is_empty()
            && query.append.is_empty());

        Ok(Self {
            method: config
                .http_method
                .as_deref()
                .map(|method| Method::from_bytes(method.as_bytes()).map_err(|_| invalid()))
                .transpose()?,
            path: config
                .replace
                .uri
                .as_deref()
                .map(|uri| utf8_percent_encode(uri, PATH).to_string().into()),
            headers,
            query: touches_query.then_some(query),
        })
    }
}

impl HeaderEdits {
    /// Applies the edits in Kong's order. Kong drops `host` from the headers it edits, so
    /// removing, renaming, or adding `host` does nothing; replacing or appending it (or
    /// renaming a header to it) sets the upstream host, which is returned.
    fn apply(&self, headers: &mut HeaderMap) -> Option<HeaderValue> {
        let mut host = None;
        for name in &self.remove {
            if name != HOST {
                headers.remove(name);
            }
        }
        for (old, new) in &self.rename {
            if old == new || old == HOST || !headers.contains_key(old) {
                continue;
            }
            let values: Vec<HeaderValue> = headers.get_all(old).iter().cloned().collect();
            headers.remove(old);
            if new == HOST {
                host = values.into_iter().next();
                continue;
            }
            // Kong overwrites a header already under the new name.
            headers.remove(new);
            for value in values {
                headers.append(new, value);
            }
        }
        for (name, value) in &self.replace {
            if name == HOST {
                host = Some(value.clone());
            } else if headers.contains_key(name) {
                headers.insert(name, value.clone());
            }
        }
        for (name, value) in &self.add {
            if name != HOST && !headers.contains_key(name) {
                headers.insert(name, value.clone());
            }
        }
        for (name, value) in &self.append {
            if name == HOST {
                host = Some(value.clone());
            } else {
                headers.append(name, value.clone());
            }
        }
        host
    }
}

/// One query parameter as received: its decoded name, for matching, and its raw bytes.
struct Param<'a> {
    name: Cow<'a, str>,
    raw_name: Cow<'a, str>,
    raw_value: Option<Cow<'a, str>>,
}

fn decode(raw: &str) -> Cow<'_, str> {
    if !raw.contains(['%', '+']) {
        return Cow::Borrowed(raw);
    }
    let spaced = raw.replace('+', " ");
    Cow::Owned(percent_decode_str(&spaced).decode_utf8_lossy().into_owned())
}

fn encoded(text: &str) -> Cow<'static, str> {
    Cow::Owned(utf8_percent_encode(text, QUERY).to_string())
}

impl QueryEdits {
    /// The edited query, in Kong's order: remove, rename, replace, add, append. Empty
    /// segments are dropped, as Kong's argument parsing does.
    fn apply(&self, query: &str) -> String {
        let mut params: Vec<Param<'_>> = query
            .split('&')
            .filter(|segment| !segment.is_empty())
            .map(|segment| {
                let (raw_name, raw_value) = match segment.split_once('=') {
                    Some((name, value)) => (name, Some(Cow::Borrowed(value))),
                    None => (segment, None),
                };
                Param {
                    name: decode(raw_name),
                    raw_name: Cow::Borrowed(raw_name),
                    raw_value,
                }
            })
            .collect();
        let has = |params: &[Param<'_>], name: &str| params.iter().any(|param| param.name == name);

        for name in &self.remove {
            params.retain(|param| param.name != **name);
        }
        for (old, new) in &self.rename {
            if old == new || !has(&params, old) {
                continue;
            }
            // Kong overwrites a parameter already under the new name.
            params.retain(|param| param.name != **new);
            for param in params.iter_mut().filter(|param| param.name == **old) {
                param.name = Cow::Owned(new.to_string());
                param.raw_name = encoded(new);
            }
        }
        for (name, value) in &self.replace {
            let mut seen = false;
            params.retain_mut(|param| {
                if param.name != **name {
                    return true;
                }
                if seen {
                    return false;
                }
                seen = true;
                param.raw_value = Some(encoded(value));
                true
            });
        }
        for (name, value) in &self.add {
            if !has(&params, name) {
                params.push(Param {
                    name: Cow::Owned(name.to_string()),
                    raw_name: encoded(name),
                    raw_value: Some(encoded(value)),
                });
            }
        }
        for (name, value) in &self.append {
            params.push(Param {
                name: Cow::Owned(name.to_string()),
                raw_name: encoded(name),
                raw_value: Some(encoded(value)),
            });
        }

        let mut out = String::with_capacity(query.len());
        for param in &params {
            if !out.is_empty() {
                out.push('&');
            }
            out.push_str(&param.raw_name);
            if let Some(value) = &param.raw_value {
                out.push('=');
                out.push_str(value);
            }
        }
        out
    }
}

/// The URI with its query replaced, or `None` if the result is not a valid URI.
fn with_query(uri: &Uri, query: &str) -> Option<Uri> {
    let mut path_and_query = String::with_capacity(uri.path().len() + query.len() + 1);
    path_and_query.push_str(uri.path());
    if !query.is_empty() {
        path_and_query.push('?');
        path_and_query.push_str(query);
    }
    let mut parts = uri.clone().into_parts();
    parts.path_and_query = Some(PathAndQuery::try_from(path_and_query).ok()?);
    Uri::from_parts(parts).ok()
}

pub async fn access(
    matched: Read<'_, MatchedRoute>,
    mut head: Mut<'_, RequestHead>,
) -> sec::Result<()> {
    let Some(config) = matched.plugins().request_transformer() else {
        return Ok(());
    };
    let head = &mut *head;
    if let Some(path) = &config.path {
        head.rewrite.path = Some(path.clone());
    }
    if let Some(method) = &config.method {
        head.parts.method = method.clone();
    }
    if let Some(host) = config.headers.apply(&mut head.parts.headers) {
        head.rewrite.host = Some(host);
    }
    if let Some(query) = &config.query {
        let edited = query.apply(head.parts.uri.query().unwrap_or(""));
        match with_query(&head.parts.uri, &edited) {
            Some(uri) => head.parts.uri = uri,
            None => {
                log::warn!(event = "plugin.request_transformer_query"; "the transformed query string is not a valid URI; forwarding the original")
            }
        }
    }
    Ok(())
}
