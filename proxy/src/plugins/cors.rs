//! `cors`: answers browser preflight requests and adds CORS headers to responses.
//!
//! Kong reference: 3.9.5 `kong/plugins/cors/handler.lua` (priority 2000). `access` answers
//! preflights locally (or lets them through with `preflight_continue`); `response` adds
//! origin, credentials, and exposed-header headers to every other response of the route,
//! including other plugins' local answers. Differences are listed in
//! `vanguard_plugins::cors`.

use crate::pipeline::exchange::{
    LocalResponse, MatchedRoute, PluginState, RequestHead, ResponseHead,
};
use hyper::{
    HeaderMap, Method, StatusCode,
    header::{
        ACCESS_CONTROL_ALLOW_CREDENTIALS, ACCESS_CONTROL_ALLOW_HEADERS,
        ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN, ACCESS_CONTROL_EXPOSE_HEADERS,
        ACCESS_CONTROL_MAX_AGE, ACCESS_CONTROL_REQUEST_HEADERS, ACCESS_CONTROL_REQUEST_METHOD,
        HeaderName, HeaderValue, ORIGIN, VARY,
    },
};
use regex::Regex;
use sec::{Flow, Mut, Read};
use std::io;
use vanguard_plugins::cors::{Config, METHODS, OriginPattern};

const ALLOW_PRIVATE_NETWORK: HeaderName =
    HeaderName::from_static("access-control-allow-private-network");
const REQUEST_PRIVATE_NETWORK: HeaderName =
    HeaderName::from_static("access-control-request-private-network");

pub struct Compiled {
    origins: Origins,
    allow_headers: Option<HeaderValue>,
    exposed_headers: Option<HeaderValue>,
    allow_methods: HeaderValue,
    max_age: Option<HeaderValue>,
    credentials: bool,
    private_network: bool,
    preflight_continue: bool,
}

enum Origins {
    /// No origins, or `*` alone: `Access-Control-Allow-Origin: *`.
    Any,
    /// One literal origin, sent whatever the request's `Origin` is.
    Fixed(HeaderValue),
    /// Matched against the request's `Origin`; `any` when one entry is `*`.
    Rules { any: bool, rules: Box<[Rule]> },
}

enum Rule {
    Domain(String),
    Pattern { regex: Regex, by_host: bool },
}

impl Compiled {
    pub fn new(config: &Config) -> io::Result<Self> {
        fn invalid<E>(_: E) -> io::Error {
            io::Error::new(io::ErrorKind::InvalidData, "invalid cors configuration")
        }
        let patterns: Vec<_> = config.origin_patterns().collect();
        let origins = match patterns.as_slice() {
            [] | [OriginPattern::Any] => Origins::Any,
            [OriginPattern::Literal(origin)] => {
                Origins::Fixed(HeaderValue::from_str(origin).map_err(invalid)?)
            }
            patterns => {
                let mut any = false;
                let mut rules = Vec::new();
                for (pattern, raw) in patterns.iter().zip(config.origins.iter().flatten()) {
                    match pattern {
                        OriginPattern::Any => any = true,
                        OriginPattern::Literal(origin) => {
                            rules.push(Rule::Domain(normalize(origin).0))
                        }
                        OriginPattern::Regex(regex) => rules.push(Rule::Pattern {
                            regex: Regex::new(regex).map_err(invalid)?,
                            by_host: !raw.contains(':'),
                        }),
                    }
                }
                Origins::Rules {
                    any,
                    rules: rules.into_boxed_slice(),
                }
            }
        };
        let join = |list: &Option<Vec<String>>| {
            list.as_ref()
                .filter(|list| !list.is_empty())
                .map(|list| HeaderValue::from_str(&list.join(",")).map_err(invalid))
                .transpose()
        };
        let methods = config
            .methods
            .clone()
            .unwrap_or_else(|| METHODS.iter().map(|m| (*m).to_owned()).collect());
        Ok(Self {
            origins,
            allow_headers: join(&config.headers)?,
            exposed_headers: join(&config.exposed_headers)?,
            allow_methods: HeaderValue::from_str(&methods.join(",")).map_err(invalid)?,
            max_age: config
                .max_age
                .as_ref()
                .map(|age| HeaderValue::from_str(&age.to_string()).map_err(invalid))
                .transpose()?,
            credentials: config.credentials,
            private_network: config.private_network,
            preflight_continue: config.preflight_continue,
        })
    }

    /// Sets `Access-Control-Allow-Origin` (and `Vary`) and reports whether all origins are
    /// allowed. `append_vary` keeps an upstream's `Vary` values, as Kong's header filter does.
    fn allow_origin(
        &self,
        origin: Option<&HeaderValue>,
        headers: &mut HeaderMap,
        append_vary: bool,
    ) -> bool {
        let any = HeaderValue::from_static("*");
        match &self.origins {
            Origins::Any => {
                headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, any);
                true
            }
            Origins::Fixed(origin) => {
                vary(headers, append_vary);
                headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, origin.clone());
                false
            }
            Origins::Rules { any: star, rules } => {
                vary(headers, append_vary);
                if let Some(origin) = origin.and_then(|origin| origin.to_str().ok()) {
                    if *star {
                        headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, any);
                        return true;
                    }
                    let (domain, host) = normalize(origin);
                    let matched = rules.iter().any(|rule| match rule {
                        Rule::Domain(allowed) => *allowed == domain,
                        Rule::Pattern { regex, by_host } => {
                            regex.is_match(if *by_host { &host } else { &domain })
                        }
                    });
                    if let (true, Ok(allowed)) = (matched, HeaderValue::from_str(&domain)) {
                        headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, allowed);
                        return false;
                    }
                }
                // No match: an upstream's own header must not leak through.
                headers.remove(ACCESS_CONTROL_ALLOW_ORIGIN);
                false
            }
        }
    }

    fn allow_credentials(
        &self,
        allow_all: bool,
        origin: Option<&HeaderValue>,
        headers: &mut HeaderMap,
        append_vary: bool,
    ) {
        if !self.credentials {
            return;
        }
        let allow = HeaderValue::from_static("true");
        if !allow_all {
            headers.insert(ACCESS_CONTROL_ALLOW_CREDENTIALS, allow);
            return;
        }
        // `*` cannot be combined with credentials, so name the requesting origin instead.
        if let Some(origin) = origin {
            vary(headers, append_vary);
            headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, origin.clone());
            headers.insert(ACCESS_CONTROL_ALLOW_CREDENTIALS, allow);
        }
    }
}

fn vary(headers: &mut HeaderMap, append: bool) {
    let origin = HeaderValue::from_static("Origin");
    if append {
        headers.append(VARY, origin);
    } else {
        headers.insert(VARY, origin);
    }
}

/// Kong's origin normalization: `scheme://host[:port]` without default ports, and the host.
/// An origin without a scheme is compared as written.
fn normalize(origin: &str) -> (String, String) {
    let Some((scheme, rest)) = origin.split_once("://") else {
        return (origin.to_owned(), origin.to_owned());
    };
    let authority = rest.split('/').next().unwrap_or(rest);
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) if !host.ends_with(']') || authority.starts_with('[') => {
            (host, Some(port))
        }
        _ => (authority, None),
    };
    let port = port.filter(|port| !matches!((scheme, *port), ("http", "80") | ("https", "443")));
    let domain = match port {
        Some(port) => format!("{scheme}://{host}:{port}"),
        None => format!("{scheme}://{host}"),
    };
    (domain, host.to_owned())
}

pub async fn access(
    matched: Read<'_, MatchedRoute>,
    head: Read<'_, RequestHead>,
    mut state: Mut<'_, PluginState>,
    mut local: Mut<'_, LocalResponse>,
) -> sec::Result<Flow> {
    let Some(config) = matched.plugins().cors() else {
        return Ok(Flow::Continue);
    };
    let request = head.headers();
    // The request head moves upstream; `response` reads the origin from here.
    state.cors_origin = request.get(ORIGIN).cloned();
    let preflight = head.method() == Method::OPTIONS
        && request.contains_key(ORIGIN)
        && request.contains_key(ACCESS_CONTROL_REQUEST_METHOD);
    if !preflight {
        return Ok(Flow::Continue);
    }
    // Either the upstream answers the preflight or this handler does; no response headers.
    state.cors_preflight = true;
    if config.preflight_continue {
        return Ok(Flow::Continue);
    }

    let origin = request.get(ORIGIN);
    let mut headers = HeaderMap::new();
    let allow_all = config.allow_origin(origin, &mut headers, false);
    config.allow_credentials(allow_all, origin, &mut headers, false);
    match (
        &config.allow_headers,
        request.get(ACCESS_CONTROL_REQUEST_HEADERS),
    ) {
        (Some(allowed), _) | (None, Some(allowed)) => {
            headers.insert(ACCESS_CONTROL_ALLOW_HEADERS, allowed.clone());
        }
        (None, None) => {}
    }
    headers.insert(ACCESS_CONTROL_ALLOW_METHODS, config.allow_methods.clone());
    if let Some(age) = &config.max_age {
        headers.insert(ACCESS_CONTROL_MAX_AGE, age.clone());
    }
    if config.private_network
        && request
            .get(REQUEST_PRIVATE_NETWORK)
            .is_some_and(|value| value == "true")
    {
        headers.insert(ALLOW_PRIVATE_NETWORK, HeaderValue::from_static("true"));
    }
    local.empty(StatusCode::OK, headers);
    Ok(Flow::Stop)
}

pub async fn response(
    matched: Read<'_, MatchedRoute>,
    state: Read<'_, PluginState>,
    mut response: Mut<'_, ResponseHead>,
) -> sec::Result<()> {
    let Some(config) = matched.plugins().cors() else {
        return Ok(());
    };
    if state.cors_preflight {
        return Ok(());
    }
    let origin = state.cors_origin.as_ref();
    let allow_all = config.allow_origin(origin, &mut response.headers, true);
    config.allow_credentials(allow_all, origin, &mut response.headers, true);
    if let Some(exposed) = &config.exposed_headers {
        response
            .headers
            .insert(ACCESS_CONTROL_EXPOSE_HEADERS, exposed.clone());
    }
    Ok(())
}
