//! Header rules every forwarded message follows, whatever plugins are enabled.

use crate::{pipeline::exchange::RequestId, routing::Listener};
use hyper::{
    HeaderMap, Version,
    header::{
        CONNECTION, COOKIE, HeaderName, HeaderValue, InvalidHeaderValue, PROXY_AUTHENTICATE,
        PROXY_AUTHORIZATION, TE, TRAILER, TRANSFER_ENCODING, UPGRADE,
    },
};
use std::{io::Write, net::IpAddr};

/// Every header named with this prefix is Vanguard's to set: a client's are removed at
/// ingress and an approval may not set or remove one.
pub const GATEWAY_HEADER_PREFIX: &str = "vanguard-";
/// The client IP as Vanguard resolved it (`crate::client_ip`).
pub const CLIENT_IP: HeaderName = HeaderName::from_static("vanguard-client-ip");
/// Vanguard's request ID, logged as `request_id`.
pub const REQUEST_ID: HeaderName = HeaderName::from_static("vanguard-request-id");
/// The name of the route that matched.
pub const ROUTE: HeaderName = HeaderName::from_static("vanguard-route");
/// The listener the client used: `proxy` or `proxy_tls`.
pub const LISTENER: HeaderName = HeaderName::from_static("vanguard-listener");

const INTERNAL_HEADER: &[u8] = b"x-internal";

/// Strips reserved `vanguard-*`, `x-internal`, and `x-internal-*` fields before routing.
pub fn remove_gateway_and_internal_headers(headers: &mut HeaderMap) {
    headers.retain(|name, value| {
        !name.as_str().starts_with(GATEWAY_HEADER_PREFIX) && retain_public_header(name, value)
    });
}

/// Strips `x-internal` and `x-internal-*` from client request trailers and outgoing responses.
pub fn remove_internal_headers(headers: &mut HeaderMap) {
    headers.retain(retain_public_header);
}

fn is_internal_header(name: &[u8]) -> bool {
    name.split_at_checked(INTERNAL_HEADER.len())
        .is_some_and(|(prefix, suffix)| {
            prefix.eq_ignore_ascii_case(INTERNAL_HEADER)
                && (suffix.is_empty() || suffix.starts_with(b"-"))
        })
}

fn retain_public_header(name: &HeaderName, value: &mut HeaderValue) -> bool {
    if name != TRAILER {
        return !is_internal_header(name.as_str().as_bytes());
    }

    // `Trailer` advertises field names in a comma-separated list. Its values keep their
    // original casing, even though HeaderMap normalizes field names to lowercase.
    let names = || {
        value
            .as_bytes()
            .split(|&byte| byte == b',')
            .map(<[u8]>::trim_ascii)
    };
    if !names().any(is_internal_header) {
        return true;
    }

    let mut public = Vec::with_capacity(value.len());
    for name in names().filter(|name| !name.is_empty() && !is_internal_header(name)) {
        if !public.is_empty() {
            public.extend_from_slice(b", ");
        }
        public.extend_from_slice(name);
    }
    if public.is_empty() {
        return false;
    }
    let mut filtered = HeaderValue::try_from(public).expect("joining valid field value bytes");
    filtered.set_sensitive(value.is_sensitive());
    *value = filtered;
    true
}

/// What Vanguard tells a replica about each forwarded request.
#[derive(Clone, Copy, Debug)]
pub struct GatewayFacts<'a> {
    pub client_ip: IpAddr,
    pub request_id: RequestId,
    pub route: &'a str,
    pub listener: Listener,
}

/// Sets Vanguard's headers on a forwarded request, replacing any value a plugin set. The
/// last change to the head: nothing can override the gateway's result.
pub fn set_gateway_headers(
    headers: &mut HeaderMap,
    facts: GatewayFacts<'_>,
) -> Result<(), InvalidHeaderValue> {
    // An IPv6 address is at most 45 characters and a request ID 32.
    let mut buffer = [0u8; 48];
    let formatted = |buffer: &mut [u8; 48], value: &dyn std::fmt::Display| {
        let mut cursor = std::io::Cursor::new(&mut buffer[..]);
        write!(cursor, "{value}").expect("48 bytes hold the value");
        let written = usize::try_from(cursor.position()).expect("at most 48");
        HeaderValue::from_bytes(&buffer[..written])
    };
    headers.insert(CLIENT_IP, formatted(&mut buffer, &facts.client_ip)?);
    headers.insert(REQUEST_ID, formatted(&mut buffer, &facts.request_id)?);
    headers.insert(ROUTE, HeaderValue::from_str(facts.route)?);
    headers.insert(LISTENER, HeaderValue::from_static(facts.listener.as_str()));
    Ok(())
}

/// Headers that describe one connection, not the message (RFC 9110 §7.6.1). Hyper writes
/// its own framing, and proxy credentials are meant for this hop.
const HOP_BY_HOP: [HeaderName; 7] = [
    CONNECTION,
    HeaderName::from_static("keep-alive"),
    HeaderName::from_static("proxy-connection"),
    PROXY_AUTHENTICATE,
    PROXY_AUTHORIZATION,
    TRANSFER_ENCODING,
    UPGRADE,
];

/// Removes every header the sender lists in `Connection` (RFC 9110 §7.6.1), in any case
/// and list form, except the fixed [`HOP_BY_HOP`] names: [`remove_hop_by_hop`] removes
/// those, and `Upgrade` must survive until the WebSocket check. Leaves `Connection`.
///
/// Requests run it at ingress, before any phase, so a client can never remove a header a
/// plugin or middleware sets later.
pub fn remove_connection_options(headers: &mut HeaderMap) {
    if !headers.contains_key(CONNECTION) {
        return;
    }
    let listed: Vec<HeaderName> = headers
        .get_all(CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|token| HeaderName::from_bytes(token.trim().as_bytes()).ok())
        .filter(|name| !HOP_BY_HOP.contains(name))
        .collect();
    for name in listed {
        headers.remove(name);
    }
}

/// Removes the fixed connection-specific headers before a message crosses Vanguard. `TE`
/// survives only as `trailers`, the one value HTTP/2 permits and gRPC requires. Never reads
/// the names listed in `Connection`; [`remove_connection_options`] removes those.
pub fn remove_hop_by_hop(headers: &mut HeaderMap) {
    for name in HOP_BY_HOP {
        headers.remove(name);
    }
    let trailers_only = headers
        .get_all(TE)
        .iter()
        .all(|value| value.as_bytes().eq_ignore_ascii_case(b"trailers"));
    if !trailers_only {
        headers.remove(TE);
    }
}

/// Whether an HTTP/1.1 message asks to switch to WebSockets. Like Kong, Vanguard passes
/// on only the `websocket` upgrade; any other `Upgrade` is dropped with the hop-by-hop
/// headers.
pub fn is_websocket_upgrade(version: Version, headers: &HeaderMap) -> bool {
    version == Version::HTTP_11
        && headers
            .get(UPGRADE)
            .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"websocket"))
}

/// Asks the next hop to switch to WebSockets, after `remove_hop_by_hop` removed the
/// previous hop's fields.
pub fn set_websocket_upgrade(headers: &mut HeaderMap) {
    headers.insert(CONNECTION, HeaderValue::from_static("upgrade"));
    headers.insert(UPGRADE, HeaderValue::from_static("websocket"));
}

/// Joins `cookie` fields an HTTP/2 client sent separately into the one field an HTTP/1.1
/// message carries, with "; " between them (RFC 9113 §8.2.3).
pub fn join_cookies(headers: &mut HeaderMap) {
    let mut values = headers.get_all(COOKIE).iter();
    if values.next().is_none() || values.next().is_none() {
        return;
    }
    let mut joined = Vec::new();
    for value in headers.get_all(COOKIE) {
        if !joined.is_empty() {
            joined.extend_from_slice(b"; ");
        }
        joined.extend_from_slice(value.as_bytes());
    }
    // Joining valid field values with "; " keeps the value valid.
    if let Ok(joined) = HeaderValue::from_bytes(&joined) {
        headers.insert(COOKIE, joined);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyper::header::HeaderValue;

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in pairs {
            map.append(
                hyper::header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
        }
        map
    }

    fn names(map: &HeaderMap) -> Vec<&str> {
        let mut names: Vec<_> = map.keys().map(|name| name.as_str()).collect();
        names.sort_unstable();
        names
    }

    #[test]
    fn removes_fixed_hop_by_hop_headers() {
        let mut map = headers(&[
            ("connection", "keep-alive"),
            ("keep-alive", "timeout=5"),
            ("proxy-connection", "keep-alive"),
            ("proxy-authenticate", "Basic"),
            ("proxy-authorization", "Basic abc"),
            ("upgrade", "websocket"),
            ("transfer-encoding", "chunked"),
            ("authorization", "Bearer end-to-end"),
            ("trailer", "grpc-status"),
            ("content-type", "application/grpc"),
        ]);
        remove_hop_by_hop(&mut map);
        assert_eq!(names(&map), ["authorization", "content-type", "trailer"]);
    }

    #[test]
    fn removes_headers_named_by_connection_in_any_case_and_list_form() {
        let mut map = headers(&[
            ("connection", "X-Hop, close"),
            ("connection", " x-other "),
            ("x-hop", "1"),
            ("x-other", "2"),
            ("x-end-to-end", "3"),
        ]);
        remove_connection_options(&mut map);
        // `Connection` itself stays for `remove_hop_by_hop`.
        assert_eq!(names(&map), ["connection", "x-end-to-end"]);
        remove_hop_by_hop(&mut map);
        assert_eq!(names(&map), ["x-end-to-end"]);
    }

    #[test]
    fn connection_options_keep_the_fixed_names_they_list() {
        let mut map = headers(&[
            ("connection", "keep-alive, Upgrade, te, x-foo"),
            ("keep-alive", "timeout=5"),
            ("upgrade", "websocket"),
            ("te", "trailers"),
            ("x-foo", "1"),
        ]);
        remove_connection_options(&mut map);
        // `TE` is not in the fixed set, so a listed `TE` goes now, as `Balance` removed it.
        assert_eq!(names(&map), ["connection", "keep-alive", "upgrade"]);
        let mut none = headers(&[("x-foo", "1")]);
        remove_connection_options(&mut none);
        assert_eq!(names(&none), ["x-foo"]);
    }

    #[test]
    fn the_fixed_pass_keeps_a_header_named_in_connection() {
        let mut map = headers(&[
            ("connection", "x-user-id"),
            ("x-user-id", "u-42"),
            ("keep-alive", "timeout=5"),
        ]);
        remove_hop_by_hop(&mut map);
        assert_eq!(names(&map), ["x-user-id"]);
    }

    #[test]
    fn keeps_te_only_as_trailers() {
        let mut map = headers(&[("te", "trailers")]);
        remove_hop_by_hop(&mut map);
        assert_eq!(map["te"], "trailers");

        for value in ["gzip", "trailers, deflate"] {
            let mut map = headers(&[("te", value)]);
            remove_hop_by_hop(&mut map);
            assert!(map.get("te").is_none(), "kept te: {value}");
        }
    }

    #[test]
    fn leaves_ordinary_headers_untouched() {
        let mut map = headers(&[
            ("x-request-id", "a"),
            ("x-request-id", "b"),
            ("cookie", "c=1"),
        ]);
        let before = map.clone();
        remove_hop_by_hop(&mut map);
        assert_eq!(map, before);
    }

    #[test]
    fn cookie_fields_join_for_http1() {
        let mut split = headers(&[("cookie", "a=1"), ("cookie", "b=2"), ("cookie", "c=3")]);
        join_cookies(&mut split);
        let values: Vec<_> = split.get_all(COOKIE).iter().collect();
        assert_eq!(values, ["a=1; b=2; c=3"]);

        let mut single = headers(&[("cookie", "a=1; b=2")]);
        join_cookies(&mut single);
        assert_eq!(
            single.get_all(COOKIE).iter().collect::<Vec<_>>(),
            ["a=1; b=2"]
        );
    }
}

#[cfg(test)]
mod gateway_header_tests {
    use super::*;

    fn map(names: &[&str]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for name in names {
            let name = HeaderName::from_bytes(name.as_bytes()).unwrap();
            // Two values each, so a removal must take every value of a name.
            headers.append(name.clone(), HeaderValue::from_static("v"));
            headers.append(name, HeaderValue::from_static("w"));
        }
        headers
    }

    fn left(headers: &HeaderMap) -> Vec<&str> {
        let mut left: Vec<_> = headers.keys().map(HeaderName::as_str).collect();
        left.sort_unstable();
        left
    }

    #[test]
    fn ingress_removes_every_vanguard_and_internal_header_in_any_letter_case() {
        let mut headers = map(&[
            "Vanguard-Client-Ip",
            "vanguard-route",
            "VANGUARD-anything",
            "x-vanguard-kept",
            "X-Internal-User",
            "X-INTERNAL-Foo",
            "x-internal",
            "x-internalised",
            "x-intern",
            "internal-x",
            "authorization",
        ]);
        remove_gateway_and_internal_headers(&mut headers);
        assert_eq!(
            left(&headers),
            [
                "authorization",
                "internal-x",
                "x-intern",
                "x-internalised",
                "x-vanguard-kept",
            ]
        );
        assert_eq!(headers.get_all("authorization").iter().count(), 2);
    }

    #[test]
    fn a_response_loses_only_its_internal_headers() {
        let mut headers = map(&[
            "X-Internal-Debug",
            "x-internal-user",
            "x-internal",
            "set-cookie",
            "vanguard-route",
            "x-intern",
            "x-internalised",
            "content-type",
        ]);
        remove_internal_headers(&mut headers);
        assert_eq!(
            left(&headers),
            [
                "content-type",
                "set-cookie",
                "vanguard-route",
                "x-intern",
                "x-internalised",
            ]
        );
        let cookies: Vec<_> = headers.get_all("set-cookie").iter().collect();
        assert_eq!(cookies, ["v", "w"]);

        // Nothing to remove leaves the map as it was.
        let mut plain = map(&["content-type", "x-request-id", "set-cookie"]);
        let before = plain.clone();
        remove_internal_headers(&mut plain);
        assert_eq!(plain, before);
        let mut empty = HeaderMap::new();
        remove_internal_headers(&mut empty);
        assert!(empty.is_empty());
    }

    #[test]
    fn the_facts_replace_any_earlier_value() {
        let mut headers = HeaderMap::new();
        headers.append(ROUTE, HeaderValue::from_static("forged"));
        headers.append(ROUTE, HeaderValue::from_static("twice"));
        let facts = GatewayFacts {
            client_ip: "2001:db8::7".parse().unwrap(),
            request_id: RequestId::new(0x7f3a_9c0e_5b2d_4f81, 0x2a),
            route: "orders-read",
            listener: Listener::ProxyTls,
        };
        set_gateway_headers(&mut headers, facts).unwrap();
        fn values(headers: &HeaderMap, name: HeaderName) -> Vec<String> {
            headers
                .get_all(name)
                .iter()
                .map(|value| value.to_str().unwrap().to_owned())
                .collect()
        }
        assert_eq!(values(&headers, CLIENT_IP), ["2001:db8::7"]);
        assert_eq!(
            values(&headers, REQUEST_ID),
            ["7f3a9c0e5b2d4f81000000000000002a"]
        );
        assert_eq!(values(&headers, ROUTE), ["orders-read"]);
        assert_eq!(values(&headers, LISTENER), ["proxy_tls"]);
        // The longest IPv6 text form fits the buffer.
        let longest = GatewayFacts {
            client_ip: "1111:2222:3333:4444:5555:6666:7777:8888".parse().unwrap(),
            ..facts
        };
        set_gateway_headers(&mut headers, longest).unwrap();
        assert_eq!(
            values(&headers, CLIENT_IP),
            ["1111:2222:3333:4444:5555:6666:7777:8888"]
        );
    }
}
