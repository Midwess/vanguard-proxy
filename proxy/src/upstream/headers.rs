//! Header rules every forwarded message follows, whatever plugins are enabled.

use hyper::{
    HeaderMap, Version,
    header::{
        CONNECTION, COOKIE, HeaderName, HeaderValue, PROXY_AUTHENTICATE, PROXY_AUTHORIZATION, TE,
        TRANSFER_ENCODING, UPGRADE,
    },
};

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
