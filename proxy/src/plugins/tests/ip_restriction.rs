//! Adapted from Kong 3.9.5 `spec/03-plugins/17-ip-restriction/02-access_spec.lua`.
//! The plugin decides on the client IP: the peer, or, when the peer is a trusted proxy,
//! the address `X-Forwarded-For` names. Kong's `X-Forwarded-For` cases trust everyone
//! (`trusted_ips = 0.0.0.0/0, ::/0` with `real_ip_header = X-Forwarded-For` and
//! `real_ip_recursive = on`), which `VANGUARD_TRUSTED_IPS=0.0.0.0/0, ::/0` reproduces.

use super::{PluginRow, gateway, gateway_trusting, get};
use crate::{
    pipeline::{exchange::Client, log::take_records},
    routing::Listener,
};
use http_body_util::BodyExt;
use hyper::StatusCode;
use serde_json::{Value, json};

async fn from(config: Value, peer: &str) -> (StatusCode, String) {
    let gateway = gateway(vec![PluginRow {
        route: Some("a"),
        name: "ip-restriction",
        config,
    }]);
    let client = Client {
        peer: peer.parse().unwrap(),
        listener: Listener::Proxy,
    };
    let response = gateway.handle(get("/a").body(()).unwrap(), client).await;
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

#[tokio::test]
async fn denies_listed_addresses_and_ranges() {
    for (config, peer) in [
        (json!({"deny": ["127.0.0.1", "127.0.0.2"]}), "127.0.0.1"),
        (json!({"deny": ["127.0.0.0/24"]}), "127.0.0.7"),
        (json!({"deny": ["::1"]}), "::1"),
        (json!({"deny": ["::/64"]}), "::7"),
        // IPv4-mapped IPv6 peers are matched as IPv4.
        (json!({"deny": ["127.0.0.1"]}), "::ffff:127.0.0.1"),
    ] {
        let (status, body) = from(config.clone(), peer).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{config} from {peer}");
        assert!(
            body.starts_with(r#"{"message":"IP address not allowed: "#),
            "{body}"
        );
    }
}

#[tokio::test]
async fn uses_the_configured_status_and_message() {
    let (status, body) = from(
        json!({"deny": ["127.0.0.1"], "status": 401, "message": "Forbidden"}),
        "127.0.0.1",
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body, r#"{"message":"Forbidden"}"#);
}

#[tokio::test]
async fn allows_addresses_that_are_not_denied() {
    for (config, peer) in [
        (json!({"deny": ["127.0.0.2"]}), "127.0.0.1"),
        (json!({"deny": ["::2"]}), "::1"),
        (json!({"deny": []}), "127.0.0.1"),
    ] {
        assert_eq!(
            from(config.clone(), peer).await.0,
            StatusCode::OK,
            "{config} from {peer}"
        );
    }
}

#[tokio::test]
async fn allow_lists_admit_only_their_addresses() {
    let allow = json!({"allow": ["127.0.0.8", "10.0.0.0/8", "::5"]});
    assert_eq!(
        from(allow.clone(), "127.0.0.1").await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(from(allow.clone(), "127.0.0.8").await.0, StatusCode::OK);
    assert_eq!(from(allow.clone(), "10.9.8.7").await.0, StatusCode::OK);
    assert_eq!(from(allow.clone(), "::5").await.0, StatusCode::OK);
    assert_eq!(from(allow, "::6").await.0, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn deny_takes_precedence_over_allow() {
    let both = json!({"allow": ["127.0.0.0/24"], "deny": ["127.0.0.1"]});
    assert_eq!(
        from(both.clone(), "127.0.0.1").await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(from(both, "127.0.0.2").await.0, StatusCode::OK);
    let ranges = json!({"allow": ["::/64"], "deny": ["::1/128"]});
    assert_eq!(from(ranges, "::1").await.0, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn catch_all_ranges_cover_every_address() {
    assert_eq!(
        from(json!({"deny": ["0.0.0.0/0"]}), "203.0.113.9").await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        from(json!({"deny": ["::/0"]}), "2001:db8::1").await.0,
        StatusCode::FORBIDDEN
    );
}

/// Kong's `trusted_ips` in its `X-Forwarded-For` cases; its proxy client connects from
/// `127.0.0.1`.
const EVERYONE: &str = "0.0.0.0/0, ::/0";

/// The status, the body, and the client IP the completion record names.
async fn forwarded(
    config: Value,
    trusted: &str,
    peer: &str,
    header: Option<&str>,
) -> (StatusCode, String, String) {
    let gateway = gateway_trusting(
        vec![PluginRow {
            route: Some("a"),
            name: "ip-restriction",
            config,
        }],
        trusted,
    );
    let mut request = get("/a");
    if let Some(header) = header {
        request = request.header("x-forwarded-for", header);
    }
    let client = Client {
        peer: peer.parse().unwrap(),
        listener: Listener::Proxy,
    };
    take_records();
    let response = gateway.handle(request.body(()).unwrap(), client).await;
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let record = take_records().pop().expect("a completion record");
    (
        status,
        String::from_utf8(body.to_vec()).unwrap(),
        record["client_ip"].clone(),
    )
}

#[tokio::test]
async fn kong_deny_cases_with_forwarded_addresses() {
    let deny = json!({"deny": ["127.0.0.4"]});
    for (header, status, client_ip) in [
        // "allows without any X-Forwarded-For and allowed IP"
        (None, StatusCode::OK, "127.0.0.1"),
        // "allows with allowed X-Forwarded-For header"
        (Some("127.0.0.3"), StatusCode::OK, "127.0.0.3"),
        // "blocks with not allowed X-Forwarded-For header"
        (Some("127.0.0.4"), StatusCode::FORBIDDEN, "127.0.0.4"),
    ] {
        let reply = forwarded(deny.clone(), EVERYONE, "127.0.0.1", header).await;
        assert_eq!(
            (reply.0, reply.2.as_str()),
            (status, client_ip),
            "{header:?}"
        );
    }
}

#[tokio::test]
async fn kong_allow_cases_with_forwarded_addresses() {
    let allow = json!({"allow": ["127.0.0.4"]});
    for (header, status, client_ip) in [
        // "blocks without any X-Forwarded-For and not allowed IP"
        (None, StatusCode::FORBIDDEN, "127.0.0.1"),
        // "block with not allowed X-Forwarded-For header"
        (Some("127.0.0.3"), StatusCode::FORBIDDEN, "127.0.0.3"),
        // "allows with allowed X-Forwarded-For header"
        (Some("127.0.0.4"), StatusCode::OK, "127.0.0.4"),
        // "allows with allowed complex X-Forwarded-For header": every address is trusted,
        // so the leftmost one is the client.
        (Some("127.0.0.4, 127.0.0.3"), StatusCode::OK, "127.0.0.4"),
    ] {
        let reply = forwarded(allow.clone(), EVERYONE, "127.0.0.1", header).await;
        assert_eq!(
            (reply.0, reply.2.as_str()),
            (status, client_ip),
            "{header:?}"
        );
    }
}

#[tokio::test]
async fn kong_ipv6_cases_with_forwarded_addresses() {
    let deny = json!({"deny": ["::4"]});
    let allow = json!({"allow": ["::4"]});
    for (config, header, status, client_ip) in [
        (&deny, "::3", StatusCode::OK, "::3"),
        (&deny, "::4", StatusCode::FORBIDDEN, "::4"),
        (&deny, "::4, ::3", StatusCode::FORBIDDEN, "::4"),
        (&deny, "::3, ::4", StatusCode::OK, "::3"),
        (&allow, "::3", StatusCode::FORBIDDEN, "::3"),
        (&allow, "::4", StatusCode::OK, "::4"),
        (&allow, "::4, ::3", StatusCode::OK, "::4"),
        (&allow, "::3, ::4", StatusCode::FORBIDDEN, "::3"),
    ] {
        let reply = forwarded(config.clone(), EVERYONE, "::1", Some(header)).await;
        assert_eq!(
            (reply.0, reply.2.as_str()),
            (status, client_ip),
            "{config} with {header}"
        );
    }
}

#[tokio::test]
async fn the_denial_message_names_the_client_ip() {
    let (status, body, _) = forwarded(
        json!({"deny": ["127.0.0.4"]}),
        EVERYONE,
        "127.0.0.1",
        Some("127.0.0.4"),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body, r#"{"message":"IP address not allowed: 127.0.0.4"}"#);
}

#[tokio::test]
async fn a_spoofed_left_element_does_not_change_the_decision() {
    // Balancer 10.0.0.5 appended the client 203.0.113.7 to a value the client chose.
    let header = Some("198.51.100.9, 203.0.113.7");
    for (config, status) in [
        (json!({"allow": ["203.0.113.0/24"]}), StatusCode::OK),
        (json!({"deny": ["198.51.100.9"]}), StatusCode::OK),
        (json!({"allow": ["198.51.100.9"]}), StatusCode::FORBIDDEN),
    ] {
        let (got, body, client_ip) =
            forwarded(config.clone(), "10.0.0.0/8", "10.0.0.5", header).await;
        assert_eq!(got, status, "{config}: {body}");
        assert_eq!(client_ip, "203.0.113.7", "{config}");
    }
    let (_, body, _) = forwarded(
        json!({"allow": ["198.51.100.9"]}),
        "10.0.0.0/8",
        "10.0.0.5",
        header,
    )
    .await;
    assert_eq!(body, r#"{"message":"IP address not allowed: 203.0.113.7"}"#);
}

#[tokio::test]
async fn an_untrusted_peer_is_the_client_whatever_it_forwards() {
    let allow = json!({"allow": ["198.51.100.0/24"]});
    for trusted in ["", "10.0.0.0/8"] {
        let (status, _, client_ip) =
            forwarded(allow.clone(), trusted, "198.51.100.9", Some("203.0.113.7")).await;
        assert_eq!(
            (status, client_ip.as_str()),
            (StatusCode::OK, "198.51.100.9")
        );
    }
}
