//! Adapted from Kong 3.9.5 `spec/03-plugins/17-ip-restriction/02-access_spec.lua`.
//! Kong's `X-Forwarded-For` cases need trusted proxies, which Vanguard does not support.

use super::{PluginRow, gateway, get};
use crate::{pipeline::exchange::Client, routing::Listener};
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
