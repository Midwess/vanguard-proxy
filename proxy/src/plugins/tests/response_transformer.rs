//! Adapted from Kong 3.9.5 `spec/03-plugins/15-response-transformer/01-header_transformer_spec.lua`
//! and `04-filter_spec.lua`. The stand-in upstream returns the headers named in
//! `x-upstream-headers`.

use super::{PluginRow, gateway, get, send};
use hyper::{HeaderMap, StatusCode};
use serde_json::{Value, json};

async fn transformed(config: Value, upstream_headers: &str) -> HeaderMap {
    let gateway = gateway(vec![PluginRow {
        route: Some("a"),
        name: "response-transformer",
        config,
    }]);
    let request = get("/a")
        .header("x-upstream-headers", upstream_headers)
        .body(())
        .unwrap();
    let reply = send(&gateway, request).await;
    assert_eq!(reply.status, StatusCode::OK);
    reply.headers
}

fn values<'a>(headers: &'a HeaderMap, name: &str) -> Vec<&'a str> {
    headers
        .get_all(name)
        .iter()
        .map(|value| value.to_str().unwrap())
        .collect()
}

#[tokio::test]
async fn removes_every_value_of_named_headers() {
    let headers = transformed(
        json!({"remove": {"headers": ["H1", "h2:ignored-value"]}}),
        "h1=v1;h1=v2;h2=v3;h3=v4",
    )
    .await;
    assert!(values(&headers, "h1").is_empty());
    assert!(values(&headers, "h2").is_empty());
    assert_eq!(values(&headers, "h3"), ["v4"]);
}

#[tokio::test]
async fn renames_present_headers_with_all_their_values() {
    let config = json!({"rename": {"headers": ["h1:h2", "h3:h4", "h5:h6"]}});
    let headers = transformed(config, "h1=v1;h1=v2;h3=v3").await;
    assert!(values(&headers, "h1").is_empty());
    assert_eq!(values(&headers, "h2"), ["v1", "v2"]);
    assert_eq!(values(&headers, "h4"), ["v3"]);
    assert!(
        values(&headers, "h6").is_empty(),
        "an absent header is not added"
    );
}

#[tokio::test]
async fn replaces_only_present_headers() {
    let config = json!({"replace": {"headers": ["h1:replaced", "h2:never"]}});
    let headers = transformed(config, "h1=v1;h1=v2").await;
    assert_eq!(values(&headers, "h1"), ["replaced"]);
    assert!(values(&headers, "h2").is_empty());
}

#[tokio::test]
async fn adds_only_missing_headers() {
    let config = json!({"add": {"headers": ["h1:added", "h2:added"]}});
    let headers = transformed(config, "h1=v1").await;
    assert_eq!(values(&headers, "h1"), ["v1"]);
    assert_eq!(values(&headers, "h2"), ["added"]);
}

#[tokio::test]
async fn appends_to_present_and_missing_headers() {
    let config = json!({"append": {"headers": ["h1:v2", "h2:v1"]}});
    let headers = transformed(config, "h1=v1").await;
    assert_eq!(values(&headers, "h1"), ["v1", "v2"]);
    assert_eq!(values(&headers, "h2"), ["v1"]);
}

#[tokio::test]
async fn performs_remove_replace_add_and_append_together() {
    let config = json!({
        "remove": {"headers": ["h1:v1"]},
        "replace": {"headers": ["h2:v3"]},
        "add": {"headers": ["h3:v3"]},
        "append": {"headers": ["h3:v4"]}
    });
    let headers = transformed(config, "h1=v1;h2=v2").await;
    assert!(values(&headers, "h1").is_empty());
    assert_eq!(values(&headers, "h2"), ["v3"]);
    assert_eq!(values(&headers, "h3"), ["v3", "v4"]);
}

#[tokio::test]
async fn tests_presence_against_the_headers_as_they_arrived() {
    // Kong checks `add` against the original headers, so removing first does not let
    // `add` put the header back.
    let config = json!({"remove": {"headers": ["h1"]}, "add": {"headers": ["h1:added"]}});
    let headers = transformed(config, "h1=v1").await;
    assert!(values(&headers, "h1").is_empty());
}

#[tokio::test]
async fn transforms_responses_another_plugin_answered() {
    let gateway = gateway(vec![
        PluginRow {
            route: Some("a"),
            name: "ip-restriction",
            config: json!({"deny": ["0.0.0.0/0", "::/0"]}),
        },
        PluginRow {
            route: Some("a"),
            name: "response-transformer",
            config: json!({"add": {"headers": ["x-transformed:yes"]}}),
        },
    ]);
    let reply = send(&gateway, get("/a").body(()).unwrap()).await;
    assert_eq!(reply.status, StatusCode::FORBIDDEN);
    assert_eq!(values(&reply.headers, "x-transformed"), ["yes"]);
}
