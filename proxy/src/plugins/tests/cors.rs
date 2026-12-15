//! Adapted from Kong 3.9.5 `spec/03-plugins/13-cors/01-access_spec.lua`.

use super::{PluginRow, gateway, get, send};
use hyper::{HeaderMap, Request, StatusCode};
use serde_json::{Value, json};

const DEFAULT_METHODS: &str = "GET,HEAD,PUT,PATCH,POST,DELETE,OPTIONS,TRACE,CONNECT";

fn cors(config: Value) -> std::rc::Rc<crate::pipeline::RequestPipeline> {
    gateway(vec![PluginRow {
        route: Some("a"),
        name: "cors",
        config,
    }])
}

fn preflight(origin: &str) -> hyper::http::request::Builder {
    Request::builder()
        .method("OPTIONS")
        .uri("/a")
        .header("origin", origin)
        .header("access-control-request-method", "GET")
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).map(|value| value.to_str().unwrap())
}

/// Configured origins, and request origins with their expected outcome.
type OriginCase<'a> = (&'a [&'a str], &'a [(&'a str, Value)]);

/// Kong's regex test cases: origin → `true` (echoed), a fixed value, or `false` (rejected).
#[tokio::test]
async fn origin_patterns_match_like_kong() {
    let cases: [OriginCase<'_>; 6] = [
        (
            &["foo.test"],
            &[
                ("http://evil.test", json!("foo.test")),
                ("http://foo.test", json!("foo.test")),
                ("https://bar.test:1234", json!("foo.test")),
            ],
        ),
        (
            &["https://bar.test:1234"],
            &[
                ("http://evil.test", json!("https://bar.test:1234")),
                ("https://bar.test:1234", json!("https://bar.test:1234")),
            ],
        ),
        (
            &["foo\\.test"],
            &[
                ("http://evil.test", json!(false)),
                ("http://foo.test", json!(true)),
                ("http://foo.test.evil.test", json!(false)),
                ("http://something.foo.test", json!(false)),
                ("http://evilfoo.test", json!(false)),
                ("http://foo.test:80", json!("http://foo.test")),
                ("http://foo.test:8000", json!(true)),
                ("https://foo.test:8000", json!(true)),
                ("http://foo.test:90", json!(true)),
                ("http://foobtest", json!(false)),
                ("https://bar.test:1234", json!(false)),
            ],
        ),
        (
            &["(.*[./])?foo\\.test"],
            &[
                ("http://evil.test", json!(false)),
                ("http://foo.test", json!(true)),
                ("http://foo.test.evil.test", json!(false)),
                ("http://something.foo.test", json!(true)),
                ("http://evilfoo.test", json!(false)),
                ("http://foo.test:80", json!("http://foo.test")),
                ("http://foo.test:8000", json!(true)),
                ("http://foobtest", json!(false)),
            ],
        ),
        (
            &["(.*[./])?foo\\.test:8000"],
            &[
                ("http://foo.test", json!(false)),
                ("http://foo.test:80", json!(false)),
                ("http://foo.test:8000", json!(true)),
                ("https://foo.test:8000", json!(true)),
                ("http://foo.test:90", json!(false)),
            ],
        ),
        (
            &["https://(.*[.])?foo\\.test:8000"],
            &[
                ("http://foo.test:8000", json!(false)),
                ("https://foo.test:8000", json!(true)),
                ("https://bar.test:1234", json!(false)),
            ],
        ),
    ];
    for (origins, tests) in cases {
        let gateway = cors(json!({ "origins": origins }));
        for (origin, expected) in tests {
            let reply = send(&gateway, preflight(origin).body(()).unwrap()).await;
            assert_eq!(reply.status, StatusCode::OK);
            let acao = header(&reply.headers, "access-control-allow-origin");
            let wanted = match expected {
                Value::Bool(true) => Some(*origin),
                Value::Bool(false) => None,
                Value::String(fixed) => Some(fixed.as_str()),
                _ => unreachable!(),
            };
            assert_eq!(acao, wanted, "{origins:?} given {origin}");
            if wanted.is_some() {
                assert_eq!(
                    header(&reply.headers, "access-control-allow-methods"),
                    Some(DEFAULT_METHODS)
                );
                assert_eq!(
                    header(&reply.headers, "access-control-allow-credentials"),
                    None
                );
            }
        }
    }
}

#[tokio::test]
async fn preflight_defaults_allow_every_origin() {
    for config in [
        json!({}),
        json!({"origins": []}),
        json!({"origins": ["*"]}),
        json!({"methods": null}),
    ] {
        let gateway = cors(config.clone());
        let response = gateway
            .handle(
                preflight("origin1.test").body(()).unwrap(),
                crate::fixtures::client(),
            )
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let headers = response.headers().clone();
        let body = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        assert!(body.is_empty());
        assert_eq!(
            header(&headers, "access-control-allow-origin"),
            Some("*"),
            "{config}"
        );
        assert_eq!(
            header(&headers, "access-control-allow-methods"),
            Some(DEFAULT_METHODS)
        );
        for absent in [
            "access-control-allow-headers",
            "access-control-expose-headers",
            "access-control-allow-credentials",
            "access-control-max-age",
            "vary",
        ] {
            assert_eq!(header(&headers, absent), None, "{absent} with {config}");
        }
    }
}

#[tokio::test]
async fn credentials_with_every_origin_name_the_requesting_origin() {
    let reply = send(
        &cors(json!({"origins": ["*"], "credentials": true})),
        preflight("http://www.example.test").body(()).unwrap(),
    )
    .await;
    assert_eq!(
        header(&reply.headers, "access-control-allow-origin"),
        Some("http://www.example.test")
    );
    assert_eq!(
        header(&reply.headers, "access-control-allow-credentials"),
        Some("true")
    );
    assert_eq!(header(&reply.headers, "vary"), Some("Origin"));

    let star = send(
        &cors(json!({"origins": ["http://a.test", "*"]})),
        preflight("http://b.test").body(()).unwrap(),
    )
    .await;
    assert_eq!(
        header(&star.headers, "access-control-allow-origin"),
        Some("*")
    );
}

fn configured() -> Value {
    json!({
        "origins": ["example.test"],
        "methods": ["GET"],
        "headers": ["origin", "type", "accepts"],
        "exposed_headers": ["x-auth-token"],
        "max_age": 23,
        "credentials": true
    })
}

#[tokio::test]
async fn preflight_uses_the_configured_options() {
    let reply = send(
        &cors(configured()),
        preflight("http://example.test").body(()).unwrap(),
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(
        header(&reply.headers, "access-control-allow-methods"),
        Some("GET")
    );
    assert_eq!(
        header(&reply.headers, "access-control-allow-origin"),
        Some("example.test")
    );
    assert_eq!(
        header(&reply.headers, "access-control-allow-headers"),
        Some("origin,type,accepts")
    );
    assert_eq!(
        header(&reply.headers, "access-control-expose-headers"),
        None
    );
    assert_eq!(
        header(&reply.headers, "access-control-allow-credentials"),
        Some("true")
    );
    assert_eq!(header(&reply.headers, "access-control-max-age"), Some("23"));
}

#[tokio::test]
async fn preflight_echoes_requested_headers_and_private_network() {
    let gateway = cors(json!({"private_network": true}));
    let reply = send(
        &gateway,
        preflight("origin5.test")
            .header("access-control-request-headers", "origin,accepts")
            .header("access-control-request-private-network", "true")
            .body(())
            .unwrap(),
    )
    .await;
    assert_eq!(
        header(&reply.headers, "access-control-allow-headers"),
        Some("origin,accepts")
    );
    assert_eq!(
        header(&reply.headers, "access-control-allow-private-network"),
        Some("true")
    );
}

#[tokio::test]
async fn preflight_continue_hands_the_preflight_to_the_upstream_untouched() {
    let mut config = configured();
    config["preflight_continue"] = json!(true);
    let reply = send(
        &cors(config),
        preflight("http://example.test").body(()).unwrap(),
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.upstream["access-control-request-method"], "GET");
    assert_eq!(header(&reply.headers, "access-control-allow-origin"), None);
}

#[tokio::test]
async fn ordinary_responses_get_origin_exposed_headers_and_credentials() {
    let reply = send(
        &cors(configured()),
        get("/a").header("origin", "example.test").body(()).unwrap(),
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(
        header(&reply.headers, "access-control-allow-origin"),
        Some("example.test")
    );
    assert_eq!(
        header(&reply.headers, "access-control-expose-headers"),
        Some("x-auth-token")
    );
    assert_eq!(
        header(&reply.headers, "access-control-allow-credentials"),
        Some("true")
    );
    assert_eq!(header(&reply.headers, "vary"), Some("Origin"));
    assert_eq!(header(&reply.headers, "access-control-allow-methods"), None);

    // OPTIONS without Access-Control-Request-Method is not a preflight.
    let options = send(
        &cors(configured()),
        Request::builder()
            .method("OPTIONS")
            .uri("/a")
            .header("origin", "example.test")
            .body(())
            .unwrap(),
    )
    .await;
    assert_eq!(options.upstream["origin"], "example.test");
    assert_eq!(
        header(&options.headers, "access-control-allow-origin"),
        Some("example.test")
    );
}

#[tokio::test]
async fn adds_vary_after_an_upstream_vary() {
    let reply = send(
        &cors(json!({"origins": ["(.*[./])?example\\.test"]})),
        get("/a")
            .header("origin", "example.test")
            .header("x-upstream-headers", "vary=Accept-Encoding")
            .body(())
            .unwrap(),
    )
    .await;
    let vary: Vec<_> = reply
        .headers
        .get_all("vary")
        .iter()
        .map(|v| v.to_str().unwrap())
        .collect();
    assert_eq!(vary, ["Accept-Encoding", "Origin"]);
}

#[tokio::test]
async fn compares_scheme_and_port_after_normalizing_default_ports() {
    let gateway =
        cors(json!({"origins": ["http://my-site.test", "https://my-other-site.test:9000"]}));
    for (origin, expected) in [
        ("http://my-site.test", Some("http://my-site.test")),
        ("http://my-site.test:80", Some("http://my-site.test")),
        ("http://my-site.test:8000", None),
        ("https://my-site.test", None),
        (
            "https://my-other-site.test:9000",
            Some("https://my-other-site.test:9000"),
        ),
        ("my-site.test", None),
    ] {
        let reply = send(
            &gateway,
            get("/a").header("origin", origin).body(()).unwrap(),
        )
        .await;
        assert_eq!(
            header(&reply.headers, "access-control-allow-origin"),
            expected,
            "{origin}"
        );
    }
}

#[tokio::test]
async fn removes_an_upstream_allow_origin_when_no_origin_matches() {
    let reply = send(
        &cors(json!({"origins": ["http://my-site.test", "http://other.test"]})),
        get("/a")
            .header("origin", "http://evil.test")
            .header(
                "x-upstream-headers",
                "access-control-allow-origin=http://evil.test",
            )
            .body(())
            .unwrap(),
    )
    .await;
    assert_eq!(header(&reply.headers, "access-control-allow-origin"), None);
}

#[tokio::test]
async fn decorates_local_answers_from_other_plugins_and_the_gateway() {
    let gateway = gateway(vec![
        PluginRow {
            route: Some("a"),
            name: "cors",
            config: json!({"origins": ["*"]}),
        },
        PluginRow {
            route: Some("a"),
            name: "request-size-limiting",
            config: json!({"require_content_length": true}),
        },
    ]);
    let rejected = send(
        &gateway,
        Request::builder()
            .method("POST")
            .uri("/a")
            .header("origin", "x.test")
            .body(())
            .unwrap(),
    )
    .await;
    assert_eq!(rejected.status, StatusCode::LENGTH_REQUIRED);
    assert_eq!(
        header(&rejected.headers, "access-control-allow-origin"),
        Some("*")
    );
}
