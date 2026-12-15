//! Adapted from Kong 3.9.5 `spec/03-plugins/36-request-transformer/02-access_spec.lua`,
//! through real forwarding so the upstream reports the method, URI, and headers it got.
//! Body and template cases do not apply: Vanguard rejects those configurations.

use crate::upstream::{
    forward_tests::{Reply, Setup, base, get, send},
    testing::{Speaks, TestUpstream},
};
use hyper::{Request, StatusCode, body::Bytes};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::task::LocalSet;
use vanguard_postgres::models::plugins;

/// Sends `request` through a route whose transformer has `config`, to a replica at
/// `<upstream>/base`.
async fn transformed(config: Value, speaks: Speaks, request: Request<Bytes>) -> (Reply, String) {
    let upstream = TestUpstream::start(speaks, Duration::ZERO).await;
    let url = match speaks {
        Speaks::Http1 => base(&upstream, "http"),
        Speaks::H2c => format!("grpc://{}/base", upstream.addr),
    };
    let gateway = Setup {
        plugins: vec![plugins::Model {
            id: "transformer".into(),
            service_id: "service".into(),
            route_id: Some("r".into()),
            name: "request-transformer".into(),
            config,
            enabled: true,
        }],
        ..Setup::to(url)
    }
    .gateway();
    let reply = send(&gateway, request).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    (reply, upstream.addr.to_string())
}

fn with_headers(path: &str, headers: &[(&str, &str)]) -> Request<Bytes> {
    let mut request = Request::builder()
        .uri(path)
        .header("host", "client.example");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    request.body(Bytes::new()).unwrap()
}

fn run<F: Future<Output = ()>>(test: F) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(LocalSet::new().run_until(test));
}

#[test]
fn changes_the_method() {
    run(async {
        let (reply, _) =
            transformed(json!({"http_method": "POST"}), Speaks::Http1, get("/r")).await;
        assert_eq!(reply.body["method"], "POST");
    });
}

#[test]
fn removes_headers_ignoring_case() {
    run(async {
        let config = json!({"remove": {"headers": ["X-To-Remove", "x-absent"]}});
        let request = with_headers("/r", &[("x-to-remove", "true"), ("x-kept", "true")]);
        let (reply, _) = transformed(config, Speaks::Http1, request).await;
        assert_eq!(reply.body["headers"].get("x-to-remove"), None);
        assert_eq!(reply.body["headers"]["x-kept"], "true");
    });
}

#[test]
fn renames_headers_overwriting_the_target_and_skipping_absent_ones() {
    run(async {
        let config = json!({"rename": {"headers": [
            "x-to-rename:x-is-renamed", "x-absent:x-never-added", "identical:identical"
        ]}});
        let request = with_headers(
            "/r",
            &[
                ("x-to-rename", "new-result"),
                ("x-is-renamed", "old-result"),
                ("identical", "true"),
            ],
        );
        let (reply, _) = transformed(config, Speaks::Http1, request).await;
        let headers = &reply.body["headers"];
        assert_eq!(headers.get("x-to-rename"), None);
        assert_eq!(headers["x-is-renamed"], "new-result");
        assert_eq!(headers.get("x-never-added"), None);
        assert_eq!(
            headers["identical"], "true",
            "renaming to the same name keeps the header"
        );
    });
}

#[test]
fn replaces_only_existing_headers() {
    run(async {
        let config = json!({"replace": {"headers": ["x-present:replaced", "x-absent:added"]}});
        let request = with_headers("/r", &[("x-present", "original")]);
        let (reply, _) = transformed(config, Speaks::Http1, request).await;
        assert_eq!(reply.body["headers"]["x-present"], "replaced");
        assert_eq!(reply.body["headers"].get("x-absent"), None);
    });
}

#[test]
fn adds_only_missing_headers_and_never_the_host() {
    run(async {
        let config =
            json!({"add": {"headers": ["x-new:added", "x-present:added", "host:ignored.example"]}});
        let request = with_headers("/r", &[("x-present", "original")]);
        let (reply, upstream) = transformed(config, Speaks::Http1, request).await;
        let headers = &reply.body["headers"];
        assert_eq!(headers["x-new"], "added");
        assert_eq!(headers["x-present"], "original");
        assert_eq!(headers["host"], upstream, "add never changes the host");
    });
}

#[test]
fn appends_header_values() {
    run(async {
        let config = json!({"append": {"headers": ["x-present:second", "x-new:first"]}});
        let request = with_headers("/r", &[("x-present", "first")]);
        let (reply, _) = transformed(config, Speaks::Http1, request).await;
        assert_eq!(reply.body["headers"]["x-new"], "first");
        assert_eq!(reply.body["headers"]["x-present"], "first, second");
    });
}

#[test]
fn removes_then_adds_a_header() {
    run(async {
        let config = json!({
            "remove": {"headers": ["authorization"]},
            "add": {"headers": ["authorization:Basic test"]}
        });
        for request in [
            with_headers("/r", &[("authorization", "Basic dGVzdDp0ZXN0")]),
            get("/r"),
        ] {
            let (reply, _) = transformed(config.clone(), Speaks::Http1, request).await;
            assert_eq!(reply.body["headers"]["authorization"], "Basic test");
        }
    });
}

#[test]
fn edits_the_query_string_in_kongs_order() {
    run(async {
        let config = json!({
            "remove": {"querystring": ["drop"]},
            "rename": {"querystring": ["old:new", "absent:never"]},
            "replace": {"querystring": ["swap:replaced value", "missing:no"]},
            "add": {"querystring": ["added:yes", "keep:no"]},
            "append": {"querystring": ["keep:again"]}
        });
        let (reply, _) = transformed(
            config,
            Speaks::Http1,
            get("/r?keep=a%2Fb&drop=1&old=v&new=overwritten&swap=1&swap=2"),
        )
        .await;
        assert_eq!(
            reply.body["uri"],
            "/base/r?keep=a%2Fb&new=v&swap=replaced%20value&added=yes&keep=again"
        );
    });
}

#[test]
fn leaves_the_query_untouched_without_query_operations() {
    run(async {
        let config = json!({"add": {"headers": ["x-new:added"]}});
        let (reply, _) = transformed(config, Speaks::Http1, get("/r?expected=$&+,/:;?@")).await;
        assert_eq!(reply.body["uri"], "/base/r?expected=$&+,/:;?@");
    });
}

#[test]
fn replaces_the_whole_upstream_path_and_keeps_the_query() {
    run(async {
        let config = json!({"replace": {"uri": "/requests/tést"}});
        let (reply, _) = transformed(config, Speaks::Http1, get("/r/items?x=1")).await;
        assert_eq!(reply.body["uri"], "/requests/t%C3%A9st?x=1");
    });
}

#[test]
fn replacing_the_host_sets_the_upstream_authority() {
    run(async {
        let config = json!({"replace": {"headers": ["host:replaced.example"]}});
        let (reply, _) = transformed(config.clone(), Speaks::Http1, get("/r")).await;
        assert_eq!(reply.body["headers"]["host"], "replaced.example");

        let grpc = Request::builder()
            .method("POST")
            .uri("/r/orders.v1.Orders/Get")
            .header("host", "client.example")
            .header("content-type", "application/grpc")
            .body(Bytes::new())
            .unwrap();
        let (reply, _) = transformed(config, Speaks::H2c, grpc).await;
        assert_eq!(
            reply.body["uri"],
            "http://replaced.example/base/r/orders.v1.Orders/Get"
        );
    });
}
