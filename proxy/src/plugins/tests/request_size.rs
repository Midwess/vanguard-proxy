//! Adapted from Kong 3.9.5 `spec/03-plugins/12-request-size-limiting/01-access_spec.lua`.

use super::{PluginRow, gateway, send};
use hyper::{Request, StatusCode};
use serde_json::{Value, json};

const TEST_SIZE: u64 = 2;

fn limited(config: Value) -> std::rc::Rc<crate::pipeline::RequestPipeline> {
    gateway(vec![PluginRow {
        route: Some("a"),
        name: "request-size-limiting",
        config,
    }])
}

fn post(length: Option<u64>, expect_continue: bool) -> Request<()> {
    let mut request = Request::builder()
        .method("POST")
        .uri("/a")
        .header("host", "gateway");
    if let Some(length) = length {
        request = request.header("content-length", length);
    }
    if expect_continue {
        request = request.header("expect", "100-continue");
    }
    request.body(()).unwrap()
}

#[tokio::test]
async fn allows_a_declared_size_within_the_limit() {
    let mb = TEST_SIZE * 1_048_576;
    let config = json!({"allowed_payload_size": TEST_SIZE});
    for expect in [false, true] {
        let reply = send(&limited(config.clone()), post(Some(mb - 1), expect)).await;
        assert_eq!(reply.status, StatusCode::OK, "expect {expect}");
        let reply = send(&limited(config.clone()), post(Some(mb), expect)).await;
        assert_eq!(
            reply.status,
            StatusCode::OK,
            "at the limit, expect {expect}"
        );
    }
}

#[tokio::test]
async fn blocks_a_declared_size_over_the_limit() {
    let over = TEST_SIZE * 1_048_576 + 1;
    let config = json!({"allowed_payload_size": TEST_SIZE});
    let reply = send(&limited(config.clone()), post(Some(over), false)).await;
    assert_eq!(reply.status, StatusCode::PAYLOAD_TOO_LARGE);
    let reply = send(&limited(config), post(Some(over), true)).await;
    assert_eq!(reply.status, StatusCode::EXPECTATION_FAILED);
}

#[tokio::test]
async fn uses_kongs_unit_factors() {
    for (unit, factor) in [("bytes", 1), ("kilobytes", 1_024), ("megabytes", 1_048_576)] {
        let config = json!({"allowed_payload_size": TEST_SIZE, "size_unit": unit});
        let limit = TEST_SIZE * factor;
        assert_eq!(
            send(&limited(config.clone()), post(Some(limit + 1), false))
                .await
                .status,
            StatusCode::PAYLOAD_TOO_LARGE,
            "{unit}"
        );
        assert_eq!(
            send(&limited(config), post(Some(limit - 1), false))
                .await
                .status,
            StatusCode::OK,
            "{unit}"
        );
    }
}

#[tokio::test]
async fn requires_a_length_only_when_configured() {
    let required = json!({"allowed_payload_size": TEST_SIZE, "require_content_length": true});
    assert_eq!(
        send(&limited(required.clone()), post(None, false))
            .await
            .status,
        StatusCode::LENGTH_REQUIRED
    );
    let chunked = Request::builder()
        .method("POST")
        .uri("/a")
        .header("transfer-encoding", "chunked")
        .body(())
        .unwrap();
    assert_eq!(
        send(&limited(required), chunked).await.status,
        StatusCode::LENGTH_REQUIRED,
        "Vanguard never measures bodies, so chunked requests need a length too"
    );

    let optional = json!({"allowed_payload_size": TEST_SIZE});
    assert_eq!(
        send(&limited(optional.clone()), post(None, false))
            .await
            .status,
        StatusCode::OK
    );
    let unparsable = Request::builder()
        .method("POST")
        .uri("/a")
        .header("content-length", "lots")
        .body(())
        .unwrap();
    assert_eq!(
        send(&limited(optional), unparsable).await.status,
        StatusCode::OK
    );
}

#[tokio::test]
async fn rejections_use_kongs_messages_and_keep_response_plugins() {
    let gateway = gateway(vec![
        PluginRow {
            route: Some("a"),
            name: "request-size-limiting",
            config: json!({"allowed_payload_size": 1, "size_unit": "bytes", "require_content_length": true}),
        },
        PluginRow {
            route: None,
            name: "correlation-id",
            config: json!({"echo_downstream": true}),
        },
    ]);
    let bodies = async |request| {
        let response = gateway.handle(request, "192.0.2.10".parse().unwrap()).await;
        let status = response.status();
        let echoed = response.headers().contains_key("kong-request-id");
        let body = http_body_util::BodyExt::collect(response.into_body())
            .await
            .unwrap()
            .to_bytes();
        (status, echoed, String::from_utf8(body.to_vec()).unwrap())
    };
    assert_eq!(
        bodies(post(Some(2), false)).await,
        (
            StatusCode::PAYLOAD_TOO_LARGE,
            true,
            r#"{"message":"Request size limit exceeded"}"#.to_owned()
        )
    );
    assert_eq!(
        bodies(post(None, false)).await,
        (
            StatusCode::LENGTH_REQUIRED,
            true,
            r#"{"message":"A valid Content-Length header is required"}"#.to_owned()
        )
    );
}
