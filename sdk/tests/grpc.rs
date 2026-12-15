//! The tonic channel over the directory's best tier.
#![cfg(feature = "tonic")]

mod support;

use std::{collections::HashSet, sync::atomic::Ordering};
use support::{FakeAdmin, instance, named_server, options};
use tower::ServiceExt;
use vanguard_sdk::{GatewayChannel, ProxyDirectory};

#[tokio::test]
async fn calls_are_balanced_over_the_callers_region() {
    let (west_a, served_a) = named_server("west-a").await;
    let (west_b, served_b) = named_server("west-b").await;
    let (east, served_east) = named_server("east").await;
    let admin = FakeAdmin::start(vec![
        instance("west-a", "us-west", west_a),
        instance("west-b", "us-west", west_b),
        instance("east", "us-east", east),
    ])
    .await;
    let channels =
        GatewayChannel::new(ProxyDirectory::new(&admin.url, options(Some("us-west"))).unwrap());
    let mut servers = HashSet::new();
    for _ in 0..40 {
        let channel = channels.channel().await.unwrap();
        let request = http::Request::post("http://gateway/conformance.Echo/Unary")
            .header("content-type", "application/grpc")
            .body(tonic::body::Body::empty())
            .unwrap();
        let response = channel.oneshot(request).await.unwrap();
        servers.insert(response.headers()["x-server"].to_str().unwrap().to_owned());
    }
    assert_eq!(servers, HashSet::from(["west-a".into(), "west-b".into()]));
    assert_eq!(served_east.load(Ordering::SeqCst), 0);
    assert_eq!(
        served_a.load(Ordering::SeqCst) + served_b.load(Ordering::SeqCst),
        40
    );
}
