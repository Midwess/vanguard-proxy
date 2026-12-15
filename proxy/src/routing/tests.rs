use super::Snapshot;
use hyper::Request;
use std::{error::Error, net::IpAddr, sync::Arc};
use vanguard_postgres::{
    models::{caller_group_networks, routes, services},
    routing::SnapshotRows,
};

fn service() -> services::Model {
    services::Model {
        id: "service".into(),
        name: "orders".into(),
        plugins: Vec::new(),
    }
}

fn route(id: &str, name: &str, priority: i32) -> routes::Model {
    routes::Model {
        id: id.into(),
        service_id: "service".into(),
        name: name.into(),
        priority,
        host: None,
        path_prefix: None,
        methods: Vec::new(),
        headers: "{}".parse().unwrap(),
        caller_group_id: None,
    }
}

#[test]
fn matches_priority_and_longest_cidr_without_leaking_a_group_rule() -> Result<(), Box<dyn Error>> {
    let mut office = route("office", "office", 100);
    office.host = Some("orders.internal".into());
    office.path_prefix = Some("/v1/".into());
    office.methods = vec!["POST".into()];
    office.headers = r#"{"x-client":["sdk","cli"]}"#.parse()?;
    office.caller_group_id = Some("office".into());
    let mut no_members = route("empty", "empty", 200);
    no_members.caller_group_id = Some("unmapped".into());
    let snapshot = Arc::new(Snapshot::compile(SnapshotRows {
        revision: 7,
        services: vec![service()],
        routes: vec![route("fallback", "fallback", 0), office, no_members],
        networks: vec![
            caller_group_networks::Model {
                network: "10.0.0.0/8".parse()?,
                caller_group_id: "office".into(),
            },
            caller_group_networks::Model {
                network: "10.1.2.0/24".parse()?,
                caller_group_id: "partner".into(),
            },
        ],
    })?);
    let query = Request::builder()
        .method("POST")
        .uri("/v1/orders?next=1")
        .header("host", "ORDERS.internal:8000")
        .header("x-client", "cli")
        .body(())?;
    let selected = |peer: IpAddr| snapshot.select(&query, peer).unwrap();
    assert_eq!(selected("10.1.3.4".parse()?).matched().route, "office");
    assert_eq!(
        selected("::ffff:10.1.3.4".parse()?).matched().route,
        "office"
    );
    assert_eq!(selected("10.1.2.3".parse()?).matched().route, "fallback");
    assert_eq!(selected("2001:db8::1".parse()?).matched().route, "fallback");
    let nonmatching = Request::builder()
        .method("GET")
        .uri("http://orders.internal/v1/orders")
        .body(())?;
    assert_eq!(
        snapshot
            .select(&nonmatching, "10.1.3.4".parse()?)
            .unwrap()
            .matched()
            .route,
        "fallback"
    );
    Ok(())
}

#[test]
fn rejects_an_invalid_candidate() {
    let mut bad = route("bad", "bad", 0);
    bad.headers = r#"{"x-client":[]}"#.parse().unwrap();
    let result = Snapshot::compile(SnapshotRows {
        revision: 2,
        services: vec![service()],
        routes: vec![bad],
        networks: Vec::new(),
    });
    assert!(result.is_err());
}
