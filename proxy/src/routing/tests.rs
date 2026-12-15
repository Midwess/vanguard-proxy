use super::Snapshot;
use hyper::Request;
use std::{error::Error, net::IpAddr, sync::Arc};
use vanguard_postgres::{
    models::{caller_group_networks, plugins, routes, services},
    routing::SnapshotRows,
};

fn service() -> services::Model {
    services::Model {
        id: "service".into(),
        name: "orders".into(),
        ..crate::fixtures::service()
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
        ..crate::fixtures::route()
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
        plugins: Vec::new(),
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
        .body(())?
        .into_parts()
        .0;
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
        .body(())?
        .into_parts()
        .0;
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
        plugins: Vec::new(),
        networks: Vec::new(),
    });
    assert!(result.is_err());
}

mod plugins_per_route {
    use super::*;
    use serde_json::json;

    fn plugin(
        id: &str,
        service_id: &str,
        route_id: Option<&str>,
        name: &str,
        config: serde_json::Value,
    ) -> plugins::Model {
        plugins::Model {
            id: id.into(),
            service_id: service_id.into(),
            route_id: route_id.map(Into::into),
            name: name.into(),
            config,
            enabled: true,
        }
    }

    fn prefixed(id: &str, service_id: &str, prefix: &str) -> routes::Model {
        let mut route = route(id, id, 0);
        route.service_id = service_id.into();
        route.path_prefix = Some(prefix.into());
        route
    }

    fn compile(plugins: Vec<plugins::Model>) -> std::io::Result<Arc<Snapshot>> {
        let billing = services::Model {
            id: "billing".into(),
            name: "billing".into(),
            ..crate::fixtures::service()
        };
        Snapshot::compile(SnapshotRows {
            revision: 3,
            services: vec![service(), billing],
            routes: vec![
                prefixed("checkout", "service", "/checkout"),
                prefixed("refunds", "service", "/refunds"),
                prefixed("invoices", "billing", "/invoices"),
            ],
            plugins,
            networks: Vec::new(),
        })
        .map(Arc::new)
    }

    fn header_for(snapshot: &Arc<Snapshot>, path: &str) -> Option<String> {
        let (request, ()) = Request::builder().uri(path).body(()).unwrap().into_parts();
        let selected = snapshot.select(&request, "192.0.2.1".parse().unwrap())?;
        selected
            .matched()
            .plugins
            .correlation_id()
            .map(|config| config.header_name().as_str().to_owned())
    }

    #[test]
    fn service_plugins_apply_to_every_route_through_one_compiled_config() {
        let snapshot = compile(vec![plugin(
            "p1",
            "service",
            None,
            "correlation-id",
            json!({"header_name": "X-Trace"}),
        )])
        .unwrap();
        assert_eq!(
            header_for(&snapshot, "/checkout").as_deref(),
            Some("x-trace")
        );
        assert_eq!(
            header_for(&snapshot, "/refunds").as_deref(),
            Some("x-trace")
        );
        assert_eq!(
            header_for(&snapshot, "/invoices"),
            None,
            "leaked into another service"
        );

        let plugin_of = |path: &str| {
            let (request, ()) = Request::builder().uri(path).body(()).unwrap().into_parts();
            let selected = snapshot
                .select(&request, "192.0.2.1".parse().unwrap())
                .unwrap();
            selected.matched().plugins.correlation_id().unwrap() as *const _
        };
        assert_eq!(plugin_of("/checkout"), plugin_of("/refunds"));
    }

    #[test]
    fn a_route_plugin_replaces_the_service_plugin_on_that_route_only() {
        let snapshot = compile(vec![
            plugin(
                "p1",
                "service",
                None,
                "correlation-id",
                json!({"header_name": "X-Trace"}),
            ),
            plugin(
                "p2",
                "service",
                Some("refunds"),
                "correlation-id",
                json!({"header_name": "X-Refund"}),
            ),
        ])
        .unwrap();
        assert_eq!(
            header_for(&snapshot, "/checkout").as_deref(),
            Some("x-trace")
        );
        assert_eq!(
            header_for(&snapshot, "/refunds").as_deref(),
            Some("x-refund")
        );
    }

    #[test]
    fn disabled_plugins_are_ignored() {
        let mut disabled = plugin("p1", "service", None, "correlation-id", json!({}));
        disabled.enabled = false;
        let snapshot = compile(vec![disabled]).unwrap();
        assert_eq!(header_for(&snapshot, "/checkout"), None);
    }

    #[test]
    fn rejects_stored_configuration_that_no_longer_validates() {
        for bad in [
            plugin(
                "p1",
                "service",
                None,
                "correlation-id",
                json!({"generator": "tracker"}),
            ),
            plugin("p1", "service", None, "grpc-web", json!({})),
            plugin("p1", "missing", None, "correlation-id", json!({})),
            plugin(
                "p1",
                "service",
                Some("invoices"),
                "correlation-id",
                json!({}),
            ),
        ] {
            assert!(compile(vec![bad.clone()]).is_err(), "{bad:?} compiled");
        }
    }
}
