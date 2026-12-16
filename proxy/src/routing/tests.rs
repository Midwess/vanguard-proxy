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
        ..Default::default()
    })?);
    let query = Request::builder()
        .method("POST")
        .uri("/v1/orders?next=1")
        .header("host", "ORDERS.internal:8000")
        .header("x-client", "cli")
        .body(())?
        .into_parts()
        .0;
    let selected = |peer: IpAddr| {
        snapshot
            .select(&query, peer, crate::routing::Listener::Proxy)
            .unwrap()
    };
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
            .select(
                &nonmatching,
                "10.1.3.4".parse()?,
                crate::routing::Listener::Proxy
            )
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
        ..Default::default()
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
            ..Default::default()
        })
        .map(Arc::new)
    }

    fn header_for(snapshot: &Arc<Snapshot>, path: &str) -> Option<String> {
        let (request, ()) = Request::builder().uri(path).body(()).unwrap().into_parts();
        let selected = snapshot.select(
            &request,
            "192.0.2.1".parse().unwrap(),
            crate::routing::Listener::Proxy,
        )?;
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
                .select(
                    &request,
                    "192.0.2.1".parse().unwrap(),
                    crate::routing::Listener::Proxy,
                )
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

mod tiers {
    use super::*;
    use crate::routing::{Dial, Scheme};
    use vanguard_postgres::models::{replica_group_memberships, replica_groups, replicas};

    fn group(id: &str, priority: i32) -> replica_groups::Model {
        replica_groups::Model {
            id: id.into(),
            service_id: "service".into(),
            route_id: "checkout".into(),
            name: id.into(),
            priority,
        }
    }

    fn replica(id: &str, ip: Option<&str>, url: &str, weight: i32) -> replicas::Model {
        replicas::Model {
            service_id: "service".into(),
            id: id.into(),
            ip: ip.map(|ip| ip.parse().unwrap()),
            url: url.into(),
            weight,
            ..crate::fixtures::replica()
        }
    }

    fn member(replica: &str, group: &str) -> replica_group_memberships::Model {
        replica_group_memberships::Model {
            replica_id: replica.into(),
            replica_group_id: group.into(),
            ..crate::fixtures::membership()
        }
    }

    fn rows(replicas: Vec<replicas::Model>) -> SnapshotRows {
        let mut checkout = route("checkout", "checkout", 0);
        checkout.path_prefix = Some("/checkout".into());
        let mut refunds = route("refunds", "refunds", 0);
        refunds.path_prefix = Some("/refunds".into());
        SnapshotRows {
            revision: 4,
            services: vec![service()],
            routes: vec![checkout, refunds],
            plugins: Vec::new(),
            caller_groups: Vec::new(),
            networks: Vec::new(),
            replica_groups: vec![
                group("primary", 10),
                group("secondary", 10),
                group("backup", 0),
                group("empty", 20),
            ],
            memberships: vec![
                member("r1", "primary"),
                member("r1", "secondary"),
                member("r2", "secondary"),
                member("r3", "backup"),
            ],
            replicas,
            middleware: Vec::new(),
            certificates: Vec::new(),
        }
    }

    fn standard_replicas() -> Vec<replicas::Model> {
        vec![
            replica("r1", Some("10.0.0.1/32"), "http://10.0.0.1:8080/", 1),
            replica("r2", None, "https://replica.internal/api/", 3),
            replica("r3", Some("10.0.0.3/32"), "grpc://10.0.0.3:50051/", 2),
        ]
    }

    fn select(snapshot: &Arc<Snapshot>, path: &str) -> crate::routing::SelectedRoute {
        let (request, ()) = Request::builder().uri(path).body(()).unwrap().into_parts();
        snapshot
            .select(
                &request,
                "192.0.2.1".parse().unwrap(),
                crate::routing::Listener::Proxy,
            )
            .unwrap()
    }

    #[test]
    fn groups_at_one_priority_form_a_tier_counting_each_replica_once() {
        let snapshot = Arc::new(Snapshot::compile(rows(standard_replicas())).unwrap());
        let route = select(&snapshot, "/checkout");
        let tiers: Vec<(i32, Vec<&str>)> = route
            .tiers()
            .iter()
            .map(|tier| {
                let ids = tier
                    .replicas()
                    .iter()
                    .map(|&index| &*route.replica(index).id)
                    .collect();
                (tier.priority(), ids)
            })
            .collect();
        assert_eq!(tiers, [(10, vec!["r1", "r2"]), (0, vec!["r3"])]);
        assert!(select(&snapshot, "/refunds").tiers().is_empty());
    }

    #[test]
    fn destinations_keep_the_url_authority_and_dial_the_stored_address() {
        let snapshot = Arc::new(Snapshot::compile(rows(standard_replicas())).unwrap());
        let route = select(&snapshot, "/checkout");
        let find = |id: &str| {
            route
                .tiers()
                .iter()
                .flat_map(|tier| tier.replicas())
                .map(|&index| route.replica(index))
                .find(|replica| &*replica.id == id)
                .unwrap()
        };

        let r1 = find("r1");
        assert_eq!(r1.weight, 1);
        assert_eq!(r1.destination.scheme, Scheme::Http);
        assert_eq!(r1.destination.authority.as_str(), "10.0.0.1:8080");
        assert_eq!(&*r1.destination.base_path, "");
        assert_eq!(
            r1.destination.dial,
            Dial::Address("10.0.0.1:8080".parse().unwrap())
        );

        let r2 = find("r2");
        assert_eq!(r2.destination.scheme, Scheme::Https);
        assert_eq!(r2.destination.authority.as_str(), "replica.internal");
        assert_eq!(&*r2.destination.base_path, "/api");
        assert_eq!(
            r2.destination.dial,
            Dial::Name {
                host: "replica.internal".into(),
                port: 443
            }
        );

        let r3 = find("r3");
        assert_eq!(r3.destination.scheme, Scheme::Grpc);
        assert_eq!(
            r3.destination.dial,
            Dial::Address("10.0.0.3:50051".parse().unwrap())
        );
    }

    fn with_status(mut replica: replicas::Model, status: &str) -> replicas::Model {
        replica.status = status.into();
        replica
    }

    /// Each route's tiers as `(priority, replica IDs)`.
    fn tier_ids(route: &crate::routing::SelectedRoute) -> Vec<(i32, Vec<String>)> {
        route
            .tiers()
            .iter()
            .map(|tier| {
                let ids = tier
                    .replicas()
                    .iter()
                    .map(|&index| route.replica(index).id.to_string())
                    .collect();
                (tier.priority(), ids)
            })
            .collect()
    }

    #[test]
    fn only_current_replicas_receive_new_requests() {
        let mut replicas = standard_replicas();
        replicas[1] = with_status(replicas[1].clone(), "outdated");
        replicas[2] = with_status(replicas[2].clone(), "conflict");
        // Their memberships stay in the rows and do not make the snapshot invalid.
        let snapshot = Arc::new(Snapshot::compile(rows(replicas)).unwrap());
        let route = select(&snapshot, "/checkout");
        assert_eq!(tier_ids(&route), [(10, vec!["r1".to_owned()])]);
        let members: Vec<_> = snapshot.tier_members().collect();
        assert_eq!(members, [("checkout", 10, "r1")]);
        assert_eq!(snapshot.replicas().len(), 1);
        // r2 is the only replica dialed by name.
        assert_eq!(snapshot.dial_names().count(), 0);
        let all = Arc::new(Snapshot::compile(rows(standard_replicas())).unwrap());
        assert_eq!(all.dial_names().collect::<Vec<_>>(), ["replica.internal"]);
    }

    #[test]
    fn excluded_replicas_are_never_parsed() {
        let mut replicas = standard_replicas();
        replicas[0] = with_status(replica("r1", None, "not a url", 0), "outdated");
        let snapshot = Arc::new(Snapshot::compile(rows(replicas)).unwrap());
        assert_eq!(
            tier_ids(&select(&snapshot, "/checkout")),
            [(10, vec!["r2".to_owned()]), (0, vec!["r3".to_owned()])]
        );
        // An unknown status is not `current` either.
        let mut replicas = standard_replicas();
        replicas[0] = with_status(replicas[0].clone(), "draining");
        let snapshot = Arc::new(Snapshot::compile(rows(replicas)).unwrap());
        assert_eq!(snapshot.replicas().len(), 2);
    }

    #[test]
    fn a_membership_of_an_unknown_replica_still_rejects_the_snapshot() {
        let mut rows = rows(standard_replicas());
        rows.memberships.push(member("r9", "backup"));
        assert!(Snapshot::compile(rows).is_err());
    }

    #[test]
    fn a_selected_route_keeps_its_replicas_across_a_reload() {
        let before = Arc::new(Snapshot::compile(rows(standard_replicas())).unwrap());
        let in_flight = select(&before, "/checkout");
        let mut replicas = standard_replicas();
        replicas[0] = with_status(replicas[0].clone(), "outdated");
        let after = Arc::new(Snapshot::compile(rows(replicas)).unwrap());
        drop(before);

        let ids = |route: &crate::routing::SelectedRoute| -> Vec<String> {
            tier_ids(route)
                .into_iter()
                .flat_map(|(_, ids)| ids)
                .collect()
        };
        assert_eq!(ids(&in_flight), ["r1", "r2", "r3"]);
        assert_eq!(ids(&select(&after, "/checkout")), ["r2", "r3"]);
    }

    #[test]
    fn rejects_replicas_that_cannot_be_dialed() {
        for bad in [
            replica("r1", None, "ftp://10.0.0.1/", 1),
            replica("r1", None, "not a url", 1),
            replica("r1", None, "http://10.0.0.1:8080/", 0),
        ] {
            let mut replicas = standard_replicas();
            replicas[0] = bad.clone();
            assert!(
                Snapshot::compile(rows(replicas)).is_err(),
                "{bad:?} compiled"
            );
        }
    }
}

mod listeners {
    use super::*;
    use crate::routing::Listener;

    fn restricted(listeners: &[&str]) -> std::io::Result<Arc<Snapshot>> {
        let mut only = route("only", "only", 0);
        only.path_prefix = Some("/x".into());
        only.listeners = listeners.iter().map(|name| (*name).to_owned()).collect();
        Snapshot::compile(SnapshotRows {
            revision: 1,
            services: vec![service()],
            routes: vec![only],
            ..Default::default()
        })
        .map(Arc::new)
    }

    fn matches(snapshot: &Arc<Snapshot>, listener: Listener) -> bool {
        let (head, ()) = Request::builder().uri("/x").body(()).unwrap().into_parts();
        snapshot
            .select(&head, "192.0.2.1".parse().unwrap(), listener)
            .is_some()
    }

    #[test]
    fn an_empty_list_accepts_every_listener() {
        let snapshot = restricted(&[]).unwrap();
        assert!(matches(&snapshot, Listener::Proxy));
        assert!(matches(&snapshot, Listener::ProxyTls));
    }

    #[test]
    fn a_route_matches_only_on_its_listeners() {
        let internal = restricted(&["proxy"]).unwrap();
        assert!(matches(&internal, Listener::Proxy));
        assert!(!matches(&internal, Listener::ProxyTls));

        let public = restricted(&["proxy_tls"]).unwrap();
        assert!(!matches(&public, Listener::Proxy));
        assert!(matches(&public, Listener::ProxyTls));
    }

    #[test]
    fn an_unknown_listener_rejects_the_snapshot() {
        assert!(restricted(&["public"]).is_err());
    }
}

mod middleware {
    use crate::routing::{Listener, Snapshot};
    use hyper::Request;
    use std::{sync::Arc, time::Duration};
    use vanguard_postgres::{
        models::{middleware_bindings, routes},
        routing::SnapshotRows,
    };

    fn rows(binding: Option<middleware_bindings::Model>) -> SnapshotRows {
        SnapshotRows {
            revision: 1,
            services: vec![crate::fixtures::service()],
            routes: vec![routes::Model {
                path_prefix: Some("/orders".into()),
                ..crate::fixtures::route()
            }],
            middleware: binding.into_iter().collect(),
            ..Default::default()
        }
    }

    fn binding(secret: Option<Vec<u8>>) -> middleware_bindings::Model {
        middleware_bindings::Model {
            service_id: "service".into(),
            callback_url: "https://auth.internal:9443/vanguard/check".into(),
            signing_secret: secret,
            timeout_ms: 250,
            forward_headers: vec!["authorization".into(), "cookie".into()],
        }
    }

    fn matched_binding(snapshot: &Arc<Snapshot>) -> bool {
        let (head, ()) = Request::builder()
            .uri("/orders")
            .body(())
            .unwrap()
            .into_parts();
        let selected = snapshot
            .select(&head, "192.0.2.1".parse().unwrap(), Listener::Proxy)
            .unwrap();
        let matched = selected.matched();
        let Some(binding) = matched.middleware else {
            return false;
        };
        assert_eq!(binding.callback.authority.as_str(), "auth.internal:9443");
        assert_eq!(&*binding.callback.base_path, "/vanguard/check");
        assert_eq!(binding.timeout, Duration::from_millis(250));
        let names: Vec<_> = binding
            .forward_headers
            .iter()
            .map(|name| name.as_str())
            .collect();
        assert_eq!(names, ["authorization", "cookie"]);
        true
    }

    #[test]
    fn a_bound_service_carries_its_compiled_binding() {
        let snapshot = Arc::new(Snapshot::compile(rows(Some(binding(Some(vec![7; 32]))))).unwrap());
        assert!(matched_binding(&snapshot));
        // Callbacks are dialed like replicas, so their host names are resolved too.
        assert!(snapshot.dial_names().any(|name| name == "auth.internal"));
    }

    #[test]
    fn a_service_without_a_binding_has_none() {
        let snapshot = Arc::new(Snapshot::compile(rows(None)).unwrap());
        assert!(!matched_binding(&snapshot));
    }

    #[test]
    fn a_binding_without_a_secret_stays_bound_and_cannot_sign() {
        let snapshot = Arc::new(Snapshot::compile(rows(Some(binding(None)))).unwrap());
        assert!(matched_binding(&snapshot));
        let (head, ()) = Request::builder()
            .uri("/orders")
            .body(())
            .unwrap()
            .into_parts();
        let selected = snapshot
            .select(&head, "192.0.2.1".parse().unwrap(), Listener::Proxy)
            .unwrap();
        assert!(selected.matched().middleware.unwrap().key.is_none());
    }
}
