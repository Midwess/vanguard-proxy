//! The admin client's replica identity against a fake admin API: local validation,
//! the `Vanguard-Replica-Id` header on every request, and `deregister`.

use axum::{
    Router,
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri, header},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use vanguard_sdk::{
    AdminClient, Error, PluginDefinition, REPLICA_ID_HEADER, ReplicaDefinition, ReplicaDestination,
    ServiceDefinition,
};

/// One request as the fake admin saw it: method, path, and the replica header.
type Seen = (Method, String, Option<String>);

#[derive(Default)]
struct Recorded {
    requests: Mutex<Vec<Seen>>,
    /// Statuses `DELETE /replicas/{id}` answers, in order.
    deregister: Mutex<Vec<StatusCode>>,
}

struct FakeAdmin {
    url: String,
    recorded: Arc<Recorded>,
}

impl FakeAdmin {
    async fn start(deregister: Vec<StatusCode>) -> Self {
        let recorded = Arc::new(Recorded {
            deregister: Mutex::new(deregister),
            ..Recorded::default()
        });
        let app = Router::new()
            .fallback(answer)
            .with_state(Arc::clone(&recorded));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        Self { url, recorded }
    }

    fn requests(&self) -> Vec<Seen> {
        self.recorded.requests.lock().unwrap().clone()
    }
}

async fn answer(
    State(recorded): State<Arc<Recorded>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let path = uri.path().to_owned();
    let replica = headers
        .get(REPLICA_ID_HEADER)
        .map(|value| value.to_str().unwrap().to_owned());
    recorded
        .requests
        .lock()
        .unwrap()
        .push((method.clone(), path.clone(), replica));
    let service = json!({"id": "01JF3Q8Y6T2N4B7C9D1E5G8H2K", "name": "orders", "routes": []});
    match (method, path.as_str()) {
        (Method::DELETE, path) if path.starts_with("/replicas/") => recorded
            .deregister
            .lock()
            .unwrap()
            .remove(0)
            .into_response(),
        (Method::DELETE, _) => StatusCode::NO_CONTENT.into_response(),
        (Method::GET, _) | (Method::PUT, "/services/orders") => json_response(service),
        _ => json_response(json!({"id": "created"})),
    }
}

fn json_response(body: Value) -> Response {
    (
        [(header::CONTENT_TYPE, "application/json")],
        body.to_string(),
    )
        .into_response()
}

/// The replica ID cases shared with the admin's validator tests.
fn replica_id_cases() -> (Vec<String>, Vec<String>) {
    let accepted = [
        "01JF3Q8Y6T2N4B7C9D1E5G8H2K",
        "7d4f3c2a-1b0e-4f5d-9c8b-7a6e5d4c3b2a",
        "orders-7d9f8b6c5-x2x4q",
        "web:1",
        "a",
        "...",
    ]
    .into_iter()
    .map(str::to_owned)
    .chain(["a".repeat(128)])
    .collect();
    let rejected = ["", ".", "..", "a b", "a/b", "a%3Ab", "a~b", "ü"]
        .into_iter()
        .map(str::to_owned)
        .chain(["a".repeat(129)])
        .collect();
    (accepted, rejected)
}

#[tokio::test]
async fn the_constructor_validates_the_replica_id_without_a_request() {
    let admin = FakeAdmin::start(Vec::new()).await;
    let (accepted, rejected) = replica_id_cases();
    for id in &accepted {
        let client = AdminClient::new(&admin.url, id).expect("accepted replica ID");
        assert_eq!(client.replica_id(), id);
    }
    for id in &rejected {
        match AdminClient::new(&admin.url, id) {
            Err(Error::InvalidReplicaId(value)) => assert_eq!(&value, id),
            Err(other) => panic!("{id:?}: unexpected error {other}"),
            Ok(_) => panic!("{id:?} should be rejected"),
        }
    }
    // The URL is checked first.
    assert!(matches!(
        AdminClient::new("ftp://admin", ""),
        Err(Error::InvalidUrl(_))
    ));
    assert!(admin.requests().is_empty());
}

#[tokio::test]
async fn every_request_names_the_client_replica() {
    let admin = FakeAdmin::start(Vec::new()).await;
    let id = "web-7f9c4:0";
    let client = AdminClient::new(&admin.url, id).unwrap();

    assert!(client.get_service("orders").await.unwrap().is_some());
    client
        .put_service("orders", &ServiceDefinition::default())
        .await
        .unwrap();
    client
        .add_plugin(
            "orders",
            None,
            &PluginDefinition::new("correlation-id", json!(null)),
        )
        .await
        .unwrap();
    client
        .put_replica(
            "orders",
            &ReplicaDefinition {
                destination: ReplicaDestination::url("http://orders.internal:8080/"),
                weight: 1,
                group_ids: Vec::new(),
            },
        )
        .await
        .unwrap();
    client.delete_replica("orders").await.unwrap();
    client.delete_service("orders").await.unwrap();

    let header = Some(id.to_owned());
    assert_eq!(
        admin.requests(),
        vec![
            (Method::GET, "/services/orders".into(), header.clone()),
            (Method::PUT, "/services/orders".into(), header.clone()),
            (
                Method::POST,
                "/services/orders/plugins".into(),
                header.clone()
            ),
            (
                Method::PUT,
                format!("/services/orders/replicas/{id}"),
                header.clone()
            ),
            (
                Method::DELETE,
                format!("/services/orders/replicas/{id}"),
                header.clone()
            ),
            (Method::DELETE, "/services/orders".into(), header),
        ]
    );
}

#[tokio::test]
async fn deregister_removes_the_instance_and_reports_whether_it_was_registered() {
    let admin = FakeAdmin::start(vec![
        StatusCode::NO_CONTENT,
        StatusCode::NOT_FOUND,
        StatusCode::INTERNAL_SERVER_ERROR,
    ])
    .await;
    let id = "web-7f9c4:0";
    let client = AdminClient::new(&admin.url, id).unwrap();

    assert!(client.deregister().await.unwrap());
    assert!(!client.deregister().await.unwrap());
    match client.deregister().await {
        Err(Error::Rejected { status, .. }) => {
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR)
        }
        other => panic!("unexpected result {other:?}"),
    }
    let expected = (
        Method::DELETE,
        format!("/replicas/{id}"),
        Some(id.to_owned()),
    );
    assert_eq!(admin.requests(), vec![expected; 3]);
}
