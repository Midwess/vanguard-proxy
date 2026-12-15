//! The Cloudflare client against a fake API.

mod support;

use std::sync::atomic::Ordering;
use support::cloudflare::{FakeCloudflare, TOKEN};
use vanguard_admin::acme::{Cloudflare, CloudflareError, connector};

fn client(fake: &FakeCloudflare, token: &str) -> Cloudflare {
    Cloudflare::new(connector(None).unwrap(), &fake.url, token.to_owned())
}

#[tokio::test]
async fn the_zone_is_the_domain_or_its_nearest_parent() {
    let fake = FakeCloudflare::start(&["example.com", "deep.example.org"], None).await;
    let cloudflare = client(&fake, TOKEN);
    assert_eq!(
        cloudflare.zone_for("example.com").await.unwrap().name,
        "example.com"
    );
    assert_eq!(
        cloudflare.zone_for("api.example.com").await.unwrap().name,
        "example.com"
    );
    assert_eq!(
        cloudflare
            .zone_for("a.b.deep.example.org")
            .await
            .unwrap()
            .name,
        "deep.example.org"
    );
    match cloudflare.zone_for("example.net").await {
        Err(CloudflareError::NoZone(domain)) => assert_eq!(domain, "example.net"),
        other => panic!("expected NoZone, got {other:?}"),
    }
}

#[tokio::test]
async fn txt_records_are_created_listed_and_deleted_by_id() {
    let fake = FakeCloudflare::start(&["example.com"], None).await;
    let cloudflare = client(&fake, TOKEN);
    let zone = cloudflare.zone_for("example.com").await.unwrap();
    let name = "_acme-challenge.example.com";
    let first = cloudflare.create_txt(&zone, name, "value-1").await.unwrap();
    let second = cloudflare.create_txt(&zone, name, "value-2").await.unwrap();
    assert_ne!(first, second);
    let mut listed = cloudflare.txt_records(&zone, name).await.unwrap();
    listed.sort();
    assert_eq!(listed, [first.clone(), second.clone()]);

    cloudflare.delete_record(&zone, &first).await.unwrap();
    assert_eq!(fake.records(), [(name.to_owned(), "value-2".to_owned())]);
    cloudflare.delete_record(&zone, &second).await.unwrap();
    assert!(fake.records().is_empty());
}

#[tokio::test]
async fn api_errors_explain_the_step_without_the_token() {
    let fake = FakeCloudflare::start(&["example.com"], None).await;
    let rejected = client(&fake, "wrong-secret-token");
    let error = rejected
        .zone_for("example.com")
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("zone lookup"), "{error}");
    assert!(error.contains("Authentication error"), "{error}");
    assert!(
        !error.contains("wrong-secret-token"),
        "the token leaked: {error}"
    );
    assert_eq!(fake.state.unauthorized.load(Ordering::SeqCst), 1);

    let cloudflare = client(&fake, TOKEN);
    let zone = cloudflare.zone_for("example.com").await.unwrap();
    let error = cloudflare
        .delete_record(&zone, "missing")
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("TXT record deletion") && error.contains("404"),
        "{error}"
    );
}
