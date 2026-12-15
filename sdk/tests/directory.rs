//! The proxy directory against a fake admin API.

mod support;

use std::{collections::HashSet, net::SocketAddr, time::Duration};
use support::{FakeAdmin, instance, options};
use vanguard_sdk::{DirectoryOptions, DiscoveryError, ProxyDirectory};

fn addr(port: u16) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, 1], port))
}

async fn picked_ids(directory: &ProxyDirectory, picks: usize) -> HashSet<String> {
    let mut ids = HashSet::new();
    for _ in 0..picks {
        ids.insert(directory.pick().await.unwrap().id.unwrap());
    }
    ids
}

fn regions() -> Vec<serde_json::Value> {
    vec![
        instance("west-1", "us-west", addr(1)),
        instance("west-2", "us-west", addr(2)),
        instance("east-1", "us-east", addr(3)),
        instance("asia-1", "asia", addr(4)),
    ]
}

#[tokio::test]
async fn picks_stay_in_the_callers_region_and_spread_across_it() {
    let admin = FakeAdmin::start(regions()).await;
    let directory = ProxyDirectory::new(&admin.url, options(Some("us-west"))).unwrap();
    let ids = picked_ids(&directory, 60).await;
    assert_eq!(ids, HashSet::from(["west-1".into(), "west-2".into()]));
    let target = directory.pick().await.unwrap();
    assert_eq!(target.region.as_deref(), Some("us-west"));
    assert!(target.authority.starts_with("10.0.0.1:"));
}

#[tokio::test]
async fn an_empty_region_falls_back_to_the_configured_order_then_the_rest() {
    let admin = FakeAdmin::start(regions()).await;
    let ordered = ProxyDirectory::new(
        &admin.url,
        DirectoryOptions {
            region_order: vec!["us-east".into()],
            ..options(Some("eu-west"))
        },
    )
    .unwrap();
    assert_eq!(
        picked_ids(&ordered, 30).await,
        HashSet::from(["east-1".into()])
    );

    let unordered = ProxyDirectory::new(&admin.url, options(Some("eu-west"))).unwrap();
    assert_eq!(
        picked_ids(&unordered, 120).await.len(),
        4,
        "every other region"
    );
}

#[tokio::test]
async fn the_list_is_fetched_once_per_interval_and_revalidated() {
    let admin = FakeAdmin::start(regions()).await;
    let directory = ProxyDirectory::new(&admin.url, options(Some("us-west"))).unwrap();
    for _ in 0..20 {
        directory.pick().await.unwrap();
    }
    assert_eq!(admin.requests(), 1, "fresh list: no refresh");
    tokio::time::sleep(Duration::from_millis(300)).await;
    directory.pick().await.unwrap();
    assert_eq!(admin.requests(), 2, "a stale list refreshes on use");
    assert_eq!(
        admin
            .state
            .not_modified
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
}

#[tokio::test]
async fn a_failed_refresh_keeps_the_cached_list_and_backs_off() {
    let admin = FakeAdmin::start(regions()).await;
    let directory = ProxyDirectory::new(&admin.url, options(Some("us-east"))).unwrap();
    assert_eq!(
        directory.pick().await.unwrap().id.as_deref(),
        Some("east-1")
    );
    admin
        .state
        .failing
        .store(true, std::sync::atomic::Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(300)).await;
    for _ in 0..10 {
        assert_eq!(
            directory.pick().await.unwrap().id.as_deref(),
            Some("east-1")
        );
    }
    assert_eq!(admin.requests(), 2, "one failed refresh, then back-off");
}

#[tokio::test]
async fn a_cold_start_without_admin_uses_the_fallback() {
    let closed = support::refusing_address().await;
    let url = format!("http://{closed}");
    let with_fallback = ProxyDirectory::new(
        &url,
        DirectoryOptions {
            fallback: Some("proxy.railway.internal:8000".into()),
            ..options(Some("us-west"))
        },
    )
    .unwrap();
    let target = with_fallback.pick().await.unwrap();
    assert_eq!(target.id, None);
    assert_eq!(target.authority, "proxy.railway.internal:8000");

    let without = ProxyDirectory::new(&url, options(Some("us-west"))).unwrap();
    assert!(matches!(
        without.pick().await,
        Err(DiscoveryError::NoInstance)
    ));
}

#[tokio::test]
async fn a_reported_failure_skips_the_instance_and_refreshes_early() {
    let admin = FakeAdmin::start(regions()).await;
    let directory = ProxyDirectory::new(
        &admin.url,
        DirectoryOptions {
            refresh_interval: Duration::from_secs(60),
            ..options(Some("us-west"))
        },
    )
    .unwrap();
    let failed = loop {
        let target = directory.pick().await.unwrap();
        if target.id.as_deref() == Some("west-1") {
            break target;
        }
    };
    directory.report_failure(&failed);
    assert_eq!(
        picked_ids(&directory, 30).await,
        HashSet::from(["west-2".into()])
    );
    assert_eq!(admin.requests(), 1);

    // The list changed; the early refresh picks that up and keeps the skip.
    let mut changed = regions();
    changed.push(instance("west-3", "us-west", addr(5)));
    admin.set(changed);
    tokio::time::sleep(Duration::from_millis(80)).await;
    let ids = picked_ids(&directory, 60).await;
    assert_eq!(
        admin.requests(),
        2,
        "refreshed long before the 60 s interval"
    );
    assert_eq!(ids, HashSet::from(["west-2".into(), "west-3".into()]));
}

#[tokio::test]
async fn when_every_instance_is_skipped_one_is_still_offered() {
    let admin = FakeAdmin::start(vec![instance("only", "us-west", addr(1))]).await;
    let directory = ProxyDirectory::new(&admin.url, options(Some("us-west"))).unwrap();
    let target = directory.pick().await.unwrap();
    directory.report_failure(&target);
    assert_eq!(directory.pick().await.unwrap().id.as_deref(), Some("only"));
    let tried = vec!["only".to_owned()];
    assert!(matches!(
        directory.pick_except(&tried).await,
        Err(DiscoveryError::NoInstance)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_callers_share_one_refresh() {
    let admin = FakeAdmin::start(regions()).await;
    let directory = ProxyDirectory::new(&admin.url, options(Some("us-west"))).unwrap();
    let picks: Vec<_> = (0..50)
        .map(|_| {
            let directory = directory.clone();
            tokio::spawn(async move { directory.pick().await })
        })
        .collect();
    for pick in picks {
        assert!(pick.await.unwrap().is_ok());
    }
    assert_eq!(admin.requests(), 1);
}
