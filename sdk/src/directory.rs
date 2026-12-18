//! Finds Vanguard proxy instances for this client, by region.
//!
//! The directory caches the admin API's list of live proxy instances and refreshes it
//! during a pick once it is older than the refresh interval (30 s ±10%), so nothing runs
//! in the background. Only one caller refreshes at a time; the others keep using the
//! cached list. A failed refresh keeps the list and backs off.
//!
//! Picks prefer the caller's region, then the regions in the configured order, then the
//! remaining regions, and choose at random within that tier. An instance that refused a
//! connection is skipped for 30 s, and the failure brings the next refresh forward
//! (at most every 2 s), because a refused connection usually means the list is stale.

use http_body_util::{BodyExt, Full};
use hyper::{
    Request, StatusCode, Uri,
    body::Bytes,
    header::{ETAG, IF_NONE_MATCH},
};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use serde::Deserialize;
use std::{
    env,
    net::{IpAddr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{Instant, timeout},
};

#[derive(Debug, thiserror::Error)]
pub enum DiscoveryError {
    #[error("invalid admin URL: {0}")]
    InvalidAdminUrl(String),
    #[error("no live proxy instance is known and no fallback is configured")]
    NoInstance,
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    /// The proxy accepted the request and then failed; it was not retried.
    #[error("request to proxy instance failed: {0}")]
    Request(#[source] hyper_util::client::legacy::Error),
    /// Every attempt failed to connect.
    #[error("could not connect to any of {attempts} proxy instances: {last}")]
    Unreachable {
        attempts: usize,
        #[source]
        last: hyper_util::client::legacy::Error,
    },
}

/// How the directory chooses and refreshes proxy instances.
#[derive(Clone, Debug)]
pub struct DirectoryOptions {
    /// This client's region: `VANGUARD_REGION`, else `RAILWAY_REPLICA_REGION`.
    pub region: Option<String>,
    /// Regions to try, in order, when this client's region has no live instance:
    /// `VANGUARD_REGION_ORDER`, comma separated. Unlisted regions come last.
    pub region_order: Vec<String>,
    /// `host:port` to use when no instance is known, such as Railway's DNS name for the
    /// proxy service (`VANGUARD_PROXY_FALLBACK`).
    pub fallback: Option<String>,
    /// How long a fetched list is used before a pick refreshes it (±10%).
    pub refresh_interval: Duration,
    /// The shortest gap between refreshes caused by failures, and the first back-off.
    pub retry_spacing: Duration,
    /// The longest back-off after repeated failed refreshes.
    pub max_backoff: Duration,
    /// How long an instance that refused a connection is skipped.
    pub skip_for: Duration,
    /// How long a refresh may take.
    pub fetch_timeout: Duration,
    /// How long connecting to a proxy instance may take before trying another.
    pub connect_timeout: Duration,
}

impl Default for DirectoryOptions {
    fn default() -> Self {
        Self {
            region: None,
            region_order: Vec::new(),
            fallback: None,
            refresh_interval: Duration::from_secs(30),
            retry_spacing: Duration::from_secs(2),
            max_backoff: Duration::from_secs(30),
            skip_for: Duration::from_secs(30),
            fetch_timeout: Duration::from_millis(500),
            connect_timeout: Duration::from_secs(1),
        }
    }
}

impl DirectoryOptions {
    /// The defaults, with the region, region order, and fallback from the environment.
    pub fn from_env() -> Self {
        let value = |name: &str| env::var(name).ok().filter(|value| !value.trim().is_empty());
        Self {
            region: value("VANGUARD_REGION").or_else(|| value("RAILWAY_REPLICA_REGION")),
            region_order: value("VANGUARD_REGION_ORDER")
                .map(|order| {
                    order
                        .split(',')
                        .map(str::trim)
                        .filter(|region| !region.is_empty())
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default(),
            fallback: value("VANGUARD_PROXY_FALLBACK"),
            ..Self::default()
        }
    }
}

/// One proxy instance to send a request to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProxyTarget {
    /// The registry ID; `None` for the configured fallback.
    pub id: Option<String>,
    pub region: Option<String>,
    /// `host:port` of the cleartext listener, IPv6 in brackets.
    pub authority: String,
    /// `host:port` of the HTTPS listener, when the instance has one.
    pub https_authority: Option<String>,
}

/// A shared handle; clones use the same cache.
#[derive(Clone)]
pub struct ProxyDirectory {
    shared: Arc<Shared>,
}

struct Shared {
    instances_url: String,
    client: Client<HttpConnector, Full<Bytes>>,
    options: DirectoryOptions,
    /// The latest list. Published by the refreshing caller, read by every pick.
    view: watch::Sender<Option<Arc<View>>>,
    /// Set by the one caller refreshing. Acquired with compare-exchange and released by
    /// `Refreshing::drop`, also when that caller is cancelled.
    refreshing: AtomicBool,
    /// Set while selections use the configured fallback. Shared by directory clones.
    using_fallback: AtomicBool,
    // Milliseconds since `epoch`. Each is an independent value: `Relaxed`.
    refresh_at: AtomicU64,
    last_attempt: AtomicU64,
    failures: AtomicU32,
    epoch: Instant,
}

struct View {
    tag: Option<String>,
    instances: Vec<Entry>,
    /// Indices into `instances`, best tier first; no tier is empty.
    tiers: Vec<Vec<usize>>,
}

struct Entry {
    target: ProxyTarget,
    /// Skipped until this time (milliseconds since `epoch`); carried into the next view.
    skip_until: AtomicU64,
}

#[derive(Deserialize)]
struct Listing {
    data: Vec<Listed>,
}

#[derive(Deserialize)]
struct Listed {
    id: String,
    region: String,
    address: IpAddr,
    http_port: u16,
    https_port: Option<u16>,
}

enum Fetched {
    Unchanged,
    Changed {
        tag: Option<String>,
        listing: Listing,
    },
}

impl ProxyDirectory {
    /// A directory over the admin API at `admin_url`, such as `http://vanguard-admin:8001`.
    pub fn new(admin_url: &str, options: DirectoryOptions) -> Result<Self, DiscoveryError> {
        let base = admin_url.trim_end_matches('/');
        let uri: Uri = base
            .parse()
            .map_err(|_| DiscoveryError::InvalidAdminUrl(admin_url.to_owned()))?;
        if uri.scheme_str() != Some("http") || uri.authority().is_none() {
            return Err(DiscoveryError::InvalidAdminUrl(admin_url.to_owned()));
        }
        let mut connector = HttpConnector::new();
        connector.set_connect_timeout(Some(options.fetch_timeout));
        let (view, _) = watch::channel(None);
        Ok(Self {
            shared: Arc::new(Shared {
                instances_url: format!("{base}/proxy-instances"),
                client: Client::builder(TokioExecutor::new()).build(connector),
                options,
                view,
                refreshing: AtomicBool::new(false),
                using_fallback: AtomicBool::new(false),
                refresh_at: AtomicU64::new(0),
                last_attempt: AtomicU64::new(0),
                failures: AtomicU32::new(0),
                epoch: Instant::now(),
            }),
        })
    }

    pub fn options(&self) -> &DirectoryOptions {
        &self.shared.options
    }

    /// An instance for the next request, refreshing the list first when it is due.
    pub async fn pick(&self) -> Result<ProxyTarget, DiscoveryError> {
        self.pick_except(&[]).await
    }

    /// Like [`pick`](Self::pick), avoiding the instances in `tried` (by ID) when any other
    /// instance is known.
    pub async fn pick_except(&self, tried: &[String]) -> Result<ProxyTarget, DiscoveryError> {
        self.refresh_if_due().await;
        let view = self.shared.view.borrow().clone();
        let now = self.shared.now();
        if let Some(target) = view.and_then(|view| view.choose(now, tried)) {
            self.selected_discovered_proxy();
            log::debug!(event = "sdk.proxy_found", id = target.id.as_deref(), region = target.region.as_deref(), authority = target.authority.as_str(); "selected a live proxy instance");
            return Ok(target);
        }
        self.fallback().ok_or(DiscoveryError::NoInstance)
    }

    /// Every instance in the best tier that has any, for clients that balance over a set,
    /// or the fallback.
    pub async fn best_tier(&self) -> Vec<ProxyTarget> {
        self.refresh_if_due().await;
        let view = self.shared.view.borrow().clone();
        match view
            .as_ref()
            .and_then(|view| view.tiers.first().map(|tier| (view, tier)))
        {
            Some((view, tier)) => {
                self.selected_discovered_proxy();
                tier.iter()
                    .map(|&index| view.instances[index].target.clone())
                    .collect()
            }
            None => self.fallback().into_iter().collect(),
        }
    }

    /// Records that connecting to `target` failed before any request bytes were sent: it
    /// is skipped for a while, and the list is refreshed early.
    pub fn report_failure(&self, target: &ProxyTarget) {
        let shared = &self.shared;
        let now = shared.now();
        let skip_ms = millis(shared.options.skip_for);
        let newly_skipped = target.id.as_ref().is_some_and(|id| {
            let view = shared.view.borrow();
            view.as_ref()
                .and_then(|view| {
                    view.instances
                        .iter()
                        .find(|entry| entry.target.id.as_ref() == Some(id))
                })
                .is_some_and(|entry| entry.skip_until.swap(now + skip_ms, Ordering::Relaxed) <= now)
        });
        let earliest =
            shared.last_attempt.load(Ordering::Relaxed) + millis(shared.options.retry_spacing);
        shared
            .refresh_at
            .fetch_min(earliest.max(now), Ordering::Relaxed);
        if newly_skipped {
            log::warn!(event = "sdk.proxy_connect_failed", id = target.id.as_deref(), region = target.region.as_deref(), skip_ms = skip_ms; "could not connect to a Vanguard proxy and marked it temporarily unavailable");
        } else {
            log::debug!(event = "sdk.proxy_connect_failed", id = target.id.as_deref(); "could not connect to a Vanguard proxy");
        }
    }

    fn fallback(&self) -> Option<ProxyTarget> {
        let Some(authority) = &self.shared.options.fallback else {
            log::debug!(event = "sdk.proxy_unavailable"; "no usable proxy instance or configured fallback");
            return None;
        };
        let using_fallback = &self.shared.using_fallback;
        if !using_fallback.load(Ordering::Relaxed) && !using_fallback.swap(true, Ordering::Relaxed)
        {
            log::warn!(event = "sdk.proxy_fallback"; "using the configured Vanguard proxy fallback");
        }
        Some(ProxyTarget {
            id: None,
            region: None,
            authority: authority.clone(),
            https_authority: None,
        })
    }

    fn selected_discovered_proxy(&self) {
        let using_fallback = &self.shared.using_fallback;
        if using_fallback.load(Ordering::Relaxed) && using_fallback.swap(false, Ordering::Relaxed) {
            log::info!(event = "sdk.proxy_fallback_recovered"; "resumed using discovered Vanguard proxy instances");
        }
    }

    async fn refresh_if_due(&self) {
        let shared = &self.shared;
        let cached = shared.view.borrow().is_some();
        if cached && shared.now() < shared.refresh_at.load(Ordering::Relaxed) {
            return;
        }
        let Some(_refreshing) = Refreshing::acquire(&shared.refreshing) else {
            // Another caller is refreshing; use the cached list, or wait for the first.
            if !cached {
                let mut views = shared.view.subscribe();
                let _ = timeout(
                    shared.options.fetch_timeout,
                    views.wait_for(Option::is_some),
                )
                .await;
            }
            return;
        };
        let now = shared.now();
        shared.last_attempt.store(now, Ordering::Relaxed);
        let previous = shared.view.borrow().clone();
        let tag = previous.as_ref().and_then(|view| view.tag.clone());
        let fetched = timeout(shared.options.fetch_timeout, shared.fetch(tag.as_deref()))
            .await
            .unwrap_or(Err("timeout"));
        match fetched {
            Ok(fetched) => {
                if let Fetched::Changed { tag, listing } = fetched {
                    let instances = listing.data.len();
                    let view = View::new(tag, listing, &shared.options, previous.as_deref());
                    shared.view.send_replace(Some(Arc::new(view)));
                    log::info!(event = "sdk.proxy_list_refreshed", instances = instances; "refreshed the live proxy instance list");
                } else {
                    log::debug!(event = "sdk.proxy_list_unchanged"; "the live proxy instance list is unchanged");
                }
                shared.failures.store(0, Ordering::Relaxed);
                let interval = shared
                    .options
                    .refresh_interval
                    .mul_f64(0.9 + 0.2 * fastrand::f64());
                shared
                    .refresh_at
                    .store(now + millis(interval), Ordering::Relaxed);
            }
            Err(kind) => {
                let failures = shared.failures.fetch_add(1, Ordering::Relaxed).min(16);
                let backoff = shared
                    .options
                    .retry_spacing
                    .saturating_mul(1 << failures)
                    .min(shared.options.max_backoff);
                shared
                    .refresh_at
                    .store(now + millis(backoff), Ordering::Relaxed);
                log::warn!(event = "sdk.proxy_list_refresh_failed", kind = kind, cached_instances = previous.as_ref().map_or(0, |view| view.instances.len()), retry_in_ms = millis(backoff); "could not refresh the live proxy instance list");
            }
        }
    }
}

impl Shared {
    fn now(&self) -> u64 {
        millis(self.epoch.elapsed())
    }

    async fn fetch(&self, tag: Option<&str>) -> Result<Fetched, &'static str> {
        let mut request = Request::get(&self.instances_url);
        if let Some(tag) = tag {
            request = request.header(IF_NONE_MATCH, tag);
        }
        let request = request
            .body(Full::new(Bytes::new()))
            .map_err(|_| "invalid_request")?;
        let response = self
            .client
            .request(request)
            .await
            .map_err(|_| "transport")?;
        match response.status() {
            StatusCode::NOT_MODIFIED => Ok(Fetched::Unchanged),
            StatusCode::OK => {
                let tag = response
                    .headers()
                    .get(ETAG)
                    .and_then(|tag| tag.to_str().ok())
                    .map(str::to_owned);
                let body = response
                    .into_body()
                    .collect()
                    .await
                    .map_err(|_| "transport")?
                    .to_bytes();
                let listing = serde_json::from_slice(&body).map_err(|_| "invalid_listing")?;
                Ok(Fetched::Changed { tag, listing })
            }
            _ => Err("unexpected_status"),
        }
    }
}

impl View {
    fn new(
        tag: Option<String>,
        listing: Listing,
        options: &DirectoryOptions,
        previous: Option<&View>,
    ) -> Self {
        let instances: Vec<Entry> = listing
            .data
            .into_iter()
            .map(|listed| {
                let skip_until = previous
                    .and_then(|view| {
                        view.instances
                            .iter()
                            .find(|entry| entry.target.id.as_deref() == Some(&listed.id))
                    })
                    .map_or(0, |entry| entry.skip_until.load(Ordering::Relaxed));
                Entry {
                    target: ProxyTarget {
                        authority: SocketAddr::new(listed.address, listed.http_port).to_string(),
                        https_authority: listed
                            .https_port
                            .map(|port| SocketAddr::new(listed.address, port).to_string()),
                        id: Some(listed.id),
                        region: Some(listed.region),
                    },
                    skip_until: AtomicU64::new(skip_until),
                }
            })
            .collect();
        let mut order: Vec<&str> = options.region.iter().map(String::as_str).collect();
        for region in &options.region_order {
            if !order.contains(&region.as_str()) {
                order.push(region);
            }
        }
        let tier_of = |entry: &Entry| {
            let region = entry.target.region.as_deref();
            order
                .iter()
                .position(|preferred| Some(*preferred) == region)
                .unwrap_or(order.len())
        };
        let mut tiers = vec![Vec::new(); order.len() + 1];
        for (index, entry) in instances.iter().enumerate() {
            tiers[tier_of(entry)].push(index);
        }
        tiers.retain(|tier| !tier.is_empty());
        Self {
            tag,
            instances,
            tiers,
        }
    }

    /// A random instance from the best tier that has one not skipped and not tried; when
    /// every untried instance is skipped, any untried instance rather than none.
    fn choose(&self, now: u64, tried: &[String]) -> Option<ProxyTarget> {
        let untried = |index: &&usize| {
            let id = self.instances[**index].target.id.as_ref();
            !tried.iter().any(|tried| Some(tried) == id)
        };
        let ready =
            |index: &&usize| self.instances[**index].skip_until.load(Ordering::Relaxed) <= now;
        self.tiers
            .iter()
            .find_map(|tier| sample(tier.iter().filter(untried).filter(ready)))
            .or_else(|| sample(self.tiers.iter().flatten().filter(untried)))
            .map(|index| self.instances[index].target.clone())
    }
}

/// One element chosen uniformly at random, without collecting (reservoir sampling).
fn sample<'a>(candidates: impl Iterator<Item = &'a usize>) -> Option<usize> {
    let mut chosen = None;
    for (seen, &candidate) in candidates.enumerate() {
        if fastrand::usize(..=seen) == 0 {
            chosen = Some(candidate);
        }
    }
    chosen
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Holds the right to refresh; released on drop, including when the caller is cancelled.
struct Refreshing<'a>(&'a AtomicBool);

impl<'a> Refreshing<'a> {
    fn acquire(flag: &'a AtomicBool) -> Option<Self> {
        // Acquire pairs with the Release in `drop`: the next refresher starts after the
        // previous one's writes.
        flag.compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .ok()
            .map(|_| Self(flag))
    }
}

impl Drop for Refreshing<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}
