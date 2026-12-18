//! Smooth weighted round-robin over the highest available replica tier of a route or of a
//! named middleware.
//!
//! The algorithm is nginx's: every eligible replica's current weight grows by its weight,
//! the largest is chosen and gives back the tier's total. Each cycle of total-weight picks
//! hits every replica in proportion, without bursts.

use crate::routing::{ReplicaIndex, Snapshot, Tier};
use std::collections::{HashMap, HashSet};

/// What a rotation balances across.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RotationKey<'a> {
    /// A route's replica tiers, by route ID.
    Route(&'a str),
    /// A named middleware's provider tiers, by provider service ID and middleware name.
    Middleware { provider: &'a str, name: &'a str },
}

/// Per-worker rotation state. Keyed by route or by (provider, middleware name), then tier
/// priority and replica IDs rather than snapshot positions, so a configuration reload
/// continues each rotation.
#[derive(Default)]
pub struct Balancer {
    /// The newest snapshot revision the state was pruned against.
    revision: Option<i64>,
    routes: HashMap<Box<str>, Rotation>,
    /// By provider service ID, then middleware name. Lookups borrow `&str` at each level,
    /// so a pick allocates only when a rotation is first created.
    middleware: HashMap<Box<str>, HashMap<Box<str>, Rotation>>,
}

#[derive(Default)]
struct Rotation {
    /// Current weights by tier priority, then replica ID.
    tiers: HashMap<i32, HashMap<Box<str>, i64>>,
    /// The priority of the tier the last pick came from.
    serving: Option<i32>,
}

/// The chosen replica, and whether this pick moved the rotation to another tier.
pub struct Pick {
    pub replica: ReplicaIndex,
    pub change: Option<TierChange>,
}

/// A change of the tier serving a route or a named middleware on this worker; reported
/// once per change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TierChange {
    /// Requests went to a tier below the highest one.
    Fallback { tier: i32, preferred: i32 },
    /// Requests are back on the highest tier.
    Recovered { tier: i32 },
}

impl Balancer {
    /// Chooses a replica of `snapshot` from the highest tier of `tiers` with an eligible
    /// replica, continuing the rotation `key` names.
    pub fn pick(
        &mut self,
        snapshot: &Snapshot,
        key: RotationKey<'_>,
        tiers: &[Tier],
        mut eligible: impl FnMut(ReplicaIndex) -> bool,
    ) -> Option<Pick> {
        if self.revision.is_none_or(|seen| seen < snapshot.revision) {
            self.prune(snapshot);
        }
        let preferred = tiers.first()?.priority();
        let rotation = self.rotation(key);
        for tier in tiers {
            let currents = rotation.tiers.entry(tier.priority()).or_default();
            let mut total = 0;
            let mut best: Option<(ReplicaIndex, i64)> = None;
            for &index in tier.replicas() {
                if !eligible(index) {
                    continue;
                }
                let replica = snapshot.replica(index);
                if !currents.contains_key(&*replica.id) {
                    currents.insert(replica.id.clone(), 0);
                }
                let current = currents.get_mut(&*replica.id).expect("inserted above");
                *current += i64::from(replica.weight);
                total += i64::from(replica.weight);
                if best.is_none_or(|(_, leader)| *current > leader) {
                    best = Some((index, *current));
                }
            }
            if let Some((index, _)) = best {
                *currents
                    .get_mut(&*snapshot.replica(index).id)
                    .expect("tracked above") -= total;
                let tier = tier.priority();
                let previous = rotation.serving.replace(tier);
                let change = match previous {
                    Some(previous) if previous == tier => None,
                    _ if tier != preferred => Some(TierChange::Fallback { tier, preferred }),
                    Some(_) => Some(TierChange::Recovered { tier }),
                    None => None,
                };
                return Some(Pick {
                    replica: index,
                    change,
                });
            }
        }
        None
    }

    /// The rotation `key` names, created on first use.
    fn rotation(&mut self, key: RotationKey<'_>) -> &mut Rotation {
        match key {
            RotationKey::Route(route) => {
                if !self.routes.contains_key(route) {
                    self.routes.insert(route.into(), Rotation::default());
                }
                self.routes.get_mut(route).expect("inserted above")
            }
            RotationKey::Middleware { provider, name } => {
                if !self.middleware.contains_key(provider) {
                    self.middleware.insert(provider.into(), HashMap::new());
                }
                let names = self.middleware.get_mut(provider).expect("inserted above");
                if !names.contains_key(name) {
                    names.insert(name.into(), Rotation::default());
                }
                names.get_mut(name).expect("inserted above")
            }
        }
    }

    /// Drops rotation state for routes, named middleware, tiers, and replicas the snapshot
    /// no longer has.
    fn prune(&mut self, snapshot: &Snapshot) {
        self.revision = Some(snapshot.revision);
        let live: HashSet<(RotationKey<'_>, i32, &str)> = snapshot.tier_members().collect();
        let keep = |key: RotationKey<'_>, rotation: &mut Rotation| {
            rotation.tiers.retain(|&priority, currents| {
                currents.retain(|replica, _| live.contains(&(key, priority, &**replica)));
                !currents.is_empty()
            });
            !rotation.tiers.is_empty()
        };
        self.routes
            .retain(|route, rotation| keep(RotationKey::Route(route), rotation));
        self.middleware.retain(|provider, names| {
            names.retain(|name, rotation| {
                keep(RotationKey::Middleware { provider, name }, rotation)
            });
            !names.is_empty()
        });
    }

    #[cfg(test)]
    fn tracked_replicas(&self) -> usize {
        let middleware = self.middleware.values().flat_map(HashMap::values);
        self.routes
            .values()
            .chain(middleware)
            .flat_map(|rotation| rotation.tiers.values())
            .map(HashMap::len)
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routing::{ReplicaIndex, SelectedRoute, Snapshot};
    use hyper::Request;
    use std::{collections::HashMap, sync::Arc};
    use vanguard_postgres::{
        models::{replica_group_memberships, replica_groups, replicas},
        routing::SnapshotRows,
    };

    /// One route `/r` with replicas `(id, weight, group priority)`.
    fn snapshot(revision: i64, replicas: &[(&str, i32, i32)]) -> Arc<Snapshot> {
        let mut rows = SnapshotRows {
            revision,
            services: vec![crate::fixtures::service()],
            routes: vec![vanguard_postgres::models::routes::Model {
                id: "r".into(),
                path_prefix: Some("/r".into()),
                ..crate::fixtures::route()
            }],
            signing_key: Some(crate::fixtures::signing_key_row()),
            ..Default::default()
        };
        for &(id, weight, priority) in replicas {
            let group = format!("g{priority}");
            if !rows.replica_groups.iter().any(|g| g.id == group) {
                rows.replica_groups.push(replica_groups::Model {
                    id: group.clone(),
                    service_id: "service".into(),
                    route_id: "r".into(),
                    name: group.clone(),
                    priority,
                });
            }
            rows.replicas.push(replicas::Model {
                readiness_path: None,
                service_id: "service".into(),
                id: id.into(),
                ip: None,
                url: "http://10.0.0.1:80/".into(),
                weight,
                ..crate::fixtures::replica()
            });
            rows.memberships.push(replica_group_memberships::Model {
                service_id: "service".into(),
                replica_id: id.into(),
                replica_group_id: group,
            });
        }
        Arc::new(Snapshot::compile(rows).unwrap())
    }

    fn route(snapshot: &Arc<Snapshot>) -> SelectedRoute {
        let (head, ()) = Request::builder().uri("/r").body(()).unwrap().into_parts();
        snapshot
            .select(
                &head,
                "192.0.2.1".parse().unwrap(),
                crate::routing::Listener::Proxy,
            )
            .unwrap()
    }

    /// A pick for the route, as the `Balance` phase makes it.
    fn pick(
        balancer: &mut Balancer,
        route: &SelectedRoute,
        eligible: impl FnMut(ReplicaIndex) -> bool,
    ) -> Option<Pick> {
        balancer.pick(
            route.snapshot(),
            RotationKey::Route(route.matched().route_id),
            route.tiers(),
            eligible,
        )
    }

    fn picks(
        balancer: &mut Balancer,
        route: &SelectedRoute,
        count: usize,
        eligible: impl Fn(&str) -> bool,
    ) -> Vec<String> {
        (0..count)
            .map(|_| {
                let index = pick(balancer, route, |index: ReplicaIndex| {
                    eligible(&route.replica(index).id)
                })
                .expect("an eligible replica")
                .replica;
                route.replica(index).id.to_string()
            })
            .collect()
    }

    fn counts(picks: &[String]) -> HashMap<&str, usize> {
        let mut counts = HashMap::new();
        for pick in picks {
            *counts.entry(pick.as_str()).or_default() += 1;
        }
        counts
    }

    #[test]
    fn distributes_by_weight_in_every_cycle() {
        let snapshot = snapshot(1, &[("a", 1, 0), ("b", 3, 0)]);
        let route = route(&snapshot);
        let mut balancer = Balancer::default();
        for cycle in picks(&mut balancer, &route, 40, |_| true).chunks(4) {
            assert_eq!(
                counts(cycle),
                HashMap::from([("a", 1), ("b", 3)]),
                "{cycle:?}"
            );
        }
    }

    #[test]
    fn interleaves_instead_of_bursting() {
        let snapshot = snapshot(1, &[("a", 1, 0), ("b", 1, 0), ("c", 1, 0)]);
        let route = route(&snapshot);
        let picks = picks(&mut Balancer::default(), &route, 6, |_| true);
        assert_eq!(picks, ["a", "b", "c", "a", "b", "c"]);
    }

    #[test]
    fn uses_a_lower_tier_only_when_the_higher_one_has_no_eligible_replica() {
        let snapshot = snapshot(1, &[("primary", 1, 10), ("backup", 1, 0)]);
        let route = route(&snapshot);
        let mut balancer = Balancer::default();
        assert!(
            picks(&mut balancer, &route, 3, |_| true)
                .iter()
                .all(|p| p == "primary")
        );
        assert!(
            picks(&mut balancer, &route, 3, |id| id != "primary")
                .iter()
                .all(|p| p == "backup")
        );
        assert!(
            picks(&mut balancer, &route, 3, |_| true)
                .iter()
                .all(|p| p == "primary")
        );
        assert!(pick(&mut balancer, &route, |_| false).is_none());
    }

    #[test]
    fn reports_each_tier_fallback_and_recovery_once() {
        let snapshot = snapshot(1, &[("primary", 1, 10), ("backup", 1, 0)]);
        let route = route(&snapshot);
        let mut balancer = Balancer::default();
        let mut changes = |eligible: fn(&str) -> bool| -> Vec<Option<TierChange>> {
            (0..3)
                .map(|_| {
                    pick(&mut balancer, &route, |index| {
                        eligible(&route.replica(index).id)
                    })
                    .expect("an eligible replica")
                    .change
                })
                .collect()
        };
        assert_eq!(changes(|_| true), [None, None, None]);
        assert_eq!(
            changes(|id| id != "primary"),
            [
                Some(TierChange::Fallback {
                    tier: 0,
                    preferred: 10
                }),
                None,
                None
            ]
        );
        assert_eq!(
            changes(|_| true),
            [Some(TierChange::Recovered { tier: 10 }), None, None]
        );
    }

    #[test]
    fn skipping_an_ineligible_replica_keeps_the_others_in_proportion() {
        let snapshot = snapshot(1, &[("a", 1, 0), ("b", 2, 0), ("down", 5, 0)]);
        let route = route(&snapshot);
        let mut balancer = Balancer::default();
        for cycle in picks(&mut balancer, &route, 30, |id| id != "down").chunks(3) {
            assert_eq!(
                counts(cycle),
                HashMap::from([("a", 1), ("b", 2)]),
                "{cycle:?}"
            );
        }
    }

    /// Route `/r` over replicas `(id, weight)` in group `g0`. When `provides`, the service
    /// also provides `auth` from group `g0`, and the route's chain calls it.
    fn provider_snapshot(revision: i64, replicas: &[(&str, i32)], provides: bool) -> Arc<Snapshot> {
        let mut rows = SnapshotRows {
            revision,
            services: vec![crate::fixtures::service()],
            routes: vec![vanguard_postgres::models::routes::Model {
                id: "r".into(),
                path_prefix: Some("/r".into()),
                ..crate::fixtures::route()
            }],
            replica_groups: vec![replica_groups::Model {
                id: "g0".into(),
                service_id: "service".into(),
                route_id: "r".into(),
                name: "g0".into(),
                priority: 0,
            }],
            signing_key: Some(crate::fixtures::signing_key_row()),
            ..Default::default()
        };
        for &(id, weight) in replicas {
            rows.replicas.push(replicas::Model {
                readiness_path: None,
                id: id.into(),
                url: "http://10.0.0.1:80/".into(),
                weight,
                groups: vec!["g0".into()],
                ..crate::fixtures::replica()
            });
            rows.memberships.push(replica_group_memberships::Model {
                service_id: "service".into(),
                replica_id: id.into(),
                replica_group_id: "g0".into(),
            });
        }
        let rules = if provides {
            let mut auth = crate::middleware::testing::declaration("auth", 1000, &[]);
            auth["replica_groups"] = serde_json::json!([{"name": "g0", "priority": 0}]);
            serde_json::json!({"middleware": ["auth"], "provided_middleware": [auth]})
        } else {
            serde_json::json!({})
        };
        rows.current_versions
            .push(crate::middleware::testing::version("service", rules));
        Arc::new(Snapshot::compile(rows).unwrap())
    }

    /// Picks for `auth`, as its callbacks make them.
    fn middleware_picks(
        balancer: &mut Balancer,
        snapshot: &Arc<Snapshot>,
        count: usize,
    ) -> Vec<String> {
        let route = route(snapshot);
        let crate::routing::MiddlewareChain::Ready(chain) = route.matched().middleware else {
            panic!("auth is provided");
        };
        let auth = snapshot.named_middleware(chain[0]);
        let key = RotationKey::Middleware {
            provider: "service",
            name: &auth.name,
        };
        (0..count)
            .map(|_| {
                let pick = balancer
                    .pick(snapshot, key, &auth.tiers, |_| true)
                    .expect("an eligible replica");
                snapshot.replica(pick.replica).id.to_string()
            })
            .collect()
    }

    #[test]
    fn a_middleware_rotation_is_independent_of_a_route_over_the_same_replicas() {
        let snapshot = provider_snapshot(1, &[("a", 1), ("b", 1)], true);
        let route = route(&snapshot);
        let mut balancer = Balancer::default();
        assert_eq!(picks(&mut balancer, &route, 1, |_| true), ["a"]);
        assert_eq!(middleware_picks(&mut balancer, &snapshot, 1), ["a"]);
        assert_eq!(picks(&mut balancer, &route, 1, |_| true), ["b"]);
        assert_eq!(middleware_picks(&mut balancer, &snapshot, 1), ["b"]);
    }

    #[test]
    fn callbacks_are_distributed_by_weight_in_every_cycle() {
        let snapshot = provider_snapshot(1, &[("a", 1), ("b", 3)], true);
        let mut balancer = Balancer::default();
        for cycle in middleware_picks(&mut balancer, &snapshot, 40).chunks(4) {
            assert_eq!(
                counts(cycle),
                HashMap::from([("a", 1), ("b", 3)]),
                "{cycle:?}"
            );
        }
    }

    #[test]
    fn a_provider_version_without_the_name_drops_its_rotation() {
        let mut balancer = Balancer::default();
        let first = provider_snapshot(1, &[("a", 1), ("b", 1)], true);
        middleware_picks(&mut balancer, &first, 2);
        picks(&mut balancer, &route(&first), 1, |_| true);
        // Both rotations track both replicas.
        assert_eq!(balancer.tracked_replicas(), 4);

        let shrunk = provider_snapshot(2, &[("a", 1)], true);
        middleware_picks(&mut balancer, &shrunk, 1);
        assert_eq!(balancer.middleware["service"]["auth"].tiers[&0].len(), 1);

        // The provider's next version no longer provides `auth`; the route rotation stays.
        let released = provider_snapshot(3, &[("a", 1)], false);
        picks(&mut balancer, &route(&released), 1, |_| true);
        assert!(balancer.middleware.is_empty());
        assert_eq!(balancer.tracked_replicas(), 1);
    }

    #[test]
    fn a_reload_continues_the_rotation_and_forgets_removed_replicas() {
        let mut balancer = Balancer::default();
        let first = snapshot(1, &[("a", 1, 0), ("b", 1, 0)]);
        assert_eq!(picks(&mut balancer, &route(&first), 1, |_| true), ["a"]);

        let reloaded = snapshot(2, &[("a", 1, 0), ("b", 1, 0)]);
        assert_eq!(picks(&mut balancer, &route(&reloaded), 1, |_| true), ["b"]);

        let shrunk = snapshot(3, &[("b", 1, 0)]);
        picks(&mut balancer, &route(&shrunk), 1, |_| true);
        assert_eq!(balancer.tracked_replicas(), 1);
    }
}
