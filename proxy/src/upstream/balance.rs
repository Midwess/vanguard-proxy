//! Smooth weighted round-robin over a route's highest available replica tier.
//!
//! The algorithm is nginx's: every eligible replica's current weight grows by its weight,
//! the largest is chosen and gives back the tier's total. Each cycle of total-weight picks
//! hits every replica in proportion, without bursts.

use crate::routing::{ReplicaIndex, SelectedRoute, Snapshot};
use std::collections::{HashMap, HashSet};

/// Per-worker rotation state. Keyed by route, tier priority, and replica IDs rather than
/// snapshot positions, so a configuration reload continues each rotation.
#[derive(Default)]
pub struct Balancer {
    /// The newest snapshot revision the state was pruned against.
    revision: Option<i64>,
    routes: HashMap<Box<str>, RouteRotation>,
}

#[derive(Default)]
struct RouteRotation {
    /// Current weights by tier priority, then replica ID.
    tiers: HashMap<i32, HashMap<Box<str>, i64>>,
    /// The priority of the tier the last pick came from.
    serving: Option<i32>,
}

/// The chosen replica, and whether this pick moved the route to another tier.
pub struct Pick {
    pub replica: ReplicaIndex,
    pub change: Option<TierChange>,
}

/// A change of the tier serving a route on this worker; reported once per change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TierChange {
    /// Requests went to a tier below the route's highest one.
    Fallback { tier: i32, preferred: i32 },
    /// Requests are back on the route's highest tier.
    Recovered { tier: i32 },
}

impl Balancer {
    /// Chooses a replica from the highest tier with an eligible replica.
    pub fn pick(
        &mut self,
        route: &SelectedRoute,
        mut eligible: impl FnMut(ReplicaIndex) -> bool,
    ) -> Option<Pick> {
        if self.revision.is_none_or(|seen| seen < route.revision()) {
            self.prune(route.snapshot());
        }
        let route_id = route.matched().route_id;
        if !self.routes.contains_key(route_id) {
            self.routes
                .insert(route_id.into(), RouteRotation::default());
        }
        let rotation = self.routes.get_mut(route_id).expect("inserted above");
        let preferred = route.tiers().first()?.priority();
        for tier in route.tiers() {
            let currents = rotation.tiers.entry(tier.priority()).or_default();
            let mut total = 0;
            let mut best: Option<(ReplicaIndex, i64)> = None;
            for &index in tier.replicas() {
                if !eligible(index) {
                    continue;
                }
                let replica = route.replica(index);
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
                    .get_mut(&*route.replica(index).id)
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

    /// Drops rotation state for routes, tiers, and replicas the snapshot no longer has.
    fn prune(&mut self, snapshot: &Snapshot) {
        self.revision = Some(snapshot.revision);
        let live: HashSet<(&str, i32, &str)> = snapshot.tier_members().collect();
        self.routes.retain(|route, rotation| {
            rotation.tiers.retain(|&priority, currents| {
                currents.retain(|replica, _| live.contains(&(&**route, priority, &**replica)));
                !currents.is_empty()
            });
            !rotation.tiers.is_empty()
        });
    }

    #[cfg(test)]
    fn tracked_replicas(&self) -> usize {
        self.routes
            .values()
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

    fn picks(
        balancer: &mut Balancer,
        route: &SelectedRoute,
        count: usize,
        eligible: impl Fn(&str) -> bool,
    ) -> Vec<String> {
        (0..count)
            .map(|_| {
                let index = balancer
                    .pick(route, |index: ReplicaIndex| {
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
        assert!(balancer.pick(&route, |_| false).is_none());
    }

    #[test]
    fn reports_each_tier_fallback_and_recovery_once() {
        let snapshot = snapshot(1, &[("primary", 1, 10), ("backup", 1, 0)]);
        let route = route(&snapshot);
        let mut balancer = Balancer::default();
        let mut changes = |eligible: fn(&str) -> bool| -> Vec<Option<TierChange>> {
            (0..3)
                .map(|_| {
                    balancer
                        .pick(&route, |index| eligible(&route.replica(index).id))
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
