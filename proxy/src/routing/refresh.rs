use super::Snapshot;
use std::{io, sync::Arc, time::Duration};
use tokio::sync::watch;
use tokio::time::{self, MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use vanguard_config::DatabaseConfig;
use vanguard_postgres::routing::{Changes, Reader};

const RECHECK: Duration = Duration::from_secs(5);

pub struct Reload {
    reader: Reader,
    changes: Option<Changes>,
    groups: Box<[String]>,
}

impl Reload {
    #[allow(dead_code)]
    pub async fn start(config: &DatabaseConfig) -> io::Result<(Snapshot, Self)> {
        Self::start_with_groups(config, &["proxy".to_owned(), "proxy_tls".to_owned()]).await
    }

    pub async fn start_with_groups(
        config: &DatabaseConfig,
        groups: &[String],
    ) -> io::Result<(Snapshot, Self)> {
        let reader = Reader::connect(config)
            .await
            .map_err(|_| io::Error::other("could not open the proxy configuration database"))?;
        // Subscribe before reading so commits during startup are queued for the next refresh.
        let changes = subscribe(&reader).await;
        let rows = reader.load(None).await.map_err(|_| io::Error::other("could not read proxy configuration; check PostgreSQL connectivity and migrations"))?
            .ok_or_else(|| io::Error::other("missing initial proxy configuration"))?;
        let snapshot = Snapshot::compile_with_groups(rows, groups)?;
        loaded(&snapshot);
        Ok((
            snapshot,
            Self {
                reader,
                changes,
                groups: groups.to_vec().into_boxed_slice(),
            },
        ))
    }

    pub async fn run(mut self, snapshots: watch::Sender<Arc<Snapshot>>, stop: CancellationToken) {
        let mut revision = snapshots.borrow().revision;
        let mut check = time::interval(RECHECK);
        check.set_missed_tick_behavior(MissedTickBehavior::Skip);
        check.tick().await;

        loop {
            if let Some(changes) = &mut self.changes {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => return,
                    _ = check.tick() => {},
                    notice = changes.next() => match notice {
                        Ok(Some(notice)) if notice <= revision => continue,
                        Ok(Some(_)) => {},
                        Ok(None) | Err(_) => {
                            self.changes = None;
                            log::warn!(event = "routing.listen_disconnected"; "PostgreSQL routing notifications disconnected; using revision checks");
                        }
                    },
                }
            } else {
                tokio::select! {
                    _ = stop.cancelled() => return,
                    _ = check.tick() => {},
                }
            }

            tokio::select! {
                _ = stop.cancelled() => return,
                candidate = self.refresh(revision) => {
                    if let Some(snapshot) = candidate {
                        revision = snapshot.revision;
                        loaded(&snapshot);
                        snapshots.send_replace(Arc::new(snapshot));
                    }
                },
            }
        }
    }

    async fn refresh(&mut self, revision: i64) -> Option<Snapshot> {
        if self.changes.is_none() {
            self.changes = subscribe(&self.reader).await;
        }
        match self.reader.load(Some(revision)).await {
            Ok(Some(rows)) => {
                let candidate = rows.revision;
                match Snapshot::compile_with_groups(rows, &self.groups) {
                    Ok(snapshot) => return Some(snapshot),
                    Err(error) => {
                        log::warn!(event = "routing.config_rejected", revision = candidate, error:% = error; "using last valid routing configuration")
                    }
                }
            }
            Ok(None) => {}
            Err(_) => {
                log::warn!(event = "routing.read_failed", revision = revision; "could not refresh routing configuration; keeping last valid snapshot")
            }
        }
        None
    }
}

async fn subscribe(reader: &Reader) -> Option<Changes> {
    match reader.listen().await {
        Ok(changes) => Some(changes),
        Err(_) => {
            log::warn!(event = "routing.listen_failed"; "could not subscribe to PostgreSQL routing notifications");
            None
        }
    }
}

fn loaded(snapshot: &Snapshot) {
    let signing_key_generation = snapshot.signing_key().map(|key| key.generation());
    log::info!(event = "routing.loaded", revision = snapshot.revision, routes = snapshot.route_count(), services = snapshot.service_count(), signing_key_generation = signing_key_generation; "routing configuration loaded");
}
