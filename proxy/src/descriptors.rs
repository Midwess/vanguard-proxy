//! The open-file limit the connection limit needs, checked once at startup.
//!
//! Every client connection is a descriptor, and so is the upstream connection a request in
//! flight uses. A process that runs out answers nothing new: `accept` and `connect` fail
//! with `EMFILE`. At startup the gateway raises its soft `RLIMIT_NOFILE` toward what
//! `VANGUARD_MAX_CONNECTIONS` needs, up to the hard limit. When the limit cannot hold even
//! the client connections it refuses to start for an explicit `VANGUARD_MAX_CONNECTIONS`,
//! and lowers the default connection limit to what fits instead.

use std::io;

/// Descriptors outside connections: listeners, the runtime's event queues, PostgreSQL,
/// DNS, the log sink, certificate files during a reload.
pub const RESERVED: u64 = 64;
/// Idle upstream connections one worker's pool may keep (`PoolLimits::max_idle_total`).
pub const IDLE_UPSTREAM_PER_WORKER: u64 = 256;

/// What `max_connections` client connections over `workers` workers need: each client
/// connection, an upstream connection for the request it may have in flight, every
/// worker's idle pool, and [`RESERVED`].
pub fn needed(max_connections: usize, workers: usize) -> u64 {
    2 * max_connections as u64 + workers as u64 * IDLE_UPSTREAM_PER_WORKER + RESERVED
}

/// The fewest descriptors the gateway starts with: every client connection and
/// [`RESERVED`]. Upstream connections then compete with clients at peak.
pub fn minimum(max_connections: usize) -> u64 {
    max_connections as u64 + RESERVED
}

/// What to do about the soft limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Plan {
    /// The soft limit already covers `needed`.
    Enough,
    /// Raise the soft limit to `to`: `needed`, or the hard limit when that is lower.
    Raise { to: u64 },
}

/// Decides how to reach `needed` from the current `soft` and `hard` limits.
pub fn plan(soft: u64, hard: u64, needed: u64) -> Plan {
    if soft >= needed {
        Plan::Enough
    } else {
        Plan::Raise {
            to: needed.min(hard).max(soft),
        }
    }
}

/// The client connection limit, and whether the operator set it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionLimit {
    /// `VANGUARD_MAX_CONNECTIONS` was set: startup fails rather than serve fewer.
    Explicit(usize),
    /// The default: lowered to what the open-file limit holds.
    Default(usize),
}

/// The limit in effect after [`ensure`], and what the configuration asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Descriptors {
    pub soft: u64,
    pub hard: u64,
    /// What `max_connections` needs ([`needed`]).
    pub needed: u64,
    /// The soft limit before startup changed it.
    pub previous: u64,
    /// The client connections to serve.
    pub max_connections: usize,
    /// The default connection limit, when it was lowered to `max_connections`.
    pub lowered_from: Option<usize>,
}

/// Raises the soft open-file limit toward what `limit` client connections over `workers`
/// workers need. When the resulting limit is below their [`minimum`], fails for an explicit
/// limit, naming the setting to change, and lowers a default one to what fits; it fails
/// too when that leaves a worker without a connection.
pub fn ensure(limit: ConnectionLimit, workers: usize) -> io::Result<Descriptors> {
    ensure_with(limit, workers, limits, raise)
}

/// [`ensure`] over the given ways to read and raise the limits.
fn ensure_with(
    limit: ConnectionLimit,
    workers: usize,
    limits: impl Fn() -> io::Result<(u64, u64)>,
    raise: impl FnOnce(u64, u64) -> io::Result<()>,
) -> io::Result<Descriptors> {
    let (requested, explicit) = match limit {
        ConnectionLimit::Explicit(count) => (count, true),
        ConnectionLimit::Default(count) => (count, false),
    };
    let needed = self::needed(requested, workers);
    let minimum = self::minimum(requested);
    let (previous, hard) = limits()?;
    let soft = match plan(previous, hard, needed) {
        Plan::Enough => previous,
        Plan::Raise { to } => match raise(to, hard) {
            Ok(()) => to,
            // macOS refuses values above its per-process maximum; keep what we have.
            Err(error) => {
                log::debug!(event = "gateway.descriptor_raise_failed", to = to, error:% = error; "could not raise the open-file limit");
                limits()?.0
            }
        },
    };
    let fits = usize::try_from(soft.saturating_sub(RESERVED)).unwrap_or(usize::MAX);
    let max_connections = if soft >= minimum {
        requested
    } else if !explicit && fits >= workers.max(1) {
        fits
    } else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "the open-file limit is {soft} (hard limit {hard}), below the {minimum} that \
                 {requested} client connections need; lower {} or raise the limit (ulimit -n)",
                vanguard_config::MAX_CONNECTIONS_VAR,
            ),
        ));
    };
    Ok(Descriptors {
        soft,
        hard,
        needed: self::needed(max_connections, workers),
        previous,
        max_connections,
        lowered_from: (max_connections != requested).then_some(requested),
    })
}

#[cfg(unix)]
fn limits() -> io::Result<(u64, u64)> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `getrlimit` writes one `rlimit` through the pointer, which points to a live,
    // aligned and initialized value owned by this frame for the duration of the call.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((as_count(limit.rlim_cur), as_count(limit.rlim_max)))
}

#[cfg(unix)]
fn raise(to: u64, hard: u64) -> io::Result<()> {
    let limit = libc::rlimit {
        rlim_cur: to as libc::rlim_t,
        rlim_max: if hard == u64::MAX {
            libc::RLIM_INFINITY
        } else {
            hard as libc::rlim_t
        },
    };
    // SAFETY: `setrlimit` only reads the `rlimit` behind the pointer, a live value of this
    // frame. Raising the soft limit up to the hard one needs no privilege.
    if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// `RLIM_INFINITY` as no limit. `rlim_t` is `u64` on Linux and macOS but not on every
/// Unix target, hence the cast.
#[cfg(unix)]
#[allow(clippy::unnecessary_cast)]
fn as_count(value: libc::rlim_t) -> u64 {
    if value == libc::RLIM_INFINITY {
        u64::MAX
    } else {
        value as u64
    }
}

#[cfg(not(unix))]
fn limits() -> io::Result<(u64, u64)> {
    Ok((u64::MAX, u64::MAX))
}

#[cfg(not(unix))]
fn raise(_: u64, _: u64) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_limit_needs_clients_upstreams_pools_and_a_reserve() {
        // 1,024 clients and as many upstream connections, 4 workers' idle pools.
        assert_eq!(needed(1_024, 4), 2_048 + 1_024 + 64);
        assert_eq!(needed(1_024, 1), 2_048 + 256 + 64);
        assert_eq!(minimum(1_024), 1_088);
    }

    #[test]
    fn a_soft_limit_that_covers_the_need_is_kept() {
        assert_eq!(plan(4_096, 4_096, 3_136), Plan::Enough);
        assert_eq!(plan(1_048_576, u64::MAX, 3_136), Plan::Enough);
    }

    #[test]
    fn a_low_soft_limit_is_raised_to_the_need_or_the_hard_limit() {
        // A common default: soft 1,024 with a high hard limit.
        assert_eq!(plan(1_024, 524_288, 3_136), Plan::Raise { to: 3_136 });
        assert_eq!(plan(256, u64::MAX, 3_136), Plan::Raise { to: 3_136 });
        // The hard limit caps it.
        assert_eq!(plan(1_024, 2_000, 3_136), Plan::Raise { to: 2_000 });
        // Never lowered.
        assert_eq!(plan(1_024, 1_024, 3_136), Plan::Raise { to: 1_024 });
    }

    #[test]
    fn startup_keeps_a_limit_that_is_already_enough() {
        let (soft, hard) = limits().unwrap();
        let descriptors = ensure(ConnectionLimit::Explicit(1), 1).unwrap();
        assert_eq!(descriptors.hard, hard);
        assert_eq!(descriptors.previous, soft);
        assert!(descriptors.soft >= soft);
        assert_eq!(descriptors.max_connections, 1);
    }

    #[test]
    fn startup_raises_the_soft_limit() {
        let raised = std::cell::Cell::new(None);
        let descriptors = ensure_with(
            ConnectionLimit::Default(1_024),
            4,
            || Ok((1_024, 524_288)),
            |to, hard| {
                raised.set(Some((to, hard)));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(raised.get(), Some((3_136, 524_288)));
        assert_eq!(descriptors.soft, 3_136);
        assert_eq!(descriptors.previous, 1_024);
        assert_eq!(descriptors.max_connections, 1_024);
        assert_eq!(descriptors.lowered_from, None);
    }

    #[test]
    fn startup_continues_when_the_hard_limit_covers_only_the_clients() {
        let descriptors = ensure_with(
            ConnectionLimit::Explicit(1_024),
            4,
            || Ok((1_024, 2_000)),
            |_, _| Ok(()),
        )
        .unwrap();
        assert_eq!(descriptors.soft, 2_000);
        assert!(descriptors.soft < descriptors.needed);
        assert_eq!(descriptors.max_connections, 1_024);
    }

    #[test]
    fn startup_refuses_an_explicit_limit_the_hard_limit_cannot_hold() {
        let error = ensure_with(
            ConnectionLimit::Explicit(1_024),
            4,
            || Ok((1_024, 1_024)),
            |_, _| Ok(()),
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        let message = error.to_string();
        assert!(message.contains("VANGUARD_MAX_CONNECTIONS"), "{message}");
        assert!(message.contains("1024"), "{message}");
        assert!(message.contains("1088"), "{message}");
    }

    #[test]
    fn the_default_limit_is_lowered_to_fit_a_hard_limit_of_1024() {
        // A host whose hard limit is 1,024: the default 1,024 clients need 1,088.
        let descriptors = ensure_with(
            ConnectionLimit::Default(1_024),
            4,
            || Ok((1_024, 1_024)),
            |_, _| Ok(()),
        )
        .unwrap();
        assert_eq!(descriptors.soft, 1_024);
        assert_eq!(descriptors.max_connections, 960);
        assert_eq!(descriptors.lowered_from, Some(1_024));
        assert_eq!(descriptors.needed, needed(960, 4));
    }

    #[test]
    fn the_default_limit_is_never_lowered_below_one_connection_per_worker() {
        let error = ensure_with(
            ConnectionLimit::Default(1_024),
            8,
            || Ok((70, 70)),
            |_, _| Ok(()),
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("ulimit -n"), "{error}");
    }

    #[test]
    fn a_refused_raise_keeps_the_current_limit() {
        let reads = std::cell::Cell::new(0);
        let descriptors = ensure_with(
            ConnectionLimit::Explicit(36),
            1,
            || {
                reads.set(reads.get() + 1);
                Ok((256, u64::MAX))
            },
            |_, _| Err(io::Error::from_raw_os_error(22)),
        )
        .unwrap();
        assert_eq!(descriptors.soft, 256);
        assert_eq!(reads.get(), 2);
    }
}
