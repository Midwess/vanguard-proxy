//! `rate-limiting` with the `local` policy (Kong 3.9.5 reference; see
//! `vanguard_plugins::rate_limiting`). Counters live in the worker's SEC world beside the
//! routing snapshot, keyed by the plugin's ID, so configuration reloads keep them.

use crate::pipeline::exchange::{
    LocalResponse, MatchedRoute, PluginState, RequestHead, ResponseHead,
};
use hyper::{
    HeaderMap, StatusCode,
    header::{HeaderName, HeaderValue, RETRY_AFTER},
};
use sec::{Flow, Mut, Read, Res};
use std::{
    borrow::Cow,
    cell::RefCell,
    collections::HashMap,
    io,
    time::{SystemTime, UNIX_EPOCH},
};
use vanguard_plugins::rate_limiting::{Config, LimitBy, Period};

/// Identifiers tracked per worker before expired windows are swept; beyond it, requests
/// pass uncounted rather than grow memory without bound.
const MAX_TRACKED: usize = 65_536;

pub struct Compiled {
    /// The plugin's ID: counters belong to it, not to one compiled snapshot.
    scope: Box<str>,
    limits: Box<[(Period, u64)]>,
    limit_by: LimitBy,
    header_name: Option<HeaderName>,
    path: Option<Box<str>>,
    hide_client_headers: bool,
    status: StatusCode,
    message: Box<str>,
}

impl Compiled {
    pub fn new(scope: &str, config: &Config) -> io::Result<Self> {
        let invalid = || {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid rate-limiting configuration",
            )
        };
        Ok(Self {
            scope: scope.into(),
            limits: config.limits().into_boxed_slice(),
            limit_by: config.limit_by,
            header_name: config
                .header_name
                .as_deref()
                .map(|name| HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid()))
                .transpose()?,
            path: config.path.as_deref().map(Into::into),
            hide_client_headers: config.hide_client_headers,
            status: StatusCode::from_u16(config.error_code).map_err(|_| invalid())?,
            message: config.error_message.as_str().into(),
        })
    }
}

/// Request counts per window: `(window start in seconds, count)` for each period.
#[derive(Clone, Copy, Default)]
struct Windows([(u64, u64); 6]);

/// Per-worker counters for every rate-limiting plugin.
#[derive(Default)]
pub struct RateCounters {
    scopes: HashMap<Box<str>, HashMap<Box<str>, Windows>>,
    tracked: usize,
    full_warned: bool,
    #[cfg(test)]
    now_ms: std::cell::Cell<Option<u64>>,
}

impl RateCounters {
    fn now_ms(&self) -> u64 {
        #[cfg(test)]
        if let Some(now) = self.now_ms.get() {
            return now;
        }
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_millis() as u64)
    }

    #[cfg(test)]
    pub fn set_now_ms(&self, now: u64) {
        self.now_ms.set(Some(now));
    }

    fn count(&self, scope: &str, identifier: &str, period: Period, start: u64) -> u64 {
        let windows = self
            .scopes
            .get(scope)
            .and_then(|identifiers| identifiers.get(identifier));
        match windows.map(|windows| windows.0[period as usize]) {
            Some((window, count)) if window == start => count,
            _ => 0,
        }
    }

    /// Counts one request in every limited window, unless the table is full.
    fn increment(&mut self, scope: &str, identifier: &str, starts: &[(Period, u64)]) {
        let known = self
            .scopes
            .get(scope)
            .is_some_and(|identifiers| identifiers.contains_key(identifier));
        if !known {
            if self.tracked >= MAX_TRACKED {
                self.sweep(starts);
            }
            if self.tracked >= MAX_TRACKED {
                if !self.full_warned {
                    self.full_warned = true;
                    log::warn!(event = "plugin.rate_limiting_full", tracked = self.tracked; "rate-limiting counters are full; new clients are not counted until windows expire");
                }
                return;
            }
            self.tracked += 1;
            self.scopes
                .entry(scope.into())
                .or_default()
                .insert(identifier.into(), Windows::default());
        }
        let windows = self
            .scopes
            .get_mut(scope)
            .and_then(|identifiers| identifiers.get_mut(identifier))
            .expect("inserted above");
        for &(period, start) in starts {
            let slot = &mut windows.0[period as usize];
            *slot = if slot.0 == start {
                (start, slot.1 + 1)
            } else {
                (start, 1)
            };
        }
    }

    /// Drops identifiers whose windows have all ended.
    fn sweep(&mut self, current: &[(Period, u64)]) {
        let Some(&(_, newest)) = current.first() else {
            return;
        };
        let mut removed = 0;
        for identifiers in self.scopes.values_mut() {
            identifiers.retain(|_, windows| {
                let live = windows
                    .0
                    .iter()
                    .any(|(start, count)| *count > 0 && *start >= newest);
                removed += usize::from(!live);
                live
            });
        }
        self.scopes.retain(|_, identifiers| !identifiers.is_empty());
        self.tracked -= removed;
        self.full_warned = false;
    }
}

/// The start of `period`'s current calendar window, in seconds since the epoch (UTC).
fn window_start(period: Period, now: u64) -> u64 {
    let day = now / 86_400;
    match period {
        Period::Second => now,
        Period::Minute => now - now % 60,
        Period::Hour => now - now % 3_600,
        Period::Day => day * 86_400,
        Period::Month => {
            let (year, month, _) = civil_from_days(day as i64);
            days_from_civil(year, month, 1) as u64 * 86_400
        }
        Period::Year => {
            let (year, _, _) = civil_from_days(day as i64);
            days_from_civil(year, 1, 1) as u64 * 86_400
        }
    }
}

/// Howard Hinnant's `civil_from_days`: days since 1970-01-01 to (year, month, day).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// Howard Hinnant's `days_from_civil`: (year, month, day) to days since 1970-01-01.
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year.rem_euclid(400);
    let month = i64::from(month);
    let doy = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn number(value: impl ToString) -> HeaderValue {
    HeaderValue::from_str(&value.to_string()).expect("numbers are valid header values")
}

pub async fn access(
    matched: Read<'_, MatchedRoute>,
    head: Read<'_, RequestHead>,
    counters: Res<'_, RefCell<RateCounters>>,
    mut state: Mut<'_, PluginState>,
    mut local: Mut<'_, LocalResponse>,
) -> sec::Result<Flow> {
    let Some(config) = matched.plugins().rate_limiting() else {
        return Ok(Flow::Continue);
    };
    let peer = || Cow::Owned(head.peer.to_canonical().to_string());
    let identifier: Cow<'_, str> = match config.limit_by {
        LimitBy::Ip | LimitBy::Consumer | LimitBy::Credential => peer(),
        LimitBy::Service => match matched.get() {
            Some(route) => Cow::Owned(route.matched().service.id.clone()),
            None => peer(),
        },
        LimitBy::Header => config
            .header_name
            .as_ref()
            .and_then(|name| head.headers().get(name))
            .and_then(|value| value.to_str().ok())
            .map_or_else(peer, |value| Cow::Owned(value.to_owned())),
        LimitBy::Path => match &config.path {
            Some(path) if head.parts.uri.path() == &**path => Cow::Owned(path.to_string()),
            _ => peer(),
        },
    };

    let mut counters = counters.borrow_mut();
    let now_ms = counters.now_ms();
    let now = now_ms / 1_000;
    let starts: Vec<(Period, u64)> = config
        .limits
        .iter()
        .map(|&(period, _)| (period, window_start(period, now)))
        .collect();
    let usage: Vec<(Period, u64, i64, u64)> = config
        .limits
        .iter()
        .zip(&starts)
        .map(|(&(period, limit), &(_, start))| {
            let used = counters.count(&config.scope, &identifier, period, start);
            (period, limit, limit as i64 - used as i64, start)
        })
        .collect();
    let stop = usage
        .iter()
        .find(|(_, _, remaining, _)| *remaining <= 0)
        .map(|(period, ..)| *period);

    let mut headers = HeaderMap::new();
    let mut reset = 1;
    if !config.hide_client_headers {
        // The most constraining window, preferring the longer one on ties, drives
        // RateLimit-*, as in Kong.
        let mut chosen: Option<(u64, i64, u64)> = None;
        for &(period, limit, remaining, start) in &usage {
            let decrement = i64::from(stop.is_none() || stop == Some(period));
            let remaining = (remaining - decrement).max(0);
            headers.insert(
                HeaderName::try_from(format!(
                    "x-ratelimit-limit-{}",
                    period.title().to_lowercase()
                ))
                .expect("valid name"),
                number(limit),
            );
            headers.insert(
                HeaderName::try_from(format!(
                    "x-ratelimit-remaining-{}",
                    period.title().to_lowercase()
                ))
                .expect("valid name"),
                number(remaining),
            );
            let window = period.seconds();
            if chosen.is_none_or(|(_, best, best_window)| {
                remaining < best || (remaining == best && window > best_window)
            }) {
                chosen = Some((limit, remaining, window));
                reset = window.saturating_sub(now.saturating_sub(start)).max(1);
            }
        }
        if let Some((limit, remaining, _)) = chosen {
            headers.insert(HeaderName::from_static("ratelimit-limit"), number(limit));
            headers.insert(
                HeaderName::from_static("ratelimit-remaining"),
                number(remaining),
            );
            headers.insert(HeaderName::from_static("ratelimit-reset"), number(reset));
        }
    }

    if stop.is_some() {
        if !config.hide_client_headers {
            headers.insert(RETRY_AFTER, number(reset));
        }
        local.message(config.status, &config.message);
        // Kong sends the rate-limit headers with the rejection.
        if let Some(reply) = local.headers_mut() {
            reply.extend(headers);
        }
        return Ok(Flow::Stop);
    }
    counters.increment(&config.scope, &identifier, &starts);
    if !headers.is_empty() {
        state.rate_limit_headers = Some(headers);
    }
    Ok(Flow::Continue)
}

pub async fn response(
    mut state: Mut<'_, PluginState>,
    mut response: Mut<'_, ResponseHead>,
) -> sec::Result<()> {
    if let Some(headers) = state.rate_limit_headers.take() {
        for (name, value) in headers {
            if let Some(name) = name {
                response.headers.insert(name, value);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod windows {
    use super::*;

    #[test]
    fn calendar_windows_start_at_utc_boundaries() {
        // 2026-12-15T06:46:21Z
        let now = 1_797_317_181;
        assert_eq!(window_start(Period::Second, now), now);
        assert_eq!(window_start(Period::Minute, now), 1_797_317_160);
        assert_eq!(window_start(Period::Hour, now), 1_797_314_400);
        assert_eq!(window_start(Period::Day, now), 1_797_292_800);
        assert_eq!(window_start(Period::Month, now), 1_796_083_200); // 2026-12-01
        assert_eq!(window_start(Period::Year, now), 1_767_225_600); // 2026-01-01
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(days_from_civil(2000, 2, 29), 11_016);
    }
}
