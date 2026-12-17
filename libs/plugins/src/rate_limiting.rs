//! `rate-limiting`: limits requests per second, minute, hour, day, month, and year.
//!
//! Kong reference: 3.9.5, `kong/plugins/rate-limiting/{schema,handler}.lua`,
//! `policies/init.lua`, and `spec/03-plugins/23-rate-limiting/04-access_spec.lua`.
//! Calendar windows in UTC, the same response headers, `error_code` `429` and
//! `error_message` `API rate limit exceeded` by default, and blocked requests do not count.
//!
//! Intentional differences:
//! - Only the `local` policy exists, and it counts per gateway worker; `redis` and
//!   `cluster` are rejected. Kong counts per node. A gateway starts one worker per CPU
//!   unless `VANGUARD_PROXY_WORKERS` says otherwise, so one instance allows up to
//!   `workers x limit` requests per window, depending on how a client's connections
//!   spread over the workers. Set `VANGUARD_PROXY_WORKERS=1` for exact per-instance
//!   limits (`research/hard-problems/rate-limiting-across-workers.md`). With more than one
//!   worker the gateway warns (`plugin.rate_limiting_per_worker`) once for each such plugin
//!   when a routing snapshot first carries it.
//! - Vanguard has no consumers or credentials, so `consumer` (the default) and
//!   `credential` limit by client IP, which is Kong's fallback when no consumer is known.
//!   The client IP is the resolved one (Kong's `get_forwarded_ip()`): the socket peer, or
//!   the address a proxy in `VANGUARD_TRUSTED_IPS` forwarded. The `header`, `path` and
//!   `service` fallbacks use it too.
//! - Limits are positive integers.

use serde::{Deserialize, Serialize};

/// A limit window, from shortest to longest.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Period {
    Second,
    Minute,
    Hour,
    Day,
    Month,
    Year,
}

impl Period {
    pub const ALL: [Period; 6] = [
        Period::Second,
        Period::Minute,
        Period::Hour,
        Period::Day,
        Period::Month,
        Period::Year,
    ];

    /// Kong's header suffix (`X-RateLimit-Limit-Minute`).
    pub fn title(self) -> &'static str {
        match self {
            Period::Second => "Second",
            Period::Minute => "Minute",
            Period::Hour => "Hour",
            Period::Day => "Day",
            Period::Month => "Month",
            Period::Year => "Year",
        }
    }

    /// Kong's nominal window length in seconds, used for `RateLimit-Reset`.
    pub fn seconds(self) -> u64 {
        match self {
            Period::Second => 1,
            Period::Minute => 60,
            Period::Hour => 3_600,
            Period::Day => 86_400,
            Period::Month => 2_592_000,
            Period::Year => 31_536_000,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LimitBy {
    #[default]
    Consumer,
    Credential,
    Ip,
    Service,
    Header,
    Path,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Policy {
    #[default]
    Local,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub second: Option<u64>,
    #[serde(default)]
    pub minute: Option<u64>,
    #[serde(default)]
    pub hour: Option<u64>,
    #[serde(default)]
    pub day: Option<u64>,
    #[serde(default)]
    pub month: Option<u64>,
    #[serde(default)]
    pub year: Option<u64>,
    #[serde(default)]
    pub limit_by: LimitBy,
    #[serde(default)]
    pub header_name: Option<String>,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub policy: Policy,
    #[serde(default = "enabled")]
    pub fault_tolerant: bool,
    #[serde(default)]
    pub hide_client_headers: bool,
    #[serde(default = "default_error_code")]
    pub error_code: u16,
    #[serde(default = "default_error_message")]
    pub error_message: String,
    #[serde(default = "default_sync_rate")]
    pub sync_rate: f64,
}

fn enabled() -> bool {
    true
}

fn default_error_code() -> u16 {
    429
}

fn default_error_message() -> String {
    "API rate limit exceeded".to_owned()
}

fn default_sync_rate() -> f64 {
    -1.0
}

impl Config {
    /// The configured limits, shortest period first.
    pub fn limits(&self) -> Vec<(Period, u64)> {
        Period::ALL
            .into_iter()
            .zip([
                self.second,
                self.minute,
                self.hour,
                self.day,
                self.month,
                self.year,
            ])
            .filter_map(|(period, limit)| limit.map(|limit| (period, limit)))
            .collect()
    }

    pub(crate) fn check(&self) -> Result<(), &'static str> {
        let limits = self.limits();
        if limits.is_empty() {
            return Err("at least one of second, minute, hour, day, month, or year is required");
        }
        if limits.iter().any(|(_, limit)| *limit == 0) {
            return Err("limits must be greater than 0");
        }
        if limits.windows(2).any(|pair| pair[1].1 < pair[0].1) {
            return Err("a longer period's limit cannot be lower than a shorter period's");
        }
        match self.limit_by {
            LimitBy::Header
                if self
                    .header_name
                    .as_deref()
                    .is_none_or(|name| http::HeaderName::from_bytes(name.as_bytes()).is_err()) =>
            {
                return Err("limit_by header requires a valid header_name");
            }
            LimitBy::Path
                if self
                    .path
                    .as_deref()
                    .is_none_or(|path| !path.starts_with('/')) =>
            {
                return Err("limit_by path requires a path starting with /");
            }
            _ => {}
        }
        if self.sync_rate != -1.0 {
            return Err("sync_rate can only be used with the redis policy");
        }
        if !(100..=599).contains(&self.error_code) {
            return Err("error_code must be between 100 and 599");
        }
        Ok(())
    }
}
