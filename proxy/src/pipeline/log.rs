//! The single `request.complete` record. Fields come from an allowlist; values the
//! exchange does not know are left out rather than logged empty.

use super::exchange::{
    Answer, MatchedRoute, Outcome, PhaseDurations, PluginState, RequestHead, RequestId,
    RequestTimings, ResponseHead, Termination, UpstreamTarget,
};
use hyper::Version;
use log::kv::{self, Key, Value};
use sec::Read;
use std::{net::IpAddr, time::Instant};

/// Client-supplied correlation IDs are logged up to this many bytes.
const MAX_CORRELATION_ID: usize = 128;

/// Emits the single `request.complete` record. Must not await (see [`super::Phase::Log`]).
pub async fn complete(
    head: Read<'_, RequestHead>,
    matched: Read<'_, MatchedRoute>,
    target: Read<'_, UpstreamTarget>,
    plugin_state: Read<'_, PluginState>,
    response: Read<'_, ResponseHead>,
    termination: Read<'_, Termination>,
    timings: Read<'_, RequestTimings>,
) -> sec::Result<()> {
    let route = matched.get().map(|selected| {
        let route = selected.matched();
        let upstream = target.get().map(|(index, _)| {
            let tier = selected
                .tiers()
                .iter()
                .find(|tier| tier.replicas().binary_search(&index).is_ok())
                .map(|tier| tier.priority());
            (tier, &*selected.replica(index).id)
        });
        RouteFields {
            caller_group: selected.caller_group(),
            service: route.service.name.as_str(),
            route: route.route,
            route_id: route.route_id,
            tier: upstream.and_then(|(tier, _)| tier),
            replica: upstream.map(|(_, replica)| replica),
        }
    });
    let correlation_id = plugin_state
        .correlation_id
        .as_ref()
        .and_then(|value| value.to_str().ok())
        .map(|value| &value[..value.len().min(MAX_CORRELATION_ID)]);
    let record = CompletionRecord {
        request_id: head.id,
        correlation_id,
        protocol: protocol(head.version()),
        method: head.method().as_str(),
        client_ip: head.client_ip(),
        peer: head.peer(),
        route,
        status: response.status.as_u16(),
        grpc_status: termination.grpc_status(),
        outcome: outcome(termination.answer(), termination.outcome()),
        durations: timings.durations(Instant::now()),
    };
    emit(&record);
    Ok(())
}

struct CompletionRecord<'a> {
    request_id: RequestId,
    correlation_id: Option<&'a str>,
    protocol: &'static str,
    method: &'a str,
    /// The resolved client IP and the TCP peer, both canonical; equal unless a trusted
    /// proxy forwarded the client's address.
    client_ip: IpAddr,
    peer: IpAddr,
    route: Option<RouteFields<'a>>,
    status: u16,
    grpc_status: Option<u32>,
    outcome: &'static str,
    durations: PhaseDurations,
}

/// Known once a route matched; the replica and tier only once one was chosen.
struct RouteFields<'a> {
    caller_group: Option<&'a str>,
    service: &'a str,
    route: &'a str,
    route_id: &'a str,
    tier: Option<i32>,
    replica: Option<&'a str>,
}

impl kv::Source for CompletionRecord<'_> {
    fn visit<'kvs>(&'kvs self, visitor: &mut dyn kv::VisitSource<'kvs>) -> Result<(), kv::Error> {
        visitor.visit_pair(Key::from("event"), Value::from("request.complete"))?;
        visitor.visit_pair(
            Key::from("request_id"),
            Value::from_display(&self.request_id),
        )?;
        if let Some(id) = self.correlation_id {
            visitor.visit_pair(Key::from("correlation_id"), Value::from(id))?;
        }
        visitor.visit_pair(Key::from("protocol"), Value::from(self.protocol))?;
        visitor.visit_pair(Key::from("method"), Value::from(self.method))?;
        visitor.visit_pair(Key::from("client_ip"), Value::from_display(&self.client_ip))?;
        visitor.visit_pair(Key::from("peer"), Value::from_display(&self.peer))?;
        if let Some(route) = &self.route {
            if let Some(group) = route.caller_group {
                visitor.visit_pair(Key::from("caller_group"), Value::from(group))?;
            }
            visitor.visit_pair(Key::from("service"), Value::from(route.service))?;
            visitor.visit_pair(Key::from("route"), Value::from(route.route))?;
            visitor.visit_pair(Key::from("route_id"), Value::from(route.route_id))?;
            if let Some(tier) = route.tier {
                visitor.visit_pair(Key::from("tier"), Value::from(tier))?;
            }
            if let Some(replica) = route.replica {
                visitor.visit_pair(Key::from("replica"), Value::from(replica))?;
            }
        }
        visitor.visit_pair(Key::from("status"), Value::from(self.status))?;
        if let Some(status) = self.grpc_status {
            visitor.visit_pair(Key::from("grpc_status"), Value::from(status))?;
        }
        visitor.visit_pair(Key::from("outcome"), Value::from(self.outcome))?;
        let durations = &self.durations;
        for (name, value) in [
            ("gateway_us", durations.gateway_us),
            ("middleware_us", durations.middleware_us),
            ("upstream_ttfb_us", durations.upstream_ttfb_us),
            ("response_stream_us", durations.response_stream_us),
        ] {
            if let Some(value) = value {
                visitor.visit_pair(Key::from(name), Value::from(value))?;
            }
        }
        visitor.visit_pair(Key::from("total_us"), Value::from(durations.total_us))
    }
}

fn emit(record: &CompletionRecord<'_>) {
    #[cfg(test)]
    capture(record);
    if log::log_enabled!(log::Level::Info) {
        log::logger().log(
            &log::Record::builder()
                .args(format_args!("request complete"))
                .level(log::Level::Info)
                .target(module_path!())
                .module_path_static(Some(module_path!()))
                .file_static(Some(file!()))
                .line(Some(line!()))
                .key_values(record)
                .build(),
        );
    }
}

fn protocol(version: Version) -> &'static str {
    match version {
        Version::HTTP_09 => "HTTP/0.9",
        Version::HTTP_10 => "HTTP/1.0",
        Version::HTTP_11 => "HTTP/1.1",
        Version::HTTP_2 => "HTTP/2",
        Version::HTTP_3 => "HTTP/3",
        _ => "HTTP",
    }
}

/// One stable label: who answered, unless the response did not reach its end.
fn outcome(answer: Answer, termination: Outcome) -> &'static str {
    match (termination, answer) {
        (Outcome::ClientGone, _) => "client_gone",
        (Outcome::UpstreamError, _) | (Outcome::Finished, Answer::UpstreamFailed) => {
            "upstream_error"
        }
        (Outcome::Finished, Answer::Upstream) => "upstream",
        (Outcome::Finished, Answer::Gateway) => "gateway",
        (Outcome::Finished, Answer::Timeout) => "timeout",
    }
}

#[cfg(test)]
thread_local! {
    /// Records completed on this thread, as the logger would see their fields.
    static RECORDS: std::cell::RefCell<Vec<std::collections::BTreeMap<String, String>>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(test)]
fn capture(record: &CompletionRecord<'_>) {
    struct Fields(std::collections::BTreeMap<String, String>);
    impl<'kvs> kv::VisitSource<'kvs> for Fields {
        fn visit_pair(&mut self, key: Key<'kvs>, value: Value<'kvs>) -> Result<(), kv::Error> {
            self.0.insert(key.to_string(), value.to_string());
            Ok(())
        }
    }
    let mut fields = Fields(Default::default());
    kv::Source::visit(record, &mut fields).expect("collecting fields cannot fail");
    RECORDS.with_borrow_mut(|records| {
        // Tests that never read records must not grow without bound.
        if records.len() < 1024 {
            records.push(fields.0);
        }
    });
}

/// Takes the records completed on this thread so far.
#[cfg(test)]
pub(crate) fn take_records() -> Vec<std::collections::BTreeMap<String, String>> {
    RECORDS.take()
}
