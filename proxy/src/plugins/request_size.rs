//! `request-size-limiting`: rejects requests whose declared `Content-Length` exceeds a limit.
//!
//! Kong reference: 3.9.5 `kong/plugins/request-size-limiting/handler.lua` (priority 951):
//! `413`, or `417` when the client sent `Expect: 100-continue`; `411` when a length is
//! required and missing. Bodies are never read, so nothing here waits on the client.
//! Intentional differences are listed in `vanguard_plugins::request_size_limiting`.

use crate::pipeline::exchange::{LocalResponse, MatchedRoute, RequestHead};
use hyper::{
    HeaderMap, StatusCode,
    header::{CONTENT_LENGTH, EXPECT},
};
use sec::{Flow, Mut, Read};
use vanguard_plugins::request_size_limiting::Config;

pub struct Compiled {
    allowed_bytes: u64,
    require_content_length: bool,
}

impl Compiled {
    pub fn new(config: &Config) -> Self {
        Self {
            allowed_bytes: config.allowed_bytes(),
            require_content_length: config.require_content_length,
        }
    }
}

/// The declared length, if the first `Content-Length` is a plain decimal number.
fn content_length(headers: &HeaderMap) -> Option<u64> {
    let value = headers.get(CONTENT_LENGTH)?.as_bytes();
    if value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(value).ok()?.parse().ok()
}

fn expects_continue(headers: &HeaderMap) -> bool {
    headers.get(EXPECT).is_some_and(|value| {
        value
            .as_bytes()
            .trim_ascii()
            .eq_ignore_ascii_case(b"100-continue")
    })
}

pub async fn access(
    matched: Read<'_, MatchedRoute>,
    head: Read<'_, RequestHead>,
    mut local: Mut<'_, LocalResponse>,
) -> sec::Result<Flow> {
    let Some(config) = matched.plugins().request_size() else {
        return Ok(Flow::Continue);
    };
    match content_length(head.headers()) {
        Some(length) if length > config.allowed_bytes => {
            let status = if expects_continue(head.headers()) {
                StatusCode::EXPECTATION_FAILED
            } else {
                StatusCode::PAYLOAD_TOO_LARGE
            };
            local.message(status, "Request size limit exceeded");
            Ok(Flow::Stop)
        }
        None if config.require_content_length => {
            local.message(
                StatusCode::LENGTH_REQUIRED,
                "A valid Content-Length header is required",
            );
            Ok(Flow::Stop)
        }
        Some(_) | None => Ok(Flow::Continue),
    }
}
