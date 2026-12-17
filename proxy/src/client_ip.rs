//! The client IP: the TCP peer, or the address that trusted proxies forwarded in
//! `X-Forwarded-For`.
//!
//! When the peer is in `VANGUARD_TRUSTED_IPS`, the walk reads `X-Forwarded-For` from right
//! to left, last header line first, and skips trusted addresses; the first untrusted
//! address is the client. Each trusted hop appends its own peer, so an element is vouched
//! for only while every address to its right is trusted. The walk therefore never steps
//! past an element it cannot use: it stops and keeps the last address it accepted (the
//! peer or the last trusted hop). When every address is trusted, the leftmost is the
//! client, because the hop to its right vouched for it.
//!
//! Kong reference: 3.9.5 (`b8299857f4e3db3ab29cdcc7859b435909de43a1`) with
//! `trusted_ips`, `real_ip_header = X-Forwarded-For` and `real_ip_recursive = on`, which
//! is the realip walk of the nginx 1.25.3 it bundles
//! (`ngx_http_get_forwarded_addr_internal` in `src/http/ngx_http_core_module.c`): the
//! peer is checked first, an unparsable element keeps the last address, an exhausted list
//! ends on the leftmost address, and IPv4-mapped addresses match as IPv4. Differences:
//!
//! - only commas separate elements (nginx also splits on spaces); spaces and tabs around
//!   an element are trimmed, so `a b` is one unusable element;
//! - the walk examines at most [`MAX_FORWARDED_ELEMENTS`] elements of at most
//!   [`MAX_FORWARDED_ELEMENT_BYTES`] bytes each (nginx has no bound);
//! - the header is always `X-Forwarded-For` and recursion is always on;
//! - no `unix:` entries and no PROXY protocol.

use hyper::{HeaderMap, header::HeaderName};
use std::net::{IpAddr, SocketAddr};
use vanguard_config::TrustedProxies;

pub const X_FORWARDED_FOR: HeaderName = HeaderName::from_static("x-forwarded-for");
/// Elements examined per request, empty ones included.
pub const MAX_FORWARDED_ELEMENTS: usize = 16;
/// The longest usable element; `[` + a 45-character IPv6 + `]:65535` is 53 bytes.
pub const MAX_FORWARDED_ELEMENT_BYTES: usize = 64;

/// The request's client IP, canonical. Reads `X-Forwarded-For` only when the peer is
/// trusted. Must run on the headers as received, before any request header is removed:
/// a header the client lists in `Connection` is addressed to Vanguard and still counts.
pub fn resolve(peer: IpAddr, headers: &HeaderMap, trusted: &TrustedProxies) -> IpAddr {
    walk(peer, headers, trusted).client_ip
}

/// One resolution and what it read, so tests can check the bounds.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ForwardedWalk {
    pub client_ip: IpAddr,
    /// Elements examined, empty ones included; at most [`MAX_FORWARDED_ELEMENTS`].
    pub elements: usize,
    /// Header bytes read; at most
    /// `MAX_FORWARDED_ELEMENTS * (MAX_FORWARDED_ELEMENT_BYTES + 1)`.
    pub bytes: usize,
}

pub(crate) fn walk(peer: IpAddr, headers: &HeaderMap, trusted: &TrustedProxies) -> ForwardedWalk {
    let mut walked = ForwardedWalk {
        client_ip: peer.to_canonical(),
        elements: 0,
        bytes: 0,
    };
    if trusted.is_empty() || !trusted.contains(walked.client_ip) {
        return walked;
    }
    // `get_all` keeps the lines in the order received; walk the last one first.
    for line in headers.get_all(X_FORWARDED_FOR).iter().rev() {
        let mut elements = ElementsFromRight::new(line.as_bytes());
        loop {
            // Checked before reading, so the bound also limits the bytes read.
            if walked.elements == MAX_FORWARDED_ELEMENTS {
                return walked;
            }
            let Some((element, read)) = elements.next() else {
                break;
            };
            walked.elements += 1;
            walked.bytes += read;
            let Element::Text(text) = element else {
                return walked;
            };
            let text = trim_spaces_and_tabs(text);
            if text.is_empty() {
                continue;
            }
            let Some(address) = forwarded_address(text) else {
                return walked;
            };
            walked.client_ip = address;
            if !trusted.contains(address) {
                return walked;
            }
        }
    }
    walked
}

/// One `X-Forwarded-For` line split at commas from the right. Each step reads at most
/// `MAX_FORWARDED_ELEMENT_BYTES + 1` bytes, so an oversized element costs no more than a
/// usable one.
struct ElementsFromRight<'a> {
    line: &'a [u8],
    /// End of the next element; `None` once the line is used up.
    end: Option<usize>,
}

enum Element<'a> {
    Text(&'a [u8]),
    /// No comma within the window and more bytes before it, or a whole line that is too
    /// long: unusable.
    TooLong,
}

impl<'a> ElementsFromRight<'a> {
    fn new(line: &'a [u8]) -> Self {
        Self {
            line,
            end: Some(line.len()),
        }
    }
}

impl<'a> Iterator for ElementsFromRight<'a> {
    /// The element and the bytes read to find it.
    type Item = (Element<'a>, usize);

    fn next(&mut self) -> Option<Self::Item> {
        let end = self.end?;
        let start = end.saturating_sub(MAX_FORWARDED_ELEMENT_BYTES + 1);
        let window = &self.line[start..end];
        // `rposition` scans from the right, so it reads exactly the bytes it reports.
        match window.iter().rposition(|&byte| byte == b',') {
            Some(comma) => {
                self.end = Some(start + comma);
                Some((Element::Text(&window[comma + 1..]), window.len() - comma))
            }
            None if start == 0 && window.len() <= MAX_FORWARDED_ELEMENT_BYTES => {
                self.end = None;
                Some((Element::Text(window), window.len()))
            }
            None => {
                self.end = None;
                Some((Element::TooLong, window.len()))
            }
        }
    }
}

fn trim_spaces_and_tabs(mut text: &[u8]) -> &[u8] {
    while let [b' ' | b'\t', rest @ ..] = text {
        text = rest;
    }
    while let [rest @ .., b' ' | b'\t'] = text {
        text = rest;
    }
    text
}

/// An element as an address: an IP, `IPv4:port` or `[IPv6]:port`, already trimmed. The
/// port is dropped and the address made canonical. `None` for anything else: names,
/// `unknown`, brackets without a port, zone IDs, inner spaces and non-UTF-8 bytes.
fn forwarded_address(text: &[u8]) -> Option<IpAddr> {
    // The standard parser accepts a numeric zone ID in `[IPv6%zone]:port`.
    if text.contains(&b'%') {
        return None;
    }
    let text = std::str::from_utf8(text).ok()?;
    let address = match text.parse::<IpAddr>() {
        Ok(address) => address,
        Err(_) => text.parse::<SocketAddr>().ok()?.ip(),
    };
    Some(address.to_canonical())
}
