//! The `X-Forwarded-For` walk: the worked examples of the `trusted-client-ip` design, the
//! element syntax, the bounds on what one request can make the walk read, and a generated
//! check that the result is never an address the trusted hops did not vouch for.

use crate::client_ip::{
    ForwardedWalk, MAX_FORWARDED_ELEMENT_BYTES, MAX_FORWARDED_ELEMENTS, X_FORWARDED_FOR, resolve,
    walk,
};
use hyper::{HeaderMap, header::HeaderValue};
use std::net::IpAddr;
use vanguard_config::TrustedProxies;

/// The design's default list: balancers in `10.0.0.0/8` and one IPv6 range.
const TRUSTED: &str = "10.0.0.0/8, 2001:db8:a::/48";
/// The most bytes one request can make the walk read.
const MAX_BYTES: usize = MAX_FORWARDED_ELEMENTS * (MAX_FORWARDED_ELEMENT_BYTES + 1);

fn trusting(list: &str) -> TrustedProxies {
    TrustedProxies::parse(list).unwrap()
}

/// `X-Forwarded-For` lines, in the order received.
fn lines<T: AsRef<[u8]>>(values: &[T]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for value in values {
        headers.append(
            X_FORWARDED_FOR,
            HeaderValue::from_bytes(value.as_ref()).unwrap(),
        );
    }
    headers
}

fn ip(text: &str) -> IpAddr {
    text.parse().unwrap()
}

fn walked<T: AsRef<[u8]>>(list: &str, peer: &str, values: &[T]) -> ForwardedWalk {
    walk(ip(peer), &lines(values), &trusting(list))
}

fn client_ip<T: AsRef<[u8]>>(list: &str, peer: &str, values: &[T]) -> String {
    walked(list, peer, values).client_ip.to_string()
}

/// Rows 1-19 of the worked-example table in the `trusted-client-ip` design.
#[test]
fn worked_examples() {
    let none: &[&str] = &[];
    let oversized = format!("203.0.113.7, {}", "a".repeat(10_000));
    let bound = format!("203.0.113.7{}", ", 10.0.0.9".repeat(20));
    let rows: [(u8, &str, &str, Vec<&str>, &str); 21] = [
        (
            1,
            TRUSTED,
            "203.0.113.7",
            vec!["198.51.100.9"],
            "203.0.113.7",
        ),
        (2, TRUSTED, "10.0.0.5", vec!["203.0.113.7"], "203.0.113.7"),
        (
            3,
            TRUSTED,
            "10.0.0.5",
            vec!["198.51.100.9, 203.0.113.7"],
            "203.0.113.7",
        ),
        (
            4,
            TRUSTED,
            "10.0.1.7",
            vec!["203.0.113.7, 10.0.0.5"],
            "203.0.113.7",
        ),
        (
            5,
            TRUSTED,
            "10.0.0.5",
            vec!["10.0.3.3, 10.0.1.7"],
            "10.0.3.3",
        ),
        (
            6,
            TRUSTED,
            "10.0.0.5",
            vec!["203.0.113.7, unknown"],
            "10.0.0.5",
        ),
        (
            7,
            TRUSTED,
            "10.0.1.7",
            vec!["198.51.100.9, bad, 10.0.0.5"],
            "10.0.0.5",
        ),
        (
            8,
            TRUSTED,
            "10.0.1.7",
            vec!["198.51.100.9, 203.0.113.7", "10.0.0.5"],
            "203.0.113.7",
        ),
        (9, TRUSTED, "10.0.0.5", vec![""], "10.0.0.5"),
        (9, TRUSTED, "10.0.0.5", vec![" , ,"], "10.0.0.5"),
        (10, TRUSTED, "10.0.0.5", none.to_vec(), "10.0.0.5"),
        (
            11,
            TRUSTED,
            "::ffff:10.0.0.5",
            vec!["::ffff:203.0.113.7"],
            "203.0.113.7",
        ),
        (
            12,
            TRUSTED,
            "10.0.0.5",
            vec!["203.0.113.7:51234"],
            "203.0.113.7",
        ),
        (
            12,
            TRUSTED,
            "10.0.0.5",
            vec!["[2001:db8::7]:443"],
            "2001:db8::7",
        ),
        (
            13,
            TRUSTED,
            "2001:db8:a::1",
            vec!["2001:db8::7"],
            "2001:db8::7",
        ),
        (14, TRUSTED, "10.0.0.5", vec![&oversized], "10.0.0.5"),
        (15, TRUSTED, "10.0.0.5", vec![&bound], "10.0.0.9"),
        (16, "", "10.0.0.5", vec!["203.0.113.7"], "10.0.0.5"),
        (
            17,
            "0.0.0.0/0, ::/0",
            "127.0.0.1",
            vec!["127.0.0.4, 127.0.0.3"],
            "127.0.0.4",
        ),
        (
            18,
            TRUSTED,
            "10.0.0.5",
            vec!["198.51.100.9 203.0.113.7"],
            "10.0.0.5",
        ),
        (19, TRUSTED, "10.0.0.5", vec!["203.0.113.7,"], "203.0.113.7"),
    ];
    for (row, list, peer, values, expected) in rows {
        assert_eq!(
            client_ip(list, peer, &values),
            expected,
            "row {row}: peer {peer} sending {values:?} with trusted [{list}]"
        );
    }
}

#[test]
fn the_oversized_element_costs_one_window() {
    // Row 14: the rightmost element is over 64 bytes, so the walk reads 65 and stops.
    let oversized = format!("203.0.113.7, {}", "a".repeat(10_000));
    let walked = walked(TRUSTED, "10.0.0.5", &[oversized]);
    assert_eq!((walked.elements, walked.bytes), (1, 65));
}

#[test]
fn resolve_returns_the_walked_client_ip() {
    let headers = lines(&["198.51.100.9, 203.0.113.7"]);
    let trusted = trusting(TRUSTED);
    assert_eq!(
        resolve(ip("10.0.0.5"), &headers, &trusted),
        ip("203.0.113.7")
    );
    assert_eq!(
        resolve(ip("::ffff:192.0.2.1"), &headers, &trusted),
        ip("192.0.2.1"),
        "an untrusted peer is the client, canonical"
    );
}

mod element_syntax {
    use super::*;

    #[test]
    fn ports_are_dropped() {
        for (element, expected) in [
            ("203.0.113.7:51234", "203.0.113.7"),
            ("[2001:db8::7]:443", "2001:db8::7"),
            ("[::ffff:203.0.113.7]:8080", "203.0.113.7"),
        ] {
            assert_eq!(
                client_ip(TRUSTED, "10.0.0.5", &[element]),
                expected,
                "{element}"
            );
        }
    }

    #[test]
    fn anything_else_is_unusable_and_keeps_the_last_accepted_address() {
        let unusable: [&[u8]; 9] = [
            b"[::1]",
            b"fe80::1%eth0",
            b"[fe80::1%1]:80",
            b"unknown",
            b"_hidden",
            b"lb.internal",
            b"999.0.0.1",
            b"203.0.113.7:99999",
            b"\xff\xfe203.0.113.7",
        ];
        for element in unusable {
            let mut line = b"198.51.100.9, ".to_vec();
            line.extend_from_slice(element);
            assert_eq!(
                client_ip(TRUSTED, "10.0.0.5", &[&line]),
                "10.0.0.5",
                "{}",
                String::from_utf8_lossy(element)
            );
            // Behind a trusted hop, the hop is the last accepted address.
            line.extend_from_slice(b", 10.0.0.9");
            assert_eq!(
                client_ip(TRUSTED, "10.0.0.5", &[&line]),
                "10.0.0.9",
                "{}",
                String::from_utf8_lossy(element)
            );
        }
    }

    #[test]
    fn tabs_and_spaces_around_an_element_are_trimmed() {
        assert_eq!(
            client_ip(TRUSTED, "10.0.0.5", &["\t198.51.100.9\t,\t 203.0.113.7 \t"]),
            "203.0.113.7"
        );
        assert_eq!(
            client_ip(TRUSTED, "10.0.0.5", &["198.51.100.9,\t,  , 10.0.0.9 "]),
            "198.51.100.9",
            "empty elements are skipped"
        );
    }

    #[test]
    fn an_element_may_be_64_bytes_but_not_65() {
        let padded = |width: usize| format!("{:>width$}", "203.0.113.7");
        let usable = padded(MAX_FORWARDED_ELEMENT_BYTES);
        let too_long = padded(MAX_FORWARDED_ELEMENT_BYTES + 1);
        assert_eq!(usable.len(), 64);
        // Alone on its line, and after a comma.
        assert_eq!(client_ip(TRUSTED, "10.0.0.5", &[&usable]), "203.0.113.7");
        assert_eq!(
            client_ip(TRUSTED, "10.0.0.5", &[format!("198.51.100.9,{usable}")]),
            "203.0.113.7"
        );
        assert_eq!(client_ip(TRUSTED, "10.0.0.5", &[&too_long]), "10.0.0.5");
        assert_eq!(
            client_ip(TRUSTED, "10.0.0.5", &[format!("198.51.100.9,{too_long}")]),
            "10.0.0.5"
        );
    }
}

mod bounded_cost {
    use super::*;

    fn bounded<T: AsRef<[u8]>>(values: &[T], expected: &str) -> ForwardedWalk {
        let walked = walked(TRUSTED, "10.0.0.5", values);
        assert!(walked.elements <= MAX_FORWARDED_ELEMENTS, "{walked:?}");
        assert!(walked.bytes <= MAX_BYTES, "{walked:?}");
        assert_eq!(walked.client_ip, ip(expected), "{walked:?}");
        walked
    }

    #[test]
    fn a_30000_byte_element() {
        let line = format!("203.0.113.7, {}", "9".repeat(30_000));
        let walked = bounded(&[line], "10.0.0.5");
        assert_eq!((walked.elements, walked.bytes), (1, 65));
        // A whole line that is one long element.
        bounded(&["9".repeat(30_000)], "10.0.0.5");
    }

    #[test]
    fn sixteen_kib_of_commas() {
        let walked = bounded(&[",".repeat(16 * 1024)], "10.0.0.5");
        assert_eq!((walked.elements, walked.bytes), (16, 16));
    }

    #[test]
    fn twenty_trusted_elements() {
        let addresses: Vec<String> = (0..20).map(|i| format!("10.0.2.{i}")).collect();
        let line = format!("203.0.113.7, {}", addresses.join(", "));
        // 16 elements from the right: 10.0.2.19 down to 10.0.2.4.
        let walked = bounded(&[line], "10.0.2.4");
        assert_eq!(walked.elements, 16);
    }

    #[test]
    fn forty_header_lines_of_one_trusted_address() {
        let values: Vec<String> = (0..40).map(|i| format!("10.0.1.{i}")).collect();
        // The last line first: 10.0.1.39 down to 10.0.1.24.
        let walked = bounded(&values, "10.0.1.24");
        assert_eq!(walked.elements, 16);
    }

    #[test]
    fn a_30_kib_prefix_before_trusted_elements() {
        let addresses: Vec<String> = (0..20).map(|i| format!("10.0.2.{i}")).collect();
        let line = format!("{}, {}", "7".repeat(30 * 1024), addresses.join(", "));
        let walked = bounded(&[line], "10.0.2.4");
        assert_eq!(walked.elements, 16);
    }

    #[test]
    fn an_untrusted_peer_reads_nothing() {
        let line = format!("{}, 10.0.0.9", "7, ".repeat(10 * 1024));
        assert!(line.len() > 30 * 1024);
        let walked = walked(TRUSTED, "203.0.113.7", &[line]);
        assert_eq!(walked.client_ip, ip("203.0.113.7"));
        assert_eq!((walked.elements, walked.bytes), (0, 0));
    }

    #[test]
    fn an_empty_trust_list_reads_nothing() {
        let walked = walked("", "10.0.0.5", &["203.0.113.7"]);
        assert_eq!(walked.client_ip, ip("10.0.0.5"));
        assert_eq!((walked.elements, walked.bytes), (0, 0));
    }
}

/// Generated headers from trusted and untrusted addresses, garbage, empty elements and
/// ports, against a model that works on what each element is rather than its text.
mod never_client_chosen {
    use super::*;

    /// xorshift64*: a fixed seed, no dependency.
    struct Random(u64);

    impl Random {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
        }

        fn below(&mut self, bound: u64) -> u64 {
            self.next() % bound
        }

        fn chance(&mut self, percent: u64) -> bool {
            self.below(100) < percent
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum Kind {
        Trusted(IpAddr),
        Untrusted(IpAddr),
        Unusable,
        Empty,
    }

    fn address(random: &mut Random, trusted: bool) -> IpAddr {
        let host = random.below(250) as u8 + 1;
        match (trusted, random.chance(30)) {
            (true, false) => IpAddr::from([10, random.below(4) as u8, 0, host]),
            (true, true) => IpAddr::from([0x2001, 0xdb8, 0xa, 0, 0, 0, 0, u16::from(host)]),
            (false, false) => IpAddr::from([203, 0, 113, host]),
            (false, true) => IpAddr::from([0x2001, 0xdb8, 0, 0, 0, 0, 0, u16::from(host)]),
        }
    }

    /// How a usable address is written: plain, IPv4-mapped, or with a port.
    fn written(random: &mut Random, address: IpAddr) -> String {
        match (address, random.below(3)) {
            (IpAddr::V4(v4), 1) => format!("::ffff:{v4}"),
            (IpAddr::V4(v4), 2) => format!("{v4}:{}", random.below(65_536)),
            (IpAddr::V6(v6), 2) => format!("[{v6}]:{}", random.below(65_536)),
            _ => address.to_string(),
        }
    }

    fn element(random: &mut Random) -> (Kind, String) {
        let pad = |random: &mut Random| [" ", "\t", "", ""][random.below(4) as usize];
        let (kind, text) = match random.below(10) {
            0..=4 => {
                let address = address(random, true);
                (Kind::Trusted(address), written(random, address))
            }
            5..=6 => {
                let address = address(random, false);
                (Kind::Untrusted(address), written(random, address))
            }
            7..=8 => {
                let garbage = [
                    "unknown",
                    "_hidden",
                    "[::1]",
                    "fe80::1%eth0",
                    "203.0.113.7 198.51.100.9",
                    "lb.internal",
                    "10.0.0.256",
                ];
                let text = match random.below(8) {
                    7 => "1".repeat(65 + random.below(100) as usize),
                    index => garbage[index as usize].to_owned(),
                };
                (Kind::Unusable, text)
            }
            _ => (Kind::Empty, String::new()),
        };
        let text = format!("{}{text}{}", pad(random), pad(random));
        (kind, text)
    }

    /// What the walk must return, computed from the element kinds alone.
    fn expected(peer: Kind, kinds: &[Kind]) -> IpAddr {
        let mut current = match peer {
            Kind::Trusted(peer) => peer,
            Kind::Untrusted(peer) => return peer,
            _ => unreachable!("a peer is an address"),
        };
        for (examined, kind) in kinds.iter().rev().enumerate() {
            if examined == MAX_FORWARDED_ELEMENTS {
                // The bound: the last accepted address.
                return current;
            }
            match *kind {
                Kind::Empty => {}
                // An unusable element: the last accepted address.
                Kind::Unusable => return current,
                Kind::Trusted(address) => current = address,
                // The first untrusted address, with only trusted addresses after it.
                Kind::Untrusted(address) => return address,
            }
        }
        // Exhausted: the leftmost address, or the peer.
        current
    }

    /// Whether `result` is the peer or an address that every element to its right
    /// vouched for: only trusted or empty elements, all within the bound.
    fn vouched(result: IpAddr, peer: IpAddr, kinds: &[Kind]) -> bool {
        result == peer
            || kinds
                .iter()
                .rev()
                .take(MAX_FORWARDED_ELEMENTS)
                .enumerate()
                .any(|(position, kind)| {
                    let address = match *kind {
                        Kind::Trusted(address) | Kind::Untrusted(address) => address,
                        _ => return false,
                    };
                    address == result
                        && kinds
                            .iter()
                            .rev()
                            .take(position)
                            .all(|right| matches!(right, Kind::Trusted(_) | Kind::Empty))
                })
    }

    #[test]
    fn the_result_is_never_an_address_the_trusted_hops_did_not_vouch_for() {
        let trusted = trusting(TRUSTED);
        let mut random = Random(0x5eed_c11e_47ad_d4e5);
        for case in 0..20_000 {
            let peer_trusted = random.chance(85);
            let peer_address = address(&mut random, peer_trusted);
            let peer = if peer_trusted {
                Kind::Trusted(peer_address)
            } else {
                Kind::Untrusted(peer_address)
            };
            let count = 1 + random.below(24) as usize;
            let (kinds, texts): (Vec<Kind>, Vec<String>) =
                (0..count).map(|_| element(&mut random)).unzip();
            // Split into one to three non-empty header lines.
            let mut values = Vec::new();
            let mut rest = texts.as_slice();
            while !rest.is_empty() {
                let take = if values.len() == 2 {
                    rest.len()
                } else {
                    1 + random.below(rest.len() as u64) as usize
                };
                values.push(rest[..take].join(","));
                rest = &rest[take..];
            }
            let walked = walk(peer_address, &lines(&values), &trusted);
            assert_eq!(
                walked.client_ip,
                expected(peer, &kinds),
                "case {case}: peer {peer:?} sending {values:?}"
            );
            assert!(
                vouched(walked.client_ip, peer_address, &kinds),
                "case {case}: {} was not vouched for in {values:?}",
                walked.client_ip
            );
            assert!(walked.elements <= MAX_FORWARDED_ELEMENTS);
            assert!(walked.bytes <= MAX_BYTES);
        }
    }
}
