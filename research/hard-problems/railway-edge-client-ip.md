# Railway Edge Client IP

## Problem

`VANGUARD_TRUSTED_IPS` makes Vanguard take the client IP from `X-Forwarded-For` when the TCP peer is a listed proxy (`trusted-client-ip` change, `design.md` "Client IP"). On Railway, public traffic reaches Vanguard's HTTPS listener through Railway's HTTP edge. Trusting the edge needs its source addresses as a range, and the edge's handling of `X-Forwarded-For` must be one Vanguard's right-to-left walk can rely on. Neither is published, so the deployment guidance is to leave the list empty on Railway, and every public client looks like the edge to caller groups, `ip-restriction` and `rate-limiting`.

## Verified Facts

- Railway's official [Specs & Limits](https://docs.railway.com/networking/public-networking/specs-and-limits.md) page (read 2026-12-17) lists the request headers the edge sets: `X-Real-IP` "for identifying client's remote IP", `X-Forwarded-Proto` (always `https`) and `X-Forwarded-Host`. It does not mention `X-Forwarded-For`, does not say whether client copies are replaced, and lists no edge source addresses or ranges.
- [Edge Networking](https://docs.railway.com/networking/edge-networking) describes the edge proxy terminating TLS and adding headers, without addresses.
- Internal callers reach Vanguard over the private network (`design.md`, Deployment Rule) and can send any forwarding header, so a trust list must never cover the addresses they connect from.
- Vanguard reads only `X-Forwarded-For`, never `X-Real-IP` (`trusted-client-ip` design, Decision 8 and Kong differences).

## Unverified (forum replies, some conflicting)

Railway staff replies on Central Station, not official documentation: threads [1](https://station.railway.com/questions/security-clarification-x-forwarded-for-fb0bba28), [2](https://station.railway.com/questions/supported-trust-model-for-client-ip-head-aafb68bc) and [3](https://station.railway.com/questions/which-header-should-i-rely-on-for-real-c-d78a6f96) were read for the `trusted-client-ip` analysis; a search on 2026-12-17 found more on the same questions, such as [4](https://station.railway.com/questions/which-client-address-headers-does-the-ra-fb9e36d7) and [5](https://station.railway.com/questions/need-authoritative-railway-client-ip-p-b7a7b4bd). Between them they say:

- the edge overwrites `X-Forwarded-For` and `X-Real-IP`, replacing client copies; an older reply says instead that it appends the client to `X-Forwarded-For` without stripping client values;
- the edge's socket addresses are not a published or stable range, and there is no signed ingress header;
- private-network callers bypass the edge;
- behind a third-party CDN in front of Railway, the headers name the CDN.

## Open Questions

- From which addresses does the edge connect to a service? Is there a stable range, per region or global, that can go in `VANGUARD_TRUSTED_IPS` without also covering private-network callers?
- Does the edge replace or append `X-Forwarded-For`, and how many entries does it write? If it writes its own hop after the client, that hop must be trusted too.
- Could Vanguard tell edge connections apart some other way (a dedicated listener only the edge reaches), so that trusting the edge does not mean trusting a range that private callers share?

## Next Useful Investigation

Deploy a probe service on Railway with a public domain that logs the socket peer and every forwarding header. From two outside networks, send requests with and without a spoofed `X-Forwarded-For`, and from a second service over `*.railway.internal`. Record the peer addresses (over several days and deploys), whether client values survive, and the number of `X-Forwarded-For` entries. Ask Railway support for a written statement of the edge's address range and header contract.

## Acceptance

Remove this note when the Railway trust configuration is decided from verified facts: either a documented `VANGUARD_TRUSTED_IPS` value for Railway with tests or a probe record showing private callers cannot fall inside it, or a recorded decision that Railway deployments keep the list empty (with `design.md` saying so).
