# Early Upstream Responses During Uploads

## Problem

When an upstream answers before reading the whole request body and then closes the connection (common for an early `413` or `401` on a large upload), Vanguard answers `502` instead of relaying the upstream's response.

## Verified Facts

- At `55d95c6`, a test upstream that read the first body frame, responded `200`, and dropped the unread body made the gateway answer `502` while the client was still uploading (`proxy/src/streaming_tests.rs`, before the test upstream was changed to keep draining).
- When the upstream keeps reading after responding, the response head reaches the client before the upload finishes.
- Hyper's HTTP/1.1 client reports the write failure on the request future when the server closes mid-body; the forwarder maps any send error to `502`.

## Open Questions

- Does Hyper deliver the already-received response head when the request write fails afterwards, and in which order do the events arrive?
- What does Kong 3.9.5 (nginx) relay in this case, and with which `Connection` handling for the client?

## Next Useful Investigation

Reproduce with a raw TCP upstream that writes a full `413` response and then closes, against Hyper's client directly. If the head is available, return it and close the client connection after the response instead of answering `502`. Compare with Kong using the same upstream.
