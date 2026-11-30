# WebRTC and client SDKs

RelayDB builds without WebRTC by default. To enable the optional Rust
DataChannel adapter on an existing data directory:

```sh
cargo run --locked -p relay-cli --features webrtc -- \
  --data-dir ./data serve --webrtc
```

## Signaling and channels

Send a partition API key or access JWT as the bearer credential on
`POST /v1/rtc/offer`. Supply a JSON object with `sdp` after ICE gathering has
finished. The response is a JSON SDP answer containing its gathered
candidates. The offer admits one application media section and at most 32
candidates. This is full-offer ICE, so reconnect by negotiating a fresh peer.
The channel inherits the credential's partition, role, revocation and expiry.

- `relaydb.v1` is ordered and reliable. It supports normal database
  operations and durable partition subscriptions with replay and cursors.
- `relaydb.ephemeral.v1` is unordered and uses a retransmission limit of up
  to three or a lifetime up to five seconds. It accepts ephemeral get,
  replaceable set and snapshot subscription commands. Durable writes and
  incremental operations must use the reliable path.
- Use WebSocket for multi-partition live fan-out and voice frame
  subscriptions, and use HTTP or WebSocket when a response exceeds the
  DataChannel limit. A peer exchanges up to 16 KiB per JSON message.
  Messages are bounded individually. The adapter does no application-level
  fragmentation. It closes a congested channel instead of silently dropping
  durable subscription frames.
- The server allows up to 32 active peers and at most one channel per
  profile per peer. Request correlation and cursor checks are shared with
  WebSocket. Send periodic traffic on receive-only sessions to maintain
  activity. The JavaScript SDK's reconnecting subscription sends a
  heartbeat when using a custom transport. Peer lifetime is capped at
  ten minutes.

The HTTP server listens on loopback. Default ICE is loopback-only. Explicit
`--rtc-lan` permits ordinary host ICE and optional STUN/TURN configuration.
Use `--webrtc --rtc-lan --rtc-ice-config PATH` to load a JSON array of servers
from a local file. Each entry contains `urls` and, for TURN, `username` and
`credential`. Keep the file outside version control. The API provides no
endpoint that discloses these credentials. Browser-side ICE settings are
configured by the client. A loopback TURN relay was verified with relay-only ICE on the client.
Public deployment needs its own TLS, NAT and firewall verification.

[webrtc-rs DataChannel API](https://docs.rs/webrtc/0.14.0/webrtc/data_channel/struct.RTCDataChannel.html).

## SDK matrix

| SDK | Implemented transports | Verified runtime |
| --- | --- | --- |
| Rust | WebSocket with reconnect and replay | Native macOS |
| Python | HTTP and WebSocket with reconnect and replay | Python 3.15, macOS |
| JavaScript/TypeScript | HTTP, WebSocket and browser WebRTC | Node 24, Chrome on macOS, TypeScript declarations |
| Dart/Flutter | HTTP and WebSocket using Dart native and web transport APIs | Dart 3.14 VM and compiled Dart in Chrome |

For browser clients, configure one exact `--browser-origin`. The SDK
exchanges an authorized HTTP request for a short-lived, single-use WebSocket
ticket. The ticket travels in the upgrade subprotocol list. The persistent
credential is absent from the URL, and an unapproved browser origin is
rejected. Producers should use a limited or expiring credential.

The reconnect helpers advance a cursor only after the application handler
succeeds. An application can persist that cursor when it commits its own
work. A reconnect uses the last handled cursor. Errors such as
`RESYNC_REQUIRED` stop the helper and require resynchronization. Writes
are ordinary commands and are never automatically replayed. Browser RTC
support uses the platform's `RTCPeerConnection`. The other SDKs retain
WebSocket for realtime operations. Mobile device, Safari, Firefox and
public-network tests remain separate.

## Reproduce interoperability checks

```sh
cargo test --locked --workspace --no-default-features
cargo test --locked --workspace --all-features
(cd sdks/python && uv sync)
(cd sdks/dart && dart pub get && dart analyze)
python3 scripts/verify_phase4_sdks.py --relaydb /path/to/relaydb \
  --python sdks/python/.venv/bin/python
(cd sdks/dart && dart compile js test/web_compile.dart -o /tmp/relaydb-probe.js)
python3 scripts/verify_phase4_browser.py --relaydb /path/to/webrtc-enabled/relaydb \
  --chrome /path/to/chrome --dart-js /tmp/relaydb-probe.js
```

With a local server and partition credential, run the provider-neutral
`node examples/phase4_voice_bridge.mjs` example with `RELAYDB_ENDPOINT`
and `RELAYDB_API_KEY` set. It uses bounded frame admission and observes an
interruption without an external model provider. Browser WebRTC here is a
data adapter. The example neither opens the microphone nor plays audio.

[Optional transport evaluation](TRANSPORTS.md).
