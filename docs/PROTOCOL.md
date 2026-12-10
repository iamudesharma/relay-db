# Protocol v1

Start the local server with `relaydb --data-dir ./data serve`. It binds to
loopback. Both `POST /v1/command` and the `GET /v1/ws` WebSocket upgrade
require an existing partition API key in the `Authorization: Bearer` header.
The credential determines the tenant and partition. The protocol exposes no
raw SQL or ownership commands.

Send a JSON command envelope. HTTP reads one envelope per POST. WebSocket
reads one text frame per envelope. The server returns the request ID on
success or on correlated errors. WebSocket command replies and subscription
frames can interleave. Up to eight commands can run concurrently per socket. Correlate responses
by request ID and wait for the prior response when command order matters.

```json
{"version":1,"request_id":"get-1","command":{"op":"get","collection":"chat","id":"m1"}}
```

Supported operations are `get`, `list`, `transact`, `event_head`, `replay`,
`ephemeral_get`, `ephemeral_set`, `ephemeral_increment` and `ephemeral_append`. `subscribe`,
`unsubscribe`, `ephemeral_subscribe` and `ephemeral_unsubscribe` require a
WebSocket. A socket may hold one durable and one ephemeral subscription.

- `transact` accepts `mutations`, optional `idempotency_key`, and optional
  `priority` (`realtime` or `bulk`). A deadline can expire while an admitted
  write continues. Retry with the same key and payload when the result is
  unknown.
- `list` accepts `collection`, optional `after_id` and up to eight records.
  `replay` accepts optional `after`, optional `filter` and up to 100 events.
- An ephemeral update is a full snapshot with an opaque version and remaining
  TTL. An empty expected version on `ephemeral_set` requires the key to be
  absent. Omitting it gives unconditional replacement. Append checks the
  version and the UTF-8 byte offset before applying a text suffix. It returns
  the reconstructed snapshot.
- Unknown request and command fields are rejected. Unsupported versions return
  `UNSUPPORTED_VERSION`. Typical errors include `UNAUTHORIZED`,
  `OVERLOADED`, `RESYNC_REQUIRED` and `EPHEMERAL_GAP`.

The server caps accepted sockets, limits requests to 512 KiB, sets command
and send deadlines, and issues WebSocket heartbeat pings. The application
or gateway owns request-rate quotas. RelayDB can return `OVERLOADED` when
resource admission reaches capacity. Timeout bounds apply to the transport
and dispatcher.
A connected Rust SDK supports sending correlated commands and reading events.
Automatic reconnect, browser authentication and public TLS deployment are
tracked for later work.

[Axum WebSocket transport](https://docs.rs/axum/0.8.9/axum/extract/ws/).

## Access tokens and named subscriptions

Both transports accept a partition API key or a short-lived access JWT as the
bearer credential. `POST /v1/access` accepts an API key and returns
`access_token` and `expires_at` (Unix seconds). Continue to use the key only
where its scope and lifetime are intended. Scope and live credential status
are resolved on the server. [Credential roles and lifecycle](SECURITY.md).

Use `follow` to open a named partition consumer. Fields are `consumer`,
optional `after` or `resume_token` (mutually exclusive), and `filter`.
Omitting both resume inputs uses the saved checkpoint if one exists, otherwise
it starts at the observed head. A client should apply a page before sending
`acknowledge` with the active `subscription_id` and page `cursor`.
Acknowledgements cannot advance beyond the position delivered to the socket.
The response returns the stored cursor, a single-use `resume_token` and
its expiration. If the token has already been consumed or expired, reconnect
with the same authenticated credential, consumer and filter and omit it to
use the saved checkpoint. A changed filter requires a different consumer.
The maximum is 128 checkpoint names per credential.

A `tenant_reader` can call `tenant_partitions` with an optional
`after` partition ID (32 per page). `tenant_replay` and `tenant_subscribe`
accept `partitions` entries containing `partition_id` and optional `after`,
plus a common `filter`. Each request can follow up to eight explicit
partitions, with independent cursors and ordering. Replay without an offset
starts at the beginning or returns `RESYNC_REQUIRED` if history expired. Live subscribe without an offset begins at that
partition's head. `tenant_events` messages contain pages for the selected
partitions. Aggregate subscribers persist per-partition cursors on the client.
Use `tenant_unsubscribe` to close the fan-out.

## Voice sessions

The voice commands carry the authenticated partition's session ID, generation
and turn epoch. HTTP and WebSocket share the session, transition and commit
commands. WebSocket adds `voice_watch` and `voice_unwatch` for immediate
cancellation events. [Voice session contract](VOICE.md).

Use `voice_manage` with a nested `request` object tagged by `action` for
lease, playback, context, memory, snapshot and tool operations. Responses are
tagged with `kind` and carry their payload in `data`.

```json
{
  "version": 1,
  "request_id": "context",
  "command": {
    "op": "voice_manage",
    "request": {"action": "context", "session_id": "call-1", "budget_bytes": 8192}
  }
}
```

Use `voice_finalize` for an aligned or leased turn, `voice_owned_advance`
to advance with a lease, and `voice_interrupt_playback` to seal a final
acknowledgement on interruption. `voice_frame_publish` requires a lease
and an ordered frame. Serialize frame submissions when their order matters.
WebSocket commands `voice_frames` and `voice_frames_close` control one live
media subscription per socket. The server sends `voice_frame` messages
and closes that subscription on a media gap or stale fence.

## Phase 4 transport additions

`POST /v1/ws-ticket` accepts a bearer credential, then returns a single-use
20-second ticket for browser-compatible WebSocket authentication. The client
offers `relaydb.v1` and `ticket.TICKET` as subprotocols. Only `relaydb.v1` is
returned by the server. One configured exact browser origin is supported.

The optional `POST /v1/rtc/offer` endpoint negotiates an authenticated
DataChannel peer. The ordered reliable channel uses the same command
envelope. See the [WebRTC and SDK contract](WEBRTC.md) for profile
restrictions, limits and supported client runtimes.


## Phase 5 memory and fan-out

`memory` wraps a tenant-scoped `request` with action `get`, `upsert`,
`delete`, or `search`. `tenant_documents` accepts `partitions`, `collection`
and `id`. The response yields a partition ID and optional versioned document
for each selected partition. Protected operations can return `MAINTENANCE`
with HTTP 503 while the owner drains the runtime.
[Request bounds, examples and administration](PHASE5.md).

A SQLite capacity failure returns `STORAGE_FULL` and HTTP 507. Free
capacity and retry the original mutation using the same idempotency key.
[Storage incident handling](PHASE6.md#storage-incidents).
