# Transport evaluation

Keep authenticated HTTP and WebSocket as the baseline. WebRTC DataChannels
reuse the same versioned dispatcher when a deployment needs an ICE-negotiated
data path. The engine and its durability rules are independent of the
adapter.

| Candidate | Fit | Decision |
| --- | --- | --- |
| QUIC | Independent secure streams and connection migration suit native clients. An adapter would need certificate and ALPN policy, bounded stream admission, UDP reachability tests, and defence against replay of mutating early data. | Defer until a native deployment needs it. Keep writes outside early data in any prototype. |
| Unix sockets | Useful for local nodes that already share an OS identity and runtime directory. Requires socket file permissions, stale socket cleanup and a platform-specific credential model. | Consider for local administration. Preserve the portable loopback API. |
| gRPC | Typed streaming and code generation are a good fit for service-to-service SDKs. A second schema adds compatibility work, and browsers need a bridge or web transport. | Defer until a concrete service integration needs generated RPC contracts. |
| CBOR or MessagePack | Binary encoding could reduce JSON overhead, especially for media bytes, while retaining the same command model. Requires explicit negotiated framing, bounded decoding and compatibility fixtures. | Benchmark before implementing. Keep the JSON v1 contract and its current size limits. |

Any future adapter must pass the same authorization, pressure, idempotency,
cursor-expiry and restart-replay tests. Preserve the partition scope and
treat retries after ambiguous write outcomes as application decisions.

[QUIC RFC 9000](https://datatracker.ietf.org/doc/html/rfc9000),
[gRPC streaming concepts](https://grpc.io/docs/what-is-grpc/core-concepts/),
[Tokio UnixListener](https://docs.rs/tokio/latest/tokio/net/struct.UnixListener.html),
and [CBOR RFC 8949](https://datatracker.ietf.org/doc/html/rfc8949).
