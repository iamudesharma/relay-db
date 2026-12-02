# Voice agent integration

Resolve the caller to an authorized tenant and partition in the application. Use a separately scoped agent credential for context and customer preference reads. Store stable preferences as explicit project memories with source references and validity bounds. Use the current [context schema](AGENT_MEMORY.md) to request a small candidate set with a short per-call deadline.

Resolve preferences before generating a response, or update them after a finalized turn. Keep capture, media transport, interruption fences and playback on the direct RelayDB SDK or existing WebRTC path. Handle context timeouts in the application so retrieval latency does not block playback. [Voice runtime](VOICE.md) · [WebRTC](WEBRTC.md).

The [Voice Duplex local qualification](benchmarks/voice-duplex/README.md) covers the external Rust application adapter, actual audio workloads, interruption, database recovery and the five-backend comparison.

Iteration 6 adds opt-in reuse of up to eight authenticated RelayDB connections. A socket returns to the pool after a correlated reply. Cancellation and a failed exchange discard it so a late reply cannot satisfy another request. The RelayDB transcript queue stores finalized text, and provider shutdown can proceed while it drains. The optional post-call path emits scoped workflow state while keeping summary and extraction external. [Iteration 6 voice and runtime evidence](benchmarks/phase16-parallel-iteration6/README.md)
