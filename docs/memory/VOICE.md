# Persistent memory and voice

Applications can remember durable facts using a finalized turn's `SessionFence` as a conversation source. RelayDB verifies the saved turn before accepting it and rechecks the authorized source on recall. Applications should finalize the turn before invoking extraction or embedding and can pass structured claims or embeddings computed asynchronously.

A recall can include conversation history and semantic conversation memory from the existing voice context operation. Set `query.voice_fence` to the current session fence and `query.conversation` to an object with `budget_bytes` and an optional `query_embedding`. The service checks the same session generation and turn epoch before context assembly, in the returned voice context and again before returning the combined response. A stale fence returns `STALE_FENCE`.

A delegated caller needs both persistent memory read and voice read with compatible collection access. The joined context shares the reply's byte and estimated-token bounds. Voice embedding values belong to the existing conversation memory space and are independent of the embedding metadata on persistent records. A request can also recall persistent data without a voice join. There are no additional model calls or durable partial transcript writes in this retrieval path.
