# Controlled Native beta bootstrap and restore

The final smoke used the retained Iteration 9 SQLite-free RelayDB executable,
the Iteration 10 Voice Duplex stage-trace candidate, and the pinned local
Zipformer, LFM and Pocket launch assets. It checked authenticated Native
capabilities, local cascade readiness, an unauthorized application key, an
authenticated Voice Duplex WebSocket session that reached readiness and
terminated, and a durable document commit. It backed up to a new directory,
restored to a fresh root and recovered the document and ended session with
the same tenant credential. It found zero
SQLite-format files across the live, archive and restored inventories.
Each process has a separate log and exit status. The smoke passed with HTTP
proxy variables pointing to an unavailable loopback port and bypass variables
cleared in the parent. [Pinned inputs](current-pins.json) ·
[Final smoke outcome](session-smoke.jsonl) · [Process ledger](session-smoke/) ·
[Operator workflow](../../../VOICE_NATIVE_BETA.md)

The original health-only run passed while masking the mismatch between the
default application principal and the custom beta tenant. The hardened
probe initially hit its readiness response cap. Both attempts remain
archived. The final profile verifies bootstrap, WebSocket coordination,
shutdown and recovery on disposable state. The independently timed speech
workload records actual inference. [Health-only capture](smoke/) ·
[Readiness-cap failure](loopback-smoke.stderr)

The same authenticated readiness, termination and restore fixture passed on
the frozen Iteration 10 Native release. [Release input fingerprints](iteration10-release-pins.json) ·
[Release smoke result](iteration10-release-smoke.jsonl)
