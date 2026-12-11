# Iteration 9 verification

The locked dual-backend and Native-only CLI releases passed the 14 extracted
package checks on Apple Silicon. The Native audit verifies normal and build
dependencies, defined executable symbols, live files, archive restoration and a
process termination with an unread acknowledgement. The compatibility release
also exercised legacy migration. The SDK, CLI, stdio MCP, private-CA HTTPS MCP and
pinned Studio controls are in the same ledger. [Package checks](interoperability/status.txt)
· [Native audit](interoperability/native-independence/) · [Package fingerprints](packaged-release-executables.sha256)

The locked release recheck produced a different dual-backend executable. The
retained voice qualification executable and the separately packaged build have
independent fingerprints. The Native-only release matched its original identity.
[Voice qualification fingerprints](release-executables.sha256) · [Hash recheck](release-recheck.sha256.log)

Initial integrated checks exposed two failures. A materialized aggregate near
the exact integer boundary could lose one unit during the private JSON
round-trip. The new encoding preserves the finite Float64 bits. The linked-job
checkpoint integration fixture later exceeded the default debug test stack.
The revised fixture boxes its large job futures and passed again at the default
stack size. [Initial workspace run](workspace/summary.jsonl) · [Checkpoint and numeric regression evidence](../../phase16-iteration9-checkpoints-numeric/README.md)

The Voice Duplex controller harness verified playback acknowledgements and
signed reconnect. The live model and context controls have their own ledgers.
[Controller capture](browser-playback.log) · [Voice controls](../voice-controls/status.txt)

The final workspace run passed 240 default and 476 all-feature tests. The
Native-only run passed 164 tests across the previous selection plus the
checkpoint integration group. Strict
Clippy and formatting passed for both profiles. The standalone research
suite passed 23 tests and its strict Clippy and formatting checks passed.
Voice Duplex passed 115 active Rust tests, its strict Clippy, formatting,
locked release build and ten post-call review tests.
[Workspace commands and counts](workspace-verified/summary.jsonl) · [Native-only suite](native-only-verified.log) · [Research ledger](workspace/summary.jsonl) · [Voice Duplex ledger](voice-trace-status.txt)

All 471 historical Iteration 8 capture hashes and both Iteration 8 releases
were rechecked. The current source archives and their file manifests were
also independently verified.
[Historical capture recheck](iteration8-captures-recheck.log) · [Source archive recheck](../source-verified/archive-checks.jsonl)
