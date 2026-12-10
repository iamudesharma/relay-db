# Iteration 10 verification ledger

Both locked Apple Silicon application release builds passed. Their frozen
identities are recorded alongside the independently timed Voice Duplex
candidate. Both RelayDB CLI builds report the gated inbox. The workspace
default suite passed 241 tests and the all-feature suite passed 481. The Voice Duplex preflight passed strict
Clippy, formatting and all 116 active tests, including the output-queue
refusal classification regression. [Release fingerprints](frozen-release-executables.sha256) ·
[Workspace commands](workspace/summary.jsonl) · [Voice Duplex preflight](../voice-integrated-preflight/status.txt)

All 14 extracted-package checks passed. Native passed the SQLite-free
dependency, defined-symbol, archive and runtime audit, plus recovery after
process termination. The compatibility build verified legacy conversion.
The package fixture also ran authenticated Rust, Python, JavaScript and Dart
controls, scoped stdio and private-CA HTTPS MCP, and existing Studio checks
against both backends. [Package ledger](../package/status.txt) ·
[Native independence](../package/native-independence/summary.json)

The Native-only selection passed 167 active tests across 18 groups, retaining
the established selection and adding the inbox group. The standalone research
suite passed 23 tests, formatting and strict Clippy. The locked Voice Duplex
release passed with the diagnostic follow-up. [Native-only tests](native-only.log) ·
[Native-only Cargo graph](native-tree.log) ·
[Research commands](workspace/summary.jsonl) · [Voice release fingerprint](../voice-integrated-preflight/release.sha256)

The prebuild revealed that the reviewed-transcript expiry test accessed a
field newly encapsulated by the inbox write fence. The test still verifies
the exact retained deadline and exercises the expired fence through the
constructor. Initial integrated Clippy reported the test-only accessor in
the default feature set and two unnecessary clones in the inbox test. The
rechecks passed with the final feature guard and slice assertions. The release
runtime sources are unchanged by those test fixes.
[Prebuild failure](workspace-all-features-prebuild.log) ·
[Default strict Clippy recheck](default-clippy-recheck/summary.jsonl) ·
[All-feature strict Clippy recheck](all-features-clippy-recheck/summary.jsonl) ·
[Reconciled final results](reconciled-results.json)

The final frozen Voice Duplex executable ran two real local speech turns
against each frozen Iteration 10 RelayDB release. Both sessions ended
durably, with all four turns passing the transcript and delivered-PCM
checks. This is a single-session correctness regression alongside the
separate five-minute concurrency evidence.
[SQLite capture](../voice-final-sanity/sqlite/summary.json) ·
[Native capture](../voice-final-sanity/native/summary.json)

The 586 Iteration 9 capture entries and retained database and Voice Duplex
release fingerprints matched. The release source archive, test revisions
and protected Native source boundary have separate records.
[Historical artifact checks](../archive-recheck/status.txt) ·
[Release source](../source-verified/archive-checks.jsonl) ·
[Final regression source](../source-regression-final/archive-checks.jsonl) ·
[Protected paths](../source-verified/protected-boundary.json)
