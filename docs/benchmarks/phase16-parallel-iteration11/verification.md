# Iteration 11 verification

Both worktrees were already in progress at the start of the iteration. The
source archive records the Git HEAD and SHA-256 of each selected file. All
563 RelayDB and 77 Voice Duplex entries were checked against their archive
manifests. The protection comparison covered 41 paths, with 39 unchanged
and two intentional WAL source changes.
[Archive checks](source/archive-verification.jsonl) · [Protected paths](source/protected-boundary.json)
· [Final fixture source](source-final-fixtures/)

| Check | Passing tests or checks |
| --- | ---: |
| RelayDB default workspace | 242 |
| RelayDB all-feature workspace | 485 |
| Established Native-only selection | 169 |
| Standalone research | 23 |
| Final Voice Duplex all-feature | 124 |
| Voice Duplex Python review and summary contracts | 10 |
| Release package and interoperability | 14 |

Formatting and strict Clippy passed for both RelayDB feature selections,
the standalone research workspace and Voice Duplex. The locked dual and
SQLite-free Native CLI builds and final Voice Duplex build passed. The
package check used the corresponding frozen CLI hashes. The extracted
Native package passed the normal and build dependency graph, dynamic library,
defined symbol, clean runtime file and archive audits. SDK, CLI, MCP,
macOS Studio, compatibility conversion and crash-recovery checks passed.
[Workspace commands and outcomes](verification-database/workspace/summary.jsonl) ·
[Native-only suite](verification-database/native-only.log) ·
[Voice checks](verification-voice-v5/status.txt) ·
[CLI hashes](release-final/relaydb.sha256) ·
[Voice hash](release-voice-v5/executable.sha256) ·
[Package commands and outcomes](package/status.txt)

```sh
export SHERPA_ONNX_LIB_DIR=/path/to/pinned/sherpa/lib
bash scripts/phase16/run_iteration11_verification.sh /path/to/new-db-verification database-tests
bash scripts/phase16/run_iteration11_verification.sh /path/to/new-voice-verification voice-tests
bash scripts/phase16/run_iteration11_verification.sh /path/to/new-release-logs releases
PYTHONDONTWRITEBYTECODE=1 python3 scripts/phase16/freeze_iteration11_source.py /path/to/new-source-captures
bash scripts/phase16/verify_iteration11_release.sh /path/to/new-package-verification \
  /path/to/new-package-staging /path/to/new-source-captures/relaydb.tar.gz
```
