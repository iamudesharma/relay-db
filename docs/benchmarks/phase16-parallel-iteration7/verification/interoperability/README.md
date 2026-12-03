# Iteration 7 release interoperability

All 14 stages passed on the final dual and Native-only release executables. The local checks staged and inspected both ZIPs, converted legacy archives, exercised graph and memory SDK operations with recovery, tested both Studio profiles, and verified stdio and private-CA HTTPS MCP. The Native package passed the extracted dependency, linkage, symbol and SQLite-file checks, backup and restored-root checks, and the interrupted acknowledgement fixture. [Resolved stage ledger](resolved-status.json) · [Native audit](native-independence-retry/summary.json) · [Native linkage evidence](native-independence-retry/native-link-audit.json) · [Recovery evidence](native-independence-retry/native-lost-ack.json)

The first wrapper exited 1 because Cargo was relinking the Native release artifact while the audit resolved its fingerprint. The other 13 stages passed in that wrapper. The staged ZIP executables were byte-identical to both final relinked executables. Rerunning only the extracted audit against the same two ZIPs and source archive passed. The initial transcript and failure remain preserved. [First stage ledger](status.txt) · [First audit](native-independence.log) · [Archive comparison](staged-candidate-comparison.json) · [Retry ledger](retry.status)

## Reproduce

Complete the two locked release builds and freeze the source archive before running the wrapper on Apple Silicon. The Studio fixture uses the pinned application and existing accessibility permissions. All listeners are local and the package output stays in the local staging directory.

```sh
bash scripts/phase16/verify_iteration7_release.sh \
  /tmp/relaydb-i7-interop /tmp/relaydb-i7-packages \
  docs/benchmarks/phase16-parallel-iteration7/source/relaydb.tar.gz
```

The wrapper pins and adapts the successful Iteration 6 fixture. It can emit the exact expanded runner with `--print-runner`. The hardened audit requires the linked Cargo binary and its release fingerprint to remain available throughout inspection. [Executable and source fingerprints](executables-and-source.sha256) · [Package fingerprints](packages.sha256) · [Evidence manifest](captures.sha256)
