# Frozen release verification

Both locked Apple Silicon release candidates retained their build fingerprints throughout the checks. The dual executable uses SQLite WAL/FULL by default. The separate Native executable has no SQLite runtime dependency. The native audit checked the Cargo release fingerprint, normal and build dependencies, linked libraries, defined symbols, build artifacts, and live, archived, reopened and restored files. The dual control demonstrated SQLite detection. Both extracted profiles passed the lost-acknowledgement recovery check.

| Stage | Result |
| --- | --- |
| Dual and Native ZIPs | Packages, extracted smoke, digest checks and final archive verification passed. |
| Legacy formats 2 and 3 | Offline conversion to format 4 passed. The original archives remained unchanged. The restored Native roots preserved revocation and idempotency receipts. |
| Secure interoperability | Python, JavaScript, Dart and Rust SDK checks passed across graph and memory. Scoped memory MCP inspected evidence and denied delegated writes on both backends. The test recovered after terminating each disposable server with acknowledged memory state. |
| Local MCP and skills | Portable installed skills and the real stdio server passed. The private-CA HTTPS reference fixture passed. The dual ZIP verifier matched both MCP report hashes and executable identities. |
| macOS Studio | The pinned compatible Iteration 4 Studio executable passed the local operator and scoped agent paths on both candidates, including the memory inspector and backup. |

The first Native independence invocation stopped during import because the system Python lacked `websockets`. Its traceback and exit remain in the raw run. The same audit passed through the existing SDK Python environment using both unchanged archives and release binaries. The runner now selects that environment and checks the dependency in preflight. [Initial status](status.txt) · [Retry status](retry-status.txt) · [Reconciled status](resolved-status.json) · [Native audit](native-independence/summary.json) · [Archive record](verify-dual-archive.log)

Run the corrected script after all builds and measured workloads have ended. It needs loopback access and the existing macOS Studio accessibility test permission. Choose new directories for both evidence and packages.

```sh
bash scripts/phase16/verify_iteration6_release.sh \
  docs/benchmarks/phase16-parallel-iteration6/verification/interoperability-repeat \
  target/phase16-iteration6-packages-repeat \
  docs/benchmarks/phase16-parallel-iteration6/source/relaydb.tar.gz
```

Hosted Windows, signed provenance, public-CA deployment, dedicated performance and physical durability qualification remain separate. These archives were staged locally. [Local package and executable digests](packages.sha256) · [Capture manifest](captures.sha256)
