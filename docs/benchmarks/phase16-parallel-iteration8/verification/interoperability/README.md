# Iteration 8 release interoperability

All 14 local release stages passed on the first run and the outer wrapper exited zero. The checks staged and inspected the Apple Silicon dual and Native-only ZIPs, converted legacy Native archives, exercised SDK graph and memory APIs on both engines, tested both Studio profiles, and verified scoped MCP over stdio and private-CA HTTPS. [Stage ledger](status.txt) · [Outer wrapper exit](../interoperability-launch.exit)

The extracted Native package passed the Cargo dependency, dynamic library, defined symbol, release artifact and database-file checks. The restored root passed functional verification. On each engine the verifier observed a durable commit while withholding its reply, forced SIGKILL, and recovered both documents and change events. An exact retry returned its original result, and changing the mutation under the same idempotency key was refused. [Native audit](native-independence/summary.json) · [Linkage details](native-independence/native-link-audit.json) · [Native recovery](native-independence/native-lost-ack.json) · [SQLite recovery](native-independence/sqlite-lost-ack.json)

Both ZIP payloads match the frozen release executables. The staged package files, captured executable and source digests, and wrapper logs remain local. Timed qualification and public deployment have separate gates. [Executable and source fingerprints](executables-and-source.sha256) · [ZIP fingerprints](packages.sha256) · [Evidence manifest](captures.sha256)

## Reproduce

Finish both locked release builds and freeze the source archive before running on Apple Silicon. The wrapper adapts the checksum-pinned Iteration 7 fixture. The Studio stage uses the existing pinned application. The transport tests bind loopback only.

```sh
bash scripts/phase16/verify_iteration8_release.sh \
  /tmp/relaydb-i8-interop /tmp/relaydb-i8-packages \
  docs/benchmarks/phase16-parallel-iteration8/source/relaydb.tar.gz
```
