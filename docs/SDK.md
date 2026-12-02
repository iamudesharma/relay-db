# RelayDB SDKs

All remote agent SDK methods use the same scoped application API. Capability discovery returns a dynamic catalogue for the current credential. Tool calls return the complete envelope including `result`, `evidence`, `consistency` and `next_cursor`.

| Language | Entry point | Discovery | Invoke a tool |
| --- | --- | --- | --- |
| Rust | `relay_client::agent::AgentClient` | `capabilities(bearer)` | `call(bearer, name, json!(args))` |
| Python 3.11+ | `relaydb.RelayClient` | `await client.capabilities()` | `await client.call_tool(name, args)` |
| JavaScript and TypeScript | `RelayClient` from `sdks/javascript` | `await client.capabilities(signal)` | `await client.callTool(name, args, signal)` |
| Dart and Flutter | `package:relaydb_client/relaydb_client.dart` | `await client.capabilities()` | `await client.callTool(name, args)` |

Construct each SDK with an HTTP loopback origin or HTTPS origin and supply the credential from the caller's secret store. Rust accepts a deadline and receives the credential at each request. The other SDKs use the credential configured at construction. Invalid, expired or insufficient credentials surface as protocol errors with a machine-readable code. Network failures and deadlines can surface as transport exceptions. Obtain stable tool names and JSON input schemas from discovery. 

```python
import asyncio
import os
from relaydb import RelayClient

async def main():
    client = RelayClient("http://127.0.0.1:7400", os.environ["RELAYDB_API_KEY"])
    available = await client.capabilities()
    if any(tool["name"] == "relaydb_v1_record_get" for tool in available["tools"]):
        print(await client.call_tool("relaydb_v1_record_get", {"collection":"notes","id":"adr-004"}))

asyncio.run(main())
```

Existing authenticated HTTP and WebSocket commands remain available through conventional partition credentials. Use the existing direct WebSocket or WebRTC SDK path for live audio. Obtain context through the scoped application API outside the critical audio loop. Rust applications with local owner authority can embed `relay-core`; applications that need enforced credential boundaries use the authenticated service.

## Vector and full-text retrieval

Use `search` on the Python, JavaScript and Dart clients, or `send_search` on the Rust WebSocket client. All four use the same authenticated protocol on graph-enabled builds. A search definition is part of `graph_transact`. Typed vector properties, exact identifier lookup, BM25, exact or approximate vector ranking, graph eligibility and pagination share that collection scope. The JS package exports typed request and response shapes. Python and Dart return protocol records. [Examples and result contracts](PHASE10_VECTOR_FULLTEXT.md) · [Live SDK checks](benchmarks/phase10-vector-fulltext/verification/README.md)

## GraphRAG sources and evidence

Use `graphrag` in Python, `graphRag` in JavaScript and Dart, or `send_graphrag` in the Rust graph-enabled client. Each receives the collection name and a typed operation on the same authenticated tenant and partition. Use `begin`, `stage` and `publish` to ingest a version, `status` to resume a job, and `context` to retrieve bounded source quotations and graph paths. A context request can join conversation history using a current voice fence. Delegated credentials use the discovered GraphRAG read and write tools. Retrieval planning and index maintenance have independent delegated scopes. [GraphRAG API and limits](PHASE11_GRAPHRAG.md) · [Verified SQLite sessions](benchmarks/phase11-graphrag/interop-v3-sqlite.log) · [Verified native sessions](benchmarks/phase11-graphrag/interop-v3-native.log)

## Versioned persistent memory

Use `persistent_memory` in Python, `persistentMemory` in JavaScript and Dart, or `send_persistent_memory` in the Rust WebSocket client. Choose `private` or `shared` within the authorized partition and collection. The authenticated protocol distinguishes write receipts, individual records, history, pages and bounded context. Delegated credentials use the discovered `relaydb_v1_persistent_memory_read` and `relaydb_v1_persistent_memory_write` tools. [Operations and examples](PHASE12_INTELLIGENT_MEMORY.md) · [SQLite interoperability](benchmarks/phase12-memory/interop-final-sqlite.log) · [Native interoperability](benchmarks/phase12-memory/interop-final-native.log)

Phase 15 adds the resumable `reindex` write request for existing memory collections. SQLite also offers a typed document page or aggregate through `query_documents` in Python, `queryDocuments` in JavaScript and Dart, and `send_document_query` in Rust. [Memory lifecycle](memory/LIFECYCLE.md) · [Structured query reference](STRUCTURED_QUERIES.md)

## Local SDK packages for macOS

Stage the SDKs from the workspace with the Apple Silicon Rust toolchain, Xcode command line tools, Python 3.11+, uv and npm. The build uses cached dependencies and creates the packages and `SHA256SUMS` in `dist/macos-sdks`.

```sh
python3 scripts/package_macos_sdks.py
(cd dist/macos-sdks && shasum -a 256 --check SHA256SUMS)
```

| Package | Install from local files |
| --- | --- |
| Rust | Extract `relaydb_rust-0.1.0.tar.gz` and use `relaydb_rust/crates/relay-client` as a Cargo path dependency. |
| Python | Install the macOS arm64 wheel for the optional native client, or the `py3-none-any` wheel for the portable client. Both include `relaydb.RelayClient`. |
| JavaScript and TypeScript | Run `npm install /path/to/relaydb-client-0.1.0.tgz` and import `RelayClient` from `relaydb-client`. The tarball includes TypeScript declarations. |
| Dart and Flutter | Extract `relaydb_client-0.1.0.tar.gz` for the portable client. Extract `relaydb_native-0.1.0-macos-arm64.tar.gz` for the optional Rust transport. Add the extracted directory as a path dependency. |

The macOS 11+ arm64 wheel and Dart native package bundle the same Rust dynamic library. It performs authenticated capability discovery and scoped tool calls. The session reuses an HTTP connection pool. Python runs calls on the asyncio worker pool and Dart uses worker isolates. Use the native client for scoped database operations and the portable SDK for direct streaming. Untrusted data stays in the tool result envelope.

```python
from relaydb.native import NativeAgentClient

async def read_decision(endpoint, credential):
    with NativeAgentClient(endpoint, credential) as client:
        return await client.call_tool(
            "relaydb_v1_record_get", {"collection": "notes", "id": "adr-004"}
        )
```

```dart
import 'package:relaydb_native/relaydb_native.dart';

final client = await NativeAgentClient.open(endpoint, credential);
try {
  final capabilities = await client.capabilities();
  final result = await client.callTool(
    'relaydb_v1_record_get', {'collection': 'notes', 'id': 'adr-004'},
  );
} finally {
  client.close();
}
```

Both native bindings expose `NativeError.code` and `NativeError.status`. A zero status identifies a client-side failure such as an invalid endpoint or expired local deadline. Pass a per-request `timeout_ms` in Python or `timeoutMs` in Dart when opening a session. The transport accepts values between 1 and 60,000 milliseconds, and the server may enforce shorter operation deadlines. Close releases the session and lets already admitted requests finish within those deadlines. Discovery and every tool request use the credential issued by the server. Keep Flutter Web on the portable Dart package. Flutter bundles the Rust library with its standard native assets hooks. [Dart build hooks](https://dart.dev/tools/hooks) · [Flutter native code](https://docs.flutter.dev/interop/bind-native-code)

Build Flutter desktop releases that use this package for Apple Silicon. Set `FLUTTER_MACOS_ARM64_ONLY=true` for the build when your Flutter version defaults to a universal binary. Add `com.apple.security.network.client` to the macOS Runner entitlements when using App Sandbox. [Flutter build flag](https://github.com/flutter/flutter/blob/3.47.0/packages/flutter_tools/lib/src/features.dart#L317) · [Flutter macOS entitlements](https://docs.flutter.dev/platform-integration/macos/building#setting-up-entitlements)

Run the packaged SDK checks with Python, Rust, Node, TypeScript, Dart and the optional Flutter test host installed.

```sh
python3 scripts/verify_packaged_macos_sdks.py target/release/relaydb --flutter flutter
```

See the [Apple Silicon verification results](benchmarks/agent-ecosystem/macos-packaged-sdks.md) for the tested runtime versions and credential checks.

## Original feasibility probe

The earlier macOS arm64 probe remains reproducible. CPython and Dart loaded one Rust library and matched Python HTTP discovery and evidence-bearing document reads against the same SQLite server. The Flutter native test host exercised the bridge from a worker isolate. The probe denied scoped writes, invalid credentials and caller-supplied project overrides, and rejected non-loopback HTTP endpoints. It creates a fresh runtime per call. The packaged SDKs reuse one runtime and pooled client sessions.

```sh
cargo build --locked --release -p relay-client --example native_binding_probe
sdks/python/.venv/bin/python scripts/verify_native_binding_probe.py \
  target/release/relaydb target/release/examples/libnative_binding_probe.dylib --flutter
```
