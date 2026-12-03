# Packaged SDK verification on Apple Silicon

The fixture starts the release CLI in a temporary directory using the default SQLite backend. It writes one document and delegates a credential limited to `documents:read`. Each runtime that makes requests must discover the read tool, retrieve the document and its evidence, and be unable to write.

| Runtime | Workload |
| --- | --- |
| Rust 1.96.0 | Extract the source package and run a locked, offline Cargo check of the client and its dependency graph. |
| CPython 3.13.2 | Install native and portable wheels in separate environments. Compare capability discovery and two concurrent native reads with the portable HTTP SDK. Verify HTTP 403 for a write, HTTP 401 for an invalid credential, HTTP 400 for a project override and client-side errors for a closed session and a non-loopback HTTP origin. |
| Node.js 23.11.0 and TypeScript 5.8.2 | Install the tarball with npm. Run the scoped SQLite fixture and compile the installed TypeScript declarations under strict settings. |
| Dart 3.13.0 | Run the portable package and the native package in the Dart VM. Bundle the native library with `dart build cli` and run the compiled executable against the same server. |
| Flutter 3.47.0 and Xcode 26.1.1 | Resolve the native package as a path dependency and run the scoped fixture in the Flutter test host. Build and launch a sandboxed Apple Silicon release app with the same fixture and packaged Rust framework. |

All checks passed on 1 December 2026 on macOS 27.2.1 arm64. The bundled Rust library targets macOS 11.0 arm64 and carries an ad hoc code signature. Its bytes matched in the Python wheel and Dart/Flutter package. The Flutter test host loaded the package without requiring a client account. Strict Clippy and the bridge unit test also passed on Rust 1.89.

All six archive checksums verified. Staging a second time from the same Rust build and sources reproduced all six archives byte-for-byte. These checks cover package loading, response correctness and authorization on a local SQLite fixture. Cross-toolchain binary reproducibility, older macOS versions, Intel macOS and Flutter device packaging remain unverified.

```sh
python3 scripts/package_macos_sdks.py
python3 scripts/verify_packaged_macos_sdks.py target/release/relaydb --flutter flutter
```

For the release app check, create a Flutter macOS project, add the extracted native package as a path dependency and apply the documented network entitlement. Use `sdks/dart_native/test/agent_smoke.dart` as the app's scoped fixture. The release build used `FLUTTER_MACOS_ARM64_ONLY=true flutter build macos --release --no-pub`. The launcher and embedded `relaydb_native.framework` passed the build and signature checks. Launching against the disposable server returned the expected evidence, rejected a write and exited successfully.
