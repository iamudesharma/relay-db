# Distribution

Build with a pinned Rust toolchain and locked dependencies. The release validation matrix stages precompiled archives for Linux x86-64, macOS arm64 and Windows x86-64. Each archive includes the native executable, a target and executable SHA-256 manifest, portable Agent Skills and references. A SHA-256 sidecar covers the ZIP. SQLite is the runtime default even in an all-feature archive.

```sh
cargo +1.89.0 build --locked --release -p relay-cli --all-features
python3 scripts/package_release.py target/release/relaydb aarch64-apple-darwin --output dist
(cd dist && shasum -a 256 -c relaydb-0.1.0-aarch64-apple-darwin.zip.sha256)
python3 scripts/verify_release_archive.py dist/relaydb-0.1.0-aarch64-apple-darwin.zip
```

Select the target for the build host. The package script checks the target's native executable header, validates the archive and runs the extracted executable against temporary SQLite files. ZIP entries have stable timestamps and modes. Exact binary byte reproducibility across independently configured toolchains and runner images remains unverified.

Each matrix runner builds its explicit Rust target, tests the extracted CLI with a disposable SQLite database, and runs the client-neutral stdio and HTTPS MCP fixtures. The Windows runner builds and executes `relaydb.exe` for `x86_64-pc-windows-msvc`. The workflow retains the two MCP smoke reports alongside each archive. A separate CI job downloads all three archives and verifies the checksums, manifests, file paths and executable formats. It requires one ZIP per target at a common version. It also checks that both reports fingerprint the packaged executable and record successful scoped interactions. The HTTPS report must identify the expected runner OS and architecture.

The macOS job also stages the ad-hoc-signed Studio bundle in its own workflow artifact. [Studio packaging](STUDIO.md)

The attestation job requires a maintainer to dispatch this workflow on `main` with the `attest` input enabled. That input approves writing signed SLSA provenance records to GitHub for the three CLI ZIPs. The job signs the checksums produced by the archive validator and verifies each archive against the signed bundle, repository, workflow, ref and source commit. Download `relaydb-provenance` from the workflow run for the bundle, signed subject checksums, manifest report and per-platform verification receipts. GitHub Releases and registry publication require separate approval. [Artifact attestation](https://docs.github.com/en/actions/how-tos/secure-your-work/use-artifact-attestations/use-artifact-attestations) · [Attestation verification](https://cli.github.com/manual/gh_attestation_verify).

```sh
gh attestation verify "$archive" --bundle relaydb.intoto.jsonl \
  --repo iamudesharma/relay-db \
  --signer-workflow iamudesharma/relay-db/.github/workflows/validate.yml \
  --source-ref refs/heads/main --source-digest "$release_commit" \
  --predicate-type https://slsa.dev/provenance/v1 --deny-self-hosted-runners
```

## Local release checks

The macOS arm64 archive passed the executable-format, manifest, checksum and extracted SQLite smoke checks. Two packages produced from the same executable and frozen documentation inputs were byte-identical. The archive validator's seven fixture tests cover all three executable formats, tampering, unsafe Windows paths, manifest mismatches, digests for the validated release set and missing or mismatched MCP smoke reports. The workflow passed actionlint 1.7.12.

The Linux x86-64 archive passed a locked all-feature build with Rust 1.89 in a pinned Debian container on the macOS arm64 host. The extracted executable passed the SQLite smoke test. A separate loopback-only run exercised identity creation and listing, the SQLite retention sweep, delegated embedding access and the isolated Studio operator listener. The HTTPS issuer reference probe confirmed discovery, PKCE and a scoped tool call. [Linux build and test evidence](benchmarks/agent-ecosystem/linux-release-local.json)

The refreshed Linux x86-64 archive contains the portable installer. The extracted CLI passed the SQLite smoke test, and both MCP reports matched the archived executable. All ten agent scenarios passed in 35 tool calls. This build and its disposable loopback fixtures ran inside a network-isolated amd64 container on Apple Silicon. [Refreshed Linux archive evidence](benchmarks/agent-ecosystem/linux-portable-release-local.json)

The updated macOS arm64 CLI passed the extracted archive smoke, client-neutral stdio and HTTPS MCP checks, and all ten end-to-end agent scenarios against SQLite. The HTTPS fixture also passed with system LibreSSL. The archive verifier accepted a PE32+ fixture emitted by Clang and LLD for Windows x86-64. Native Windows execution and signed provenance still require the hosted workflow. [macOS release evidence](benchmarks/agent-ecosystem/macos-release-verification.json)

Local cross-target checks used the checksum-verified Rust 1.89 `x86_64-pc-windows-msvc` standard library. The installer and Studio stub passed all-target checks and strict Clippy. The experimental native storage crate passed strict all-target, all-feature Clippy. The full CLI cross-check stopped at `ring`'s C build because the Mac has no Windows CRT headers. [Windows preflight evidence](benchmarks/agent-ecosystem/windows-msvc-preflight.json)

## Phase 15 release evidence

| Release requirement | Evidence and remaining dependency |
| --- | --- |
| Hosted Windows and CLI archives | The workflow defines target builds, extracted SQLite smoke and portable skills validation. Local macOS arm64 and containerized Linux amd64 archives passed. Native Windows execution and full CLI build require a hosted Windows run. |
| Release-matched MCP smoke | The archive verifier compares each MCP report's executable digest, scopes, and HTTPS host OS and architecture with the release manifest. Local fixtures exercised the configured workflow. Retain matching stdio and HTTPS reports for the selected hosted release. |
| Signed provenance | The workflow can sign the validated archive set and record verification receipts. The signed bundle requires a maintainer-approved hosted dispatch on `main`. |
| Public gateway and issuer | The deployed verifier passed against a disposable private-CA issuer and resource. A reachable public-CA MCP endpoint and deployed issuer are required for deployment qualification. |
| SDKs, skills and Studio | Local tests exercised the scoped SDKs, portable skill installation and macOS Studio paths. Package and test the selected release version on its supported targets. Keep feature and platform scope with each receipt. |
| Dedicated agent and audio service | Local traces record acceptance, scheduling, missed audio slots and latency. Repeat on a dedicated host under representative traffic and separate contention controls. |
| Publication | Maintainer approval and namespace ownership are required for packages, archives and MCP Registry metadata. Use the approved release evidence and deployment controls before publication. |

[Archived evidence](benchmarks/agent-ecosystem/README.md) · [Deployed verifier](MCP.md#verify-a-deployed-gateway) · [Phase 15 release gate](PRODUCTION_READINESS.md#release-and-deployment)

The local Phase 15 macOS Apple Silicon candidate archive passed the extracted SQLite smoke test and checksum validation. The verifier matched both scoped stdio and HTTPS MCP success reports to the extracted binary digest. HTTPS ran against the disposable private-CA issuer and resource. This evidence covers the pinned local graph, shared-WAL and Studio feature build. [Archive verification](benchmarks/phase15-stabilization/release-local/archive.json) · [Scoped stdio report](benchmarks/phase15-stabilization/release-local/mcp-stdio-smoke.json) · [Private-CA HTTPS report](benchmarks/phase15-stabilization/release-local/mcp-https-smoke.json)

The all-feature CLI passed a locked release-mode check with the workflow's Rust 1.89 toolchain. The measured and packaged candidate used the separately recorded Rust 1.96 toolchain. [Rust 1.89 check](benchmarks/phase15-stabilization/verification/pinned-toolchain.log) · [Candidate compiler](benchmarks/phase15-stabilization/compiler.log)

### Phase 15.1 package boundary

The SQLite-free standalone Native kernel release verified a storage example with shared-WAL recovery. RelayDB application archives use SQLite with WAL/FULL by default. The Phase 15.1 executable linked bundled SQLite and opened the SQLite catalog with Native selected. SQLite-free application packaging failed acceptance in this build. Keep command, dependency, static-symbol and root-file evidence together for the selected executable. [Native independence](native/NATIVE_INDEPENDENCE.md) · [Locked kernel and CLI evidence](benchmarks/phase15-1-stabilization/independence/README.md)

The Phase 15.1 Apple Silicon archive passed checksum verification, extracted SQLite smoke, scoped MCP stdio and private-CA HTTPS smoke against the exact archived executable. Live checks against the pinned runtime covered Rust, Python, JavaScript, Dart, CLI and MCP on both backends, installed skills on SQLite and the native macOS Studio memory inspector. Hosted Windows validation, signed provenance, public-CA MCP verification and publication remain externally blocked. [Executable fingerprints](benchmarks/phase15-1-stabilization/candidate.sha256) · [Archive report](benchmarks/phase15-1-stabilization/release-local/archive.json) · [Interoperability and Studio logs](benchmarks/phase15-1-stabilization/verification/)

### Phase 15.2 Native-only artifact

**Implemented and verified locally on Apple Silicon.** The packager's explicit `--native-only` mode passed the standalone Native smoke. The archive checksum and manifest matched the isolated Native Cargo artifact, and the extracted executable passed authenticated operations and recovery. The standard smoke still requires SQLite `doctor`. Production archives retain release-matched SQLite MCP reports and hosted qualification. Publication and changes to the production backend require explicit approval. [Native package fingerprint](benchmarks/phase15-2-stabilization/native-independence-final/native-package.json) · [Verification and reproduction](benchmarks/phase15-2-stabilization/README.md#native-only-application-release) · [Release gates](PRODUCTION_READINESS.md#release-and-deployment)

## Channel evaluation

Public metadata was checked on 1 December 2026. A 404 indicates no public record under that name at the time of the check. Registry-reserved names, private packages and publishing rights require verification by the maintainer.

| Channel | Finding and release path |
| --- | --- |
| GitHub | Projects can install from source with `cargo install --locked --path crates/relay-cli`. The public repository responded, and its latest-release endpoint returned 404. Staged archives can be attached to a maintainer-approved release. |
| Cargo | `relay-cli` and `relay-core` resolved to unrelated projects. `relaydb` and `relaydb-cli` returned 404. For crates.io, choose a coordinated available crate naming scheme and version internal dependencies before publishing. |
| Homebrew | The core formula for `relaydb` returned 404. A maintainer-owned tap can consume signed macOS release assets once verified. |
| Docker / OCI | The public Docker Hub metadata for `iamudesharma/relaydb` returned 404. Package a locked Linux build with the existing loopback/TLS proxy topology and persistent SQLite data volume, then verify signal handling and attest the image digest before publishing. |
| PyPI | `relaydb-client` returned 404. The local wheel uses `sdks/python/pyproject.toml`. |
| npm | `relaydb-client` returned 404. The package remains marked private while release ownership is pending. |
| pub.dev | `relaydb_client` returned 404. The package remains configured with `publish_to: none`. |
| MCP Registry | The public search returned no entry for `io.github.iamudesharma/relaydb`. The metadata template passed the official schema. Establish repository namespace authority and substitute a deployed HTTPS resource before publishing. |

[GitHub repository](https://github.com/iamudesharma/relay-db) · [MCP Registry requirements](https://github.com/modelcontextprotocol/registry/blob/main/docs/reference/server-json/official-registry-requirements.md) · [Local metadata template](../examples/deployment/server.json.example).
