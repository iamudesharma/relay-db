# Agent ecosystem verification

The fixture uses a disposable production SQLite database and runs complete scripted workflows without model inference. The captured debug run passed all ten scenarios in 35 discovery or tool attempts, including explicitly denied writes and a discarded transaction response. It verifies expected graph edges, source IDs, top-ranked vector hits, exact document state, scope visibility and the context byte budget. The reproduction harness stops on a failing assertion. [Raw task results](sqlite-dev.json).

```sh
cargo build --locked -p relay-cli --features graph,studio
PYTHONPATH=sdks/python sdks/python/.venv/bin/python scripts/benchmark_agent_ecosystem.py target/debug/relaydb --python-sdk
sdks/python/.venv/bin/python scripts/verify_agent_sdks.py target/debug/relaydb
python3 scripts/verify_mcp_clients.py target/debug/relaydb
cargo run --locked --release -p relay-client --example agent_latency
```

Install the existing Python SDK in the Python 3.11+ environment before running its fixtures. SDK verification also uses Node.js, TypeScript and Dart. Client probes use isolated configurations and require the corresponding installed clients.

## Local engineering measurements

The optimized macOS build passed the same ten workflows. Its transport measurements ran separately from the debug measurements, while other build activity used the host. These percentiles characterize the individual runs. [Optimized task and transport results](sqlite-release.json).

| Optimized build fixture | Samples | p50 | p95 |
| --- | ---: | ---: | ---: |
| Direct Rust versioned lookup | 300 | 11.459 µs | 32.166 µs |
| Cached database credential authentication | 300 | 0.666 µs | 1.458 µs |
| Serialize one versioned record to JSON | 300 | 0.084 µs | 0.375 µs |
| One lookup through Python urllib with a fresh opener and connection | 30 | 11.439 ms | 14.959 ms |
| Same lookup, fresh Rust CLI process | 30 | 11.396 ms | 19.069 ms |
| Same lookup, warm MCP stdio | 30 | 0.427 ms | 1.247 ms |
| Same lookup, warm Python SDK event loop | 30 | 0.773 ms | 2.476 ms |
| Authenticated information call, warm direct HTTP | 30 | 0.354 ms | 0.723 ms |
| Same information call through warm OAuth MCP Streamable HTTP | 30 | 0.860 ms | 1.253 ms |
| Direct WebSocket voice fence advancement | 16 | 5.222 ms | 9.885 ms |
| Direct WebSocket voice fence advancement with concurrent graph and hybrid lookups | 16 | 4.086 ms | 11.086 ms |

The direct Rust sample measures each runtime building block after warming the same single-document fixture. [Direct measurements](direct-rust-release.json).

### Debug build samples

| Fixture | Samples | p50 | p95 |
| --- | ---: | ---: | ---: |
| One versioned lookup through Python urllib, fresh loopback connection | 30 | 9.796 ms | 33.090 ms |
| Same lookup, fresh Rust CLI process | 30 | 42.599 ms | 170.714 ms |
| Same lookup, warm MCP stdio | 30 | 2.519 ms | 4.434 ms |
| Same lookup, warm Python SDK event loop | 30 | 3.151 ms | 6.618 ms |
| Direct WebSocket voice fence advancement | 16 | 6.964 ms | 24.812 ms |
| Direct WebSocket voice fence advancement with concurrent graph and hybrid lookups | 16 | 5.904 ms | 16.454 ms |
| Authenticated information call, warm direct HTTP | 30 | 0.574 ms | 0.802 ms |
| Same information call through warm OAuth MCP Streamable HTTP | 30 | 2.249 ms | 2.674 ms |

The paired HTTP information arms use persistent connections and compare structured responses for equality. The OAuth arm includes local RSA verification and a database HTTP hop, with TLS and identity-provider round trips outside the timed path. [Debug client and HTTP capture](mcp-clients.json) · [Release capture](mcp-release.json).

Voice timing covers durable turn-fence advancement and runs two authorized retrieval calls alongside each timed mixed sample. The audio media path stays on its existing transport. These short, single-project runs on a shared development host cannot establish a causal interference result. The Phase 8.5 workload remains the storage regression baseline. Its sustained queue, durability and voice investigations have different load and storage profiles. [Phase 8.5 baseline](../../PHASE8_5.md).

## Interoperability and Studio

- Local stdio was exercised with Codex CLI, Claude Code, Cursor desktop and OpenCode at the versions listed in the transport reference. [MCP](../../MCP.md).
- Python, JavaScript, TypeScript and Dart passed the same read-only SQLite fixture. TypeScript also checked the discovery and tool result types. Rust is covered by the CLI and workspace tests.
- Isolated headless Chrome verified Studio's rejected credential, read-only discovery, request origin rejection, document pagination, graph relationship rendering, text rendering of stored markup, session-only credentials and disconnect.
- Dedicated-host mixed load and authorization with a deployed public-CA HTTPS resource and maintained identity provider remain qualification targets. The new local captures are described below.

## Workspace checks

| Check | Result |
| --- | --- |
| Rust 1.89 formatting and strict Clippy | Passed. Clippy covered the workspace, all targets and all features. |
| Default workspace tests | 152 passed, 2 ignored, 0 failed on the final run. |
| All-feature workspace tests | 268 passed, 3 ignored, 0 failed. |
| Locked all-feature optimized CLI build | Passed on macOS arm64. |
| Release archive | Extracted executable passed the release smoke test. The SHA-256 sidecar verified. |
| MCP Registry template | Passed validation against the official 2025-12-11 JSON schema. |

SQLite v3 event and v5 voice upgrade tests now remove the later graph table while reconstructing their legacy schemas. The first complete default run hit one failure in the experimental native checkpoint pressure test. The same test passed six isolated retries and the final full default run. Native storage remains experimental.

## Sustained SQLite audio and retrieval

Four 60-second windows used the pinned optimized macOS arm64 release from the first ecosystem delivery. Each offered one direct WebSocket audio stream at 50 frames/s. Every accepted frame was verified at the playback subscriber, including its fence, sequence and 640-byte payload. The mixed windows added four separately paced readers at a combined 20 calls/s. Each successful call returned both a graph path and a vector hit with evidence. Misses before send and returned overload errors are counted separately. The timed phase left retries off. [Raw capture and binary fingerprint](sustained-sqlite.jsonl)

| Arm | Audio delivered / offered | Audio schedule misses | Audio delivery p99 | Retrieval completed / offered | Retrieval overloads | Retrieval p99 across lanes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Voice-only before | 2,987 / 3,000 | 13 | 21.005 ms | — | — | — |
| Voice + direct HTTP | 2,698 / 3,000 | 302 | 54.895 ms | 1,193 / 1,200 | 7 | 107.132–134.341 ms |
| Voice + MCP stdio | 2,819 / 3,000 | 181 | 46.607 ms | 1,196 / 1,200 | 4 | 84.118–116.216 ms |
| Voice-only after | 2,813 / 3,000 | 187 | 50.991 ms | — | — | — |

The playback p99 times successful sends through delivery. The raw capture also records latency from the scheduled slot. Builds ran concurrently on the development host, and the two voice-only controls differed materially. This run measures observable load and missed slots. It leaves the pure transport overhead and a production latency target unqualified.

A fifth 60-second window used two direct HTTP lanes and two MCP stdio lanes at the same time. Both transports completed 598 of 600 reads with two overloads each. Direct HTTP lane p50 was 4.800–6.047 ms, and MCP stdio was 6.789–6.918 ms. The lane p99 ranges overlapped. Audio delivered 2,749 of 3,000 frames with a 53.486 ms delivery p99 and 251 misses before send. The same-window comparison shares host load but still includes connection, serialization and queueing effects. [Same-window capture](sustained-sqlite-paired.jsonl)

The optimized follow-up release repeated the paired window. Direct HTTP completed 600 of 600 reads and MCP stdio completed 598 of 600 with two overloads. The two lane p50 ranges were 1.527–1.622 ms for HTTP and 1.611–1.635 ms for stdio. Audio delivered 2,983 of 3,000 frames, with 17 misses before send and 16.454 ms delivery p99. [Follow-up release capture](sustained-sqlite-current.jsonl)

The archived Phase 8.5 embedded SQLite voice controls completed 50,232 and 50,624 workflows in separate 15-second windows. Their per-shard workflow p99 ranged from 2.097 to 2.359 ms and hybrid support p99 from 0.786 to 0.819 ms. They timed a different durable voice workflow directly inside the database, using four shards and a different fixture. Use those captures as the storage reference and the surrounding voice-only arms as the matching audio controls. [Phase 8.5 raw controls](../phase8-5-native/voice-retrieval-controls.jsonl)

```sh
PYTHONPATH=sdks/python sdks/python/.venv/bin/python \
  scripts/benchmark_agent_sustained.py target/release/relaydb --seconds 60
```

The harness needs a graph-enabled build and an installed Python WebSocket SDK. It creates and removes a disposable SQLite database. `--arms control stdio http control` reverses the two mixed arms for a repeat. Use `--arms paired` to run the same-window comparison.

### Dedicated-host repeat

Use the same staged executable and Python dependencies for each capture. Pass the release ZIP and keep its `.zip.sha256` sidecar beside it. The harness copies the executable for the duration of the run, verifies its hash against the ZIP, and records the binary, archive, harness and fixture hashes in the JSONL header. The header also records the planned arm order and runtime versions. Each window starts after the audio subscriber and every reader have finished setup. Stdio request IDs are unique within each session. [MCP request IDs](https://modelcontextprotocol.io/specification/2025-11-25/basic#requests)

On the dedicated host, set `relaydb_binary` to the extracted executable and `relaydb_archive` to the corresponding ZIP. Capture both arm orders with the voice-only controls bracketing the mixed windows.

```sh
sdks/python/.venv/bin/python scripts/benchmark_agent_sustained.py "$relaydb_binary" \
  --release-archive "$relaydb_archive" --seconds 60 \
  --arms control http stdio paired control > sustained-first.jsonl

sdks/python/.venv/bin/python scripts/benchmark_agent_sustained.py "$relaydb_binary" \
  --release-archive "$relaydb_archive" --seconds 60 \
  --arms control stdio http paired control > sustained-repeat.jsonl
```

Check that the captures have one indexed result per planned arm. Keep the raw files and record the host's CPU, memory, and storage along with the workload conditions. Compare missed audio slots, delivered frames, schedule-to-completion latency and retrieval overloads by arm. Compare the control windows before using the transport differences to make an acceptance decision.

A shared macOS arm64 development host ran one five-arm smoke with five seconds per arm and verified the staged executable against its ZIP. SQLite delivered 1,249 of 1,250 offered audio frames, with one missed slot in the paired window. All 300 scheduled retrievals returned graph and vector evidence. Dedicated-host qualification still requires the longer repeated captures. [Five-arm smoke](sustained-readiness-smoke.jsonl)

## Local model verification

Ollama 0.40.19 ran on an isolated loopback address with cloud features disabled. All-MiniLM produced 384-dimensional embeddings and ranked the known email preference ahead of an unrelated weather example on SQLite. Qwen 2.5 0.5B returned one proposal with a matching source excerpt on each of two synthetic inputs. The smaller SmolLM2 135M model failed the verbatim evidence check on both inputs, and RelayDB returned `INVALID_MODEL_RESPONSE`. Neither extraction request stored a memory. These are integration fixtures with preloaded models. [Local model capture](ollama-local.json)

## Follow-up verification

Default workspace tests passed 159 cases with two ignored. All-feature tests passed 278 cases with three ignored. Rust 1.89 formatting and strict workspace Clippy passed. The optimized macOS arm64 release built successfully and passed the archive smoke and manifest checks. The isolated browser operator workflow passed, including backup creation when the archive inventory is partial. CPython, Dart and the macOS Flutter test host verified the remote Rust bridge and scoped-write denial. [SDK evaluation](../../SDK.md) · [Studio validation](../../STUDIO.md) · [Disposable HTTPS client evidence](remote-oauth-local.json)

## Portable installation and macOS release

The macOS arm64 release installed all eleven skills and drove the launcher from a generic MCP stdio client. The SQLite fixture confirmed the expected tool list and prohibited a scoped write. The HTTPS reference client verified TLS, PKCE and code replay rejection with a disposable issuer. The same binary passed all ten end-to-end scenarios with 35 calls. These were local fixtures on a shared development host. [Portable installation evidence](portable-agent.json) · [Optimized release evidence](macos-release-verification.json)

```sh
python3 scripts/verify_portable_agent.py target/release/relaydb
python3 scripts/verify_remote_mcp.py target/release/relaydb
python3 scripts/benchmark_agent_ecosystem.py target/release/relaydb
```

On Apple Silicon, the native AppKit workflow used separate scoped and operator credentials, paged and loaded documents, ran a discovered query, tested write denial, issued and revoked a credential, and created a SQLite backup. The local ZIP passed checksum and ad-hoc signature verification after extraction. The packaged SDK fixture exercised the Python, JavaScript, TypeScript, Dart and Flutter interfaces against SQLite and checked the locked Rust client package. [Studio smoke test](../../STUDIO.md) · [Packaged SDK evidence](macos-packaged-sdks.md)

Rust 1.89 formatting, strict workspace Clippy and the locked all-feature CLI release build passed. The default suite passed 163 tests with two ignored. The serial all-feature suite passed 282 tests with three ignored. A parallel all-feature run failed the experimental shared-WAL `automatic_checkpoint_reclaims_with_the_next_rotation` test at its checkpoint frontier assertion. The same test passed five isolated retries and the serial suite. All six archive fixtures passed and actionlint 1.7.12 validated the workflow. Hosted Windows execution and signed SLSA verification remain pending.
