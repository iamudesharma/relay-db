# RelayDB

RelayDB is a Rust database runtime for applications that need multiple tenants
and independent write throughput on one machine. RelayDB provides an embedded API, a CLI and a local HTTP/WebSocket server. It stores records in physical SQLite
WAL shards and persists tenant assignments in a separate catalog.

A parallel experimental kernel, `relay-storage-native`, implements a native
Rust page store, WAL, group commit, copy-on-write B+tree and read snapshots.
SQLite remains the production default; native integration is opt-in through
`relay-core`'s `native-storage` feature. See the
[native kernel contracts and measurements](docs/NATIVE_STORAGE.md).

## Documentation

Launch the searchable documentation app from the repository root with `uv run --with mkdocs-material==9.6.22 mkdocs serve -f docs-app/mkdocs.yml`, then open [the local docs](http://127.0.0.1:8000). Replace `serve` with `build` to generate the static site in `target/docs-web/`.

The [documentation guide](docs/README.md) covers setup, client integration, storage, recovery and workload measurements. For a first local database, follow the quickstart below. To connect an existing application, start with the [SDK guide](docs/SDK.md). For a coding agent, start with [agent installation](docs/AGENT_INSTALLATION.md). Before deploying, review the [production readiness guide](docs/PRODUCTION_READINESS.md).

## Try it

Build with stable Rust 1.89 or newer and a C compiler for bundled SQLite.

```sh
cargo build --locked
RELAYDB=./target/debug/relaydb
"$RELAYDB" --data-dir ./data init --shards 2
"$RELAYDB" --data-dir ./data tenant-create demo
```

Set `RELAYDB_API_KEY` in your environment to the `api_key` value from the last
command. Then run:

```sh
"$RELAYDB" --data-dir ./data transact <<'JSON'
[
  {"op":"insert","collection":"messages","document":{"id":"m-1","body":{"text":"Hello from RelayDB"}}}
]
JSON

"$RELAYDB" --data-dir ./data get messages m-1
"$RELAYDB" --data-dir ./data query --shard 1 \
  'SELECT id, body FROM documents WHERE tenant_id = ?1 LIMIT 10' \
  --params '["demo"]'
```

`init --shards N` initializes or expands the database to at least N physical
shards. The CLI emits JSON to stdout. The local OS account that owns the data
directory can provision users and issue shard-wide SQL.

## Partitions and backups

Create a named partition and use its issued key for its documents. Legacy keys
continue to access their tenant's default partition after schema migration.

```sh
"$RELAYDB" --data-dir ./data partition-create demo alice-conversations alice
"$RELAYDB" --data-dir ./data get messages m-1 --versioned
"$RELAYDB" --data-dir ./data backup ./archive
"$RELAYDB" --data-dir ./recovered restore ./archive
```

Use the demonstrated default partition key for the `get` above, since it
created `m-1`. Versioned reads return the revision required by a
`compare_and_swap` mutation's `expected_version`. Pass
`transact --idempotency-key KEY` to make an exact retry return the original
success receipt. Backup and restore require new destination directories.

## Start the server

Initialize the directory and provision a tenant before starting the server.
Use the same shared partition API key in the terminals for this chat example.

```sh
"$RELAYDB" --data-dir ./data serve
```

In one terminal run `cargo run -p relay-client --example chat -- watch`.
In another run `cargo run -p relay-client --example chat -- send 'Hello'`.
Set `RELAYDB_API_KEY` in both terminals. Optionally set `RELAYDB_ADDR` to the
server's loopback address. The [protocol](docs/PROTOCOL.md) documents commands
and the [streaming contract](docs/STREAMING.md) documents replay.

Applications or gateways set request-rate quotas. RelayDB applies connection
and resource admission limits to handle load within the configured capacity.

The local owner can issue expiring role-based keys and revoke them by ID:

```sh
"$RELAYDB" --data-dir ./data credential-issue demo default --role reader --collection chat
"$RELAYDB" --data-dir ./data credential-revoke CREDENTIAL_ID
```

Run these owner commands while the CLI server is stopped. Pass
`--metrics-on-shutdown` to `serve` to print queue and event-age metrics.
The [load example](docs/BENCHMARKS.md) runs a repeatable workload.

## AI memory and administration

Memory collections support scoped FTS5 phrase search, exact Float32 vector
search, tag filters, and batch CRUD. The owner can inspect shard pressure,
change placement weights, move partitions, set event retention, and run
checkpoints or verified backups. [Memory and operations guide](docs/PHASE5.md).

## Client SDKs and optional WebRTC

The repository includes Rust, Python, JavaScript/TypeScript and Dart/Flutter
clients for protocol v1 with reconnect and cursor replay. The WebRTC adapter
can be enabled with the `webrtc` Cargo feature and the server's `--webrtc`
flag. The browser clients use the configured origin and short-lived upgrade
tickets. [Transport configuration and SDK coverage](docs/WEBRTC.md).

## Deployment and releases

The [operations guide](docs/PHASE6.md) covers TLS termination, storage
recovery, release packaging, and the Linux, macOS and Windows CI matrix.

## Embedded use

```rust
use relay_core::{Database, Document, Mutation, Options};
use serde_json::json;

async fn example() -> relay_core::Result<()> {
    let mut options = Options::new("./data");
    options.initial_shards = 2;
    let database = Database::open(options).await?;
    let (_, key) = database.provision_tenant("demo".into()).await?;
    let tenant = database.authenticate(&key).await?;
    tenant.transact(vec![Mutation::Insert {
        collection: "messages".into(),
        document: Document { id: "m-1".into(), body: json!({"text": "hello"}) },
    }]).await?;
    database.close().await
}
```

`provision_tenant` is a one-time owner operation. Applications authenticate
with the issued key on subsequent opens. Keep the database handle in trusted
application code and pass tenant sessions to tenant-facing code.

[Architecture](docs/ARCHITECTURE.md) ·
[Roadmap](docs/ROADMAP.md) ·
[Phase checklist](TODO.md) ·
[Voice sessions](docs/VOICE.md) ·
[Implementation status](IMPLEMENTATION_STATUS.md)

## Connect an agent

Use `relaydb capabilities` against the running server to discover operations
available to the current credential. `relaydb call` invokes a discovered tool
and returns its evidence, consistency and pagination metadata. Scope the
credential to the agent and project. Use the portable installer to stage the
standard skills and stdio settings in your project.

```sh
relaydb --output jsonl capabilities
relaydb agent install --client portable --dry-run
relaydb agent install --client portable
relaydb agent config
```

Register the printed command and arguments with a stdio MCP client. Forward
`RELAYDB_API_KEY` and `RELAYDB_URL` through the client's secret and environment
configuration. Use `--skills-dir` if the client discovers skills in a different
directory.

[Agent ecosystem](docs/AGENT_ECOSYSTEM.md) · [CLI](docs/CLI.md) · [MCP](docs/MCP.md) ·
[Agent Skills](docs/AGENT_SKILLS.md) · [Studio](docs/STUDIO.md) · [SDKs](docs/SDK.md)
