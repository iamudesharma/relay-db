# RelayDB

RelayDB is a Rust database runtime for applications that need multiple tenants
and independent write throughput on one machine. This foundation release
provides an embedded API and a local CLI. It stores records in physical SQLite
WAL shards and persists tenant assignments in a separate catalog.

## Try it

Build with stable Rust 1.88 or newer and a C compiler for bundled SQLite.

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
[Implementation status](IMPLEMENTATION_STATUS.md)
