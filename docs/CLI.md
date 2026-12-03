# RelayDB CLI

Run `relaydb --help` and `relaydb <command> --help` for the command and flag contract. Build with `cargo build --locked -p relay-cli`. Add `--features graph,studio` to include the graph tools and Studio.

## Agent commands

Set `RELAYDB_API_KEY` using a credential provider or the launcher's private environment. Select an origin with `--url` or `RELAYDB_URL`. The default is `http://127.0.0.1:7400`. Use HTTPS for non-loopback origins.

```sh
relaydb --output jsonl --non-interactive capabilities
relaydb health
relaydb documents get --args '{"collection":"notes","id":"architecture"}'
relaydb documents list --args '{"collection":"notes","limit":4}'
relaydb call relaydb_v1_schema --args '{"collection":"notes"}'
relaydb events --args '{"collection":"notes","limit":16}'
relaydb context --args '{"collection":"decisions","text":"replication","budget_bytes":2048}'
relaydb documents mutate --dry-run --stdin < transaction-tool-args.json
```

Use discovery's `tools[].name` and `inputSchema` for graph, vector, hybrid, memory and any future tools. A non-null `next_cursor` can be copied into the tool's cursor argument. Document pages use `after_id`, event replay uses `after`, and graph history uses `before_recorded_at`.

`--output json` emits a JSON value and `--output jsonl` emits one compact envelope per invocation. Errors go to stderr. `--timeout-ms` bounds remote commands to 1–60,000 ms and defaults to 10,000 ms. Ctrl+C cancels the local wait. A committed mutation can outlive a lost response. Repeat the exact document or graph mutation and its original `idempotency_key` to recover its receipt. Retry reads if appropriate. Dry-run emits the proposed arguments locally without contacting the service.

| Exit | Meaning |
| --- | --- |
| 0 | Completed |
| 1 | Local or other operation failed |
| 2 | Usage, invalid input or unknown tool |
| 3 | Missing, rejected or insufficient credential |
| 4 | Conflict |
| 5 | Transport failure, service busy or deadline |
| 130 | Cancelled |

`relaydb credential-scope --scope operations:read --scope documents:read --ttl-seconds 3600` takes an underlying partition key through the environment and emits a short-lived `access_token`. Treat that command's stdout as secret. See [Security](SECURITY.md).

`relaydb agent config` prints credential-free settings for the `relaydb mcp stdio` launcher. `relaydb agent install --client portable --dry-run` previews skill and configuration paths for the current project. Run the same command without `--dry-run` to install. The optional `--skills-dir` selects a client-defined skill root. See [Agent installation](AGENT_INSTALLATION.md).

## Owner commands

| Operation | Command |
| --- | --- |
| Initialize or expand physical shards | `init --shards N` |
| Serve or stop | `serve` in foreground, Ctrl+C for graceful shutdown |
| Placement, health, queue load and integrity | `status`, `doctor`, `checkpoint` |
| Create tenant or partition and issue or revoke credentials | `tenant-create`, `partition-create`, `credential-issue`, `credential-revoke` |
| Register, adopt, rotate or disable a durable agent identity | `agent-identity --help` |
| Remove a bounded batch of expired agent memories from a SQLite shard | `agent-memory-sweep SHARD --limit 64` |
| Local document and memory access with partition credentials | `get`, `list`, `transact`, `memory` |
| Back up and restore to a new directory | `backup`, `restore`, `quarantine-interrupted` |
| Online compatibility migration | `migrate` |
| Tune placement and event retention | `shard-weight`, `partition-move`, `event-retention` |
| Inspect audit records or bounded shard data | `audit`, `query` |
| Install agents and run MCP | `agent --help`, `mcp --help` |

Local owner commands use `--data-dir` or `RELAYDB_DATA_DIR`. Run conflicting offline operations with the server stopped. Collection names are logical namespaces, created by writes. There is no general remote SQL or index DDL tool. Native layout conversion is compiled only with `native-storage`. [Backup and migration contracts](NATIVE_STORAGE.md).

SQLite shard writers use `--sqlite-durability strict` by default. Select `--sqlite-durability balanced` explicitly to enable WAL/NORMAL, which can lose recent acknowledgements after system failure. Set `RELAYDB_SQLITE_DURABILITY` or the JSON `sqlite_durability` setting to the same profile names. The setting applies each time the process opens a shard and `status` reports the selected profile. [Synchronization and timeout contracts](TRANSACTIONS.md)
