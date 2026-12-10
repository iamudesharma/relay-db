# Controlled Native beta with Voice Duplex

This local profile uses a SQLite-free RelayDB Native executable and Voice Duplex's existing Zipformer, LFM and Pocket cascade. It opens a fresh dedicated database root in the global-WAL layout and provisions the application's existing `default` tenant and partition inside that root. Every service binds to numeric loopback. A Native-only executable enforces the backend boundary. SQLite WAL/FULL remains the production default.

## Pin the application and its dependencies

Start with independently retained release executables, an existing `llama-server` installation and the pinned local Zipformer INT8, LFM2.5-350M Q5_K_M and Pocket 18M model assets. Pocket must already have its model in the local cache. On macOS, provide the matching Sherpa ONNX dynamic libraries through the supported application environment. Run the profile from the RelayDB checkout.

```sh
export DYLD_LIBRARY_PATH=/path/to/pinned/sherpa/lib
profile=./scripts/phase16/voice_native_beta.py
python3 "$profile" pin --relaydb /path/to/frozen/native/relaydb \
  --voice /path/to/frozen/voice-duplex --llama-server /path/to/llama-server \
  --models /path/to/voice_agents/models /path/to/beta-inputs.json
python3 "$profile" smoke /path/to/beta-inputs.json /path/to/new-smoke-logs
```

The manifest records SHA-256 digests of both applications, the LLM server and GGUF, the Pocket launcher and the three Zipformer graphs and tokenizer. Keep the Pocket cache and Sherpa library pinned separately with the environment. The smoke check verifies authenticated Native scope, cascade readiness, rejected credentials, an authenticated WebSocket session through termination and the recovered session and document after restore. It inventories the live root, archive and restored root for SQLite-format files. The smoke driver uses Node's built-in WebSocket.

## Start and stop

```sh
python3 "$profile" init /path/to/beta-inputs.json /path/to/new-beta-state
python3 "$profile" serve /path/to/beta-inputs.json /path/to/new-beta-state /path/to/new-run-logs \
  --ports 17400 18080 18088 58013
```

The ports identify RelayDB, Voice Duplex, the LLM and Pocket, in that order. Check the reported `/readyz` endpoint and use the existing Voice Duplex API with the application key in the state directory's owner-only `auth.json`. Load it locally in your test client and keep it out of shell history, captures and shared logs. `Ctrl-C` stops the child processes. Each child has a separate log and shutdown status. The profile uses compound setup, pooled RelayDB connections, one model slot and recording disabled. It removes inherited proxy settings and cloud provider keys from the Voice Duplex child. Test consented recording, post-call summaries, reviewed memory and additional inference slots in their isolated fixtures.

The smoke report captures authenticated capability flags, allowlisted model-slot
and provider-input gauges, and output-pressure transitions from the last 256 KiB
of the private trace. Missing metrics at shutdown are recorded explicitly.
RelayDB's graceful shutdown report includes
writer admission and Native WAL timing, bytes, durable transaction count and
synchronization barriers. Keep the full logs and state on the private operator
host. Summary freshness and evidence status are checked through the scoped
summary and memory operations. Workflow progress and inbox delivery use their
existing authenticated endpoints.

The `serve` and `smoke` commands also accept
`--runtime-profile experimental` with Iteration 14 binaries. It selects
compact global WAL, bounded adaptive WAL group collection and the
experimental writer background policy. The launch capture records the
selected flags and available agent capability names. The shutdown capture
includes lane wait histograms, WAL occupancy and checkpoint counts. The
beta smoke uses the selected profile before and after restoring to a new
root. The default `reference` profile uses the original launch flags.

## Backup, restore and rollback

Stop the beta before taking the archive. Use new destinations for backup and restore.

```sh
python3 "$profile" backup /path/to/beta-inputs.json /path/to/beta-state /path/to/new-archive
python3 "$profile" restore /path/to/beta-inputs.json /path/to/archive /path/to/new-restored-db
```

Restore verifies the archive and preserves the RelayDB tenant and credential. Store `auth.json` separately with controlled access. Stage the restored root as `db` under a new private state directory with the corresponding saved credentials, start on alternate loopback ports and verify the scope and expected state before directing a test client to it. Keep the original root and binaries for rollback. Restore cross-backend archives with the existing supported migration tooling. This profile covers local application testing. Sustained model concurrency, physical power-loss recovery and public service qualification use independent gates.
