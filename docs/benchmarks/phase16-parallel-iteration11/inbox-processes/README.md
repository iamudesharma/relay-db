# Two-process agent inbox and checkpoint recovery

Both frozen prefinal executable captures passed. Each database ran with fresh disposable storage, was stopped normally, and reopened before new application processes resumed. The SQLite and Native client runners, all task subprocesses, and all four daemon processes exited zero. The separate installed releases have their own interoperability verification.

The owner registered a task and offered handoff to a second writer. The peer retained independent task ownership while consuming the owner's request through a replay-backed watch. Repeated request submission kept one durable message. The peer evaluated the side-effect-free fixture `19² = 361`, committed the result to its own checkpoint and sent it to the owner, then verified that fenced acknowledgement accepted the current revision and rejected the wrong and stale revisions.

After reopening the database, fresh processes with the same scoped credentials recovered the result. The peer reused the exact persisted result envelope and original result receipt without rerunning the computation. The owner observed one result, acknowledged it with its revision and advanced the original checkpoint to revision 3 with the verified tool outcome. Repeating the checkpoint mutation was idempotent. A third writer in the same tenant and partition saw an empty inbox and received `NOT_FOUND` when targeting the other writer's task or acknowledgement.

This deterministic local screen covers separate processes, separate authorized writers, durable recovery and duplicate suppression. It leaves physical recovery, cross-host execution, latency, and the side-effect guarantees of external tools as independent requirements.

## Reproduce

Run from the repository root and use fresh output directories.

```sh
python3 scripts/phase16/agent_inbox_iteration11.py \
  target/phase16-iteration11-frozen/relaydb-dual sqlite /tmp/inbox-i11-sqlite
python3 scripts/phase16/agent_inbox_iteration11.py \
  target/phase16-iteration11-frozen/relaydb-native native /tmp/inbox-i11-native
```

The proof uses only synthetic fixture IDs and private authenticated loopback HTTP. See [recorded exits](status.txt), [fingerprints](sha256.txt), [SQLite process records](sqlite/processes.jsonl), and [Native process records](native/processes.jsonl).
