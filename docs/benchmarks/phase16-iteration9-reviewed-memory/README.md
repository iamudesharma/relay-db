# Iteration 9 reviewed memory verification

The focused tests exercise the same `persistent_memory` request used by Voice Duplex. Their fixture creates and claims a real external candidate job, inserts a versioned artifact and completes the job with its exact ID, revision and SHA-256. It uses synthetic transcript data and makes no model, network or audio calls. Both backend arms use the same fixture and access rules.

Run the focused checks from the repository root.

```sh
cargo test --locked --offline -p relay-core --all-features --lib reviewed_transcript
cargo test --locked --offline -p relay-core --all-features --test phase12_persistent_memory typed_memory_lifecycle
```

The approval regression covers incompatible quotation, a copied artifact outside the committed workflow result, private scope, other tenants, read-only and revoked credentials, concurrent approval with the same mutation ID, replay after reopening, consent withdrawal, purge, backup restoration, transcript deletion, correction and forgetting. Replay stands in for an acknowledgement lost after a durable commit. The write-fence regression changes each source document between validation and the writer transaction and verifies no partial write after a conflict. It also tests expiry before commit. The lifecycle regression exercises the opt-in working and procedural policies and tests that a correction preserves the existing working lifetime.

The Voice Duplex integration evaluates actual spoken source and prompt attachment. The core tests qualify correctness for these fixtures. Inference quality, acoustic playback, catalog-wide retention, dedicated throughput, and catalog revocation racing a write already in progress require separate evidence. [Publication and retention contracts](../../memory/PRIVACY.md)
