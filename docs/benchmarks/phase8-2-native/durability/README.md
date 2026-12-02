# Phase 8.2 durability experiments

Build release binaries from the workspace root.

```sh
cargo build --release --locked -p relay-storage-native --features shared-wal-research --example shared_domain
cargo build --release --locked -p relay-storage-native --example overflow_random
/usr/bin/time -lp target/release/examples/overflow_random 270000 16000 82
cargo test --locked -p relay-storage-native --lib --features shared-wal-research shared_wal
cargo test --locked -p relay-core --features native-storage --test backup
```

The overflow run requires about 19 GB of temporary database storage plus WAL, build and filesystem headroom. The release example uses an owned temporary directory. It removes the dataset after checking the updated values across reopen. The host reported 17,179,869,184 physical memory bytes (`sysctl -n hw.memsize`). Seeding and random I/O ran alongside workspace builds and the shared-domain screens. The seed-time executable SHA-256 was `3f0e25fbc5d71e12b40a365b2e2eaa3efb7a792f276732ebb1cc68b7823eb329` and the example source SHA-256 was `904bdb851e770bb1d1ddd764f3431a0b132b539c8bfb9ac58325dd24edac408b`. Subsequent development added the optional streaming arm. The original executable preceded that change.

Reproduce the shared-domain rows using these Python loops after the build.

```python
import subprocess

exe = "target/release/examples/shared_domain"
def trial(shards, width, clients, seconds, repetition):
    subprocess.run([exe, *map(str, (shards, width, clients, seconds, repetition))], check=True)

for rep in range(1, 6):
    widths = [0, 2, 4, 8]
    for offset in range(4):
        trial(8, widths[(offset + rep - 1) % 4], 8, 2, rep)
for shards in [1, 2, 4, 8, 16, 32]:
    for clients in sorted({8, shards}):
        for width in sorted({0, min(shards, 4), shards}):
            trial(shards, width, clients, 1, 6)
```

See the [shared durability analysis](../../../native/SHARED_WAL_RESEARCH.md), [overflow results](../../../native/OVERFLOW_STORAGE.md) and [catalog backup contract](../../../native/BACKUP_RESTORE.md).

The open-loop experiment builds the same example and adds a final offered-rate argument.

```python
for rate in [160, 400, 800]:
    for shards in [1, 2, 4, 8, 16, 32]:
        for width in [0, shards]:
            subprocess.run([exe, *map(str, (shards, width, 8, 1, 1, rate))], check=True)
```

The short overflow streaming screen alternates the order of the two following commands for three independent repetitions. The scalar checksum microbenchmark uses the same CRC-32C slicing-by-16 table and zeroed page checksum field as the kernel.

```sh
target/release/examples/overflow_random 256 128 82
target/release/examples/overflow_random --stream 256 128 82
```

## Captured source versions

The initial 47 shared-domain runs match all 25 file hashes in their run record after applying the screen patch to commit `0c347461b7bfc3ede6881c7b88ca47fcc4dfe088`. The 20 sync-count runs match all 17 file hashes in their run record after applying the final runtime patch and then the two-file shared-syncs patch to a fresh copy of that commit. Rebuild the shared-domain example using the commands above. The recorded binary hashes identify the executables used for the captures. [Initial run manifest](shared-run.json) · [Screen patch](../source/screen.patch.gz) · [Sync-count run manifest](shared-syncs-run.json) · [Final runtime patch](../source/final.patch.gz) · [Shared syncs patch](../source/shared-syncs.patch)

The paced shared-domain and overflow streaming captures retain binary hashes and source-file hashes. Several of those source versions are absent from the archived patches. The beyond-RAM run records the binary, lockfile and example source hashes from launch. Its original example source is also absent from the archives. The commands above rerun the fixtures on the current source. [Paced capture manifest](shared-paced-run.json) · [Streaming capture manifest](overflow-stream-run.json) · [Beyond-RAM capture manifest](overflow-host.json)
