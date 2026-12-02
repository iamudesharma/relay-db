# Native WAL changed-run experiment

A standalone prototype stores the first complete image of each physical page in a segment. For each subsequent image of that page, it stores changed byte runs when the encoded delta is smaller. Larger deltas fall back to full images. Each delta carries a checksum of its base, and the reconstructed image must satisfy the original native frame checksum. The compact record and its segment carry separate CRC-32C checksums. Native commit records are preserved verbatim within the outer record framing.

The fixture uses RelayDB's actual native committer with an in-memory VFS. It checkpoints a seed of 128 small records and eight 12 KiB overflow values. It then captures 192 commits that update two small values each and update one overflow value every fifth commit. The PRNG seed is 83. Measurement records carry 628,380 logical key and value bytes and 3,160,848 native WAL bytes. The engine retains its normal transaction, page allocation and checksum paths. The simulation supplies no storage latency or device synchronization cost.

| Commits per segment | Segments | Prototype bytes | Reduction | Full anchors | Delta pages | Full fallbacks | Encode / decode median |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 24 | 2,697,979 | 14.6% | 485 | 215 | 62 | 26.29 / 24.83 ms |
| 32 | 6 | 2,532,312 | 19.9% | 239 | 332 | 191 | 28.24 / 25.56 ms |
| 192 | 1 | 2,414,337 | 23.6% | 54 | 403 | 305 | 30.13 / 25.18 ms |

The prototype bytes include the segment and record framing and checksums. Medians cover three release process runs over the same deterministic workload. Each run replaced half of 47 data pages with invalid bytes while preserving checkpoint metadata. The decoder rebuilt the WAL byte for byte from its segment-local images. Native recovery then reopened at sequence 209 and verified all 136 values. Tests also reject a corrupted segment, record and base checksum, a missing anchor and an out-of-bounds changed run. [Raw runs](runs.jsonl) · [Corruption tests](tests.txt)

The fixture favors small changes to existing values. Its physical page IDs still cycle among different copy-on-write images, and 305 comparisons in the largest segment needed full frames. Encoding and decoding include this prototype's framing, checksums and in-memory copies. The decoder materializes the native stream and rejects damaged compact segments as a whole. Integrating this format would require bounded streaming recovery, an interruption and retention model for segment publication, and representative durable I/O measurements. RelayDB currently reads the existing full-image WAL format. [Native WAL amplification](../../../native/WAL_AMPLIFICATION.md) · [Recovery](../../../native/RECOVERY.md)

## Reproduce

Build and run from the repository root. The manifest records the exact release binary and source hashes. The 19 overlapping kernel and build input hashes match the archived Phase 8.3 runtime source. Apply that archive to the base commit and add the standalone example to reproduce this capture's inputs. [Environment and fingerprints](environment.json) · [Runtime source archive](../runtime-source.patch.gz) · [Standalone experiment](../../../../experiments/native-storage/examples/phase83_wal_delta.rs)

```sh
cargo test --offline --locked --manifest-path experiments/native-storage/Cargo.toml --example phase83_wal_delta
cargo build --offline --locked --release --manifest-path experiments/native-storage/Cargo.toml --example phase83_wal_delta
experiments/native-storage/target/release/examples/phase83_wal_delta
```
