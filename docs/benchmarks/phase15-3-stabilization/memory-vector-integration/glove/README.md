# Million-vector GloVe geometry control

The prepared fixture uses the first 1,000,000 ordered training rows from the public GloVe-100 angular release and 24 fixed positions in its separate test split. The upstream release contains 1,183,514 training vectors and 10,000 test vectors. It is derived from the 100-dimensional GloVe Twitter word embedding model. This fixture measures word-vector geometry. Passage relevance qualification remains separate. [ANN-Benchmarks dataset catalog](https://github.com/erikbern/ann-benchmarks#data-sets) · [Upstream preparation](https://github.com/erikbern/ann-benchmarks/blob/main/ann_benchmarks/datasets.py) · [Stanford GloVe](https://github.com/stanfordnlp/GloVe)

The unchanged executable accepts 384 dimensions as its smallest configuration. Preparation writes the source Float32 coordinates followed by 284 zeros, with no normalization. This preserves cosine geometry. The executable computes Float64 exact top-ten results over the cropped million rows. The upstream neighbor table covers a different corpus and is unused. The fixture loader reads 2,048 rows at a time and validates finite nonzero values. Spot checks confirmed five corpus rows across block boundaries and all 24 test rows against the HDF5 source, including zero padding. [Fixture manifest](fixture.json) · [Frozen example fingerprint](candidate.sha256) · [Benchmark source](../../../../../crates/relay-core/examples/phase10_1_disk_vectors.rs)

The downloaded HDF5 file occupies 485,413,888 bytes and the prepared Float32 corpus occupies 1,536,000,000 bytes. The holdouts occupy another 36,864 bytes. The isolated preparation used CPython 3.13.2, h5py 3.16.0, HDF5 2.0.0 and NumPy 2.5.5. The live per-backend benchmark root contains authoritative data, the WAL and derived artifacts in addition to these inputs. [Preparation script](../../../../../scripts/phase15_3/glove_disk_fixture.py)

## Reproduce from the repository root

For a byte-identical manifest, use the recorded CPython and NumPy versions. The commands keep the HDF5 reader and download in ignored benchmark storage.

```sh
glove_dir="$PWD/target/phase15-3-memory-vector/glove"
evidence="$PWD/docs/benchmarks/phase15-3-stabilization/memory-vector-integration/glove"
mkdir -p "$glove_dir/tmp"
curl --fail --location --max-filesize 485413888 \
  --output "$glove_dir/glove-100-angular.hdf5" \
  https://ann-benchmarks.com/glove-100-angular.hdf5
uv pip install --python "$(command -v python3)" --target "$glove_dir/python" \
  --cache-dir "$glove_dir/uv-cache" --no-deps --only-binary :all: h5py==3.16.0
PYTHONPATH="$glove_dir/python" python3 scripts/phase15_3/glove_disk_fixture.py \
  "$glove_dir/glove-100-angular.hdf5" "$glove_dir/fixture"
cmp "$glove_dir/fixture/fixture.json" "$evidence/fixture.json"
shasum -a 256 -c "$evidence/candidate.sha256"
```

Run a single backend per host window. The existing runner records exact command and binary fingerprint, exit status, wall times, process peak RSS, CPU and process I/O. The unchanged harness tests six opt-in IVF probe counts with a two-second query deadline. Use matching settings for SQLite and Native and retain refusal or deadline outcomes. [Runner](../../../../../scripts/phase10_2/run_disk_index.py)

```sh
backend=native
TMPDIR="$glove_dir/tmp" python3 scripts/phase10_2/run_disk_index.py \
  "$evidence" "glove-100-1m-$backend" \
  target/phase15-3-memory-vector-dual/release/examples/phase10_1_disk_vectors \
  "$backend" 1000000 "$glove_dir/fixture/corpus.f32" "$glove_dir/fixture/holdout.f32" \
  glove-twitter-27b-100-padded-384 --mode ivf-only --dimensions 384
```

## Native results

All 144 opt-in IVF requests completed with 128 Float32 rerank candidates per request. The executable returned approximate results throughout. The report recalculated every recall value from the returned IDs and the emitted exact top-ten IDs. Latency percentiles use nearest rank across the 24 holdouts for each setting. [Raw results](glove-100-1m-native.jsonl) · [Summary](summary-native.json)

| IVF probes | Mean Recall@10 | Query p50 | Query p95 | Query p99 | Rows scanned p95 | Logical candidate bytes p95 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.4000 | 37.43 ms | 65.38 ms | 78.06 ms | 9,737 | 4,821,291 |
| 4 | 0.5917 | 42.29 ms | 68.79 ms | 94.05 ms | 23,416 | 10,620,504 |
| 8 | 0.7458 | 62.81 ms | 103.15 ms | 113.54 ms | 40,887 | 18,027,369 |
| 16 | 0.8333 | 120.66 ms | 148.41 ms | 159.86 ms | 78,775 | 34,090,065 |
| 32 | 0.9083 | 189.35 ms | 276.30 ms | 299.95 ms | 151,629 | 64,976,535 |
| 64 | 0.9750 | 386.92 ms | 471.77 ms | 483.62 ms | 273,513 | 116,649,459 |

**Geometry objective missed.** The 64-probe arm cleared 0.95 Recall@10 with a 471.77 ms p95. The sub-100 ms settings had recall below 0.60. The separate exact request before index construction reached its existing two-second deadline. This run covers one local Native arm and leaves the representative passage and matched SQLite qualifications open. [Raw results](glove-100-1m-native.jsonl)

Exact ground truth took 8.14 seconds. Ingestion recorded 1,000,000 events in 465.60 seconds. The derived IVF artifact occupied 424,648,116 bytes, built in 59.71 seconds and verified in 1.32 seconds. The reopened index reported ready in 45.29 ms with all 1,000,000 records and the same authoritative and indexed watermark. The process exited successfully after 557.24 seconds with 208.67 CPU-seconds and 44.78 MiB peak RSS. Native peak reservations were 121.82 MiB across all classes and 28.10 MiB for index work. Candidate bytes in the table measure logical reads. Physical device reads remain unmeasured. [Process ledger](processes.jsonl) · [Summary](summary-native.json)

The benchmark ran serially on the shared Apple Silicon host. No compiler or other RelayDB runtime appeared in the two preflight snapshots or postflight. The host recorded 5,512 additional swap-outs during the measured interval, and the cause of that activity is unestablished. This is local geometry evidence. Production readiness still requires isolated host qualification. [Host before](host-before.log) · [Host after](host-after.log)
