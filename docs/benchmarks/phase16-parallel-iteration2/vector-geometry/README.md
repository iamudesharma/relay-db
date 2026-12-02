# True 100-dimensional GloVe control

The preparation checks each SHA-256 from the archived 384-dimensional fixture.
It verifies that all 284 appended coordinates are exactly zero and copies only
the original 100 Float32 coordinates. The corpus still has the same million
vectors and the same 24 holdouts. This is a matched word-vector geometry
control. Representative passage retrieval has its own gate. [True-width fixture](fixture.json) ·
[Archived padded control](../../phase15-3-stabilization/memory-vector-integration/glove/README.md)

The vector model supports 100 dimensions in the existing exact and derived
formats. Record size follows the model descriptor and no storage page or WAL
format changes were required. The benchmark also uses the iteration's portable
Int8 scorer. Any comparison with the archived executable therefore includes the
change in vector width and the scoring changes. The loader caps each batch by
total coordinates and the transaction row limit. Query deadlines, exact ground
truth, holdouts and the probe matrix retain their previous definitions.

```sh
out=docs/benchmarks/phase16-parallel-iteration2/vector-geometry
fixture=target/phase16-glove-100
python3 scripts/phase16/unpad_glove.py \
  target/phase15-3-memory-vector/glove/fixture "$fixture"
mkdir -p "$fixture/tmp"
backend=native
TMPDIR="$PWD/$fixture/tmp" python3 scripts/phase10_2/run_disk_index.py \
  "$out" "glove-true-100-$backend" \
  target/phase16-iteration2-dual/release/examples/phase10_1_disk_vectors \
  "$backend" 1000000 "$fixture/corpus.f32" "$fixture/holdout.f32" \
  glove-twitter-27b-100 --mode ivf-only --dimensions 100
python3 scripts/phase10_2/summarize_disk_index.py \
  "$out/glove-true-100-$backend.jsonl"
```

Run with `backend=sqlite` for the matched default SQLite WAL/FULL control.
Run each arm serially on the same host. Report logical candidate bytes
separately from whole-process I/O counts.

## Results

Both 100-dimensional arms completed all 144 IVF requests with zero errors or
fallbacks. Both independently reproduced all 24 ordered exact top tens from
the padded reference. The separate unbuilt exact query reached its two-second
deadline on both engines. Reported results remain approximate. [Independent
comparison, exact matches and tails](comparison.json)

| IVF probes | Mean Recall@10 on both engines | SQLite p95 | Native p95 | Rows scanned p95 | Logical candidate bytes p95 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.4000 | 24.88 ms | 11.78 ms | 9,737 | 1,556,731 |
| 4 | 0.5917 | 23.06 ms | 16.23 ms | 23,416 | 3,462,396 |
| 8 | 0.7458 | 32.66 ms | 27.55 ms | 40,887 | 5,896,301 |
| 16 | 0.8333 | 50.06 ms | 48.40 ms | 78,775 | 11,174,505 |
| 32 | 0.9083 | 92.01 ms | 87.28 ms | 151,629 | 21,323,855 |
| 64 | 0.9750 | 166.92 ms | 147.76 ms | 273,513 | 38,303,855 |

At 64 probes, the archived padded Native arm measured 471.77 ms p95 and
116,649,459 logical candidate bytes p95 for the same 273,513 rows and 0.975
recall. True-width logical candidate bytes fell 67.2%. The smaller file and
scoring changes improved observed latency while coarse routing selected the
same number of rows. The fastest arm that reached 0.95 recall still exceeded
100 ms p95. Representative passage qualification remains open. [Raw SQLite](glove-true-100-sqlite.jsonl) · [Raw Native](glove-true-100-native.jsonl)

Each backend acknowledged one million events and reopened the derived catalog
at its current indexed and source watermark. The artifact occupied 139,515,840
bytes on each engine, compared with 424,648,116 bytes in the padded arm.
SQLite build, verification and reopen took 17.21 s, 448.64 ms and 13.80 ms.
Native took 18.25 s, 454.04 ms and 44.14 ms. Peak process RSS was 21.00 MiB on
SQLite and 49.78 MiB on Native. Native peak reservations were 63.33 MiB overall
and 16.97 MiB for index work. [Process ledger](processes.jsonl)

There were 10,652 new host swap-outs during the Native window and zero during
the SQLite window. These serial diagnostics ran on the shared Apple Silicon
host. The process and host counters leave physical candidate I/O and causation
of latency spikes unmeasured. [SQLite preflight](host-before-sqlite.log) ·
[SQLite postflight](host-after-sqlite.log) · [Native preflight](host-before-native.log) · [Native postflight](host-after-native.log)

After the two captures finish, compare them with the archived padded run.

```sh
archive=docs/benchmarks/phase15-3-stabilization/memory-vector-integration/glove/glove-100-1m-native.jsonl
python3 scripts/phase16/summarize_glove_geometry.py \
  --padded-reference "$archive" "$archive" \
  "$out/glove-true-100-native.jsonl" "$out/glove-true-100-sqlite.jsonl" \
  > "$out/comparison.json"
```

The comparison verifies each ordered exact top ten against the archived
padded reference and records the holdouts with any order or membership
differences. It calculates Recall@10 from the intersection of returned and
exact IDs for each IVF query, then checks the logged score against that
calculation. The comparison reports missing probe counts, and each arm
reports missing holdouts, errors and fallbacks
alongside successful IVF results. IVF recall and percentiles use only the
successful IVF queries. The unbuilt exact deadline control is reported
separately. All percentiles use nearest rank, so p99 is the maximum for an
arm with 24 results. Logical bytes and candidate rows come from the
completed queries’ disk-plan counters.
