# Matched authenticated receipt replay

Both modes use one frozen release executable and the same durable receipts.
The benchmark-only startup flag switches between the previous canonical
JSON materializer and the streaming digest. Four pairs reverse run order.
Each server process performs five warmups and 65 timed replays per payload.
Every pair checks the original receipt, changed-input conflict and stable
event head. Each backend passed 1,560 measured authenticated replays.

The outer column is the median of the four per-process p50 values. Timing
header columns are medians across measured requests. Fingerprinting
includes canonical encoding and hashing in the fused streaming path.
Writer service includes receipt lookup and the surrounding writer work.
HTTP decoding, authorization, queue wait and response serialization have
their own timing fields.

| Engine | Payload | HTTP p50 reference → streaming (ms) | Decode (ms) | Fingerprint (ms) | Writer service (ms) |
|---|---|---:|---:|---:|---:|
| SQLite | small | 0.536 → 1.128 | 0.017 → 0.034 | 0.006 → 0.006 | 0.041 → 0.102 |
| SQLite | nested | 0.810 → 2.020 | 0.193 → 0.656 | 0.201 → 0.219 | 0.038 → 0.095 |
| SQLite | escaped | 2.275 → 3.079 | 0.462 → 0.859 | 0.497 → 1.109 | 0.042 → 0.049 |
| Native | small | 1.018 → 0.975 | 0.033 → 0.035 | 0.011 → 0.006 | 0.064 → 0.071 |
| Native | nested | 2.477 → 2.193 | 0.667 → 0.668 | 0.603 → 0.220 | 0.158 → 0.161 |
| Native | escaped | 3.324 → 3.465 | 0.948 → 0.985 | 1.161 → 1.122 | 0.054 → 0.058 |

Native nested replay improved in the matched workload, while its escaped
control regressed slightly end to end. On SQLite the streaming exposures
were slower and decoding itself shifted materially between modes. Because
decoding precedes fingerprinting, its change identifies additional
run-to-run variation. The result supports a targeted Native nested gain
and leaves general authenticated speedup unproven. [SQLite samples](performance/sqlite/) · [Native samples](performance/native/) · [Matched executable identity](performance/inputs.sha256)

