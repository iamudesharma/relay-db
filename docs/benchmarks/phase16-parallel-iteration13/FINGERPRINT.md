# Authenticated v1 receipt replay

Each backend seeds three receipt identities with the frozen Iteration 12 server. Four fresh processes alternate the old and new executables against that same durable state. Each process performs five warmups and 65 timed authenticated HTTP replays per payload. Changed input returns the expected receipt conflict. The event head stays fixed across all restarts and replays.

The table gives the median of the two per-process percentiles. Production dispatch, JSON parsing, scheduling and receipt lookup all contribute to the timings. The embedded fingerprint-only control uses the previous JSON materializer as its reference. [Embedded function timing](focused/fingerprint-timing.log)

| Backend | Payload | p50 before → after (ms) | p95 before → after (ms) |
|---|---|---:|---:|
| SQLite | small | 0.577 → 0.782 | 1.748 → 1.962 |
| SQLite | nested | 0.909 → 1.754 | 2.034 → 4.113 |
| SQLite | escaped | 2.006 → 2.326 | 3.138 → 4.836 |
| Native | small | 0.571 → 0.792 | 1.556 → 2.031 |
| Native | nested | 1.903 → 1.496 | 4.296 → 3.977 |
| Native | escaped | 2.129 → 2.249 | 4.037 → 4.490 |

Each engine passed 780 measured replays and four changed-input conflict checks. [SQLite raw evidence](focused/fingerprint-http-sqlite/) · [Native raw evidence](focused/fingerprint-http-native/)

The new executable's SQLite p50 and p95 rose for all three payloads. Native improved on nested objects and rose on the small and escaped controls. The HTTP comparison changes the full executable. The embedded measurement isolates the smaller fingerprint cost. These results leave end-to-end gains unproven.
