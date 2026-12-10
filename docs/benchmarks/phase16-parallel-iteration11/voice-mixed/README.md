# Short real-voice mixed retrieval control

Both final pinned backends ran four real cascade sessions for 30 seconds,
with four aggregate background requests per second. The authenticated
pressure tenant rotated document writes, reads, graph traversal, structured
memory recall and exact vector search. The timed requests validated graph
neighbors, memory revision and vector identity. Fixture data was seeded and
verified before audio startup. Each background offer retains scheduled,
sent and completed timestamps, HTTP status and exact refusal code.

| Measure | Native | SQLite WAL/FULL |
| --- | ---: | ---: |
| Sessions completed and durably ended | 4/4 | 4/4 |
| Completed real turns | 20 | 20 |
| Background requests completed / offered | 143 / 143 | 145 / 145 |
| Background refusals | 0 | 0 |
| Client first PCM p50 / p95 (ms) | 83 / 206 | 75 / 205 |
| Durable background write p95 (ms) | 12.73 | 3.14 |
| Graph traversal p95 (ms) | 1.98 | 4.26 |
| Structured memory recall p95 (ms) | 1.64 | 4.91 |
| Exact vector search p95 (ms) | 1.55 | 1.93 |

This is a small correctness and coexistence screen. Differences from the
five-minute document controls also include duration and workload mix.
Separate inference-isolation experiments remain open for live index
publication, automatic workflows, reactive delivery, materialization and
scheduled expiry alongside voice.
[Raw outcomes and stage counts](summarized.json) · [Launch and child results](status.txt)
