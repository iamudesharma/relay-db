# Mixed voice pressure preflight

The pressure tenant seeds eight graph destinations, eight persisted memories and eight exact vector candidates. Public vector retrieval supports 100, 384, 768, 1536 and 3072 dimensions. The fixture now uses the supported 100-dimensional width for both storage and query. [Fixture](../../../../scripts/phase16/voice_mixed_pressure.py)

| Attempt | Outcome |
| --- | --- |
| Original fixture | Graph and memory seeding passed. The 4-dimensional vector definition returned HTTP 400 `INVALID_INPUT`. [Failure](voice-mixed-preflight.log) |
| Supported vector width under restricted execution | The local sandbox denied loopback binding on both backend attempts. The launcher exited 1. [Capture](voice-mixed-preflight-fixed.jsonl) |
| First supported-width run with loopback binding | All five SQLite operations passed. The launcher exited 1 on a cleanup error before testing Native, so it produced no child exit status. [Partial capture](voice-mixed-preflight-both.jsonl) |
| Supported vector width with verified shutdown | SQLite WAL/FULL and Native shared WAL each passed the durable document mutation, document lookup, graph traversal, structured memory recall and exact vector search. Both server children and the launcher exited 0. [Verified capture](voice-mixed-preflight-verified.jsonl) |

Each successful arm provisions a fresh temporary root under its frozen executable, seeds the pressure tenant through authenticated loopback HTTP, checks the complete returned graph and memory identities and vector top hit, then exercises all five requests once. The preflight runs without inference or latency measurements. The voice driver launches this pressure profile only with `--multiturn --screen-seconds 30 --pressure-hz 4 --pressure-profile mixed`. [Voice driver](../../../../scripts/phase16/voice_cascade_slots_i8.py)
