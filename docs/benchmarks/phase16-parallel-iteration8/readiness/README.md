# Paired session readiness and command attribution

The fixture measures each disposable mock session from creation dispatch through the actual WebSocket ready event. It alternates run order and keeps the same service rate, ACL, connection budgets and offered schedule. Each of 16 arms offers 16 sessions. The report keeps every offer, including failures before a trace-bearing response. Setup command counts include the successful session's app admission lookup, signed ticket consumption, recorded session lookup, playback snapshot, version-checked activation and voice epoch attachment. The one-time authenticated HTTP capabilities discovery is timed separately.

| Engine and socket | 2/s old to compound median | 8/s old to compound median | 8/s old to compound ready |
| --- | ---: | ---: | ---: |
| SQLite fresh | 18.92 to 14.81 ms | 31.62 to 16.90 ms | 13 to 14 of 16 |
| SQLite pooled | 10.68 to 9.13 ms | 12.10 to 10.45 ms | 13 to 15 of 16 |
| Native fresh | 53.98 to 36.95 ms | 59.24 to 42.72 ms | 14 to 14 of 16 |
| Native pooled | 44.52 to 33.96 ms | 45.94 to 41.86 ms | 13 to 14 of 16 |

All 128 offers at 2/s reached readiness and recorded no explicit pre-execution rate refusals. The 8/s arms reached readiness on 110 of 128 offers. Fifteen unsuccessful calls returned HTTP 503 with service-unavailable status and three failed during WebSocket readiness. The median count of correlated setup commands was 15 on every original arm and 11 on every compound arm. Across the 8/s arms, all 22 successful requests that took 500 ms or longer carried an explicit rate refusal in their trace. The established one-second retry remained visible. A refused REST request lacks the client-side session tag, so this correlation does not classify every unavailable outcome. Native pooled compound still had a 1,039.97 ms maximum. The short controls support an amplification reduction and leave sustained acceptance and a rate-policy change unqualified.

[Native pooled at 8/s, original](native-8-reuse1-compound0.json) · [Native pooled at 8/s, compound](native-8-reuse1-compound1.json) · [Launcher exit](../timed-status.txt) · [Reproduction](../README.md#local-reproduction)
