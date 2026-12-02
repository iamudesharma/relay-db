# Scheduled expiry and exact-source review

The final locked Native-only and dual releases ran serially against the existing authenticated foreground fixture at 60 workflows/s for 65 measured seconds after a five-second warmup. The fixture keeps four tenants, four shards, 16 reused HTTP connections, the original absolute arrival schedule, the 66.67 ms lateness threshold and the existing admission budgets. It overlaps scoped expiry and the newly configured policy review with document writes, fenced voice turns, memory recall and correction, graph, ANN, lexical, GraphRAG context and index publication, and event replay.

| Measured item | Native | SQLite WAL/FULL |
| --- | ---: | ---: |
| In-window completions / offered | 3,900 / 3,900 | 3,900 / 3,900 |
| Scheduling misses / refusals / drains | 0 / 0 / 0 | 0 / 0 / 0 |
| Context p95 / p99 | 8.28 / 11.62 ms | 8.33 / 9.83 ms |
| Fenced voice-turn p95 | 20.06 ms | 9.14 ms |
| Memory recall p95 | 5.72 ms | 5.53 ms |
| Writer service p95 | 6.94 ms | 1.57 ms |
| Peak sampled RSS | 29.84 MiB | 25.92 MiB |
| Peak sampled physical footprint | 24.23 MiB | 18.34 MiB |
| Acknowledged documents / retained events verified after reopen | 420 / 828 | 420 / 828 |

Each backend logged exactly one configured expiry removal and one completed review page. All four voice fences were verified after reopen. The review preserved both input IDs at revision one and the unscheduled expiry record remained until independent manual cleanup. Both permit captures passed their transition checks with zero observed rejections. The maximum measured pool occupancy was one each for Native foreground, context and maintenance. SQLite reached two foreground, two context and one maintenance. The dedicated checkpoint, backup, tenant purge and sustained audio gates stay open.

The preflight load over one minute fell from 2.88 to 2.65 on the shared 10-logical-CPU Apple Silicon host. Preflight swap-outs were unchanged and no compiler was active. The postflight counter had advanced by 1,908 pages across the series. The tests do not isolate host memory activity or establish its latency effect. Compare the earlier, separate 45-second fixture as a local reference. [Earlier diagnostic](../../maintenance/README.md) · [Preflight](../hosts/before-maintenance.json) · [Postflight](../hosts/after-maintenance.json) · [Process ledger](processes.log)

## Reproduce

Run the final frozen binaries serially against private disposable roots. Use an unused output directory for each backend. [Fingerprints](../candidate.sha256) · [Configuration and review contract](../../../../memory/CONSOLIDATION.md)

```sh
python=sdks/python/.venv/bin/python
for backend in native sqlite; do
  if [ "$backend" = native ]; then target=phase15-3-cont-native; else target=phase15-3-cont-dual; fi
  out="new-phase15-3-maintenance-$backend"
  "$python" scripts/phase15_3/maintenance_window.py "$out" \
    --binary "target/$target/release/relaydb" --backend "$backend" --seconds 65 \
    --consolidation-review
  "$python" scripts/phase15_1/summarize.py "$out"
  "$python" scripts/phase15_2/analyze_permit_trace.py "$out/http.jsonl" \
    --mixed-operations "$out/operations.jsonl" --output "$out/permits.json"
done
```

[Native summary](native/summary.json) · [SQLite summary](sqlite/summary.json) · [Native permits](native/permits.json) · [SQLite permits](sqlite/permits.json)
