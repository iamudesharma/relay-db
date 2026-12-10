# Iteration 34 point-read refusals

Both HTTP 503s were shard 3 point reads. The server recorded one reader admission refusal, zero reader calls and zero catalog refusals for each request. Waiting for a slot in the shared reader queue exceeded its 10 ms admission timeout. All 1,247,514 point-read responses supplied timing headers. [Request audit](sustained/iteration34-audit.json) · [Raw timing headers](sustained/compact.read-overloads.json)

| Request | Offer time, s | HTTP handler arrival, s | Client send to handler, ms | Reader admission, ms | Offer to driver completion, ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1356687 | 1043.605384 | 1043.658701 | 38.781 | 11.052 | 95.916 |
| 1356691 | 1043.608461 | 1043.658988 | 38.841 | 10.717 | 92.485 |

The two handler arrivals were 0.287 ms apart. From the end of measured HTTP stages through the driver reading the complete response body, another 31.432 ms elapsed for request 1356687 and 7.306 ms for request 1356691. The second request then took a further 23.893 ms before the driver recorded completion. The first interval includes HTTP response handling and client scheduling, which the capture cannot resolve separately. [Raw timing headers](sustained/compact.read-overloads.json) · [Raw request observations](sustained/compact.csv.gz)

Offers due during 1043.50–1043.80 s produced 311 successes, 77 scheduling misses and two point-read 503s. The generator records a scheduling miss when it issues an offer more than 20 ms late. Across that burst, recorded completions paused for 45.789 ms and worker starts paused for 31.397 ms. Eleven shard 3 reads were outstanding in the client at the first refusal's handler arrival. Nine eventually succeeded, with worker-start-to-completion latency of 62.149–117.353 ms. Outstanding client requests include transport and response processing. Successful reads have no persisted request-stage timing, leaving the cause of reader-slot exhaustion unresolved. [Raw request observations](sustained/compact.csv.gz) · [Fixture counters](sustained/compact.json)

Neither request overlapped a retained WAL sync or checkpoint span. The timeline reported unchanged rotation, manifest sync, directory sync and reclamation counters from 1042.937547 to 1044.937907 s. The nearest retained WAL sync in the burst ended at 1043.543693 s, before either refused request started. A concurrent shard 2 commit spent 79.772 ms in staging and 96.998 ms in total. Those observations do not identify what delayed the shard 3 readers. [Native timeline](sustained/compact.timeline.jsonl) · [WAL trace reduction](sustained/compact.wal-stalls.json) · [Request audit](sustained/iteration34-audit.json)

The host sample bracket from 1041.351147 to 1051.360550 s showed zero additional pageouts, swap-ins or swap-outs. The server process sample bracket showed zero page-ins, 37 additional faults and a 557,056-byte RSS increase. The driver captured no garbage collection interval at its 0.5 ms threshold. [Host sample evidence](sustained/host-samples.jsonl) · [Server process samples](sustained/compact.json) · [Driver GC trace](sustained/compact.gc-trace.json)
