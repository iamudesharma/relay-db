# Reader refusal diagnosis

The Phase 8.4 benchmark uses an open-loop producer and one blocking harness read worker per physical shard. The producer attempts a nonblocking send to a 32-slot channel before the worker authenticates or calls the embedded runtime. A full channel increments `queue_refused`. A producer that reaches the end-of-window deadline before attempting enqueue increments `scheduler_expired`. A failed operation after dequeue increments `worker_errors`. [Harness accounting](../../../experiments/native-storage/examples/storage_lab/queue.rs) · [Authenticated operation](../../../experiments/native-storage/examples/storage_lab/runtime.rs)

The corrected 20-minute runs reported 27, 206 and 27 read refusals. The per-shard distributions were 8/6/13/0, 35/78/52/41 and 9/0/9/9. All 260 refusals were full harness sends, with zero read worker errors or expiries. The old format records exact totals by shard, with no refusal timestamps. [Raw qualification](../phase8-4-native/qualification.jsonl) · [Derived historical totals](read-refusals-qualification-history.jsonl)

In trial one, a successful sampled read due at 1,187.839 seconds spent 80.23 ms in generator lag, 41.99 ms in harness queueing and 1.94 ms in service. Peak outstanding reads sampled at second boundaries reached 50 in second 1,187. Another successful read due at 598.448 seconds spent 114.69 ms in the harness queue despite 67.92 µs of service. In trial two, the slowest sampled completion spent 142.63 ms in the harness queue and 0.43 ms in service. Checkpoint and publication overlap flags were false for these sampled kernel reads. The flags describe only the kernel read interval, and the sampled successes cannot attribute a particular refusal or exclude concurrent work during its wait. [Raw per-shard and latency samples](../phase8-4-native/qualification.jsonl)

## Phase 8.5 trace

Set `PHASE85_READ_DIAGNOSTICS=1` for an authenticated, profiled runtime scenario. Refusal traces record due, attempt and refusal timestamps and the reader's active arrival and latest dequeue and completion times. The reader activity snapshot has a separate timestamp because it may follow a concurrent dequeue or completion. On a full send, the reported read capacity is the number of waiting slots at the failed send, with execution tracked separately. Slow successful completions break down generator lag, harness wait and authenticated service. Native sampled reads also expose dispatch, snapshot acquisition, file I/O, decode, reply and checkpoint or publication overlap within the operation. Exact counts are retained with up to 256 detailed events per shard per category. Excess events remain counted.

The same flag records the due, enqueue, dequeue and completion times of successful writes at or above 50 ms. Writer threads retain bounded local samples and combine them by earliest completion per physical shard. Each shard's exact count reconciles with the existing 50 ms acceptance counter. The analyzer brackets the retained writes with the same checkpoint and durability window data. Aggregate coordinator deltas cover all work in the bracket.

Typed post-enqueue failures report the API boundary and public failure class. The runtime worker-mailbox timeout and native allocation admission can both surface as `Error::Overloaded` at the point-read boundary. The trace preserves that shared reason. Native allocator reservation and peak samples provide resource context, and a worker failure cannot be counted as a harness refusal. The periodic coordinator and checkpoint samples bracket each event and the nearest process sample supplies host load and scheduling counters. Rust events and runtime samples share the same monotonic origin. Parent process samples use the launch clock, so the join to those samples is approximate. These intervals support correlation, with no direct measurement of OS runnable delay for an individual thread.

## Bounded queue screen

`PHASE85_READ_QUEUE=64` changes only the experimental harness read-channel capacity. The reference is 32 waiting slots. Both keep the same reader count, write queue, full-send semantics, request seed, authenticated operation mix and native durability. A deeper bounded channel can absorb a producer catch-up burst. Compare its queue and completion tails alongside refusal counts so a move from rejections to prolonged waits remains visible. The default profiled harness uses 32 waiting slots with diagnostics disabled.

```sh
cargo build --locked --offline --release --manifest-path experiments/native-storage/Cargo.toml --example storage_lab
bench=docs/benchmarks/phase8-5-native
binary=experiments/native-storage/target/release/examples/storage_lab
python3 "$bench/read_refusals.py" capture "$binary" "$bench/read-queue-screen.jsonl" \
  --fixtures target/phase83-fixtures --seconds 60 --repeats 2
python3 "$bench/read_refusals.py" capture "$binary" "$bench/read-queue-reference-1200s.jsonl" \
  --fixtures target/phase83-fixtures --seconds 1200 --repeats 1 --depths 32
python3 "$bench/read_refusals.py" capture "$binary" "$bench/read-queue-candidate-1200s.jsonl" \
  --fixtures target/phase83-fixtures --seconds 1200 --repeats 1 --depths 64
python3 "$bench/read_refusals.py" capture "$binary" "$bench/read-queue-candidate-repeats-1200s.jsonl" \
  --fixtures target/phase83-fixtures --seconds 1200 --repeats 2 --depths 64
python3 "$bench/read_refusals.py" report "$bench/read-queue-screen.jsonl" \
  "$bench/read-queue-reference-1200s.jsonl" "$bench/read-queue-candidate-1200s.jsonl" \
  > "$bench/read-queue-attribution.jsonl"
python3 "$bench/read_refusals.py" report "$bench/read-queue-candidate-repeats-1200s.jsonl" \
  > "$bench/read-queue-repeats-attribution.jsonl"
python3 "$bench/read_refusals.py" report docs/benchmarks/phase8-4-native/qualification.jsonl \
  > "$bench/read-refusals-qualification-history.jsonl"
```

Run captures serially on the same host. The runner alternates order across paired trials, logs the source and executable hashes, and preserves failed cases. A short acceptance screen can reject a queue configuration. Sustained paired evidence is required for a scheduling decision.

The offline analyzer checks that the requested trace and channel depths appear in the capture. Its write gate uses the exact count at or above 50 ms. Its read p99 gate uses the bounds of the percentile histogram bin. A bin that straddles 3 ms leaves the strict read gate unresolved. Event counts and service gates still reconcile when an event category reaches its retention cap. The retained timestamps cover only the sampled events. Use the frozen runner for capture and the workspace analyzer for postprocessing.

## Observed screens and first sustained pair

All four 60-second arms completed in alternating order with zero refusals, expiries and worker errors. Read p99 upper bounds were 2.621–2.884 ms and write p99 upper bounds were 20.972–23.069 ms. All 36 successful writes at or above 50 ms were retained for attribution. Neither depth encountered a full read queue in the screen. [Raw screens](read-queue-screen.jsonl)

| Waiting read slots per shard | In-window written rows/s | Read / write refusals | Read p99 upper | Read queue wait p99 upper | Write p99 upper | Successful writes below 50 ms | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 8,319.89 | 47 / 2 | 2.621 ms | 0.786 ms | 24.117 ms | 99.810% | 52.73 MiB |
| 64 | 8,319.92 | 0 / 0 | 2.490 ms | 0.688 ms | 25.166 ms | 99.807% | 53.03 MiB |

Both 20-minute arms recorded zero expiries and worker errors. Peak outstanding reads and writes at one-second boundaries were 7 and 19 with 32 slots, and 8 and 19 with 64 slots. Both ended with zero outstanding reads and drained two and three writes, respectively. Shared WAL retention peaked at approximately 128 MiB in each arm. The serial pair and the subsequent repeats used executable SHA-256 `e320bf23046f63752f1c83d9a8e0906f4efe8a214784dcce85a44158085b43c4`. Integrity verification checked all 75 source inputs and the eight declared cases across four capture files. [32-slot capture](read-queue-reference-1200s.jsonl) · [64-slot capture](read-queue-candidate-1200s.jsonl) · [Integrity checks](read-queue-integrity.jsonl)

The 32-slot arm captured all 47 full read sends in two bursts. Shard 1 accounted for 15 sends over approximately 22 ms starting at 156.278 seconds. Shards 2–4 accounted for 32 sends over approximately 12 ms starting at 756.328 seconds. Producer lag at those attempts had a 6.80 ms median and a 30.63 ms maximum. Every post-refusal activity sample found a reader executing, with a 3.34 ms median active age. The two runtime brackets recorded up to one completed checkpoint per affected shard and zero forced checkpoints. These samples locate saturation before authentication and show generator lag and reader activity during the bursts. They leave the underlying scheduling or storage cause unresolved. [Per-event samples and brackets](read-queue-attribution.jsonl)

The same attribution output retains and brackets all 592 and 603 late successful writes from the 32- and 64-slot arms. Their median harness queue waits were 27.16 and 23.10 ms, and median authenticated service times were 45.85 and 48.56 ms within those late subsets. All 614 and 519 successful reads at or above the 20 ms diagnostic threshold were also retained. No event category reached its per-shard cap in the first matched pair. The read p99 bins were 2.490368–2.621439 ms and 2.359296–2.490367 ms, fully below 3 ms. Write acceptance used the exact late counts over 311,998 and 312,000 completions. [Exact gate and trace evidence](read-queue-attribution.jsonl)

## Sustained 64-slot results

The same release and fixed 1 ms grouping completed three passing 20-minute windows with 64 waiting read slots per shard. Each window completed all 1,248,000 offered reads and 312,000 offered writes with zero refusals, expiries and worker errors. The read p99 histogram interval was 2.359296–2.490367 ms in all three. [First candidate window](read-queue-candidate-1200s.jsonl) · [Two candidate repeats](read-queue-candidate-repeats-1200s.jsonl)

| Candidate window | In-window written rows/s | Read p99 upper | Write p99 upper | Successful writes below 50 ms | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 8,319.92 | 2.490 ms | 25.166 ms | 99.807% | 53.03 MiB |
| 2 | 8,319.95 | 2.490 ms | 25.166 ms | 99.791% | 51.45 MiB |
| 3 | 8,319.95 | 2.490 ms | 26.214 ms | 99.659% | 54.80 MiB |

The second candidate window retained and bracketed all 593 slow reads and all 652 late writes. The third retained 884 of 887 slow reads and 1,000 of 1,065 late writes. The 256-event cap omitted three slow read timestamps on shard 1 and 20 and 45 late write timestamps on shards 1 and 4. The exact totals, including the omitted events, determine the gate outcome. [Repeat attribution](read-queue-repeats-attribution.jsonl)

Read queue wait p99 stayed at or below 0.688127 ms in all three candidate windows. Each quarter had median outstanding reads of zero and writes of two. The windows drained three, two and two writes, with zero unaccounted admitted requests. Peak native reservations ranged from 45.65 to 46.39 MiB, and shared WAL retention peaked at approximately 128 MiB in each window. [Memory, WAL and drain evidence](memory-read-queue.jsonl)

The 64-slot setting qualifies the benchmark harness on this workload and host. The first sequential pair and its two candidate repeats establish repeatability of the candidate outcome. They leave the isolated causal contribution of queue depth open. Production reader scheduling has its own admission and worker-mailbox boundaries. [Production qualification requirements](../../native/PRODUCTION_READINESS.md)
