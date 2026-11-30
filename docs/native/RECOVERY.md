# Recovery

Open chooses the newest checksum-valid metadata copy. It parses the WAL
before replay, validates complete frames and applies contiguous newer
commits in order. Full images redo data writes, and allocation and
retirement deltas restore free-page membership. An incomplete final frame
may be truncated within the sequential-append fault model. Complete
checksum failures stop recovery and preserve the WAL for diagnosis.
A nonempty WAL beside an empty data file fails open.

A failed write or sync can leave complete transactions in the WAL. Reopen
can make them visible, and an idempotency receipt is the application retry
mechanism. Recovery checkpoints replayed state. Replay currently stages
the WAL in memory. Physical power-loss and bounded recovery at scale
remain release gates.
