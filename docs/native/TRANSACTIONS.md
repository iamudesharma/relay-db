# Transaction and recovery contract

One committer serializes each physical shard. Preconditions are evaluated
against the state at that transaction's position in the group. A failing
precondition aborts its own batch. Reads use an immutable root registered
under the snapshot state mutex. A write derived from a historical read
requires an explicit expectation on every dependency the caller wants to
validate. The API makes no general serializability claim for such workflows.

Every successful transaction has its own commit record and dense commit
sequence. A group is published only after its WAL barrier succeeds.
Independent snapshots may observe the final group root without observing
intermediate roots. A WAL write or sync failure is an ambiguous outcome.
Recovery may find a contiguous prefix of complete transactions from that
group, so retry through a durable idempotency key. Readers may retain their
last published view while the writer requires recovery.

A page reachable from a published snapshot is immutable. Retirement at commit
sequence S permits reuse only when every active snapshot is at S or later.
Never-published allocations can be discarded independently. Recovery validates
complete WAL frames and truncates only an incomplete tail under the
sequential-write fault model. Required corrupt records produce a diagnostic
error. At a checkpoint, synchronize tree data, persist and synchronize the
freelist, publish metadata and synchronize it, then reset the WAL. Failures
during checkpoint publication require recovery before further writes.
