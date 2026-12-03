# Native runtime group commit

Before Phase 8.2, the common shard writer could drain several approved
document requests, but the native adapter used the default serial
`transact_group` implementation. Each request synchronously waited for its
own barrier. The native kernel therefore saw one eligible write at a time.

The adapter now enqueues all eligible logical requests under the existing
committer queue lock and wakes that committer once. It introduces no new
worker queue. Each callback is prepared against the committed root and
the overlay of preceding successful transactions. Callback errors remain
request-local. A cached receipt that used tentative state waits for
publication and fails if the covering WAL append or sync is ambiguous.
The kernel retains separate transaction IDs and commit records.

The existing kernel group count, byte and per-tenant limits still apply.
A scheduler submission can span multiple barriers up to the queue cap.
Previously a later high-priority member or a later tenant with unused quota
could run before an earlier sibling. Both cases produced spurious conflicts
in dependent read-modify-write callbacks. The queue now assigns accepted
members consecutive positions under its existing admission lock. Only the
next position in each submission is eligible. Selecting it enables the next
sibling, so the two can still share a barrier. The committer reconsiders
priority lanes after every selection. Independent voice work can pass an
ordered bulk head. A refused member occupies no position. The queue charges
each pending member under its existing limits. Multi-member calls use one
shared cursor for their lifetime.

Regression tests cover same-lane A/A/B tenant quotas, mixed priorities,
byte-limited barriers and an intervening admission rejection. An injected
sync failure on the second barrier preserves the first acknowledgement,
returns an ambiguous I/O error for the second member, and rejects the third
member with a recovery-required error before its callback runs. Reopening
replays the second member when its complete WAL frame survived. Intermediate page versions
retired by another member remain in WAL for prefix recovery. The main data
file only writes versions reachable from the final group root. The WAL
still synchronizes before readers can observe the new root.

A deterministic test puts an insert, replay, failed duplicate and CAS on
one partition into the same group. Two durable transactions share one
barrier while the failed request adds no event and the retry returns its
receipt. The ambiguous-barrier test also verifies that a receipt observed
in tentative state is not acknowledged without a successful barrier.

The runtime's write-back configuration retains up to 1,024 immutable, WAL-backed data pages per shard. The committer inserts the final page images in the pager after the successful barrier and before publishing the new root. Reads from older snapshots retain their original page IDs. Cache pressure and checkpointing flush contiguous page runs in chunks of up to 32 pages. An oversized group uses the existing write-through path. Checkpointing synchronizes the data before publishing metadata and resetting the WAL. Dirty-page lookup, eviction and recovery use the existing page format.

A failure that depends on tentative preceding writes now waits for their covering barrier just as a replayed receipt does. If that barrier fails, callers get the ambiguity error. Deterministic subprocess tests terminate the committer on either side of publication after the barrier, reopen the file, retry the request, and check one durable event and one sequence increment. The volatile/durable VFS model independently discards unsynchronized bytes during an interrupted write-back checkpoint.

The runtime reports a same-group span for its slowest scheduler group, counts preparation rejections, and measures request enqueue-to-reply latency. Whole-shard VFS deltas include checkpoint synchronizations that fall between adapter calls. Group counters include durable logical writes. Failed predicates and receipt replays can both complete without adding a commit record. [Group tests](../../crates/relay-storage-native/tests/group.rs) · [Crash model](../../crates/relay-storage-native/tests/power_model.rs)
