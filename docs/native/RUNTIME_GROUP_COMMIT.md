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
Large caller groups can span multiple barriers. Intermediate page versions
retired by another member remain in WAL for prefix recovery. The main data
file only writes versions reachable from the final group root. The WAL
still synchronizes before readers can observe the new root.

A deterministic test puts an insert, replay, failed duplicate and CAS on
one partition into the same group. Two durable transactions share one
barrier while the failed request adds no event and the retry returns its
receipt. The ambiguous-barrier test also verifies that a receipt observed
in tentative state is not acknowledged without a successful barrier.
