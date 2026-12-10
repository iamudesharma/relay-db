# Historical WAL stall correlation

Iteration 23 barrier 88594 synchronized 31,270 bytes for shards 4 and 3
and spent 407.828 ms in the physical WAL sync. Append took 0.192 ms.
Neither rotation nor reclamation ran before the sync, and the trace shows
zero overlap with any measured RelayDB checkpoint or successor phase.

| Event | UTC on 2026-12-04 |
| --- | --- |
| macOS begins mounting system volume for MobileSoftwareUpdate | 11:57:02.830 |
| WAL physical sync starts | 11:57:02.856028 |
| WAL physical sync ends | 11:57:03.263858 |
| APFS mount completes | 11:57:03.386 |
| macOS begins unmounting the system volume | 11:57:03.444 |

The archived generator reported that the database’s scratch directory was
on APFS Data volume `disk3s1`. The mount affected system volume `disk3s3`.
A local device query identified both volumes as members of APFS container
`disk3`. The entire physical sync coincided with the timed APFS mount on
the same container. This is the strongest verified source of competing
storage work for this event. The retained records locate the overlap at
the APFS container level. Kernel lock and device queue timings remain
unmeasured.

Within the exact sync interval, 424 reads and 90 writes completed
successfully. Sixteen writes received an overload response. The p99 delay
from scheduled offer to issuance was 0.202 ms for writes, with zero
missed offers. The successful write p99 from scheduled offer to response
was 433.121 ms.

The host logged an AC adapter attach at 11:56:52 UTC, roughly eleven
seconds before the 408 ms stall. Three other Iteration 23 syncs of
98.080 ms, 66.368 ms, and 59.668 ms had zero classified APFS mount or seal
events in their narrowly scoped system-log windows. Two coarse Iteration
21 intervals likewise contained zero classified events in the surrounding
log windows. Those older samples locate the counter increments at
one-second resolution.

Wall timestamps for precise events use interpolation between the archived
server samples that enclose the sync on the active clock. The 408 ms
correlation uses samples 568 through 570. System log timestamps have
millisecond precision. The capture preserves only classified events,
timestamps and device identifiers.

[Sanitized machine-readable evidence](apfs-wal-correlation.json)
