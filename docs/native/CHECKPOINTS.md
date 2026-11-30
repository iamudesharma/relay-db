# Checkpoints

The shard committer handles explicit requests and size or commit-count
thresholds. It synchronizes tree images, writes and synchronizes a new
freelist chain, writes and synchronizes both metadata copies, and finally
truncates and synchronizes the WAL. The old freelist chain is not reused
during publication. A checkpoint error requires reopen before further
writes. Already published read snapshots remain readable.

This is a foreground operation on the storage committer. Bounded
background scheduling, a recovery-time objective and checkpoint soak
measurements remain open.
