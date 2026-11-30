# Snapshot visibility

Acquisition registers the current root and commit sequence under the
registry mutex. Reads stay on that immutable root. Later commits publish
only after synchronization. Drop unregisters the snapshot and releases
eligible retired pages under the registry mutex. File ownership persists
until surviving snapshots and the engine both release their handles.

Explicit predicates validate historical observations at the transaction's
position in the commit order. Snapshot expiration, cancellation, age-based
diagnostics and resource admission remain open.
