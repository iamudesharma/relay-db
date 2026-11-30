# Experimental transactional secondary index records

The native `secondary-index-research` feature provides typed order-preserving
components, scoped unique and non-unique records, snapshot prefix paging,
and half-open typed range scans.
Components support booleans, signed and unsigned integers, finite Float64,
UTF-8 text ordered by encoded bytes, and arbitrary bytes. Types have
distinct tags. Composite fields terminate with escaped zero bytes where
necessary. Non-unique records sort by tuple, then row ID.

Callers reserve an index namespace and stage all changes for that index
once in a prepared transaction callback. Uniqueness and ownership checks
read the tentative predecessor view and the request-local change map.
A failure leaves the caller's batch untouched. Keys and row IDs are
bounded. The caller includes the authoritative document changes in the
same batch. Tests verify atomic duplicate rejection, namespace separation,
typed range ordering and paging within the originating snapshot and bounds.

The runtime does not yet maintain declared secondary indexes for ordinary
document operations. Catalog DDL, index building, rebuild and verification,
runtime typed range predicates, authorization integration and query planning
remain open. Experimental cursors belong to their originating snapshot.
