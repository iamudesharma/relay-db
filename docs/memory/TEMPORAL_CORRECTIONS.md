# Temporal corrections

A record version has a validity interval and a server-generated recorded time. Use `valid_at_ms` to ask when it applied and `known_at_ms` to ask what versions had been recorded by a point in time. Supersession records its own time and retains the authorized previous version within the history budget. Revision numbers are monotonic within a memory ID.

For example, a preference can be recorded on March 1, corrected on March 8, and declared effective from March 3. Recall with a March 5 valid time and a March 6 known time can return the original recorded preference. The same valid time with a March 9 known time can return the correction. Retention is evaluated at the request's current time.

An explicit correction uses `correct` with the current expected version. For ordinary updates, use `supersede` with the new classification and validity interval. Independent assertions can coexist under the same subject, category and conflict key. A recall response can include a preferred record and evidence IDs for opposing assertions. The original authorship and source stay available in retained history.

Source authorization still applies to historical queries. A superseded or deleted GraphRAG source version cannot reappear as evidence through a historical memory query. [Lifecycle](LIFECYCLE.md) · [Conflict ranking](CONTEXT_ASSEMBLY.md)
