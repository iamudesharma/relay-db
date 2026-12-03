# Voice memory and explainable product retrieval

A RelayDB application can assemble a customer context using one authenticated `product_context` graph query. The request identifies the customer and supplies an explicit or indexed catalog candidate source, the valid time, hard constraints, and optionally a model-specific Float32 query and a current voice fence. The result includes the active preference statements, source evidence, temporal intervals, applied constraints, eligible products and the product relationships used by the query. `OWNS` and `PURCHASED` appear as separate kinds of customer evidence. An empty or unavailable customer yields an empty context.

## Finalized turns

1. Finalize the conversation turn through the ordinary voice API.
2. Translate a finalized turn into structured node or relationship assertions in the application. Extraction and embedding generation run independently of audio delivery.
3. Submit the graph facts through `Tenant::ingest_voice_facts` or the authenticated `graph_ingest_turn` command, using the finalized session's fence and an idempotency key. The writer validates the current session generation and turn epoch and the referenced committed turn. Fence invalidation is serialized with commit admission. The graph transaction uses the bulk write queue.
4. For a live response, pass the current fence to `product_context`. The read requires access to the graph and the voice session. Turn invalidation cancels the retrieval. Providers can also subscribe to the session cancellation signal while generating a response.

Voice ingestion replaces caller-supplied evidence with a reserved opaque SHA-256 reference to the tenant, partition and exact finalized fence. Generic graph writes reject this reserved provenance prefix. Clients can store ordinary application-supplied evidence with other graph mutations. All evidence strings are inert data. A client dereferencing an evidence reference must apply the source system's authorization and retention policy. Finalized graph extraction accepts only node and edge assertions. Partial transcripts and audio frames keep their existing live path.

## Preferences and constraints

The executor seeks outgoing typed adjacency for `LIKES`, `DISLIKES`, `PREFERS`, `AVOIDS`, `INTERESTED_IN`, `OWNS` and `PURCHASED`. It compares statements for the same target and family. Ownership and purchase each form their own family. Other preference statements referring to different products, features or brands can coexist.

By default, inferred statements are excluded. With `include_inferred` enabled, `explicit_first` prioritizes explicit statements and then server recording time. `latest_first` prioritizes recording time and then explicit classification. Valid-from time, negative classification and stable edge ID break remaining ties. The winning record retains its original inference flag, evidence and optional confidence. Corrections should identify the affected target and valid interval. A historical read with a recording cutoff can recover a prior interpretation within retention.

A product has label `Product`. Scalar properties `price_minor`, `currency`, and `available` encode budget and availability. A price cap requires a currency and an integer nonnegative price. Requests name required and excluded feature IDs, one optional category ID and any required compatible product IDs. Directed outgoing product links `HAS_FEATURE`, `MADE_BY`, `BELONGS_TO` and `COMPATIBLE_WITH` supply evidence. A compatibility requirement follows the stored edge direction. Applications storing symmetric compatibility can write both directions atomically.

Hard exclusions, required properties and graph constraints are checked before ranking. Negative preferences can exclude a product directly or through a linked feature, brand, category or compatible product. The default policy requires explicit product evidence to satisfy a positive requirement. An exclusion match blocks a candidate even if the product link is inferred. Missing hard requirements omit the product. These checks operate on present, visible catalog assertions. The result cannot establish completeness of an externally supplied catalog.

Eligible products are ordered by the number of distinct matching positive preferences, then optional exact vector score, then product ID. The result links each match to its preference IDs and complete product-link records, including evidence and temporal metadata. The optional vector explanation includes model, version, vector ID and score. Standalone `rank_entities` can provide a vector-only comparison using the same stored records. [Query engine](QUERY_ENGINE.md)

The operation measures database-side work. Calling-model inference, microphone capture, synthesis and WebRTC transport have independent latency and capacity characteristics. [Graph workload evidence](BENCHMARKS.md)
