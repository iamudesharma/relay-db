# Vector and hybrid search

Discover `relaydb_v1_vector_put`, `relaydb_v1_vector_search` and `relaydb_v1_hybrid_search` under your scoped credential. Supply vectors from one embedding space per collection. Match the stored dimensions and normalize according to the expected distance function. For this example, vectors are two-dimensional.

```sh
relaydb call relaydb_v1_vector_put --args '{"collection":"manual","id":"battery","text":"battery replacement","embedding":[1,0],"tag":"repair"}'
relaydb call relaydb_v1_hybrid_search --args '{"collection":"manual","text":"battery","embedding":[1,0],"tag":"repair","distance":"cosine","limit":4}'
```

The service applies exact vector scoring and the runtime's existing phrase search and rank fusion. The agent API imposes a maximum of 512 dimensions per supplied vector and 16 hits per call. Retain the original record IDs or source links for provenance. Approximate indexing and external embedding generation are outside this API. [Runtime memory and index behavior](PHASE5.md).
