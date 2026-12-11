# Representative passage corpus inventory

The local validation Parquet, encoded HotpotQA fixture, and multilingual E5
small ONNX model and tokenizer are still available. The existing archived
comparison uses 638 distinct passages and 64 queries at 384 dimensions. A
larger screen can sample different IDs from that Parquet and reuse the pinned
encoder. Its source pool would still be the union of supplied query contexts.
The ESCI and GloVe artifacts cover product and word vectors respectively.
[Local fixture manifest](../phase11-graphrag/hotpot-corpus.json)
· [Authenticated passage baseline](../phase16-iteration9-passage/README.md)

LoTTE is a candidate for a larger passage benchmark. The authors publish
StackExchange answer passages, IDs and relevance labels, with separately
specified development and test pools. The pooled development data contains
about 2.4 million answer posts. MS MARCO provides an independent alternative
with 8,841,823 passages and separate TREC relevance judgments. The dataset
and any exported source text would be subject to the respective dataset
provenance and licensing terms.
[LoTTE format and download](https://github.com/stanford-futuredata/ColBERT/blob/main/LoTTE.md)
· [ColBERTv2 paper](https://aclanthology.org/2022.naacl-main.272/)
· [MS MARCO data inventory](https://github.com/microsoft/msmarco/blob/master/Datasets.md)
· [TREC Deep Learning judgments](https://microsoft.github.io/msmarco/TREC-Deep-Learning-2020.html)

A one-million-row 384-dimensional Float32 corpus requires 1,536,000,000
bytes for vector values alone. This excludes input text, IDs, database
records, derived artifacts and staging. The archived local encoder took
168.3 seconds for 704 passage and query inputs, including model load. A
linear extrapolation gives approximately 2.8 days for one million same-shape
inputs on the same single-thread configuration. Actual throughput depends on
sequence lengths, batching and the encoding host.
[Archived encoding manifest](../phase11-graphrag/hotpot-corpus.json)
· [Encoder](../../../scripts/phase11/prepare_hotpot.py)

The qualification remains open. This inventory performed no large download,
encoding or timed search. A valid run needs a pinned passage and evaluation
split, an encoded artifact and compatibility manifest, complete Float32 search
references, and separate relevance labels. Report exact-neighbor agreement
and gold-source coverage independently.
