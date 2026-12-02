# Phase 10.2 benchmark reproducibility

This directory preserves the new indexed-disk, hybrid and frozen-V3 measurements. The Phase 10, 10.1 and 11 captures remain in their original directories. All measurements in this phase use a shared development host. Dedicated-host qualification remains open.

```sh
sdks/python/.venv/bin/python scripts/phase12/requalify_v3.py \
  /path/to/new/v3-captures
```

The script validates the frozen V3 executable, Rust probe, Hotpot data and original benchmark drivers against their archival checksums. It serializes the original two-phase mixed trials and records every subprocess exit. Use `scripts/phase11/summarize_mixed.py` to reconcile the JSONL. The same executable ran a separate process-kill recovery probe with `scripts/phase12/verify_v3_recovery.py`. [Exact V3 commands and status](v3/processes.jsonl) · [V3 provenance](v3/provenance.json) · [Interrupted ingestion recovery](v3/recovery.log)

[Disk index evidence](disk/README.md) · [Hybrid ranking](hybrid/README.md) · [Instrumented transport](transport/README.md) · [Scalable retrieval report](../../PHASE10_2_RETRIEVAL_PERFORMANCE.md)
