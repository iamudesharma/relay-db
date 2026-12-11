# Iteration 10 grounded memory extraction

The optional Voice Duplex worker mode revisits omitted source excerpts with one bounded local model call. It starts from the same explicit-statement worklist as `grounded_selection_v1`. The follow-up includes at most eight omitted excerpts, with competing evidence, corrections and exclusions considered first. The model returns one Boolean per excerpt. The worker rejects malformed or misaligned verdicts and retains first-pass proposals when the follow-up fails. The full result still has at most eight proposals from the 32-candidate worklist.

Enable the experiment on the external Voice Duplex post-call worker using both `VOICE_DUPLEX_RELAYDB_GROUNDED_POSTCALL=1` and `VOICE_DUPLEX_RELAYDB_ADAPTIVE_POSTCALL=1`. The worker verifies the exact source row and revision after inference. The existing authorized human approval and shard-local evidence validation govern authoritative memory publication. The model supplies selections, while quotation, identity, polarity and correction metadata come from the retained source. Generated proposals remain unverified. Long and compound turns, uncertain statements and unsupported implicit preferences still use the existing policy.

## Iteration 9 omissions

The audit locates ten eligible omissions at model selection across eight scenarios. Each omitted revision reached a shortlist of one to three excerpts, with a structurally valid response ending normally. These calls used 114–151 prompt tokens and eight completion tokens. Two other labeled revisions were excluded before inference by the explicit-statement rule. The ten modeled omissions include negatives, corrections, distinct facts and a repeated statement from an independent revision. The reasons for the model’s individual choices remain undetermined. [Source-level audit](i9-omissions.jsonl) · [Archived output](../phase16-parallel-iteration9/spoken-qualification/extraction-holdout.jsonl) · [Iteration 9 labels](../../../scripts/phase16/postcall_holdout_i9.json)

## Evaluation design

The fixture has eight authored development scenarios and 52 separate holdout scenarios. The preflight records 143 labeled source revisions in the holdout, with 141 passing the existing deterministic gate. Twelve additional excerpts reach the model gate despite being task-bound, conditional on transient circumstances or quoted from an example. This checks proposal precision even where deterministic eligibility accepts the text shape. Eighteen rows are excluded by the modeled consent, role, finality and temporal checks. The fixture tests extraction from synthetic finalized text using the application’s source predicate and a fixed clock. [Fixture](../../../scripts/phase16/postcall_holdout_i10.json) · [Preflight](fixture-preflight.json)

The evaluator runs both arms on the same inputs, alternating order by case. Both arms use the same local server and model weights. Proposal precision uses the authored labels, while exact quotation and source revision are checked independently. Eligible-source recall uses labels that pass the deterministic excerpt policy before the worklist cap. Each case records worklist and scope exclusions, structurally valid responses, per-arm latency, tokens and process RSS sampled after inference. Local model cache state is retained within each run. [Evaluator](../../../scripts/phase16/postcall_extraction_evaluation.py)

## Measured results

The first pilot rejected all 14 follow-up responses and preserved the one-pass output. Raw synthetic replies contained a single JSON Boolean where the worker required an aligned array. The pinned llama-server reads the schema from a nested `json_schema` envelope for the selected response format. The adaptive arm now sends that envelope and retains local validation of each verdict. With the repaired wire format, development recall rose from 7/15 to 13/15. The already observed Iteration 9 replay rose from 13/23 to 20/23 eligible sources. The original single-pass arm kept its wire format. [Failed pilot](pilot/) · [Raw reply investigation](pilot-shape/) · [Repaired pilot](pilot-schema/) · [Pinned server implementation](https://github.com/ggml-org/llama.cpp/blob/dee2a846b/tools/server/server-common.cpp#L878-L889)

| Held-out metric | Grounded single pass | Adaptive follow-up |
| --- | ---: | ---: |
| Eligible-source recall | 63/141 (44.7%) | 107/141 (75.9%) |
| All labeled-source recall | 63/143 (44.1%) | 107/143 (74.8%) |
| Proposal precision | 63/66 (95.5%) | 107/115 (93.0%) |
| Unsupported by the durable-memory labels | 3 | 8 |
| Incorrect quote, source revision or typed label | 0 | 0 |
| Labeled conflict cases fully matched | 1/11 | 10/11 |
| Labeled duplicate cases fully matched | 0/4 | 1/4 |
| Valid model responses | 49/49 | 88/88 |
| Median case latency | 70.29 ms | 137.27 ms |
| Case latency p95 | 90.59 ms | 180.76 ms |
| Peak sampled model process RSS | 397.8 MiB | 397.8 MiB |

The unsupported proposals quoted existing source rows whose statements failed the durable-memory labels. The adaptive arm improved recall and conflict coverage, missed the 80% eligible-source target, and lowered precision while adding model work. It remains an opt-in review mode. This local run used LFM2.5 350M Q5_K_M with llama-server 10150 on a 10-core macOS arm64 host with 16 GiB of physical memory and about 20 GiB of recorded swap use. Latencies measure the synthetic extraction case, including model requests. Full voice-session and database approval timing have separate evidence. [Per-case and aggregate results](holdout/holdout.jsonl) · [Host and model fingerprints](holdout/) · [Launcher and model exits](holdout/run-status.json)

## Reproduction

Run from the RelayDB checkout with the sibling Voice Duplex checkout and the pinned local model already available.

```sh
python3 -B scripts/phase16/test_postcall_adaptive.py
python3 -B ../voice-duplex/scripts/test-postcall-review.py
bash scripts/phase16/run_adaptive_postcall_i10.sh /tmp/i10-extraction-pilot \
  ../voice_agents/models/llm/LFM2.5-350M-Q5_K_M.gguf pilot
bash scripts/phase16/run_adaptive_postcall_i10.sh /tmp/i10-extraction-holdout \
  ../voice_agents/models/llm/LFM2.5-350M-Q5_K_M.gguf holdout
```

The launcher requires fresh output directories. It records the local GGUF and llama-server fingerprints, source snapshots, configuration, host conditions and the status of each child process. The pilot replays the already observed Iteration 9 labels as a development control and uses the separate Iteration 10 development split before the holdout. The five adaptive tests passed with the repaired schema. The existing review suite passed its initial run. A later shared-worker integration exposed two legacy test-mock failures during summary development. [Adaptive tests](test-adaptive-final.log) · [Initial review tests](test-existing-review.log) · [Integration retry](test-existing-review-final.log)
