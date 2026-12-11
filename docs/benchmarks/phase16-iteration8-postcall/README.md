# Grounded post-call memory

The experimental external Voice Duplex worker uses a schema-constrained local model to select from a bounded set of exact excerpts. The existing worker remains available. Consent, terminal session ownership, transcript time and role, exact document revision, completed job receipt, artifact digest and reviewer confirmation gate publication. The accepted operation uses RelayDB's existing private persistent memory and its stable mutation identity.

The operator attests to a human-approved assertion. This path checks current transcript evidence immediately before the write. The memory is a human-supplied source with scalar transcript provenance and a retention ceiling equal to the source's configured transcript expiry. The check and ordinary memory write are separate operations. Correction and forgetting remain separate explicit memory operations.

## Functional verification

Ten Python review tests passed. Both frozen Iteration 7 engines passed deterministic end-to-end store and approval checks on disposable roots. Each began with the existing consented Voice Duplex store fixture and completed exactly three durable workflow stages. Assistant, partial and expired items were excluded from the extraction worklist. Before approval, neither returned memory. The later application-store session could retrieve the approved assertion through the same bounded IntelligentContext API used by Voice Duplex. Both repeated the same approval without another revision, applied an explicit correction, forgot it and reopened with it absent. Changed transcript revision, changed artifact revision, unconfirmed requests, a wrong principal, a foreign tenant and a reader credential were denied.

The functional controls use a loopback inference stub. Initial attempts exposed a missing local shared-library path, a remote workflow lookup capability boundary, scalar-only memory properties and the partition-scoped document revision. Their logs remain preserved. The final integration uses one existing ordered workflow list lookup for the completed job, flat scalar provenance and the actual persisted artifact revision. [Unit tests](unit-tests-review-bounds.log) · [SQLite final fixture](stub-sqlite-decoys.jsonl) · [Native final fixture](stub-native-decoys.jsonl) · [Outcome ledger](status.txt)

## Model fixture

The source fixture has two development cases and seven separately authored holdouts. It covers explicit positive and negative preferences, stable facts, corrections, independent duplicates and exclusions for transient statements, assistant claims, prompt-shaped text and sensitive material. Evidence identities and revisions are assigned deterministically. The evaluation records per-source precision and recall, typed classification matches, invalid quotes or source revisions, conflicts, duplicates, output shape, model rejections, duration, token usage and sampled model-process RSS. Raw private transcript or model output text is excluded from normal metrics. [Fixture](extraction-fixture.json) · [Evaluation driver](../../../scripts/phase16/postcall_extraction_evaluation.py) · [Approval fixture](../../../scripts/phase16/postcall_approval_fixture.py)

The primary model and cached comparison ran sequentially on the shared Apple Silicon host with no `cargo` or `rustc` processes. The fixture is synthetic English and exercises the implemented screening policy. Its precision and recall apply to these labeled source revisions.

| Cached asset | Publisher SHA-256 matched | Publisher model license |
| --- | --- | --- |
| LFM2.5 350M Q5_K_M, the same bytes as Iteration 7 | `e8985a31d95fab69e894216ce1712b57a55f1561093ec7cf408b781834eb8435` | LFM 1.0. [Weight pointer](https://huggingface.co/LiquidAI/LFM2.5-350M-GGUF/blob/main/LFM2.5-350M-Q5_K_M.gguf) · [Model card](https://huggingface.co/LiquidAI/LFM2.5-350M) |
| Qwen2.5 0.5B Instruct Q4_K_M | `74a4da8c9fdbcd15bd1f6d01d621410d31c6fc00986f5eb687824e7b93d7a9db` | Apache 2.0. [Weight pointer](https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF/blob/main/qwen2.5-0.5b-instruct-q4_k_m.gguf) · [Model card](https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF) |

### Real model results

| Model and policy | Holdout source recall | Precision | Well-formed model calls | Median call time | Max sampled LLM RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| LFM2.5 legacy | 0/8 | — | 0/7 | 612.7 ms | 383.1 MiB |
| LFM2.5 grounded | 6/8 | 6/6 | 6/6 | 72.2 ms | 383.1 MiB |
| Qwen2.5 legacy | 0/8 | — | 3/7 | 216.5 ms | 606.1 MiB |
| Qwen2.5 grounded | 1/8 | 1/1 | 5/6 | 49.8 ms | 605.9 MiB |

One holdout had no eligible source and skipped grounded inference. Every accepted grounded proposal quoted the exact text and cited the correct source revision. Both real grounded arms recorded zero unsupported source selections or typed mismatches. LFM selected only one of two sources in the conflict and independent-duplicate holdouts. Separate deterministic controls preserve both when selected. Qwen found one labeled source under this policy. [LFM holdout](lfm/holdout.jsonl) · [Qwen holdout](qwen/holdout.jsonl) · [LFM host](lfm/host-before.log) · [Qwen host](qwen/host-before.log)

Iteration 7 archived zero accepted proposals and did not retain raw model output. The exact old prompt reproduced on the pinned LFM returned fenced, unparseable output and finished at the 160-token limit. All nine legacy LFM calls across both splits showed that behavior. The grounded call for the same development example produced one accepted source at eight completion tokens. [LFM development replay](lfm/development.jsonl) · [Earlier outcome](../phase16-parallel-iteration7/voice/summary.json)

Using the final Iteration 8 binaries and the frozen Iteration 8 Voice Duplex store contract, the actual LFM accepted one grounded proposal per backend for the consented fixture. Both authenticated reviewers approved the statement and retried without creating a second revision. A later application-store session and direct bounded IntelligentContext request returned it. The same controls confirmed rejection of stale evidence, the explicit correction, forgetting and absence after restart. The actual-model approval lane did not route a later audio turn through the context request. Both outer launchers and stopped model processes recorded exit zero. [SQLite real approval](lfm/approval-sqlite.jsonl) · [Native real approval](lfm/approval-native.jsonl) · [LFM launcher](lfm/run-status.json) · [Qwen launcher](qwen/run-status.json)

## Reproduce

```sh
PYTHONDONTWRITEBYTECODE=1 python3 ../voice-duplex/scripts/test-postcall-review.py
export SHERPA_ONNX_LIB_DIR=/path/to/pinned/local/sherpa-onnx/lib
bash scripts/phase16/run_postcall_extraction_local.sh \
  /tmp/relaydb-postcall-lfm \
  ../voice_agents/models/llm/LFM2.5-350M-Q5_K_M.gguf \
  target/phase16-iteration8-release/release/relaydb \
  target/phase16-iteration8-native/release/relaydb \
  target/phase16-iteration8-voice/store_contract 1
```

The optional `--speech` argument to the approval fixture runs the existing local speech test after approval and after forgetting. It requires the existing STT, LLM and TTS endpoints and an audio query relevant to the approved preference. Its child application checks belong to the voice run, separate from model extraction quality metrics.

[llama.cpp structured-response contract](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md#post-v1chatcompletions-openai-compatible-chat-completions-api)
