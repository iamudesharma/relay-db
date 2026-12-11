# Generated conversation-summary checkpoints

Voice Duplex can opt into revision-checked summaries using
`VOICE_DUPLEX_RELAYDB_SUMMARY_CHECKPOINT=1` and
`VOICE_DUPLEX_POSTCALL_MODEL_REVISION=<SHA-256 of the pinned model>`.
The existing external summary job takes its bounded input from finalized,
retained user transcripts. The checkpoint records the terminal session
revision, source IDs and versions, model identity and revision, workflow job
and lease generation, expiry, and the generated text as unverified.

Use the configured worker's `--summary-checkpoint ARTIFACT --principal OWNER`
mode to read an artifact. It checks the authenticated tenant and partition,
the session owner and consent, retained transcript revisions, the completed
job's artifact version and digest, and expiry at the response boundary. If
the partition changes during those reads, it reports `RESYNC_REQUIRED`.
Retry the read from the beginning. The worker can retry explicit rate-limit
refusals on the read-only checks within a three-retry budget. Writes retain
the existing job lease and durable idempotency contract.

The generation and workflow completion use separate commands. A staged
artifact is ineligible for review until the completed job points at that
exact version and body. Consent changes, source deletion or correction,
expired evidence, and terminal workflow payload retirement can make an
artifact unavailable. Authorized raw document access can still see the
unverified artifact until ordinary retention or purge. The principal passed
to the local worker is an operator assertion checked against the stored
session owner. The checkpoint contains no authoritative memory. It
stays outside automatic prompt assembly. Independently forgetting or
correcting an approved memory does not change the retained transcript, so
auto-attachment requires additional dependency tracking.

Input uses the existing 16 KiB, 256-row and 128-page bounds. Output is capped
at 4 KiB. The local fixture adds 96 synthetic finalized history rows to one
consented utterance and checks both backends with a deterministic external
model endpoint. The first run used per-source GETs and hit rate limits. The
paged retry completed the worker but still hit one inspection rate limit.
The bounded hint-aware reader passed the initial inspection and reopen
on both backends. An earlier fixture also expected Iteration 8's
`supplied` verification label. The final run uses the existing Iteration 9
atomic reviewed-transcript label. It passed on both backends, validated 97
transcript revisions each, returned the same 16-byte generated artifact
after reopen, and refused the checkpoint after correcting a source, including
on restart. Eight focused checkpoint, ten existing review and five adaptive
extraction unit tests passed. [First failure](verification/) · [Page retry](paged-retry/) ·
[Read retry and earlier fixture failure](read-retry/) · [Final verification](final-qualification/)
