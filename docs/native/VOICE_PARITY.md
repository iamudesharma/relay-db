# Native voice and memory parity

The embedded native option supports document transactions and replay.
Native voice and memory entry points still return explicit unsupported
errors. SQLite remains the supported voice runtime. Phase 8.2 did not run
a matched native voice or memory performance test.

Future work must preserve generation and turn-epoch fencing, existing
session coordination, final transcript durability, authorization and event
replay. Partial transcriptions, live audio and interruptions continue to
use the existing ephemeral runtime.
