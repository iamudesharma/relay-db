# Pinned Haru Metal overlap control

The 4,522,673,920-byte Haru-4B Q4_K weight file matched the pinned SHA-256. Its first transfer timed out at 1,721,448,857 bytes and resumed against the same official repository revision. The speech.cpp 0.11.3 release archive matched the published digest. The extracted library exposes the expected arm64 speech dialogue C ABI and loads the Apple Metal frameworks. [Release and license](https://github.com/nyosegawa/speech.cpp/releases/tag/v0.11.3) · [Haru model card](https://huggingface.co/sakasegawa/Haru-4B-GGUF) · [Metal inspection](metal-install.log) · [Model confirmation](model-resume.log)

Each run sent two copies of the same 16 kHz Zipformer fixture clip with a 540 ms gap over the existing continuous Haru WebSocket, followed by the fixed silence window. Input and assistant PCM streams overlapped in the fixture. First PCM is measured from the start of client input. The overlap column counts output frames with at least one 20 ms window above the existing −40 dBFS threshold while a fixture clip was being delivered.

| Backend | First delivered PCM | Audible overlap frames | Coverage of input duration | Final frame lag | Model frame compute / output audio |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQLite WAL/FULL | 227 ms | 39 | 99.7% | 69 ms | 0.506 |
| Native-only | 207 ms | 52 | 99.7% | 66 ms | 0.509 |

Both arms used one continuous response generation, advertised no resume token, completed explicit session end and recovered the ended row after RelayDB restart. The compute ratio divides the model frame histogram's accumulated wall seconds by the returned PCM duration. The owner process's CPU and peak RSS were not sampled separately in this Haru fixture. It exercises the existing provider capabilities. Haru still disables signed resume, product transcript recording, dynamic context and tools, and its physical audio output was not measured.

[SQLite raw](sqlite/summary.json) · [Native raw](native/summary.json) · [SQLite provider counters](sqlite/voice-metrics.prom) · [Native provider counters](native/voice-metrics.prom) · [Fixture script](../../../../scripts/phase16/voice_haru_i8.py) · [Top-level process exits](../timed-status.txt)
