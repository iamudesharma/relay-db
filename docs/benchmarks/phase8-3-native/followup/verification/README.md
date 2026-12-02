# Follow-up verification

| Check | Result |
| --- | --- |
| Default workspace | [126 passed, two ignored subprocess fixtures](reuse-default.txt) |
| All-feature workspace | [184 passed, three ignored subprocess fixtures](reuse-all-features.txt) |
| Shared native runtime | [16 passed](shared-runtime.txt) |
| Standalone research targets | [Eight passed, one ignored subprocess fixture](reuse-research.txt) |
| Strict Clippy | [Default](reuse-clippy-default.txt) · [All features](reuse-clippy-all-features.txt) · [Standalone](reuse-research-clippy.txt) |
| Release build | [Passed](reuse-release.txt) |

The parent recovery tests run the ignored subprocess fixtures. New coverage verifies the shared dwell bound, empty-branch reuse, exclusive ownership and capacity of the page recycler, eviction of retired dirty images during checkpoint I/O, durable event IDs after reopen, and acknowledgements made while background checkpoint barriers are paused. Process exits before either checkpoint barrier and with an unreferenced prepared segment header verify replay of acknowledged writes. These tests and the local APFS benchmark cover software dispatch and recovery. Physical power interruption requires separate hardware validation.
