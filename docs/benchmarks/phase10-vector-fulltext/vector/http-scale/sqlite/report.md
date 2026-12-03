# Authenticated HTTP results

Execution completion was True. The result contracts evaluated to True. Cold broad scans can reach their explicit deadline. Their failed requests appear in the error column.

| State and mode | Filter | Attempts | Completed | Errors | p95 ms | Recall@10 | Incomplete |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: |
| cold | all | 32 | 32 | 0 | 730.29 | 1.0000 | 0 |
| cold | bucket7 | 32 | 32 | 0 | 14.06 | 1.0000 | 0 |
| exact | all | 32 | 32 | 0 | 10.10 | 1.0000 | 0 |
| exact | bucket7 | 32 | 32 | 0 | 8.48 | 1.0000 | 0 |
| ann32 | all | 32 | 32 | 0 | 5.26 | 0.9625 | 32 |
| ann32 | bucket7 | 32 | 32 | 0 | 8.41 | 0.2844 | 32 |
| ann96 | all | 32 | 32 | 0 | 5.17 | 0.9812 | 32 |
| ann96 | bucket7 | 32 | 32 | 0 | 7.53 | 0.4719 | 32 |

| Server | Operation | Outcome | Wall seconds | Retained index bytes |
| --- | --- | --- | ---: | ---: |
| prior_transport | rebuild | DEADLINE_EXCEEDED | 3.022 | — |
| cold | status | completed | 0.001 | 0 |
| current_transport | rebuild | completed | 5.322 | 51805164 |
| current_transport | verify | completed | 0.565 | 51805164 |

Each successful query includes request serialization, loopback HTTP, authentication, retrieval and response decoding. Recall uses the first ten exact IDs from the frozen matrix. [Configuration](configuration.json) · [Full request trace](requests.jsonl) · [Structured report](summary.json)
