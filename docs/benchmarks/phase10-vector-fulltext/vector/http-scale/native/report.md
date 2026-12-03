# Authenticated HTTP results

Execution completion was True. The result contracts evaluated to True. Cold broad scans can reach their explicit deadline. Their failed requests appear in the error column.

| State and mode | Filter | Attempts | Completed | Errors | p95 ms | Recall@10 | Incomplete |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: |
| cold | all | 32 | 32 | 0 | 535.05 | 1.0000 | 0 |
| cold | bucket7 | 32 | 32 | 0 | 10.38 | 1.0000 | 0 |
| exact | all | 32 | 32 | 0 | 13.70 | 1.0000 | 0 |
| exact | bucket7 | 32 | 32 | 0 | 5.36 | 1.0000 | 0 |
| ann32 | all | 32 | 32 | 0 | 4.92 | 0.9625 | 32 |
| ann32 | bucket7 | 32 | 32 | 0 | 6.29 | 0.2844 | 32 |
| ann96 | all | 32 | 32 | 0 | 6.86 | 0.9812 | 32 |
| ann96 | bucket7 | 32 | 32 | 0 | 7.47 | 0.4719 | 32 |

| Server | Operation | Outcome | Wall seconds | Retained index bytes |
| --- | --- | --- | ---: | ---: |
| cold | status | completed | 0.001 | 0 |
| current_transport | rebuild | completed | 4.864 | 51805164 |
| current_transport | verify | completed | 0.402 | 51805164 |

Each successful query includes request serialization, loopback HTTP, authentication, retrieval and response decoding. Recall uses the first ten exact IDs from the frozen matrix. [Configuration](configuration.json) · [Full request trace](requests.jsonl) · [Structured report](summary.json)
