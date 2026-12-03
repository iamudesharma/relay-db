# Authenticated HTTP results

Execution completion was False. The result contracts evaluated to False. Cold broad scans can reach their explicit deadline. Their failed requests appear in the error column.

| State and mode | Filter | Attempts | Completed | Errors | p95 ms | Recall@10 | Incomplete |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: |

| Server | Operation | Outcome | Wall seconds | Retained index bytes |
| --- | --- | --- | ---: | ---: |

Each successful query includes request serialization, loopback HTTP, authentication, retrieval and response decoding. Recall uses the first ten exact IDs from the frozen matrix. [Configuration](configuration.json) · [Full request trace](requests.jsonl) · [Structured report](summary.json)
