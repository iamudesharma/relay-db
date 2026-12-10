# Grounded extraction eligibility screen

The opt-in Voice Duplex screen keeps explicit example scripts,
reproductions and event-scoped temporary instructions out of the adaptive
proposal worklist. It preserves exact quotation and source version checks
and the existing human review and evidence-fenced publication path. RelayDB
does not perform inference.

The pinned LFM2.5-350M Q5_K_M server ran four development conversations and
20 separately authored holdouts. Both arms used the same model and
unchanged labeled-source denominator. Arm order alternated per conversation.

| Holdout measure | Adaptive | Adaptive with screen |
| --- | ---: | ---: |
| Eligible source revisions recovered | 31 / 41 | 36 / 41 |
| Proposal precision | 77.5% | 100% |
| Unsupported proposals | 9 | 0 |
| Cases with all labeled conflicts recovered | 4 / 4 | 3 / 4 |
| Cases with correct duplicate handling | 1 / 2 | 1 / 2 |
| Follow-up responses returning valid structure | 18 | 15 |
| Model calls | 37 | 34 |
| Total prompt tokens | 5,584 | 4,647 |
| Case p95 | 298.49 ms | 235.00 ms |
| Peak sampled model RSS | 386.77 MiB | 386.55 MiB |

There were zero invalid quotations or mismatched source revisions. The
evaluation stopped at unverified proposals. The screen cleared the 80% eligible-recall and 93%
precision investigation targets on these holdouts. It missed five eligible
revisions and one labeled conflict pair, so it remains opt-in. A deployment
evaluation needs more natural conversation and context-dependent examples.
The Iteration 10 52-case archive is a separate earlier evaluation.

[Development captures](development/) · [Holdout captures](holdout/) ·
[Process statuses](status.txt)
