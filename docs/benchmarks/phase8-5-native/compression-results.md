Verified 44 cases, 22 pairs and all source and binary fingerprints.
Each case contains 32 timed writes and point reads. Paired columns show raw / compact. Values are medians across repeats. The latency columns use each case's nearest-rank p95.

Foreground file amplification includes physical WAL appends and observed data-file writes per input value byte. Recovery traffic is separate.

| Corpus | Decoded KiB | Stored payload KiB | WAL payload reduction % | Compact / raw frames in compact arm | Foreground file amplification | Foreground peak native MiB | Recovery data writes MiB | Recovery peak native MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| repetitive-json | 1164.5 | 1164.5 / 37.0 | 96.8 | 32.0 / 0.0 | 2.63 / 0.09 | 5.70 / 6.11 | 1.14 / 1.14 | 5.53 / 5.53 |
| structured-json | 970.7 | 970.7 / 127.4 | 86.9 | 32.0 / 0.0 | 3.48 / 0.46 | 5.70 / 6.11 | 0.95 / 0.95 | 5.53 / 5.53 |
| voice-transcript | 1164.5 | 1164.5 / 91.5 | 92.1 | 32.0 / 0.0 | 3.54 / 0.28 | 5.69 / 6.09 | 1.14 / 1.14 | 5.53 / 5.53 |
| product-description | 441.7 | 441.7 / 60.1 | 86.4 | 32.0 / 0.0 | 2.61 / 0.36 | 5.60 / 5.99 | 0.44 / 0.44 | 5.53 / 5.53 |
| graph-records | 300.4 | 300.4 / 31.6 | 89.5 | 32.0 / 0.0 | 5.62 / 0.60 | 5.58 / 5.96 | 0.30 / 0.30 | 5.53 / 5.53 |
| embedding-384 | 1164.5 | 1164.5 / 385.6 | 66.9 | 32.0 / 0.0 | 3.03 / 1.01 | 5.68 / 6.09 | 1.14 / 1.14 | 5.53 / 5.53 |
| embedding-768 | 1164.5 | 1164.5 / 740.4 | 36.4 | 32.0 / 0.0 | 1.52 / 0.97 | 5.70 / 6.10 | 1.14 / 1.14 | 5.53 / 5.53 |
| embedding-1536 | 2198.2 | 2198.2 / 1468.3 | 33.2 | 32.0 / 0.0 | 1.43 / 0.96 | 5.85 / 6.28 | 2.14 / 2.14 | 5.54 / 5.54 |
| embedding-3072 | 4265.7 | 4265.7 / 2882.6 | 32.4 | 32.0 / 0.0 | 1.85 / 1.40 | 6.16 / 6.65 | 4.14 / 4.14 | 5.55 / 5.55 |
| random-binary | 3232.0 | 3232.0 / 3232.0 | 0.0 | 0.0 / 32.0 | 1.12 / 1.12 | 6.02 / 6.48 | 3.14 / 3.14 | 5.55 / 5.55 |
| precompressed-zlib | 3232.0 | 3232.0 / 3232.0 | 0.0 | 0.0 / 32.0 | 1.09 / 1.09 | 6.07 / 6.53 | 3.14 / 3.14 | 5.55 / 5.55 |

| Corpus | Write p95 ms | Read p95 µs | Producer preparation µs/commit | Foreground CPU µs/commit | Frame scan wall ms | Frame scan CPU ms | Reopen wall ms | Reopen CPU ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| repetitive-json | 5.55 / 5.07 | 5.60 / 4.81 | 20.38 / 36.55 | 373.78 / 230.83 | 0.79 / 0.90 | 0.79 / 0.90 | 19.82 / 17.92 | 5.45 / 4.91 |
| structured-json | 6.01 / 5.21 | 4.21 / 6.38 | 11.26 / 82.58 | 260.33 / 316.58 | 0.80 / 1.69 | 0.80 / 1.68 | 20.14 / 19.68 | 5.66 / 5.39 |
| voice-transcript | 7.23 / 5.81 | 8.92 / 9.33 | 23.85 / 130.62 | 404.23 / 513.61 | 1.61 / 2.32 | 1.37 / 2.32 | 20.49 / 21.27 | 6.60 / 6.95 |
| product-description | 7.94 / 5.35 | 7.54 / 15.38 | 14.08 / 83.62 | 481.36 / 367.58 | 1.69 / 1.85 | 1.09 / 1.74 | 19.81 / 19.07 | 3.80 / 4.45 |
| graph-records | 5.35 / 5.57 | 7.00 / 6.23 | 5.09 / 67.78 | 296.72 / 349.72 | 0.65 / 0.65 | 0.61 / 0.65 | 18.73 / 16.84 | 3.57 / 2.41 |
| embedding-384 | 5.74 / 7.41 | 6.67 / 7.69 | 28.49 / 303.30 | 447.75 / 823.38 | 1.45 / 2.97 | 1.45 / 2.97 | 20.08 / 21.66 | 6.97 / 7.63 |
| embedding-768 | 6.14 / 6.66 | 8.06 / 7.73 | 28.87 / 387.06 | 485.08 / 818.69 | 2.38 / 4.97 | 1.94 / 4.93 | 21.22 / 22.76 | 7.43 / 9.47 |
| embedding-1536 | 5.78 / 6.17 | 8.00 / 7.73 | 30.28 / 356.02 | 386.19 / 705.16 | 2.03 / 6.53 | 2.04 / 6.51 | 25.00 / 28.83 | 11.31 / 13.33 |
| embedding-3072 | 5.82 / 6.18 | 7.67 / 6.38 | 61.03 / 558.34 | 527.53 / 961.67 | 3.01 / 15.16 | 2.85 / 15.13 | 34.97 / 43.03 | 19.34 / 27.72 |
| random-binary | 5.28 / 6.41 | 6.06 / 7.35 | 31.20 / 633.46 | 327.94 / 1033.47 | 2.32 / 2.99 | 2.32 / 2.96 | 28.67 / 25.64 | 13.00 / 10.82 |
| precompressed-zlib | 5.52 / 5.99 | 6.58 / 6.00 | 29.58 / 409.40 | 377.45 / 741.38 | 3.00 / 1.74 | 2.97 / 1.74 | 27.32 / 30.46 | 12.68 / 13.09 |
