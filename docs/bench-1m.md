Machine: 4 vCPU Intel(R) Xeon(R) Processor @ 2.30GHz, 16 GB RAM, Linux 6.18.44-fc-v1607. Entries: 1,000,000 (16 B keys, 100 B values, no compression).

| workload | engine | ops/s | p50 µs | p99 µs | p99.9 µs | write amp (incl. WAL) | write amp (excl. WAL) |
|---|---|---:|---:|---:|---:|---:|---:|
| fillseq | LSMDB | 518,538 | 0.85 | 4.62 | 15.85 | 3.18 | 1.99 |
| fillseq | RocksDB 8.9.1 | 652,712 | 1.00 | 2.87 | 19.95 | 2.19 | 1.06 |
| fillrandom | LSMDB | 364,346 | 1.35 | 6.31 | 30.11 | 5.61 | 4.41 |
| fillrandom | RocksDB 8.9.1 | 389,798 | 1.82 | 5.22 | 33.31 | 5.27 | 4.14 |
| overwrite | LSMDB | 373,948 | 1.28 | 4.78 | 26.31 | 7.79 | 6.59 |
| overwrite | RocksDB 8.9.1 | 422,755 | 1.68 | 3.92 | 21.61 | 6.49 | 5.36 |
| readrandom | LSMDB | 467,667 | 2.57 | 4.09 | 38.40 | – | – |
| readrandom | RocksDB 8.9.1 | 335,901 | 2.39 | 5.17 | 49.32 | – | – |
| readseq | LSMDB | 5,708,896 | 0.07 | 2.28 | 3.50 | – | – |
| readseq | RocksDB 8.9.1 | 3,755,621 | 0.51 | 1.79 | 3.73 | – | – |
| fillsync | LSMDB | 10,348 | 92.35 | 147.72 | 538.67 | 2.21 | 1.01 |
| fillsync | RocksDB 8.9.1 | 11,680 | 83.34 | 163.73 | 480.00 | 1.80 | 0.67 |
| fillsync (8 threads) | LSMDB | 24,349 | 326.81 | 552.43 | 694.24 | 2.08 | 1.01 |
| fillsync (8 threads) | RocksDB 8.9.1 | 36,891 | 210.85 | 377.26 | 1750.00 | 1.19 | 0.13 |
