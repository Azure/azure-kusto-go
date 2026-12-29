# Gzip provider benchmark

This benchmark compares the two gzip implementations that ingestion clients can use for SDK-compressed uploads:

- `GzipStandardLibrary` (default): Go's standard-library `compress/gzip`
- `GzipKlauspost`: `github.com/klauspost/compress/gzip`, selected with `WithGzipProvider(GzipKlauspost)`

The local benchmark measures compression through the SDK's `Streamer`. It excludes upload time and Kusto-side processing.

The benchmark code is in [`gzip_bench_test.go`](gzip_bench_test.go).

## Running the local benchmark

This benchmark is opt-in. Regular `go test` runs do not execute it. From the repository root:

```sh
go test ./azkustoingest/internal/gzip -run '^$' -bench Compress -benchmem -count 6 > gzip-bench.txt
go run golang.org/x/perf/cmd/benchstat@latest -col /provider gzip-bench.txt
```

A full run takes about 3 to 4 minutes. To run a subset, narrow the `-bench` pattern, for example `-bench 'Compress/payload=csv'`.

For reliable numbers, run on an otherwise idle machine and keep `-count` at 6 or higher so `benchstat` can report significance.

## Workloads

Each payload is generated with a fixed seed, so every run compresses the same bytes.

| Payload | Description |
|---|---|
| `csv` | Log rows: RFC 3339 timestamp, level, host, request ID, numeric fields and a quoted message |
| `json` | JSON lines with the same kind of fields plus a nested `props` object |
| `random` | Random bytes; a worst case that gzip cannot compress |

Sizes: 1 MB, 16 MB and 100 MB.

Reported metrics:

| Metric | Meaning |
|---|---|
| `sec/op` | Time to compress the whole payload |
| `B/s` | Throughput of uncompressed input |
| `ratio` | Compressed size divided by original size (lower is better) |
| `B/op`, `allocs/op` | Memory allocated per compression |

## Results

Environment: AMD EPYC 7763 (16 threads available), Windows, amd64, Go 1.27.5, `github.com/klauspost/compress` v1.21.0. 6 runs per case, compared with `benchstat`.

### Summary

| Payload | Size | Standard library | klauspost | Speed change | Output size change |
|---|---|---|---|---|---|
| CSV | 1 MB | 87.2 MiB/s | 114.2 MiB/s | +30.9% | +0.5% |
| CSV | 16 MB | 88.6 MiB/s | 114.0 MiB/s | +28.6% | +0.5% |
| CSV | 100 MB | 89.3 MiB/s | 114.7 MiB/s | +28.4% | +0.5% |
| JSON | 1 MB | 107.0 MiB/s | 96.6 MiB/s | no significant difference | +2.7% |
| JSON | 16 MB | 72.1 MiB/s | 118.7 MiB/s | +64.7% | +2.9% |
| JSON | 100 MB | 121.8 MiB/s | 169.7 MiB/s | +39.3% | +2.9% |
| Random | 1 MB | 1.64 GiB/s | 1.98 GiB/s | +21.2% | none |
| Random | 16 MB | 1.74 GiB/s | 2.07 GiB/s | +18.9% | none |
| Random | 100 MB | 1.79 GiB/s | 2.16 GiB/s | +21.0% | none |
| **Geometric mean** | | **247.9 MiB/s** | **311.5 MiB/s** | **+25.7%** | **+1.1%** |

All speed differences are statistically significant (p = 0.002) except JSON at 1 MB.

Takeaways:

- klauspost increased throughput by about 29% on CSV and 19-21% on random input. Larger JSON inputs saw higher gains, but the 1 MB JSON result was inconclusive.
- Its output was slightly larger: 0.5% for CSV and about 3% for JSON. A 100 MB CSV file compresses to about 17.3 MB instead of 17.2 MB.
- Memory use and allocation counts were about the same.
- The JSON results varied by 20 to 70% between runs on this shared machine. Rerun them on an idle machine before relying on the exact JSON figures.

### Local CSV compression by size

These follow-up runs used the same deterministic CSV generator and SDK `Streamer`, with six paired trials per size. The median times cover gzip compression only, with no upload or Kusto ingestion. These results are not included in the geometric mean above.

| Input size | Standard gzip | Klauspost gzip | Time saved | Throughput gain | Output size change |
|---|---:|---:|---:|---:|---:|
| 100 MiB | 1.123 s | 0.882 s | 0.241 s | +27.3% | +0.52% |
| 1,000 MiB | 11.192 s | 8.840 s | 2.352 s | +26.6% | +0.53% |
| 2,048 MiB | 23.108 s | 17.743 s | 5.365 s | +30.2% | +0.53% |

Larger inputs saved more time in absolute terms, while the throughput gain stayed between 26.6% and 30.2%.

## Live cluster: SDK upload and enqueue

Each provider uploaded the same CSV file using queued ingestion with `FlushImmediately` and status reporting enabled. The timer covered SDK compression, blob upload, and enqueue, ending when `FromFile` returned. Both providers ingested the expected row count at each size; row verification was outside the timed interval.

| Input size | Standard gzip | Klauspost gzip | Upload-and-enqueue time reduction |
|---|---:|---:|---:|
| 1,000 MiB | 79.909 s | 52.108 s | 34.8% |
| 2,048 MiB | 147.300 s | 103.310 s | 29.9% |

These are single paired runs at each size, not medians or estimates of time until rows are queryable.
