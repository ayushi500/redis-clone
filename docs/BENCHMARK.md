# Redis Clone Benchmark

## Environment

- CPU: Intel Core i5-13420H (6 cores / 12 logical CPUs)
- Java: OpenJDK 17.0.21.1
- OS: Ubuntu on WSL2, x86_64
- Persistence: AOF disabled

## Workload

- 10 concurrent TCP clients
- 512,000 SET and 512,000 GET requests per configuration
- 16-byte values
- Pipeline sizes: 1, 8, 16, 32, 64, 128
- Three measured runs per configuration (four for pipeline 8)
- Warm-up results discarded
- Deterministic keys; GET verifies values written by SET
- SET and GET responses validated by the benchmark client

The benchmark uses FLUSHALL. Run it only against a disposable test server, never production data.

## Results

Median of three measured runs (four for pipeline 8):

| Pipeline | SET req/s | GET req/s | SET p99 batch ms | GET p99 batch ms |
|---:|---:|---:|---:|---:|
| 1 | 144153 | 124599 | 0.24 | 0.25 |
| 8 | 353770 | 334846 | 0.73 | 0.77 |
| 16 | 400975 | 389896 | 1.21 | 1.30 |
| 32 | 471343 | 453147 | 1.79 | 2.08 |
| 64 | 455369 | 547228 | 4.03 | 2.61 |
| 128 | 589342 | 531085 | 4.59 | 5.17 |

## Observations

- Pipeline 128 had the highest median SET throughput.
- Pipeline 64 had the highest median GET throughput.
- Larger batches generally increased p99 batch latency.
- There is no single best pipeline size across all metrics.

## Latency Measurement

Latency is measured per pipeline-batch round trip, not per individual command. For example, pipeline 16 measures a batch of 16 commands.

## Limitations

- Results are from one laptop under WSL2 and vary with system load.
- Only SET/GET with 16-byte values was measured.
- AOF was disabled; persistence overhead was not measured.
- No Redis baseline was measured. Do not interpret these results as a Redis comparison.
- Three repetitions are a local snapshot, not a comprehensive performance study.

## Reproduction

Start a disposable server:

    java -cp out redisclone.Main --port 6380

Run the benchmark three times per pipeline size:

    java -cp out redisclone.Benchmark 6380 10 512000 16 16 --flushall

Arguments: port, clients, total requests, pipeline size, value bytes, and explicit FLUSHALL permission.

Change the pipeline argument to 1, 8, 16, 32, 64 or 128.
