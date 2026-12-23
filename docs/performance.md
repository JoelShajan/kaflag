# Performance measurements

If you’re sizing a deployment, start with the workload closest to yours.
The six-partition demo used about 26 MiB of exporter memory. In a separate
run, fetching 1,200 commits for 100 idle groups took 6.85–10.29 ms per
fetch. For a much larger workload, see the [five-cluster results](superscale-results.md),
including the shutdown timeout.

We took these measurements on 16 October 2026 with Go 1.26.5 and Kafka
4.1.2. The Linux containers shared a Windows host running Docker Desktop
on an AMD Ryzen 5 5600H. The development build included uncommitted
changes. Repeat the test with your release and hardware before choosing
resource limits.

## Demo with one active group

One group consumed one topic with six partitions. The exporter polled every
five seconds and Prometheus scraped every five seconds. The workload targeted
2,000 writes/s and alternated between read quotas of 1,000/s and 4,000/s every
30 seconds. The exporter had run for roughly ten minutes when these observations
were taken, before the idle-group benchmark started.

| Measurement | Observation |
| --- | --- |
| Exporter resident memory | 27,013,120 bytes, about 25.8 MiB |
| Exporter CPU, five-minute average | 0.001288 CPU cores, about 0.13% of one core |
| Latest Kafka snapshot fetch | 5.19 ms |
| Largest sampled fetch in the preceding 15-minute query window | 12.76 ms |
| Latest full Prometheus HTTP scrape | 2.88 ms |
| Samples per exporter scrape | 85 |
| Exporter collection errors since startup | 0 |
| Workload error counter total | 0 |
| Observed writes, five-minute rate | 1,961 records/s |
| Observed committed reads, five-minute rate | 1,916 records/s |

CPU and memory cover the exporter process alone. Fetch time covers Kafka
requests and snapshot construction. The HTTP scrape reads prepared metrics
and includes serialization. The record rates describe the workload. Kaflag
queries metadata and offsets without consuming record payloads.

To run the [local demo](../README.md#workload-dashboard), start the services
from the repository root. Allow at least five minutes of traffic before
comparing five-minute rates.

```sh
docker compose --profile demo up -d --build
go run ./cmd/kaflag-verify -duration 90s
```

Stop the demo with `docker compose --profile demo down` when finished.

## Kafka snapshot benchmark with idle groups

[BenchmarkKafkaSnapshot](../tests/integration/benchmark_test.go) creates one
topic with 12 partitions, writes 100 records per partition and commits offset
50 for each group on every partition. The two cases have 120 and 1,200
group-partition entries. Both use the same number of physical partitions.

Each cell under Run 1–3 is the mean over ten fetches. Fixture setup is outside
the timer. Each fetch checks the count of returned group-partition entries.
The timer excludes time-lag estimation, metric preparation and HTTP serving.

| Groups | Run 1 | Run 2 | Run 3 | Bytes per fetch | Allocations per fetch |
| --- | --- | --- | --- | --- | --- |
| 10 | 4.958 ms | 5.970 ms | 7.868 ms | 248,750–250,183 | 1,563–1,569 |
| 100 | 9.527 ms | 10.291 ms | 6.848 ms | 1,444,582–1,450,416 | 6,028–6,034 |

Use a disposable local broker. From the repository root, run
`make integration-bench` on a host with Go, Make and Docker Compose.
You can also run these shell commands.

```sh
docker compose up -d --wait kafka
KAFLAG_TEST_BROKERS=localhost:19092 go test -tags integration ./tests/integration \
  -run '^$' -bench '^BenchmarkKafkaSnapshot$' -benchmem -benchtime 10x -count 3 -timeout 10m
docker compose down
```

The [operations guide](operations.md#local-validation) includes PowerShell
commands. For a Go process inside the Compose network, use `kafka:9092`
as the broker address.

## Capacity planning

The [five-cluster measurements](superscale-results.md) cover larger active
groups, full HTTP responses and a separate generated workload. The largest
completed Kafka stage had 52,965 partitions and 1,000 consumer clients.
See the [scale test plan](scale-test-plan.md) for the workload and checks.

Three short runs cannot characterize tail latency. For a deployment estimate,
record poll and HTTP scrape p50, p95 and p99, broker request volume, exporter
CPU and resident memory, error counts and actual consumer activity. Include
remote authenticated brokers, overlapping subscriptions, rebalances and
restarts when they match the target environment. Use a separate 24–72 hour
soak to check memory stability.
