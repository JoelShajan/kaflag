# Performance measurements

## Preview 2 on 10,000 partitions

We ran the [Preview 2 image](https://github.com/JoelShajan/kaflag/releases/tag/v0.1.0-preview.2)
for two hours on a local Kafka 4.1.2 cluster. The numbers below describe
the **native Linux AMD64 exporter** on an x86-64 host. The ARM64 image also
passed the offset checks under emulation on the same host. We have no
native ARM64 benchmark results.

### Workload

Three brokers shared 500 topics with 20 partitions each. Ten consumer
groups each read 50 topics. Each data partition had one replica. To keep
storage small, the brokers used memory-backed storage capped at 768 MiB
each, with a two-minute retention setting. The clients and both exporters
shared the machine with the brokers. Each exporter container had a limit
of 1.5 CPU cores and 490 MiB of memory. We set the HTTP write timeout
to 40 seconds and the Kafka poll timeout to 20 seconds.

The producer sent 128-byte records. It targeted 20,000 writes/s and raised
the target to 80,000 writes/s for eight 30-second bursts. The consumers
could fall behind during a burst. The largest backlog we verified at a
checkpoint was 1,451,800 offsets. The final checkpoint showed zero lag.

| Workload measurement | Result |
| --- | ---: |
| Acknowledged writes | 148,336,000 |
| Committed reads | 148,336,000 |
| Average writes/s, including pauses | 20,592 |
| Median writes/s in steady sampling windows | 19,999 |
| Median writes/s in burst sampling windows | 79,994 |

These rates describe traffic through Kafka. Kaflag reads offsets and group
metadata. Its work depends on the number of partitions and groups it
monitors. The test did not establish a maximum rate.

### Exporter measurements on native AMD64

Kaflag polled every five seconds. The HTTP client aimed to scrape every
ten seconds. The 657 samples below exclude provisioning and warm-up.
Every sample contained all 10,000 partition lag values. The exporter
recorded four failed polls during startup and none during measurement.

| Measurement | Median | 95th percentile | Peak |
| --- | ---: | ---: | ---: |
| Latest Kafka poll observed at scrape time | 97 ms | 308 ms | 933 ms |
| Full local HTTP scrape | 455 ms | 1,143 ms | 2,549 ms |
| Resident memory | 182 MiB | 191 MiB | 209 MiB |
| CPU use in cores | 0.13 | 0.29 | 0.64 |

The poll measures the time to get a Kafka snapshot. The scrape measures
the time to serve and read the HTTP response from cached results.
Of 657 scrapes, 51 took longer than one second, including nine that took
longer than two seconds. See the [scrape distribution](https://joelshajan.github.io/kaflag/benchmark.html).

Linux process sampling began about 84 seconds into the run. Median
resident memory was 182 MiB in the first five minutes of those samples
and 180 MiB in the last five. Longer runs and different group layouts
could give different results.

### How we checked accuracy

At 34 checkpoints the driver paused traffic and flushed outstanding
writes. It read the partition ends and group commits directly from Kafka,
then compared them with the exported offsets and lag. It also checked
topic and group totals and the largest lag in each group. A second read
from Kafka confirmed the offsets stayed fixed during each comparison.

All 34 checkpoints matched after polling caught up. At 33 checkpoints
the test needed another scrape before both exporters agreed with Kafka.
The pauses took about 495 seconds in total. This checks offset calculations
at fixed positions. It leaves open how far a cached reading can trail a
moving workload and how accurate the delay estimate in seconds is.

### Workload latency

For each sampling window the driver recorded latency percentiles. The
median of the window p95s was 17 ms for a producer acknowledgement and
8 ms for a commit. For delivery from producer to consumer it was 389 ms.
In 43 windows, delivery p95 reached the recorder’s 60-second ceiling.
The actual delay in those windows could have been longer. These figures
describe the workload, independently of the HTTP scrape times above.

## Earlier development measurements

The six-partition demo and idle-group benchmark below used a development
build. For a larger workload, see the [five-cluster results](superscale-results.md)
and the follow-up shutdown test.

We took the earlier measurements on 16 October 2026 with Go 1.26.5 and Kafka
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
