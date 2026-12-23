# Five-cluster scale test

Start with 500 topics and check that the host can keep up before you add
more. Choose the reader based on what you want to measure. Prometheus
stores the samples. The streaming reader lets you measure how long a
scrape takes without retaining every partition series.

The exporter timed out during shutdown in the original 2,500-topic test.
The [retest](superscale-results.md#shutdown-retest) passed after the
shutdown changes. Check the final scrape and the exporter exit code in
your own run before advancing to a larger stage.

## Select a test

| Test | What it measures |
| --- | --- |
| Generated snapshots | Metric preparation and HTTP serving for 105,750 partitions without Kafka |
| Kafka with Prometheus | Five brokers, active consumers, exporter polls and Prometheus ingestion |
| Kafka with a streaming reader | The same broker workload with a reader that discards partition samples after each scrape |

### Generated snapshots only

Run the following command from the repository root in a POSIX shell with Go.
The test uses an in-process HTTP server. Allow sufficient memory for the full
response and the test client. The historical run used almost 1.8 GiB at peak.

```sh
KAFLAG_SCALE_SYNTHETIC=true go test ./internal/collector -run '^TestSuperscalePipeline$' -v -count=1 -timeout 5m
```

The [test](../internal/collector/scale_test.go) runs three rounds. It checks
the total sample count and the count and value of partition lag samples.
It logs the time to prepare each round and read the full HTTP response.

### Kafka with active consumers

Use Windows PowerShell with Git and Docker Desktop in Linux container mode.
The [runner](../scripts/run-scale.ps1) uses Windows memory and disk counters.
Free local ports 8000 and 8001. Also free port 9090 for Prometheus.

**Use a disposable Compose project.** The runner uses the name
`kaflag-scale`. Its cleanup step removes containers and volumes for this
project, including orphan containers. Check for previous runs before you start.
The Go build cache volumes remain available for later runs.

Run one of these commands from the repository root.

```powershell
# Start with the smallest Kafka stage and Prometheus.
.\scripts\run-scale.ps1 -Stages 500 -SkipSynthetic

# Use the streaming reader for two stages.
.\scripts\run-scale.ps1 -Stages 500,1000 -NoPrometheus -SkipSynthetic

# Run the generated test and all four Kafka stages.
.\scripts\run-scale.ps1
```

The runner builds the binaries in a Go container. By default it runs the
generated test with a 2 GiB container limit before it starts Kafka.
Use `-SkipSynthetic` to omit that step. Use `-SkipBuild` only if the existing
Linux binaries match the source under test.

Select stages in increasing order. The runner keeps broker data between
stages and adds topics. It restarts the exporter, workload and monitoring
service for each stage. The default observation time is 120 seconds per stage.
Use `-ObserveSeconds` to change it. The workload and streaming reader each
stop after 20 minutes. Allow time for startup and verification within that
limit. Use a separate setup for a long soak.

| Topics across five clusters | Partitions | Clients per group | Total clients |
| --- | --- | --- | --- |
| 500 | 10,750 | 1 | 200 |
| 1,000 | 21,540 | 2 | 400 |
| 2,500 | 52,965 | 5 | 1,000 |
| 5,000 | 105,750 | 10 | 2,000 |

Use `-MembersPerGroup` to set a fixed number of clients per group for all
selected stages. The profile accepts multiples of 500 topics from 500 to
5,000.

### Reproduce a slow scrape during shutdown

The [shutdown test](../internal/server/shutdown_test.go) opens a real
Prometheus scrape on loopback. A synthetic label adds 54 MiB to the
response. The reader pauses for 11 seconds while the server shuts down,
then reads to the end. This isolates HTTP backpressure from Kafka polling.

```sh
KAFLAG_SCALE_SYNTHETIC=true go test ./internal/server -run '^TestShutdownLargeScrape$' -v -count=1 -timeout 90s
```

## Workload

The [profile](../tests/scale/profile.json) defines five clusters with equal
topic counts. Each cluster has 40 consumer groups. Each topic belongs to one
group. The producer targets 2,000 writes/s across all clusters with 128-byte
values. It sends 80% of writes to 20% of the topics. The workload counts
acknowledged writes and successfully committed reads.

| Partitions per topic | Topics in the full profile | Topics per cluster | Mean partitions per topic |
| --- | --- | --- | --- |
| 3–11 | 4,000 | 800 | 7 |
| 12–49 | 500 | 100 | 30.5 |
| 50–200 | 500 | 100 | 125 |
| Total | 5,000 | 1,000 | 21.15 |

The [layout code](../internal/scaletest/profile.go) assigns partition counts
within each band. For a band of `n` topics, the index `i` starts at zero.
The bounds `lo` and `hi` are inclusive.

```text
partitions(i) = lo + floor((2*i+1)*(hi-lo+1)/(2*n))
```

Each full cluster has 21,150 partitions. The largest band accounts for 62,500
partitions across five clusters. Each smaller stage keeps the same topic
names and partition counts for the selected topics.

The [Compose file](../deploy/scale/compose.yaml) starts one Kafka 4.1.2
broker and controller per cluster. The replication factor is one.
Each broker has a 384 MiB maximum heap, 4 KiB maximum indexes and 16 MiB log
segments. These settings limit test resource use. This setup cannot test
replication or broker failover.

The [exporter](../deploy/scale/kaflag.yaml) polls every five seconds.
[Prometheus](../deploy/scale/prometheus.yaml) scrapes every five seconds
with a four-second timeout. With `-NoPrometheus`, the streaming reader
requests uncompressed metrics every five seconds with a 30-second timeout.
It records HTTP duration, bytes, sample count and operational metrics.
Use Prometheus to test ingestion and query performance.

## Check the results

The [verifier](../cmd/kaflag-scale/main.go) pauses traffic and flushes pending
writes. It compares workload positions with a new Kafka snapshot for each
cluster. It checks the number of topics, groups, members and partition offsets.
The snapshot uses the same Kafka client code as the exporter.

The verifier then reads the exporter HTTP response. It checks one lag value
per cluster, topic and partition against the workload positions. Each value
must equal `max(0, produced_next_offset - committed_next_offset)`.
The verifier checks cluster health and rejects collection errors. This test
uses disjoint subscriptions. It does not check the group label or time-lag
accuracy.

The runner saves logs, workload status and Docker statistics in a timestamped
directory under `test-results`. Each stage stops the reader before it stops
the exporter. The runner checks container exit codes before reporting a
pass, including after the final stage. Review the completion messages in
`run.log`. Check `metrics.jsonl` for Prometheus data or the per-stage
`stage-*-streamed.jsonl` files for streaming data. Check actual write and
read rates before you report throughput. A stage can pass below the target rate.

The runner checks resources periodically. It stops if Linux available memory
falls below 768 MiB, swap use exceeds 512 MiB, Windows free memory falls below
512 MiB or free space on the Windows system's C drive falls below 20 GiB.
It also checks for container failures and out-of-memory events. Report only
the stages that completed verification.

## Estimate sample counts

With time lag enabled, each partition has two offset bounds. Each group and
partition pair adds three samples for commit, lag and estimated time lag.
Each group adds four summary samples. Each group and topic pair adds one sum.
The full generated test contains 534,580 samples, including six per cluster
for polling and health. The running exporter also exposes Go and process metrics.

Overlapping subscriptions add more group and partition pairs. Member label
changes during rebalances add series to Prometheus history. Measure memory
with the subscription pattern and retention period you plan to use.
