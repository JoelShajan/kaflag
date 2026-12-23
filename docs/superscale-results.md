# Five-cluster scale results

On 16 October 2026, Kaflag passed the offset checks across **52,965 Kafka
partitions** in five clusters. The exporter then timed out during a planned
shutdown. We stopped the run before the 5,000-topic Kafka stage.

At the last observation the workload covered 2,500 topics and 200 groups
with 1,000 consumer clients. The exporter used about 987 MiB of resident
memory. The streaming reader took 2.13 seconds to read the last response.

We also measured 105,750 partitions using generated snapshots. That test
skips Kafka requests. Neither run establishes sustained capacity.

## Test conditions

The host had an AMD Ryzen 5 5600H with six cores and twelve threads. Windows
had 15.35 GiB of usable RAM. Docker Desktop had 7.43 GiB for Linux containers.
The brokers, workload, exporter and monitoring tools shared this host.

The measurements came from a development build with uncommitted changes.
The exact build cannot be reproduced from a release tag. Use the
[scale test plan](scale-test-plan.md) to run the workload on another build.

Each Kafka 4.1.2 cluster had one broker. Each topic had one consumer group.
The workload targeted 2,000 writes/s across all five clusters with 128-byte
values. It directed 80% of writes to 20% of the topics. The exporter polled
every five seconds.

## Kafka runs

Each completed stage had an observation period of at least two minutes.
The verifier paused traffic and compared the workload positions with broker
offsets and exported lag. It also checked the total group membership in
each cluster.

| Completed stage | Partitions | Consumer clients | Groups | Monitoring |
| --- | --- | --- | --- | --- |
| 500 topics | 10,750 | 200 | 200 | Prometheus |
| 1,000 topics | 21,540 | 400 | 200 | Streaming reader |
| 2,500 topics | 52,965 | 1,000 | 200 | Streaming reader |

### 500 topics

All 10,750 partition lag values matched the expected values. Acknowledged
writes and committed reads each reached about 2,000 records/s. The workload
and exporter reported zero errors.

| Final observation | Result |
| --- | --- |
| Exporter resident memory | 265.7 MiB |
| Exporter CPU, one-minute average | 0.118 CPU cores |
| Last poll duration across five clusters | 20.7–135.8 ms |
| Prometheus HTTP scrape | 333.6 ms |
| Samples scraped by Prometheus | 55,124 |
| Uncompressed response read by the verifier | 11,534,505 bytes |

### 1,000 topics

The first attempt with Prometheus started 400 consumers and briefly reached
the write target. The Windows memory check stopped the run before verification.

The next attempt used a streaming reader to reduce memory use. It read the
full response every five seconds and retained only operational measurements.
All 21,540 lag values matched. Writes and reads each reached about 2,000
records/s with zero reported errors.

| Final observation | Result |
| --- | --- |
| Exporter resident memory | 517.0 MiB |
| Last poll duration across five clusters | 146.5–367.3 ms |
| Streamed HTTP response time | 1,046.7 ms |
| Samples in the response | 109,574 |
| Uncompressed response size | 23,003,353 bytes |
| Separate HTTP verification, including parsing | 828.3 ms |

### 2,500 topics

All 52,965 partition lag values matched. The workload and exporter reported
zero errors. Kafka confirmed 1,000 consumer members. Assignment callbacks
undercounted clients after some rebalances. The table of completed stages
uses the broker counts.

| Measurement | Result |
| --- | --- |
| Final exporter resident memory | 987.4 MiB |
| Mean exporter CPU across streamed observations | 0.890 CPU cores |
| Final poll durations across five clusters | 153–778 ms |
| Final streamed HTTP response time | 2,132.4 ms |
| Samples in the response | 268,199 |
| Final uncompressed response size | 56,423,874 bytes, about 53.8 MiB |
| Separate HTTP verification, including parsing | 1,792.6 ms |
| Broker snapshot durations with traffic paused | 107–676 ms |

Mean CPU equals the change in process CPU seconds divided by elapsed time
between the first and last streamed observations. The final resource check
before verification showed about 1.5 GiB of free Windows RAM, 2.3 GiB of
available Linux memory and 10 MiB of swap in use.

**Shutdown failed after verification.** The exporter logged
`HTTP shutdown failed: context deadline exceeded` during a planned stop.
The runner stopped before it provisioned the next stage. The offset checks
had completed. This run did not demonstrate a clean shutdown under load.

## Shutdown retest

We repeated the 500-topic and 2,500-topic stages with the shutdown changes
in [PR #10](https://github.com/JoelShajan/kaflag/pull/10), before the
dependency updates. Each stage used a 60-second observation window and
the streaming reader. The runner stopped the reader before the exporter
and checked the exit codes at the end of each stage.

| Topics | Verified offsets | Last streamed response | Exporter exit code |
| --- | ---: | ---: | ---: |
| 500 | 10,750 | 11,531,524 bytes in 0.60 s | 0 |
| 2,500 | 52,965 | 56,463,138 bytes in 11.01 s | 0 |

The larger run included 1,000 clients across five single-broker clusters.
It logged one canceled Kafka poll after shutdown began. This prompted a
[collector test](../internal/collector/collector_test.go) to check that
canceling a worker preserves the last snapshot during shutdown.

To test shutdown with a response still in progress, we also paused a
[synthetic scrape](scale-test-plan.md#reproduce-a-slow-scrape-during-shutdown)
for 11 seconds. The previous shutdown deadline expired after 10 seconds.
With a 30-second write timeout and the new shutdown budget, the reader
received 56,631,391 bytes and shutdown completed in 11.53 seconds.
The original logs do not identify which connection held up the earlier run.

## Generated snapshots with 5,000 topics

[TestSuperscalePipeline](../internal/collector/scale_test.go) ran in a
container with a 2 GiB memory limit. Five collector workers used generated
snapshots with data for 200 groups and ten members per group. The test
started no Kafka brokers or consumer clients.

| Measurement | Result |
| --- | --- |
| Topics / partitions | 5,000 / 105,750 |
| Group and partition pairs | 105,750 |
| Emitted samples | 534,580 |
| Preparation time for all five clusters, three rounds | 571 / 626 / 536 ms |
| Full HTTP scrape time, three rounds | 2,955 / 3,341 / 2,816 ms |
| Uncompressed response size | 86,347,283 bytes, about 82.3 MiB |
| Heap after garbage collection with collector retained | 668,946,328 bytes, about 638 MiB |
| Peak process resident memory | 1,906,364,416 bytes, about 1.78 GiB |
| Total bytes allocated during the test | 2,348,485,136 bytes |

The test checked the sample counts and partition lag values. Preparation
included history updates, time-lag estimation and metric construction.
Each scrape included metric collection, serialization and a full read of the
uncompressed HTTP response. Peak memory included the server, client and
verification code in one process.

## Limits of the measurements

The HTTP times are individual observations. They cannot establish latency
percentiles. Only the 500-topic stage completed with Prometheus. The larger
Kafka stages did not measure ingestion or query costs. These tests also
leave long-term memory use, shared topic subscriptions, multi-broker
failover and OTLP capacity unmeasured.
