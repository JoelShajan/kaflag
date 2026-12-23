# <img src="docs/kaflag.svg" width="34" height="34" alt=""> Kaflag

[![CI](https://github.com/JoelShajan/kaflag/actions/workflows/ci.yaml/badge.svg?branch=main)](https://github.com/JoelShajan/kaflag/actions/workflows/ci.yaml)
[![License MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Kaflag is a Kafka consumer lag exporter for Prometheus and OpenTelemetry.
It shows how far a consumer group has fallen behind and which partitions
account for the backlog. If you need a time estimate, Kaflag uses the
partition’s recent write history to estimate the delay in seconds.

Kaflag reads offsets and group metadata. It leaves your messages on the
broker and never joins the groups you monitor. Each cluster has its own
polling loop. Prometheus reads the latest results from `/metrics`, so
adding another scrape target won’t cause extra Kafka requests.

**[Download Preview 2](https://github.com/JoelShajan/kaflag/releases/tag/v0.1.0-preview.2)**
or [watch a recorded run](https://joelshajan.github.io/kaflag/).
The [validation record](docs/validation.md) covers the broker versions
we tested and the failure cases we still need to check.

## What changed in Preview 2

If you disabled KIP-848 to monitor an older cluster, you can now remove
that override. Kaflag uses the classic API when Kafka omits a group’s type.
It can also monitor classic and newer consumer groups in the same poll.
The [preview notes](docs/preview.md) cover the Docker images and fixes
for shutdown during a scrape.

In a [two-hour benchmark](https://joelshajan.github.io/kaflag/benchmark.html)
on native AMD64, all 657 scrapes included lag for all 10,000 partitions.
We paused traffic at 34 checkpoints to compare the readings with Kafka.
The offsets matched at each checkpoint after the exporter caught up.

## Workload dashboard

You can try Kaflag without access to a Kafka cluster. The demo starts a
local broker and generates traffic. Run these commands with Docker Compose
and Linux containers. If you already have a checkout, run the last command
from the repository root.

```sh
git clone https://github.com/JoelShajan/kaflag.git
cd kaflag
docker compose --profile demo up -d --build --wait
```

Open [Grafana](http://localhost:3000/d/kaflag-overview) and watch for a minute.
The producer aims for 2,000 writes per second. For half a minute the consumer
can read only 1,000 records per second, so the backlog grows. Its limit then
rises to 4,000 and you can see it catch up. The cycle repeats.

To see the number behind the graph, run this query in
[Prometheus](http://localhost:9090).

```promql
kafka_consumergroup_group_topic_sum_lag{cluster_name="local",group="kaflag-demo-consumer",topic="kaflag-demo"}
```

The query adds up lag across the six partitions of the demo topic.
If the graph is empty, check [readiness](http://localhost:8000/readyz)
and give the consumer time to commit its first offsets.

Run `docker compose --profile demo down` to stop the demo. This removes
the local broker container. Keep real data out of it.

## Monitor your own cluster

The [setup guide](docs/setup.md) covers binaries for Linux, macOS and
Windows. The prebuilt container runs on Linux amd64 and arm64. For a plaintext
broker reachable from Docker, replace the example address and run this
command in a POSIX shell.

```sh
docker run --rm -p 127.0.0.1:8000:8000 \
  -e KAFKA_BROKERS=kafka.example.org:9092 \
  ghcr.io/joelshajan/kaflag:v0.1.0-preview.2
```

For a secured cluster, [mount a configuration file](docs/setup.md#run-a-container)
with the appropriate [authentication settings](docs/configuration.md).
Check that [the metrics endpoint](http://localhost:8000/metrics) shows
`kaflag_cluster_up` at 1 and that a group you know appears in the results.

[Configure Prometheus](https://joelshajan.github.io/kaflag/prometheus.html)
to scrape those results. If you already run an OpenTelemetry Collector,
you can [send it metrics over OTLP](https://joelshajan.github.io/kaflag/opentelemetry.html)
and keep Prometheus running alongside it.

## Read a lag value

Suppose a consumer commits offset 64 and the partition ends at 80. The
gap is 16 offsets. Some records in that range may have expired, so the
consumer could have fewer than 16 records left to read.

A group can own a partition before it has committed anything. Kaflag
reports `NaN` for that partition and for any total that includes it.
A graph that turns missing values into zero can make the group look
caught up. See [how to handle unknown values](docs/metrics.md#unknown-values-and-time-estimates)
before you set an alert.

## Documentation

| If you want to… | Start here |
| --- | --- |
| Connect to Kafka or diagnose a failed poll | [Setup](docs/setup.md) and [configuration](docs/configuration.md) |
| Adapt an existing dashboard | [Metrics and PromQL](docs/metrics.md) |
| Understand the estimate in seconds | [How Kaflag calculates lag](docs/production-plan.md#estimated-time-lag) |
| Compare a reading with Kafka | [Accuracy results](https://joelshajan.github.io/kaflag/accuracy.html) and [test procedure](docs/operations.md#test-lag-accuracy) |
| Plan a deployment | [Operational checks](docs/operations.md#deployment-checks) and [test limits](docs/validation.md#limits-and-open-checks) |
| Estimate resource use | [Benchmarks](docs/performance.md), [scale measurements](docs/superscale-results.md) and the [test plan](docs/scale-test-plan.md) |
| Report a bug or propose a change | [Contributing](CONTRIBUTING.md) |
| Report a vulnerability privately | [Security](SECURITY.md) |
| Prepare a release | [Maintainer checklist](docs/open-source-release.md) |

Kaflag uses the [MIT License](LICENSE). Each release archive includes
the license notices for its Go dependencies.
