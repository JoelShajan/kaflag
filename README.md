# <img src="docs/kaflag.svg" width="34" height="34" alt=""> Kaflag

[![CI](https://github.com/JoelShajan/kaflag/actions/workflows/ci.yaml/badge.svg?branch=main)](https://github.com/JoelShajan/kaflag/actions/workflows/ci.yaml)
[![License MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Kaflag is an Apache Kafka consumer lag exporter for Prometheus and OpenTelemetry.
It measures how far each consumer group is behind in offsets and estimates
the delay in seconds. Prometheus can scrape `/metrics`. Kaflag can also send
metrics to an OpenTelemetry Collector over HTTP or gRPC.

[View the recorded demo](https://joelshajan.github.io/kaflag/) ·
[Prometheus queries](https://joelshajan.github.io/kaflag/prometheus.html) ·
[OpenTelemetry setup](https://joelshajan.github.io/kaflag/opentelemetry.html) ·
[Accuracy tests](https://joelshajan.github.io/kaflag/accuracy.html)

Kaflag polls each cluster independently for committed offsets, partition
bounds and group metadata. A scrape reads the latest cached results.
Kaflag does not join the groups it monitors or read message payloads.

## Development status

Kaflag is in preview. [Try the Grafana demo](#workload-dashboard) with a local
broker or [set up Kaflag](docs/setup.md) for an existing cluster.
You can [download a binary](https://github.com/JoelShajan/kaflag/releases)
for Linux, macOS or Windows, [run the Docker image](docs/setup.md#use-the-preview-image)
on Linux amd64 or [build from source](docs/setup.md#run-from-source).

Local tests cover classic groups on Kafka 3.9.1 and 4.1.2, and the consumer
group protocol (KIP-848) on 4.1.2. See the [test results and limits](docs/validation.md)
before you plan a deployment.

## Workload dashboard

Use Docker Compose with Linux containers. If you already have the repository,
run the last command from its root directory.

```sh
git clone https://github.com/JoelShajan/kaflag.git
cd kaflag
docker compose --profile demo up -d --build --wait
```

Open the [Grafana dashboard](http://localhost:3000/d/kaflag-overview).
The demo starts a local Kafka broker and generates traffic. The consumer
alternates between falling behind and catching up every 30 seconds.
Allow a few polls for the graphs to fill.

- [Readiness](http://localhost:8000/readyz) shows whether all clusters have fresh results.
- [Metrics](http://localhost:8000/metrics) shows the samples that Kaflag exposes.

Run this query in [Prometheus](http://localhost:9090) to see the demo group's
total lag across all partitions of the `kaflag-demo` topic.

```promql
kafka_consumergroup_group_topic_sum_lag{cluster_name="local",group="kaflag-demo-consumer",topic="kaflag-demo"}
```

Watch the value for a minute. It rises as the consumer falls behind and
drops as it catches up.

Stop the demo with `docker compose --profile demo down`. This removes the
local broker container. Use the demo only with disposable data.

## Read a lag value

If the committed next offset is 64 and the partition end is 80, the lag is
16 offsets. Kaflag calculates `max(0, end - commit)`. Retention, compaction
and transaction markers can change the number of readable records in that range.

A missing commit gives an unknown lag (`NaN`). It also makes the affected
sum and maximum unknown. Kaflag estimates time lag from the history of
partition end offsets. Check the [metric definitions](docs/metrics.md)
before you set alert thresholds.

## Documentation

| Task | Guide |
| --- | --- |
| Start Kaflag and verify a poll | [Setup and troubleshooting](docs/setup.md) |
| Set brokers, filters, authentication and OTLP limits | [Configuration](docs/configuration.md) |
| Write queries and migrate dashboards | [Metrics and PromQL](docs/metrics.md) |
| Understand polling and the time estimate | [Collection and lag calculations](docs/production-plan.md) |
| Run tests or check a deployment | [Testing and operations](docs/operations.md) |
| Review test coverage and gaps | [Validation record](docs/validation.md) |
| Estimate resource use | [Benchmarks](docs/performance.md) and [scale results](docs/superscale-results.md) |
| Reproduce a scale test | [Scale test plan](docs/scale-test-plan.md) |
| Submit a change or report a security issue | [Contributing](CONTRIBUTING.md) and [security](SECURITY.md) |
| Prepare a release | [Maintainer checklist](docs/open-source-release.md) |

Kaflag uses the [MIT License](LICENSE). The release packages include the
license notices for the Go dependencies.
