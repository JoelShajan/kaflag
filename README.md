# Kaflag

[![CI](https://github.com/JoelShajan/kaflag/actions/workflows/ci.yaml/badge.svg?branch=main)](https://github.com/JoelShajan/kaflag/actions/workflows/ci.yaml)
[![License MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Kaflag measures consumer lag in Apache Kafka. It reads committed offsets,
partition bounds and group metadata. It exposes the results to Prometheus
and can send metrics to an OpenTelemetry collector over HTTP or gRPC.

Each cluster has its own polling worker. A scrape reads the latest cached
results. Kaflag does not join the groups it monitors or read message payloads.

## Development status

Kaflag is in preview. Try the demo below, [build from source](docs/setup.md#run-from-source)
or check [GitHub Releases](https://github.com/JoelShajan/kaflag/releases)
for downloads. The [installation guide](docs/setup.md#install-a-preview)
covers binary archives and the Linux container image.

Local tests cover classic groups on Kafka 3.9.1 and 4.1.2, and the consumer
group protocol (KIP-848) on 4.1.2. See the [test results and limits](docs/validation.md)
before you plan a deployment.

## Workload dashboard

Use Docker Compose with Linux containers. Run this command from the repository root.

```sh
docker compose --profile demo up -d --build --wait
```

Open the [Grafana dashboard](http://localhost:3000/d/kaflag-overview).
The demo starts a local Kafka broker and generates traffic. The consumer
alternates between falling behind and catching up every 30 seconds.
Allow a few polls for the graphs to fill.

- [Readiness](http://localhost:8000/readyz) shows whether all clusters have fresh results.
- [Metrics](http://localhost:8000/metrics) shows the samples that Kaflag exposes.
- [Prometheus](http://localhost:9090) lets you query the samples.

Stop the demo with `docker compose --profile demo down`. This removes the
local broker container. Use the demo only with disposable data.

**To monitor an existing cluster**, follow the [setup guide](docs/setup.md).
It covers Linux, macOS, Windows, Docker and the Kubernetes example.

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
