# Kaflag v0.1.0-preview.1

Draft release notes. The proposed preview includes a Kafka consumer lag
exporter, a Docker Compose demo and example configurations for local use
and Kubernetes.

Kaflag reads Kafka partition bounds and consumer group offsets. It exports
offset lag, estimated time lag and group totals to Prometheus. You can
also send metrics to an OTLP receiver over HTTP or gRPC.

## Installation

See [Install a preview](setup.md#install-a-preview) for the download names,
checksum checks and container commands. The proposed downloads cover Linux
and macOS on amd64 and arm64, and Windows on amd64. The container targets
Linux on amd64.

## Before you use the metrics

- Offset lag counts offsets. A missing commit makes the partition lag and
  affected aggregates unknown. Check the [metric reference](metrics.md)
  for labels, units and missing values before you reuse a dashboard.
- Time lag uses recent partition end offsets. The estimate depends on the
  polling interval and traffic pattern. The first samples can be unavailable.
- The HTTP listener serves metrics and health checks in plaintext. Restrict
  access to trusted clients. See [security guidance](../SECURITY.md).
- The [validation record](validation.md) lists the test conditions. The Kafka
  tests used a single broker. Further work includes multi-broker recovery,
  sustained load, large-scrape shutdown and managed Kafka authentication.
