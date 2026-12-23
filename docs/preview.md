# Kaflag v0.1.0-preview.1

[Download the preview](https://github.com/JoelShajan/kaflag/releases/tag/v0.1.0-preview.1)
if you have a Kafka cluster to monitor. To try Kaflag without one, start
the [Grafana demo](setup.md#try-the-dashboard). It runs a local consumer
that regularly falls behind and catches up.

## Installation

The release includes binaries for Linux and macOS on amd64 and arm64.
Windows users can download the amd64 ZIP. The prebuilt Docker image runs
on Linux amd64. The [setup guide](setup.md#install-a-preview) explains how
to verify the download and connect to Kafka.

By default, Kaflag serves Prometheus metrics on `/metrics`. You can also
[enable OTLP](configuration.md#otlp-export) for an OpenTelemetry Collector.
Keep the plaintext HTTP listener on a [trusted network](../SECURITY.md).

## Before you use the metrics

A group can have a partition assignment before its first commit. During
that interval the partition lag is unknown and any total that depends on
it is `NaN`. Even with a known commit, a delay in seconds may take longer
to appear. See [how Kaflag handles missing values](metrics.md#unknown-values-and-time-estimates).

The single-broker tests covered classic groups on Kafka 3.9.1 and 4.1.2.
We also tested the newer consumer group protocol on 4.1.2. If you plan to
run a pilot, read the [validation record](validation.md) first. It covers
the limits of those tests and a shutdown timeout during a large scrape.
