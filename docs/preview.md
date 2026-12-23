# Kaflag v0.1.0-preview.2

[Download Preview 2](https://github.com/JoelShajan/kaflag/releases/tag/v0.1.0-preview.2)
or run it with Docker. The same tag works on Linux amd64 and arm64.

```sh
docker pull ghcr.io/joelshajan/kaflag:v0.1.0-preview.2
docker run --rm ghcr.io/joelshajan/kaflag:v0.1.0-preview.2 -version
```

Binaries are available for Linux and macOS on both architectures and for
Windows on amd64. The [setup guide](setup.md#install-a-preview) explains
how to check the download and verify the first Kafka poll.

## Upgrading from Preview 1

Keep your existing configuration. If you set `collector.enable_kip848: false`
to work around a broker error, you can remove that line to restore automatic
selection. Leaving it in place forces classic group descriptions.

Kaflag reads each group’s type from the list it already gets from Kafka.
Older brokers leave this field empty, so Kaflag uses the classic API.
A group listed as `consumer` uses KIP-848. Both types can appear in one
poll. Permission errors still fail the poll. See [how the selection works](production-plan.md#which-group-api-does-kaflag-use).

## Stopping during a scrape

Kaflag gives a running scrape time to finish before closing its connection.
The default HTTP shutdown budget is 11 seconds. A 30-second write timeout
gives the server 31 seconds to drain. Allow extra time for collector cleanup
in the [container stop timeout](configuration.md#http-logging-and-polling).
A canceled worker keeps the last snapshot available to the final scrape.

## How long did a scrape take?

On a local three-broker cluster with 10,000 partitions, the median HTTP
scrape took 455 ms on native AMD64. The 95th percentile was 1.14 seconds.
The [two-hour benchmark](performance.md#preview-2-on-10000-partitions)
explains the workload and how we checked the lag values.

## What to check after the upgrade

Compare a familiar group with its committed offsets. A partition that has
no commit still reports `NaN` and makes its group total unknown. The
[metric reference](metrics.md) explains the delay estimate. The
[validation record](validation.md) describes the tests and their limits.

The HTTP endpoint serves plaintext. Restrict it to trusted monitoring
clients and follow the [security guidance](../SECURITY.md).
