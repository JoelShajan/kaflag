# Configuration reference

Start with the smallest file that can reach your broker. This example
works from the host when the local Compose broker listens on port 19092.
Save it as `config.yaml`.

```yaml
server:
  host: 127.0.0.1
clusters:
  - name: local
    bootstrap_brokers: ["localhost:19092"]
```

From a source checkout, run `go run ./cmd/kaflag -config config.yaml -check-config`.
With a downloaded binary, run `./kaflag -config config.yaml -check-config`.
The check rejects unknown fields and extra YAML documents. It runs offline,
so you still need to [verify the first poll](setup.md#verify-the-connection)
and check OTLP delivery separately.

Kaflag reads the file once at startup. Restart it after edits or certificate
changes. Use Go durations such as `500ms` or `15s`. The tables below show
the defaults in the code. The [full example](../config.example.yaml)
changes some of them. For a managed broker, see the
[Confluent Cloud example](../confluent.example.yaml) and the
[limits of our testing](validation.md#limits-and-open-checks).

## Flags and environment

Pass the filename with `-config PATH`. Positional arguments and unknown
flags return exit code 2. A failed configuration check returns 1 and a
successful check returns 0.

Kaflag applies settings in this order.

1. Load the default values.
2. Expand variables in the YAML file and read its settings.
3. Apply environment overrides and validate the result.
4. Apply command-line overrides and validate again.

If step 3 fails, correct the file or the environment first.

| Flag | Effect |
| --- | --- |
| `-config PATH` | Read this file. Defaults to `config.yaml` in the working directory. |
| `-check-config` | Validate the effective settings and exit. |
| `-port NUMBER` | Override `server.port`. |
| `-log-level LEVEL`, `-log-format FORMAT` | Set the log level and format. Empty flag values have no effect. |
| `-version` | Print the version, build date and source revision. Local builds use `dev` and `unknown` unless you supply build metadata. |
| `-h`, `-help` | Print usage and exit. |

Kaflag expands `${NAME}` and `$NAME` in YAML strings, including quoted strings.
This includes disabled sections. Set each variable or use `${NAME:-fallback}`
to supply a value for a missing or empty variable. Supply each secret through
one variable to preserve dollar signs in the secret.

Use the overrides below for ports and boolean values. Empty overrides have no effect.

| Variable | Replaces |
| --- | --- |
| `SERVER_PORT` | `server.port`, as a decimal integer |
| `LOG_LEVEL`, `LOG_FORMAT` | `log.level`, `log.format` |
| `KAFKA_BROKERS` | First cluster's broker list. Separate addresses with commas. Kaflag trims spaces and creates a cluster named `default` if no clusters exist. |
| `OTLP_ENABLED` | `otlp.enabled`, e.g. `true` or `false` |
| `OTLP_ENDPOINT` | `otlp.endpoint` |

Check `KAFKA_BROKERS` before you connect to a remote cluster. This variable
changes the destination and keeps the first cluster's credentials.

## HTTP, logging and polling

| YAML setting | Default | Meaning |
| --- | --- | --- |
| `server.host` | `0.0.0.0` | HTTP bind address. Use `127.0.0.1` for local access. |
| `server.port` | `8000` | HTTP port from 1 to 65535. |
| `server.metrics_path` | `/metrics` | Cached Prometheus and OpenMetrics data. |
| `server.health_path` | `/healthz` | Returns HTTP 200 when the process responds. |
| `server.ready_path` | `/readyz` | Returns HTTP 503 until all clusters have fresh, successful polls. |
| `server.read_timeout`, `server.write_timeout` | `10s` each | Positive HTTP request and response deadlines. |
| `log.level` | `info` | `debug`, `info`, `warn` or `error`. |
| `log.format` | `text` | `text` or `json`. Log settings ignore case. |
| `collector.poll_interval` | `15s` | Positive interval per cluster. Each worker polls immediately on startup. |
| `collector.scrape_timeout` | `10s` | Positive deadline for Kafka requests in a cluster poll. HTTP scrapes read the cache. |
| `collector.time_lag_window_size` | `10` | Distinct end-offset observations retained per partition. Minimum 2 even with estimation disabled. |
| `collector.interpolate_time_lag` | `true` | Estimate time lag from offset history. Disable to omit time-lag series and history. |
| `collector.enable_kip848` | `true` | Use KIP-848 for groups Kafka identifies as `consumer`. Use the classic API for classic groups and when Kafka omits the group type. Set `false` to force the classic API. |

Use three distinct absolute paths without query strings, patterns, spaces,
duplicate slashes or trailing slashes. Empty paths revert to defaults.
The HTTP listener has no built-in authentication or TLS. Restrict access to
monitoring clients. See [security guidance](../SECURITY.md).

On shutdown, Kaflag stops accepting HTTP connections and lets active
scrapes finish. The wait is the larger of `server.write_timeout` and ten
seconds, plus one second for connection cleanup. That gives the default
configuration 11 seconds and the scale profile 31 seconds. If the deadline
expires, Kaflag closes the remaining connections and exits with an error.
Allow extra time for collector cleanup when setting a container stop
timeout. OTLP shutdown alone can take up to five more seconds.

Kaflag marks a cluster down when a poll fails or the last snapshot expires.
Snapshots expire after `2 × poll_interval + scrape_timeout` (40 seconds by default).
Kaflag omits Kafka metrics for that cluster until a poll succeeds.

## Kafka clusters

Configure at least one cluster in `clusters` or set `KAFKA_BROKERS`.
Use these keys in each cluster entry.

| Key | Default | Meaning |
| --- | --- | --- |
| `name` | `cluster-1`, `cluster-2`, … | Unique name used for `cluster_name`. |
| `bootstrap_brokers` | Required | List one or more `host:port` addresses that Kaflag can reach. Empty entries are invalid. |
| `client_id` | `kaflag` | Kafka client identifier. |
| `request_timeout` | `10s` | Extra time for Kafka requests. Zero selects the default. Negative values fail validation. |
| `isolation_level` | `read_uncommitted` | Use the high watermark or set `read_committed` for the last stable offset. Applies to all groups in the cluster. |
| `group_batch_size` | `100` | Groups per describe and offset-fetch batch. Range 1–10,000. Zero selects the default. |
| `group_whitelist`, `group_blacklist` | Unset | Include and exclude groups by name. |
| `topic_whitelist`, `topic_blacklist` | Unset | Include and exclude topics by name. |
| `labels` | `{}` | Additional string labels and OTLP attributes, for example `{region: east}`. |

Filters use Go regular expressions and match substrings. Use `^payments$` for
an exact match. Exclusions take precedence. Empty filters impose no restriction.
Labels must match `^[a-zA-Z_][a-zA-Z0-9_]*$` and cannot begin with `__`.
Reserved keys are `cluster_name`, `group`, `topic`, `partition`, `member_host`,
`consumer_id`, `client_id`, `state` and `is_simple_consumer`. Prometheus fills
labels missing on another cluster with empty strings.

### Authentication and TLS

Place `sasl` and `tls` inside the cluster entry. Both are off by default.
This example uses a username and password over TLS.

```yaml
clusters:
  - name: private
    bootstrap_brokers: ["broker.example.org:9093"]
    sasl:
      mechanism: SCRAM-SHA-512
      username: "${KAFKA_USER}"
      password: "${KAFKA_PASSWORD}"
    tls:
      enabled: true
```

| Key | Meaning |
| --- | --- |
| `sasl.mechanism` | Case-insensitive `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` or `OAUTHBEARER`. Empty disables SASL. |
| `sasl.username`, `sasl.password` | Both required and nonempty for PLAIN and SCRAM. |
| `sasl.token` | Required for OAUTHBEARER. Supply a static token with `"${KAFKA_TOKEN}"`. Kaflag cannot obtain or refresh tokens. |
| `tls.enabled` | Set `true` for Kafka TLS 1.2 or newer. SASL does not enable TLS automatically. |
| `tls.ca_cert_file` | Optional PEM CA bundle. Supplying one replaces system roots for this cluster. |
| `tls.client_cert_file`, `tls.client_key_file` | Optional PEM certificate and key for mutual TLS. Specify both or neither. |
| `tls.server_name` | Optional server name override for certificate verification. |
| `tls.insecure_skip_verify` | Defaults to `false`. Setting `true` disables server certificate verification. |

Kaflag reads relative paths from its working directory. Mount the files
where Kaflag runs. Keep credentials out of source control.

## OTLP export

Use this example if your collector accepts gRPC over TLS and requires a
bearer token. Replace the host and set `OTLP_TOKEN` in the environment.
If your receiver needs no token, omit the `headers` block.

```yaml
otlp:
  enabled: true
  protocol: grpc
  endpoint: collector.example.org:4317
  insecure: false
  headers:
    Authorization: "Bearer ${OTLP_TOKEN}"
```

| Key under `otlp` | Default | Meaning |
| --- | --- | --- |
| `enabled` | `false` | Enable periodic metric export alongside Prometheus. |
| `protocol` | `http` | `http` or `grpc`, case-insensitive. |
| `endpoint` | `localhost:4318` | Nonempty `host:port` without scheme or path. Set the port explicitly when switching protocols. |
| `interval` | `15s` | Positive export interval. |
| `headers` | `{}` | String map of HTTP headers or gRPC metadata. |
| `insecure` | `true` | Plaintext transport. Set `false` to use TLS with remote receivers and credentials. |
| `cardinality_limit` | `10000` | Maximum points per instrument per collection across all clusters. Valid range 1–1,000,000, even when export is disabled. |

Set `cardinality_limit` to cover the instrument with the most series.
For partition lag, count each combination of cluster, group, topic and partition.
This limit overrides the SDK setting `OTEL_GO_X_CARDINALITY_LIMIT`.
Check memory use and the receiver's message size limit before you increase it.

When a collection exceeds the limit, Kaflag keeps series in a fixed order by
cluster name first. Later clusters can lose all points for that instrument.
Check `kaflag.otlp.dropped_points` for the total number of omitted points
in the current collection. The warning log gives the count for each affected
instrument. The limit applies only to OTLP.
