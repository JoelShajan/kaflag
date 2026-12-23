# Kaflag Prometheus metrics

To see whether a group is falling behind, graph
`kafka_consumergroup_group_sum_lag`. If the total rises, use
`kafka_consumergroup_group_lag` to find the partitions responsible.
The [Grafana walkthrough](https://joelshajan.github.io/kaflag/prometheus.html)
has a query you can run against the demo.

Kaflag polls Kafka in the background. Scraping `/metrics` more often gives
you another copy of the same readings until the next poll finishes.

## Labels

Every metric in the tables below includes `cluster_name`. This label contains
the cluster name from the configuration file. The tables list the other
labels for each metric.

Kaflag adds the configured cluster labels to every metric in these tables.
If a cluster has no value for a label that another cluster uses, Kaflag sets
the value to an empty string.

## Partition metrics

These gauges identify a partition by `topic` and `partition`. Kafka assigns
an offset to each position in the partition.

| Metric | Other labels | Value |
| --- | --- | --- |
| `kafka_partition_earliest_offset` | `topic`, `partition` | Start offset |
| `kafka_partition_latest_offset` | `topic`, `partition` | End offset for the selected isolation level |

The default isolation level, `read_uncommitted`, uses the high watermark.
Set `isolation_level: read_committed` to use the last stable offset for all
groups in the cluster.

## Consumer group metrics

Kaflag includes partitions with a current assignment or a stored commit.
A group can still have commits for a topic after it stops reading that topic.
The group and topic filters apply to these entries.

The three gauges below have the same labels. They include `cluster_name`,
`group`, `topic`, `partition`, `member_host`, `consumer_id` and `client_id`.
The last three labels identify the assigned member. They contain empty
strings when Kaflag has no member information for that partition.

| Metric | Value |
| --- | --- |
| `kafka_consumergroup_group_offset` | Committed next offset to read |
| `kafka_consumergroup_group_lag` | Distance from the commit to the end offset, with a minimum of zero |
| `kafka_consumergroup_group_lag_seconds` | Estimated delay in seconds |

For example, a commit of 64 and an end offset of 80 give a lag of 16.
Compaction, retention and transactions can change how many records a consumer
can read across that distance.

### Group totals and membership

| Gauge | Other labels | Value |
| --- | --- | --- |
| `kafka_consumergroup_group_sum_lag` | `group` | Total offset lag for the group |
| `kafka_consumergroup_group_topic_sum_lag` | `group`, `topic` | Total offset lag for the group on one topic |
| `kafka_consumergroup_group_max_lag` | `group`, `is_simple_consumer` | Largest partition lag in offsets |
| `kafka_consumergroup_group_max_lag_seconds` | `group`, `is_simple_consumer` | Largest partition delay in seconds |
| `kafka_consumergroup_members_count` | `group`, `state` | Number of members that Kafka reports for the group |

Kaflag sets `is_simple_consumer` to `"true"` when the group protocol type is
empty. Check `members_count` to find groups with no members. The `state`
label contains the group state that Kafka reports, such as `Stable` or `Empty`.

### Unknown values and time estimates

Suppose one partition has a lag of 7 and another has no commit yet.
Reporting 7 as the group total would hide the unknown part of the backlog.
Kaflag returns `NaN` for the affected sum and maximum. A threshold alert
alone can miss this case. The [PromQL examples](#promql-examples) include
a check for incomplete totals.

| What you see | What to check |
| --- | --- |
| Group offset and lag are both `NaN` | Has the group committed an offset for this partition yet? |
| The commit is present but offset lag is `NaN` | Kaflag could not find partition bounds for this commit in an otherwise successful poll. |
| Only the delay in seconds is `NaN` | For a backlog, Kaflag needs two distinct end offsets. A restart or a drop in the partition end clears the relevant history. |
| Both lag gauges are zero | The commit reached or passed the selected end offset. |
| A whole cluster’s lag series disappeared | Check [poll health](#poll-and-health-metrics) and the Prometheus scrape. |

The time estimate answers a specific question. How long ago did the partition
end reach the consumer’s committed offset? Kaflag interpolates between
observations. For older commits it uses the average write rate in the
available history. Bursty writes can make the estimate less reliable.

To predict when a consumer will catch up, you also need its processing
rate. To measure message age, you need record timestamps. See the
[calculation and worked example](production-plan.md#estimated-time-lag).
Set `collector.interpolate_time_lag: false` to omit both time gauges.

## Poll and health metrics

These metrics use only `cluster_name` and the configured cluster labels.
All are gauges except `kaflag_scrape_errors_total`, which is a counter.

| Metric | Value |
| --- | --- |
| `kaflag_cluster_up` | 1 if the latest poll succeeded and is fresh, otherwise 0 |
| `kaflag_scrape_errors_total` | Failed Kafka polls since process start |
| `kaflag_scrape_duration_seconds` | Duration of the last Kafka poll in seconds |
| `kafka_consumergroup_poll_time_ms` | Duration of the same poll in milliseconds |
| `kaflag_groups_monitored` | Number of groups selected for the poll |
| `kaflag_topics_monitored` | Number of topics selected for the poll |

A result becomes stale after `2 * poll_interval + scrape_timeout`.
Before the first successful poll, after a failed poll, or when the result
is stale, Kaflag reports only the first two metrics for the affected cluster.
Check the Prometheus `up` metric separately to detect HTTP scrape failures.

## OTLP metrics

Kaflag exports the following gauges when you enable OTLP.
The resource attribute `service.name` is `kaflag`.

| Scope | Instrument names |
| --- | --- |
| Partition | `kafka.partition.earliest_offset`, `kafka.partition.latest_offset` |
| Group and partition | `kafka.consumergroup.group_offset`, `kafka.consumergroup.group_lag`, `kafka.consumergroup.group_lag_seconds` |
| Group and topic | `kafka.consumergroup.group_topic_sum_lag` |
| Group | `kafka.consumergroup.group_sum_lag`, `kafka.consumergroup.group_max_lag`, `kafka.consumergroup.group_max_lag_seconds`, `kafka.consumergroup.members_count` |
| Cluster | `kaflag.cluster_up` |
| All clusters | `kaflag.otlp.dropped_points` |

OTLP uses the label names above as attributes. Each cluster contributes
only its own custom labels. The two time gauges use seconds and follow
`collector.interpolate_time_lag`. The dropped-point gauge counts points
omitted in this collection because of the [OTLP limit](configuration.md#otlp-export).
It does not count transport failures.

## Migrate dashboards and alerts

1. Create a separate scrape job for Kaflag. The examples use `job="kaflag"`.
2. Match the cluster names, isolation levels, filters and poll intervals.
   Use anchors such as `^orders$` for an exact match in a Go regular expression.
3. Pause traffic in a test environment. Wait for a fresh poll and scrape.
   Compare the partition list, commits and end offsets before you compare sums.
4. Review selectors for empty member labels. Check joins that include
   `is_simple_consumer` or `state`. Keep separate alerts for unknown lag,
   cluster poll failures and HTTP scrape failures.
5. Test time alerts after startup, during idle periods and after bursts of
   writes. Allow enough time for Kaflag to collect distinct end offsets.

### PromQL examples

Find groups with no members.

```promql
kafka_consumergroup_members_count{job="kaflag"} == 0
```

Show the largest offset lag without the `is_simple_consumer` label.

```promql
max without (is_simple_consumer) (kafka_consumergroup_group_max_lag{job="kaflag"})
```

Identify incomplete sums. The expression returns 1 for `NaN` and 0 for a
numeric value. A missing series gives no result.

```promql
kafka_consumergroup_group_sum_lag{job="kaflag"}
  != bool kafka_consumergroup_group_sum_lag{job="kaflag"}
```

Find clusters with a failed, stale or pending first poll.

```promql
kaflag_cluster_up{job="kaflag"} == 0
```

## Verify the contract

Run the [collector tests](../internal/collector/metrics_contract_test.go) with
synthetic snapshots. The tests check metric names, types, labels, sample
counts and values without a Kafka broker.

```sh
go test -count=1 ./internal/collector
```
