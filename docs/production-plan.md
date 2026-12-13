# How Kaflag collects and calculates lag

## One poll per cluster

Each configured cluster has a worker. A worker starts its first poll when
Kaflag starts. It uses the configured interval for subsequent polls.

1. Get topic metadata and list groups. Apply the configured filters.
2. Describe the selected groups and fetch their committed offsets in batches.
3. Fetch the start and end offsets of the selected partitions in parallel.
4. Match commits and assignments to partitions. Calculate the lag and group
   totals. Update time history if time estimates are enabled.
5. Store the snapshot and the prepared Prometheus samples. If OTLP is
   enabled, make the snapshot available for the next export.

An HTTP scrape reads the prepared samples. Kafka requests continue even
when there are no HTTP scrapes.

Kafka can accept writes and commits between requests. Reading commits
before end offsets reduces one source of timing error. The snapshot can
still contain observations from different times.

## Offset lag

Let `C` be the next offset the group committed and `E` the partition end.
The default isolation level uses the high watermark for `E`.
With `read_committed`, Kaflag uses the last stable offset. Select the
isolation level for each cluster.

```text
lag = max(0, E - C)
```

If a commit precedes the start of the log, the lag includes expired
positions. Compaction, aborted transactions and control records can also
affect the number of readable messages in a range of offsets.

A group includes its assigned partitions and any partitions with stored
commits that pass the filters. If an assignment has no commit, its offset
and lag are unknown. An allowed partition can also appear in a group after
it disappears from topic metadata. In that case Kaflag keeps any known
commit and reports unknown lag. An unknown lag makes the corresponding
sum and maximum unknown.

## Estimated time lag

For each partition, Kaflag keeps a fixed number of distinct end offsets.
It records the first and last time it observed each offset. Repeated polls
at the same offset update the last time without using another history slot.

If `C` reaches or passes `E`, time lag is zero. For a backlog, Kaflag needs
at least two distinct end offsets. With fewer observations the result is
`NaN`. A decrease in the partition end resets the history. A successful
poll removes history for partitions that disappear. A restart clears all
history.

For a commit between two observations, use the following values.

| Symbol | Meaning |
| --- | --- |
| `A` | Largest observed end offset below `C` |
| `B` | Smallest observed end offset at or above `C` |
| `tA` | Last time Kaflag observed `A` |
| `tB` | First time Kaflag observed `B` |
| `now` | Time of the current snapshot |

```text
fraction = (C - A) / (B - A)
estimated_time = tA + fraction * (tB - tA)
lag_seconds = max(0, now - estimated_time)
```

For example, the end stays at 100 through second 60. At second 70 it
reaches 200. For a commit of 150, the estimated time is second 65.
The estimated lag at second 70 is five seconds.

If `C` equals the oldest offset, Kaflag uses the first observation of
that offset. For an earlier commit, it extrapolates. Let `F` and `L` be
the oldest and newest offsets in history. Let `tF` and `tL` be their
first observation times in seconds.

```text
rate = (L - F) / (tL - tF)
lag_seconds = max(0, now - tF + (F - C) / rate)
```

This calculation assumes the earlier write rate was similar to the
average rate in the window. Irregular writes and a short history can
increase the error. Kaflag does not read record timestamps or estimate
how long the consumer will take to catch up.

## Failed and stale polls

A Kafka request failure or missing bounds for a partition in the metadata
can fail a poll. Kaflag sets `kaflag_cluster_up` to 0 for that cluster
and increments `kaflag_scrape_errors_total`. If a snapshot exceeds
`2 × poll_interval + scrape_timeout`, it becomes stale. Staleness alone
does not increment the error counter.

In either case, Kaflag withholds the affected cluster's Kafka metrics.
Other workers continue polling. The readiness endpoint returns HTTP 503
until every cluster has a fresh successful poll.

See the [metric reference](metrics.md) and the [recovery procedure](operations.md#check-recovery).
The implementation is in [snapshot.go](../internal/kafka/snapshot.go),
[collector.go](../internal/collector/collector.go) and [timelag.go](../internal/collector/timelag.go).
