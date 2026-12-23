# How Kaflag collects and calculates lag

## One poll per cluster

Kaflag starts polling as soon as it starts up. Each cluster has its own
worker. If one broker takes a long time to answer, the workers for other
clusters can keep collecting data.

A worker lists groups and topics, applies your filters and fetches the
selected groups’ commits in batches. It then requests the start and end
offsets in parallel. The worker matches those bounds to each partition’s
assignments and commits before calculating group totals.

Prometheus reads the samples prepared during this poll. If you enable
OTLP, the next export also uses the saved results. Kafka polling continues
even when nobody scrapes the endpoint.

This matters when you compare a dashboard with Kafka’s command line.
Kafka can accept a commit or a new write between requests. Even one poll
can contain observations from different times. The
[accuracy test](operations.md#test-lag-accuracy) holds offsets steady to
make the comparison repeatable.

## Which group API does Kaflag use?

The group list already tells Kaflag which API to use. Older brokers omit
the group type, so Kaflag goes straight to `DescribeGroups`. It also uses
that API when Kafka reports a classic group. A group listed with type
`consumer` goes to `ConsumerGroupDescribe` instead. The protocol name
alone can be `consumer` in either case.

Kaflag makes this choice on every poll. A cluster upgrade or a change in
group type takes effect without restarting the exporter. If a group
changes between listing and description, a missing group ID from the
newer API triggers a classic lookup. An unsupported API version also
allows a classic lookup. Authorization errors and timeouts fail the poll.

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

Imagine a partition that stays at offset 100 through second 60. At second
70 the broker reports 200. If the group has committed 150, Kaflag estimates
that the partition reached that point halfway through the interval. At
second 70 the estimated delay is five seconds. A burst of writes late in
that interval would make the estimate too high.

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
