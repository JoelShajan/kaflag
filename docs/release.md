# Kaflag 1.0 upgrade guide

This is the candidate plan. The [download examples](setup.md#install-a-release)
still use the published Preview 2 tag. Use a [source build](setup.md#run-from-source)
or a verified candidate archive to test this revision.

## Changes since Preview 2

Existing configuration, defaults, metric names and labels carry over.
Pass filenames with `-config PATH`. Stray positional arguments now return
exit code 2. Previously they could cause Kaflag to ignore later flags,
including `-check-config`.
Release packaging accepts 1.x versions and numbered release candidates.
The runtime image build skips the demo workload. CI checks coordinator
replacement and recovery of an independent cluster. See the
[1.x compatibility scope](../ROADMAP.md#what-stays-stable-through-1x).

If you are coming from Preview 1, read the [group discovery and shutdown
changes](preview.md) first. Leave time for active scrapes and exporter
cleanup when setting the container stop timeout.

## Pilot and rollback

1. Save the running binary or image digest and its configuration. Record
   the group, topic, partitions, commits, end offsets and isolation level.
2. Run the candidate on a different port with the same configuration.
   Check `-version` against the reviewed revision and run `-check-config`.
   Keep the candidate out of production scrape targets and disable OTLP on
   the second process to avoid duplicate samples.
3. Check `/healthz`, then wait for `/readyz` and one `kaflag_cluster_up`
   value of 1 per cluster. Verify the expected group appears. For fixed
   offsets compare each lag with `max(0, end - commit)` and add the known
   values. A missing commit should yield `NaN` for the affected total.
4. Switch one scrape target. Check scrape duration, memory and poll errors
   through a representative busy period. Exercise [failure recovery](operations.md#check-recovery)
   on disposable brokers.
5. If lag disagrees at fixed offsets, groups disappear or readiness fails
   to recover, restore the saved binary and configuration and switch the
   scrape target back. Recheck the same group. No Kafka offsets need
   restoring. Restarting clears time estimates until history rebuilds.
