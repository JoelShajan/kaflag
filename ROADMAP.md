# Kaflag 1.0 roadmap

**Target** · Ship one read-only Kafka lag exporter. An operator can point
Kaflag at a known group, check the answer against Kafka and tell whether
that answer is still fresh. The release is complete when the last row below passes.

## Where we are

The [published Preview 2](docs/preview.md) handles mixed group protocols
and drains active scrapes. Its [two-hour run](docs/performance.md#preview-2-on-10000-partitions)
returned all 10,000 partitions in 657 scrapes. All 34 comparisons used
paused traffic. Those results support a bounded release. They give no
guarantee about continuous accuracy, memory usage or recovery time on
another deployment.

The [local recovery test](docs/validation.md) passed a coordinator change
and an independent cluster outage. The next gate is hosted CI on the
proposed release commit. The published version remains Preview 2 until
the final artifacts pass review.

## What stays stable through 1.x

| Surface | Compatibility promise |
| --- | --- |
| Input | Keep existing CLI flags, environment overrides and valid Preview 2 YAML working. Poll one or more Kafka clusters independently. Support classic groups on Kafka 3.9.1 and 4.1.2 and KIP-848 on 4.1.2. |
| Output | Preserve the [Prometheus names, labels, units and missing values](docs/metrics.md). Keep offset lag, sums, maximums, partition bounds, membership and poll health. An unknown lag stays unknown. |
| Failure | Keep serving healthy clusters. Withhold failed or stale series, expose cluster status, and return 503 on readiness until all recover. Liveness only reports the HTTP process. |
| Operation | Ship the exporter, example configuration and notices. Verify five archives and Linux amd64 and arm64 images. Exercise plaintext on isolated brokers and SASL/PLAIN with mutual TLS. |

Use a patch release for compatible fixes and a minor release for additive
features. Document any deprecation with migration steps before removing
an interface in a new major release.

**Scope cut.** Keep estimated seconds and OTLP as optional features with
existing regression tests. No guarantee of exact record age or lossless
export beyond the configured limit. SCRAM, static OAuth and managed
providers need separate deployment evidence. Grafana, Kubernetes and
load tools remain examples or test fixtures. Benchmarks run on demand.
No new dashboards, Kafka administration, hosted service, alert engine,
automatic token renewal or higher scale target in 1.0.

## Exit criteria in order

| Stage | Status | Evidence required to advance |
| --- | --- | --- |
| 1. Freeze the contract | Defined | Review the scope above and [upgrade steps](docs/release.md). Keep the existing metric and wire tests green. |
| 2. Exercise faults | Local checks, hosted CI pending | Pass both broker versions, controlled lag comparisons, TLS, the [coordinator and cluster recovery test](docs/operations.md#check-recovery) and shutdown during a large scrape. |
| 3. Rehearse the release | Pending | Run the [candidate workflow](docs/open-source-release.md) without pushing. Require green CI on the same main commit, native startup checks, checksums and reviewed scans. Test a known group and roll back once. Record the commit and run links. |
| 4. Ship v1.0.0 | Pending | Build the stable version on the reviewed commit. Check the final artifacts again. Publish the versioned images and release, verify a clean download and first poll, and record the image digest. |

Block promotion on incorrect lag, stale samples presented as fresh,
failure to recover, missing artifacts or a failed required check.
Fix the cause, increment the candidate number and rerun the affected
checks. Keep the previous version available for rollback.

After 1.0, prioritize reproducible correctness and reliability issues.
Expand the support table only when a repeatable integration test covers
the new environment.
