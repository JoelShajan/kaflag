# Validation record

## Kaflag v1.0.0

The [stable release](https://github.com/JoelShajan/kaflag/releases/tag/v1.0.0)
was built from [48b59ff](https://github.com/JoelShajan/kaflag/commit/48b59ffc4b81c8f00215c00816f8348ef9d8017e).
The [main CI run](https://github.com/JoelShajan/kaflag/actions/runs/53266187012)
covered the race suite, shutdown, broker matrix, demo and lag comparisons.
The [rehearsal](https://github.com/JoelShajan/kaflag/actions/runs/53266187746)
and [stable build](https://github.com/JoelShajan/kaflag/actions/runs/53267105974)
checked the binaries on native Linux and macOS amd64 and arm64 runners
and Windows amd64. Both Linux images passed startup and configuration
checks. The release includes a CycloneDX inventory for each image.

The rollback rehearsal used one fixed partition on Kafka 4.1.2.
Preview 2, the 1.0 candidate and restored Preview 2 each became ready
and reported a partition lag and group total of 64. Kafka confirmed the
commit remained at 36 and the end at 100. This tests an exporter
replacement with unchanged configuration and offsets.

The Go dependency check and the image release checks passed. Gitleaks
reported no matches in the public history or source export. Static
analysis reported the same seven warnings documented below. Keep Kafka
TLS verification enabled and restrict access to the HTTP listener.

## Local 1.0 development checks on 2 January 2027

These results cover changes based on public commit
[8a61ad1](https://github.com/JoelShajan/kaflag/commit/8a61ad1).
The [release checklist](open-source-release.md) describes how to repeat
these checks.

The Linux race suite and tagged vet passed. During shutdown a slow
reader received all 56,631,407 bytes in 12.1 seconds. Both Kafka 3.9.1
and 4.1.2 passed the classic group, retention, transaction isolation and
SASL/PLAIN with mutual TLS checks. The 4.1.2 run also covered classic
and KIP-848 groups in one poll. All 21 partition comparisons in the HTTP
accuracy test matched Kafka 4.1.2 at fixed offsets. These checks used
development builds.

The [recovery test](operations.md#automated-failover-and-cluster-isolation)
ran on Windows amd64 with Go 1.26.12 and Kafka 4.1.2 in Linux containers.
Two clusters each used one partition with an end offset of 100 and the
same group and topic names. The exporter polled every second with a
five-second timeout. The test read the Prometheus registry directly.

| Action | Quorum lag | Independent broker lag | Collector ready |
| --- | ---: | ---: | --- |
| Commit 40 on both clusters | 60 | 60 | Yes |
| Stop coordinator 3, confirm broker 1 takes over and commit 55 | 45 | 60 | Yes |
| Stop the independent broker and commit 80 on the quorum | 20 | Absent | No |
| Restart the independent broker and commit 95 there | 20 | 5 | Yes |

The independent cluster reported `kaflag_cluster_up=0` and a positive error
count during its outage. The observed values changed after new commits
without restarting Kaflag. This run verifies recovery at the checkpoints.
It does not measure the duration of the election or prove uninterrupted
availability during the transition.

## Preview 2

The [release notes](preview.md) explain the change in group discovery.
The integration tests check classic groups on Kafka 3.9.1 and 4.1.2.
The 4.1.2 case also checks a KIP-848 consumer alongside a classic group.
The [shutdown retest](superscale-results.md#shutdown-retest) used an
earlier development build. Its results apply to that run.

The [release workflow](../.github/workflows/release.yaml) checks the
Linux images on native amd64 and arm64 runners. It runs the version
command and validates the example configuration on each. Use the
[deployment checks](operations.md#deployment-checks) to verify your broker
and workload before expanding a rollout.

The [two-hour benchmark](performance.md#preview-2-on-10000-partitions)
used three brokers and 10,000 partitions. All 34 comparisons matched
Kafka with traffic paused and offsets held steady. We report performance
for native AMD64.

## What we tested for Preview 1

[Preview 1](https://github.com/JoelShajan/kaflag/releases/tag/v0.1.0-preview.1)
was built from [commit 87512f8](https://github.com/JoelShajan/kaflag/commit/87512f8ece9a2f48b7408bbea94757f0fe2d99af).
The [CI run](https://github.com/JoelShajan/kaflag/actions/runs/49153866522)
covers the broker tests and demo. The
[release run](https://github.com/JoelShajan/kaflag/actions/runs/49153865378)
records the archive checks on each target platform and the Linux amd64
image build.

The local measurements below came from development builds. Use the
[release checklist](open-source-release.md) to repeat the checks for
another version.

## Preview preparation on 14 December 2026

We used Go 1.26.12 to prepare the preview. After the dependency updates, a local
`govulncheck` run with the integration and accuracy tags reported no
known vulnerabilities. The result depends on the database and the target
platform. Repeat the checks for the release commit.

A local gosec scan reported seven findings. Two concern file paths supplied
by the operator for configuration and scale tests. One concerns the optional
Kafka TLS verification override. Leave `insecure_skip_verify` disabled.
The other four concern permissions for the disposable certificate directory
and files shared with the Kafka test container. Run those tests in an
isolated workspace. Keep the generated files out of release packages.

## Local checks on 13 December 2026

These results apply to a development working tree. The host ran Windows
on amd64. The Go version was 1.26.5. The Kafka tests used single-broker
Linux containers in KRaft mode.

| Check | Result |
| --- | --- |
| Linux tests with race detection | Passed. Statement coverage was 37.2% overall and 84.4% in the collector. These figures exclude tagged integration tests. |
| Formatting, module consistency and Go vet | Passed for the project source. Vet included the integration and accuracy tags. |
| Kafka 3.9.1 | Classic consumer groups passed. The KIP-848 case was skipped. |
| Kafka 4.1.2 | Classic and KIP-848 consumer groups passed. Kafka reported the expected group type for each case. |
| SASL/PLAIN with mutual TLS | Both broker versions accepted the test client. The tests also checked failure with no client certificate, an incorrect password and an untrusted server. |
| Prometheus | The offline contract test checked names, types, labels, counts and values for 16 metric families using synthetic snapshots. |
| OTLP over HTTP and gRPC | The test receivers got all 2,501 partition identities and values for lag, time lag and committed offsets. A separate test checked omissions at a low limit and recovery. |
| Demo | Prometheus accepted the configuration and four rules. The Grafana API returned the ten-panel dashboard. The 90-second verifier observed traffic and backlog and matched the topic total after pausing traffic. |
| Configuration examples | The CLI accepted the local, cloud, Compose, scale and Kubernetes files. The cloud check used example credentials. |
| Kubernetes | `kubectl kustomize deploy/kubernetes` rendered the manifests locally. |

The Kafka integration tests also cover uncommitted assignments, offset resets,
group deletion, retention, filters and transaction isolation. The timeline
tests include repeated observations during an hour of simulated inactivity
and an offset decrease.

## Lag accuracy on Kafka 4.1.2

The [accuracy test](../tests/integration/accuracy_test.go) set known commits
and checked the corresponding end offsets with Kafka. It checked the same
values again after reading the metrics. All 21 partition observations matched
in this run. The group sums, topic sums and maximum offset lags also matched.

| Case | Partition lag in offsets | Sum |
| --- | --- | ---: |
| Initial backlog | 70, 7, 0 | 77 |
| Backward reset | 90, 40, 5 | 135 |
| Caught up | 0, 0, 0 | 0 |
| Commits past the end | 0, 0, 0 | 0 |
| Burst after inactivity | 50, 0, 0 | 50 |
| Active group with fixed commits | 2,033 / 1,167 / 2,234 / 2,234 / 1,166 / 1,166 | 10,000 |

The broker and exporter used separate requests. The test kept the expected
offsets fixed while it waited for the exporter to observe them. These checks
do not measure accuracy during continuous changes.

The burst raised the first partition's end from 100 to 200. The group
committed 150. After an eight-second wait, Kaflag reported 4.499 seconds
of estimated lag. The poll interval was three seconds. The test allows
for interpolation and the age of the cached poll. A single observation
cannot establish the typical error. See [the test procedure](operations.md#test-lag-accuracy)
for the timing limits.

## Limits and open checks

The two-hour benchmark kept all brokers online. The separate failover
test used fixed commits and a controlled stop. Recovery during sustained
traffic, a network partition or an active consumer rebalance remains
unmeasured.

The authentication tests used SASL/PLAIN with mutual TLS. We still need
broker tests for denied permissions and for SCRAM and OAuth. The managed
Kafka example has passed configuration checks only.

The [shutdown retest](superscale-results.md#shutdown-retest) verified
52,965 partition offsets and the exporter exited with code 0. A separate
slow-reader test covered shutdown during a scrape. The larger run with
105,750 partitions used generated snapshots. Measure memory use over a
sustained workload before using these figures for sizing.
