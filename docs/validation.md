# Validation record

## Preview preparation on 14 December 2026

The build now uses Go 1.26.12. After the dependency updates, a local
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

- Real-broker tests for SCRAM, OAuth and managed Kafka services remain open.
- Further tests must cover denied permissions, multi-broker failover,
  coordinator changes and recovery when one cluster becomes unavailable.
- The October [scale tests](superscale-results.md) verified up to 52,965
  partitions on Kafka. A larger test used generated snapshots. The large
  Kafka run logged a shutdown timeout after its offset checks.
- Sustained load, memory stability and shutdown during large scrapes need
  further testing. See the [benchmark results](performance.md) for the
  conditions of the earlier measurements.
- Hosted CI, release scans and installation from a public artifact remain
  separate [release checks](open-source-release.md).
