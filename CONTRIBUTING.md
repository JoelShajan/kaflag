# Contributing to Kaflag

Describe the problem and the behavior you expect. For a bug, include a small
example, the Go version, the Kafka version and the group protocol. Remove
credentials, broker addresses and private group names from examples and logs.
Use the [security reporting procedure](SECURITY.md) for suspected vulnerabilities.

## Check a change

Use the Go version in [go.mod](go.mod). Run these commands from the repository root.

```sh
gofmt -l cmd internal tests main.go
go mod tidy -diff
go vet -tags integration,accuracy ./...
go test -race -count=1 ./...
```

Format changed Go files with `gofmt -w`. If dependencies change, run
`go mod tidy` and review the module files. The race detector requires cgo
and a supported C compiler.

Select additional checks for the code you changed.

| Change | Check |
| --- | --- |
| Kafka requests, group membership or authentication | Run the [broker tests](docs/operations.md#kafka-integration-tests) with both Kafka versions. |
| Lag calculations or Prometheus output | Run `make accuracy`. Update the [metric reference](docs/metrics.md) and contract tests. |
| Configuration or OTLP | Check the [configuration reference](docs/configuration.md), examples and wire tests. |
| Dashboard or workload | Follow the [demo procedure](docs/setup.md#try-the-dashboard). |
| Performance | Run `make bench` or `make integration-bench`. Record the environment, workload, allocations and repeated results. |

Use disposable brokers for integration tests. Stop each Compose setup before
you start another on the same ports.

## Submit a change

Add a regression test for a bug fix. Describe changes to defaults, metric
labels, unknown values or authentication. Include migration steps if users
must update a configuration, query or alert.

List the checks you ran and any checks you skipped. Keep generated binaries,
local settings, private keys and test output out of the change.
